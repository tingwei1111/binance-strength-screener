#!/usr/bin/env python3
"""Container scheduler for the four-hourly Asia/Taipei pipeline."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import time
import logging
import uuid
import math
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pipeline_utils import atomic_write_json, exclusive_lock, parse_utc
from scheduler_recovery import (recover_latest, queue_alert, flush_alerts, read_state,
                                committed_scan_for_slot, PipelineRateLimited)
from pipeline_postprocess import reconcile_current_commit
from process_control import run_process_tree

PROJECT_DIR = Path(__file__).resolve().parent
RUN_HOURS = (0, 4, 8, 12, 16, 20)
WAITING_LABEL_JOB_OPTIONS = dict(max_instances=1, coalesce=True, misfire_grace_time=None)
LATEST_MONITOR_JOB_OPTIONS = dict(max_instances=1, coalesce=True, misfire_grace_time=None)


def request_environment(priority: str, caller: str) -> dict[str, str]:
    wait = '75' if caller == '4h-scan' else '10' if priority in {'research', 'critical'} else '30'
    return dict(os.environ, BINANCE_REQUEST_PRIORITY=priority, BINANCE_REQUEST_CALLER=caller,
                BINANCE_BUDGET_MAX_WAIT_SECONDS=wait)


def pipeline_retry_error(directory: Path, execution_id: str, started: float):
    """Accept only a structured deferral produced by this invocation."""
    try:
        state = read_state(directory / 'daily_pipeline_status.json')
        if not isinstance(state, dict):
            return None
        error = state.get('retry_error') or {}
        if not isinstance(error, dict):
            return None
        if (state.get('execution_id') != execution_id or state.get('status') != 'failed'
                or state.get('data_commit_status') != 'not_committed'
                or parse_utc(state['started_utc']).timestamp() < started - 1
                or error.get('kind') not in {'binance_rate_limit', 'local_budget'}
                or error.get('host') not in {'api.binance.com', 'fapi.binance.com'}):
            return None
        retry_at = float(error['retry_at'])
        status = int(error['http_status'])
        if not math.isfinite(retry_at) or retry_at <= 0:
            return None
        if ((error['kind'] == 'binance_rate_limit' and status not in (418, 429))
                or (error['kind'] == 'local_budget' and status != 0)):
            return None
        return PipelineRateLimited(error['host'], status, retry_at,
                                   execution_id=execution_id, reason=error['kind'])
    except (KeyError, ValueError, TypeError, OSError):
        return None


def job_problem_message(event, noticed_at: datetime, *, failed: bool) -> str:
    """Distinguish the intended schedule from when a sleeping host noticed it."""
    scheduled = event.scheduled_run_time.astimezone(noticed_at.tzinfo)
    kind = '執行失敗' if failed else '錯過執行時間'
    delay = max(0, (noticed_at - scheduled).total_seconds()) / 60
    detail = {
        'waiting-labels-hourly': '影響：研究結果標籤更新延後；下次每小時第 07 分重試。此任務不產生進場確認。',
        'binance-execution-watcher-15m': '影響：15m 進場監控延後；下次排程重新檢查最新行情，不回填漏掉的進場訊號。',
        'execution-monitor-recovery': '影響：15m 進場監控恢復失敗；保留待重試狀態，下輪重新檢查最新行情。',
        'research-nav-15m': '影響：研究淨值更新延後；下次排程重試。',
        'research-nav-timing-15m': '影響：比較實驗淨值更新延後；目前策略淨值獨立更新。',
        'strategy-research-4h': '影響：策略研究更新延後；下次排程重試。',
        'early-warning-5m': '影響：1H 蓄勢／5m 預警更新延後；下輪只檢查最新收盤資料，不回填啟動通知。',
        'notification-recovery': '影響：Telegram 通知延後；4H 報告及尚未過期的早期預警各自重試，不重新掃描或放寬時效。',
        'pipeline-research-recovery': '影響：已發布掃描的研究資料更新延後；獨立重試，不阻擋 15m 監控。',
    }.get(event.job_id, '4H 報告由補跑機制檢查；詳細狀態請見排程紀錄。')
    return (f'⚠️ 排程 {event.job_id} {kind}\n'
            f'原定：{scheduled:%m/%d %H:%M:%S}｜發現：{noticed_at:%m/%d %H:%M:%S} 台北\n'
            f'距原定時間 {delay:.1f} 分鐘\n{detail}')


def expected_local_slot(timezone_name: str, now: datetime | None = None) -> str:
    """Return the latest 4H close slot as HH:MM:SS in the scheduler timezone.

    The job can start a few seconds or minutes late.  Passing the slot that
    should have triggered (rather than the current clock time) keeps lateness
    reporting meaningful for every four-hour run.
    """
    timezone = ZoneInfo(timezone_name)
    current = (now or datetime.now(timezone)).astimezone(timezone)
    slot_hour = (current.hour // 4) * 4
    slot = current.replace(hour=slot_hour, minute=0, second=5, microsecond=0)
    if current < slot:
        slot -= timedelta(hours=4)
    return slot.strftime("%H:%M:%S")


def run_pipeline(*, scheduled: bool = True) -> None:
    if scheduled:
        recovery_tick()
        return
    execute_pipeline()
    run_execution_watcher()


def execute_pipeline(slot: datetime | None = None) -> None:
    if slot is not None:
        reconcile_current_commit(PROJECT_DIR / 'data')
    if slot is not None and committed_scan_for_slot(PROJECT_DIR / 'data', slot):
        return
    execution_id = str(uuid.uuid4())
    command = [
        sys.executable,
        str(PROJECT_DIR / "run_daily_pipeline.py"),
        '--execution-id', execution_id,
    ]
    if slot is not None:
        command.extend(['--expected-local-time', slot.strftime('%H:%M:%S')])
    command.extend([
        "--assumed-leverage",
        os.environ.get("ASSUMED_LEVERAGE", "1"),
        "--maintenance-margin-rate",
        os.environ.get("MAINTENANCE_MARGIN_RATE", "0.005"),
        "--minimum-liquidation-buffer-pct",
        os.environ.get("MINIMUM_LIQUIDATION_BUFFER_PCT", "0.5"),
    ])
    # The watcher may acquire the shared data lock immediately after wake.
    # Exit 2 is contention, not a completed/failed market scan; retry for 60s.
    for attempt in range(13):
        started = time.time()
        result = run_process_tree(command, cwd=PROJECT_DIR, timeout=900,
                                  env=request_environment('critical', '4h-scan'))
        if result.returncode != 2:
            break
        if attempt < 12:
            logging.warning('4H scan lock busy; retry %s/12 in 5s', attempt + 1)
            time.sleep(5)
    if slot is not None and committed_scan_for_slot(PROJECT_DIR / 'data', slot):
        return
    if result.returncode != 0:
        deferred = pipeline_retry_error(PROJECT_DIR / 'data', execution_id, started)
        if deferred is not None:
            raise deferred
        raise RuntimeError(f"4H pipeline exited with status {result.returncode}")
    if slot is not None:
        raise RuntimeError('Scheduled scan has no confirmed data commit for its slot')


def recovery_tick() -> None:
    now = datetime.now(ZoneInfo(os.environ.get('TZ', 'Asia/Taipei')))
    directory = PROJECT_DIR / 'data'
    reconcile_current_commit(directory)
    result = recover_latest(directory, now, execute_pipeline)
    flush_alerts(directory, datetime.now(now.tzinfo))
    if result == 'success':
        # Report success is persisted before watcher work: a watcher failure
        # must not cause duplicate 4H scans or mislabel a delivered report.
        run_execution_watcher()


def run_execution_watcher() -> None:
    from monitor_recovery import run_latest
    return run_latest(PROJECT_DIR / 'data', 'execution_monitor', 900,
                      _run_execution_watcher, force=True)


def recover_execution_monitor() -> None:
    from monitor_recovery import run_latest
    return run_latest(PROJECT_DIR / 'data', 'execution_monitor', 900,
                      _run_execution_watcher)


def _read_execution_monitor_result(path: Path, invocation_id: str, started: float,
                                   returncode: int) -> dict:
    """Accept coverage only from this invocation's persisted monitor result."""
    try:
        result = read_state(path)
        monitoring = result['monitoring']
        status = monitoring['status']
        if (result['invocation_id'] != invocation_id
                or parse_utc(result['checked_utc']).timestamp() < started - 1
                or status not in ({'complete', 'idle'} if returncode == 0
                                  else {'partial', 'unavailable'})):
            raise ValueError('mismatched monitor result')
        counts = [monitoring[key] for key in
                  ('attempted_count', 'succeeded_count', 'failed_count')]
        if any(isinstance(value, bool) or not isinstance(value, int) or value < 0
               for value in counts):
            raise ValueError('invalid monitor coverage counts')
        attempted, succeeded, failed = counts
        if (attempted != succeeded + failed
                or (status == 'complete' and (failed or not succeeded))
                or (status == 'idle' and attempted)
                or (status == 'partial' and not (succeeded and failed))
                or (status == 'unavailable' and (succeeded or not failed))):
            raise ValueError('inconsistent monitor coverage counts')
        retry_at = monitoring.get('retry_at')
        if retry_at is not None and (isinstance(retry_at, bool)
                or not isinstance(retry_at, (int, float))
                or not math.isfinite(retry_at) or retry_at <= 0):
            raise ValueError('invalid monitor retry deadline')
        return monitoring
    except (KeyError, ValueError, TypeError, OSError):
        raise RuntimeError('15m execution watcher has no valid result for this invocation') from None


def _run_execution_watcher() -> dict:
    """Refresh armed 4H candidates on every 15-minute boundary."""
    invocation_id = str(uuid.uuid4())
    result_path = PROJECT_DIR / 'data' / 'execution_monitor_result.json'
    command = [
        sys.executable,
        str(PROJECT_DIR / "pending_execution.py"),
        "--state",
        str(PROJECT_DIR / "data" / "pending_execution.json"),
        "--output",
        str(PROJECT_DIR / "data" / "execution_ready.json"),
        "--commit",
        str(PROJECT_DIR / "data" / "data_commit.json"),
        "--lock",
        str(PROJECT_DIR / "data" / ".daily_pipeline.lock"),
        '--monitor-execution-id', invocation_id,
        '--monitor-result', str(result_path),
    ]
    environment = request_environment('critical', '15m-monitor')
    started = time.time()
    result = subprocess.run(command, cwd=PROJECT_DIR, timeout=180, env=environment)
    if result.returncode == 2:
        # A 4H scan normally holds the publication lock for several minutes.
        # Persist one deferral and let latest-slot recovery retry; contention
        # neither consumes a successful check nor creates a failure alert.
        return {'status': 'busy', 'retry_at': time.time() + 60}
    if result.returncode not in (0, 3):
        raise RuntimeError(f"15m execution watcher exited with status {result.returncode}")
    return _read_execution_monitor_result(result_path, invocation_id, started, result.returncode)


def observe_waiting_research() -> None:
    # Research network work cannot delay recording or recovering live checks.
    result = subprocess.run([sys.executable, str(PROJECT_DIR/'waiting_comparison.py'),
                             '--directory', str(PROJECT_DIR/'data'), '--observe'], cwd=PROJECT_DIR, timeout=180,
                             env=request_environment('research', 'waiting-observations'))
    if result.returncode:
        raise RuntimeError(f'waiting experiment observation failed: {result.returncode}')


def run_strategy_research() -> None:
    """Isolated research job: bounded market fetches, no live exchange orders."""
    result=subprocess.run([sys.executable,str(PROJECT_DIR/'strategy_research.py'),
                           '--directory',str(PROJECT_DIR/'data')],cwd=PROJECT_DIR,timeout=900,
                           env=request_environment('research', 'strategy-research'))
    if result.returncode:
        raise RuntimeError(f'research job failed: {result.returncode}')
    run_waiting_research()
    refresh_exit_stress(PROJECT_DIR / 'data')


def refresh_exit_stress(directory: Path) -> None:
    """Run after the existing 4h research job. A gap is not a failed scan."""
    report = directory / 'exit_stress_report.json'
    try:
        result = subprocess.run(
            [sys.executable, str(PROJECT_DIR / 'scripts' / 'compare_exits.py'),
             '--directory', str(directory), '--output-dir', str(directory), '--compact'],
            cwd=PROJECT_DIR, timeout=180, capture_output=True)
        # Exit 3 is a valid coverage report, including missing mature quotes.
        if result.returncode not in (0, 3):
            raise RuntimeError(f'exit stress failed ({result.returncode})')
        if result.returncode == 3:
            logging.warning('Incomplete READY archive. See exit_stress_report.json for coverage.')
    except (OSError, subprocess.TimeoutExpired, RuntimeError) as exc:
        # Do not leave yesterday's successful result on screen or retry deliveries.
        atomic_write_json(report, {'status': 'error', 'error_type': type(exc).__name__,
                                   'as_of': datetime.now(ZoneInfo('UTC')).isoformat(),
                                   'promotion_allowed': False, 'experiments': {}})
        logging.warning('Exit stress unavailable (%s)', type(exc).__name__)


def run_waiting_research() -> None:
    """Label maturity/coverage refresh; does not rerun or send the 4H ranking."""
    result = subprocess.run([sys.executable, str(PROJECT_DIR/'waiting_comparison.py'),
                             '--directory', str(PROJECT_DIR/'data')], cwd=PROJECT_DIR, timeout=900,
                             env=request_environment('research', 'waiting-labels'))
    if result.returncode:
        raise RuntimeError(f'waiting comparison failed: {result.returncode}')


def run_nav_research(family: str = 'quality') -> None:
    """Read-only market data and independent hypothetical NAV, no orders."""
    result=subprocess.run([sys.executable,str(PROJECT_DIR/'research_nav.py'),
                           '--directory',str(PROJECT_DIR/'data'), '--family', family],
                          cwd=PROJECT_DIR,timeout=900,
                           env=request_environment('research', 'nav-'+family))
    if result.returncode:
        raise RuntimeError(f'NAV research failed: {result.returncode}')


def recover_postprocess(phase: str) -> None:
    """Committed snapshots retry independently without acquiring the scan lock."""
    from pipeline_postprocess import recover_postprocess as recover
    results = recover(PROJECT_DIR / 'data', phase=phase, limit=1)
    for result in results:
        status = result.get('status')
        if status == 'retry_pending' and result.get('error_type') == 'ResearchWorkPending':
            # Bounded queue progress is expected work, not a failure alert.
            continue
        if status not in {'expired', 'superseded', 'blocked', 'retry_pending'}:
            continue
        execution_id = result['execution_id']
        label = 'Telegram 通知' if result['phase'] == 'telegram' else '研究更新'
        explanation = {
            'expired': '資料已超過通知時效，保留未交付紀錄；不把舊訊號當成新通知。',
            'superseded': '已有較新掃描，舊通知已停止重送。',
            'blocked': '來源完整性檢查未通過，需要檢查。',
            'retry_pending': '暫時失敗，已保留待重試工作；不重跑選幣掃描。',
        }[status]
        # A superseded notification is normal if a newer scan is available.
        if status != 'superseded':
            queue_alert(PROJECT_DIR / 'data', f'postprocess:{execution_id}:{result["phase"]}:{status}',
                        f'⚠️ {label}：{explanation}')


def run_early_warning() -> None:
    """Independent alert snapshots; never writes pending/READY or holds the 4H lock."""
    result = subprocess.run([sys.executable, str(PROJECT_DIR / 'early_warning.py'),
                             '--directory', str(PROJECT_DIR / 'data'), '--notify'],
                            cwd=PROJECT_DIR, timeout=240,
                            env=request_environment('normal', 'early-warning'))
    if result.returncode not in (0, 2):
        raise RuntimeError(f'early warning scan failed: {result.returncode}')


def recover_early_warning_notifications() -> None:
    """Resume fresh frozen message parts without collecting market data."""
    result = subprocess.run([
        sys.executable, str(PROJECT_DIR / 'early_warning.py'),
        '--directory', str(PROJECT_DIR / 'data'), '--retry-notifications',
    ], cwd=PROJECT_DIR, timeout=45)
    if result.returncode not in (0, 2):
        raise RuntimeError(f'early warning notification retry failed: {result.returncode}')


def recover_notifications() -> None:
    """A failed delivery stream cannot prevent the other stream's retry."""
    errors = []
    for operation in (lambda: recover_postprocess('telegram'),
                      recover_early_warning_notifications):
        try:
            operation()
        except Exception as exc:
            errors.append(exc)
    if errors:
        raise errors[0]


def main() -> int:
    from strategy_core import validate_runtime
    implementation = validate_runtime()
    from pipeline_utils import STRATEGY_VERSION, project_code_version
    from strategy_policy import exit_policy_for_version
    runtime_strategy = {'strategy_version': STRATEGY_VERSION,
                        'code_version': project_code_version(),
                        'exit_policy': exit_policy_for_version(STRATEGY_VERSION)}
    # Keep the slot helper importable for tests and diagnostics even when the
    # optional runtime dependency is not installed on the development Mac.
    from apscheduler.schedulers.blocking import BlockingScheduler
    from apscheduler.triggers.cron import CronTrigger
    from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_MISSED
    from apscheduler.executors.pool import ThreadPoolExecutor

    timezone_name = os.environ.get("TZ", "Asia/Taipei")
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    # Market checks retain workers even if historical research or a slow
    # notification occupies its own executor after wake/recovery.
    scheduler = BlockingScheduler(timezone=timezone_name, executors={
        'default': ThreadPoolExecutor(3),
        'monitor': ThreadPoolExecutor(2),
        'research': ThreadPoolExecutor(2),
        'quality_nav': ThreadPoolExecutor(1),
        'delivery': ThreadPoolExecutor(1),
    })
    scheduler.add_job(
        run_pipeline,
        CronTrigger(
            hour=",".join(str(hour) for hour in RUN_HOURS),
            minute=0,
            second=5,
            timezone=timezone_name,
        ),
        id="binance-four-hourly-000005",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=None,
        replace_existing=True,
    )
    def heartbeat() -> None:
        from monitor_recovery import coverage_summary
        from notification_health import update_notification_health
        from binance_rate_limit import budget_snapshot
        now = datetime.now(ZoneInfo(timezone_name))
        monitor = read_state(PROJECT_DIR / 'data' / 'execution_monitor_health.json')
        last_success = monitor.get('last_success_epoch')
        atomic_write_json(PROJECT_DIR / 'data' / 'scheduler_status.json', {
            'status': 'running', 'pid': os.getpid(), 'timezone': timezone_name,
            'strategy_core': implementation,
            'runtime_strategy': runtime_strategy,
            'observed_at': now.isoformat(),
            'scan_completion_scope': 'data_committed; delivery and research have separate queues',
            'notification_health': update_notification_health(PROJECT_DIR / 'data', now),
            'api_budget': budget_snapshot(),
            'execution_monitor': {
                'last_success_age_seconds': max(0, now.timestamp()-last_success) if last_success else None,
                'stale': now.timestamp()-last_success > 1020 if last_success else None,
                'coverage_7d': coverage_summary(PROJECT_DIR / 'data', 'execution_monitor', 900,
                                               now=now.timestamp()),
            },
            'jobs': [{'id': job.id, 'next_run': str(getattr(job, 'next_run_time', None)),
                      'misfire_grace_time': job.misfire_grace_time,
                      'coalesce': job.coalesce, 'max_instances': job.max_instances}
                     for job in scheduler.get_jobs()],
        })
    scheduler.add_job(heartbeat, 'interval', seconds=30, id='scheduler-health',
                      **LATEST_MONITOR_JOB_OPTIONS)
    scheduler.add_job(recovery_tick, 'interval', seconds=60, id='report-recovery',
                      next_run_time=datetime.now(ZoneInfo(timezone_name)),
                      max_instances=1, coalesce=True, misfire_grace_time=None)
    def on_job_problem(event) -> None:
        if event.job_id == 'scheduler-health':
            return
        at = datetime.now(ZoneInfo(timezone_name))
        # One alert per job/hour; never expose exception text containing URLs.
        try:
            queue_alert(PROJECT_DIR / 'data', f'job:{event.job_id}:{at:%Y%m%d%H}',
                        job_problem_message(event, at, failed=event.code == EVENT_JOB_ERROR))
        except Exception:
            logging.exception('Could not persist scheduler alert')
    scheduler.add_listener(on_job_problem, EVENT_JOB_ERROR | EVENT_JOB_MISSED)
    scheduler.add_job(run_strategy_research,
                      CronTrigger(hour='0,4,8,12,16,20',minute=20,second=5,timezone=timezone_name),
                      id='strategy-research-4h',executor='research',max_instances=1,coalesce=True,misfire_grace_time=300)
    scheduler.add_job(run_nav_research,
                      CronTrigger(minute='2,17,32,47',second=5,timezone=timezone_name),
                      kwargs={'family': 'quality'}, id='research-nav-15m',executor='quality_nav',
                      max_instances=1,coalesce=True,misfire_grace_time=300)
    scheduler.add_job(run_nav_research,
                      CronTrigger(minute='9,24,39,54',second=5,timezone=timezone_name),
                      kwargs={'family': 'timing'}, id='research-nav-timing-15m',executor='research',
                      max_instances=1,coalesce=True,misfire_grace_time=300)
    scheduler.add_job(run_waiting_research,
                      CronTrigger(minute=7,second=5,timezone=timezone_name),
                      id='waiting-labels-hourly', executor='research', **WAITING_LABEL_JOB_OPTIONS)
    scheduler.add_job(recover_notifications, 'interval', seconds=60,
                      id='notification-recovery',
                      executor='delivery', **LATEST_MONITOR_JOB_OPTIONS)
    scheduler.add_job(recover_postprocess,
                      CronTrigger(minute='*/5', second=5, timezone=timezone_name),
                      kwargs={'phase': 'research'}, id='pipeline-research-recovery',
                      executor='research', **LATEST_MONITOR_JOB_OPTIONS)
    scheduler.add_job(run_early_warning,
                      CronTrigger(minute='*/5', second=40, timezone=timezone_name),
                      id='early-warning-5m', **LATEST_MONITOR_JOB_OPTIONS)
    scheduler.add_job(recover_execution_monitor, 'interval', seconds=60,
                      id='execution-monitor-recovery',
                      executor='monitor',
                      next_run_time=datetime.now(ZoneInfo(timezone_name)),
                      **LATEST_MONITOR_JOB_OPTIONS)
    scheduler.add_job(observe_waiting_research,
                      CronTrigger(minute='0,15,30,45', second=50, timezone=timezone_name),
                      id='waiting-observations-15m', executor='research', **LATEST_MONITOR_JOB_OPTIONS)
    scheduler.add_job(
        run_execution_watcher,
        CronTrigger(
            minute="0,15,30,45",
            second=20,
            timezone=timezone_name,
        ),
        id="binance-execution-watcher-15m",
        executor='monitor',
        **LATEST_MONITOR_JOB_OPTIONS,
        replace_existing=True,
    )
    slots = ", ".join(f"{hour:02d}:00:05" for hour in RUN_HOURS)
    print(
        f"scheduler ready: 4H ({slots}, {timezone_name}) + 15m execution watcher + 1H/5m early warning",
        flush=True,
    )
    with exclusive_lock(PROJECT_DIR / 'data' / '.scheduler.lock'):
        scheduler.start()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
