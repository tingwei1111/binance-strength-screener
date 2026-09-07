#!/usr/bin/env python3
"""Container scheduler for the four-hourly Asia/Taipei pipeline."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import time
import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pipeline_utils import atomic_write_json, exclusive_lock

PROJECT_DIR = Path(__file__).resolve().parent
RUN_HOURS = (0, 4, 8, 12, 16, 20)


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
    timezone_name = os.environ.get("TZ", "Asia/Taipei")
    command = [
        sys.executable,
        str(PROJECT_DIR / "run_daily_pipeline.py"),
    ]
    if scheduled:
        command.extend(['--expected-local-time',expected_local_slot(timezone_name)])
    command.extend([
        "--assumed-leverage",
        os.environ.get("ASSUMED_LEVERAGE", "1"),
        "--maintenance-margin-rate",
        os.environ.get("MAINTENANCE_MARGIN_RATE", "0.005"),
        "--minimum-liquidation-buffer-pct",
        os.environ.get("MINIMUM_LIQUIDATION_BUFFER_PCT", "0.5"),
    ])
    result = subprocess.run(command, cwd=PROJECT_DIR)
    if result.returncode != 0:
        raise RuntimeError(f"4H pipeline exited with status {result.returncode}")
    # The 00/15/30/45 watcher may have met the scan's shared lock. Recheck as
    # soon as the newly published candidates become available.
    run_execution_watcher()


def run_execution_watcher() -> None:
    """Refresh armed 4H candidates on every 15-minute boundary."""
    command = [
        sys.executable,
        str(PROJECT_DIR / "pending_execution.py"),
        "--notify",
        "--state",
        str(PROJECT_DIR / "data" / "pending_execution.json"),
        "--output",
        str(PROJECT_DIR / "data" / "execution_ready.json"),
        "--ranking",
        str(PROJECT_DIR / "data" / "binance_strength_ranking.json"),
        "--derivatives",
        str(PROJECT_DIR / "data" / "binance_derivatives_top50.json"),
        "--database",
        str(PROJECT_DIR / "data" / "binance_research.sqlite3"),
        "--position-output",
        str(PROJECT_DIR / "data" / "position_state.json"),
        "--commit",
        str(PROJECT_DIR / "data" / "data_commit.json"),
        "--lock",
        str(PROJECT_DIR / "data" / ".daily_pipeline.lock"),
    ]
    result = subprocess.run(command, cwd=PROJECT_DIR)
    # A busy pipeline is retriable, not a lost 15m tick. This worker has its
    # own max_instances=1 and the pipeline invokes it after publication too.
    for _ in range(12):
        if result.returncode != 2:
            break
        time.sleep(5)
        result = subprocess.run(command, cwd=PROJECT_DIR)
    if result.returncode != 0:
        raise RuntimeError(f"15m execution watcher exited with status {result.returncode}")


def run_strategy_research() -> None:
    """Isolated research job: bounded market fetches, no live exchange orders."""
    result=subprocess.run([sys.executable,str(PROJECT_DIR/'strategy_research.py'),
                           '--directory',str(PROJECT_DIR/'data')],cwd=PROJECT_DIR)
    if result.returncode:
        raise RuntimeError(f'research job failed: {result.returncode}')


def run_position_guard() -> None:
    result = subprocess.run([sys.executable, str(PROJECT_DIR/'position_guard.py'),
                             '--directory', str(PROJECT_DIR/'data')], cwd=PROJECT_DIR)
    if result.returncode not in (0, 2):
        raise RuntimeError(f'position protection failed: {result.returncode}')


def main() -> int:
    # Keep the slot helper importable for tests and diagnostics even when the
    # optional runtime dependency is not installed on the development Mac.
    from apscheduler.schedulers.blocking import BlockingScheduler
    from apscheduler.triggers.cron import CronTrigger

    timezone_name = os.environ.get("TZ", "Asia/Taipei")
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    scheduler = BlockingScheduler(timezone=timezone_name)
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
        misfire_grace_time=300,
        replace_existing=True,
    )
    def heartbeat() -> None:
        atomic_write_json(PROJECT_DIR / 'data' / 'scheduler_status.json', {
            'status': 'running', 'pid': os.getpid(), 'timezone': timezone_name,
            'observed_at': datetime.now(ZoneInfo(timezone_name)).isoformat(),
            'jobs': [{'id': job.id, 'next_run': str(getattr(job, 'next_run_time', None))}
                     for job in scheduler.get_jobs()],
        })
    scheduler.add_job(heartbeat, 'interval', seconds=30, id='scheduler-health')
    scheduler.add_job(run_position_guard, 'interval', seconds=15, id='position-protection-15s',
                      max_instances=1, coalesce=True, misfire_grace_time=15)
    scheduler.add_job(run_strategy_research,
                      CronTrigger(hour='0,4,8,12,16,20',minute=20,second=5,timezone=timezone_name),
                      id='strategy-research-4h',max_instances=1,coalesce=True,misfire_grace_time=300)
    scheduler.add_job(
        run_execution_watcher,
        CronTrigger(
            minute="0,15,30,45",
            second=20,
            timezone=timezone_name,
        ),
        id="binance-execution-watcher-15m",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=120,
        replace_existing=True,
    )
    slots = ", ".join(f"{hour:02d}:00:05" for hour in RUN_HOURS)
    print(
        f"scheduler ready: 4H ({slots}, {timezone_name}) + 15m execution watcher",
        flush=True,
    )
    with exclusive_lock(PROJECT_DIR / 'data' / '.scheduler.lock'):
        scheduler.start()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
