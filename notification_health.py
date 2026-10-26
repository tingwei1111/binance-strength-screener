"""Report data freshness and delivery separately from process heartbeat."""
from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
import re

from pipeline_utils import atomic_write_json, exclusive_lock, parse_utc, PipelineBusyError
from scheduler_recovery import latest_slot, read_state, queue_alert


def report_health(directory: Path, now: datetime) -> dict:
    slot = latest_slot(now)
    key = slot.isoformat()
    journal = read_state(directory / 'scheduler_runs.json').get(key, {})
    commit = read_state(directory / 'data_commit.json')
    universe = read_state(directory / 'binance_universe.json').get('metadata', {})
    execution_id = str(commit.get('execution_id') or '')
    delivery = {}
    if re.fullmatch(r'[A-Za-z0-9_-]+', execution_id):
        delivery = read_state(directory / 'pipeline_postprocess' / execution_id / 'telegram.json')
    expected_close = slot.replace(second=0) - timedelta(milliseconds=1)
    try:
        fresh = (commit.get('status') == 'committed'
                 and parse_utc(commit['signal_bar_close_utc']) == expected_close
                 and universe.get('execution_id') == execution_id
                 and 0 <= (now - parse_utc(universe['snapshot_utc'])).total_seconds() < 4 * 3600)
    except (KeyError, ValueError, TypeError):
        fresh = False
    if fresh and delivery.get('status') == 'success':
        status = 'healthy'
    elif journal.get('status') in {'waiting_rate_limit', 'waiting_budget', 'rate_limited'}:
        status = 'waiting_rate_limit'
    elif (now - slot).total_seconds() <= 180:
        status = 'pending'
    elif not fresh:
        status = 'data_stale'
    else:
        status = 'delivery_pending'
    early = read_state(directory / 'early_warning.json')
    return {
        'observed_at': now.isoformat(), 'status': status,
        'expected_slot': key, 'execution_id': execution_id,
        'last_source_utc': universe.get('snapshot_utc'),
        'data_fresh': fresh, 'telegram_status': delivery.get('status', 'unknown'),
        'telegram_completed_utc': delivery.get('completed_utc'),
        'scan_status': journal.get('status', 'unknown'),
        'next_retry_at': journal.get('next_retry_at'),
        'early_warning_status': early.get('status', 'unknown'),
        'early_warning_reason': early.get('reason'),
        'recovery_attempted': bool(journal.get('rate_limit_attempts')
                                   or journal.get('manual_recovery')
                                   or journal.get('legacy_rate_limit_recovery')
                                   or journal.get('legacy_cooldown_recovery')
                                   or journal.get('attempts', 0) > 1),
    }


def update_notification_health(directory: Path, now: datetime) -> dict:
    """Persist incidents; queue once, and confirm recovery only after delivery."""
    try:
        with exclusive_lock(directory / '.daily_pipeline.lock'):
            snapshot = report_health(directory, now)
    except PipelineBusyError:
        # Publication replaces several files under this lock. Do not diagnose
        # an inconsistent mixture, or wait behind the complete network scan.
        return dict(read_state(directory / 'notification_health.json'),
                    assessment_deferred=True, assessment_reason='publication_busy')
    try:
        with exclusive_lock(directory / '.notification_health.lock'):
            previous = read_state(directory / 'notification_health.json')
            incident = previous.get('incident_since')
            if snapshot['status'] not in {'healthy', 'pending'}:
                incident = incident or now.isoformat()
                # Cooldown-specific alerts include the exchange deadline in
                # scheduler_recovery. This alert explains prolonged stale data.
                if snapshot['status'] == 'data_stale':
                    queue_alert(directory, 'report-health:stale:' + incident,
                                '⚠️ 行情報告暫停更新\n'
                                f'最後資料時間（UTC）：{snapshot["last_source_utc"] or "未知"}\n'
                                '目前沒有新鮮資料可產生訊號；排程仍在運作。')
            elif snapshot['status'] == 'healthy' and (incident or snapshot['recovery_attempted']):
                queue_alert(directory, 'report-health:delivered:' + snapshot['execution_id'],
                            '✅ 行情報告已恢復\n'
                            f'最新資料時間（UTC）：{snapshot["last_source_utc"]}\n'
                            '新一輪 4H 資料已更新，Telegram 報告已確認送達。')
                incident = None
            snapshot['incident_since'] = incident
            atomic_write_json(directory / 'notification_health.json', snapshot)
    except PipelineBusyError:
        pass
    return snapshot
