"""Persist scheduled attempts and Telegram alerts across sleep and restarts."""
from __future__ import annotations

import html
import json
import logging
import math
import os
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable

from pipeline_utils import PipelineBusyError, atomic_write_json, exclusive_lock, parse_utc


RATE_LIMIT_GRACE_SECONDS = 15
MAX_RATE_LIMIT_ATTEMPTS = 6


class PipelineRateLimited(RuntimeError):
    """A proven request deferral propagated across the pipeline subprocess."""

    def __init__(self, host: str, status: int, retry_at: float, *,
                 execution_id: str | None = None,
                 reason: str = 'binance_rate_limit'):
        if (host not in {'api.binance.com', 'fapi.binance.com'}
                or status not in (0, 418, 429)
                or not math.isfinite(retry_at)
                or reason not in {'binance_rate_limit', 'local_budget'}
                or (status == 0) != (reason == 'local_budget')):
            raise ValueError('invalid pipeline request deferral')
        self.host = host
        self.status = status
        self.retry_at = retry_at
        self.execution_id = execution_id
        self.reason = reason
        label = 'LOCAL_BUDGET' if status == 0 else f'HTTP_{status}'
        super().__init__(f'PIPELINE_DEFERRED_{label} host={host} retry_at={retry_at:.3f}')

    def retry_error(self) -> dict[str, Any]:
        return {'kind': self.reason, 'host': self.host,
                'http_status': self.status, 'retry_at': self.retry_at}


def _cooldowns(directory: Path) -> dict[str, Any]:
    from binance_rate_limit import cooldown_snapshot
    return cooldown_snapshot(state_path=os.environ.get('BINANCE_RATE_LIMIT_STATE')
                             or directory / 'binance_api_cooldown.json')


def _last_data_time(directory: Path) -> str:
    value = read_state(directory / 'data_commit.json').get('signal_bar_close_utc')
    return str(value) if value else '尚無已發布資料'


def grant_legacy_cooldown_recovery(directory: Path, slot: datetime, *,
                                   evidence: dict[str, Any], now: datetime) -> bool:
    """Grant one extra ordinary attempt only for an evidenced legacy failure.

    This explicit offline migration never infers a past failure from a current
    unrelated cooldown. The caller supplies its reviewed log source, and the
    persisted deadline must actually cover the exhausted attempt's start time.
    """
    host = evidence.get('host')
    with exclusive_lock(directory / '.scheduled_report.lock'):
        snapshot = _cooldowns(directory).get(host, {})
        if (slot != latest_slot(now) or not evidence.get('source')
                or any(snapshot.get(key) != evidence.get(key)
                       for key in ('status', 'retry_at', 'observed_at'))
                or snapshot.get('status') not in (418, 429)):
            return False
        path = directory / 'scheduler_runs.json'
        state = read_state(path)
        record = state.get(slot.isoformat(), {})
        if (record.get('status') != 'failed' or record.get('attempts') != 3
                or record.get('error') != 'RuntimeError'
                or record.get('legacy_cooldown_recovery')
                or committed_scan_for_slot(directory, slot)):
            return False
        try:
            last_attempt = datetime.fromisoformat(record['last_attempt']).timestamp()
        except (KeyError, ValueError, TypeError):
            return False
        if not snapshot['observed_at'] <= last_attempt <= snapshot['retry_at']:
            return False
        record.update(legacy_cooldown_recovery={**evidence, 'granted_at': now.isoformat()},
                      ordinary_attempt_limit=4, status='waiting_rate_limit',
                      next_retry_at=snapshot['retry_at'] + RATE_LIMIT_GRACE_SECONDS)
        atomic_write_json(path, state)
        return True


def latest_slot(now: datetime) -> datetime:
    slot = now.replace(hour=now.hour // 4 * 4, minute=0, second=5, microsecond=0)
    return slot if now >= slot else slot - timedelta(hours=4)


def read_state(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text()) if path.exists() else {}


def committed_scan_for_slot(directory: Path, slot: datetime) -> bool:
    """Confirm published lineage, independently of notification/research status.

    A status file alone is insufficient: the live commit must still match this
    execution and the expected closed 4H bar. Watcher commits can update the
    pending artifact hashes while retaining this execution lineage.
    """
    previous = read_state(directory / 'daily_pipeline_status.json')
    commit = read_state(directory / 'data_commit.json')
    execution_id = previous.get('execution_id')
    if not (execution_id and previous.get('data_commit_status') == 'committed'
            and previous.get('schedule', {}).get('expected_taipei') == slot.isoformat()
            and commit.get('status') == 'committed'
            and commit.get('execution_id') == execution_id):
        return False
    expected_close = slot.replace(second=0, microsecond=0) - timedelta(milliseconds=1)
    try:
        return (parse_utc(commit['signal_bar_close_utc']) == expected_close
                and parse_utc(previous['signal_bar_close_utc']) == expected_close)
    except (KeyError, TypeError, ValueError):
        return False


def queue_alert(directory: Path, key: str, message: str) -> None:
    # Separate locks prevent the scheduler listener from competing with scans.
    item = {'message': message, 'sent_at': None, 'attempts': 0}
    try:
        with exclusive_lock(directory / '.scheduler_alerts.lock'):
            path = directory / 'scheduler_alerts.json'
            state = read_state(path)
            state.setdefault(key, item)
            atomic_write_json(path, state)
    except PipelineBusyError:
        # A send can hold the lock during network I/O. Persist each concurrent
        # producer separately; the next flush merges by the original dedup key.
        atomic_write_json(directory / 'scheduler_alert_spool' / f'{uuid.uuid4().hex}.json',
                          {'key': key, 'item': item})


def flush_alerts(directory: Path, now: datetime,
                 sender: Callable[[str], Any] | None = None) -> None:
    """Retry undelivered alerts after network recovery; never print credentials."""
    try:
        with exclusive_lock(directory / '.scheduler_alerts.lock'):
            path = directory / 'scheduler_alerts.json'
            state = read_state(path)
            spooled = list((directory / 'scheduler_alert_spool').glob('*.json'))
            for pending in spooled:
                payload = read_state(pending)
                state.setdefault(payload['key'], payload['item'])
            if spooled:
                atomic_write_json(path, state)
                for pending in spooled:
                    pending.unlink()
            for item in state.values():
                if item.get('sent_at'):
                    continue
                if item.get('last_attempt') and (now - datetime.fromisoformat(item['last_attempt'])).total_seconds() < 300:
                    continue
                item['last_attempt'] = now.isoformat()
                item['attempts'] += 1
                try:
                    if sender is None:
                        from telegram_delivery import TelegramClient, read_config
                        config = read_config(directory.parent / '.telegram_config.json')
                        result = TelegramClient(config['bot_token']).send_html(config['chat_id'], html.escape(item['message']))
                    else:
                        result = sender(item['message'])
                    item.update(sent_at=now.isoformat(), message_id=(result or {}).get('message_id'), error=None)
                except Exception as exc:
                    item['error'] = type(exc).__name__
                    logging.warning('Scheduler alert deferred: %s', type(exc).__name__)
                atomic_write_json(path, state)
                # At most one network call per tick keeps recovery responsive.
                break
    except PipelineBusyError:
        return


def recover_latest(directory: Path, now: datetime,
                   operation: Callable[[datetime], None]) -> str:
    """Recover the latest slot with independent bounded error/deferral budgets.

    Cooldown checks never launch work or consume an attempt. A genuine request
    deferral during work is counted separately (at most six per slot), while
    ordinary failures and interrupted RUNNING attempts retain the three-attempt
    cap. The OS lock still spans the subprocess and publication deduplication.
    """
    slot = latest_slot(now)
    key = slot.isoformat()
    try:
        with exclusive_lock(directory / '.scheduled_report.lock'):
            path = directory / 'scheduler_runs.json'
            state = read_state(path)
            superseded = False
            for old_key, old_record in state.items():
                if old_key == key or old_record.get('status') not in {
                        'waiting_rate_limit', 'rate_limit_exhausted'}:
                    continue
                try:
                    is_older = datetime.fromisoformat(old_key) < slot
                except (TypeError, ValueError):
                    continue
                if is_older:
                    old_record.update(status='superseded', superseded_at=now.isoformat())
                    old_record.pop('next_retry_at', None)
                    superseded = True
            if superseded:
                atomic_write_json(path, state)
            record = state.get(key, {})
            if record.get('status') == 'success':
                return 'already_complete'
            # Publishing is the scan boundary. Delivery failures must not
            # repeat collection or replace already armed plans.
            if committed_scan_for_slot(directory, slot):
                state[key] = dict(record, status='success', source='existing_data_commit',
                                  completion_scope='data_committed', completed_at=now.isoformat())
                state[key].pop('next_retry_at', None)
                atomic_write_json(path, state)
                return 'already_complete'
            previous = read_state(directory / 'daily_pipeline_status.json')
            schedule = previous.get('schedule', {})
            if (not record and previous.get('status') == 'success'
                    and previous.get('telegram') == 'delivered_or_already_complete'
                    and schedule.get('expected_taipei') == key):
                state[key] = {'status': 'success', 'attempts': 0, 'source': 'existing_report'}
                atomic_write_json(path, state)
                return 'already_complete'

            attempts = int(record.get('attempts', 0))
            limit = 4 if record.get('legacy_cooldown_recovery') else 3
            deferrals = int(record.get('rate_limit_attempts', 0))
            if attempts >= limit:
                queue_alert(directory, 'exhausted:' + key,
                            f'❌ 幣安 {slot:%m/%d %H:%M} 已達 {limit} 次執行嘗試仍未成功，需要檢查；下一個 4H 時段仍會正常嘗試。'
                            f'最後資料收盤：{_last_data_time(directory)}。')
                return 'exhausted'
            if deferrals >= MAX_RATE_LIMIT_ATTEMPTS:
                record.update(status='rate_limit_exhausted')
                record.pop('next_retry_at', None)
                state[key] = record
                atomic_write_json(path, state)
                queue_alert(directory, 'rate_limit_exhausted:' + key,
                            f'❌ 幣安 {slot:%m/%d %H:%M} 已有 {MAX_RATE_LIMIT_ATTEMPTS} 次執行受到限流或本機額度限制，'
                            f'本時段停止重跑；下個 4H 時段再檢查。最後資料收盤：{_last_data_time(directory)}。')
                return 'rate_limit_exhausted'

            from binance_rate_limit import RateLimitStateError
            try:
                snapshot = _cooldowns(directory)
            except RateLimitStateError:
                # An unreadable shared gate cannot authorize more requests.
                record.update(status='blocked_rate_limit_state', error='RateLimitStateError')
                state[key] = record
                atomic_write_json(path, state)
                queue_alert(directory, 'rate_limit_state:' + key,
                            f'❌ 幣安 {slot:%m/%d %H:%M} 限流狀態無法讀取，已暫停 API 請求；'
                            '需檢查共用狀態檔，未消耗掃描嘗試次數。')
                return 'blocked_rate_limit_state'
            deadline = float(record.get('next_retry_at', 0))
            active = [(host, entry) for host, entry in snapshot.items()
                      if entry['retry_at'] + RATE_LIMIT_GRACE_SECONDS > now.timestamp()]
            if active:
                host, entry = max(active, key=lambda row: row[1]['retry_at'])
                candidate = entry['retry_at'] + RATE_LIMIT_GRACE_SECONDS
                if candidate >= deadline:
                    deadline = candidate
                    record['last_retry_error'] = {
                        'kind': 'binance_rate_limit', 'host': host,
                        'http_status': entry['status'], 'retry_at': entry['retry_at']}
            if deadline > now.timestamp():
                record.update(status='waiting_rate_limit', next_retry_at=deadline,
                              attempts=attempts, rate_limit_attempts=deferrals)
                state[key] = record
                atomic_write_json(path, state)
                retry_time = datetime.fromtimestamp(deadline, now.tzinfo)
                queue_alert(directory, f'deferred:{key}:{int(deadline)}',
                            f'⏸ 幣安 {slot:%m/%d %H:%M} 等待 API 限流／請求額度恢復；'
                            f'預計 {retry_time:%m/%d %H:%M:%S} 後由恢復排程重試。'
                            f'最後資料收盤：{_last_data_time(directory)}。等待不消耗一般失敗次數。')
                return 'waiting_rate_limit'
            if (record.get('status') != 'waiting_rate_limit'
                    and record.get('last_attempt')
                    and (now - datetime.fromisoformat(record['last_attempt'])).total_seconds() < 300):
                return 'cooldown'
            if (now - slot).total_seconds() > 300:
                queue_alert(directory, 'late:' + key,
                            f'⚠️ 幣安排程補跑：{slot:%m/%d %H:%M} 未成功完成，現在重新掃描最新已收盤 4H。較早漏跑時段不回填成當時訊號。')
            record = dict(record, status='running', attempts=attempts + 1,
                          rate_limit_attempts=deferrals, last_attempt=now.isoformat())
            record.pop('next_retry_at', None)
            state[key] = record
            atomic_write_json(path, state)
            try:
                operation(slot)
            except PipelineRateLimited as exc:
                # The request error is explicit and tied to this subprocess.
                # Do not infer it merely because another process was limited.
                deadline = max(now.timestamp(), exc.retry_at) + RATE_LIMIT_GRACE_SECONDS
                record.update(status='waiting_rate_limit', attempts=attempts,
                              rate_limit_attempts=deferrals + 1, next_retry_at=deadline,
                              last_retry_error=exc.retry_error(), error=type(exc).__name__)
                if exc.execution_id:
                    record['deferred_execution_id'] = exc.execution_id
                if record['rate_limit_attempts'] >= MAX_RATE_LIMIT_ATTEMPTS:
                    record.update(status='rate_limit_exhausted')
                    record.pop('next_retry_at', None)
                atomic_write_json(path, state)
                if record['status'] == 'rate_limit_exhausted':
                    queue_alert(directory, 'rate_limit_exhausted:' + key,
                                f'❌ 幣安 {slot:%m/%d %H:%M} 已有 {MAX_RATE_LIMIT_ATTEMPTS} 次執行受到限流或本機額度限制，'
                                f'本時段停止重跑；下個 4H 時段再檢查。最後資料收盤：{_last_data_time(directory)}。')
                    return 'rate_limit_exhausted'
                retry_time = datetime.fromtimestamp(deadline, now.tzinfo)
                queue_alert(directory, f'deferred:{key}:{int(deadline)}',
                            f'⏸ 幣安 {slot:%m/%d %H:%M} 因 API 限流／本機請求額度延後；'
                            f'預計 {retry_time:%m/%d %H:%M:%S} 後重試（本時段第 {deferrals + 1}/{MAX_RATE_LIMIT_ATTEMPTS} 次延期）。'
                            f'最後資料收盤：{_last_data_time(directory)}。')
                logging.warning('Scheduled report deferred for %s: %s', key, exc)
                return 'waiting_rate_limit'
            except Exception as exc:
                record.update(status='failed', error=type(exc).__name__)
                atomic_write_json(path, state)
                queue_alert(directory, 'failed:' + key,
                            f'❌ 幣安 {slot:%m/%d %H:%M} 報告執行失敗（{type(exc).__name__}）。系統每 5 分鐘重試，'
                            f'本時段最多 {limit} 次；詳細原因記錄於 scheduler.stderr.log。')
                if record['attempts'] >= limit:
                    queue_alert(directory, 'exhausted:' + key,
                                f'❌ 幣安 {slot:%m/%d %H:%M} 已連續失敗 {limit} 次，需要檢查；下一個 4H 時段仍會正常嘗試。')
                logging.exception('Scheduled report failed for %s', key)
                return 'failed'
            record.update(status='success', completion_scope='data_committed',
                          completed_at=datetime.now(now.tzinfo).isoformat())
            record.pop('next_retry_at', None)
            record.pop('error', None)
            atomic_write_json(path, state)
            # Actual delivery recovery is announced by notification health after
            # Telegram receipt verification, never just from scan completion.
            return 'success'
    except PipelineBusyError:
        return 'busy'
