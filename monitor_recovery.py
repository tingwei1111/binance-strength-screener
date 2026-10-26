"""Durable latest-slot recovery; missed slots are evidence, never backdated trades."""
from __future__ import annotations

import json
import math
import time
from datetime import datetime, timezone
from pathlib import Path

from pipeline_utils import atomic_write_json, exclusive_lock, PipelineBusyError


def coverage_summary(directory: Path, name: str, period: int, *, now: float,
                     days: int = 7, completion_grace: int = 120) -> dict:
    """Summarize observed callback coverage; missing slots remain unknown.

    Only due slots older than the completion grace enter the denominator.
    Duplicate successes, a partial current slot and future records cannot
    inflate coverage. The measured window never predates retained evidence.
    """
    path = directory / (name + '_coverage.jsonl')
    cutoff = int((now - completion_grace) // period) * period
    start = math.ceil((cutoff - days * 86400 + period) / period) * period
    seen, delays, invalid = set(), {}, 0
    if path.exists():
        with path.open() as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                    slot = int(row['checked_slot'])
                    completed = float(row['completed_epoch'])
                    if not math.isfinite(completed) or slot % period or completed < slot or completed > now:
                        continue
                    if slot <= cutoff:
                        seen.add(slot)
                        delay = completed - slot
                        delays[slot] = min(delays.get(slot, delay), delay)
                except (ValueError, TypeError, KeyError):
                    invalid += 1
    if not seen:
        return {'status': 'unavailable', 'coverage_ratio': None, 'expected_slots': 0,
                'successful_slots': 0, 'missing_slots': None, 'invalid_records': invalid}
    start = max(start, min(seen))
    successes = {s for s in seen if start <= s <= cutoff}
    expected = max(0, (cutoff - start) // period + 1)
    values = sorted(delays[s] for s in successes)
    return {'status': 'observed', 'window_start_epoch': start, 'window_end_epoch': cutoff,
            'expected_slots': expected, 'successful_slots': len(successes),
            'missing_slots': expected - len(successes),
            'coverage_ratio': len(successes) / expected if expected else None,
            'completion_lag_p50_seconds': values[(len(values)-1)//2] if values else None,
            'completion_lag_p90_seconds': values[int((len(values)-1)*.9)] if values else None,
            'completion_grace_seconds': completion_grace, 'invalid_records': invalid,
            'scope': 'deduplicated successful callbacks; not candidate or fill coverage'}


def run_latest(directory: Path, name: str, period: int, callback, *, force=False,
               clock=time.time):
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / (name + '_health.json')
    try:
        with exclusive_lock(directory / ('.' + name + '_recovery.lock')):
            now = clock()
            slot = int(now // period) * period
            state = json.loads(path.read_text()) if path.exists() else {}
            if not force and state.get('status') == 'success' and state.get('last_success_slot', -1) >= slot:
                return 'current'
            retry_at = state.get('retry_at')
            if isinstance(retry_at, (int, float)) and math.isfinite(retry_at) and now < retry_at:
                return 'cooldown'
            if not force and now - state.get('last_attempt_epoch', 0) < 60:
                return 'cooldown'
            previous = state.get('last_success_slot')
            state.update(status='running', last_attempt_epoch=now, attempt_slot=slot,
                         observed_at=datetime.fromtimestamp(now, timezone.utc).isoformat())
            atomic_write_json(path, state)
            try:
                result = callback()
            except Exception as exc:
                # Persist only the exception type: messages can contain URLs/secrets.
                state.update(status='retry_pending', error_type=type(exc).__name__)
                atomic_write_json(path, state)
                raise
            if isinstance(result, dict) and result.get('status') in {'busy', 'partial', 'unavailable'}:
                completed = clock()
                deadline = result.get('retry_at')
                if not isinstance(deadline, (int, float)) or not math.isfinite(deadline):
                    deadline = completed + 60
                deadline = max(completed + 60, deadline)
                state.update(status='retry_pending', monitor_status=result['status'],
                             monitoring=result, retry_at=deadline,
                             next_retry_utc=datetime.fromtimestamp(deadline, timezone.utc).isoformat(),
                             last_callback_duration_seconds=max(0, completed-now), error_type=None)
                atomic_write_json(path, state)
                return 'busy' if result['status'] == 'busy' else 'retry_pending'
            missed = max(0, (slot - previous) // period - 1) if previous is not None else None
            completed = clock()
            record = dict(started_epoch=now, completed_epoch=completed, checked_slot=slot,
                          started_lag_seconds=now-slot,
                          completed_lag_seconds=completed-slot,
                          callback_duration_seconds=max(0, completed-now),
                          previous_success_slot=previous, missed_slots=missed,
                          scope='latest market only; gap slots were not executed')
            with (directory / (name + '_coverage.jsonl')).open('a') as stream:
                stream.write(json.dumps(record) + '\n')
            state.update(status='success', last_success_slot=slot, last_success_epoch=clock(),
                         last_gap_slots=missed, last_started_lag_seconds=now-slot,
                         last_completed_lag_seconds=completed-slot,
                         last_callback_duration_seconds=max(0, completed-now), error_type=None,
                         monitor_status=result.get('status') if isinstance(result, dict) else None,
                         monitoring=result if isinstance(result, dict) else None,
                         retry_at=None, next_retry_utc=None)
            atomic_write_json(path, state)
            return 'success'
    except PipelineBusyError:
        return 'busy'
