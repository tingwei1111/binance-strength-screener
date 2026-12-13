"""Durable latest-slot recovery; missed slots are evidence, never backdated trades."""
from __future__ import annotations

import hashlib
import json
import math
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pipeline_utils import atomic_write_json, exclusive_lock, PipelineBusyError


def coverage_summary(directory: Path, name: str, period: int, *, now: float,
                     days: int = 7, completion_grace: int = 120,
                     since: float | None = None, include_missing: bool = False,
                     closed_slots_only: bool = False) -> dict:
    """Summarize observed callback coverage; missing slots remain unknown.

    Only due slots older than the completion grace enter the denominator.
    Duplicate successes, a partial current slot and future records cannot
    inflate coverage. The measured window never predates retained evidence.
    """
    path = directory / (name + '_coverage.jsonl')
    cutoff = int((now - completion_grace) // period) * period
    if closed_slots_only:
        # The watcher publishes its report before the scheduler records this
        # invocation's completion. An open slot is provisional even after grace.
        cutoff = min(cutoff, int(now // period) * period - period)
    lower_bound = cutoff - days * 86400 + period if since is None else since
    start = math.ceil(lower_bound / period) * period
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
    result = {'status': 'observed', 'window_start_epoch': start, 'window_end_epoch': cutoff,
            'expected_slots': expected, 'successful_slots': len(successes),
            'missing_slots': expected - len(successes),
            'coverage_ratio': len(successes) / expected if expected else None,
            'completion_lag_p50_seconds': values[(len(values)-1)//2] if values else None,
            'completion_lag_p90_seconds': values[int((len(values)-1)*.9)] if values else None,
            'completion_grace_seconds': completion_grace, 'invalid_records': invalid,
            'scope': 'deduplicated successful callbacks; not candidate or fill coverage'}
    if include_missing:
        result['missing_slot_epochs'] = sorted(set(range(start, cutoff + 1, period)) - successes)
    return result


def _timestamp(value):
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('missing timezone')
    return parsed.timestamp()


def is_monitor_symbol(symbol):
    if not isinstance(symbol, str) or not symbol.endswith('USDT'):
        return False
    base = symbol[:-4]
    return 1 <= len(base) <= 48 and base.isalnum() and base.upper() == base


def _published_windows(directory, start, now):
    """Load only the archived pending plans for bars intersecting the report.

    Supported execution policies cap plan TTL at four hours from bar close. The original
    pending artifact is immutable. A prepared archive alone is not a commit.
    """
    from execution_signals import SUPPORTED_STRATEGY_VERSIONS
    from strategy_policy import row_strategy_version

    earliest = start - timedelta(hours=4)
    day = earliest.date()
    publications = []
    invalid = 0
    verified_count = 0
    while day <= now.date():
        root = directory / 'history' / day.strftime('%Y/%m/%d')
        for archive in root.glob('*/*'):
            if archive.name.startswith('.') or not archive.is_dir():
                continue
            try:
                bar = datetime.strptime(archive.parent.name, '%Y%m%dT%H%M%S%fZ').replace(tzinfo=timezone.utc)
                if not earliest <= bar <= now:
                    continue
                job = json.loads((directory / 'pipeline_postprocess' / archive.name / 'job.json').read_bytes())
                if job['commit_status'] != 'committed':
                    continue
                commit = job['data_commit']
                published = _timestamp(commit['committed_utc'])
                if published > now.timestamp():
                    continue
                if (commit['status'] != 'committed' or commit['execution_id'] != archive.name
                        or _timestamp(commit['signal_bar_close_utc']) != bar.timestamp()):
                    raise ValueError('commit lineage mismatch')
                # A newer commit supersedes the preceding cohort even if this
                # archived payload is too old, incomplete, or another version.
                plans = []
                publications.append((published, plans))
                raw = (archive / 'pending_execution.json').read_bytes()
                expected = job['published_artifacts']['pending_execution.json']
                if len(raw) != expected['bytes'] or hashlib.sha256(raw).hexdigest() != expected['sha256']:
                    raise ValueError('pending snapshot mismatch')
                pending = json.loads(raw)
                if (pending['execution_id'] != archive.name
                        or _timestamp(pending['signal_bar_close_utc']) != bar.timestamp()
                        or pending['candidate_count'] != len(pending['candidates'])):
                    raise ValueError('pending lineage mismatch')
                version = pending['strategy_versions']['strategy_version']
                if version not in SUPPORTED_STRATEGY_VERSIONS:
                    continue
                if commit.get('versions', {}).get('strategy_version', version) != version:
                    raise ValueError('pending commit version mismatch')
                verified = []
                for row in pending['candidates']:
                    if row['status'] not in {'PENDING', 'READY'}:
                        continue
                    if row_strategy_version(row) not in (None, version):
                        raise ValueError('candidate strategy version mismatch')
                    if not is_monitor_symbol(row['symbol']):
                        raise ValueError('invalid symbol')
                    armed, expires = _timestamp(row['armed_utc']), _timestamp(row['expires_utc'])
                    if expires > bar.timestamp() + 4 * 3600:
                        raise ValueError('unsupported plan expiry')
                    verified.append((max(published, armed), expires, row['symbol']))
                plans.extend(verified)
                verified_count += 1
            except (KeyError, ValueError, OSError, TypeError, AttributeError, OverflowError):
                invalid += 1
        day += timedelta(days=1)
    publications.sort(key=lambda item: item[0])
    windows = []
    for index, (_, plans) in enumerate(publications):
        superseded = publications[index+1][0] if index+1 < len(publications) else now.timestamp()
        windows.extend((armed, min(expires, superseded), symbol) for armed, expires, symbol in plans)
    return windows, verified_count, invalid


def candidate_gap_report(directory, *, start, now, observations):
    """Match complete callback slots to planned windows and actual observations.

    Observations are (aware datetime, signal id, safe symbol, bool ready)
    from the same history read as the enclosing report. No readiness is
    inferred between samples or from a nominal publication window.
    """
    period = 900
    try:
        coverage = coverage_summary(directory, 'execution_monitor', period, now=now.timestamp(),
                                    since=start.timestamp(), include_missing=True, closed_slots_only=True)
    except OSError:
        coverage = {'status': 'unavailable', 'expected_slots': 0, 'missing_slots': None}
    if coverage['status'] != 'observed' or not coverage['expected_slots']:
        return {'status': 'unavailable', 'expected_slots': 0, 'missing_slots': None}
    missing = set(coverage.pop('missing_slot_epochs'))
    first, last = coverage['window_start_epoch'], coverage['window_end_epoch']
    archives, verified, invalid = _published_windows(directory, start, now)
    planned, observed, ready = defaultdict(set), defaultdict(set), defaultdict(set)
    for armed, end, symbol in archives:
        if end <= armed:
            continue
        lower = max(first, int(armed // period) * period)
        for slot in range(lower, min(last + period, math.ceil(end / period) * period), period):
            planned[slot].add(symbol)
    for at, _, symbol, is_ready in observations or ():
        if not is_monitor_symbol(symbol) or not start <= at <= now:
            continue
        slot = int(at.timestamp() // period) * period
        if first <= slot <= last:
            observed[slot].add(symbol)
            if is_ready:
                ready[slot].add(symbol)
    candidate_slots = set(planned) | set(observed)
    gaps = []
    for slot in sorted(missing):
        gaps.append({'slot_utc': datetime.fromtimestamp(slot, timezone.utc).isoformat(),
                     'planned_symbols': sorted(planned.get(slot, ())),
                     'observed_symbols': sorted(observed.get(slot, ())) if observations is not None else None,
                     'ready_symbols': sorted(ready.get(slot, ())) if observations is not None else None})
    has_sources = verified > 0 or observations is not None
    return {**coverage, 'window_basis': '15m slots wholly within the report window, excluding the open slot',
            'verified_archives': verified, 'invalid_archives': invalid,
            'history_available': observations is not None,
            'candidate_evidence_slots': len(candidate_slots) if has_sources else None,
            'missing_with_candidate_evidence': len(missing & candidate_slots) if has_sources else None,
            'missing_without_candidate_evidence': len(missing - candidate_slots),
            'observed_candidate_slots': len(observed) if observations is not None else None,
            'missing_with_candidate_observation': len(missing.intersection(observed)) if observations is not None else None,
            'observed_ready_slots': len(ready) if observations is not None else None,
            'missing_with_ready_observation': len(missing.intersection(ready)) if observations is not None else None,
            'gaps': gaps}


def format_candidate_gap_report(report):
    lines = ['', '## 候選計畫的 15 分鐘監控', '']
    if report.get('status') != 'observed':
        return lines + ['缺少可比對的監控成功紀錄。']
    lines += [f"起訖都在報告期間內且已結束的 {report['expected_slots']} 個 15 分鐘時段中，"
              f"{report['missing_slots']} 格沒有完整回呼。"]
    if report['candidate_evidence_slots'] is not None:
        lines.append(f"有候選證據的 {report['candidate_evidence_slots']} 格中，"
                     f"{report['missing_with_candidate_evidence']} 格沒有完整回呼。")
    if report['history_available']:
        lines.append(f"其中 {report['missing_with_candidate_observation']} 格仍有實際候選觀測，"
                     f"{report['missing_with_ready_observation']} 格留有 READY。")
    else:
        lines.append('候選逐筆紀錄缺失或不完整。')
    if not report['verified_archives']:
        lines.append('此區間缺少可核對的已發布計畫快照。')
    if report['missing_without_candidate_evidence']:
        lines.append(f"另有 {report['missing_without_candidate_evidence']} 個缺格缺少候選證據，"
                     "當時是否有候選仍待確認。")
    if report['invalid_archives']:
        lines.append(f"有 {report['invalid_archives']} 筆封存資料無法核對，候選證據可能低估。")
    details = [row for row in report['gaps'] if row['planned_symbols'] or row['observed_symbols']]
    if details:
        lines += ['', '| 缺格開始（UTC） | 已發布候選窗 | 實際觀測 | 其中曾 READY |', '|---|---|---|---|']
        for row in details:
            cells = [('、'.join(row[k]) or '無紀錄') if row[k] is not None else '未確認'
                     for k in ('planned_symbols', 'observed_symbols', 'ready_symbols')]
            lines.append(f"| {row['slot_utc']} | {' | '.join(cells)} |")
    lines += ['', '候選證據按時段去重，包含已發布的表定監控窗或當格實際觀測。'
              '表定窗可能提前失效，缺少觀測的時段無法推定 READY 或漏單。']
    return lines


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
