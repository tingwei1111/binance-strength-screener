"""Append-only 15m observations and automatic diagnostic shadow report."""
from __future__ import annotations

from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any, Mapping

from pipeline_utils import atomic_write_json, canonical_sha256
from execution_audit import QUOTE_MAX_AGE_SECONDS, decision_trace


HISTORICAL_SCOPE = 'last stored observation per signal; not current lifecycle or executable readiness'


def _parse_time(value: Any) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return parsed.astimezone(timezone.utc) if parsed.tzinfo is not None else None
    except (TypeError, ValueError):
        return None


def _current_status(row: Mapping[str, Any], saved: Mapping[str, Any] | None,
                    now: datetime) -> dict[str, Any]:
    """Project clock expiry for reporting without changing persisted state."""
    lifecycle = saved or row.get('lifecycle') or {}
    source = ('lifecycle_ledger' if saved else 'observation_lifecycle'
              if lifecycle else 'historical_observation_only')
    signal_state = lifecycle.get('signal_state')
    entry_state = lifecycle.get('entry_state')
    expiry_text = lifecycle.get('expires_at') or row.get('expires_utc')
    expiry = _parse_time(expiry_text)
    projected_expiry = False
    if signal_state == 'CLOSED':
        status = 'CLOSED'
    elif entry_state == 'ENTERED' or not lifecycle and row.get('status') == 'ENTERED':
        status = 'ENTERED'
    elif signal_state == 'INVALIDATED':
        status = 'REJECTED'
    elif signal_state == 'EXPIRED':
        status = 'EXPIRED'
    elif not lifecycle and row.get('status') in {'EXPIRED', 'REJECTED', 'CLOSED'}:
        status = row['status']
    elif expiry is not None and now >= expiry:
        status, signal_state, entry_state = 'EXPIRED', 'EXPIRED', 'MISSED'
        projected_expiry = True
    elif entry_state == 'READY' or not lifecycle and row.get('status') == 'READY':
        # Even a recent stored quote is not a new quote/portfolio validation.
        status = 'REQUIRES_RECHECK'
    elif lifecycle:
        status = 'OBSERVING' if row.get('status') == 'OBSERVING' else 'PENDING'
    else:
        status = row.get('status') if row.get('status') in {'EXPIRED', 'REJECTED', 'CLOSED'} else 'UNKNOWN'
    return {
        'status': status, 'signal_state': signal_state, 'entry_state': entry_state,
        'source': source, 'lifecycle_as_of': lifecycle.get('as_of_timestamp'),
        'expires_at': expiry_text, 'expiry_projected_at_report': projected_expiry,
        'execution_recheck_required': status == 'REQUIRES_RECHECK',
    }


def _quote_audit(row: Mapping[str, Any], now: datetime) -> dict[str, Any]:
    """Age a stored quote only; never authorize execution from this report."""
    observed = _parse_time(row.get('quote_observed_utc'))
    age = (now - observed).total_seconds() if observed is not None else None
    if observed is None:
        status = 'MISSING_TIMESTAMP'
    elif age < 0:
        status = 'FUTURE_TIMESTAMP'
    elif age > QUOTE_MAX_AGE_SECONDS:
        status = 'STALE_HISTORICAL_QUOTE'
    elif row.get('execution_quote_valid') is not True:
        status = 'UNVERIFIED_HISTORICAL_QUOTE'
    else:
        status = 'RECENT_HISTORICAL_QUOTE'
    return {'status': status, 'age_seconds': age,
            'can_authorize_execution': False}


def record_observations(database: Path, payload: Mapping[str, Any]) -> None:
    with closing(sqlite3.connect(database, timeout=30)) as db, db:
        db.executescript('''
          CREATE TABLE IF NOT EXISTS entry_observations(
            observation_id TEXT PRIMARY KEY, signal_id TEXT NOT NULL,
            at TEXT NOT NULL, payload TEXT NOT NULL);
          CREATE INDEX IF NOT EXISTS entry_observations_signal_at
            ON entry_observations(signal_id, at DESC);
          CREATE TRIGGER IF NOT EXISTS entry_observations_no_update BEFORE UPDATE ON entry_observations
            BEGIN SELECT RAISE(ABORT, 'immutable observation'); END;
          CREATE TRIGGER IF NOT EXISTS entry_observations_no_delete BEFORE DELETE ON entry_observations
            BEGIN SELECT RAISE(ABORT, 'immutable observation'); END;
        ''')
        for row in payload.get('candidates', []):
            at = row.get('last_checked_utc') or payload.get('checked_utc')
            if not at:
                continue
            signal_id = (row.get('lifecycle') or {}).get('signal_id') or row['candidate_id']
            db.execute('INSERT OR IGNORE INTO entry_observations VALUES (?,?,?,?)',
                       (canonical_sha256([signal_id, at, row.get('observation_phase', 'decision')]), signal_id, at, json.dumps(row)))


def _ready_events(db):
    """Sort only the matching keys and timestamps, not the full historical payloads."""
    try:
        rows = db.execute("""
            SELECT signal_id, at FROM entry_observations
            WHERE json_extract(payload, '$.status') = 'READY'
            ORDER BY at, rowid
        """)
    except sqlite3.OperationalError as exc:
        if 'no such function: json_' not in str(exc) and 'malformed JSON' not in str(exc):
            raise
        rows = ((key, at) for key, at, payload in db.execute(
            'SELECT signal_id, at, payload FROM entry_observations ORDER BY at,rowid')
            if json.loads(payload).get('status') == 'READY')
    yield from rows


def build_report(database: Path, output: Path, *, observed_at: datetime | None = None) -> None:
    """Report observed diagnostics; no fabricated fill probability or forward IC."""
    now = observed_at or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError('report observation time must include a timezone')
    now = now.astimezone(timezone.utc)
    with closing(sqlite3.connect(database.resolve().as_uri() + '?mode=ro', uri=True, timeout=30)) as db, db:
        # Historical observations and lifecycle state must share a read snapshot.
        db.execute('BEGIN')
        observation_count = db.execute('SELECT COUNT(*) FROM entry_observations').fetchone()[0]
        rows = db.execute('''
            SELECT signal_id, at, payload FROM entry_observations
            WHERE rowid IN (
                SELECT (SELECT rowid FROM entry_observations AS latest
                        WHERE latest.signal_id = ids.signal_id
                        ORDER BY at DESC, rowid DESC LIMIT 1)
                FROM (SELECT DISTINCT signal_id FROM entry_observations) AS ids
            )
            ORDER BY at, rowid
        ''')
        latest, latest_at = {}, {}
        for signal_id, at, payload in rows:
            latest[signal_id], latest_at[signal_id] = json.loads(payload), at
        has_lifecycle = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='lifecycle_signals'").fetchone()
        saved = ({key: json.loads(value) for key, value in db.execute('SELECT signal_id,payload FROM lifecycle_signals')}
                 if has_lifecycle else {})
        ever_ready: dict[str, dict[str, Any]] = {}
        for key, at in _ready_events(db):
            record = ever_ready.setdefault(key, {'signal_id': key, 'first_observed_at': at,
                                                 'last_observed_at': at, 'observation_count': 0})
            record['last_observed_at'] = at
            record['observation_count'] += 1
    reasons = Counter(reason for row in latest.values() for reason in row.get('why_not', []))
    quality_rows = [row['breakout_quality'] for row in latest.values()
                    if (row.get('breakout_quality') or {}).get('status') == 'available']
    traces = {key: decision_trace(row) for key, row in latest.items()}
    current = {key: _current_status(row, saved.get(key), now) for key, row in latest.items()}
    quote_audits = {key: _quote_audit(row, now) for key, row in latest.items()}
    atomic_write_json(output, {
        'schema_version': 2, 'generated_at': now.isoformat(),
        'observation_count': observation_count, 'unique_signals': len(latest),
        'state_counts_scope': HISTORICAL_SCOPE,
        'state_counts': dict(Counter(row.get('status', 'UNKNOWN') for row in latest.values())),
        'why_not_counts_scope': HISTORICAL_SCOPE,
        'why_not_counts': dict(reasons),
        'decision_categories_scope': HISTORICAL_SCOPE,
        'decision_categories': dict(Counter(trace['category'] for trace in traces.values())),
        'candidate_paths_scope': HISTORICAL_SCOPE + '; current_status is reported separately on each path',
        'candidate_paths': [{'signal_id': key, 'symbol': latest[key].get('symbol'),
                             'setup_category': latest[key].get('setup_category'),
                             'entry_costs': latest[key].get('entry_costs'), **trace,
                             'historical_status': latest[key].get('status', 'UNKNOWN'),
                             'historical_observed_at': latest_at[key],
                             'current_status': current[key]['status'],
                             'current_lifecycle': current[key],
                             'historical_quote_audit': quote_audits[key]}
                            for key, trace in traces.items()],
        'current_lifecycle': {
            'as_of': now.isoformat(), 'unique_signals': len(current),
            'scope': 'signals with observations; latest lifecycle with clock expiry projected read-only; not a live market or portfolio recheck',
            'state_counts': dict(Counter(row['status'] for row in current.values())),
            'signal_state_counts': dict(Counter(row['signal_state'] or 'UNKNOWN' for row in current.values())),
            'entry_state_counts': dict(Counter(row['entry_state'] or 'UNKNOWN' for row in current.values())),
            'expiry_projected_count': sum(row['expiry_projected_at_report'] for row in current.values()),
            'historical_pending_now_expired': sum(latest[key].get('status') == 'PENDING' and row['status'] == 'EXPIRED'
                                                for key, row in current.items()),
            'historical_ready_now_expired': sum(latest[key].get('status') == 'READY' and row['status'] == 'EXPIRED'
                                              for key, row in current.items()),
            'can_authorize_execution': False,
            'ready_quote_audit': {
                'scope': 'stored quote age for REQUIRES_RECHECK signals only; recent quotes still require execution validation',
                'max_age_seconds': QUOTE_MAX_AGE_SECONDS,
                'counts': dict(Counter(quote_audits[key]['status'] for key, row in current.items()
                                       if row['status'] == 'REQUIRES_RECHECK')),
            },
        },
        'ever_ready': {
            'scope': 'distinct signals ever observed with status READY; not fills or independent trades',
            'signal_count': len(ever_ready),
            'observation_count': sum(row['observation_count'] for row in ever_ready.values()),
            'signals': list(ever_ready.values()),
        },
        'breakout_quality_observations': {
            'population': 'latest observation per signal; diagnostics only, not outcome validation',
            'available_signals': len(quality_rows),
            'volume_expanded': sum(row.get('volume_expanded') is True for row in quality_rows),
            'close_near_high': sum(row.get('close_near_high') is True for row in quality_rows),
            'both': sum(row.get('volume_expanded') is True and row.get('close_near_high') is True
                        for row in quality_rows),
        },
        'entry_quality_scores': [{'signal_id': key, 'score': row.get('entry_quality_score'),
                                  'version': row.get('entry_quality_version')} for key, row in latest.items()],
        'strategy_research_report': 'strategy_research_report.json',
        'calibration_report': 'entry_quality_calibration.json',
        'limitations': [
            'Observation counts alone do not validate a strategy; see the purged holdout report',
            'Legacy state_counts, reasons and categories describe historical observations, not current lifecycle',
            'REQUIRES_RECHECK and recent stored quotes do not authorize execution; a fresh execution and portfolio check is required',
        ],
    })
