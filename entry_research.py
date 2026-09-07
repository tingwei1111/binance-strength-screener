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
from execution_audit import decision_trace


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


def build_report(database: Path, output: Path) -> None:
    """Report observed diagnostics; no fabricated fill probability or forward IC."""
    with closing(sqlite3.connect(database, timeout=30)) as db, db:
        # Keep the count and latest snapshots in the same read transaction.
        db.execute('BEGIN')
        observation_count = db.execute('SELECT COUNT(*) FROM entry_observations').fetchone()[0]
        rows = db.execute('''
            SELECT signal_id, payload FROM entry_observations AS observation
            WHERE rowid = (
                SELECT rowid FROM entry_observations AS latest
                WHERE latest.signal_id = observation.signal_id
                ORDER BY at DESC, rowid DESC LIMIT 1
            )
            ORDER BY at, rowid
        ''')
        latest = {signal_id: json.loads(payload) for signal_id, payload in rows}
    reasons = Counter(reason for row in latest.values() for reason in row.get('why_not', []))
    quality_rows = [row['breakout_quality'] for row in latest.values()
                    if (row.get('breakout_quality') or {}).get('status') == 'available']
    traces = {key: decision_trace(row) for key, row in latest.items()}
    atomic_write_json(output, {
        'schema_version': 1, 'generated_at': datetime.now(timezone.utc).isoformat(),
        'observation_count': observation_count, 'unique_signals': len(latest),
        'state_counts': dict(Counter(row.get('status', 'UNKNOWN') for row in latest.values())),
        'why_not_counts': dict(reasons),
        'decision_categories': dict(Counter(trace['category'] for trace in traces.values())),
        'candidate_paths': [{'signal_id': key, 'symbol': latest[key].get('symbol'),
                             'setup_category': latest[key].get('setup_category'),
                             'entry_costs': latest[key].get('entry_costs'), **trace}
                            for key, trace in traces.items()],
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
        'limitations': ['Observation counts alone do not validate a strategy; see the purged holdout report'],
    })
