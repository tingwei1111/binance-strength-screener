#!/usr/bin/env python3
"""Offline matched exits and cost/target stress for archived first READY quotes."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
import sys

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from exit_comparison import MODEL, STRESS_MODEL, compare_exits
from pipeline_utils import atomic_write_json, canonical_sha256
from research_experiment import attach_experiment, replay_contract, same_experiment
from strategy_policy import ONE_R_STRATEGY_VERSIONS, row_strategy_version
from strategy_research import BAR_MS, HORIZON_MS, replay, timestamp


def readonly(path: Path):
    db = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=10)
    db.execute('PRAGMA query_only = ON')
    db.execute('BEGIN')
    return db


def first_ready(db, cutoff):
    """Freeze the first READY before looking at outcome availability or P&L."""
    counts = Counter()
    first = {}
    # The scheduler can run before any candidate has created the ledger.
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='entry_observations'").fetchone():
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' "
                      "AND name NOT IN ('lifecycle_signals', 'lifecycle_events')").fetchone():
            raise ValueError('MISSING_OBSERVATIONS_TABLE')
        return first, Counter(unique_signals=0)
    for (payload,) in db.execute('SELECT payload FROM entry_observations ORDER BY at, rowid'):
        row = json.loads(payload)
        if row.get('status') != 'READY' or row.get('observation_phase') == 'allocation':
            continue
        counts['ready_snapshots'] += 1
        if row_strategy_version(row) not in ONE_R_STRATEGY_VERSIONS:
            counts['other_policy'] += 1
            continue
        if not all(row.get(field) is True for field in (
            'execution_ready', 'execution_quote_valid', 'entry_15m_confirmed', 'entry_policy_allowed'
        )) or row.get('experiment_quarantine'):
            counts['quarantined'] += 1
            continue
        row = attach_experiment(row)
        if (row.get('experiment_quarantine') or row['experiment']['timing_version'] != 'timing-v3'
                or not row['experiment']['execution_model'].startswith('perpetual-quantity-depth-v2+')):
            counts['quarantined'] += 1
            continue
        start = timestamp(row['quote_observed_utc'])
        if start > cutoff:
            counts['after_cutoff'] += 1
            continue
        signal = (row.get('lifecycle') or {}).get('signal_id') or row['candidate_id']
        key = row['experiment_id'], signal
        if key not in first or start < first[key][0]:
            first[key] = (start, row)
    counts['unique_signals'] = len(first)
    return first, counts


def captured_sample(db, row, start, cutoff):
    """Follow the immutable outcome -> market input digest. Never invent absent bars."""
    contract = replay_contract(row)
    outcome_id = canonical_sha256([contract['model_version'], row['experiment_id'],
                                   row['candidate_id'], start])
    found = db.execute('SELECT payload FROM replay_outcomes WHERE id=?', (outcome_id,)).fetchone()
    if not found:
        return None
    outcome = json.loads(found[0])
    if not same_experiment(outcome, row):
        raise ValueError('OUTCOME_EXPERIMENT_MISMATCH')
    digest = outcome['input_digest']
    source = db.execute('SELECT symbol,payload FROM research_inputs WHERE id=?', (digest,)).fetchone()
    if not source:
        return None
    market = json.loads(source[1])
    if source[0] != row['symbol'] or canonical_sha256(market) != digest:
        raise ValueError('RESEARCH_INPUT_DIGEST_MISMATCH')
    # The existing one-R replay is an independent check of the historical join.
    baseline = replay(row, market['bars'], market['funding'], cutoff)
    for field in ('signal_id','symbol','entry_ms','entry_price','initial_stop','exit_reason',
                  'model_version','exit_ms','execution_ambiguous'):
        if baseline[field] != outcome[field]:
            raise ValueError('BASELINE_MISMATCH:' + field)
    if not math.isclose(baseline['net_r'], outcome['net_r'], abs_tol=1e-12, rel_tol=1e-12):
        raise ValueError('BASELINE_NET_R_MISMATCH')
    return {'row': row, 'bars': market['bars'], 'funding': market['funding'],
            'funding_checked': True, 'through_ms': cutoff, 'input_digest': digest}


def run(directory: Path, *, now: datetime | None = None, compact: bool = False) -> dict:
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError('TIMEZONE_REQUIRED')
    cutoff = int(now.timestamp() * 1000)
    with closing(readonly(directory / 'signal_lifecycle.sqlite3')) as source:
        first, counts = first_ready(source, cutoff)
    groups = defaultdict(list)
    for (experiment, signal), (start, row) in first.items():
        groups[experiment].append((start, signal, row))
    reports = {}
    with closing(readonly(directory / 'strategy_research.sqlite3')) as db:
        for experiment, entries in sorted(groups.items()):
            samples, missing, pending = [], [], 0
            for start, signal, row in sorted(entries):
                if (start + HORIZON_MS + BAR_MS - 1) // BAR_MS * BAR_MS > cutoff:
                    pending += 1
                    continue
                sample = captured_sample(db, row, start, cutoff)
                if sample is None:
                    missing.append(signal)
                else:
                    samples.append(sample)
            # Never evaluate a subset chosen by the success of historical downloads.
            result = None
            if samples and not missing:
                result = compare_exits(samples)
                if compact:
                    result.pop('trades')
                    result['input_manifest_sha256'] = canonical_sha256(
                        [[s['row']['candidate_id'], s['input_digest']] for s in samples])
                else:
                    result['input_digests'] = [s['input_digest'] for s in samples]
            reports[experiment] = {
                'experiment': entries[0][2]['experiment'], 'unique_signals': len(entries),
                'pending_24h': pending, 'missing_mature_signals': missing,
                'status': 'incomplete_data' if missing else 'complete' if result else 'pending',
                'comparison': result,
            }
    status = ('incomplete_data' if counts['quarantined'] or any(r['missing_mature_signals'] for r in reports.values())
              else 'complete' if any(r['comparison'] for r in reports.values())
              else 'pending' if reports else 'no_ready')
    return {'model': MODEL, 'stress_model': STRESS_MODEL, 'compact': compact,
            'as_of': now.astimezone(timezone.utc).isoformat(), 'status': status,
            'population': 'First observed READY per signal, not proof of message delivery or execution',
            'promotion_allowed': False, 'audit': dict(counts), 'experiments': reports}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, default=Path('data'))
    parser.add_argument('--output-dir', type=Path, default=Path('output'))
    parser.add_argument('--compact', action='store_true',
                        help='Write only aggregate results to exit_stress_report.json')
    args = parser.parse_args()
    report = run(args.directory, compact=args.compact)
    target = args.output_dir / ('exit_stress_report.json' if args.compact else 'matched_exit_comparison.json')
    atomic_write_json(target, report)
    print(json.dumps({'path': str(target), 'status': report['status'], 'audit': report['audit'],
                      'experiments': {key: {'status': v['status'],
                                            'common_n': (v['comparison'] or {}).get('common_n')}
                                      for key, v in report['experiments'].items()}}))
    return 3 if report['status'] == 'incomplete_data' else 0


if __name__ == '__main__':
    raise SystemExit(main())
