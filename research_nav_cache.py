"""Append-only shared closed-bar inputs for research NAV, with explicit funding coverage.

No network I/O lives here. Legacy per-observation inputs remain authoritative;
new input manifests reference immutable bars and freeze their funding events.
"""
from __future__ import annotations

import json
import sqlite3
from typing import Any, Mapping

from pipeline_utils import canonical_sha256
from strategy_research import BAR_MS, validate_path, funding_cost

CACHE_SCHEMA = 'shared-market-v1'
MAX_RANGE_BARS = 1440  # below the mark endpoint's 1500-row truncation boundary


def initialize(db: sqlite3.Connection) -> None:
    db.executescript('''
      CREATE TABLE IF NOT EXISTS market_bars(
        symbol TEXT NOT NULL, kind TEXT NOT NULL, open_ms INTEGER NOT NULL,
        payload TEXT NOT NULL, PRIMARY KEY(symbol,kind,open_ms));
      CREATE TABLE IF NOT EXISTS market_funding(
        symbol TEXT NOT NULL, at_ms INTEGER NOT NULL, payload TEXT NOT NULL,
        PRIMARY KEY(symbol,at_ms));
      CREATE TABLE IF NOT EXISTS market_funding_coverage(
        id TEXT PRIMARY KEY, symbol TEXT NOT NULL, start_ms INTEGER NOT NULL,
        end_ms INTEGER NOT NULL);
      CREATE INDEX IF NOT EXISTS market_funding_coverage_symbol
        ON market_funding_coverage(symbol,start_ms,end_ms);
      CREATE TABLE IF NOT EXISTS nav_batch_state(id TEXT PRIMARY KEY,payload TEXT NOT NULL);
    ''')
    for table in ('market_bars', 'market_funding', 'market_funding_coverage'):
        for action in ('UPDATE', 'DELETE'):
            db.execute(f"CREATE TRIGGER IF NOT EXISTS immutable_{table}_{action} "
                       f"BEFORE {action} ON {table} BEGIN SELECT RAISE(ABORT,'immutable NAV market data'); END")


def _bar(row: Mapping[str, Any]) -> dict[str, Any]:
    result = {key: int(row[key]) for key in ('open_time', 'close_time')}
    result.update({key: float(row[key]) for key in ('open', 'high', 'low', 'close')})
    if result['open_time'] % BAR_MS or result['close_time'] + 1 != result['open_time'] + BAR_MS:
        raise ValueError('INVALID_BAR_CLOSE_TIME')
    return result


def store_range(db: sqlite3.Connection, symbol: str, start_ms: int, end_ms: int,
                data: Mapping[str, Any]) -> None:
    """Validate all three inputs before recording even an empty funding interval."""
    if end_ms % BAR_MS or end_ms <= start_ms:
        raise ValueError('INVALID_CACHE_RANGE')
    if not data.get('funding_checked') or int(data['through_ms']) < end_ms:
        raise ValueError('INCOMPLETE_INPUT_COVERAGE')
    bars = {kind: [_bar(row) for row in validate_path(data[kind], start_ms, end_ms)]
            for kind in ('bars', 'marks')}
    events = [{ 'fundingTime': int(row['fundingTime']),
                'markPrice': float(row['markPrice']), 'fundingRate': float(row['fundingRate'])}
              for row in data['funding'] if start_ms < int(row['fundingTime']) <= end_ms]
    funding_cost(events, start_ms, end_ms, 1)
    # A shared bar is first-observed and immutable. Never silently restate it
    # when a later legacy snapshot or provider response disagrees.
    with db:
        for kind, rows in bars.items():
            for row in rows:
                payload = json.dumps(row, sort_keys=True, allow_nan=False)
                key = (symbol, kind, row['open_time'])
                old = db.execute('SELECT payload FROM market_bars WHERE symbol=? AND kind=? AND open_ms=?', key).fetchone()
                if old and json.loads(old[0]) != row:
                    raise ValueError('CONFLICTING_CLOSED_BAR')
                db.execute('INSERT OR IGNORE INTO market_bars VALUES(?,?,?,?)', (*key, payload))
        for row in events:
            old = db.execute('SELECT payload FROM market_funding WHERE symbol=? AND at_ms=?',
                             (symbol, row['fundingTime'])).fetchone()
            if old and json.loads(old[0]) != row:
                raise ValueError('CONFLICTING_FUNDING_EVENT')
            db.execute('INSERT OR IGNORE INTO market_funding VALUES(?,?,?)',
                       (symbol, row['fundingTime'], json.dumps(row, allow_nan=False)))
        digest = canonical_sha256([CACHE_SCHEMA, symbol, start_ms, end_ms, events])
        db.execute('INSERT OR IGNORE INTO market_funding_coverage VALUES(?,?,?,?)',
                   (digest, symbol, start_ms, end_ms))


def load_range(db: sqlite3.Connection, symbol: str, start_ms: int, end_ms: int) -> dict[str, Any]:
    """Load cached rows once per symbol; coverage is (start_ms, end_ms]."""
    result: dict[str, Any] = {'bars': {}, 'marks': {}, 'funding': [], 'coverage': []}
    for kind, at, payload in db.execute(
            'SELECT kind,open_ms,payload FROM market_bars WHERE symbol=? AND open_ms>=? AND open_ms<?',
            (symbol, start_ms, end_ms)):
        result[kind][at] = json.loads(payload)
    result['funding'] = [json.loads(row[0]) for row in db.execute(
        'SELECT payload FROM market_funding WHERE symbol=? AND at_ms>? AND at_ms<=? ORDER BY at_ms',
        (symbol, start_ms, end_ms))]
    result['coverage'] = list(db.execute(
        'SELECT start_ms,end_ms FROM market_funding_coverage WHERE symbol=? AND end_ms>? AND start_ms<? ORDER BY start_ms,end_ms',
        (symbol, start_ms, end_ms)))
    return result


def covered(coverage: list, start_ms: int, end_ms: int) -> bool:
    through = start_ms
    for start, end in coverage:
        if end <= through:
            continue
        if start > through:
            return False
        through = end
        if through >= end_ms:
            return True
    return through >= end_ms


def missing_cells(data: Mapping[str, Any], start_ms: int, end_ms: int) -> list[int]:
    return [at for at in range(start_ms // BAR_MS * BAR_MS, end_ms, BAR_MS)
            if at not in data['bars'] or at not in data['marks']
            or not covered(data['coverage'], max(start_ms, at), at + BAR_MS)]


def assemble(data: Mapping[str, Any], start_ms: int, end_ms: int) -> dict[str, Any] | None:
    first = start_ms // BAR_MS * BAR_MS
    if missing_cells(data, start_ms, end_ms):
        return None
    return {'bars': [data['bars'][at] for at in range(first, end_ms, BAR_MS)],
            'marks': [data['marks'][at] for at in range(first, end_ms, BAR_MS)],
            'funding': [row for row in data['funding'] if start_ms < row['fundingTime'] <= end_ms],
            'funding_checked': True, 'through_ms': end_ms}


def input_manifest(symbol: str, start_ms: int, data: Mapping[str, Any]) -> dict[str, Any]:
    # Funding events are frozen here: a later response must not retroactively
    # turn an earlier successful empty endpoint response into a settlement.
    return {'input_schema': CACHE_SCHEMA, 'symbol': symbol, 'start_ms': start_ms,
            'through_ms': data['through_ms'], 'funding_checked': True,
            'funding': data['funding']}


def resolve_input(db: sqlite3.Connection, payload: Mapping[str, Any]) -> dict[str, Any]:
    if payload.get('input_schema') != CACHE_SCHEMA:
        return dict(payload)  # old immutable full-payload snapshots
    start, end = int(payload['start_ms']), int(payload['through_ms'])
    cached = load_range(db, payload['symbol'], start // BAR_MS * BAR_MS, end)
    result = assemble(cached, start, end)
    if result is None:
        raise ValueError('INCOMPLETE_SHARED_INPUT')
    result['funding'] = payload['funding']
    return result


def range_jobs(missing: Mapping[str, set[int]], quality: Mapping[str, set[int]]) -> list[dict[str, Any]]:
    """Merge overlapping observations into bounded symbol intervals."""
    jobs = []
    for symbol, cells in sorted(missing.items()):
        start = previous = None
        for at in sorted(cells):
            if start is not None and (at != previous + BAR_MS or at - start >= MAX_RANGE_BARS * BAR_MS):
                jobs.append(_job(symbol, start, previous + BAR_MS, quality))
                start = None
            if start is None:
                start = at
            previous = at
        if start is not None:
            jobs.append(_job(symbol, start, previous + BAR_MS, quality))
    return jobs


def _job(symbol: str, start: int, end: int, quality: Mapping[str, set[int]]) -> dict[str, Any]:
    return {'id': canonical_sha256([CACHE_SCHEMA, symbol, start, end]), 'symbol': symbol,
            'start_ms': start, 'end_ms': end,
            'quality': any(start <= at < end for at in quality.get(symbol, set()))}


def select_jobs(jobs: list[dict[str, Any]], previous: Mapping[str, int], limit: int) -> list[dict[str, Any]]:
    """Reserve up to a quarter for quality; give all other work a fair rotation."""
    ordered = sorted(jobs, key=lambda row: (previous.get(row['id'], 0),
                      not row['quality'], row['start_ms'], row['symbol'], row['id']))
    # A one-item budget rotates by last-attempt, so a failing quality job
    # cannot permanently consume the only slot.
    reserve = min(limit - 1, max(1, limit // 4)) if limit > 1 else 0
    chosen = [row for row in ordered if row['quality']][:reserve]
    chosen_ids = {row['id'] for row in chosen}
    return chosen + [row for row in ordered if row['id'] not in chosen_ids][:max(0, limit - len(chosen))]
