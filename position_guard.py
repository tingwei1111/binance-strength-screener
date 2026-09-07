"""Fast, restartable MARK_PRICE protection with executable perpetual bid fills.

REST polling is explicitly not tick-perfect protection. Completed 1m mark
bars recover observed gaps; fills always use newly observed depth, never a
historical stop price. Only existing positions are queried.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3

from derivatives_enrichment import fetch_json, futures_url
from execution_audit import QuoteError, finite, utc_ms, validate_depth, quantity_fill
from pipeline_utils import atomic_write_json, parse_utc, exclusive_lock, PipelineBusyError
from position_manager import PositionManager


def now_utc():
    return datetime.now(timezone.utc)


def fetch_fast_json(url):
    return fetch_json(url, attempts=1, timeout_seconds=3)


def fresh_mark(symbol, *, fetcher=fetch_fast_json, clock=now_utc):
    raw = fetcher(futures_url('/fapi/v1/premiumIndex', symbol=symbol))
    received = clock()
    price, event = finite(raw.get('markPrice')), finite(raw.get('time'))
    if not price or price <= 0 or event is None or not -2 <= received.timestamp()-event/1000 <= 15:
        raise QuoteError('MARK_STALE_OR_INVALID')
    return {'symbol': symbol, 'mark_price': price, 'mark_price_fresh': True,
            'market_event_time': utc_ms(event), 'received_at': received.isoformat(), 'raw': raw}


def exit_quote(position, quantity, reason, *, fetcher=fetch_fast_json, clock=now_utc):
    requested = clock()
    depth = fetcher(futures_url('/fapi/v1/depth', symbol=position['symbol'], limit=5))
    received = clock()
    validate_depth(depth, received)
    # A post-decision request alone is insufficient if the exchange snapshot
    # is still old. Permit only clock tolerance, never a prior bar's quote.
    if float(depth.get('T', depth.get('E'))) / 1000 < requested.timestamp() - 2:
        raise QuoteError('EXIT_QUOTE_BEFORE_DECISION')
    fill = quantity_fill(depth, quantity, 'SELL')
    return {'exit_fill_price': fill['price'], 'exit_fill_time': received.isoformat(),
            'market_event_time': utc_ms(depth.get('T', depth.get('E'))),
            'received_at': received.isoformat(), 'decision_at': requested.isoformat(),
            'fill_at': received.isoformat(), 'exit_slippage_included': True,
            'exit_slippage_bps': fill['slippage_bps'], 'execution_model_version': fill['model_version'],
            'raw_exit_depth': depth, 'exit_quantity': quantity, 'exit_reason': reason}


GUARD_SCHEMA = '''
CREATE TABLE IF NOT EXISTS protection_state(
 position_id TEXT PRIMARY KEY, recovered_until_ms INTEGER NOT NULL, stop REAL NOT NULL);
CREATE TABLE IF NOT EXISTS protective_triggers(
 position_id TEXT PRIMARY KEY, reason TEXT NOT NULL, payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS protection_observations(
 position_id TEXT NOT NULL, market_time TEXT NOT NULL, payload TEXT NOT NULL,
 PRIMARY KEY(position_id, market_time));
'''


def settle_trigger(db, manager, position, pending, *, fetcher, clock):
    receipt = exit_quote(position, position['size_notional']/position['entry_price'], pending['reason'],
                         fetcher=fetcher, clock=clock)
    receipt.update(json.loads(pending['payload']))
    with db:
        db.execute('BEGIN IMMEDIATE')
        current = db.execute('SELECT * FROM positions WHERE position_id=?', (position['position_id'],)).fetchone()
        if current['status'] not in ('OPEN', 'REDUCE'):
            return False
        if current['size_notional'] != position['size_notional']:
            raise QuoteError('POSITION_CHANGED_DURING_EXIT_QUOTE')
        validate_depth(receipt['raw_exit_depth'], clock())
        manager.exit_executor = lambda *args: receipt
        return manager._close(dict(current), run_id='protect:'+position['position_id'],
                              event_time_utc=receipt['exit_fill_time'], price=None, reason=pending['reason']) is not None


def run_guard(directory: Path, *, fetcher=fetch_fast_json, clock=now_utc):
    database = directory/'binance_research.sqlite3'
    status = {'status': 'healthy', 'observed_at': clock().isoformat(), 'errors': [],
              'active_positions': 0, 'closed_positions': 0, 'mode': '15s REST + closed 1m recovery',
              'stop_trigger_source': 'MARK_PRICE'}
    if not database.exists():
        atomic_write_json(directory/'position_guard_status.json', status)
        return status
    with closing(sqlite3.connect(database, timeout=5)) as db:
        manager = PositionManager(db)
        db.executescript(GUARD_SCHEMA)
        positions = manager._active_positions()
        status['active_positions'] = len(positions)
        for position in positions:
            try:
                latched = db.execute('SELECT * FROM protective_triggers WHERE position_id=?', (position['position_id'],)).fetchone()
                if latched:
                    status['closed_positions'] += int(settle_trigger(db, manager, position, latched, fetcher=fetcher, clock=clock))
                    continue
                mark = fresh_mark(position['symbol'], fetcher=fetcher, clock=clock)
                stop = max(position['initial_stop'], position.get('trailing_stop') or 0)
                reason = 'HARD_STOP' if stop == position['initial_stop'] else 'TRAILING_ATR_STOP'
                saved = db.execute('SELECT * FROM protection_state WHERE position_id=?', (position['position_id'],)).fetchone()
                # Start at the first fully observed minute after entry / stop
                # revision. Never apply a newly raised stop to earlier bars.
                changes = db.execute("SELECT MAX(event_time_utc) FROM position_events WHERE position_id=? AND event_type='STOP_MOVED'",
                                     (position['position_id'],)).fetchone()[0]
                start = int(parse_utc(changes or position['entry_time_utc']).timestamp()*1000)
                cursor = ((start + 59999)//60000)*60000
                if saved and saved['stop'] == stop:
                    cursor = max(cursor, saved['recovered_until_ms'])
                end = int(clock().timestamp()*1000)//60000*60000
                trigger = None
                if mark['mark_price'] <= stop:
                    trigger = {'stop_trigger_source': 'MARK_PRICE', 'stop_trigger_time': mark['market_event_time'],
                               'stop_trigger_price': mark['mark_price'], 'path_ambiguous': False}
                if cursor < end and trigger is None:
                    bars = fetcher(futures_url('/fapi/v1/markPriceKlines', symbol=position['symbol'],
                                              interval='1m', startTime=cursor, endTime=end-1, limit=1000))
                    for bar in bars:
                        if int(bar[0]) != cursor or int(bar[6]) != cursor+59999 or int(bar[6]) >= end:
                            raise QuoteError('PROTECTION_RECOVERY_GAP')
                        low = finite(bar[3])
                        if low is None or low <= 0:
                            raise QuoteError('PROTECTION_RECOVERY_INVALID')
                        if low <= stop and trigger is None:
                            trigger = {'stop_trigger_source': 'MARK_PRICE_1M_RECOVERY',
                                       'stop_trigger_time': None, 'stop_trigger_price': None,
                                       'trigger_interval_start': utc_ms(cursor), 'trigger_interval_end': utc_ms(bar[6]),
                                       'observed_bar_low': low, 'path_ambiguous': True}
                            cursor += 60000
                            break  # Persist this trigger even if later history is missing.
                        cursor += 60000
                    if cursor < end and trigger is None:
                        status['errors'].append({'symbol': position['symbol'], 'reason': 'PROTECTION_RECOVERY_PENDING'})
                # Persist the trigger before attempting an executable exit;
                # failed depth or a restart cannot make the trigger disappear.
                with db:
                    db.execute('BEGIN IMMEDIATE')
                    current = db.execute('SELECT * FROM positions WHERE position_id=?', (position['position_id'],)).fetchone()
                    if current['status'] not in ('OPEN', 'REDUCE'):
                        continue
                    if max(current['initial_stop'], current['trailing_stop'] or 0) != stop:
                        raise QuoteError('STOP_CHANGED_DURING_OBSERVATION')
                    db.execute('INSERT OR REPLACE INTO protection_state VALUES(?,?,?)', (position['position_id'], cursor, stop))
                    db.execute('INSERT OR IGNORE INTO protection_observations VALUES(?,?,?)',
                               (position['position_id'], mark['market_event_time'], json.dumps(mark)))
                    if trigger:
                        trigger.update(effective_stop=stop, detected_at=clock().isoformat())
                        db.execute('INSERT OR IGNORE INTO protective_triggers VALUES(?,?,?)',
                                   (position['position_id'], reason, json.dumps(trigger)))
                pending = db.execute('SELECT * FROM protective_triggers WHERE position_id=?', (position['position_id'],)).fetchone()
                if pending:
                    status['closed_positions'] += int(settle_trigger(db, manager, dict(current), pending,
                                                                     fetcher=fetcher, clock=clock))
                else:
                    with db:
                        db.execute("UPDATE positions SET last_price=? WHERE position_id=? AND status IN ('OPEN','REDUCE')",
                                   (mark['mark_price'], position['position_id']))
            except Exception as exc:
                db.rollback()
                status['errors'].append({'symbol': position['symbol'], 'reason': str(exc)})
        status['status'] = 'degraded' if status['errors'] else 'healthy'
        status['observed_at'] = clock().isoformat()
        atomic_write_json(directory/'position_guard_status.json', status)
        active = manager._active_positions()
        atomic_write_json(directory/'position_state.json', {'active_positions': active, 'protection': status,
            'counts': {'open': sum(p['status']=='OPEN' for p in active),
                       'reduced': sum(p['status']=='REDUCE' for p in active),
                       'closed_this_run': status['closed_positions']}})
    return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, default=Path('data'))
    args = parser.parse_args()
    try:
        with exclusive_lock(args.directory/'.position_guard.lock'):
            result = run_guard(args.directory)
    except PipelineBusyError:
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
