"""Prospective, matched 1R/2R paper exits. All market access is public and read-only."""
from __future__ import annotations

from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import time

from binance_rate_limit import research_request_scope
from derivatives_enrichment import fetch_json, futures_url
from binance_history_cache import _funding_rows
from entry_timing_shadow_settlement import _bars
from execution_risk import number, rounded, STOP_MARGIN_FRACTION
from pipeline_utils import atomic_write_json, canonical_sha256, exclusive_lock, parse_utc, PipelineBusyError
from research_accounting import (ACCOUNTING_VERSION, BAR_MS as BAR, DAY_MS as DAY, FEE_RATE,
                                 EXIT_SLIPPAGE, horizon_ms, settle_exit)
from top50_direction import BAR_MS as CONFIRM_INTERVAL

VERSION = 'paired-exits-v1'
DB = 'top50_paired_exits.sqlite3'
REPORT = 'top50_paired_exits.json'
QUOTE_WINDOW = 300_000
FEE = Decimal(str(FEE_RATE))
IMPACT = Decimal(str(EXIT_SLIPPAGE))
RISK = Decimal(5)
NOTIONAL = Decimal(1000)
COHORTS = ('top50', 'weak25')
ENDPOINT_ERRORS = (TypeError, KeyError, ValueError, OSError, RuntimeError, OverflowError, ArithmeticError)


def _iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat()


def _ms(timestamp):
    return int(parse_utc(timestamp).timestamp() * 1000)


def _get(endpoint, **params):
    return fetch_json(futures_url('/fapi/v1/' + endpoint, **params), attempts=1, timeout_seconds=8)


def _schema(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS study (version TEXT PRIMARY KEY, started_ms INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS scans (cohort TEXT, run TEXT, at_ms INTEGER, plan_count INTEGER,
        states TEXT, PRIMARY KEY (cohort, run, at_ms));
    CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, symbol TEXT, side INTEGER, anchor INTEGER,
        confirmed INTEGER, expires INTEGER, first_seen INTEGER, run TEXT, trigger TEXT, stop TEXT,
        status TEXT, detail TEXT, book TEXT, entry_ms INTEGER, entry TEXT, quantity TEXT,
        price_risk TEXT, within_20x INTEGER, checked INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS membership (id TEXT, cohort TEXT, run TEXT, seen INTEGER,
        timely INTEGER, PRIMARY KEY (id, cohort));
    CREATE TABLE IF NOT EXISTS exits (id TEXT, r INTEGER, status TEXT, target TEXT, exit_ms INTEGER,
        exit_price TEXT, net_usdt REAL, net_r REAL, reason TEXT,
        PRIMARY KEY (id, r));
    CREATE TABLE IF NOT EXISTS market (id TEXT PRIMARY KEY, through_ms INTEGER,
        bars TEXT, funding TEXT);
    """)


def _observations(db, reports, now, started):
    for cohort in COHORTS:
        report = reports.get(cohort) or {}
        if report.get('can_authorize_execution') is not False or not isinstance(report.get('plans'), list):
            continue
        run = report['execution_id']
        seen = _ms(report['observed_utc'])
        if seen > now:
            continue
        plans = report['plans']
        counts = Counter(p.get('status') for p in plans)
        db.execute('INSERT OR IGNORE INTO scans VALUES(?,?,?,?,?)',
                   (cohort, run, seen, len(plans), json.dumps(counts)))
        for p in plans:
            confirmed = p.get('confirmation_close_ms')
            side = {'LONG_WATCH': 1, 'SHORT_WATCH': -1}.get(p.get('direction'))
            if type(confirmed) is not int or not side or p.get('can_authorize_execution') is not False:
                continue
            anchor = _ms(p['signal_bar_close_utc'])
            available = _ms(p['available_utc'])
            expiry = _ms(p['expires_utc'])
            if (p.get('execution_id') != run or anchor != _ms(report['signal_bar_close_utc'])
                    or confirmed % CONFIRM_INTERVAL != CONFIRM_INTERVAL - 1
                    or not anchor <= available <= confirmed - CONFIRM_INTERVAL + 1
                    or confirmed >= expiry or confirmed >= seen):
                continue
            symbol = p['symbol']
            key = canonical_sha256([VERSION, symbol, side, anchor, confirmed])
            levels = p.get('reference_levels') or {}
            usable = (levels.get('basis') == '15m_retest' and p.get('confirmation_allowed') is True
                      and p.get('status') == ('LONG_CONFIRMED' if side == 1 else 'SHORT_CONFIRMED'))
            timely = started <= confirmed + 1 and now <= min(confirmed + QUOTE_WINDOW, expiry - 1)
            stop = str(number(levels['stop_price'])) if usable else None
            trigger = str(number(p['trigger_price']))
            status, detail = 'awaiting_quote', None
            if not timely:
                status, detail = 'missed', 'pre_install_or_late_discovery'
            elif not usable:
                status, detail = 'rejected', 'confirmation_levels_unavailable'
            db.execute("""INSERT OR IGNORE INTO events
                (id,symbol,side,anchor,confirmed,expires,first_seen,run,trigger,stop,status,detail)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                (key, symbol, side, anchor, confirmed, expiry, now, run, trigger, stop, status, detail))
            old = db.execute('SELECT stop,trigger,status FROM events WHERE id=?', (key,)).fetchone()
            conflict = usable and (old['stop'] is None or number(old['stop']) != number(stop)
                                   or number(old['trigger']) != number(trigger))
            if conflict and old['status'] == 'awaiting_quote':
                db.execute("UPDATE events SET status='rejected',detail='source_conflict' WHERE id=?", (key,))
            # Membership first observed late is retained but cannot appropriate an earlier paper fill.
            db.execute('INSERT OR IGNORE INTO membership VALUES(?,?,?,?,?)',
                       (key, cohort, run, now, int(timely and usable and not conflict)))


def _enter(event, book, rules, received):
    """The observed top of book must accommodate the entire sized position on its taking side."""
    if book['symbol'] != event['symbol']:
        raise ValueError('quote_symbol_mismatch')
    bid, ask, bid_qty, ask_qty = [number(book[k]) for k in ('bidPrice','askPrice','bidQty','askQty')]
    stamp = book['time']
    if (type(stamp) is not int or not event['confirmed'] < stamp <= received
            or received - stamp > 5000 or min(bid, ask, bid_qty, ask_qty) <= 0 or bid > ask):
        raise ValueError('stale_or_invalid_quote')
    if (ask-bid) * 10000 > (bid+ask)/2 * 20:
        raise ValueError('spread_over_20bps')
    side = event['side']
    entry, size = (ask, ask_qty) if side == 1 else (bid, bid_qty)
    stop, trigger = number(event['stop']), number(event['trigger'])
    tick, step, minimum = (number(rules[k]) for k in
                           ('futures_tick_size', 'futures_step_size', 'futures_min_notional_usdt'))
    if tick <= 0 or step <= 0 or minimum < 0 or rules.get('futures_status') != 'TRADING':
        raise ValueError('invalid_symbol_filters')
    unit = (entry-stop) * side
    if (min(entry, stop) <= 0 or unit <= 0 or (entry-trigger)*side < 0
            or entry % tick != 0 or stop % tick != 0):
        raise ValueError('entry_failed_structure_or_tick')
    target1, target2 = entry + side*unit, entry + 2*side*unit
    if target2 <= 0:
        raise ValueError('unreachable_2r')
    # Both branches use the same quantity, with the fee and adverse exit impact in the budget.
    cost = unit + (entry+stop)*FEE + stop*IMPACT
    qty = rounded(min(RISK / cost, NOTIONAL / entry), step)
    if qty <= 0 or qty*entry < minimum or qty > size:
        raise ValueError('insufficient_top_depth_or_notional')
    return entry, qty, unit, target1, target2


def _capture(db, directory, now, clock, get):
    db.execute("""UPDATE events SET status='missed', detail=COALESCE(detail,'quote_window_elapsed')
        WHERE status='awaiting_quote' AND (? > confirmed+? OR ? >= expires)""", (now, QUOTE_WINDOW, now))
    pending = list(db.execute("SELECT * FROM events WHERE status='awaiting_quote' ORDER BY confirmed,id"))
    if not pending:
        return
    try:
        rules = json.loads((directory / 'binance_universe.json').read_bytes())
        filters = {r['symbol']:r for r in rules['symbols']}
        books = get('ticker/bookTicker')
        received = clock()
        by_symbol = {r['symbol']:r for r in books}
    except ENDPOINT_ERRORS:
        db.execute("UPDATE events SET detail='book_or_filters_unavailable' WHERE status='awaiting_quote'")
        return
    for ev in pending:
        key, sym = ev['id'], ev['symbol']
        book = by_symbol.get(sym)
        if received > ev['confirmed'] + QUOTE_WINDOW or received >= ev['expires']:
            db.execute("UPDATE events SET status='missed',detail='quote_window_elapsed' WHERE id=?", (key,))
            continue
        if rules['metadata'].get('execution_id') != ev['run'] or not book or sym not in filters:
            db.execute("UPDATE events SET detail='missing_book_or_matching_filters' WHERE id=?", (key,))
            continue
        try:
            entry, qty, unit, t1, t2 = _enter(ev, book, filters[sym], received)
        except ENDPOINT_ERRORS as exc:
            reason = str(exc) if isinstance(exc, ValueError) else 'malformed_inputs'
            phase = 'awaiting_quote' if reason == 'stale_or_invalid_quote' else 'rejected'
            db.execute('UPDATE events SET status=?,detail=?,book=? WHERE id=?',
                       (phase, reason, json.dumps(book), key))
            continue
        db.execute("""UPDATE events SET status='tracking',detail=NULL,book=?,entry_ms=?,entry=?,
            quantity=?,price_risk=?,within_20x=? WHERE id=?""",
            (json.dumps(book), received, str(entry), str(qty), str(qty*unit),
             int(unit <= entry * STOP_MARGIN_FRACTION / 20), key))
        db.executemany("INSERT INTO exits(id,r,status,target) VALUES(?,?,'open',?)",
                       ((key, 1, str(t1)), (key, 2, str(t2))))


def _outcome(event, target, bars, funding, horizon):
    if not bars:
        return None
    through = min(horizon, int(bars[-1]['close_time']) + 1)
    fill = settle_exit(entry_ms=event['entry_ms'], entry_price=event['entry'],
                       initial_stop=event['stop'], target_price=target,
                       quantity=event['quantity'], side=event['side'],
                       bars=bars, funding=funding, through_ms=through)
    if fill is None:
        return None
    if fill.ambiguity:
        return ('ambiguous', fill.exit_ms, None, None, None, fill.ambiguity)
    reason = {'STOP': 'stop', 'TARGET': 'take_profit', 'TIME_24H': '24h'}[fill.reason]
    return ('settled', fill.exit_ms, str(fill.price), float(fill.net),
            float(fill.net / number(event['price_risk'])), reason)


def _funding(payload, symbol, start, end):
    # Preserve same-timestamp regular and special payments as distinct events.
    if (not isinstance(payload, list) or len(payload) >= 1000
            or any(not isinstance(f, dict) or f.get("symbol") != symbol for f in payload)):
        raise ValueError("FUNDING_RESPONSE_INVALID_OR_TRUNCATED")
    events = _funding_rows(payload, symbol, start, end)
    return [events[k] for k in sorted(events)]


def _settle(db, now, get):
    # Oldest last attempt first, so a missing feed cannot indefinitely starve newer positions.
    pending = db.execute("""SELECT e.* FROM events e WHERE e.status='tracking'
        AND (e.entry_ms / ? + 1) * ? <= ? ORDER BY checked,id LIMIT 10""", (BAR, BAR, now)).fetchall()
    for ev in pending:
        start = ev['entry_ms']
        horizon = horizon_ms(start)
        end = min(now // BAR * BAR, horizon)
        if end <= start:
            continue
        key, sym = ev['id'], ev['symbol']
        try:
            raw = get('klines', symbol=sym, interval='5m', startTime=start//BAR*BAR, endTime=end-1, limit=300)
            bars = _bars(raw, start, end)
            branches = db.execute("SELECT r,target FROM exits WHERE id=? AND status='open'", (key,)).fetchall()
            # Funding is needed only once an exit has a resolvable cash amount.
            paths = [_outcome(ev, number(b['target']), bars, [], horizon) for b in branches]
            funding = None
            if any(p and p[0] == 'settled' for p in paths):
                raw_funding = get('fundingRate', symbol=sym, startTime=start, endTime=end, limit=1000)
                funding = _funding(raw_funding, sym, start, end)
                paths = [_outcome(ev, number(b['target']), bars, funding, horizon) for b in branches]
            old = db.execute('SELECT funding FROM market WHERE id=?', (key,)).fetchone()
            funding_json = json.dumps(funding) if funding is not None else (old[0] if old else None)
            db.execute('INSERT OR REPLACE INTO market VALUES(?,?,?,?)', (key,end,json.dumps(bars),funding_json))
            for b, path in zip(branches, paths):
                if path:
                    db.execute("""UPDATE exits SET status=?,exit_ms=?,exit_price=?,net_usdt=?,net_r=?,
                        reason=? WHERE id=? AND r=?""", (*path,key,b['r']))
            phases = [r[0] for r in db.execute('SELECT status FROM exits WHERE id=?', (key,))]
            status = 'tracking' if 'open' in phases else ('settled' if phases == ['settled','settled'] else 'ambiguous')
            db.execute('UPDATE events SET status=?,detail=NULL,checked=? WHERE id=?', (status,now,key))
        except ENDPOINT_ERRORS:
            db.execute("UPDATE events SET detail='market_or_funding_data_missing',checked=? WHERE id=?", (now,key))
        db.commit()


def _metrics(events, now):
    filled = [r for r in events if r['entry_ms'] is not None]
    # Settled winners and losers can appear early. Only mark the matched
    # comparison once *every* member of its entry cohort has had 24h.
    mature = [r for r in filled if r['entry_ms'] + DAY <= now]
    scored = [r for r in mature if r['status'] == 'settled'
              and r['phase1'] == r['phase2'] == 'settled'
              and r['r1'] is not None and r['r2'] is not None]
    reached_one = [r for r in mature if r['reason1'] == 'take_profit']
    outcomes_after_one = Counter(r['reason2'] if r['phase2'] == 'settled' else r['phase2']
                                 for r in reached_one)
    return {'confirmed_events': len(events), 'quoted_entries': len(filled),
            'within_20x_entries': sum(r['within_20x'] for r in filled), 'paired_complete': len(scored),
            'mature_24h': len(mature), 'pending_24h': len(filled)-len(mature),
            'mean_net_r_1r': sum(r['r1'] for r in scored)/len(scored) if scored else None,
            'mean_net_r_2r': sum(r['r2'] for r in scored)/len(scored) if scored else None,
            'two_r_branch_after_one_r_hit': dict(outcomes_after_one),
            'status_counts': dict(Counter(r['status'] for r in events)),
            'pending_market_data': sum(r['detail'] == 'market_or_funding_data_missing' for r in events)}


def _summary(db, now, started):
    rows = db.execute("""SELECT e.*, x.net_r r1,y.net_r r2,x.reason reason1,y.reason reason2,
        x.status phase1,y.status phase2 FROM events e
        LEFT JOIN exits x ON x.id=e.id AND x.r=1 LEFT JOIN exits y ON y.id=e.id AND y.r=2""").fetchall()
    members = {}
    all_seen = Counter()
    for r in db.execute('SELECT id,cohort,timely FROM membership'):
        all_seen[r['cohort']] += 1
        if r['timely']:
            members.setdefault(r['id'],set()).add(r['cohort'])
    groups = {c: [] for c in (*COHORTS,'top50_only','weak25_only','both')}
    for row in rows:
        tags = members.get(row['id'],set())
        for cohort in tags:
            groups[cohort].append(row)
        if tags:
            key = 'both' if len(tags) == 2 else next(iter(tags))+'_only'
            groups[key].append(row)
    by_cohort = {cohort:{**_metrics(values, now),
                         'last_7d': _metrics([v for v in values if v['confirmed'] >= now-7*DAY], now)}
                 for cohort,values in groups.items()}
    latest = {}
    for cohort in COHORTS:
        scan = db.execute('SELECT * FROM scans WHERE cohort=? ORDER BY at_ms DESC LIMIT 1',(cohort,)).fetchone()
        if scan:
            latest[cohort] = {'run':scan['run'],'observed_utc':_iso(scan['at_ms']),'plans':scan['plan_count'],
                              'states':json.loads(scan['states'])}
    return {'version':VERSION,'status':'collecting','started_utc':_iso(started),'observed_utc':_iso(now),
            'can_authorize_execution':False,'unique_events':len(rows),'all_events':_metrics(rows, now),
            'accounting_version':ACCOUNTING_VERSION,'comparison_rule':'same entry, both settled, age >= 24h',
            'all_detected_memberships':dict(all_seen),'by_cohort':by_cohort,'latest_scans':latest,
            'assumptions':{'unit':'independent signal, same entry/quantity in both exits', 'risk_cap_usdt':float(RISK),
                           'notional_cap_usdt':float(NOTIONAL),'entry':'observed bid/ask, full size at top of book',
                           'quote_window_s':QUOTE_WINDOW//1000,'max_quote_age_s':5,'max_spread_bps':20,
                           'fees_bps_per_side':float(FEE*10000),'exit_impact_bps':float(IMPACT*10000),
                           'exit':'trade-price 5m OHLC, stop/target or first close at/after 24h; actual funding',
                           'cohort_credit':'timely eligible confirmation only, overlapping paper fill counted once in both'}}


def refresh_paired_exits(directory, reports, *, capture_only=False, clock=None, get=None):
    """Ingest both contemporaneous observation reports, then settle any older paper entries."""
    directory = Path(directory)
    clock = clock or (lambda: time.time_ns()//1_000_000)
    get = get or _get
    try:
        with (research_request_scope('paired-exits'), exclusive_lock(directory/'.top50_paired_exits.lock'),
              closing(sqlite3.connect(directory/DB,timeout=3)) as db):
            db.row_factory = sqlite3.Row
            _schema(db)
            now = clock()
            db.execute('INSERT OR IGNORE INTO study VALUES(?,?)',(VERSION,now))
            started = db.execute('SELECT started_ms FROM study WHERE version=?',(VERSION,)).fetchone()[0]
            _observations(db, reports, now, started)
            db.commit()
            _capture(db, directory, now, clock, get)
            db.commit()
            if not capture_only:
                _settle(db, clock(), get)
            result = _summary(db, clock(), started)
            atomic_write_json(directory / REPORT, result)
            return result
    except PipelineBusyError:
        return {'status':'busy','can_authorize_execution':False}
