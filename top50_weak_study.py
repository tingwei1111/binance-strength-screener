"""Prospective weakest-liquid-25 short research using the original Top50 direction rules."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import sqlite3
from time import monotonic
import zlib

from binance_rate_limit import BinanceBudgetError, BinanceRateLimitError, RateLimitStateError, research_request_scope
from derivatives_enrichment import enrich_symbol, fetch_json, futures_url
from pipeline_utils import PipelineBusyError, atomic_write_json, exclusive_lock, parse_utc
from top50_direction import BAR_MS, INPUT_FIELDS, build_direction_report, evaluate_direction

REPORT = 'top50_weak_study.json'
DATABASE = 'top50_weak_study.sqlite3'
RANK, UNIVERSE, BOOK, DERIV = ('binance_strength_ranking.json', 'binance_universe.json',
                              'binance_open_book_snapshot.json', 'binance_derivatives_top50.json')
RULE = 'liquid-below-btc-weakest25-v1'
DEFER = (BinanceBudgetError, BinanceRateLimitError, RateLimitStateError)


def _now():
    return datetime.now(timezone.utc)


def select_members(rows, btc_return):
    """Rank by spot 24h return versus the same BTC reference; ticker breaks an exact tie."""
    if btc_return is None or not math.isfinite(btc_return):
        raise ValueError('MISSING_BTC_REFERENCE')
    eligible = [r for r in rows if r.get('liquidity_pass') is True and r.get('short_squeeze_risk') is False
                and r.get('four_hour_uptrend') is False and r.get('above_ema20') is False
                and isinstance(r.get('return_24h_pct'), (int, float))
                and math.isfinite(r['return_24h_pct']) and r['return_24h_pct'] < min(btc_return, 0)]
    return sorted(eligible, key=lambda r: (r['return_24h_pct'], r['symbol']))


def _pack(value):
    return zlib.compress(json.dumps(value, ensure_ascii=False, allow_nan=False,
                                    separators=(',', ':')).encode())


def _unpack(blob):
    return json.loads(zlib.decompress(blob))


def _initialize(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS cohorts(run TEXT PRIMARY KEY, source TEXT NOT NULL, snapshot BLOB NOT NULL);
        CREATE TABLE IF NOT EXISTS captures(run TEXT NOT NULL, symbol TEXT NOT NULL, at TEXT NOT NULL,
            complete INTEGER NOT NULL, evidence BLOB NOT NULL, PRIMARY KEY(run, symbol, at));
        CREATE TABLE IF NOT EXISTS releases(run TEXT NOT NULL, symbol TEXT NOT NULL, at TEXT NOT NULL,
            PRIMARY KEY(run, symbol));
    """)


def _source(commit):
    return json.dumps({k: commit['artifacts'][k]['sha256'] for k in (RANK, UNIVERSE, BOOK, DERIV)},
                      sort_keys=True)


def _snapshot(directory, commit, db):
    run, source = commit['execution_id'], _source(commit)
    previous = db.execute('SELECT source,snapshot FROM cohorts WHERE run=?', (run,)).fetchone()
    if previous:
        if previous[0] != source:
            raise ValueError('MUTATED_WEAK_COHORT_SOURCE')
        return _unpack(previous[1])
    def read(name):
        raw = (directory / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != commit['artifacts'][name]['sha256']:
            raise ValueError('PUBLICATION_CHANGED')
        obj = json.loads(raw)
        if obj['metadata']['execution_id'] != run:
            raise ValueError('MIXED_WEAK_COHORT_RUN')
        return obj
    rank, universe, book, derivatives = map(read, (RANK, UNIVERSE, BOOK, DERIV))
    meta = rank['metadata']
    if (meta['signal_bar_close_utc'] != commit['signal_bar_close_utc']
            or derivatives['metadata']['source_signal_bar_close_utc'] != commit['signal_bar_close_utc']):
        raise ValueError('MIXED_WEAK_COHORT_BAR')
    rows = rank['ranking']
    if len({r['symbol'] for r in rows}) != len(rows) or len({r['strength_rank'] for r in rows}) != len(rows):
        raise ValueError('DUPLICATE_RANKING_MEMBER')
    eligible = select_members(rows, meta['market_regime'].get('btc_return_24h_pct'))
    uni = {r['symbol']:r for r in universe['symbols']}
    quotes = {r['symbol']:r for r in book['symbols']}
    selected = []
    for pos, row in enumerate(eligible[:25], 1):
        symbol = row['symbol']
        selected.append(dict(weak_rank=pos, ranking=row, universe=uni.get(symbol, {}),
                             open_quote=dict(quotes.get(symbol, {}), captured_utc=book['metadata']['captured_utc'])))
    snap = dict(metadata={k: meta[k] for k in ('execution_id', 'signal_bar_close_utc', 'generated_utc', 'market_regime')},
                target_notional_usdt=derivatives['metadata']['target_notional_usdt'], universe_count=len(rows),
                eligible_count=len(eligible), members=selected, rule=RULE, frozen_utc=_now().isoformat(),
                source_hashes=json.loads(source))
    with db:
        db.execute('INSERT INTO cohorts VALUES(?,?,?)', (run, source, _pack(snap)))
    return snap


def _coverage(source):
    data = source.get('direction_inputs') or {}
    checked = {k: data.get(k) is not None for k in INPUT_FIELDS}
    checked.update({k: source.get(k) is not None for k in
                    ('spread_bps','basis_rate_bps','funding_24h_bps','last_funding_rate_bps','target_depth_sufficient')})
    checked['adl_risk'] = bool(source.get('adl_risk'))
    checked['enrichment_complete'] = source.get('data_complete') is True
    return checked


def _capture(db, snap):
    run = snap['metadata']['execution_id']
    expire = parse_utc(snap['metadata']['signal_bar_close_utc']) + timedelta(hours=4)
    started, stop_poll, deferred = monotonic(), False, ''
    evidence = {}
    for member in snap['members']:
        rank = member['ranking']
        sym = rank['symbol']
        latest = db.execute('SELECT at,complete,evidence FROM captures WHERE run=? AND symbol=? ORDER BY at DESC LIMIT 1',
                            (run, sym)).fetchone()
        if latest:
            evidence[sym] = _unpack(latest[2])
        at = _now()
        if latest and (latest[1] or at < parse_utc(latest[0]) + timedelta(minutes=15)):
            continue
        if stop_poll or at >= expire:
            continue
        if monotonic() - started >= 90:
            stop_poll, deferred = True, 'COLLECTION_TIME_BUDGET'
            continue
        try:
            captured = enrich_symbol(rank, member['universe'], member['open_quote'], observed_at=at,
                                     target_notional_usdt=snap['target_notional_usdt'])
        except DEFER as exc:
            stop_poll, deferred = True, type(exc).__name__
            continue
        except (OSError, ValueError, RuntimeError) as exc:
            captured = {'symbol': sym, 'observed_utc': at.isoformat(),
                        'data_complete': False, 'data_errors': {'collection': type(exc).__name__}}
        if captured.get('symbol') != sym:
            raise ValueError('MIXED_WEAK_SYMBOL')
        evidence[sym] = captured
        with db:
            db.execute('INSERT INTO captures VALUES(?,?,?,?,?)',
                       (run, sym, _now().isoformat(), int(all(_coverage(captured).values())), _pack(captured)))
    return evidence, deferred


def _refresh(directory):
    commit_path = directory / 'data_commit.json'
    commit = json.loads(commit_path.read_bytes())
    if commit.get('status') != 'committed':
        return {'status':'awaiting_publication'}
    run = commit['execution_id']
    with closing(sqlite3.connect(directory / DATABASE)) as db:
        _initialize(db)
        snap = _snapshot(directory, commit, db)
        evidence, deferred = _capture(db, snap)
        meta = snap['metadata']
        built = build_direction_report(meta, [m['ranking'] for m in snap['members']],
                                       list(evidence.values()), max_strength_rank=None)
        expire = parse_utc(built['expires_utc'])
        members = {m['ranking']['symbol']:m for m in snap['members']}
        # An incomplete capture never starts a watch. On retry, the first usable
        # evidence starts a new prospective window even within the same 4H cycle.
        releases = dict(db.execute('SELECT symbol,at FROM releases WHERE run=?', (run,)))
        new_release = []
        candles, bar_errors = {}, {}
        for plan in built['plans']:
            sym = plan['symbol']
            if sym in releases or plan['direction'] != 'SHORT_WATCH' or not plan['confirmation_allowed']:
                continue
            new_release.append(sym)
        asof = _now()
        asof_ms = int(asof.timestamp() * 1000)
        for sym, start in releases.items():
            first_open = math.ceil(parse_utc(start).timestamp() / 900) * BAR_MS
            if asof >= expire or asof_ms < first_open + BAR_MS:
                continue
            try:
                candles[sym] = fetch_json(futures_url('/fapi/v1/klines', symbol=sym, interval='15m', limit=40),
                                          attempts=1, timeout_seconds=8)
            except DEFER as exc:
                deferred = type(exc).__name__
                break
            except (ValueError, RuntimeError, OSError) as exc:
                bar_errors[sym] = type(exc).__name__
        # Hold the publication lock only after all market I/O; commit a new
        # symbol's start when the cohort becomes available to the downstream ledger.
        with exclusive_lock(directory / '.daily_pipeline.lock'):
            current = json.loads(commit_path.read_bytes())
            if (current.get('status') != 'committed' or current.get('execution_id') != run
                    or _source(current) != _source(commit)):
                return {'status':'publication_changed'}
            available = _now().isoformat()
            new_release = new_release if parse_utc(available) < expire else []
            for sym in new_release:
                releases[sym] = available
            plans = []
            coverage_counts = Counter()
            complete = 0
            for plan in built['plans']:
                sym = plan['symbol']
                member, source = members[sym], evidence.get(sym, {})
                coverage = _coverage(source)
                coverage_counts.update(k for k, present in coverage.items() if present)
                complete += int(all(coverage.values()))
                plan['available_utc'] = releases.get(sym, available)
                obs = evaluate_direction(plan, candles.get(sym, []), max(asof_ms, math.ceil(parse_utc(available).timestamp()*1000))
                                         if sym in new_release else asof_ms)
                plans.append({**plan, **obs, 'weak_rank':member['weak_rank'], 'in_top50':plan['rank'] <= 50,
                              'coverage':coverage, 'depth_observed_utc':source.get('depth_observed_utc'),
                              'adl_updated_utc':member['universe'].get('adl_updated_utc'),
                              'adl_snapshot_utc':member['universe'].get('snapshot_utc'),
                              'missing_fields':[k for k, ok in coverage.items() if not ok],
                              'collection_errors':list((source.get('data_errors') or {}).keys()),
                              'bar_fetch_error':bar_errors.get(sym)})
            plans.sort(key=lambda p:p['weak_rank'])
            report = {**built, 'rule':RULE, 'source':'weak25', 'status':'expired' if asof >= expire else
                      ('collecting' if complete < len(plans) or deferred else 'observing'),
                      'observed_utc':available, 'available_utc':min(releases.values(),default=available),
                      'source_hashes':snap['source_hashes'], 'membership_frozen_utc':snap['frozen_utc'],
                      'universe_count':snap['universe_count'], 'eligible_count':snap['eligible_count'],
                      'selected_count':len(plans), 'outside_top50_count':sum(not p['in_top50'] for p in plans),
                      'symbols_captured':len(evidence), 'complete_symbols':complete,
                      'input_coverage':{key:coverage_counts[key] for key in _coverage({})},
                      'status_counts':dict(Counter(p['status'] for p in plans)), 'deferred_reason':deferred or None,
                      'plans':plans}
            with db:
                db.executemany('INSERT INTO releases VALUES(?,?,?)', [(run, sym, available) for sym in new_release])
                atomic_write_json(directory / REPORT, report)
            return report


def refresh_weak_study(directory):
    directory = Path(directory)
    try:
        with exclusive_lock(directory / '.weak25-study.lock'), research_request_scope('weak25-direction'):
            return _refresh(directory)
    except PipelineBusyError:
        return {'status':'busy'}


if __name__ == '__main__':
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--directory', type=Path, default=Path(__file__).resolve().parent / 'data')
    result = refresh_weak_study(cli.parse_args().directory)
    print(json.dumps({k:v for k,v in result.items() if k in
                      ('execution_id','status','observed_utc','counts','status_counts','symbols_captured',
                       'selected_count','complete_symbols','outside_top50_count','deferred_reason')},
                     ensure_ascii=False))
