"""Frozen, research-only forward event study of actual early-warning records.

No retrospective universe or simulated historical alerts. Never submits orders.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import statistics
import sys
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from early_warning import hourly_setup, check_activation
from pipeline_utils import parse_utc
from rank_binance_strength import fetch_json
from strategy_research import validate_path, funding_cost

BAR = 300_000
HOUR = 3_600_000
FEE = .0005
SLIP = .0015


def ms(value):
    return int(parse_utc(value).timestamp() * 1000)


def anchor(value):
    return (ms(value) + BAR - 1) // BAR * BAR


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + '\n')


def freeze(out, cutoff):
    path = out / 'sources.json'
    if path.exists():
        return json.loads(path.read_text())
    with sqlite3.connect(f'file:{ROOT}/data/early_warning.sqlite3?mode=ro', uri=True) as db:
        rows = [dict(event_id=k, **json.loads(p)) for k, p in db.execute(
            'SELECT event_id,payload FROM observations')]
    rows = [r for r in rows if ms(r.get('checked_at_utc') or r['prepared_at_utc']) <= cutoff]
    rows.sort(key=lambda r: r.get('checked_at_utc') or r['prepared_at_utc'])
    source = dict(cutoff_ms=cutoff, events=rows, source='data/early_warning.sqlite3',
                  query='SELECT event_id,payload FROM observations',
                  rules_sha256=hashlib.sha256((ROOT/'early_warning.py').read_bytes()).hexdigest())
    save(path, source)
    return source


def prepare(events):
    plans, alerts = {}, {}
    for r in events:
        if r['event_kind'] == 'prepared':
            if r['plan_id'] in plans:
                raise ValueError('DUPLICATE_PREPARATION')
            replay = hourly_setup(r['symbol'], r['bars_1h'], r['btc_bars_1h'], parse_utc(r['prepared_at_utc']))
            if not replay or any(replay[k] != r[k] for k in (
                    'plan_id', 'config_hash', 'box_top', 'structure_floor', 'atr_1h',
                    'range_ratio', 'dryup_ratio', 'relative_btc_3h_pct')):
                raise ValueError('PREPARATION_NOT_REPRODUCED')
            plans[r['plan_id']] = r
    for r in events:
        if r['event_kind'] == 'alerted':
            plan = plans[r['plan_id']]
            replay = check_activation(plan, r['bars_5m'], parse_utc(r['checked_at_utc']))
            if (replay['status'] != 'alerted' or replay['five_close_utc'] != r['five_close_utc']
                    or ms(r['checked_at_utc']) < ms(plan['prepared_at_utc'])):
                raise ValueError('ALERT_NOT_REPRODUCED')
            if (r['plan_id'] not in alerts or
                    ms(r['checked_at_utc']) < ms(alerts[r['plan_id']]['checked_at_utc'])):
                alerts[r['plan_id']] = r
    return plans, alerts


def convert(raw, cutoff):
    result, seen = [], set()
    for b in raw:
        start, end = int(b[0]), int(b[6])
        if end >= cutoff:
            continue
        if start in seen or start % BAR or end != start + BAR - 1:
            raise ValueError('INVALID_BAR_CLOCK_OR_DUPLICATE')
        seen.add(start)
        result.append(dict(open_time=start, close_time=end,
                           **{k: float(b[i]) for k, i in [('open',1),('high',2),('low',3),('close',4)]}))
    return result


def evaluate(start, expiry, hours, cutoff, raw, btc, funding=None):
    end = start + hours * HOUR
    if start >= expiry:
        return dict(status='expired_before_reference')
    if start > cutoff:
        return dict(status='pending_reference')
    if end > cutoff:
        return dict(status='pending_horizon')
    try:
        path = validate_path(convert(raw, cutoff), start, end)
        entry, exit_price = path[0]['open'], path[-1]['close']
        result = dict(status='complete', reference_ms=start, end_ms=end,
                      entry_open=entry, exit_close=exit_price,
                      gross_pct=(exit_price/entry-1)*100,
                      mfe_pct=max(0., (max(b['high'] for b in path)/entry-1)*100),
                      mae_pct=min(0., (min(b['low'] for b in path)/entry-1)*100))
    except (ValueError, TypeError, IndexError) as exc:
        return dict(status='missing_data', reason=str(exc))
    try:
        baseline = validate_path(convert(btc, cutoff), start, end)
        result['btc_pct'] = (baseline[-1]['close']/baseline[0]['open']-1)*100
        result['excess_btc_pp'] = result['gross_pct'] - result['btc_pct']
    except (ValueError, TypeError, IndexError):
        result['btc_pct'] = result['excess_btc_pp'] = None
    if funding is not None:
        try:
            if not funding:
                raise ValueError('FUNDING_COVERAGE_UNVERIFIED')
            times = [int(f['fundingTime']) for f in funding]
            if len(times) != len(set(times)):
                raise ValueError('DUPLICATE_FUNDING')
            paid = funding_cost(funding, start, end, 1.)
            fill, exit_fill = entry*(1+SLIP), exit_price*(1-SLIP)
            result.update(net_status='complete', net_pct=(exit_fill-fill-(fill+exit_fill)*FEE-paid)/fill*100,
                          funding_pct=paid/fill*100)
        except (ValueError, KeyError, TypeError) as exc:
            result.update(net_status='missing_funding', net_pct=None, reason=str(exc))
    return result


def summarize(rows, stage, hours, market):
    selected = [r for r in rows if r['stage'] == stage]
    key = str(hours)
    complete = [(r, r[market][key]) for r in selected if r[market][key]['status'] == 'complete']
    values = [v for _, v in complete]
    def mean(field):
        nums = [v[field] for v in values if v.get(field) is not None]
        return statistics.mean(nums) if nums else None
    net = [v['net_pct'] for v in values if v.get('net_status') == 'complete']
    return dict(stage=stage, hours=hours, market=market, total=len(selected), mature=len(values),
                statuses=dict(Counter(r[market][key]['status'] for r in selected)),
                unique_symbols=len({r['symbol'] for r, _ in complete}),
                hour_clusters=len({r['hour_close_utc'] for r, _ in complete}),
                mean_gross_pct=mean('gross_pct'),
                median_gross_pct=statistics.median(v['gross_pct'] for v in values) if values else None,
                positive=sum(v['gross_pct'] > 0 for v in values),
                mean_mfe_pct=mean('mfe_pct'), mean_mae_pct=mean('mae_pct'),
                btc_pairs=sum(v.get('excess_btc_pp') is not None for v in values),
                mean_excess_btc_pp=mean('excess_btc_pp'),
                net_count=len(net), net_positive=sum(v > 0 for v in net),
                mean_net_pct=statistics.mean(net) if net else None)


def run(out, cutoff, offline=False):
    out.mkdir(parents=True, exist_ok=True)
    source = freeze(out, cutoff)
    cutoff = source['cutoff_ms']
    plans, alerts = prepare(source['events'])
    start = min(anchor(r['prepared_at_utc']) for r in plans.values())
    if cutoff-start >= 999*BAR:
        raise ValueError('WINDOW_REQUIRES_PAGINATION')
    # Only fetch symbols with at least one mature 1h outcome. Pending rows stay pending.
    symbols = {r['symbol'] for r in plans.values() if anchor(r['prepared_at_utc'])+HOUR <= cutoff}
    market = out/'market'; market.mkdir(exist_ok=True)
    data, errors, limited = {}, {}, False
    for symbol in sorted(symbols | {'BTCUSDT'}):
        data[symbol] = {}
        for kind in ('spot', 'perp', 'funding'):
            path = market/f'{symbol}_{kind}.json'
            try:
                if path.exists():
                    cached = json.loads(path.read_text())
                    if cached['cutoff_ms'] != cutoff:
                        raise ValueError('CACHE_CUTOFF_MISMATCH')
                else:
                    if offline or limited:
                        raise ValueError('MARKET_UNAVAILABLE')
                    base = ('https://api.binance.com/api/v3/klines' if kind=='spot' else
                            'https://fapi.binance.com/fapi/v1/' + ('fundingRate' if kind=='funding' else 'klines'))
                    params = dict(symbol=symbol, startTime=start, endTime=cutoff, limit=1000)
                    if kind != 'funding': params['interval'] = '5m'
                    url = base+'?'+urlencode(params)
                    raw = fetch_json(url, attempts=1)
                    if not isinstance(raw, list) or not 0 < len(raw) < 1000:
                        raise ValueError('INCOMPLETE_OR_EMPTY_RESPONSE')
                    cached = dict(raw=raw, url=url, cutoff_ms=cutoff, fetched_at=datetime.now(timezone.utc).isoformat())
                    save(path, cached)
                data[symbol][kind] = cached['raw']
            except Exception as exc:
                errors[f'{symbol}:{kind}'] = str(exc)
                if '429' in str(exc) or '418' in str(exc): limited=True
        print(symbol, 'loaded', flush=True)
    rows = []
    for stage, group in [('prepared', plans), ('alerted', alerts)]:
        for pid, row in group.items():
            observed = row['prepared_at_utc'] if stage == 'prepared' else row['checked_at_utc']
            ref = anchor(observed)
            item = dict(plan_id=pid, symbol=row['symbol'], stage=stage, observed_utc=observed,
                        reference_ms=ref, hour_close_utc=row['hour_close_utc'],
                        preparation_delay_minutes=(ms(row['prepared_at_utc'])-ms(row['hour_close_utc'])-1)/60000)
            inputs = data.get(row['symbol'], {})
            for kind in ('spot','perp'):
                item[kind] = {str(h): evaluate(ref, ms(row['expires_utc']), h, cutoff,
                    inputs.get(kind, []), data.get('BTCUSDT', {}).get(kind, []),
                    inputs.get('funding', []) if kind=='perp' else None) for h in (1,4,24)}
            rows.append(item)
    summary = [summarize(rows, s, h, m) for s in ('prepared','alerted') for h in (1,4,24) for m in ('spot','perp')]
    # A paired description requires enough follow-up for any alert before expiry;
    # compare only the same plan, never imply that eventual alerts were known at preparation.
    pairs = []
    indexed = {(r['stage'], r['plan_id']):r for r in rows}
    for pid in alerts:
        if ms(plans[pid]['expires_utc'])+HOUR > cutoff: continue
        a, b = indexed['prepared',pid], indexed['alerted',pid]
        if all(x['perp']['1'].get('net_status')=='complete' for x in (a,b)):
            pairs.append(dict(plan_id=pid, symbol=a['symbol'],
                              prepared_net_pct=a['perp']['1']['net_pct'], alerted_net_pct=b['perp']['1']['net_pct']))
    result = dict(cutoff_ms=cutoff, preparation_count=len(plans), alert_count=len(alerts),
                  unique_symbols=len({r['symbol'] for r in plans.values()}),
                  rules_reproduced=True, errors=errors, summary=summary, rows=rows, pairs_1h=pairs,
                  assumptions=dict(fee_per_side=FEE, slippage_per_side=SLIP,
                                   funding_interval='(entry, exit]', leverage=1,
                                   exit='fixed horizon; no TP/SL; independent equal-notional scenarios'))
    save(out/'results.json', result)
    save(out/'checksums.json', {str(p.relative_to(out)):hashlib.sha256(p.read_bytes()).hexdigest()
        for p in [out/'sources.json', *sorted(market.glob('*.json'))]})
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--offline', action='store_true')
    args = parser.parse_args()
    result = run(args.out, int(datetime.now(timezone.utc).timestamp()*1000), args.offline)
    print(json.dumps({k:v for k,v in result.items() if k not in ('rows','summary')}, ensure_ascii=False, indent=2))
