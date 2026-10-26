"""Paired, research-only ablation: pivot break now versus later retest.

Only timing-v2 archived PULLBACK plans. No invented executable order books:
continuous-bar results are explicit price scenarios, never historical READY.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal, ROUND_FLOOR
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from entry_timing import trigger, retest_zone
from pipeline_utils import parse_utc
from rank_binance_strength import fetch_json
from strategy_research import validate_path, funding_cost

STEP = 900_000
BAR = 300_000
VARIANTS = ('break_now', 'wait_retest')
FEE = .0005
SLIP = .0015


def ms(value):
    return int(parse_utc(value).timestamp()*1000)


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2)+'\n')


def signals(plan, bars, now):
    decision = trigger(plan, bars, now, 'PULLBACK')
    # Reuse the production state machine and its confirmed pivot. Do not
    # introduce a new high, volume filter or preparation for the early arm.
    latest = max((int(b[6]) for b in bars if int(b[6]) < now), default=-1)
    early = (decision.get('breakout_bar_close_ms') == latest
             and decision['reason'] == 'WAIT_RETEST_AFTER_PIVOT_BREAK')
    return {'break_now': early, 'wait_retest': decision['ready']}, decision


def scenario_entry(row, decision, timestamp, raw_open):
    plan = row['timing_plan']
    fill = raw_open*(1+SLIP)
    zone = retest_zone(plan, decision)
    if not zone or not zone['entry_zone_low'] <= fill <= zone['entry_zone_high']:
        return None, 'outside_common_zone'
    stop = float(row['initial_stop'])
    loss = fill-stop + (fill+stop)*FEE + stop*SLIP
    if stop <= 0 or fill <= stop or loss <= 0:
        return None, 'invalid_stop'
    budget = float(row['risk_budget_usdt'])
    cap = float(row['base_notional_cap_usdt'])
    step = Decimal(str(row['futures_step_size']))
    qty = float((Decimal(str(min(budget/loss, cap/fill)))/step).to_integral_value(rounding=ROUND_FLOOR)*step)
    if qty <= 0:
        return None, 'quantity_zero'
    return dict(entry_ms=timestamp, fill=fill, stop=stop, quantity=qty,
                risk_budget=budget, estimated_stop_loss=qty*loss,
                notional=qty*fill, pivot=decision['trigger_price'], zone=zone), None


def outcome(entry, bars, funding, horizon_hours, cutoff):
    end = entry['entry_ms'] + horizon_hours*3_600_000
    if end > cutoff:
        return dict(status='pending_horizon')
    try:
        path = validate_path(bars, entry['entry_ms'], end)
    except ValueError as exc:
        return dict(status='missing_data', reason=str(exc))
    fill, stop, qty = entry['fill'], entry['stop'], entry['quantity']
    target = fill + 2*(fill-stop)
    price, exit_ms, reason = path[-1]['close'], end, 'time_exit'
    ambiguous = False
    for b in path:
        stopped, targeted = b['low'] <= stop, b['high'] >= target
        if stopped or targeted:
            ambiguous = stopped and targeted
            price = min(stop, b['open']) if stopped else target
            exit_ms = b['close_time']+1
            reason = 'stop' if stopped else 'target_2r'
            break
    # If funding falls inside an exit candle, OHLC cannot tell whether exit
    # preceded it; exclude the label rather than silently choosing one order.
    if reason != 'time_exit' and any(exit_ms-BAR < int(f['fundingTime']) < exit_ms for f in funding):
        ambiguous = True
    exit_fill = price*(1-SLIP)
    fees = qty*(fill+exit_fill)*FEE
    paid = funding_cost(funding, entry['entry_ms'], exit_ms, qty)
    pnl = qty*(exit_fill-fill)-fees-paid
    return dict(status='ambiguous' if ambiguous else 'complete', exit_ms=exit_ms,
                exit_reason=reason, net_pnl_usdt=pnl, net_budget_r=pnl/entry['risk_budget'],
                fees_usdt=fees, funding_usdt=paid, exit_fill=exit_fill)


def collect_sources(out, cutoff):
    plans = {}
    with sqlite3.connect(f'file:{ROOT}/data/signal_lifecycle.sqlite3?mode=ro', uri=True) as db:
        observations = [dict(signal_id=s, at=t, row=json.loads(p)) for s,t,p in db.execute(
            'SELECT signal_id,at,payload FROM entry_observations ORDER BY julianday(at)') if ms(t) <= cutoff]
    first = {}
    for obs in observations:
        first.setdefault(obs['row'].get('plan_id'), ms(obs['at']))
    for path in (ROOT/'data/history').rglob('pending_execution.json'):
        payload = json.loads(path.read_text())
        rows = [r for r in payload['candidates'] if (r.get('timing_plan') or {}).get('timing_version') == 'timing-v2'
                and r['timing_plan']['entry_mode'] == 'PULLBACK']
        if not rows:
            continue
        manifest = json.loads((path.parent/'manifest.json').read_text())
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        assert digest == manifest['artifacts']['pending_execution.json']['sha256']
        for row in rows:
            if row['plan_id'] not in first:
                continue
            # First actual observation is a conservative availability bound.
            # Archive creation may precede publication by tens of minutes.
            available = max(first[row['plan_id']], ms(manifest['archived_utc']))
            plans[row['plan_id']] = dict(row=row, available_ms=available,
                source=str(path.relative_to(ROOT)), sha256=digest)
    relevant = [o for o in observations if o['row'].get('plan_id') in plans]
    save(out/'sources.json', dict(plans=plans, observations=relevant, cutoff_ms=cutoff))
    return plans, relevant


def run(out, cutoff, *, offline=False, source_path=None):
    out.mkdir(parents=True, exist_ok=True)
    if (out/'sources.json').exists():
        source = json.loads((out/'sources.json').read_text())
        plans, observations, cutoff = source['plans'], source['observations'], source['cutoff_ms']
    elif source_path:
        source=json.loads(source_path.read_text())
        plans,observations=source['plans'],source['observations']
        save(out/'sources.json',dict(plans=plans,observations=observations,cutoff_ms=cutoff,
                                    frozen_source=str(source_path),original_cutoff_ms=source['cutoff_ms']))
    else:
        plans, observations = collect_sources(out, cutoff)
    market = out/'market'; market.mkdir(exist_ok=True)
    groups = defaultdict(list)
    for key,p in plans.items():
        groups[p['row']['symbol']].append((key,p))
    inputs, errors = {}, {}
    limited = False
    for symbol, group in sorted(groups.items()):
        path = market/(symbol+'.json')
        try:
            if path.exists():
                data = json.loads(path.read_text())
            else:
                if offline or limited:
                    raise ValueError('MARKET_INPUT_UNAVAILABLE')
                start = min(p['row']['timing_plan']['timing_start_ms'] for _,p in group)//STEP*STEP-22*STEP
                urls = {interval:'https://fapi.binance.com/fapi/v1/klines?'+urlencode(dict(
                    symbol=symbol,interval=interval,startTime=start,endTime=cutoff,limit=1500)) for interval in ('15m','5m')}
                urls['funding']='https://fapi.binance.com/fapi/v1/fundingRate?'+urlencode(dict(
                    symbol=symbol,startTime=start,endTime=cutoff,limit=1000))
                raw={k:fetch_json(url,attempts=1) for k,url in urls.items()}
                if not all(isinstance(v,list) and 0 < len(v) < (1000 if k=='funding' else 1500) for k,v in raw.items()):
                    raise ValueError('INCOMPLETE_OR_EMPTY_MARKET_RESPONSE')
                data=dict(raw=raw, urls=urls, cutoff_ms=cutoff, fetched_at=datetime.now(timezone.utc).isoformat())
                save(path,data)
            assert data['cutoff_ms']==cutoff
            inputs[symbol]=data['raw']
            print(symbol, 'loaded',flush=True)
        except Exception as exc:
            errors[symbol]=str(exc)
            if '429' in str(exc) or '418' in str(exc): limited=True
    results=[]
    for key,p in plans.items():
        row=p['row']; symbol=row['symbol']; expiry=ms(row['expires_utc'])
        result=dict(plan_id=key,symbol=symbol,available_ms=p['available_ms'],expires_ms=expiry,
                    entry_window_complete=expiry<=cutoff,entries={},trigger_counts={},rejections={},outcomes={})
        if symbol not in inputs:
            result['status']='missing_data';results.append(result);continue
        raw=inputs[symbol]
        fifteen=[b for b in raw['15m'] if int(b[6]) < cutoff]
        five=[dict(open_time=int(b[0]),open=float(b[1]),high=float(b[2]),low=float(b[3]),close=float(b[4]),close_time=int(b[6]))
              for b in raw['5m'] if int(b[6]) < cutoff]
        lookup={b['open_time']:b for b in five}
        begin=((p['available_ms']+STEP-1)//STEP)*STEP
        ticks=list(range(begin,min(expiry,cutoff),STEP))
        counts=Counter();rejects=Counter(); coverage=True
        for t in ticks:
            bars=[b for b in fifteen if int(b[6])<t]
            if not bars or int(bars[-1][6]) != t-1 or len(bars)<21 or t not in lookup:
                coverage=False;continue
            flags,decision=signals(row['timing_plan'],bars,t)
            if decision['reason'] in {'MISSING_15M_BAR','WAIT_FRESH_15M'}:
                coverage=False;continue
            for variant in VARIANTS:
                if flags[variant]:
                    counts[variant]+=1
                    if variant not in result['entries']:
                        entry,reason=scenario_entry(row,decision,t,lookup[t]['open'])
                        if entry: result['entries'][variant]=entry
                        else: rejects[variant+':'+reason]+=1
        result.update(status='complete' if coverage else 'missing_data',trigger_counts=dict(counts),rejections=dict(rejects))
        for variant,entry in result['entries'].items():
            result['outcomes'][variant]={str(h):outcome(entry,five,raw['funding'],h,cutoff) for h in (1,4,24)}
        results.append(result)
    horizons={}
    for h in (1,4,24):
        # Common opportunity window + horizon maturity avoids favoring early entries.
        mature=[r for r in results if r['expires_ms']+h*3_600_000 <= cutoff]
        usable=[r for r in mature if r['status']=='complete' and all(
            r['outcomes'][v][str(h)]['status']=='complete' for v in r['entries'])]
        stats={}
        for v in VARIANTS:
            labels=[r['outcomes'][v][str(h)] for r in usable if v in r['entries']]
            stats[v]=dict(entries=len(labels),no_entry_plans=len(usable)-len(labels),
                mean_net_budget_r=sum(x['net_budget_r'] for x in labels)/len(labels) if labels else None,
                positive_entries=sum(x['net_budget_r']>0 for x in labels),
                total_scenario_pnl_usdt=sum(x['net_pnl_usdt'] for x in labels) if labels else None)
        paired=[r['outcomes']['break_now'][str(h)]['net_budget_r']-r['outcomes']['wait_retest'][str(h)]['net_budget_r']
                for r in usable if len(r['entries'])==2]
        horizons[str(h)]=dict(mature_plans=len(mature),complete_common_plans=len(usable),excluded=len(mature)-len(usable),
            paired_entries=len(paired),mean_paired_delta_budget_r=sum(paired)/len(paired) if paired else None,variants=stats)
    reproduction=[]
    for obs in observations:
        row=obs['row']
        if not row.get('execution_quote_valid') or row['symbol'] not in inputs:
            continue
        _,decision=signals(row['timing_plan'],inputs[row['symbol']]['15m'],ms(obs['at']))
        reproduction.append(dict(signal_id=obs['signal_id'],at=obs['at'],matches=all(
            decision[k]==row['timing_trigger'][k] for k in ('ready','reason'))))
    save(out/'baseline_reproduction.json',reproduction)
    assert all(x['matches'] for x in reproduction), 'Recorded baseline reproduction mismatch'
    summary=dict(cutoff_utc=datetime.fromtimestamp(cutoff/1000,timezone.utc).isoformat(),plans=len(plans),
        baseline_reproduced=len(reproduction),baseline_mismatches=0,
        code_hashes={f:hashlib.sha256((ROOT/f).read_bytes()).hexdigest() for f in
                     ('entry_timing.py','scripts/compare_break_retest.py')},
        complete_entry_windows=sum(r['entry_window_complete'] for r in results),
        signals_with_pattern={v:sum(r.get('trigger_counts',{}).get(v,0)>0 for r in results) for v in VARIANTS},
        modeled_entries={v:sum(v in r['entries'] for r in results) for v in VARIANTS},
        horizons=horizons,errors=errors,promotion_allowed=False,
        assumptions={'entry':'next 5m open after closed 15m decision +15bps, explicit hypothetical price, no historical book',
            'same_filters':'original support, pivot, preparation, stop, expiry, pivot-to-pivot+0.15ATR price cap',
            'risk':'same original risk budget and notional cap; step-rounded quantity; costs included in stop sizing',
            'costs':'5bps fee each side, 15bps slippage each side, actual published funding',
            'exit':'original stop, 2R target, fixed 1h/4h/24h maximum hold',
            'availability':'no decision before first actual observation; original timing_start preserved'},
        limitations=['Scenarios are not executable READY decisions or actual trades; historical depth is unavailable in gaps.',
            'No portfolio capacity simulation; scenario PnL is not account return.',
            'Recent, overlapping development sample; no out-of-sample profitability conclusion.',
            'Missing, ambiguous, or immature outcomes are excluded, never assigned zero.'])
    save(out/'results.json',results);save(out/'summary.json',summary)
    print(json.dumps(summary,ensure_ascii=False,indent=2))
    return summary


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--offline',action='store_true')
    parser.add_argument('--source',type=Path,help='Keep the same frozen cohort and extend outcome coverage in a new output directory')
    args=parser.parse_args()
    if args.output.resolve()==ROOT/'data' or ROOT/'data' in args.output.resolve().parents:
        raise ValueError('Research output must be isolated from live data')
    run(args.output,int(datetime.now(timezone.utc).timestamp()*1000),offline=args.offline,source_path=args.source)
