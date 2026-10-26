"""Offline ablation on frozen candidates, quotes and order books; never sends.

SMA3 is an explicitly different confirmation/zone hypothesis, not a production
timing signal. Missing books stay unknown. No historical fills are invented.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import copy
from dataclasses import asdict, replace
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from entry_timing import ENTRY_PLAN_VERSION, make_plan, notification_verdict
from entry_quality import assess_entry
from execution_audit import validate_depth, utc_ms
from pending_execution import evaluate_pending_candidate, _evaluate_pending_candidate
from pipeline_utils import parse_utc
from signal_lifecycle import decide, expire, from_mapping

VARIANTS = ('baseline', 'route_only', 'route_and_zone', 'sma3_below')


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2)+'\n')


def sma3_candidate(candidate, *, quote, depth, candles, observed_at):
    """Research only: new closed-bar SMA3, current ask and fill strictly below it."""
    row = copy.deepcopy(candidate)
    plan = row['timing_plan']
    closed = [b for b in candles if int(b[6]) < observed_at.timestamp()*1000]
    if (len(closed) < 3 or observed_at.timestamp()*1000-int(closed[-1][6]) > 900000
            or any(int(b[0])-int(a[0]) != 900000 for a,b in zip(closed,closed[1:]))):
        raise ValueError('SMA3_CANDLE_INPUTS_UNAVAILABLE')
    start = int(plan['timing_start_ms'])
    if any(float(b[3]) <= row['initial_stop'] for b in closed if int(b[0]) >= start):
        row.update(status='REJECTED',entry_status='structure_invalidated',execution_ready=False)
        return row
    sma = sum(Decimal(str(b[4])) for b in closed[-3:])/3
    tick = Decimal(str(row['futures_tick_size']))
    low = (Decimal(str(row['initial_stop']))/tick).to_integral_value(rounding=ROUND_FLOOR)*tick+tick
    high = ((sma/tick).to_integral_value(rounding=ROUND_CEILING)-1)*tick
    if not high >= low > 0:
        row.update(status='PENDING',entry_status='waiting_sma3',execution_ready=False)
        return row
    row.pop('timing_plan')
    row.update(entry_zone_low=float(low),entry_zone_high=float(high))
    row['lifecycle']=dict(row['lifecycle'],entry_mode='PULLBACK',entry_zone_low=float(low),entry_zone_high=float(high))
    result = _evaluate_pending_candidate(row, quote=quote, depth=depth, candles=closed, observed_at=observed_at)
    eligible = (int(closed[-1][6]) > start and Decimal(str(quote['askPrice'])) < sma
                and result.get('simulated_entry_price',float('inf')) < float(sma))
    result['entry_15m_confirmed'] = eligible
    if eligible and result.get('entry_status') == 'waiting_15m_confirmation':
        result.update(status='READY',entry_status='ready',execution_ready=True,last_error=None)
    elif not eligible:
        result.update(status='PENDING',entry_status='waiting_sma3',execution_ready=False)
    state = expire(from_mapping(result['lifecycle']),at=observed_at)
    state = decide(state,at=observed_at,price=result.get('simulated_entry_price') or float(quote['askPrice']),
                   confirmed=eligible,execution_checks_pass=result.get('execution_ready') is True)
    result['lifecycle']=asdict(state)
    result['execution_ready']=state.entry_state.value=='READY'
    result['status']='READY' if result['execution_ready'] else 'EXPIRED' if state.signal_state.value=='EXPIRED' else 'REJECTED' if state.signal_state.value=='INVALIDATED' else 'PENDING'
    result.update(assess_entry(result,observed_at))
    if result['entry_policy_allowed'] is not True:
        result.update(status='PENDING',entry_status='waiting_regime',execution_ready=False)
    result['sma3_hypothesis']={'version':'sma3-below-closed-15m-v1','value':float(sma),
        'confirmation_model':'price_below_sma3_only_not_reversal','research_only':True}
    # Keep the fixed original stop/start for the next observation, without
    # making the production timing-v2 validator interpret this experiment.
    result['research_original_timing_plan']=plan
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input-dir',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    args=parser.parse_args(); source=args.input_dir.resolve(); out=args.output_dir.resolve()
    if source==out: raise ValueError('output must be separate from frozen inputs')
    out.mkdir(parents=True,exist_ok=True)
    obs=json.loads((source/'observation_verdicts.json').read_text())
    archives=json.loads((source/'archived_plans.json').read_text())
    originals={}; rows={}; input_hashes={}
    for archive in archives:
        selected=[r for r in archive['payload']['candidates'] if r.get('timing_plan')]
        if not selected: continue
        path=ROOT/Path(archive['path']).parent/'binance_strength_ranking.json'
        ranking=json.loads(path.read_text())
        input_hashes[str(path.relative_to(ROOT))]=hashlib.sha256(path.read_bytes()).hexdigest()
        lookup={r['symbol']:r for r in ranking['ranking']}
        for row in selected:
            originals[row['plan_id']]=row
            rows[row['plan_id']]=lookup[row['symbol']]
    states={variant:{} for variant in VARIANTS}
    for key, original in originals.items():
        for variant in VARIANTS:
            row=copy.deepcopy(original)
            row['futures_tick_size']=rows[key]['futures_tick_size']
            if variant in {'route_only','route_and_zone'}:
                plan_source=dict(rows[key],signal_origin=row.get('signal_origin','strength'),
                    trade_setup=row['trade_setup'],entry_zone_low=row['entry_zone_low'],
                    entry_zone_high=row['entry_zone_high'],initial_stop=row['initial_stop'],
                    prior_high_20=row['timing_plan']['box_top'])
                plan=make_plan(plan_source,
                    row['timing_plan']['timing_start_ms'],timing_version=ENTRY_PLAN_VERSION)
                row['lifecycle']['entry_mode']=plan['entry_mode'] if plan['entry_mode']!='OBSERVE' else 'PULLBACK'
                if variant=='route_and_zone':
                    row['timing_plan']=plan
                    row['support_zone']={'low':row['entry_zone_low'],'high':row['entry_zone_high']}
            if variant!='baseline':
                row['lifecycle']['strategy_version']='2.10.0-replay-'+variant
            states[variant][key]=row
    candles={path.stem:json.loads(path.read_text())['bars'] for path in (source/'candles').glob('*.json')}
    events=[]; first={v:{} for v in VARIANTS}; errors=Counter()
    for observation in obs:
        original=observation['row']; key=original['plan_id']; at=parse_utc(observation['at'])
        if not observation['fresh_evidence']:
            errors['historical_observation_without_fresh_book']+=1
            continue
        bars=[b for b in candles[original['symbol']] if int(b[6]) < at.timestamp()*1000][-21:]
        depth=original['execution_depth']
        try:
            validate_depth(depth,at,after_ms=int(bars[-1][6]))
        except ValueError as exc:
            errors[str(exc)]+=1; continue
        assert original.get('active_entry_policy')=='baseline', 'non-baseline policy requires historical policy replay'
        quote={'askPrice':depth['asks'][0][0],'bidPrice':depth['bids'][0][0]}
        for variant in VARIANTS:
            candidate=states[variant][key]
            if candidate.get('status') in {'REJECTED','EXPIRED','OBSERVING'}:
                continue
            try:
                if variant=='sma3_below':
                    candidate=copy.deepcopy(candidate)
                    candidate['timing_plan']=candidate.pop('research_original_timing_plan',candidate.get('timing_plan'))
                    result=sma3_candidate(candidate,quote=quote,depth=depth,candles=bars,observed_at=at)
                else:
                    result=evaluate_pending_candidate(candidate,quote=quote,depth=depth,candles=bars,observed_at=at)
                for field in ('market_event_time','received_at','decision_at','execution_quote_valid'):
                    result[field]=original[field]
                result['confirmation_bar_close_utc']=utc_ms(int(bars[-1][6]))
                result['last_checked_utc']=observation['at']
                verdict=notification_verdict(result,observed_at=at,source_matches=True)
                accepted=verdict[0].startswith('✅')
                states[variant][key]=result
                event={'variant':variant,'original_signal_id':observation['signal_id'],
                    'original_plan_id':key,'symbol':original['symbol'],'at':observation['at'],
                    'accepted':accepted,'verdict':verdict,'row':result}
                events.append(event)
                if accepted:first[variant].setdefault(observation['signal_id'],event)
            except (ValueError,KeyError,TypeError) as exc:
                errors[variant+':'+str(exc)]+=1
    summary={'scope':'frozen 53 signals, original observed decision times and depth; counterfactual variants only',
        'data_cutoff_utc':max(o['at'] for o in obs),'candidate_signals':len({o['signal_id'] for o in obs}),
        'passed_signals':{v:len(x) for v,x in first.items()},'errors':dict(errors),
        'promote_sma3':False,'performance':'not evaluated; opportunity counts are not return estimates',
        'sma3_definition':'current ask and estimated fill strictly below SMA of latest 3 closed 15m closes; newest close after arming; original stop and execution gates',
        'input_hashes':input_hashes,
        'source_hashes':{name:hashlib.sha256((ROOT/name).read_bytes()).hexdigest() for name in
            ('entry_timing.py','pending_execution.py','strategy_diagnostics.py','scripts/compare_entry_variants.py')}}
    baseline_recorded=len({o['signal_id'] for o in obs if o['full_ready']})
    assert len(first['baseline'])==baseline_recorded, 'baseline reproduction failed'
    for variant in VARIANTS:
        for event in first[variant].values():
            row=event['row']; original=originals[event['original_plan_id']]
            assert row['initial_stop']==original['initial_stop']
            assert row['estimated_loss_at_stop_usdt']<=original['risk_budget_usdt']+1e-6
    save(out/'summary.json',summary);save(out/'events.json',events)
    save(out/'first_entries.json',{v:list(x.values()) for v,x in first.items()})
    print(json.dumps({k:v for k,v in summary.items() if k not in {'input_hashes','source_hashes'}},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
