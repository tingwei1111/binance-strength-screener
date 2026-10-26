"""Standardized mature-cohort exit labels for the entry comparison; read-only APIs."""
import argparse
from collections import defaultdict, Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time
from urllib.parse import urlencode

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from pipeline_utils import parse_utc
from rank_binance_strength import fetch_json
from strategy_research import replay, BAR_MS, HORIZON_MS


def ms(value):return int(parse_utc(value).timestamp()*1000)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline-dir',type=Path,required=True)
    parser.add_argument('--comparison-dir',type=Path,required=True)
    args=parser.parse_args();base=args.baseline_dir;out=args.comparison_dir
    summary=json.loads((out/'summary.json').read_text());cutoff=ms(summary['data_cutoff_utc'])
    archives=json.loads((base/'archived_plans.json').read_text())
    signals={r['lifecycle']['signal_id']:r for a in archives for r in a['payload']['candidates'] if r.get('timing_plan')}
    # Every candidate gets its entire 4H opportunity window plus 24H outcome
    # window before entering the comparable pool, regardless of variant entry.
    mature={sid for sid,r in signals.items() if ms(r['expires_utc'])+HORIZON_MS <= cutoff}
    first=json.loads((out/'first_entries.json').read_text())
    selected={v:[e for e in entries if e['original_signal_id'] in mature] for v,entries in first.items()}
    groups=defaultdict(list)
    for entries in selected.values():
        for event in entries:groups[event['symbol']].append(event)
    cache=out/'outcome_inputs';cache.mkdir(exist_ok=True)
    inputs={};errors={};rate_limited=False
    for symbol,entries in sorted(groups.items()):
        start=min(ms(e['at']) for e in entries)//BAR_MS*BAR_MS
        end=max((ms(e['at'])+HORIZON_MS+BAR_MS-1)//BAR_MS*BAR_MS for e in entries)
        path=cache/(symbol+'.json')
        try:
            if path.exists():
                payload=json.loads(path.read_text())
                assert payload['start_ms']==start and payload['end_ms']==end
            else:
                if rate_limited:raise ValueError('DEFERRED_AFTER_RATE_LIMIT')
                kline_url='https://fapi.binance.com/fapi/v1/klines?'+urlencode(dict(symbol=symbol,interval='5m',startTime=start,endTime=end,limit=1000))
                raw=fetch_json(kline_url,attempts=1)
                assert isinstance(raw,list) and 0<len(raw)<1000
                funding_url='https://fapi.binance.com/fapi/v1/fundingRate?'+urlencode(dict(symbol=symbol,startTime=start,endTime=end,limit=1000))
                funding=fetch_json(funding_url,attempts=1)
                if not isinstance(funding,list) or not 0<len(funding)<1000:
                    raise ValueError('FUNDING_COVERAGE_UNVERIFIED')
                bars=[dict(open_time=b[0],open=float(b[1]),high=float(b[2]),low=float(b[3]),close=float(b[4]),close_time=b[6])
                      for b in raw if int(b[6])<cutoff]
                payload=dict(start_ms=start,end_ms=end,kline_url=kline_url,funding_url=funding_url,bars=bars,funding=funding,
                             retrieved_utc=datetime.now(timezone.utc).isoformat())
                path.write_text(json.dumps(payload,ensure_ascii=False,indent=2))
                time.sleep(.2)
            inputs[symbol]=payload
            print(symbol,'available',flush=True)
        except Exception as exc:
            errors[symbol]=str(exc)
            if '429' in str(exc) or '418' in str(exc):rate_limited=True
            print(symbol,'unavailable',str(exc),flush=True)
    outcomes={v:[] for v in first}; result={}
    for variant,entries in selected.items():
        failed=[]
        for event in entries:
            if event['symbol'] not in inputs:
                failed.append(event['original_signal_id']);continue
            data=inputs[event['symbol']]
            try:
                label=replay(event['row'],data['bars'],data['funding'],cutoff)
                label['original_signal_id']=event['original_signal_id']
                label['variant']=variant
                outcomes[variant].append(label)
            except ValueError as exc:
                failed.append(event['original_signal_id']);errors[variant+':'+event['symbol']]=str(exc)
        usable=[r for r in outcomes[variant] if not r['execution_ambiguous']]
        result[variant]=dict(comparable_signals=len(mature),entries=len(entries),
            no_entry_signals=len(mature)-len(entries),labels=len(outcomes[variant]),
            ambiguous=sum(r['execution_ambiguous'] for r in outcomes[variant]),missing_labels=len(failed),
            usable_labels=len(usable),mean_net_r=sum(r['net_r'] for r in usable)/len(usable) if usable else None,
            win_rate=sum(r['net_r']>0 for r in usable)/len(usable) if usable else None,
            exit_reasons=dict(Counter(r['exit_reason'] for r in usable)),
            newer_entries_pending_comparison=len(first[variant])-len(entries))
    payload=dict(data_cutoff_utc=summary['data_cutoff_utc'],mature_cohort_signals=len(mature),variants=result,
                 errors=errors,promote_allowed=False,
                 limitations=['Fixed original stop, 2R target or 24h exit; fees 5bps per side, exit slippage 15bps, published funding.',
                 'Only cohorts with the complete 4h entry opportunity plus 24h horizon enter this comparison.',
                 'Ambiguous partial-entry candles or bars touching both exits are excluded from mean returns.',
                 'Conditional per-entry net R is not a portfolio return; overlapping signals are not independent.',
                 'Research hypotheses evaluated on a small development sample, not out-of-sample proof.'])
    (out/'outcome_summary.json').write_text(json.dumps(payload,ensure_ascii=False,indent=2))
    (out/'outcomes.json').write_text(json.dumps(outcomes,ensure_ascii=False,indent=2))
    print(json.dumps(payload,ensure_ascii=False,indent=2),flush=True)


if __name__=='__main__':main()
