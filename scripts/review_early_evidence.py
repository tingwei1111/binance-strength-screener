"""Reproducible diagnostic partitions of frozen actual signals, without tuning."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import statistics
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
import early_warning as ew
import early_evidence as ev
from scripts.backtest_early_warning import ms, prepare
from pipeline_utils import parse_utc


def save(p,x): p.write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False)+'\n')


def run(directory):
    base=directory/'backtest'
    source=json.loads((base/'sources.json').read_text())
    outcomes=json.loads((base/'results.json').read_text())
    plans,alerts=prepare(source['events'])
    snapshot=directory/'evidence_sources.json'
    if snapshot.exists():
        archived=json.loads(snapshot.read_text())
    else:
        earliest=min(ms(x['prepared_at_utc']) for x in plans.values())
        symbols={p['symbol'] for p in plans.values()}
        archived=[]
        for path in (ROOT/'data/history').rglob('manifest.json'):
            manifest=json.loads(path.read_text())
            timestamp=ms(manifest['archived_utc'])
            if not earliest-8*ew.HOUR <= timestamp <= source['cutoff_ms']: continue
            rankpath=path.parent/'binance_strength_ranking.json'
            if not rankpath.exists(): continue
            digest=hashlib.sha256(rankpath.read_bytes()).hexdigest()
            assert digest==manifest['artifacts']['binance_strength_ranking.json']['sha256']
            data=json.loads(rankpath.read_text())
            archived.append(dict(available_ms=max(timestamp,ms(data['metadata']['generated_utc'])),
                source=str(rankpath.relative_to(ROOT)), sha256=digest,
                metadata={k:data['metadata'][k] for k in ('execution_id','generated_utc','signal_bar_close_utc')},
                ranking=[{k:r[k] for k in ('symbol','resistance_levels_4h')} for r in data['ranking'] if r['symbol'] in symbols]))
        archived.sort(key=lambda x:x['available_ms'])
        save(snapshot,archived)
    raw_market={}
    for path in (base/'market').glob('*_spot.json'):
        raw_market[path.stem.removesuffix('_spot')]=json.loads(path.read_text())['raw']
    rows=[]
    for result in outcomes['rows']:
        plan=plans[result['plan_id']]
        observed=parse_utc(result['observed_utc']); now_ms=ms(result['observed_utc'])
        context=next((r for r in reversed(archived) if r['available_ms']<=now_ms),{})
        hourly=ew.closed_bars(plan['bars_1h'],ew.HOUR,ms(plan['prepared_at_utc']),61)
        obv=ev.obv_evidence(hourly)
        if result['stage']=='alerted':
            raw=alerts[result['plan_id']]['bars_5m']
        else:
            raw=raw_market.get(plan['symbol'],[])
        checked=ew.check_activation(plan,raw,observed)
        enriched=ew.add_evidence(checked,plan,raw,context)
        evidence=enriched.get('evidence')
        if not evidence:
            evidence=dict(obv=obv,flow={'supported':None,'status':'unknown'},
                          room={'supported':None,'status':'unknown'},status='incomplete')
        rows.append(dict(plan_id=result['plan_id'],symbol=result['symbol'],stage=result['stage'],
                         observed_utc=result['observed_utc'],evidence=evidence,
                         outcome_1h=result['perp']['1']))
    summary=[]
    for stage in ('prepared','alerted'):
        selected=[r for r in rows if r['stage']==stage]
        mature=[r for r in selected if r['outcome_1h'].get('net_status')=='complete']
        for feature in ('baseline','obv','flow','room','all'):
            def passed(r):
                if feature=='baseline':return True
                if feature=='all':return all(r['evidence'][k].get('supported') is True for k in ('obv','flow','room'))
                return r['evidence'][feature].get('supported') is True
            def unknown(r):
                if feature=='baseline':return False
                keys=('obv','flow','room') if feature=='all' else (feature,)
                return any(r['evidence'][k].get('supported') is None for k in keys)
            kept=[r for r in mature if passed(r)]
            excluded=[r for r in mature if not passed(r) and not unknown(r)]
            summary.append(dict(stage=stage,feature=feature,total=len(selected),mature=len(mature),
                passed=len(kept),failed=len(excluded),unknown=sum(unknown(r) for r in mature),
                symbols=len({r['symbol'] for r in kept}),
                mean_net_pct=statistics.mean(r['outcome_1h']['net_pct'] for r in kept) if kept else None,
                failed_mean_net_pct=statistics.mean(r['outcome_1h']['net_pct'] for r in excluded) if excluded else None))
    review=dict(cutoff_ms=source['cutoff_ms'],version=ev.VERSION,config=ev.CONFIG,config_hash=ev.CONFIG_HASH,
                rows=rows,summary=summary,limitations=[
                    'Retrospective fixed-feature partitions, not out-of-sample evidence or causal filter benefit.',
                    'Preparation has no three post-preparation 5m bars; flow remains pending.',
                    'Missing archived ranking or observation-time price remains unknown.',
                    'Funding included in realized hypothetical outcome; prospective headroom excludes future funding.',
                    'Do not compare preparation versus activation as if they were the same entry timestamp.'])
    save(directory/'review.json',review)
    return review


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--directory',type=Path,required=True)
    args=p.parse_args();print(json.dumps(run(args.directory)['summary'],ensure_ascii=False,indent=2))
