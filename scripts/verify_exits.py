"""Verify a noncompact matched-exits-v1 report against an offline SQLite snapshot.

Use --archive for the snapshot folder and --report for the matching JSON.
When multiple experiments are present, select exactly one with --experiment.
"""
import argparse
import csv
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone, timedelta
import hashlib
import itertools
import json
from math import ceil, fsum, isclose, isfinite
from pathlib import Path
import random
import sqlite3
from statistics import fmean

ROOT = Path(__file__).resolve().parents[1]
TW = timezone(timedelta(hours=8))
BAR, DAY = 300_000, 86_400_000
MAIN = ['1R', '1.5R', '2R', 'half_trail']
FIXED = ['0.75R', '1R', '1.25R', '1.5R', '1.75R', '2R', '2.25R']
POLICIES = FIXED + ['half_trail']
EPS = 1e-10


def check(cond, reason):
    if not cond:
        raise ValueError(reason)


def same(a, b, label):
    check(isfinite(a) and isfinite(b) and isclose(a, b, rel_tol=0, abs_tol=EPS), label)


def readonly(folder, name):
    path = (folder / f'{name}.sqlite3').resolve(strict=True)
    for suffix in ('-wal', '-journal'):
        side = Path(str(path) + suffix)
        check(not side.exists() or side.stat().st_size == 0, 'Use a consistent offline SQLite backup')
    db = sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)
    db.execute('PRAGMA query_only=ON')
    return db


def until(entry):
    return ((entry + DAY + BAR - 1) // BAR) * BAR


def stamp(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc)


def eligible(folder, key, exp, when):
    first = {}
    snapshots = 0
    with closing(readonly(folder, 'signal_lifecycle')) as db:
        for payload, in db.execute("SELECT payload FROM entry_observations WHERE "
                                   "json_extract(payload,'$.status')='READY' ORDER BY at,rowid"):
            row = json.loads(payload)
            if row.get('observation_phase') == 'allocation' or row.get('experiment_id') != key:
                continue
            t = int(datetime.fromisoformat(row['quote_observed_utc'].replace('Z', '+00:00')).timestamp()*1000)
            if t > when:
                continue
            check(row['experiment'] == exp and not row.get('experiment_quarantine'), 'experiment mismatch')
            check(all(row.get(k) is True for k in ('execution_ready', 'execution_quote_valid',
                  'entry_15m_confirmed', 'entry_policy_allowed')), 'invalid READY')
            snapshots += 1
            sid = row['lifecycle']['signal_id']
            if sid not in first or t < first[sid][0]:
                first[sid] = (t, row)
    return snapshots, first


def verify_market(db, digest, t):
    symbol, raw = db.execute('SELECT symbol,payload FROM research_inputs WHERE id=?', (digest,)).fetchone()
    market = json.loads(raw)
    data = json.dumps(market, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
    check(hashlib.sha256(data).hexdigest() == digest and symbol == t['symbol'], 'input hash or symbol')
    records = [json.loads(row[0]) for row in db.execute(
        'SELECT payload FROM replay_outcomes WHERE signal_id=? AND entry_ms=?', (t['signal_id'], t['entry_ms']))]
    old = [r for r in records if r['input_digest'] == digest and r['target_r'] == 1]
    check(len(old)==1 and old[0]['exit_ms'] == t['policies']['1R']['exit_ms'], '1R ledger')
    same(old[0]['net_r'], t['policies']['1R']['net_r'], '1R ledger result')
    start = t['entry_ms']
    raw_bars = market['bars']
    index = {b['open_time']: b for b in raw_bars}
    check(len(index) == len(raw_bars), 'duplicate bar')
    path = [index[k] for k in range(start//BAR*BAR, until(start), BAR)]
    for bar in path:
        o,h,l,c = (float(bar[k]) for k in ('open','high','low','close'))
        check(0 < l <= min(o,c) <= max(o,c) <= h and isfinite(h), 'OHLC')
        check(bar['close_time']+1 == bar['open_time']+BAR, 'bar duration')
    funding = market['funding']
    check(len(funding) == len({(row['fundingTime'], row.get('rateType','REGULAR')) for row in funding}),
          'duplicate funding')
    return path, funding


def replay(t, bars, funding, policy):
    # Derive barrier times from scratch. After a partial fill, prior highs
    # become usable at the start of the next bar, not within the trigger bar.
    start, e, stop = (t[k] for k in ('entry_ms','entry_price','initial_stop'))
    risk = e-stop
    check(e>stop>0, 'invalid risk')
    split = policy == 'half_trail'
    target = e + (1 if split else float(policy[:-1]))*risk
    partial = False
    unclear = False
    legs = []
    for idx, b in enumerate(bars):
        if partial:
            stop = max(stop, e, float(bars[idx-1]['high']) - risk)
        hit_stop = float(b['low']) <= stop
        hit_target = not partial and float(b['high']) >= target
        at = b['open_time'] + BAR
        if hit_stop or hit_target:
            unclear |= (b['open_time'] < start or (hit_stop and hit_target))
        if hit_stop:
            legs.append((at, min(float(b['open']),stop), .5 if partial else 1.))
            break
        if hit_target:
            legs.append((at, target, .5 if split else 1.))
            if not split:
                break
            partial = True
    else:
        legs.append((until(start), float(bars[-1]['close']), .5 if partial else 1.))
    proceeds = fsum(x*q for _,x,q in legs)
    gross = (proceeds-e)/risk
    commission = .0005*(e + proceeds)/risk
    slip = .0015*proceeds/risk
    carry = fsum(float(f['markPrice'])*float(f['fundingRate']) *
                 fsum(q for end,_,q in legs if start < int(f['fundingTime']) <= end)
                 for f in funding)/risk
    result = dict(gross_r=gross, fees_r=commission, exit_slippage_r=slip, funding_r=carry,
                  net_r=gross-commission-slip-carry)
    if policy in MAIN:
        logged = t['policies'][policy]
        check(logged['execution_ambiguous'] == unclear and len(legs) == len(logged['legs']), 'path mismatch')
        for (at,price,weight), leg in zip(legs,logged['legs']):
            check(at == leg['exit_ms'] and weight == leg['fraction'], 'exit time / fraction mismatch')
            same(price, leg['price'], 'exit price')
        for k, v in result.items():
            same(v, logged[k], k)
    return dict(result, ambiguous=unclear)


def return_at(row, p, cost=1.0):
    r = row[p]
    return r['net_r'] - (cost-1)*(r['fees_r'] + r['exit_slippage_r'])


def avg(rows, p, cost=1.0):
    return fmean(return_at(r, p, cost) for r in rows)


def delta(row, p):
    return return_at(row,p) - return_at(row,'1R')


def check_totals(c, rows, fixed):
    for cohort, group, policies in [(rows, c['stress'], MAIN), (fixed, c['stress']['targets'], FIXED)]:
        check(len(cohort)==group['common_n'] and cohort, 'no eligible observations')
        for cost in (1,1.5,2):
            for p in policies:
                reference = group['costs'][f'{cost}x'][p]
                same(avg(cohort,p,cost), reference['mean_net_r'], 'stress result')
                same(fmean(return_at(r,p,cost)>0 for r in cohort), reference['win_rate'], 'wins')
                same(avg(cohort,p,cost)-avg(cohort,'1R',cost), reference['mean_delta_vs_1r'], 'delta')


def audit(folder, report, key):
    check(report['status']=='complete' and report['model']=='matched-exits-v1' and not report['compact'],
          'a complete, noncompact matched-exits-v1 report is required')
    exp = report['experiments'][key]
    c = exp['comparison']
    check(c['experiment_id']==key and exp['status']=='complete' and not exp['missing_mature_signals'],
          'sample incomplete')
    check(c['fee_rate_per_side']==.0005 and c['exit_slippage']==.0015, 'different cost model')
    asof = datetime.fromisoformat(report['as_of'].replace('Z','+00:00'))
    cutoff = int(asof.timestamp()*1000)
    count, first = eligible(folder, key, exp['experiment'], cutoff)
    check(len(first) == exp['unique_signals'], 'different signal count')
    mature = {s for s,(time,_) in first.items() if until(time) <= cutoff}
    check(len(first) - len(mature) == exp['pending_24h'], 'maturity mismatch')
    check(len(mature) == c['n'] == len(c['trades']) == len(c['input_digests']) and
          mature == {t['signal_id'] for t in c['trades']}, 'changed or duplicate cohort')
    rows, fixed = [], []
    with closing(readonly(folder, 'strategy_research')) as db:
        for trade, digest in zip(c['trades'], c['input_digests']):
            start, quote = first[trade['signal_id']]
            check(trade['entry_ms']==start and trade['symbol']==quote['symbol'], 'first quote mismatch')
            same(trade['entry_price'], quote['simulated_entry_price'], 'entry')
            same(trade['initial_stop'], quote['initial_stop'], 'stop')
            bars, funding = verify_market(db,digest,trade)
            row = {p:replay(trade,bars,funding,p) for p in POLICIES}
            t = stamp(start)
            row.update(symbol=trade['symbol'], time=t.astimezone(TW).isoformat(), week=t.strftime('%G-W%V'),
                       month=t.strftime('%Y-%m'), input_digest=digest)
            check(trade['ambiguous'] == any(row[p]['ambiguous'] for p in MAIN), 'ambiguity mismatch')
            if not trade['ambiguous']:
                rows.append(row)
                if not any(row[p]['ambiguous'] for p in POLICIES):
                    fixed.append(row)
    check(len(rows)==c['common_n'], 'main sample')
    check(rows and fixed, 'no complete paired trades')
    check_totals(c,rows,fixed)
    return asof, count, rows, fixed


def resample(rows, policies):
    # Enumerate the empirical ordered UTC-week block bootstrap when tractable.
    blocks = defaultdict(list)
    for r in rows:
        blocks[r['week']].append(r)
    n = len(blocks)
    if n<2:
        return None,0
    if n<=6:
        choices = itertools.product(range(n), repeat=n)
    else:
        rng = random.Random(216)
        choices = (rng.choices(range(n), k=n) for _ in range(10000))
    sums = [[len(g), *(fsum(return_at(r,p) for r in g) for p in policies)] for g in blocks.values()]
    draws = {p:[] for p in policies}
    for pick in choices:
        stats = [fsum(a) for a in zip(*(sums[i] for i in pick))]
        baseline = stats[1+policies.index('1R')]
        for p, value in zip(policies,stats[1:]):
            draws[p].append((value - (0 if p=='1R' else baseline))/stats[0])
    num = len(draws['1R'])
    return {p:[sorted(values)[ceil(a*num)-1] for a in (.025,.975)] for p,values in draws.items()},num


def details(rows, policies):
    intervals, reps = resample(rows, policies)
    result = {}
    times = sorted({r['week'] for r in rows})
    for p in policies:
        ds = [delta(r,p) for r in rows]
        s = dict(n=len(rows), net=avg(rows,p), net_1_5x=avg(rows,p,1.5), net_2x=avg(rows,p,2),
                 positive=sum(return_at(r,p)>0 for r in rows), paired=fmean(ds),
                 better=sum(v>EPS for v in ds), same=sum(abs(v)<=EPS for v in ds),
                 worse=sum(v< -EPS for v in ds),
                 bootstrap_mean_if_1R_else_delta=intervals[p] if intervals else None, replicates=reps)
        for label,func in [('week',lambda r:r['week']), ('month',lambda r:r['month']),
                           ('symbol',lambda r:r['symbol']), ('trade',lambda r:r['time']+' '+r['symbol'])]:
            s['exclude_'+label]={}
            for k in sorted({func(r) for r in rows}):
                keep = [r for r in rows if func(r)!=k]
                if keep:
                    s['exclude_'+label][k]=dict(n=len(keep),net=avg(keep,p),paired=fmean(delta(r,p) for r in keep))
        if len(times)>=2:
            for name,which in [('earlier',times[:len(times)//2]),('later',times[len(times)//2:])]:
                g=[r for r in rows if r['week'] in which]
                s[name]=dict(weeks=which, n=len(g), net=avg(g,p), paired=fmean(delta(r,p) for r in g))
        result[p]=s
    return result


def write_outputs(out, report, key, raw_hash, asof, count, rows, fixed):
    exp = report['experiments'][key]
    c = exp['comparison']
    summary = details(rows, MAIN)
    grid = details(fixed, FIXED)
    stats=dict(as_of=asof.isoformat(), report_sha256=raw_hash, experiment_id=key,
               strategy_version=c['strategy_version'], policy_snapshots=count, pending=exp['pending_24h'],
               unique_signals=exp['unique_signals'], ambiguous=c['ambiguous_n'], common=summary,
               fixed=grid, promotion_allowed=False)
    out.mkdir(exist_ok=True,parents=True)
    (out/'robustness.json').write_text(json.dumps(stats,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
    with (out/'paired.csv').open('w',encoding='utf-8-sig',newline='') as handle:
        w=csv.writer(handle)
        w.writerow(['entry_Taipei','UTC_week','symbol','policy','net_R','delta_R_vs_1R','gross_R',
                    'fees_R','exit_slippage_R','funding_R','net_R_2x','market_digest'])
        for r in rows:
            for p in POLICIES if r in fixed else MAIN:
                x=r[p]
                w.writerow([r['time'],r['week'],r['symbol'],p,x['net_r'],delta(r,p),x['gross_r'],
                            x['fees_r'],x['exit_slippage_r'],x['funding_r'],return_at(r,p,2),r['input_digest']])
    print(json.dumps({p:{k:v for k,v in s.items() if not k.startswith('exclude_')} for p,s in
                     [*summary.items(),('1.75R',grid['1.75R'])]},indent=1))


if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--archive',type=Path,required=True)
    ap.add_argument('--report',type=Path,required=True)
    ap.add_argument('--experiment',default=None)
    ap.add_argument('--output-dir',type=Path,default=ROOT/'output/exit-check')
    a=ap.parse_args()
    data=a.report.read_bytes()
    payload=json.loads(data)
    ids=payload['experiments']
    check(a.experiment in ids or (not a.experiment and len(ids)==1), 'Specify one --experiment ID')
    eid=a.experiment or next(iter(ids))
    dest=a.output_dir
    results=audit(a.archive,payload,eid)
    write_outputs(dest,payload,eid,hashlib.sha256(data).hexdigest(),*results)
