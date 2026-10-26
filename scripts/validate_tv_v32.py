"""Validate exported v3.2 Pine Logs. No exchange or account access."""
from __future__ import annotations
import argparse
import collections
import datetime as dt
import hashlib
import json
import pathlib
import shutil
import time
from validate_tv_v31 import records, pf, describe

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT / 'docs' / 'v32_validation'
OLD = ROOT / 'docs' / 'v31_validation'


def analyze(path):
    rows = records(path)
    audits = [r for r in rows if r['kind'] == 'audit']
    assert len(audits) == 1, (path, 'expected one fresh run', len(audits))
    a = audits[0]
    ts = [r for r in rows if r['kind'] == 'trade']
    cs = [r for r in rows if r['kind'] == 'candidate']
    assert len(ts) == a['closed']
    assert len(cs) == a['candidates'] == a['submitted'] + a['first_reject_total']
    assert sum(c['first_reject'] >= 0 for c in cs) == a['first_reject_total']
    assert len({t['signal_time'] for t in ts}) == len(ts)
    assert a['filled'] <= a['submitted']
    assert abs(sum(t['net'] for t in ts) - a['net']) < 1e-6
    assert abs(a['sum_net'] - a['net']) < 1e-6
    for r in rows:
        for key in ['symbol', 'mode', 'window', 'cost_mode', 'model_ticks', 'model_fee_pct']:
            assert r[key] == a[key], (path, 'mixed runs', key)
    for t in ts:
        expected = (t['exit']-t['entry'])*t['qty']*t['pointvalue']-t['commission']
        assert abs(expected-t['net']) < 1e-6
        assert abs(t['net']-t['tv_profit']) < 1e-6
        assert abs(t['net']/(t['distance']*t['qty']*t['pointvalue'])-t['net_r']) < 1e-6
        assert t['entry_time'] <= t['exit_time']
    if a['mode'] == 'C: A + 4H trend':
        by_time = {c['time']: c for c in cs}
        for c in cs:
            if c['htf_ready']:
                # A confirmed HTF bar must already be closed at the 15m bar open.
                assert c['htf_closed_at'] <= c['time']
                assert c['time'] - c['htf_closed_at'] < 4 * 3600 * 1000
                expected_up = c['htf_close'] > c['htf_ema50'] > c['htf_ema50_prev']
                assert bool(c['htf_up']) == expected_up
            if c['first_reject'] == -1:
                assert c['htf_ready'] and c['htf_up']
        for t in ts:
            assert by_time[t['signal_time']]['first_reject'] == -1
            assert by_time[t['signal_time']]['htf_up'] == 1
        assert sum(c['first_reject'] == 6 for c in cs) == a['htf_data_first_rejects']
        assert sum(c['first_reject'] == 7 for c in cs) == a['htf_trend_first_rejects']
    months = collections.defaultdict(list)
    if a['window'] == 'Frozen history':
        for month in range(2, 10):
            months[f'2026-{month:02}'] = []
    for t in ts:
        month = dt.datetime.fromtimestamp(t['entry_time']/1000, dt.timezone.utc).strftime('%Y-%m')
        months[month].append(t)
    result = dict(file=path.name, sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        audit=a, pf=pf([t['net'] for t in ts]), equal_r_pf=pf([t['net_r'] for t in ts]),
        net_r=describe([t['net_r'] for t in ts]),
        monthly_entry_cohorts={m: dict(n=len(v), net=sum(t['net'] for t in v), net_r_mean=sum(t['net_r'] for t in v)/len(v) if v else None) for m,v in months.items()},
        first_reject_counts=dict(collections.Counter(c['first_reject'] for c in cs)),
        same_bar_closes=sum(t['bars'] == 1 for t in ts))
    if ts:
        largest = max(ts, key=lambda t:t['net'])
        without = [t for t in ts if t is not largest]
        result['remove_largest_existing_ledger_only'] = dict(largest_net=largest['net'],
            net=sum(t['net'] for t in without), pf=pf([t['net'] for t in without]))
    symbol = a['symbol'].split(':')[-1].removesuffix('.P')
    funding_file = OLD / f'{symbol}_funding.json'
    if funding_file.exists() and a['window'] == 'Frozen history':
        rates = json.loads(funding_file.read_text())['records']
        ledger = []
        for t in ts:
            definite, uncertain, estimated = 0.0, [], 0.0
            for f in rates:
                ft = int(f['fundingTime'])
                cf = -t['qty']*t['pointvalue']*float(f['markPrice'])*float(f['fundingRate'])
                if t['entry_time'] <= ft < t['exit_time']:
                    estimated += cf
                if t['entry_time']+900000 <= ft < t['exit_time']:
                    definite += cf
                elif t['entry_time'] <= ft < t['exit_time']+900000:
                    uncertain.append(cf)
            ledger.append(dict(signal_time=t['signal_time'], estimated=estimated,
                lower=definite+sum(min(0,v) for v in uncertain),
                upper=definite+sum(max(0,v) for v in uncertain), net_after=t['net']+estimated))
        result['funding'] = dict(method='Entry<=funding<exit timestamp join; bar boundary range retained; not an actual account bill',
            estimated=sum(r['estimated'] for r in ledger), lower=sum(r['lower'] for r in ledger),
            upper=sum(r['upper'] for r in ledger), net_after=sum(r['net_after'] for r in ledger),
            pf_after=pf([r['net_after'] for r in ledger]), ledger=ledger)
    if a['mode'] == 'A: RSI + BB' and a['cost_mode'] == 'Legacy 10 ticks' and a['window'] == 'Frozen history':
        baseline_file = OLD / f'{symbol.lower().removesuffix("usdt")}_trial3_window2_slip10_limit0.csv'
        if baseline_file.exists():
            old = [r for r in records(baseline_file) if r['kind'] == 'trade']
            assert len(old) == len(ts), (path, 'baseline trade count changed')
            fields = ['signal_time','entry_time','exit_time','entry','exit','qty','net','distance','reason']
            for x,y in zip(old, ts):
                for k in fields:
                    assert abs(x[k]-y[k]) < 1e-6 if isinstance(x[k], (int,float)) else x[k]==y[k], (path,k,x[k],y[k])
            result['baseline_regression'] = dict(matched_trades=len(ts), fields=fields, source=baseline_file.name)
    return result


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--capture')
    p.add_argument('--expect-mode')
    p.add_argument('--expect-symbol')
    p.add_argument('--expect-revision')
    p.add_argument('--analyze', action='store_true')
    a = p.parse_args()
    OUT.mkdir(exist_ok=True)
    if a.capture:
        source = max(pathlib.Path.home().joinpath('Downloads').glob('pine-logs-Ting v3.2*.csv'),key=lambda p:p.stat().st_mtime_ns)
        if not 0 <= time.time() - source.stat().st_mtime <= 300:
            raise ValueError('No fresh Pine export in Downloads; refusing to reuse an old run.')
        audits = [r for r in records(source) if r['kind'] == 'audit']
        if len(audits) != 1:
            raise ValueError('Expected one completed run in the new export.')
        for field, expected in [('mode', a.expect_mode), ('symbol', a.expect_symbol), ('revision', a.expect_revision)]:
            if expected is not None and audits[0].get(field) != expected:
                raise ValueError(f'Export {field} does not match the requested run: {expected}')
        target = OUT / (a.capture+'.csv')
        if target.exists():
            raise FileExistsError(target)
        shutil.copy2(source,target)
        print(json.dumps(dict(captured=str(target), source=str(source)),ensure_ascii=False))
    if a.analyze:
        results = {p.stem:analyze(p) for p in sorted(OUT.glob('*.csv'))}
        (OUT/'analysis.json').write_text(json.dumps(results,ensure_ascii=False,indent=2))
        print(json.dumps({k:dict(n=v['audit']['closed'],net=v['audit']['net'],pf=v['pf'],equal_r_pf=v['equal_r_pf'],mean_net_r=v['net_r'].get('mean'),regression=v.get('baseline_regression'),funding_net=v.get('funding',{}).get('net_after')) for k,v in results.items()},ensure_ascii=False))


if __name__ == '__main__':
    main()
