"""Independent V2.19 filter study. Never writes to the signal or execution stores."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing, ExitStack
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
from statistics import fmean

from entry_timing import _validate_v3_confirmation
from pipeline_utils import atomic_write_json, atomic_write_text, canonical_sha256
from research_accounting import ACCOUNTING_VERSION, DAY_MS, evaluate_exit, horizon_ms, stress_long_exit
from scripts.compare_exits import captured_sample, readonly
from strategy_research import first_ready_quotes

MODEL = 'top10-retest-v2.19.0'
CONTROL = '2.16.0'
STEP = 4 * 3_600_000
GATES = {'persistent': '連三輪 Top10', 'retest': '突破區回測', 'price_oi': '價與合約 OI 同升',
         'volume': '量比至少 1', 'funding': '資金費低於 P90', 'market': 'BTC 與市場廣度'}
NAME = 'top50_quality_shadow'


def _ms(text):
    dt = datetime.fromisoformat(text.replace('Z', '+00:00'))
    if dt.tzinfo is None:
        raise ValueError('UTC offset required')
    return int(dt.timestamp() * 1000)


def _valid(value):
    return type(value) in (int, float) and math.isfinite(value)


def _change(before, after):
    if _valid(before) and _valid(after) and min(before, after) > 0:
        return (after / before - 1) * 100
    return None


def _scans(db, cutoff):
    """Use one scheduled publication per 4h close, version and configuration."""
    scans = defaultdict(dict)
    for run, bar, generated, recorded, version, config, regime, size in db.execute(
        """SELECT run_id,signal_bar_close_utc,generated_utc,recorded_utc,strategy_version,
                  strategy_config_hash,regime,ranked_symbols FROM signal_runs
           WHERE run_type='scheduled' AND strategy_version IN ('2.12.0','2.16.0')
           ORDER BY julianday(recorded_utc),run_id"""
    ):
        end, at = _ms(bar), _ms(recorded)
        series = scans[version, config]
        if (not config or end in series or (end + 1) % STEP
                or not end < _ms(generated) <= at <= cutoff or at >= end + STEP):
            continue
        rows = list(db.execute('SELECT symbol,strength_rank,signal_close FROM signals WHERE run_id=?', (run,)))
        if (len(rows) != size or size < 10 or len({x[0] for x in rows}) != size
                or {x[1] for x in rows} != set(range(1, size + 1))):
            continue
        series[end] = dict(run=run, at=at, regime=regime, ranks={s: n for s, n, _ in rows},
                           prices={s: p for s, _, p in rows})
    return {k: v for k, v in scans.items() if v}


def _rank_path(series, bar, symbol):
    return [series.get(bar - i * STEP, {}).get('ranks', {}).get(symbol) for i in (2, 1, 0)]


def _record_scans(cache, scans):
    """Persist a small, append-only record for every scheduled ranking, even without READY."""
    cache.execute('''CREATE TABLE IF NOT EXISTS scans(
        model TEXT, version TEXT, config TEXT, bar_ms INTEGER, payload TEXT,
        PRIMARY KEY(model,version,config,bar_ms))''')
    latest = []
    with cache:
        for (version, config), series in sorted(scans.items()):
            key = MODEL, version, config
            existing = dict(cache.execute('SELECT bar_ms,payload FROM scans '
                                          'WHERE model=? AND version=? AND config=?', key))
            for end, scan in sorted(series.items()):
                if end in existing:
                    continue
                paths = {s: _rank_path(series, end, s) for s, n in scan['ranks'].items() if n <= 10}
                data = dict(run_id=scan['run'], rank_paths=paths, market=_environment(series, end))
                existing[end] = json.dumps(data, allow_nan=False)
                cache.execute('INSERT INTO scans VALUES (?,?,?,?,?)', (*key, end, existing[end]))
            bar = max(series)
            latest.append(dict(version=version, config=config, count=len(series),
                               latest_close_ms=bar, **json.loads(existing[bar])))
    return latest


def _persistent(path):
    if not all(type(n) is int and n > 0 for n in path):
        return None
    return max(path) <= 10


def _environment(series, bar):
    # All six changes end on or before the current scheduled 4h bar.
    last = series[bar]
    prices = [series.get(bar - i * STEP, {}).get('prices', {}) for i in range(6, -1, -1)]
    btc = [p.get('BTCUSDT') for p in prices]
    change = _change(btc[0], btc[-1])
    vol = None
    if all(_valid(p) and p > 0 for p in btc):
        vol = math.sqrt(sum(math.log(b/a)**2 for a, b in zip(btc, btc[1:]))) * 100
    alt = set(last['prices']) - {'BTCUSDT'}
    returns = [_change(prices[-2].get(s), prices[-1][s]) for s in alt]
    known = [v for v in returns if v is not None]
    breadth = fmean(x > 0 for x in known) if len(known) >= max(20, .9 * len(alt)) else None
    allowed = None
    if None not in (change, vol, breadth) and last['regime'] in ('crash', 'caution', 'risk_on'):
        allowed = last['regime'] != 'crash' and change > 0 and vol <= 5 and breadth >= .5
    return dict(market=allowed, regime=last['regime'], btc_24h_pct=change,
                btc_realized_vol_24h_pct=vol, positive_alt_4h_fraction=breadth, matched_alts=len(known))


def _derivatives(db, symbol, bar, known_at):
    # Only information already observed by the local collector at publication.
    oi = {time: amount for when, amount, observed in db.execute(
        'SELECT timestamp_utc,sum_open_interest,first_observed_utc FROM oi_history WHERE symbol=?',
        (symbol,)) if (time := _ms(when)) in (bar+1, bar+1-STEP) and _ms(observed) <= known_at}
    rates = sorted((t, rate * 10_000) for when, rate, observed in db.execute(
        """SELECT funding_time_utc,funding_rate,first_observed_utc FROM funding_history
           WHERE symbol=? AND rate_type='REGULAR'""", (symbol,))
        if bar - 30 * DAY_MS < (t := _ms(when)) <= known_at and _ms(observed) <= known_at
        and _valid(rate))
    pct = delta = None
    if len(rates) >= 21 and known_at - rates[-1][0] <= 2 * STEP + 900_000:
        t, latest = rates[-1]
        past = [v for when, v in rates if when < t]
        if len(past) == len(rates) - 1 and len({when for when, _ in rates}) == len(rates):
            pct = fmean(1 if v < latest else .5 if v == latest else 0 for v in past)
            delta = latest - past[-1]
    return dict(oi_4h_pct=_change(oi.get(bar+1-STEP), oi.get(bar+1)), funding_percentile=pct,
                funding_prior_n=max(0, len(rates)-1), funding_change_bps=delta)


def _timing(row, start):
    try:
        _validate_v3_confirmation(row, start)
        trigger = row['timing_trigger']
        retest = (trigger['mode'] == 'PULLBACK' and trigger['reason'] == 'PULLBACK_RETEST_CONFIRMED'
                  and trigger['ready'] is True)
        quality = row.get('breakout_quality') or {}
        ratio = quality.get('quote_volume_ratio_20')
        if (quality.get('status') == 'available' and _valid(ratio) and ratio >= 0
                and _ms(quality['bar_close_utc']) == trigger['validation_bar_close_ms']):
            return retest, ratio
        return retest, None
    except (KeyError, ValueError, TypeError, AttributeError, OverflowError):
        return None, None


def evaluate(db, series, row, start):
    """Freeze gates independently of all outcome data. None means unknown."""
    bar, symbol = _ms(row['signal_bar_close_utc']), row['symbol']
    scan = series.get(bar)
    result = dict(status='unknown', gates={k: None for k in GATES}, rank_path=[None]*3)
    if (not scan or not scan['at'] <= start < bar + STEP or type(row.get('strength_rank')) is not int
            or scan['ranks'].get(symbol) != row.get('strength_rank') or symbol not in scan['ranks']
            or scan['regime'] != row.get('market_regime_state')):
        return dict(result, missing=['rank_source_or_time'], rejected=[])
    path = _rank_path(series, bar, symbol)
    price = _change(series.get(bar-STEP, {}).get('prices', {}).get(symbol), scan['prices'][symbol])
    env = _environment(series, bar)
    factors = _derivatives(db, symbol, bar, scan['at'])
    oi, pct = factors['oi_4h_pct'], factors['funding_percentile']
    retest, ratio = _timing(row, start)
    gates = dict(persistent=_persistent(path), retest=retest, market=env.pop('market'),
                 price_oi=None if None in (price, oi) else price > 0 and oi > 0,
                 volume=None if ratio is None else ratio >= 1,
                 funding=None if pct is None else pct < .90)
    status = 'unknown' if None in gates.values() else 'pass' if all(gates.values()) else 'filtered'
    return dict(status=status, gates=gates, rank_path=path, run_id=scan['run'],
                rejected=[k for k, v in gates.items() if v is False],
                missing=[k for k, v in gates.items() if v is None],
                price_4h_pct=price, quote_volume_ratio_20=ratio, **env, **factors)


def _freeze(cache, source, scans, first, now_ms):
    """Insert once per experiment/signal. Detect changes instead of rewriting the first decision."""
    cache.execute('''CREATE TABLE IF NOT EXISTS decisions(
        model TEXT, experiment TEXT, signal TEXT, quote_ms INTEGER, digest TEXT, payload TEXT,
        PRIMARY KEY(model,experiment,signal))''')
    entries = []
    with cache:
        for (experiment, signal), (start, row) in sorted(first.items()):
            version = row['experiment']['strategy_version']
            config = row['experiment']['config_hash']
            digest = canonical_sha256(row)
            key = (MODEL, experiment, signal)
            frozen = cache.execute('SELECT digest,payload FROM decisions WHERE model=? AND experiment=? AND signal=?',
                                   key).fetchone()
            if not frozen:
                decision = evaluate(source, scans.get((version, config), {}), row, start)
                phase = 'forward' if version == CONTROL and 0 <= now_ms - start <= 1_200_000 else 'historical'
                data = dict(version=version, phase=phase, experiment=experiment, signal=signal,
                            symbol=row['symbol'], first_seen_ms=now_ms, quote_ms=start, **decision)
                cache.execute('INSERT INTO decisions VALUES (?,?,?,?,?,?)',
                              (*key, start, digest, json.dumps(data, allow_nan=False)))
            else:
                if frozen[0] != digest:
                    raise ValueError('FIRST_READY_CHANGED')
                data = json.loads(frozen[1])
            entries.append((data, row))
    return entries


def _settle(db, data, row, cutoff):
    start = data['quote_ms']
    if horizon_ms(start) > cutoff:
        return {'state': 'pending'}
    if db is None:
        return {'state': 'missing'}
    try:
        sample = captured_sample(db, row, start, cutoff)
        if not sample:
            return {'state': 'missing'}
        inputs = dict(entry_ms=start, entry_price=row['simulated_entry_price'], initial_stop=row['initial_stop'],
                      bars=sample['bars'], funding=sample['funding'], symbol=row['symbol'])
        one = evaluate_exit(**inputs)
        if one['ambiguous']:
            return dict(state='ambiguous', reason=one['ambiguity_reason'])
        two = evaluate_exit(**inputs, target_r=2)
        return dict(state='complete', net_r=one['net_r'],
                    early_stop=one['exit_reason'] == 'STOP' and one['exit_ms'] - start <= 3_600_000,
                    double_cost_r=stress_long_exit(row, one)[1],
                    two_r_net=two['net_r'], two_r_ambiguity=two['ambiguity_reason'],
                    input_digest=sample['input_digest'])
    except (KeyError, ValueError, ArithmeticError, TypeError):
        return {'state': 'invalid'}


def _stats(rows):
    complete = [r['outcome'] for r in rows if r['outcome']['state'] == 'complete']
    paired = [x for x in complete if x['two_r_net'] is not None]
    return dict(signals=len(rows), settled=len(complete),
                mean_net_r=fmean(x['net_r'] for x in complete) if complete else None,
                mean_double_cost_r=fmean(x['double_cost_r'] for x in complete) if complete else None,
                early_stop_fraction=fmean(x['early_stop'] for x in complete) if complete else None,
                two_r_pairs=len(paired), two_r_delta_r=(
                    fmean(x['two_r_net'] - x['net_r'] for x in paired) if paired else None))


def summarize(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row['version'], row['experiment'], row['phase']].append(row)
    summaries = []
    for (version, experiment, phase), sample in sorted(groups.items()):
        states = Counter(x['outcome']['state'] for x in sample)
        kept = [x for x in sample if x['status'] == 'pass']
        known = [x for x in sample if x['status'] != 'unknown']
        summaries.append(dict(version=version, experiment=experiment, phase=phase,
                              states=dict(states), unknown=len(sample)-len(known),
                              gate_counts={k: dict(Counter('unknown' if r['gates'][k] is None else
                                  'pass' if r['gates'][k] else 'filtered' for r in sample)) for k in GATES},
                              baseline=_stats(sample), paired_baseline=_stats(known), shadow=_stats(kept)))
    return summaries


def _render(report):
    lines = ['# V2.19 強度持續性與回踩確認影子研究', '',
             '這份報告只觀察原策略首次 READY，不會送單或改變訊號。V2.16 是對照組，其他版本獨立列示。'
             '所有組別都以 V2.18 同一套成本規則重算。',
             '', '| 原版本及實驗 | 樣本 | 首次 READY | 資料不足 | 納入 | 已結算 | 1R 淨均值 | 首小時停損率 |',
             '|---|---|---:|---:|---:|---:|---:|---:|']
    for group in report['cohorts']:
        phase = '前向' if group['phase'] == 'forward' else '歷史'
        for label, name in [('對照', 'baseline'), ('同資料範圍', 'paired_baseline'), ('影子', 'shadow')]:
            stats = group[name]
            mean = '—' if not stats['settled'] else f"{stats['mean_net_r']:+.3f}R"
            rate = '—' if not stats['settled'] else f"{stats['early_stop_fraction']:.1%}"
            lines.append(f"| {group['version']} {group['experiment'][:8]} | {phase} {label} | {group['baseline']['signals']} | "
                         f"{group['unknown']} | {stats['signals']} | {stats['settled']} | {mean} | {rate} |")
    if report['status'] == 'incomplete_data':
        lines += ['', '有隔離資料或已到期但缺少有效標籤的訊號。表內平均只涵蓋已結算樣本，仍有選樣偏誤風險。']
    if not any(x['version'] == CONTROL and x['phase'] == 'forward' for x in report['cohorts']):
        lines += ['', '目前沒有 V2.16 前向 READY 樣本。']
    lines += ['', '缺少資料或時序不符不計為通過。零樣本以破折號表示。滿 24 小時並完成重播後才計算報酬。']
    if report['observations']:
        lines += ['', '## 首次 READY 逐筆檢查', '',
                  '| UTC | 原版本 | 幣種 | 三輪順位 | 未達門檻 | 缺少證據 | 影子判定 | 重播 |',
                  '|---|---|---|---|---|---|---|---|']
        labels = {**GATES, 'rank_source_or_time': '排名來源或時序'}
        verdict = {'pass': '通過', 'filtered': '排除', 'unknown': '資料不足'}
        states = {'complete': '完成', 'missing': '缺結果', 'ambiguous': '先後未明',
                  'pending': '未到期', 'invalid': '驗證失敗'}
        for r in sorted(report['observations'], key=lambda x: x['quote_ms'], reverse=True):
            at = datetime.fromtimestamp(r['quote_ms']/1000, timezone.utc)
            path = ' → '.join(str(v) if v else '—' for v in r['rank_path'])
            failed = '、'.join(labels[k] for k in r['rejected']) or '—'
            missing = '、'.join(labels[k] for k in r['missing']) or '—'
            lines.append(f"| {at:%Y-%m-%d %H:%M} | {r['version']} | {r['symbol']} | {path} | "
                         f"{failed} | {missing} | {verdict[r['status']]} | {states[r['outcome']['state']]} |")
    return '\n'.join(lines) + '\n'


def refresh_quality_shadow(directory, *, output_dir=None, now=None):
    source = Path(directory)
    dest = Path(output_dir) if output_dir else source
    dest.mkdir(parents=True, exist_ok=True)
    at = now or datetime.now(timezone.utc)
    if at.tzinfo is None:
        raise ValueError('UTC offset required')
    cutoff = int(at.timestamp() * 1000)
    report = dict(model=MODEL, accounting_version=ACCOUNTING_VERSION, as_of=at.isoformat(),
                  control_version=CONTROL, shadow_only=True,
                  promotion_allowed=False, can_authorize_execution=False, status='no_source',
                  observations=[], cohorts=[], scans=[])
    research, lifecycle = source/'binance_research.sqlite3', source/'signal_lifecycle.sqlite3'
    outcomes = source/'strategy_research.sqlite3'
    if research.is_file():
        with ExitStack() as stack:
            db = stack.enter_context(closing(readonly(research)))
            scans = _scans(db, cutoff)
            cache = stack.enter_context(closing(sqlite3.connect(dest/(NAME+'.sqlite3'))))
            report['scans'] = _record_scans(cache, scans)
            first, audit = {}, Counter()
            if lifecycle.is_file():
                archive = stack.enter_context(closing(readonly(lifecycle)))
                candidates = (json.loads(payload) for at_text, payload in archive.execute(
                    "SELECT at,payload FROM entry_observations WHERE json_extract(payload,'$.status')='READY' "
                    "ORDER BY at,rowid") if _ms(at_text) <= cutoff)
                first, audit = first_ready_quotes(candidates, cutoff)
            entries = _freeze(cache, db, scans, first, cutoff)
            labels = stack.enter_context(closing(readonly(outcomes))) if outcomes.is_file() else None
            for data, row in entries:
                data['outcome'] = _settle(labels, data, row, cutoff)
                report['observations'].append(data)
            report['cohorts'] = summarize(report['observations'])
            report['audit'] = dict(audit)
            incomplete = audit.get('quarantined') or any(
                r['outcome']['state'] in ('missing', 'invalid') for r in report['observations'])
            report['status'] = 'incomplete_data' if incomplete else 'collecting'
    atomic_write_json(dest/(NAME+'.json'), report)
    atomic_write_text(dest/(NAME+'.md'), _render(report))
    return {k: v for k, v in report.items() if k != 'observations'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, default=Path('data'))
    parser.add_argument('--output-dir', type=Path)
    args = parser.parse_args()
    print(json.dumps(refresh_quality_shadow(args.directory, output_dir=args.output_dir)))
