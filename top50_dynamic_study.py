"""Paired V2.20 exit comparisons. Reads frozen research inputs, never the order feed."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack, closing
from datetime import datetime, timezone
import json
from math import fsum
from pathlib import Path
import sqlite3
from statistics import fmean, median
from zoneinfo import ZoneInfo

from dynamic_exits import ATR_MULTIPLE, ATR_PERIOD, replay_exits
from dynamic_warmup import WarmupStore
from pipeline_utils import atomic_write_json, atomic_write_text, canonical_sha256, exclusive_lock
from research_accounting import ACCOUNTING_VERSION, BAR_MS, horizon_ms
from scripts.compare_exits import captured_sample, first_ready, readonly
from strategy_research import portfolio_order_key, timestamp

NAME = 'top50_dynamic_study'
CONTROL = '2.16.0'
BASE = 'fixed_1r'
LABELS = {BASE: '固定 1R', 'atr_trail': 'ATR 移動停損', 'scale_out': '分批止盈'}
RULES = dict(model='dynamic-exits-v2.20.0', control=CONTROL, baseline=BASE,
             bar_ms=BAR_MS, accounting=ACCOUNTING_VERSION, horizon_hours=24,
             atr_period=ATR_PERIOD, atr_multiple=ATR_MULTIPLE, activation_r=1,
             trailing_effective='next_bar', fractions=[.5, .5], targets_r=[1, 2],
             remaining_stop='original', registration_minutes=20)
RULE_ID = canonical_sha256(RULES)
TAIPEI = ZoneInfo('Asia/Taipei')


def _freeze(db, first, cutoff):
    """Pin cohort membership before reading any outcome, including pending trades."""
    db.execute("""CREATE TABLE IF NOT EXISTS observations(
        rules TEXT, experiment TEXT, signal TEXT, digest TEXT NOT NULL,
        entry_ms INTEGER NOT NULL, seen_ms INTEGER NOT NULL, phase TEXT NOT NULL,
        PRIMARY KEY(rules, experiment, signal))""")
    if db.execute('SELECT 1 FROM observations WHERE rules=? AND seen_ms>? LIMIT 1',
                  (RULE_ID, cutoff)).fetchone():
        raise ValueError('STUDY_CLOCK_REGRESSION')
    saved = {(exp, sid): (digest, entry, seen, phase) for exp, sid, digest, entry, seen, phase
             in db.execute('SELECT experiment,signal,digest,entry_ms,seen_ms,phase FROM observations '
                           'WHERE rules=?', (RULE_ID,))}
    if saved.keys() - first.keys():
        raise ValueError('REGISTERED_READY_MISSING')
    groups = defaultdict(list)
    with db:
        for (exp, sid), (start, row) in first.items():
            version = row['experiment']['strategy_version']
            digest = canonical_sha256(row)
            prior = saved.get((exp, sid))
            if prior:
                if prior[:2] != (digest, start):
                    raise ValueError('REGISTERED_READY_CHANGED')
                seen, phase = prior[2:]
            else:
                seen = cutoff
                forward = version == CONTROL and 0 <= seen - start <= RULES['registration_minutes'] * 60_000
                phase = 'forward' if forward else 'historical'
                db.execute('INSERT INTO observations VALUES(?,?,?,?,?,?,?)',
                           (RULE_ID, exp, sid, digest, start, seen, phase))
            groups[version, exp, phase].append((start, sid, row, seen))
    return groups


def _score(item, outcomes, history, cutoff):
    start, sid, row, seen = item
    result = dict(signal_id=sid, entry_ms=start, first_seen_ms=seen, symbol=row['symbol'],
                  entry_price=row.get('simulated_entry_price'), initial_stop=row.get('initial_stop'),
                  strength_rank=row.get('strength_rank'))
    try:
        if row.get('decision_at') and timestamp(row['decision_at']) > start:
            raise ValueError('ENTRY_BEFORE_DECISION')
        bars = history.get(row['symbol'], start)
        result['warmup_digest'] = canonical_sha256(bars) if bars else None
        if horizon_ms(start) > cutoff:
            return dict(result, state='pending')
        if not bars:
            return dict(result, state='missing', reason='ATR_WARMUP_MISSING')
        # Do not hold a transaction on the settlement ledger during public
        # warmup downloads. Each immutable outcome and its inputs share a snapshot.
        sample = None
        if outcomes.is_file():
            with closing(readonly(outcomes)) as db:
                sample = captured_sample(db, row, start, cutoff)
        if not sample:
            return dict(result, state='missing', reason='MARKET_PATH_MISSING')
        paths = replay_exits(row, sample, start, bars)
        result.update(input_digest=sample['input_digest'], policies=paths)
        if any(p['ambiguous'] for p in paths.values()):
            return dict(result, state='ambiguous')
        return dict(result, state='matched')
    except (KeyError, ValueError, TypeError, ArithmeticError, IndexError) as exc:
        # Do not include raw request URLs or arbitrary source payloads in reports.
        code = str(exc)
        return dict(result, state='invalid', reason=code if code.isidentifier() and code.isupper()
                    and len(code) <= 64 else type(exc).__name__)


def _metrics(trades, policy):
    paths = [t['policies'][policy] for t in trades]
    values = [p['net_r'] for p in paths]
    base = [t['policies'][BASE]['net_r'] for t in trades]
    changes = [v - b for v, b in zip(values, base)]
    gains = fsum(v for v in values if v > 0)
    losses = -fsum(v for v in values if v < 0)
    better = sum(c > 1e-10 for c in changes)
    worse = sum(c < -1e-10 for c in changes)
    stats = dict(n=len(values), mean_net_r=fmean(values), median_net_r=median(values),
                 win_rate=sum(x > 0 for x in values) / len(values),
                 mean_stress_r=fmean(p['stress_r'] for p in paths),
                 mean_delta_r=fmean(changes), better=better, worse=worse,
                 tied=len(values) - better - worse, profit_factor=gains / losses if losses else None,
                 exit_reasons=dict(Counter(p['exit_reason'] for p in paths)))
    if better and len(values) > 1:
        best = changes.index(max(changes))
        total = fsum(changes)
        stats['largest_improvement'] = dict(
            symbol=trades[best]['symbol'], entry_ms=trades[best]['entry_ms'], delta_r=changes[best],
            share_of_net_gain=changes[best] / total if total > 1e-10 else None,
            mean_delta_without_r=fmean(changes[:best] + changes[best+1:]))
    return stats


def _cohort(key, items, outcomes, history, cutoff):
    version, exp, phase = key
    trades = []
    available = 0
    for item in sorted(items, key=lambda t: portfolio_order_key(t[2], t[0], t[1])):
        # Choose slots before using any path information. Ambiguity cannot free a slot.
        start = item[0]
        selected = start >= available
        if selected:
            available = horizon_ms(start)
        trades.append(dict(_score(item, outcomes, history, cutoff), single_slot=selected))
    counts = Counter(t['state'] for t in trades)
    rows = [t for t in trades if t['state'] == 'matched']
    incomplete = bool(counts['missing'] or counts['invalid'])
    stats = {}
    if rows and not incomplete:
        for label, subset in [('paired', rows), ('single_slot', [r for r in rows if r['single_slot']]),
                              ('hit_1r', [r for r in rows if r['policies'][BASE]['exit_reason']=='TARGET_1R'])]:
            if subset:
                stats[label] = {policy: _metrics(subset, policy) for policy in LABELS}
    return dict(strategy_version=version, experiment=exp, phase=phase, total=len(items),
                state='incomplete' if incomplete else 'evaluated' if stats else 'collecting',
                counts=dict(counts), metrics=stats, trades=trades)


def _local(ms):
    return datetime.fromtimestamp(ms/1000, TAIPEI).strftime('%Y-%m-%d %H:%M')


def render(report):
    lines = ['# V2.20 動態出場研究', '',
             f"台北時間 {datetime.fromisoformat(report['as_of']).astimezone(TAIPEI):%Y-%m-%d %H:%M:%S} 更新。",
             '採同一筆首次 READY 的模擬成交價、初始停損與 24 小時觀察窗。1R 為進場價到初始停損的距離。',
             '固定 1R 是對照組。另兩組只重播行情，不改變測試網交易，也不使用實際帳戶成交作為績效。',
             '', '達到 +1R 後，ATR 組從下一根 5 分 K 起用持倉最高價減 2 倍 ATR(14) 收緊停損。'
             '分批組在 1R、2R 各出一半，餘倉保留原停損。加倍成本多扣一次雙邊手續費、進場衝擊與出場滑價，資金費維持原值。']
    if report['status'] == 'incomplete_data':
        lines += ['', '**資料未齊或驗證異常。請先查看各組缺漏與隔離筆數。**']
    quarantined = report.get('audit', {}).get('quarantined', 0)
    if quarantined:
        lines += ['', f'已隔離 {quarantined} 筆未通過驗證的報價。']
    if not any(g['phase'] == 'forward' for g in report['cohorts']):
        lines += ['', '**目前沒有 V2.16 前向樣本。歷史重播不能驗證新策略在未來的表現。**']
    for group in report['cohorts']:
        label = '前向觀察' if group['phase'] == 'forward' else '歷史重播'
        c = Counter(group['counts'])
        lines += ['', f"## V{group['strategy_version']} {label} · {group['experiment'][:10]}", '',
                  f"首次 READY 共 {group['total']} 筆。三組可配對 {c['matched']} 筆，待滿 24 小時 {c['pending']} 筆，"
                  f"順序不明 {c['ambiguous']} 筆，缺資料 {c['missing']} 筆，無效 {c['invalid']} 筆。"]
        metrics = group['metrics']
        if not metrics:
            lines += ['', '本組暫不計算績效。']
            continue
        for scope, name in [('paired','全體逐筆比較'), ('single_slot','單倉比較，每筆保留完整觀察窗'),
                            ('hit_1r','曾到達 1R 的交易')]:
            if scope not in metrics:
                continue
            lines += ['', '### '+name, '',
                      '| 出場方式 | 筆數 | 平均淨 R | 中位淨 R | 加倍成本淨 R | 淨勝率 | 平均差額 R | 優／同／劣 |',
                      '|---|---:|---:|---:|---:|---:|---:|---:|']
            for code, title in LABELS.items():
                m = metrics[scope][code]
                changes = f"{m['better']}／{m['tied']}／{m['worse']}" if code != BASE else '對照'
                lines.append(f"| {title} | {m['n']} | {m['mean_net_r']:+.3f} | {m['median_net_r']:+.3f} | "
                             f"{m['mean_stress_r']:+.3f} | {m['win_rate']:.1%} | {m['mean_delta_r']:+.3f} | {changes} |")
            if scope in ('paired', 'single_slot'):
                for code in ('atr_trail','scale_out'):
                    best = metrics[scope][code].get('largest_improvement')
                    if best and best['share_of_net_gain'] is not None:
                        attribution = (f"占總淨改善的 {best['share_of_net_gain']:.1%}"
                                       if best['share_of_net_gain'] <= 1 else "其餘交易合計抵銷了部分收益")
                        lines += ['', f"{LABELS[code]}相對固定 1R 的最大改善來自 {_local(best['entry_ms'])} "
                                  f"的 {best['symbol']}（+{best['delta_r']:.3f}R），{attribution}。"
                                  f"移除該筆後，平均差額為 {best['mean_delta_without_r']:+.3f}R。"]
        lines += ['', '### 每筆比較', '', '| 進場時間（台北） | 幣種 | 固定 1R | ATR | 分批 | 單倉入選 |',
                  '|---|---|---:|---:|---:|---|']
        for trade in group['trades']:
            if trade['state'] != 'matched':
                continue
            nums = ' | '.join(f"{trade['policies'][p]['net_r']:+.3f}" for p in LABELS)
            lines.append(f"| {_local(trade['entry_ms'])} | {trade['symbol']} | {nums} | "
                         f"{'是' if trade['single_slot'] else '否'} |")
    lines += ['', '差額與優劣均以同一筆固定 1R 的淨 R 為準。逐筆結果可能時間重疊。'
              '單倉欄位按事前排序保留至完整 24 小時觀察窗結束，並非帳戶淨值。'
              '曾達 1R 組僅作事後歸因，不能作為進場篩選。']
    return '\n'.join(lines)+'\n'


def refresh_dynamic_study(directory, *, output_dir=None, now=None, fetch_market=False):
    src = Path(directory)
    dest = Path(output_dir or src)
    dest.mkdir(parents=True, exist_ok=True)
    now = now or datetime.now(timezone.utc)
    if now.utcoffset() is None:
        raise ValueError('TIMEZONE_REQUIRED')
    cutoff = int(now.timestamp()*1000)
    result = dict(status='collecting', as_of=now.isoformat(), rules=RULES, rules_hash=RULE_ID,
                  can_authorize_execution=False, promotion_allowed=False, shadow_only=True,
                  requests=0, fetch_errors=0, cohorts=[])
    signals, outcomes = src/'signal_lifecycle.sqlite3', src/'strategy_research.sqlite3'
    with exclusive_lock(dest/('.'+NAME+'.lock')), ExitStack() as stack:
        if signals.is_file():
            with closing(readonly(signals)) as source:
                first, counts = first_ready(source, cutoff)
            result['audit'] = dict(counts)
            db = stack.enter_context(closing(sqlite3.connect(dest/(NAME+'.sqlite3'), timeout=5)))
            groups = _freeze(db, first, cutoff)
            history = stack.enter_context(WarmupStore(src, dest, fetch_market=fetch_market))
            # Prioritize prospective windows when public requests are limited.
            for key in sorted(groups, key=lambda k: (k[2]!='forward', k)):
                result['cohorts'].append(_cohort(key, groups[key], outcomes, history, cutoff))
            result.update(requests=history.requests, fetch_errors=history.fetch_errors)
            if counts.get('quarantined') or any(g['state']=='incomplete' for g in result['cohorts']):
                result['status'] = 'incomplete_data'
            elif any(g['state']=='evaluated' for g in result['cohorts']):
                result['status'] = 'research_only'
        elif (dest/(NAME+'.sqlite3')).exists():
            result['status'] = 'incomplete_data'
        result['forward_n'] = sum(g['counts'].get('matched',0) for g in result['cohorts'] if g['phase']=='forward')
        result['matched_n'] = sum(g['counts'].get('matched',0) for g in result['cohorts'])
        markdown = render(result)
        atomic_write_json(dest/(NAME+'.json'), result)
        atomic_write_text(dest/(NAME+'.md'), markdown)
    return {k: value for k, value in result.items() if k not in ('cohorts','audit','rules')}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, default=Path('data'))
    parser.add_argument('--output-dir', type=Path)
    parser.add_argument('--fetch-market', action='store_true', help='Fill missing pre-entry windows from public candles')
    args = parser.parse_args()
    print(json.dumps(refresh_dynamic_study(args.directory, output_dir=args.output_dir, fetch_market=args.fetch_market)))
