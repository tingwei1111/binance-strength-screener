"""Read-only V2.18 validation of archived, matched, fixed-target READY trades."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
from statistics import fmean

from pipeline_utils import atomic_write_json, atomic_write_text
from research_accounting import ACCOUNTING_VERSION, DAY_MS, evaluate_exit, horizon_ms, stress_long_exit
from research_validation import validate_pairs
from scripts.compare_exits import captured_sample, first_ready, readonly
from strategy_research import portfolio_order_key, timestamp

REPORT = 'top50_walk_forward'


def btc_regimes(db):
    """Use BTC close prices already recorded before the READY quote, never the trade return."""
    marks = defaultdict(list)
    for version, cfg, close, generated, recorded, price in db.execute("""
        SELECT r.strategy_version,r.strategy_config_hash,r.signal_bar_close_utc,
               r.generated_utc,r.recorded_utc,s.signal_close
        FROM signal_runs r JOIN signals s ON r.run_id=s.run_id
        WHERE r.run_type='scheduled' AND s.symbol='BTCUSDT'
        ORDER BY julianday(r.recorded_utc),r.run_id
    """):
        end = timestamp(close)
        at = timestamp(recorded)
        if end < timestamp(generated) <= at and price and price > 0:
            key = (version, cfg, end)
            marks[key].append((at, float(price)))
    return marks


def regime_at(marks, row, entry_ms):
    identity = row['experiment']['strategy_version'], row['experiment']['config_hash']
    end = timestamp(row['signal_bar_close_utc'])
    def price(t):
        return next((v for at, v in marks.get((*identity, t), ()) if at <= entry_ms), None)
    current, previous = price(end), price(end - DAY_MS)
    if not current or not previous:
        return 'unknown'
    if current >= previous * 1.02:
        return 'bull'
    return 'bear' if current <= previous * .98 else 'sideways'


def pair(row, sid, entry_ms, sample, marks):
    if row.get('decision_at') and timestamp(row['decision_at']) > entry_ms:
        raise ValueError('ENTRY_BEFORE_DECISION')
    values = dict(signal_id=sid, symbol=row['symbol'], entry_ms=entry_ms,
                  regime=regime_at(marks, row, entry_ms), input_digest=sample['input_digest'])
    for target in (1, 2):
        result = evaluate_exit(entry_ms=entry_ms, entry_price=row['simulated_entry_price'],
                               initial_stop=row['initial_stop'],
                               symbol=row['symbol'], bars=sample['bars'],
                               funding=sample['funding'], target_r=target)
        if result['ambiguous']:
            return None
        values[f'net_{target}r'] = result['net_r']
        values['added_entry_slip_r'], values[f'stress_{target}r'] = stress_long_exit(row, result)
        values[f'exit_{target}r'] = result['exit_reason']
    return values


def evaluate_group(items, db, cutoff, marks):
    counts = Counter(total=len(items))
    rows = []
    for start, sid, row in sorted(items, key=lambda x: portfolio_order_key(x[2], x[0], x[1])):
        if horizon_ms(start) > cutoff:
            counts['pending'] += 1
            continue
        try:
            sample = captured_sample(db, row, start, cutoff)
            if sample is None:
                counts['missing'] += 1
                continue
            matched = pair(row, sid, start, sample, marks)
        except (ValueError, KeyError, TypeError, OverflowError):
            counts['invalid'] += 1
            continue
        if matched is None:
            counts['ambiguous'] += 1
        else:
            rows.append(matched)
    counts['matched'] = len(rows)
    # Do not silently condition on available downloads. A missing mature label
    # blocks this cohort until it can be settled, but not unrelated versions.
    complete = not counts['invalid'] and not counts['missing']
    stats = validate_pairs(rows) if complete else None
    return dict(strategy_version=items[0][2]['experiment']['strategy_version'], counts=dict(counts),
                state='incomplete' if not complete else 'evaluated' if rows else 'collecting',
                paired_mean_r={k: fmean(r[k] for r in rows) for k in
                               ('net_1r', 'net_2r', 'stress_1r', 'stress_2r')} if rows and complete else {},
                validation=stats, pairs=rows)


def fmt(value):
    return '—' if value is None else f'{value:.3f}'


def render(report):
    text = ['# V2.18 同進場樣本外驗證', '', f"資料截止 {report['as_of']}，狀態 `{report['status']}`。",
            '所有結果只用於研究。以首次有效 READY 報價為準，須滿 24 小時且兩個目標均可判定。',
            '成本加倍時，進場深度衝擊、出場滑價和雙邊手續費各增加一份，資金費按原值。', '']
    for exp, group in report['experiments'].items():
        n = group['counts']
        text += [f"## V{group['strategy_version']} · {exp[:10]}", '',
                 f"共 {n['total']} 筆，完成配對 {n['matched']} 筆，未到期 {n.get('pending',0)} 筆，"
                 f"路徑不明 {n.get('ambiguous',0)} 筆，資料缺漏或無效 {n.get('missing',0)+n.get('invalid',0)} 筆。"]
        stats = group['validation']
        if not stats or not n['matched']:
            text += ['', '資料尚未齊備，暫不計算此組績效。', '']
            continue
        m = group['paired_mean_r']
        text += ['', f"全樣本逐筆平均淨報酬為 1R 目標 {fmt(m['net_1r'])}R、2R 目標 {fmt(m['net_2r'])}R。"
                 '以下改用單倉模擬，保留每筆 24 小時觀察窗。', '',
                 f"單倉可用 {stats['eligible_n']} 筆，樣本外 {stats['oos_n']} 筆。"
                 f"研究門檻{'通過' if stats['passed'] else '未通過'}，不會自動調整策略。", '',
                 '| 樣本外方案 | 筆數 | 淨 R 均值 | 成本加倍 | PF | 日報酬 Sharpe | 最大回撤 % |',
                 '|---|---:|---:|---:|---:|---:|---:|']
        for k, label in (('1R','固定 1R'), ('2R','固定 2R'), ('selected','滾動選擇')):
            s = stats['oos'][k]
            text.append(f"| {label} | {s['n']} | {fmt(s['mean_net_r'])} | {fmt(s['mean_stress_r'])} | "
                        f"{fmt(s['profit_factor'])} | {fmt(s['sharpe'])} | {fmt(s['max_drawdown_pct'])} |")
        text += ['', '依訊號前已知的 BTC 24 小時漲跌幅分組，達 +2% 歸多頭、低於或等於 −2% 歸空頭，其餘為盤整。',
                 '', '| 滾動選擇 | 樣本外筆數 | 平均淨 R |', '|---|---:|---:|']
        for k, label in [('bull','多頭'),('bear','空頭'),('sideways','盤整'),('unknown','未分類')]:
            s = stats['regimes'][k]['selected']
            text.append(f"| {label} | {s['n']} | {fmt(s['mean_net_r'])} |")
        mc = stats['monte_carlo']['selected']
        text += ['', f"隨機重排樣本外交易後，最大回撤中位數 {fmt(mc['p50_mdd_pct'])}%，"
                 f"第 95 百分位 {fmt(mc['p95_mdd_pct'])}%。順序重排只檢查路徑風險，無法增加獨立樣本數。", '']
    text += ['以每筆 1% 模擬風險作比較。訓練至少 7 天、至多 28 天，保留 24 小時空窗，每 7 天向前檢驗。'
             '歷史切分無法取代事前封存的前向樣本。缺值以破折號表示。',
             '', '研究門檻為 PF 與 Sharpe 均大於 1.5、最大回撤小於 15%、樣本外至少 300 筆、加倍成本後平均淨 R 仍為正。']
    return '\n'.join(text)+'\n'


def refresh_validation(directory, *, output_dir=None, now=None):
    src = Path(directory)
    dest = Path(output_dir or src)
    dest.mkdir(parents=True, exist_ok=True)
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError('TIMEZONE_REQUIRED')
    cutoff = int(now.timestamp()*1000)
    report = dict(status='collecting', as_of=now.isoformat(), accounting=ACCOUNTING_VERSION,
                  promotion_allowed=False, can_authorize_execution=False, experiments={})
    if all((src/f'{name}.sqlite3').is_file() for name in ('signal_lifecycle','strategy_research')):
        groups = defaultdict(list)
        with closing(readonly(src/'signal_lifecycle.sqlite3')) as db:
            first, counts = first_ready(db, cutoff)
        report['audit'] = dict(counts)
        for (exp, sid), (at, row) in first.items():
            groups[exp].append((at, sid, row))
        marks = {}
        if (src/'binance_research.sqlite3').is_file():
            with closing(readonly(src/'binance_research.sqlite3')) as db:
                marks = btc_regimes(db)
        with closing(readonly(src/'strategy_research.sqlite3')) as db:
            for exp, items in groups.items():
                report['experiments'][exp] = evaluate_group(items, db, cutoff, marks)
        if counts.get('quarantined') or any(g['state']=='incomplete' for g in report['experiments'].values()):
            report['status'] = 'incomplete_data'
        elif groups:
            report['status'] = 'research_only'
    atomic_write_json(dest/(REPORT+'.json'), report)
    atomic_write_text(dest/(REPORT+'.md'), render(report))
    return dict(status=report['status'], accounting=ACCOUNTING_VERSION, experiments=len(report['experiments']),
                can_authorize_execution=False, promotion_allowed=False)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, default=Path('data'))
    parser.add_argument('--output-dir', type=Path)
    args = parser.parse_args()
    print(json.dumps(refresh_validation(args.directory, output_dir=args.output_dir)))
