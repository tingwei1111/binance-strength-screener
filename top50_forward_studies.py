"""Run forward research studies without holding a publication or execution lock."""
from __future__ import annotations

import argparse
import json
import logging
import os
import subprocess
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from binance_rate_limit import research_request_scope
from pipeline_utils import PipelineBusyError, atomic_write_json, atomic_write_text, exclusive_lock, parse_utc


def launch_studies(directory, origin):
    """Start independent research after publication without tying up the caller's job slot or pipes."""
    try:
        path = Path(directory).resolve()
        with (path / 'top50_forward_studies.stderr.log').open('a', encoding='utf-8') as errors:
            subprocess.Popen(
                [sys.executable, str(Path(__file__).resolve()), '--directory', str(path), '--origin', origin],
                env=dict(os.environ, BINANCE_REQUEST_PRIORITY='research', BINANCE_REQUEST_CALLER='forward-studies',
                         BINANCE_BUDGET_MAX_WAIT_SECONDS='10'),
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=errors, start_new_session=True,
            )
    except OSError:
        logging.exception('Could not start the forward research worker')


def current_top50(directory):
    from top50_direction_monitor import refresh_direction_monitor

    try:
        saved = json.loads((directory / 'top50_direction_monitor.json').read_bytes())
        commit = json.loads((directory / 'data_commit.json').read_bytes())
        now = datetime.now(timezone.utc)
        observed = parse_utc(saved['observed_utc'])
        if (commit['status'] == 'committed' and saved['execution_id'] == commit['execution_id']
                and saved['source_sha256'] == commit['artifacts']['binance_quality_long_picks.json']['sha256']
                and int(observed.timestamp()) // 900 == int(now.timestamp()) // 900
                and 0 <= (now - observed).total_seconds() <= 120):
            return saved
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return refresh_direction_monitor(directory)


def _run_stage(name, action, *args, **kwargs):
    try:
        with research_request_scope(name):
            return action(*args, **kwargs)
    except Exception as exc:
        logging.exception('Forward research stage failed: %s', name)
        return {'status': 'error', 'error_type': type(exc).__name__}


def _dynamic_study(directory):
    # Keep the optional shadow pipeline within the stage failure boundary.
    from top50_dynamic_study import refresh_dynamic_study
    return refresh_dynamic_study(directory, fetch_market=True)


def _direction_summary(report):
    return {**{key: report[key] for key in ('status', 'error_type', 'observed_utc', 'execution_id', 'counts',
                                            'universe_count', 'eligible_count', 'selected_count', 'complete_symbols',
                                            'symbols_captured', 'outside_top50_count', 'deferred_reason')
               if key in report}, 'observed_states': dict(Counter(p['status'] for p in report.get('plans', []))),
            'short_watches': [{key: p.get(key) for key in ('symbol', 'rank', 'status', 'trigger_price')}
                              for p in report.get('plans', []) if p.get('direction') == 'SHORT_WATCH']}


def run_studies(directory, *, origin='manual'):
    from top50_leverage_study import refresh_leverage_study
    from top50_paired_exits import refresh_paired_exits
    from top50_strategy_diagnostics import refresh_strategy_diagnostics
    from top50_weak_study import refresh_weak_study
    from top50_quality_shadow import refresh_quality_shadow
    from top50_walk_forward import refresh_validation

    directory = Path(directory)
    with exclusive_lock(directory / '.top50_forward_studies.lock'):
        started = datetime.now(timezone.utc)
        diagnostics = _run_stage('strategy-diagnostics', refresh_strategy_diagnostics, directory)
        with ThreadPoolExecutor(max_workers=2) as pool:
            weak_job = pool.submit(_run_stage, 'weak25', refresh_weak_study, directory)
            leverage_job = pool.submit(_run_stage, 'leverage-study', refresh_leverage_study, directory)
            top = _run_stage('top50-observer', current_top50, directory)
            if not weak_job.done() and any(p.get('status') in ('LONG_CONFIRMED', 'SHORT_CONFIRMED')
                                           for p in top.get('plans', [])):
                _run_stage('paired-exits', refresh_paired_exits, directory, {'top50': top}, capture_only=True)
            weak = weak_job.result()
            if weak.get('execution_id') and top.get('execution_id') != weak['execution_id']:
                top = _run_stage('top50-observer', current_top50, directory)
                if top.get('execution_id') and top['execution_id'] != weak['execution_id']:
                    weak = {'status': 'publication_changed'}
            reports = {name: report for name, report in [('top50', top), ('weak25', weak)]
                       if isinstance(report.get('plans'), list)}
            # Even a failed or empty source must not prevent settlement of existing paper entries.
            exits = _run_stage('paired-exits', refresh_paired_exits, directory, reports)
            leverage = leverage_job.result()
        quality = _run_stage('quality-shadow', refresh_quality_shadow, directory)
        validation = _run_stage('walk-forward', refresh_validation, directory)
        dynamic = _run_stage('dynamic-exits', _dynamic_study, directory)
        if (diagnostics.get('status') == 'complete' and top.get('execution_id')
                and diagnostics['execution_id'] != top['execution_id']):
            diagnostics = {'status': 'publication_changed'}
        summary = dict(origin=origin, started_utc=started.isoformat(),
                       updated_utc=datetime.now(timezone.utc).isoformat(), can_authorize_execution=False,
                       top50=_direction_summary(top), weak25=_direction_summary(weak),
                       leverage=leverage, exits=exits, diagnostics=diagnostics,
                       quality_shadow=quality, walk_forward=validation, dynamic_exits=dynamic)
        atomic_write_json(directory / 'top50_forward_studies.json', summary)
        atomic_write_text(directory / 'top50_forward_studies.md', render_summary(summary))
        return summary


def render_summary(summary):
    local = parse_utc(summary['updated_utc']).astimezone(ZoneInfo('Asia/Taipei'))
    lines = ['# Top50 前瞻模擬研究', '',
             f'台北時間 {local:%Y/%m/%d %H:%M:%S} 更新。每 4 小時重選名單，每 15 分鐘追蹤。', '',
             '## 本輪觀察', '']
    for title, key in [('強勢 Top50', 'top50'), ('弱勢 25', 'weak25')]:
        report = summary[key]
        counts = report.get('counts')
        if counts:
            lines.append(f"- {title} 本輪偏多 {counts.get('LONG_WATCH', 0)} 檔、偏空 {counts.get('SHORT_WATCH', 0)} 檔。")
        else:
            lines.append(f"- {title} 本輪資料狀態 {report.get('status', 'unavailable')}。")
    weak = summary['weak25']
    if 'selected_count' in weak:
        lines += ['', f"弱勢組從 {weak['universe_count']} 檔中篩出 {weak['eligible_count']} 檔，"
                  f"選入 {weak['selected_count']} 檔，內含 {weak['outside_top50_count']} 檔強勢榜外標的。"
                  f"完整資料 {weak['complete_symbols']}/{weak['selected_count']} 檔。"]
        if weak.get('short_watches'):
            from top50_direction_monitor import STATUS_TEXT
            lines += ['', '| 弱勢組偏空觀察 | 原強勢排名 | 跌破觸發價（USDT） | 狀態 |',
                      '|---|---:|---:|---|']
            for p in weak['short_watches']:
                state = '等待跌破' if p['status'] == 'WAIT_BREAKOUT' else STATUS_TEXT.get(p['status'], p['status'])
                lines.append(f"| {p['symbol']} | {p['rank']} | {p['trigger_price']:.12g} | {state} |")
    lev = summary['leverage']
    lines += ['', '## 多單槓桿與停損對照', '']
    if lev.get('scenarios'):
        if lev.get('strategy_version'):
            lines += [f"以下只計入策略 V{lev['strategy_version']} 的 READY 計畫。", '']
        lines += [f"已保存 {lev['unique_ready_plans']} 個正式 READY 計畫、{lev['captured_quotes']} 筆報價。"
                  '每組各自最多一個倉位，單筆估算風險上限 5 USDT。', '',
                  '| 組別 | 模擬進場 | 持倉 | 已結算淨損益筆數 | 先後不明 | 已結算淨損益（USDT） |',
                  '|---|---:|---:|---:|---:|---:|']
        for branch, title in [('original_4x', '4 倍原停損'), ('original_20x', '20 倍原停損'),
                              ('retest_wick_20x', '20 倍回測 K 線低點停損')]:
            stats = lev['scenarios'][branch]
            pnl = '—' if stats['net_usdt'] is None else f"{stats['net_usdt']:.2f}"
            lines.append(f"| {title} | {stats['entries']} | {stats['open_positions']} | "
                         f"{stats['priced_exits']} | {stats['ambiguous']} | {pnl} |")
        if lev['source_status'] != 'verified' or any(g['data_gap'] for g in lev['scenarios'].values()):
            lines += ['', '本次 READY 來源或部分出場行情待補，詳見槓桿對照明細。']
    else:
        lines.append(f"本輪槓桿研究狀態 {lev.get('status', 'unavailable')}。")
    exits = summary['exits']
    lines += ['', '## 最近七天的 1R／2R 配對追蹤', '']
    if exits.get('by_cohort'):
        lines += ['同一確認以首次觀測到的可用報價模擬進場，兩個出場目標共用成交估價、數量和停損。'
                  '平均淨 R 只計同一筆進場滿 24 小時且兩側均確認結算的配對。', '',
                  '| 訊號來自 | 有報價的模擬進場 | 兩側完成 | 1R 出場平均淨 R | 2R 出場平均淨 R |',
                  '|---|---:|---:|---:|---:|']
        for key, title in [('top50_only', '僅強勢榜'), ('weak25_only', '僅弱勢榜'), ('both', '兩榜重疊')]:
            stats = exits['by_cohort'][key]['last_7d']
            means = ['—' if stats[k] is None else f"{stats[k]:.3f}" for k in ('mean_net_r_1r','mean_net_r_2r')]
            lines.append(f"| {title} | {stats['quoted_entries']} | {stats['paired_complete']} | "
                         f"{means[0]} | {means[1]} |")
        lines.append(f"\n累計辨識 {exits['unique_events']} 個獨立確認。未成交、晚到與行情缺口記在配對明細。")
        after_one = exits['all_events']['two_r_branch_after_one_r_hit']
        if after_one:
            outcomes = [('take_profit', '到達 2R'), ('stop', '回到停損'), ('24h', '持有到期'),
                        ('ambiguous', '觸價順序未知'), ('open', '持續追蹤')]
            lines.append('累計先到達 1R 的交易中，' + '、'.join(
                f"{label} {after_one.get(key, 0)} 筆" for key, label in outcomes) + '。')
        else:
            lines.append('目前尚無可追蹤「先到 1R 後」走勢的交易。')
    else:
        lines.append(f"本輪配對研究狀態 {exits.get('status', 'unavailable')}。")
    for key, label, path in [('walk_forward', 'V2.18 滾動樣本外驗證', 'top50_walk_forward.md'),
                             ('quality_shadow', 'V2.19 訊號品質影子研究', 'top50_quality_shadow.md'),
                             ('dynamic_exits', 'V2.20 動態出場比較', 'top50_dynamic_study.md')]:
        if key in summary:
            state = summary[key].get('status', 'unavailable')
            lines += ['', f"[{label}]({path}) · {state}" if state != 'error' else f'{label}本輪更新失敗。']
    diagnostics = summary.get('diagnostics', {})
    if diagnostics.get('status') == 'complete':
        lines += ['', '[本輪 OI、篩選與倉位診斷](top50_strategy_diagnostics.md)']
    elif diagnostics:
        lines += ['', f"本次策略診斷狀態為 {diagnostics.get('status', 'unavailable')}。"]
    lines += ['', '[弱勢候選明細](top50_weak_study.json) · [槓桿對照明細](top50_leverage_study.json) · '
              '[配對出場明細](top50_paired_exits.json)']
    return '\n'.join(lines) + '\n'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, default=Path(__file__).resolve().parent / 'data')
    parser.add_argument('--origin', choices=('manual', 'scheduled_15m', 'published_4h'), default='manual')
    options = parser.parse_args()
    os.environ['BINANCE_REQUEST_PRIORITY'] = 'research'
    os.environ.setdefault('BINANCE_REQUEST_CALLER', 'forward-studies')
    os.environ.setdefault('BINANCE_BUDGET_MAX_WAIT_SECONDS', '10')
    try:
        result = run_studies(options.directory, origin=options.origin)
        print(json.dumps({k: result[k] for k in ('origin', 'updated_utc')}, ensure_ascii=False))
    except PipelineBusyError:
        print('{"status":"research_worker_busy"}')
