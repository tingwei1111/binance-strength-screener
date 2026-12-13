"""Publish the current research-only Top50 direction observations from settled 15m candles."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
from zoneinfo import ZoneInfo

from execution_risk import load_active_risk_policy, number, STOP_MARGIN_FRACTION
from pipeline_postprocess import job_directory
from pipeline_utils import atomic_write_json, atomic_write_text, exclusive_lock, parse_utc, PipelineBusyError
from top50_direction import BAR_MS, evaluate_direction, SCHEMA_VERSION

REPORT = 'top50_direction_monitor.json'
QUALITY = 'binance_quality_long_picks.json'
DIRECTION_TEXT = {'LONG_WATCH': '偏多', 'SHORT_WATCH': '偏空', 'NEUTRAL': '中性'}
STATUS_TEXT = {
    'NOT_AVAILABLE': '等待計畫生效', 'WAIT_BREAKOUT': '等待突破／跌破', 'WAIT_RETEST': '等待回測',
    'LONG_CONFIRMED': '多方形態確認', 'SHORT_CONFIRMED': '空方形態確認',
    'REGIME_BLOCKED': '市場狀態阻擋確認', 'DATA_GAP': '缺少完整行情',
    'EXPIRED': '已到期', 'INVALIDATED': '條件已失效', 'NEUTRAL': '中性',
}
LEVELS_STATUS_TEXT = {
    'NO_VALID_LEVELS': '無有效的進場與停損組合',
    'STOP_TOUCHED': '確認後已觸停損',
    'TP1_TOUCHED': '確認後已觸 1R 目標',
    'TP2_TOUCHED': '確認後已觸 2R 目標',
    'STOP_AND_TARGET_SAME_BAR': '同根 K 線觸及停損與目標，先後未知',
}


def _show_time(stamp):
    return parse_utc(stamp).astimezone(ZoneInfo('Asia/Taipei')).strftime('%Y/%m/%d %H:%M:%S')


def render_report(result):
    counts = result['counts']
    incomplete = sum('INCOMPLETE_INPUTS' in p['reasons'] for p in result['plans'])
    lines = ['# Top50 多空方向觀察', '',
             f"台北時間 {_show_time(result['observed_utc'])} 更新，原 4H 計畫至 {_show_time(result['expires_utc'])} 到期。",
             f"市場狀態 {result['regime']}。偏多 {counts['LONG_WATCH']} 檔、偏空 {counts['SHORT_WATCH']} 檔、中性 {counts['NEUTRAL']} 檔，其中 {incomplete} 檔缺少完整方向資料。",
             '突破與回測分別使用兩根已收盤的 15 分鐘永續合約 K 線。',
             '']
    if result['source'] == 'archive_reconstruction':
        lines += [f"本輪依封存行情補建，從 {_show_time(result['available_utc'])} 起追蹤新形態。", '']
    watches = [p for p in result['plans'] if p['direction'] != 'NEUTRAL']
    if watches:
        lines += ['| 幣種 | 方向 | 觸發價 | 失效價 | 觀察狀態 |',
                  '|---|---|---:|---:|---|']
        for p in watches:
            risk = '（ADL 高）' if 'ADL_HIGH' in p['reasons'] else ''
            status_text = STATUS_TEXT[p['status']]
            if p['status'] == 'WAIT_BREAKOUT':
                status_text = '等待向上突破' if p['direction'] == 'LONG_WATCH' else '等待跌破'
            detail = LEVELS_STATUS_TEXT.get(p.get('levels_status'))
            if detail:
                status_text += f'，{detail}'
            lines.append(f"| {p['symbol']}{risk} | {DIRECTION_TEXT[p['direction']]} | "
                         f"{p['trigger_price']:.10g} | {p['invalidation_price']:.10g} | {status_text} |")
    lines += ['', '## 參考進場、停損與停利（USDT）', '']
    quoted = [p for p in watches if p.get('reference_levels')]
    if not quoted:
        lines.append('本輪目前沒有可列出的參考點位。')
        return '\n'.join(lines) + '\n'

    lines += ['4H 預案假設在觸發價進場，停損設於該根 4H 區間另一端。15 分鐘回測確認後，'
              '改採確認 K 線收盤作為進場參考，多方用該根最低價停損，空方用該根最高價停損。'
              '1R 是進場到停損的價差。目標未扣交易成本，參考進場價也未計入成交滑價。', '']
    policy = result.get('stop_distance_policy')
    if policy:
        lines += [f"依執行器 {policy['leverage']} 倍設定比較，停損距離上限為 {policy['max_pct']:g}%。"
                  '表內僅比較這一項門檻。', '']
    else:
        lines += ['執行器槓桿設定尚無近期資料，暫無法比對停損距離門檻。', '']
    lines += ['| 幣種 | 點位依據 | 參考進場 | 參考停損 | 1R 停利 | 2R 停利 | 停損距離 |',
              '|---|---|---:|---:|---:|---:|---:|']
    for p in quoted:
        levels = p['reference_levels']
        basis = '4H 預案，待確認'
        if levels['basis'] == '15m_retest':
            close = datetime.fromtimestamp((p['confirmation_close_ms'] + 1) / 1000, ZoneInfo('Asia/Taipei'))
            basis = f"15 分鐘確認（{close:%H:%M}）"
        prices = ' | '.join('—' if levels[key] is None else f"{levels[key]:.12g}"
                            for key in ('entry_price', 'stop_price', 'tp1_price', 'tp2_price'))
        label = '，超過上限' if p.get('within_stop_distance_limit') is False else ''
        lines.append(f"| {p['symbol']} | {basis} | {prices} | {levels['stop_distance_pct']:.2f}%{label} |")
    return '\n'.join(lines) + '\n'


def _load_json(path):
    return json.loads(path.read_bytes())


def _last_observation(path):
    try:
        saved = _load_json(path)
        parse_utc(saved['observed_utc'])
        parse_utc(saved['available_utc'])
        return saved
    except (FileNotFoundError, KeyError, TypeError, ValueError, AttributeError):
        return {}


def _committed(directory, expected_id):
    commit = _load_json(directory / 'data_commit.json')
    if commit.get('status') != 'committed' or commit['execution_id'] != expected_id:
        return None
    return commit


def refresh_direction_monitor(directory, *, bars_by_symbol=None, observed_at=None, expected_id=None):
    """Scheduled observations reuse the waiting research job's already-fetched public candles."""
    directory = Path(directory)
    now = observed_at or datetime.now(timezone.utc)
    commit = _load_json(directory / 'data_commit.json')
    run = commit['execution_id']
    if commit.get('status') != 'committed' or (expected_id is not None and run != expected_id):
        return {'status': 'publication_changed'}
    job = _load_json(job_directory(directory, run) / 'job.json')
    original = job.get('data_commit') or {}
    bar = commit['signal_bar_close_utc']
    if (job.get('commit_status') != 'committed' or original.get('execution_id') != run
            or original.get('signal_bar_close_utc') != bar):
        return {'status': 'awaiting_publication'}
    raw = (directory / QUALITY).read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if digest != commit['artifacts'][QUALITY]['sha256']:
        return {'status': 'publication_changed'}
    metadata = json.loads(raw)['metadata']
    if metadata['execution_id'] != run or metadata['signal_bar_close_utc'] != bar:
        return {'status': 'publication_changed'}

    previous = _last_observation(directory / REPORT)
    same = (previous.get('execution_id') == run and previous.get('source_sha256') == digest
            and previous.get('direction_schema_version') == SCHEMA_VERSION
            and previous.get('source') == 'archive_reconstruction'
            and isinstance(previous.get('plans'), list))
    report = metadata.get('direction_report')
    if report is None:
        from top50_direction_archive import rebuild_archived_direction
        source = 'archive_reconstruction'
        # Freeze the first reconstruction. A candle added to the cache later must never
        # create a new plan retroactively with an earlier publication timestamp.
        report = previous if same else rebuild_archived_direction(directory, job)
        available = parse_utc(previous['available_utc']) if same else datetime.now(timezone.utc)
    else:
        source = 'published_4h'
        available = parse_utc(original['committed_utc'])
    if (report['execution_id'] != run or parse_utc(report['signal_bar_close_utc']) != parse_utc(bar)
            or report['schema_version'] != SCHEMA_VERSION or report.get('can_authorize_execution') is not False):
        raise ValueError('DIRECTION_REPORT_IDENTITY_MISMATCH')
    available = max(available, parse_utc(report['available_utc']))
    available_utc = available.isoformat()
    if observed_at is None:
        now = datetime.now(timezone.utc)
    as_of_ms = int(now.timestamp()*1000)
    policy, policy_source = load_active_risk_policy(directory, now=now)
    distance_limit = STOP_MARGIN_FRACTION / policy.leverage if policy else None
    first_full_close = (math.ceil(available.timestamp() / (BAR_MS / 1000)) + 1) * BAR_MS
    plans = []
    for plan in report['plans']:
        candles = []
        if (plan['confirmation_allowed'] and now < parse_utc(plan['expires_utc'])
                and as_of_ms >= first_full_close):
            if bars_by_symbol is not None:
                candles = bars_by_symbol.get(plan['symbol']) or []
            else:
                # A manual refresh only needs the actionable watches; normal runs share candles.
                from derivatives_enrichment import fetch_json, futures_url
                try:
                    candles = fetch_json(futures_url('/fapi/v1/klines', symbol=plan['symbol'],
                                                      interval='15m', limit=40), attempts=1)
                except (OSError, ValueError, RuntimeError):
                    candles = []
        plan = dict(plan, available_utc=available_utc)
        observation = evaluate_direction(plan, candles, as_of_ms)
        levels = observation.get('reference_levels')
        within_limit = None
        if levels and distance_limit is not None:
            entry, stop = number(levels['entry_price']), number(levels['stop_price'])
            within_limit = abs(entry - stop) <= entry * distance_limit
        plans.append({**plan, **observation, 'within_stop_distance_limit': within_limit})
    result = {**report, 'source': source, 'source_sha256': digest, 'direction_schema_version': SCHEMA_VERSION,
              'available_utc': available_utc, 'observed_utc': now.isoformat(), 'plans': plans,
              'stop_distance_policy': {'leverage': policy.leverage, 'max_pct': float(distance_limit * 100),
                                       'as_of': policy_source['as_of']} if policy else None,
              'status_counts': dict(Counter(p['status'] for p in plans)),
              'can_authorize_execution': False}
    try:
        # Shared only for the brief compare-and-publish, never for market I/O.
        with exclusive_lock(directory / '.daily_pipeline.lock'):
            current = _committed(directory, run)
            if not current or current['artifacts'][QUALITY]['sha256'] != digest:
                return {'status': 'publication_changed'}
            latest = _last_observation(directory / REPORT)
            current_schema = latest.get('direction_schema_version') == SCHEMA_VERSION
            if current_schema and latest.get('execution_id') == run and parse_utc(latest['observed_utc']) >= now:
                return latest
            if (current_schema and source == 'archive_reconstruction' and not same and latest.get('execution_id') == run
                    and latest.get('source_sha256') == digest):
                return latest  # Another observer established the prospective start in the meantime.
            atomic_write_json(directory / REPORT, result)
            atomic_write_text(directory / 'top50_direction_monitor.md', render_report(result))
    except PipelineBusyError:
        return {'status': 'publication_busy'}
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, default=Path(__file__).resolve().parent / 'data')
    args = parser.parse_args()
    os.environ.setdefault('BINANCE_REQUEST_PRIORITY', 'research')
    os.environ.setdefault('BINANCE_REQUEST_CALLER', 'direction-monitor')
    summary = refresh_direction_monitor(args.directory)
    print(json.dumps({k: summary[k] for k in ('status', 'execution_id', 'counts', 'status_counts', 'observed_utc')
                      if k in summary}, ensure_ascii=False))
