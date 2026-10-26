"""Compact research checklist presentation; never changes numerical evidence or gates."""
from __future__ import annotations

import html
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from zoneinfo import ZoneInfo

from pipeline_utils import parse_utc

VERSION = 'early-warning-compact-v1'
MAX_MESSAGE = 3500
TICK_MAX_AGE = 18_000
SEPARATOR = '────────────────────'


def decimal(value):
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def verified_tick(metadata, now):
    try:
        tick = decimal(metadata.get('tick_size'))
        age = (now - parse_utc(metadata['snapshot_utc'])).total_seconds()
        if (metadata.get('market') == 'usd_m_futures' and tick is not None
                and tick > 0 and 0 <= age <= TICK_MAX_AGE):
            return tick
    except (KeyError, TypeError, AttributeError, ValueError):
        pass
    return None


def price_metadata(universe, now):
    """Use the PRICE_FILTER tick stored by the existing universe collector."""
    snapshot = (universe.get('metadata') or {}).get('snapshot_utc')
    result = {}
    for row in universe.get('symbols') or []:
        meta = dict(tick_size=row.get('futures_tick_size'), snapshot_utc=snapshot,
                    market='usd_m_futures')
        if (row.get('futures_status') == 'TRADING' and row.get('contract_type') == 'PERPETUAL'
                and verified_tick(meta, now) is not None):
            result[row['symbol']] = meta
    return result


def price(value, tick):
    value = decimal(value)
    if value is None or value <= 0:
        return '待補'
    if tick is None:
        return f'約 {value:.8g}'
    # Round to a multiple, not merely decimal places (e.g. a 0.00005 tick).
    rounded = (value / tick).quantize(Decimal('1'), rounding=ROUND_HALF_UP) * tick
    places = max(0, -tick.normalize().as_tuple().exponent)
    return f'{rounded:.{places}f}'


def number(value, *, signed=False, suffix=''):
    value = decimal(value)
    if value is None:
        return '待補'
    result = f'{value:+.2f}' if signed else f'{value:.2f}'
    # Preserve the direction of tiny nonzero space without interpreting rounded zero.
    tiny = '（微負）' if Decimal('-.005') < value < 0 else (
        '（微正）' if 0 < value < Decimal('.005') else '')
    return result + suffix + tiny


def local(value, *, clock_only=False):
    try:
        return parse_utc(value).astimezone(ZoneInfo('Asia/Taipei')).strftime(
            '%H:%M' if clock_only else '%m/%d %H:%M')
    except (ValueError, TypeError, AttributeError):
        return '待補'


def badge(row):
    status = row['status']
    if status not in ('watching', 'alerted'):
        return {'data_pending': '⏳ 資料待更新', 'expired': '⌛ 觀察已到期',
                'invalidated': '❌ 蓄勢失效'}.get(status, '⏳ 資料待補')
    evidence = row.get('evidence') or {}
    room = evidence.get('room') or {}
    net = decimal(room.get('net_upside_before_funding_pct'))
    if room.get('status') == 'limited' and net is not None and net <= 0:
        return '❌ 空間無效（研究不符）'
    if room.get('status') == 'limited' and net is not None:
        return '⚠️ 空間不足（觀察）'
    location = (row.get('guidance') or {}).get('state')
    if location == 'extended':
        return '⚠️ 已延伸（暫不追價）'
    if location in ('lost_box', 'below_band'):
        return '⚠️ 位置待改善（觀察）'
    if room.get('status') not in ('supporting', 'limited') or not evidence or evidence.get('status') == 'incomplete':
        return '⏳ 研究資料待補'
    if evidence.get('status') == 'aligned':
        return '🔎 三項線索一致（觀察）'
    return '🔎 線索尚未一致（觀察）'


def formal_status(symbol, report):
    if not report or not report.get('source_matches'):
        return '4H 來源待核對'
    entry = next((r for r in report.get('candidates', []) if r.get('symbol') == symbol), None)
    if entry is None:
        return '無 4H 正式計畫'
    if entry.get('status') == 'ready':
        return '15m 已確認，詳正式進場清單'
    if entry.get('status') == 'observing' or entry.get('reason_code') in {
            'EXPIRED', 'TERMINAL_PLAN', 'ALREADY_CONFIRMED'}:
        return '無有效 4H 計畫，待更新'
    reasons = {
        'WAIT_PULLBACK_ZONE': '有 4H 計畫，待回到支撐區',
        'WAIT_PULLBACK_PIVOT_BREAK': '有 4H 計畫，待 15m 突破局部高點',
        'WAIT_RETEST_AFTER_PIVOT_BREAK': '有 4H 計畫，待突破後 15m 回測',
        'WAIT_BOX_BREAKOUT': '有 4H 計畫，待箱頂突破與量能',
        'WAIT_FRESH_15M': '有 4H 計畫，待新 15m 收盤',
        'MISSING_15M_BAR': '有 4H 計畫，15m 資料待補',
    }
    if entry.get('status') == 'waiting' and entry.get('reason_code') in reasons:
        return reasons[entry['reason_code']]
    return f"正式進場{entry.get('label') or '待核對'}：{str(entry.get('reason') or '詳正式清單')[:160]}"


def state(row, formal_report):
    evidence = row.get('evidence') or {}
    flow = evidence.get('flow') or {}
    guidance = row.get('guidance') or {}
    parts = []
    if row['status'] == 'alerted':
        parts.append('5m 啟動預警')
    location = guidance.get('state')
    location_text = {'extended': '已超上緣 0.5 ATR，暫不追價',
                     'retest_held': '5m 突破後回踩守住', 'above_box': '已在整理上緣上方',
                     'below_band': '低於觀察帶', 'lost_box': '已跌回整理上緣下方'}
    if location in location_text:
        parts.append(location_text[location])
    if flow.get('status') == 'pending':
        parts.append(f"等待啟用後 3 根完整 5m 棒（{flow.get('available_bars', 0)}/3）")
    elif flow.get('status') in ('unknown', None):
        parts.append('買盤資料待補')
    elif row['status'] == 'watching' and not parts:
        parts.append('5m 啟動條件未齊')
    parts.append(formal_status(row['symbol'], formal_report))
    return '｜'.join(parts)


def block(row, tick, formal_report, *, show_expiry=False):
    lines = []
    if row['status'] not in ('watching', 'alerted'):
        lines.append(f"• 狀態：{str(row.get('reason') or row['label'])[:160]}")
    else:
        guidance, evidence = row.get('guidance') or {}, row.get('evidence') or {}
        room, flow, obv = (evidence.get(k) or {} for k in ('room', 'flow', 'obv'))
        lines.append('• 狀態：' + state(row, formal_report))
        lines.append(f"• 價位：5m 收盤 {price(guidance.get('reference_close', row.get('close_5m')), tick)}"
                     f"｜上緣 {price(row.get('box_top'), tick)}"
                     f"（{number(guidance.get('box_extension_atr'), signed=True)} ATR）")
        lines.append(f"• 觀察帶：{price(guidance.get('preparation_band_low'), tick)} ～ "
                     f"{price(guidance.get('preparation_band_high'), tick)}"
                     f"｜失效參考：{price(row.get('structure_floor'), tick)}")
        if room.get('status') in ('supporting', 'limited'):
            lines.append(f"• 阻力與空間：4H 阻力 {price(room.get('resistance'), tick)}"
                         f"｜成本後空間 {number(room.get('net_upside_before_funding_pct'), signed=True, suffix='%')}"
                         f"｜結構風險比 {number(room.get('rr_to_structure_before_funding'))}")
        else:
            lines.append('• 阻力與空間：' + str(room.get('label') or '4H 阻力資料待補')[:160])
        momentum = [str(obv.get('label') or 'OBV 資料待補')[:160]]
        if flow.get('status') in ('supporting', 'mixed'):
            ratio = decimal(flow.get('weighted_buy_ratio'))
            momentum.append(f"買量 {number(ratio * 100 if ratio is not None else None, suffix='%')}"
                            f"／偏買 {flow.get('positive_bars', '待補')}/3"
                            f"／低點墊高 {flow.get('higher_low_steps', '待補')}/2"
                            f"／收盤{'上移' if flow.get('price_up') else '未上移'}")
        if row.get('volume_ratio_5m') is not None:
            momentum.append(f"5m 量比 {number(row['volume_ratio_5m'])}x")
        lines.append('• 動能：' + '｜'.join(momentum))
    if show_expiry:
        lines[0] += f"｜有效至 {local(row.get('expires_utc'))} 台北"
    heading = html.escape(f"{row['symbol']}｜{badge(row)}")
    return f'\n{SEPARATOR}\n<b>{heading}</b>\n' + '\n'.join(html.escape(s) for s in lines) + '\n'


def render(report, now, *, selected_plan_ids=None, title=None, formal_report=None,
           metadata=None):
    rows = sorted((r for r in report['candidates']
                   if selected_plan_ids is None or r.get('plan_id') in selected_plan_ids),
                  key=lambda r: (r['status'] != 'alerted', r['symbol']))
    ticks = {r['symbol']: verified_tick((metadata or {}).get(r['symbol']) or
                                      r.get('display_price') or {}, now) for r in rows}
    count = report['counts']
    expiries = {r.get('expires_utc') for r in rows}
    expiry = '依各標的'
    if len(expiries) == 1:
        value = next(iter(expiries))
        same_day = local(value)[:5] == local(report.get('generated_utc'))[:5]
        expiry = local(value, clock_only=same_day)
    heading = f'{title}（本則 {len(rows)} 檔）' if title else f'🔎 1H 蓄勢觀察清單（共 {len(rows)} 檔）'
    header = (f'<b>{html.escape(heading)}</b>\n'
              f"更新：{local(report.get('generated_utc'))} 台北｜有效至：{expiry}\n"
              f"全清單：1H 蓄勢 {count['watching']}｜5m 啟動預警 {count['alerted']}"
              f"｜資料待更新 {count['data_pending']}\n")
    coverage = report.get('coverage') or {}
    if coverage:
        def coverage_count(key):
            return coverage.get(key) if coverage.get(key) is not None else '待確認'
        header += (f"流動性合格 {coverage_count('liquid_symbols')}｜1H 已檢查 {coverage_count('scanned_1h')}"
                   f"｜待補 {coverage_count('pending_1h')}\n")
    if not report['fresh'] or report.get('status') not in ('complete', 'partial'):
        header += '掃描尚無新鮮完整資料；不能判定為沒有機會。\n'
    elif report.get('status') == 'partial':
        header += '部分資料待補，清單只涵蓋已成功檢查的標的。\n'
    footer = ('\n📌 早期觀察僅供預警追蹤；進場需有效 4H 計畫、15m 結構確認與原有風控。\n'
              '價位為現貨觀察參考，按合約 Tick 顯示；結構低點非正式停損。'
              '空間已扣假設手續費與滑價，未含資金費；空間標籤為研究評估。')
    if any(ticks[r['symbol']] is None for r in rows if r['status'] in ('watching', 'alerted')):
        footer += '\n「約」表示合約 Tick 未核對，暫以有效位數顯示。'
    output, current, blocks = [], header, 0
    for row in rows:
        item = block(row, ticks[row['symbol']], formal_report, show_expiry=len(expiries) != 1)
        if blocks and len(current + item + footer) > MAX_MESSAGE:
            output.append(current + footer)
            current, blocks = header + '（續）\n', 0
        current += item
        blocks += 1
    if not rows and not report['candidates'] and report.get('status') == 'complete' and report['fresh']:
        current += '\n本次已檢查範圍沒有符合 1H 蓄勢條件的標的。\n'
    output.append(current + footer)
    return output
