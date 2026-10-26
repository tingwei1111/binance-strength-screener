"""Versioned research diagnostics; never changes entry or notification eligibility."""
from __future__ import annotations

import math
from pipeline_utils import canonical_sha256, parse_utc

VERSION = 'early-evidence-v1'
PRESENTATION_VERSION = 'early-evidence-explanation-v1'
CONFIG = {'flow_bars': 3, 'weighted_buy_ratio_min': .55,
          'fee_per_side': .0005, 'slippage_per_side': .0015,
          'room_rr_reference_min': 1.5}
CONFIG_HASH = canonical_sha256(CONFIG)
HOUR = 3_600_000


def obv_evidence(bars):
    """Compare signed 3h volume balances and OBV/price six-bar highs."""
    if len(bars) < 7:
        return dict(status='unknown', supported=None, label='1H OBV 資料不足')
    changes = [(b['volume'] if b['close'] > a['close'] else
                -b['volume'] if b['close'] < a['close'] else 0.)
               for a, b in zip(bars, bars[1:])]
    recent_vol = sum(b['volume'] for b in bars[-3:])
    prior_vol = sum(b['volume'] for b in bars[-6:-3])
    if min(recent_vol, prior_vol) <= 0:
        return dict(status='unknown', supported=None, label='1H OBV 成交量基準不足')
    delta, prior_delta = sum(changes[-3:]), sum(changes[-6:-3])
    balance, prior_balance = delta/recent_vol, prior_delta/prior_vol
    obv = [0.]
    for change in changes: obv.append(obv[-1]+change)
    leading = obv[-1] > max(obv[-7:-1]) and bars[-1]['close'] <= max(b['high'] for b in bars[-7:-1])
    improving = balance > 0 and balance > prior_balance
    status = 'leading' if leading else 'improving' if improving else 'positive' if delta > 0 else 'not_supporting'
    labels = {'leading':'OBV 創近 6 棒新高、價格仍在前高下方',
              'improving':'OBV 近 3H 偏多且較前 3H 改善',
              'positive':'OBV 偏多，尚未看到進一步改善',
              'not_supporting':'OBV 尚未提供轉強線索'}
    return dict(status=status, supported=bool(leading or improving), label=labels[status],
                delta_3h_base=delta, balance_3h=balance, prior_balance_3h=prior_balance,
                as_of_ms=bars[-1]['end'])


def flow_evidence(bars, prepared_ms):
    active = [b for b in bars if b['start'] >= prepared_ms]
    if len(active) < CONFIG['flow_bars']:
        return dict(status='pending', supported=None, label='等待啟用後 3 根完整 5m 棒',
                    available_bars=len(active))
    selected = active[-CONFIG['flow_bars']:]
    if any(b['volume'] <= 0 or not 0 <= b['buy_volume'] <= b['volume'] for b in selected):
        return dict(status='unknown', supported=None, label='連續買盤資料不足')
    volume = sum(b['volume'] for b in selected)
    buy = sum(b['buy_volume'] for b in selected)
    ratios = [b['buy_volume']/b['volume'] for b in selected]
    positive_bars = sum(x > .5 for x in ratios)
    higher_lows = sum(b['low'] > a['low'] for a, b in zip(selected, selected[1:]))
    price_up = selected[-1]['close'] > selected[0]['close']
    buying = positive_bars == 3 and buy/volume >= CONFIG['weighted_buy_ratio_min']
    structure = higher_lows == 2 and price_up
    supported = buying and structure
    return dict(status='supporting' if supported else 'mixed', supported=supported,
                label='連續買盤與低點同步改善' if supported else '買盤與低點尚未同步改善',
                weighted_buy_ratio=buy/volume, positive_bars=positive_bars,
                higher_low_steps=higher_lows, price_up=price_up,
                buying_supported=buying, structure_supported=structure,
                net_taker_base_15m=2*buy-volume,
                start_ms=selected[0]['start'], end_ms=selected[-1]['end'])


def resistance_context(ranking, symbol, observed_at):
    """Use only already published, latest closed-4H ranking levels for the same spot market."""
    unknown = dict(status='unknown', label='4H 阻力來源待更新', levels=None)
    try:
        meta = ranking['metadata']
        generated = parse_utc(meta['generated_utc'])
        signal = parse_utc(meta['signal_bar_close_utc'])
        now_ms = int(observed_at.timestamp()*1000)
        # Tolerate the repository's second/millisecond precision, not an older 4H cycle.
        expected_close = now_ms//(4*HOUR)*(4*HOUR)-1
        if (not signal < generated <= observed_at or not meta.get('execution_id')
                or not 0 <= expected_close-int(signal.timestamp()*1000) <= 999):
            return unknown
        row = next(r for r in ranking['ranking'] if r['symbol']==symbol)
        values = row['resistance_levels_4h']
        if not isinstance(values, list): return unknown
        levels = [float(x) for x in values]
        if any(not math.isfinite(x) or x <= 0 for x in levels): return unknown
        return dict(status='complete', levels=sorted(set(levels)), source='confirmed_4h_spot_swing_highs',
                    execution_id=meta['execution_id'], generated_utc=meta['generated_utc'],
                    signal_bar_close_utc=meta['signal_bar_close_utc'])
    except (KeyError, TypeError, ValueError, StopIteration):
        return unknown


def room_evidence(price, structural_floor, context):
    unknown = dict(status='unknown', supported=None, label='上方阻力未知，不視為無限空間')
    if context.get('status') != 'complete': return dict(unknown, source_context=context)
    if not 0 < structural_floor < price:
        return dict(unknown, label='結構參考無效，不能估算空間')
    levels = [x for x in context['levels'] if x >= price]
    if not levels: return dict(unknown, source_context=context)
    target = min(levels)
    fee, slip = CONFIG['fee_per_side'], CONFIG['slippage_per_side']
    entry, target_fill, floor_fill = price*(1+slip), target*(1-slip), structural_floor*(1-slip)
    reward = target_fill-entry-(entry+target_fill)*fee
    risk = entry-floor_fill+(entry+floor_fill)*fee
    rr = reward/risk
    supported = reward > 0 and rr >= CONFIG['room_rr_reference_min']
    return dict(status='supporting' if supported else 'limited', supported=supported,
                label='阻力前空間達研究參考' if supported else '阻力前空間受限，暫不提高優先度',
                resistance=target, gross_upside_pct=(target/price-1)*100,
                net_upside_before_funding_pct=reward/entry*100,
                rr_to_structure_before_funding=rr, structural_floor=structural_floor,
                fee_per_side=fee, slippage_per_side=slip, funding_included=False,
                price_market='spot', source_context=context)


def summarize(obv, flow, room, *, location=None):
    if location in {'extended','lost_box','below_band'}:
        return 'caution', '價格位置需等待，暫不提高優先度'
    if room['status'] == 'limited':
        return 'caution', '空間受限，暫不提高優先度'
    values = [r.get('supported') for r in (obv, flow, room)]
    if any(v is None for v in values):
        return 'incomplete', '研究線索待補齊'
    if all(values):
        return 'aligned', '三項研究線索一致；尚非進場確認'
    return 'mixed', '研究線索尚未一致'


def build_evidence(plan, hourly, five, observed_at, ranking):
    obv = obv_evidence(hourly)
    flow = flow_evidence(five, int(parse_utc(plan['prepared_at_utc']).timestamp()*1000))
    room = room_evidence(five[-1]['close'], plan['structure_floor'],
                         resistance_context(ranking, plan['symbol'], observed_at))
    location = (plan.get('guidance') or {}).get('state')
    status, label = summarize(obv, flow, room, location=location)
    return dict(version=VERSION, config=dict(CONFIG), config_hash=CONFIG_HASH,
                observed_utc=observed_at.isoformat(), status=status, label=label,
                obv=obv, flow=flow, room=room, research_only=True, execution_ready=False)


def text_lines(evidence):
    """Bounded plain text for both checklist and existing Telegram alerts."""
    if not isinstance(evidence, dict) or evidence.get('version') != VERSION: return []
    if any(not isinstance(evidence.get(k), dict) or not isinstance(evidence[k].get('label'), str)
           for k in ('obv','flow','room')):
        return ['研究辨識資料不足，等待更新']
    obv, flow, room = (evidence[k] for k in ('obv','flow','room'))
    details = explain_evidence(evidence)
    lines = [f"研究辨識：{details['label']}", f"OBV：{obv['label']}"]
    if flow.get('weighted_buy_ratio') is not None:
        lines.append(f"近 15m 主動買量 {flow['weighted_buy_ratio']:.0%}｜偏買 {flow['positive_bars']}/3 棒｜低點墊高 {flow['higher_low_steps']}/2 次")
    else: lines.append(f"買盤：{flow['label']}")
    if room.get('resistance') is not None:
        lines.append(f"現貨 4H 阻力 {room['resistance']:.8g}｜成本後空間 {room['net_upside_before_funding_pct']:+.2f}%｜空間／結構風險比 {room['rr_to_structure_before_funding']:.2f}（未含資金費）")
    else: lines.append(f"空間：{room['label']}")
    if details['gaps']:
        lines.append('研究待觀察：' + '；'.join(details['gaps']))
    if room.get('resistance') is not None:
        lines.append('結構低點非正式停損；上述比值不是實際開倉報酬風險比。')
    return lines


def explain_evidence(evidence):
    """Explain V1 values without changing the stored signals, costs or thresholds."""
    obv, flow, room = (evidence.get(k) or {} for k in ('obv','flow','room'))
    label = evidence.get('label', '研究線索待補齊')
    gaps = []
    if obv.get('supported') is None:
        gaps.append('補齊 OBV 資料')
    elif not obv['supported']:
        gaps.append('OBV 尚未提供進一步轉強線索')
    if flow.get('status') == 'pending':
        available = int(flow.get('available_bars', 0))
        need = max(0, int((evidence.get('config') or CONFIG).get('flow_bars', CONFIG['flow_bars']))-available)
        gaps.append(f'還需 {need} 根啟用後完整 5m 棒')
    elif flow.get('supported') is None:
        gaps.append('補齊連續買盤資料')
    else:
        if flow.get('buying_supported') is False:
            gaps.append('連續買盤尚未達研究參考')
        if flow.get('structure_supported') is False:
            gaps.append('低點與收盤尚未同步墊高')
    net = room.get('net_upside_before_funding_pct')
    if room.get('supported') is None or (room.get('supported') is False and net is None):
        room_kind = 'unknown'
        gaps.append('上方阻力或結構資料未知')
    elif room.get('supported') is True:
        room_kind = 'meets_reference'
    elif net is not None and net <= 0:
        room_kind = 'cost_consumed'
        gaps.append('目前到阻力的價差不足以覆蓋假設成本')
        if label == '空間受限，暫不提高優先度':
            label = '阻力前價差不足以覆蓋假設成本'
    else:
        room_kind = 'structure_ratio_low'
        gaps.append('仍有正空間，但相對 1H 結構風險未達參考')
        if label == '空間受限，暫不提高優先度':
            label = '有成本後空間，結構風險比未達參考'
    return dict(version=PRESENTATION_VERSION, label=label, room_kind=room_kind, gaps=gaps)
