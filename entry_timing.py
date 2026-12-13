"""Point-in-time timing diagnostics, separate from the strength score."""
from __future__ import annotations

import math
import sqlite3
from pathlib import Path
from typing import Any, Mapping, Sequence

TIMING_VERSION = 'timing-v1'
ENTRY_PLAN_VERSION = 'timing-v2'
CURRENT_ENTRY_PLAN_VERSION = 'timing-v3'
REVISED_PLAN_VERSIONS = (ENTRY_PLAN_VERSION, CURRENT_ENTRY_PLAN_VERSION)
BAR_MS = 900_000
CONFIRMATION_BARS = 4
CONFIRMATION_WINDOW_MS = CONFIRMATION_BARS * BAR_MS
RETEST_ATR_FRACTION = .15
REASON_LABELS = {
    'WAIT_PREPARATION':'4H 準備條件尚未成立',
    'WAIT_FRESH_15M':'等待新鮮已收盤 15m 資料',
    'MISSING_15M_BAR':'15m 資料不連續',
    'STRUCTURE_INVALIDATED':'已跌破結構失效價',
    'WAIT_BOX_BREAKOUT':'等待箱頂放量突破',
    'WAIT_PULLBACK_ZONE':'等待價格回踩固定支撐區',
    'WAIT_PULLBACK_PIVOT_BREAK':'等待回踩後突破已確認局部高點',
    'WAIT_RETEST_AFTER_PIVOT_BREAK':'已突破局部高點，等待回測守住',
    'PULLBACK_RETEST_CONFIRMED':'回踩突破後回測已確認',
    'BOX_BREAKOUT_VOLUME_CONFIRMED':'箱頂放量突破已確認',
    'TIMING_CONFIRMATION_EXPIRED':'觸發確認已超過 60 分鐘，等待新的有效觸發',
    'TIMING_CONFIRMATION_RESET':'收盤跌回確認價下方，等待新的有效觸發',
    'INCOMPLETE_TIMING_HISTORY':'原計畫開始後的 15m 歷史不完整，等待補齊',
}


def number(value: Any) -> float | None:
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (ValueError, TypeError):
        return None


def price_context(row: Mapping[str, Any], price: float | None = None) -> dict[str, Any]:
    price = price if price is not None else number(row.get('close'))
    ema, atr = number(row.get('ema20')), number(row.get('atr14'))
    levels = [number(x) for x in row.get('resistance_levels_4h', [])]
    above = [x for x in levels if x is not None and price is not None and x > price]
    target = min(above) if above else None
    stop = number(row.get('initial_stop'))
    costs = price * .0025 if price else None  # 5bps each side + 15bps exit; entry quote already includes impact
    return {'ema_extension_atr': (price-ema)/atr if price and ema and atr and atr > 0 else None,
            'reference_price':price,
            'ema20_slope_atr': number(row.get('ema20_slope_atr')),
            'resistance_price': target, 'resistance_source': 'confirmed_4h_swing_highs' if target else 'unknown_above_price',
            'upside_pct': (target/price-1)*100 if target and price else None,
            'net_rr_to_resistance': (target-price-costs)/(price-stop+costs)
            if target and price and stop and 0 < stop < price else None}


def add_rank_history(rows: list[dict[str, Any]], metadata: Mapping[str, Any], database: Path) -> None:
    """Use only earlier scheduled signal bars, first available run per bar.

    Missing bars remain visible; absent symbols are not assigned fabricated ranks.
    Manual reruns and future records cannot improve persistence.
    """
    histories: dict[str, list[tuple[Any, ...]]] = {}
    if database.exists():
        with sqlite3.connect(f'{database.resolve().as_uri()}?mode=ro', uri=True) as db:
            runs = db.execute('''SELECT run_id, signal_bar_close_utc FROM signal_runs
                WHERE signal_bar_close_utc < ? AND recorded_utc < ? AND run_type='scheduled'
                AND strategy_version=? ORDER BY signal_bar_close_utc DESC, recorded_utc ASC''',
                (metadata['signal_bar_close_utc'], metadata['generated_utc'],
                 metadata.get('versions', {}).get('strategy_version', 'unknown'))).fetchall()
            seen = set()
            for run_id, bar in runs:
                if bar in seen:
                    continue
                if len(seen) >= 6:
                    break
                seen.add(bar)
                for symbol, rank, close, alpha in db.execute(
                        'SELECT symbol,strength_rank,signal_close,alpha_raw_pct FROM signals WHERE run_id=?', (run_id,)):
                    histories.setdefault(symbol, []).append((bar, rank, close, alpha))
    for row in rows:
        history = histories.get(row['symbol'], [])
        previous = history[0] if history else None
        close, alpha = number(row.get('close')), number(row.get('alpha_raw_pct'))
        improving = bool(previous and close is not None and alpha is not None
                         and previous[2] is not None and previous[3] is not None
                         and int(row['strength_rank']) < previous[1] and close > previous[2] and alpha > previous[3])
        row['rank_tracking'] = {'history_bars': len(history), 'previous_bar': previous[0] if previous else None,
            'rank_improvement': previous[1]-int(row['strength_rank']) if previous else None,
            'top50_fraction': sum(x[1] <= 50 for x in history)/len(history) if history else None,
            'price_and_alpha_improving': improving if previous else None}
        row['timing_context'] = price_context(row)


def trigger(plan: Mapping[str, Any], candles: Sequence[Sequence[Any]], now_ms: int,
            mode: str) -> dict[str, Any]:
    """Two independently prepared, closed-bar triggers; no future pivots.

    Pullback: touch the fixed zone, break a one-left/one-right confirmed pivot,
    then a later candle retests it. Breakout: cross the fixed box top with 1.5x
    the preceding 20 bars' volume. These are versioned test rules, not proven edges.
    """
    if plan.get('timing_version') == CURRENT_ENTRY_PLAN_VERSION:
        return _trigger_v3(plan, candles, now_ms, mode)
    result = {'version': plan.get('timing_version', TIMING_VERSION), 'mode': mode, 'ready': False,
              'reason': 'WAIT_PREPARATION', 'trigger_price': None}
    if plan.get('timing_version') == ENTRY_PLAN_VERSION and mode != plan.get('entry_mode'):
        return dict(result, reason='TIMING_MODE_MISMATCH')
    if not plan.get('prepared_' + mode.lower(), False):
        return result
    bars = sorted([b for b in candles if len(b) >= 7 and int(b[6]) < now_ms], key=lambda b: int(b[0]))
    if len(bars) < 3 or now_ms-int(bars[-1][6]) > 900000:
        return dict(result, reason='WAIT_FRESH_15M')
    if any(int(b[0])-int(a[0]) != 900000 for a,b in zip(bars,bars[1:])):
        return dict(result, reason='MISSING_15M_BAR')
    start = int(plan['timing_start_ms'])
    active = [b for b in bars if int(b[0]) >= start]
    stop, atr = float(plan['initial_stop']), float(plan['atr14'])
    if any(float(b[3]) <= stop for b in active):
        return dict(result, reason='STRUCTURE_INVALIDATED')
    if mode == 'BREAKOUT':
        level = float(plan['box_top'])
        result.update(trigger_price=level, reason='WAIT_BOX_BREAKOUT')
        if len(bars) < 21 or not active:
            return result
        volume = sum(float(b[5]) for b in bars[-21:-1])/20
        crossed = float(bars[-2][4]) <= level < float(bars[-1][4])
        if crossed and volume > 0 and float(bars[-1][5]) >= 1.5*volume:
            return dict(result, ready=True, reason='BOX_BREAKOUT_VOLUME_CONFIRMED')
        return result
    touched = False
    pivot = None
    broken = None
    touch_index = None
    for i, bar in enumerate(active):
        low, close = float(bar[3]), float(bar[4])
        if not touched and low <= float(plan['entry_zone_high']) and float(bar[2]) >= float(plan['entry_zone_low']):
            touched, touch_index = True, i
        if not touched:
            continue
        if broken is not None:
            if low <= broken + RETEST_ATR_FRACTION*atr and close >= broken:
                result.update(ready=(i == len(active)-1), trigger_price=broken, reason='PULLBACK_RETEST_CONFIRMED')
                if plan.get('timing_version') == ENTRY_PLAN_VERSION:
                    result['retest_bar_close_ms'] = int(bar[6])
            continue
        # Pivot at i-1 becomes known only after bar i closes.
        if i >= 2 and i-1 >= touch_index and float(active[i-1][2]) > max(float(active[i-2][2]), float(bar[2])):
            pivot = float(active[i-1][2])
        if pivot and close > pivot:
            broken = pivot
            result.update(trigger_price=pivot, reason='WAIT_RETEST_AFTER_PIVOT_BREAK')
            if plan.get('timing_version') == ENTRY_PLAN_VERSION:
                result['breakout_bar_close_ms'] = int(bar[6])
    if not touched:
        return dict(result, reason='WAIT_PULLBACK_ZONE')
    if broken is None:
        result.update(trigger_price=pivot, reason='WAIT_PULLBACK_PIVOT_BREAK')
    return result


def _plan_anchor(plan: Mapping[str, Any]) -> str:
    """Immutable price/time inputs; rollover identity never renews an event."""
    from pipeline_utils import canonical_sha256
    fields = ('timing_version', 'timing_start_ms', 'entry_mode', 'atr14', 'initial_stop',
              'entry_zone_low', 'entry_zone_high', 'box_top', 'futures_tick_size',
              'prepared_pullback', 'prepared_breakout')
    return canonical_sha256({key: plan.get(key) for key in fields})


def _confirmation_event(plan, result, event_close):
    from pipeline_utils import canonical_sha256
    event = {'version': CURRENT_ENTRY_PLAN_VERSION, 'plan_anchor': _plan_anchor(plan),
             'mode': result['mode'], 'event_close_ms': event_close,
             'trigger_price': result['trigger_price'],
             'breakout_bar_close_ms': result['breakout_bar_close_ms']}
    if result['mode'] == 'PULLBACK':
        event.update({key: result[key] for key in ('touch_bar_close_ms', 'pivot_bar_close_ms',
                                                  'pivot_confirmed_at_ms', 'confirmed_pivot')})
    return dict(event, event_id=canonical_sha256(event))


def _trigger_v3(plan, candles, now_ms, mode):
    import strategy_core
    from pipeline_utils import canonical_sha256
    if strategy_core.backend() == 'python':
        return _trigger_v3_python(plan, candles, now_ms, mode)
    result = strategy_core.call('timing_trigger', plan=plan, candles=list(candles), now_ms=now_ms, mode=mode)
    event = result.get('confirmation_event')
    if event is not None:
        # Keep canonical JSON evidence bytes in the existing Python contract.
        event['plan_anchor'] = _plan_anchor(plan)
        event['event_id'] = canonical_sha256(event)
        result['confirmation_id'] = event['event_id']
    return result


def _trigger_v3_python(plan, candles, now_ms, mode):
    """Replay complete closed history, retaining each confirmation for <60m.

    An event's initial timestamp never rolls forward while it remains valid.
    BREAKOUT needs a fresh cross with volume to create another event. PULLBACK
    needs a fresh transition into retest conditions after a non-retest bar;
    consecutive retest bars cannot revive or extend an expired event.
    """
    result = {'version': CURRENT_ENTRY_PLAN_VERSION, 'mode': mode, 'ready': False,
              'reason': 'WAIT_PREPARATION', 'trigger_price': None,
              'progress_stage': 'waiting_touch', 'confirmed_pivot': None,
              'pivot_confirmed_at_ms': None, 'pivot_bar_close_ms': None,
              'touch_bar_close_ms': None, 'breakout_bar_close_ms': None}
    if mode not in {'PULLBACK', 'BREAKOUT'} or mode != plan.get('entry_mode'):
        return dict(result, reason='TIMING_MODE_MISMATCH')
    if not plan.get('prepared_' + mode.lower(), False):
        return result
    try:
        bars = sorted([b for b in candles if len(b) >= 7 and int(b[6]) < now_ms],
                      key=lambda b: int(b[0]))
        if len(bars) < 3 or now_ms - int(bars[-1][6]) > BAR_MS:
            return dict(result, reason='WAIT_FRESH_15M')
        for bar in bars:
            values = [number(bar[i]) for i in (1, 2, 3, 4, 5)]
            if (any(value is None for value in values) or int(bar[0]) % BAR_MS
                    or int(bar[6]) != int(bar[0]) + BAR_MS - 1
                    or not 0 < values[2] <= min(values[0], values[3]) <= max(values[0], values[3]) <= values[1]
                    or values[4] < 0):
                return dict(result, reason='INVALID_15M_BAR')
        if any(int(b[0]) - int(a[0]) != BAR_MS for a, b in zip(bars, bars[1:])):
            return dict(result, reason='MISSING_15M_BAR')
        start = int(plan['timing_start_ms'])
        required = min(start, int(plan.get('required_history_start_ms', start)))
        # Trigger bars start after arming, but stop protection also includes
        # the closed bar containing arming. OHLC cannot separate its pre-arm
        # portion, so checking the whole bar is deliberately conservative.
        first_open = (required // BAR_MS) * BAR_MS
        active = [b for b in bars if int(b[0]) >= start]
        if (int(bars[0][0]) > first_open
                or active and int(active[0][0]) != ((start + BAR_MS - 1) // BAR_MS) * BAR_MS):
            return dict(result, reason='INCOMPLETE_TIMING_HISTORY')
        stop, atr = float(plan['initial_stop']), float(plan['atr14'])
        if not math.isfinite(stop) or not math.isfinite(atr) or stop <= 0 or atr <= 0:
            return dict(result, reason='INVALID_TIMING_PLAN')
        result.update(validation_bar_close_ms=int(bars[-1][6]), latest_validation_close=float(bars[-1][4]))
        if any(float(bar[3]) <= stop for bar in bars if int(bar[6]) >= start):
            return dict(result, reason='STRUCTURE_INVALIDATED', progress_stage='invalidated')
        if not active:
            return dict(result, reason='WAIT_FRESH_15M')
    except (TypeError, ValueError, KeyError, OverflowError):
        return dict(result, reason='INVALID_15M_BAR')

    event = last_event = None
    reset = False
    if mode == 'BREAKOUT':
        level = number(plan.get('box_top'))
        if level is None or level <= stop:
            return dict(result, reason='INVALID_TIMING_PLAN')
        result.update(trigger_price=level, progress_stage='waiting_breakout', reason='WAIT_BOX_BREAKOUT')
        first_index = next(i for i, bar in enumerate(bars) if int(bar[0]) >= start)
        if first_index < 20:
            return dict(result, reason='INCOMPLETE_TIMING_HISTORY')
        for i in range(first_index, len(bars)):
            bar = bars[i]
            if event is not None and float(bar[4]) < level:
                event, reset = None, True
            baseline = sum(float(b[5]) for b in bars[i-20:i]) / 20
            crossed = float(bars[i-1][4]) <= level < float(bar[4])
            expired = event is not None and int(bar[6]) >= event['event_close_ms'] + CONFIRMATION_WINDOW_MS
            if crossed and baseline > 0 and float(bar[5]) >= 1.5 * baseline and (event is None or expired):
                result['breakout_bar_close_ms'] = int(bar[6])
                event = last_event = _confirmation_event(plan, result, int(bar[6]))
                reset = False
    else:
        touch_index = pivot = broken = None
        previous_retest = False
        retained = plan.get('rollover_pivot')
        if retained is not None and (not isinstance(retained, Mapping)
                or number(retained.get('price')) is None
                or not isinstance(retained.get('confirmed_at_ms'), int)
                or not isinstance(retained.get('pivot_bar_close_ms'), int)
                or retained['confirmed_at_ms'] != retained['pivot_bar_close_ms'] + BAR_MS):
            return dict(result, reason='ROLLOVER_PIVOT_UNVERIFIED')
        retained_seen = retained is None
        result['reason'] = 'WAIT_PULLBACK_ZONE'
        for i, bar in enumerate(active):
            low, close, ended = float(bar[3]), float(bar[4]), int(bar[6])
            if touch_index is None and low <= float(plan['entry_zone_high']) and float(bar[2]) >= float(plan['entry_zone_low']):
                touch_index = i
                result.update(touch_bar_close_ms=ended, progress_stage='waiting_pivot', reason='WAIT_PULLBACK_PIVOT_BREAK')
            if touch_index is None:
                continue
            if broken is not None:
                qualifies = low <= broken + RETEST_ATR_FRACTION * atr and close >= broken
                if event is not None and close < broken:
                    event, reset = None, True
                # A second distinct retest may create a new event only after the
                # previous event has expired or reset; it cannot prolong one.
                expired = event is not None and ended >= event['event_close_ms'] + CONFIRMATION_WINDOW_MS
                if qualifies and not previous_retest and (event is None or expired):
                    event = last_event = _confirmation_event(plan, result, ended)
                    reset = False
                previous_retest = qualifies
                continue
            if (i >= 2 and i-1 >= touch_index
                    and float(active[i-1][2]) > max(float(active[i-2][2]), float(bar[2]))):
                candidate_pivot = float(active[i-1][2])
                if retained is None or ended <= retained['confirmed_at_ms']:
                    pivot = candidate_pivot
                    result.update(confirmed_pivot=pivot, pivot_bar_close_ms=int(active[i-1][6]),
                                  pivot_confirmed_at_ms=ended, trigger_price=pivot,
                                  progress_stage='waiting_breakout')
                if retained is not None and ended == retained['confirmed_at_ms']:
                    retained_seen = (candidate_pivot == retained['price']
                                     and int(active[i-1][6]) == retained['pivot_bar_close_ms'])
            if pivot is not None and close > pivot:
                broken = pivot
                result.update(trigger_price=pivot, breakout_bar_close_ms=ended,
                              progress_stage='waiting_retest', reason='WAIT_RETEST_AFTER_PIVOT_BREAK')
        if not retained_seen:
            return dict(result, ready=False, reason='ROLLOVER_PIVOT_UNVERIFIED')

    if last_event is not None:
        event_ms = last_event['event_close_ms']
        result.update(confirmation_event=last_event, confirmation_event_close_ms=event_ms,
                      confirmation_expires_ms=event_ms + CONFIRMATION_WINDOW_MS,
                      confirmation_id=last_event['event_id'])
        if mode == 'PULLBACK':
            result['retest_bar_close_ms'] = event_ms
        if event is None or reset:
            return dict(result, reason='TIMING_CONFIRMATION_RESET', progress_stage='confirmation_reset')
        if (now_ms >= event_ms + CONFIRMATION_WINDOW_MS
                or result['validation_bar_close_ms'] - event_ms >= CONFIRMATION_WINDOW_MS):
            return dict(result, reason='TIMING_CONFIRMATION_EXPIRED', progress_stage='confirmation_expired')
        return dict(result, ready=True, progress_stage='confirmed',
                    reason='BOX_BREAKOUT_VOLUME_CONFIRMED' if mode == 'BREAKOUT' else 'PULLBACK_RETEST_CONFIRMED')
    return result


def notify_changes(directory: Path, payload: Mapping[str, Any]) -> None:
    """Notify the first check and meaningful changes to a timing plan."""
    from pipeline_utils import exclusive_lock
    # Let the monitor distinguish contention from a successful delivery.
    with exclusive_lock(directory / '.timing_notifications.lock'):
        _notify_changes(directory, payload)


def notification_verdict(row: Mapping[str, Any], *, observed_at=None,
                         source_matches: bool = False) -> tuple[str, str]:
    """A clear verdict, with positive wording gated by current execution evidence."""
    _, title, reason = _notification_decision(row, observed_at=observed_at, source_matches=source_matches)
    return title, reason


def _notification_decision(row: Mapping[str, Any], *, observed_at,
                           source_matches: bool) -> tuple[str, str, str]:
    """Stable delivery code and the exact verdict shown to the reader."""
    from datetime import datetime, timezone
    from strategy_diagnostics import _entry_screening_status
    now = observed_at or datetime.now(timezone.utc)
    category, code, reason = _entry_screening_status(row, same_run=source_matches, now=now)
    if category == 'observing':
        return 'OBSERVING', '🔎 結論：僅觀察，本輪沒有進場計畫', reason
    if row.get('status') in {'EXPIRED', 'REJECTED'} or code in {'EXPIRED', 'TERMINAL_PLAN'}:
        return 'CANCELLED', '⛔ 結論：本輪計畫取消', reason if code != 'SOURCE_MISMATCH' else '計畫已失效或到期。'
    if row.get('status') == 'ENTERED' or code == 'ALREADY_CONFIRMED':
        return 'ENTERED', '⛔ 結論：本輪已確認，不是新的進場訊號', '本輪訊號已處理，不重複判作新機會。'
    if category == 'ready':
        timing = row.get('timing_trigger') or {}
        fill = number(row.get('simulated_entry_price'))
        low, high = number(row.get('entry_zone_low')), number(row.get('entry_zone_high'))
        if row.get('timing_plan') and timing.get('ready') is not True:
            reason = '突破／回測確認尚未通過。'
        elif fill is None or low is None or high is None or not low <= fill <= high:
            reason = '實際成交估價未通過計畫區間檢查。'
        else:
            return 'READY', '✅ 結論：符合進場條件（檢查當下）', '價位、15m 確認及現行風控均已通過。'
    if code == 'WAIT_PULLBACK_PIVOT_BREAK' and number((row.get('timing_trigger') or {}).get('trigger_price')) is None:
        reason = '局部高點尚未形成，突破與回測尚未完成。'
    # A confirmed pattern can remain true after price has left the locked zone.
    # Describe the entry blocker without overriding missing data or risk blocks.
    plan = row.get('timing_plan') or {}
    zone_defined = plan.get('zone_policy') != 'confirmed_pivot_retest' or row.get('entry_zone_revision')
    if category == 'waiting' and zone_defined:
        from telegram_delivery import display_price
        low, high = number(row.get('entry_zone_low')), number(row.get('entry_zone_high'))
        for field, name in (('reference_ask', 'Ask'), ('simulated_entry_price', '成交估價')):
            price = number(row.get(field))
            if price is not None and low is not None and high is not None:
                if price > high:
                    return ('ABOVE_ZONE', '🟠 結論：目前價位不符合，等待回到區間',
                            f'{name} {display_price(price)} 高於進場上限 {display_price(high)}；本次不可沿用先前的符合通知進場。')
                if price < low:
                    return ('BELOW_ZONE', '⏳ 結論：目前價位不符合，等待重新確認',
                            f'{name} {display_price(price)} 低於進場下限 {display_price(low)}；價格較低不代表條件已通過。')
    if category == 'waiting':
        if code == 'WAIT_PULLBACK_PIVOT_BREAK':
            from telegram_delivery import display_price
            pivot = number((row.get('timing_trigger') or {}).get('trigger_price'))
            if pivot is None:
                return 'WAIT', '⏳ 結論：等待局部高點形成', reason
            return 'WAIT', f'⏳ 結論：等待收盤突破局部高點 {display_price(pivot)}', reason
        stage = {
            'WAIT_FRESH_15M': '等待新的 15 分鐘收盤',
            'WAIT_PULLBACK_ZONE': '等待首次回踩觀察區',
            'WAIT_RETEST_AFTER_PIVOT_BREAK': '已突破，等待回測確認',
            'WAIT_BOX_BREAKOUT': '等待箱頂放量突破',
        }.get(code)
        if stage:
            return 'WAIT', '⏳ 結論：' + stage, reason
    return 'WAIT', '⏳ 結論：等待，尚未符合進場條件', reason


def format_timing_notification(row: Mapping[str, Any], *, reminder: bool = False,
                               observed_at=None, source_matches: bool = False) -> str:
    """Readable plan facts for manual review, without upgrading trigger readiness."""
    decision = _notification_decision(row, observed_at=observed_at, source_matches=source_matches)
    return _format_timing_decision(row, decision, reminder=reminder)


def _format_timing_decision(row: Mapping[str, Any], decision: tuple[str, str, str], *,
                            reminder: bool) -> str:
    import html
    from telegram_delivery import display_price, local_time
    timing = row.get('timing_trigger') or {}
    reason = timing.get('reason')
    status = row.get('status')
    verdict_code, verdict, verdict_reason = decision
    labels = {
        'WAIT_PREPARATION': '型態未就緒', 'WAIT_FRESH_15M': '等待更新行情',
        'MISSING_15M_BAR': '行情資料不完整', 'WAIT_BOX_BREAKOUT': '等待放量突破',
        'WAIT_PULLBACK_ZONE': '等待回到區間',
        'WAIT_PULLBACK_PIVOT_BREAK': '等待突破局部高點',
        'WAIT_RETEST_AFTER_PIVOT_BREAK': '已突破，等待回測確認',
        'PULLBACK_RETEST_CONFIRMED': '回測已確認，尚待其他條件',
        'BOX_BREAKOUT_VOLUME_CONFIRMED': '突破已確認，尚待其他條件',
    }
    label = {'READY': '本次進場檢查通過，下單前仍須即時核對', 'REJECTED': '本輪計畫已失效',
             'EXPIRED': '本輪計畫已到期', 'ENTERED': '本輪訊號已確認'}.get(
                 status, labels.get(reason, '等待條件確認'))
    missing_pivot = reason == 'WAIT_PULLBACK_PIVOT_BREAK' and number(timing.get('trigger_price')) is None
    if status == 'PENDING' and missing_pivot:
        label = '已回到區間，等待局部高點形成'
    ask, high = number(row.get('reference_ask')), number(row.get('entry_zone_high'))
    zone_defined = not ((row.get('timing_plan') or {}).get('zone_policy') == 'confirmed_pivot_retest'
                        and not row.get('entry_zone_revision'))
    above_zone = bool(status == 'PENDING' and row.get('last_checked_utc')
                      and zone_defined and ask is not None and high is not None and high > 0 and ask > high)
    if above_zone:
        label = ('回測成立，但超出計畫價位' if timing.get('ready') is True
                 and reason == 'PULLBACK_RETEST_CONFIRMED' else '價格高於計畫區間，尚不符合進場')
    if not row.get('last_checked_utc'):
        label = '尚待首次檢查'
    elif status == 'READY' and verdict_code != 'READY':
        label = '確認資料或風控尚未通過重新核對'
    escape = lambda value: html.escape(str(value))
    lines = [f"<b>{escape(row['symbol'])}｜{escape(verdict)}</b>",
             f"15m {'持續追蹤' if reminder else '狀態更新'}",
             '用途：檢查新進場資格，不是持倉出場通知。',
             '原因：' + escape(verdict_reason),
             f'目前階段：{escape(label)}',
             '檢查時間：' + escape(local_time(row.get('last_checked_utc'))) + ' 台北', '']
    lines.append('判斷：' + escape(REASON_LABELS.get(reason, '等待監控確認')))
    if missing_pivot:
        lines[-1] = '判斷：已觀察到回踩區間，但局部高點尚未確認，目前沒有明確突破價。'
    if above_zone:
        lines.append(f'價位差距：Ask 高於區間上緣 {(ask / high - 1) * 100:.2f}%')
    if reason == 'STRUCTURE_INVALIDATED':
        lines[-1] = '判斷：計畫啟動後，已收盤 15m K 棒最低價曾觸及／跌破失效價。'
    lines.extend([
        '觀察 Ask：<code>' + display_price(row.get('reference_ask')) + '</code>',
        ('回測進場區間' if row.get('entry_zone_revision') else
         '首次回踩觀察區（尚未建立進場區）' if (row.get('timing_plan') or {}).get('zone_policy') == 'confirmed_pivot_retest'
         else '計畫區間') + '：<code>' + display_price(row.get('entry_zone_low')) + '–' + display_price(row.get('entry_zone_high')) + '</code>',
        '結構失效／計畫停損：<code>' + display_price(row.get('initial_stop')) + '</code>',
    ])
    revision = row.get('entry_zone_revision')
    if revision:
        from datetime import datetime, timezone
        formed = datetime.fromtimestamp(revision['breakout_bar_close_ms']/1000, timezone.utc).isoformat()
        lines.append('區間依據：' + escape(local_time(formed)) + ' 台北的 15m 突破收盤；價位已鎖定，停損沿用原計畫。')
    if number(timing.get('trigger_price')) is not None:
        lines.append('觸發／回測參考：<code>' + display_price(timing['trigger_price']) + '</code>')
    if row.get('confirmation_bar_close_utc'):
        lines.append('最近 15m 收盤棒：' + escape(local_time(row['confirmation_bar_close_utc'])) + ' 台北')
    if (row.get('timing_plan') or {}).get('timing_version') == CURRENT_ENTRY_PLAN_VERSION and timing.get('confirmation_event_close_ms'):
        from datetime import datetime, timezone
        event_time = datetime.fromtimestamp(timing['confirmation_event_close_ms']/1000, timezone.utc).isoformat()
        deadline = datetime.fromtimestamp(timing['confirmation_expires_ms']/1000, timezone.utc).isoformat()
        lines.append('型態首次確認：' + escape(local_time(event_time)) + ' 台北；本次確認最晚至 '
                     + escape(local_time(deadline)) + ' 台北，仍須符合最新收盤與原價位風控。')
    lines.append('計畫有效至：' + escape(local_time(row.get('expires_utc'))) + ' 台北')
    from strategy_policy import policy_notification_lines, row_strategy_version
    recorded_version = row_strategy_version(row)
    if recorded_version:
        lines.append('計畫版本：V' + escape(recorded_version) + '（依建立時規則）')
    lines.extend(policy_notification_lines(row, ready=verdict_code == 'READY'))
    if status in {'REJECTED', 'EXPIRED'}:
        next_step = '本輪停止等待進場，等待新的 4H 計畫。'
    elif status == 'READY':
        next_step = '人工核對即時價格、資料時效與風控；本通知不代表下單或成交。'
    else:
        next_step = timing_next_steps(row)
    if above_zone:
        price_step = '原計畫不接受目前價位；回到區間後仍需重新核對確認與風控。'
        next_step = price_step if timing.get('ready') is True else price_step + '\n' + next_step
        trigger_price = number(timing.get('trigger_price'))
        if trigger_price is not None and trigger_price > high:
            lines.append('規則差異：新的觸發／回測參考高於原進場上限，型態成立不代表原計畫可進場。')
    from strategy_diagnostics import _BLOCK_REASONS, _WAIT_REASONS
    condition = _BLOCK_REASONS.get(row.get('entry_status')) or _WAIT_REASONS.get(row.get('entry_status'))
    if row.get('entry_status') == 'waiting_timing_trigger':
        condition = None  # The mode-specific steps below explain the blocker.
    if condition:
        lines.append('其他條件：' + escape(condition))
    lines.extend(['', '<b>接下來怎麼判讀</b>\n' + next_step,
                  '未進場：以同一計畫最新檢查為準；符合狀態不保證持續至計畫到期。',
                  '已進場：本通知不是平倉或加碼指令，須另依實際持倉與出場計畫判斷。',
                  '僅供研究及人工判讀；價格為檢查當下快照。'])
    return '\n'.join(lines)


def timing_next_steps(row: Mapping[str, Any]) -> str:
    """Explain the existing closed-bar rules without creating entry permission."""
    from telegram_delivery import display_price, local_time
    import html
    timing = row.get('timing_trigger') or {}
    plan = row.get('timing_plan') or {}
    revised_plan = plan.get('timing_version') in REVISED_PLAN_VERSIONS
    reason = timing.get('reason')
    pivot = number(timing.get('trigger_price'))
    atr = number(plan.get('atr14'))
    low, high = (display_price(row.get(key)) for key in ('entry_zone_low', 'entry_zone_high'))
    stop = display_price(row.get('initial_stop'))
    steps = []
    if reason == 'WAIT_PULLBACK_ZONE':
        steps.append(f'先等一根計畫啟動後的已收盤 15m K 棒，其高低價範圍與 {low}–{high} 有交集。')
    if reason in {'WAIT_PULLBACK_ZONE', 'WAIT_PULLBACK_PIVOT_BREAK'}:
        if pivot is None:
            steps.extend([
                '突破價尚未確認。先看計畫啟動後的連續 3 根已收盤 15m K 棒：中間那根的最高價須高於左右兩根，且中間那根不能早於首次回踩區間的 K 棒。',
                '條件成立後，系統會列出該最高價；再等 15m 收盤價高於它，盤中短暫越過不算。',
                '突破後還要等後續另一根 15m K 棒回測並收在參考價或以上；系統會在通知列出數值。',
            ])
        else:
            steps.append(f'等 15m 收盤價高於局部高點 {display_price(pivot)}；盤中短暫越過不算。')
    if reason == 'WAIT_RETEST_AFTER_PIVOT_BREAK' or (
            reason == 'WAIT_PULLBACK_PIVOT_BREAK' and pivot is not None):
        if pivot is not None and atr is not None and atr > 0:
            ceiling = pivot + RETEST_ATR_FRACTION * atr
            steps.append(f'突破後的另一根 15m K 棒：最低價須 ≤ {display_price(ceiling)}，收盤價須 ≥ {display_price(pivot)}，且整個計畫期間未觸及失效價。')
            steps.append('突破收盤後，系統會以參考高點至高點＋0.15 ATR 鎖定回測進場區；還要等後續回測收盤與風控通過。'
                         if revised_plan else '這是回測容許範圍，不是新的進場區間；只碰到價位但尚未收盤不算確認。')
        else:
            steps.append('回測參考價或容許幅度資料不足，待系統更新後才可核對。')
    if reason == 'WAIT_BOX_BREAKOUT':
        box = pivot if pivot is not None else number(plan.get('box_top'))
        if box is None:
            steps.append('箱頂價格尚無資料，等待更新後再判斷突破。')
        else:
            steps.append(f'等前一根 15m 收盤價 ≤ {display_price(box)}、最新一根收盤價 > {display_price(box)}，且最新一根成交量 ≥ 前 20 根平均量的 1.5 倍。')
    if reason == 'WAIT_PREPARATION':
        steps.append('4H 型態準備條件尚未通過，先等新一輪資料更新；目前不把價格碰線當成訊號。')
    if reason in {'WAIT_FRESH_15M', 'MISSING_15M_BAR', 'INCOMPLETE_TIMING_HISTORY'}:
        steps.append('先補齊連續且最新的已收盤 15m K 棒；資料不足期間不判定突破或回測完成。')
    if reason in {'PULLBACK_RETEST_CONFIRMED', 'BOX_BREAKOUT_VOLUME_CONFIRMED'}:
        steps.append('先核對這次確認是否仍有效，再檢查目前成交估價與風控；型態完成不等於全部進場條件通過。')
    if plan.get('timing_version') == CURRENT_ENTRY_PLAN_VERSION:
        steps.append('每次型態確認最多保留 4 根 15m 棒、未滿 60 分鐘；後續收盤須維持參考價以上，進場區與原停損不移動。')
        if reason in {'TIMING_CONFIRMATION_EXPIRED', 'TIMING_CONFIRMATION_RESET'}:
            steps.append('本次確認已失效，須等待新的合格放量穿越或不同次回測；連續停留在回測區不延長舊確認。')
    if not steps:
        steps.append('先等待監控補齊具體觸發判斷，再核對價位與風控。')
    if revised_plan and plan.get('entry_mode') == 'PULLBACK' and not row.get('entry_zone_revision'):
        steps.append('目前列出的是首次回踩觀察區；突破收盤確認後才會建立並通知回測進場區，尚不可用觀察區判定買入。')
    else:
        steps.append(f'確認後，實際成交估價仍須在 {low}–{high}，並通過滑價、數量及風控檢查。Ask 在區間內本身不代表通過。')
    steps.append(f'計畫啟動後的已收盤 15m K 棒最低價若 ≤ {stop}，本輪失效；有效至 {local_time(row.get("expires_utc"))} 台北。')
    return '\n'.join(f'{index}. {html.escape(step)}' for index, step in enumerate(steps, 1))


def _same_notification_state(old, current, *, awaiting_retest_zone: bool) -> bool:
    if not isinstance(old, list) or not 2 <= len(old) <= len(current):
        return False
    if old[:2] != current[:2]:
        return False
    if len(old) >= 3 and old[2] != current[2]:
        # Before the pivot locks a tradable zone, crossing the observation
        # zone can alternate these internal labels without changing the plan.
        ordinary_waits = {'waiting_timing_trigger', 'wait_entry_zone',
                          'waiting_entry_zone', 'waiting_pullback', 'wait_15m_confirmation',
                          'waiting_15m_confirmation'}
        if not (awaiting_retest_zone and current[0] == 'PENDING'
                and old[2] in ordinary_waits and current[2] in ordinary_waits):
            return False
    # Legacy records predate the pivot and revision fields. An actual new
    # level still warrants a notification when upgrading one of those records.
    padded = old + [None] * (len(current) - len(old))
    return padded[3:] == current[3:]


def _notify_changes(directory: Path, payload: Mapping[str, Any]) -> None:
    import json
    from datetime import datetime, timezone
    from pipeline_utils import atomic_write_json
    from telegram_delivery import TelegramClient, read_config
    path = directory / 'timing_notification_state.json'
    previous = json.loads(path.read_text()) if path.exists() else {}
    client = None
    send_failure = None
    # Check time-sensitive quotes before non-urgent updates. A slow send
    # must not lend its timestamp to the next candidate.
    for row in sorted(payload.get('candidates', []), key=lambda item: item.get('status') != 'READY'):
        if not row.get('timing_plan') or not row.get('last_checked_utc'):
            continue
        key = row['plan_id']
        timing = row.get('timing_trigger') or {}
        current = [row['status'], timing.get('reason'), row.get('entry_status'),
                   number(timing.get('trigger_price'))]
        if (row.get('timing_plan') or {}).get('timing_version') in REVISED_PLAN_VERSIONS:
            current.append((row.get('entry_zone_revision') or {}).get('revision_id'))
        old = previous.get(key)
        old_state = old.get('state') if isinstance(old, dict) else old
        awaiting_zone = (row['timing_plan'].get('zone_policy') == 'confirmed_pivot_retest'
                         and not row.get('entry_zone_revision'))
        state_changed = not _same_notification_state(old_state, current, awaiting_retest_zone=awaiting_zone)
        last_sent = old.get('sent_at') if isinstance(old, dict) else None
        old_code = old.get('verdict_code') if isinstance(old, dict) else None
        source_matches = bool(payload.get('execution_id') and payload.get('signal_bar_close_utc')
                              and row.get('signal_bar_close_utc') == payload['signal_bar_close_utc'])
        now = datetime.now(timezone.utc)
        decision = _notification_decision(row, observed_at=now, source_matches=source_matches)
        # A legacy READY receipt cannot establish that a fresh, positive
        # verdict was actually delivered. Reconfirm it once on a fresh quote.
        changed = state_changed or (old_code != decision[0] if old_code else decision[0] == 'READY')
        if not changed:
            if old_state != current or not old_code:
                previous[key] = {'state': current, 'verdict_code': decision[0],
                                 'sent_at': last_sent or now.isoformat()}
                atomic_write_json(path, previous)
            continue
        if client is None:
            config = read_config(directory.parent / '.telegram_config.json')
            client = TelegramClient(config['bot_token'])
        # A new scan or a more recent watcher may have replaced this payload
        # while we were waiting for Telegram. Never replay an old snapshot.
        live_path = directory / 'pending_execution.json'
        if payload.get('checked_utc') and live_path.exists():
            live = json.loads(live_path.read_text())
            if any(live.get(k) != payload.get(k) for k in ('execution_id', 'checked_utc', 'signal_bar_close_utc')):
                break
        now = datetime.now(timezone.utc)
        decision = _notification_decision(row, observed_at=now, source_matches=source_matches)
        if not state_changed and (decision[0] == old_code or (not old_code and decision[0] != 'READY')):
            continue
        try:
            client.send_html(config['chat_id'], _format_timing_decision(row, decision, reminder=False))
        except Exception as exc:
            # Keep the old receipt. Retry with new evidence via the monitor.
            send_failure = exc
            continue
        previous[key] = {'state': current, 'verdict_code': decision[0],
                         'sent_at': datetime.now(timezone.utc).isoformat()}
        atomic_write_json(path, previous)
    if send_failure is not None:
        raise send_failure


def make_plan(row: Mapping[str, Any], start_ms: int, *, timing_version: str = TIMING_VERSION) -> dict[str, Any]:
    atr, ema = number(row.get('atr14')), number(row.get('ema20'))
    stop = number(row.get('initial_stop')) or number(row.get('support_20'))
    low = number(row.get('entry_zone_low')) or (ema-.25*atr if ema and atr else None)
    high = number(row.get('entry_zone_high')) or (ema+.25*atr if ema and atr else None)
    valid = bool(atr and atr > 0 and low and high and stop and 0 < stop < low <= high)
    plan = {'timing_version': timing_version, 'timing_start_ms': start_ms, 'atr14': atr,
            'entry_zone_low': low, 'entry_zone_high': high, 'initial_stop': stop,
            'box_top': number(row.get('prior_high_20')),
            'prepared_pullback': valid and row.get('four_hour_uptrend') is True and (number(row.get('ema20_slope_atr')) or 0) > 0,
            'prepared_breakout': valid and bool(row.get('prior_high_20'))
            and 0 < (number(row.get('vcp_contraction_ratio')) or 2) < 1
            and 0 < (number(row.get('volume_dryup_ratio')) or 2) < 1}
    if timing_version in REVISED_PLAN_VERSIONS:
        tick = number(row.get('futures_tick_size'))
        # Strength's volume_breakout has already broken out on 4H. Only the
        # explicitly prepared pre-breakout watch uses the compression trigger.
        breakout = row.get('signal_origin') == 'pre_breakout' and row.get('trade_setup') == 'volume_breakout'
        desired = 'BREAKOUT' if breakout else 'PULLBACK'
        prepared = bool(tick and tick > 0 and plan['prepared_' + desired.lower()])
        plan.update(entry_mode=desired if prepared else 'OBSERVE',
                    requested_mode=desired, futures_tick_size=tick,
                    setup_route='compression_breakout' if breakout else
                    'post_breakout_pullback' if row.get('trade_setup') == 'volume_breakout' else 'support_pullback',
                    zone_policy='fixed_breakout_zone' if breakout else 'confirmed_pivot_retest',
                    preparation_reason='PREPARED' if prepared else
                    'PRICE_TICK_MISSING' if not tick or tick <= 0 else 'MODE_NOT_PREPARED')
    return plan


def retest_zone(plan: Mapping[str, Any], timing: Mapping[str, Any]) -> dict[str, Any] | None:
    import strategy_core
    if strategy_core.backend() == 'python' or not strategy_core.native_decimal_context():
        return _retest_zone_python(plan, timing)
    decimal_text = {name: str(number(value)) for name, value in (
        ('pivot', timing.get('trigger_price')), ('atr', plan.get('atr14')),
        ('tick', plan.get('futures_tick_size')))}
    decimal_text['fraction'] = str(RETEST_ATR_FRACTION)
    try:
        return strategy_core.call('retest_zone', plan=plan, timing=timing, decimal_text=decimal_text)
    except ValueError as error:
        if str(error) != 'DECIMAL_RANGE_UNSUPPORTED':
            raise
        return _retest_zone_python(plan, timing)


def _retest_zone_python(plan: Mapping[str, Any], timing: Mapping[str, Any]) -> dict[str, Any] | None:
    """A zone from an already closed breakout, never from the current quote."""
    if plan.get('timing_version') not in REVISED_PLAN_VERSIONS or plan.get('entry_mode') != 'PULLBACK':
        return None
    broken_at = timing.get('breakout_bar_close_ms')
    if broken_at is None:
        return None
    from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
    pivot, atr, tick = (number(x) for x in (timing.get('trigger_price'), plan.get('atr14'), plan.get('futures_tick_size')))
    if (any(x is None or x <= 0 for x in (pivot, atr, tick))
            or int(broken_at) < int(plan['timing_start_ms'])):
        raise ValueError('INVALID_RETEST_ZONE_INPUTS')
    increment = Decimal(str(tick))
    lower = Decimal(str(pivot))
    upper = lower + Decimal(str(RETEST_ATR_FRACTION)) * Decimal(str(atr))
    low = float((lower / increment).to_integral_value(rounding=ROUND_CEILING) * increment)
    high = float((upper / increment).to_integral_value(rounding=ROUND_FLOOR) * increment)
    if not 0 < float(plan['initial_stop']) < low <= high:
        raise ValueError('INVALID_RETEST_ZONE_ORDERING')
    return dict(version='pivot-retest-zone-v1', breakout_bar_close_ms=int(broken_at),
                trigger_price=pivot, entry_zone_low=low, entry_zone_high=high,
                initial_stop=float(plan['initial_stop']))


def zone_revision(plan_id: str, zone: Mapping[str, Any]) -> dict[str, Any]:
    from pipeline_utils import canonical_sha256
    revision = dict(zone, parent_plan_id=plan_id)
    return dict(revision, revision_id=canonical_sha256(revision))


def validate_timing_entry(row: Mapping[str, Any], now_ms: int, *, candles=None) -> None:
    """Require an auditable v2 zone as well as the existing execution gates."""
    plan = row.get('timing_plan') or {}
    if plan.get('timing_version') not in REVISED_PLAN_VERSIONS:
        return
    timing = row.get('timing_trigger') or {}
    mode = plan.get('entry_mode')
    if (mode not in {'PULLBACK', 'BREAKOUT'} or not plan.get('prepared_' + mode.lower())
            or timing.get('version') != plan.get('timing_version') or timing.get('mode') != mode
            or (row.get('lifecycle') or {}).get('entry_mode') != mode or timing.get('ready') is not True):
        raise ValueError('TIMING_EVIDENCE_INCOMPLETE')
    if row.get('initial_stop') != plan.get('initial_stop'):
        raise ValueError('ORIGINAL_STOP_CHANGED')
    if plan.get('timing_version') == CURRENT_ENTRY_PLAN_VERSION:
        _validate_v3_confirmation(row, now_ms, candles=candles)
    low, high = plan['entry_zone_low'], plan['entry_zone_high']
    if mode == 'PULLBACK':
        from pipeline_utils import parse_utc
        zone = retest_zone(plan, timing)
        if zone is None:
            raise ValueError('RETEST_ZONE_MISSING')
        expected = zone_revision(str(row['plan_id']), zone)
        saved = row.get('entry_zone_revision') or {}
        if any(saved.get(k) != value for k, value in expected.items()):
            raise ValueError('RETEST_ZONE_MISMATCH')
        known_at = parse_utc(saved['first_observed_utc']).timestamp() * 1000
        confirmed = int(parse_utc(row['confirmation_bar_close_utc']).timestamp() * 1000)
        if not zone['breakout_bar_close_ms'] < known_at <= now_ms + 1:
            raise ValueError('RETEST_ZONE_CLOCK_INVALID')
        event_close = timing.get('retest_bar_close_ms', 0)
        valid_clock = (zone['breakout_bar_close_ms'] < event_close <= confirmed < now_ms
                       if plan.get('timing_version') == CURRENT_ENTRY_PLAN_VERSION else
                       zone['breakout_bar_close_ms'] < event_close == confirmed < now_ms)
        if not valid_clock:
            raise ValueError('RETEST_CONFIRMATION_CLOCK_INVALID')
        low, high = zone['entry_zone_low'], zone['entry_zone_high']
    state = row.get('lifecycle') or {}
    if any(owner.get('entry_zone_low') != low or owner.get('entry_zone_high') != high for owner in (row, state)):
        raise ValueError('EXECUTION_ZONE_MISMATCH')


def _validate_v3_confirmation(row, now_ms, *, candles=None):
    from pipeline_utils import canonical_sha256, parse_utc
    plan, timing = row['timing_plan'], row['timing_trigger']
    mode = plan['entry_mode']
    event = timing.get('confirmation_event')
    if not isinstance(event, Mapping):
        raise ValueError('TIMING_EVENT_MISSING')
    fields = {key: value for key, value in event.items() if key != 'event_id'}
    if (event.get('event_id') != canonical_sha256(fields)
            or event.get('plan_anchor') != _plan_anchor(plan)
            or event.get('version') != CURRENT_ENTRY_PLAN_VERSION
            or event.get('mode') != mode or timing.get('confirmation_id') != event.get('event_id')):
        raise ValueError('TIMING_EVENT_ANCHOR_MISMATCH')
    try:
        event_close = event['event_close_ms']
        validation = timing['validation_bar_close_ms']
        breakout = timing['breakout_bar_close_ms']
        expires = timing['confirmation_expires_ms']
        confirmed = int(parse_utc(row['confirmation_bar_close_utc']).timestamp() * 1000)
        clocks = (event_close, validation, breakout, expires)
        if any(not isinstance(value, int) or isinstance(value, bool) for value in clocks):
            raise ValueError('TIMING_EVENT_CLOCK_INVALID')
        if (not int(plan['timing_start_ms']) <= breakout <= event_close <= validation == confirmed < now_ms
                or event_close % BAR_MS != BAR_MS - 1 or validation % BAR_MS != BAR_MS - 1
                or now_ms - validation > BAR_MS or expires != event_close + CONFIRMATION_WINDOW_MS
                or now_ms >= expires or validation - event_close >= CONFIRMATION_WINDOW_MS):
            raise ValueError('TIMING_EVENT_CLOCK_INVALID')
        if row.get('signal_bar_close_utc') and validation <= int(parse_utc(row['signal_bar_close_utc']).timestamp() * 1000):
            raise ValueError('TIMING_VALIDATION_BEFORE_SIGNAL')
        level = number(timing['trigger_price'])
        latest = number(timing['latest_validation_close'])
        if (level is None or latest is None or latest < level
                or event['trigger_price'] != level or event['breakout_bar_close_ms'] != breakout
                or timing['confirmation_event_close_ms'] != event_close
                or timing.get('progress_stage') != 'confirmed'):
            raise ValueError('TIMING_EVENT_FIELDS_MISMATCH')
        if mode == 'BREAKOUT':
            if breakout != event_close or level != plan['box_top']:
                raise ValueError('TIMING_EVENT_FIELDS_MISMATCH')
        else:
            keys = ('touch_bar_close_ms', 'pivot_bar_close_ms', 'pivot_confirmed_at_ms', 'confirmed_pivot')
            if any(timing.get(key) != event.get(key) for key in keys):
                raise ValueError('TIMING_EVENT_FIELDS_MISMATCH')
            if (not int(plan['timing_start_ms']) <= event['touch_bar_close_ms'] <= event['pivot_bar_close_ms']
                    < event['pivot_confirmed_at_ms'] < breakout < event_close
                    or event['pivot_confirmed_at_ms'] - event['pivot_bar_close_ms'] != BAR_MS
                    or event['confirmed_pivot'] != level or timing.get('retest_bar_close_ms') != event_close):
                raise ValueError('TIMING_EVENT_CLOCK_INVALID')
    except (KeyError, TypeError, OverflowError) as exc:
        raise ValueError('TIMING_EVENT_FIELDS_MISSING') from exc
    if candles is not None:
        expected = _trigger_v3(plan, candles, now_ms, mode)
        keys = ('ready', 'reason', 'trigger_price', 'progress_stage', 'confirmed_pivot',
                'touch_bar_close_ms', 'pivot_bar_close_ms', 'pivot_confirmed_at_ms',
                'breakout_bar_close_ms', 'retest_bar_close_ms', 'confirmation_event',
                'confirmation_id', 'confirmation_event_close_ms', 'confirmation_expires_ms',
                'validation_bar_close_ms', 'latest_validation_close')
        if any(timing.get(key) != expected.get(key) for key in keys):
            raise ValueError('TIMING_REPLAY_MISMATCH')
