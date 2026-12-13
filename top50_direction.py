"""Read-only Top50 directional watches on closed USD-M candles and contract-count OI."""
from __future__ import annotations

import math
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Mapping

BAR_MS = 15 * 60 * 1000
FOUR_HOURS_MS = 16 * BAR_MS
SCHEMA_VERSION = 1
DIRECTIONS = ("LONG_WATCH", "SHORT_WATCH", "NEUTRAL")
INPUT_FIELDS = ("price_change_4h_pct", "price_change_24h_pct",
                "oi_contract_change_4h_pct", "oi_contract_change_24h_pct",
                "high_4h", "low_4h")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _number(value):
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if not isinstance(value, bool) and math.isfinite(parsed) else None


def _time(value):
    if not isinstance(value, str):
        raise ValueError("missing UTC timestamp")
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("UTC offset required")
    return result.astimezone(timezone.utc)


def _iso(time):
    return time.isoformat().replace("+00:00", "Z")


def _ms_ceiling(time):
    delta = time - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000 + (delta.microseconds + 999) // 1000


def _same_time(stamp, when):
    try:
        return _time(stamp) == when
    except (ValueError, TypeError, OverflowError):
        return False


def _direction_allowed(direction, regime):
    return (direction in {"LONG_WATCH", "SHORT_WATCH"}
            and regime in {"caution", "risk_on", "crash"}
            and (direction != "LONG_WATCH" or regime != "crash"))


def directional_levels(plan, *, entry=None, stop=None):
    """Return gross price references for a 4h scenario or a confirmed 15m retest."""
    direction = plan.get("direction")
    if plan.get("confirmation_allowed") is not True or not _direction_allowed(direction, plan.get("regime")):
        return None
    if entry is None and stop is None:
        entry, stop = plan.get("trigger_price"), plan.get("invalidation_price")
        basis = "4h_scenario"
    else:
        basis = "15m_retest"
    entry, stop = _number(entry), _number(stop)
    if entry is None or stop is None or min(entry, stop) <= 0:
        return None
    if (entry <= stop if direction == "LONG_WATCH" else entry >= stop):
        return None
    # Compare price boundaries in decimal units so a candle exactly at 1R counts as a touch.
    e, s = Decimal(str(entry)), Decimal(str(stop))
    signed_risk = e - s
    tp1 = _number(e + signed_risk)
    tp2 = _number(e + 2 * signed_risk)
    distance_pct = _number(abs(signed_risk) / e * 100)
    if tp1 is None or tp1 <= 0 or tp1 == entry or distance_pct is None:
        return None
    if tp2 is not None and (tp2 <= 0 or tp2 == tp1):
        tp2 = None
    return {"basis": basis, "entry_price": entry, "stop_price": stop, "tp1_price": tp1,
            "tp2_price": tp2, "stop_distance_pct": distance_pct}


def _plan(base, row, derivative, bar, btc_return):
    data = derivative.get("direction_inputs") or {}
    m = {field: _number(data.get(field)) for field in INPUT_FIELDS}
    for field in ("spread_bps", "funding_24h_bps", "basis_rate_bps", "last_funding_rate_bps"):
        m[field] = _number(derivative.get(field))
    m["btc_spot_return_24h_pct"] = btc_return
    m["spot_return_24h_pct"] = _number(row.get("return_24h_pct"))
    adl = str(derivative.get("adl_risk") or "").upper()
    m["adl_risk"] = adl
    plan = dict(base, symbol=row["symbol"], rank=row["strength_rank"], direction="NEUTRAL",
                trigger_price=None, invalidation_price=None, confirmation_allowed=False, metrics=m)
    blocks = []
    if (not _same_time(data.get("as_of_bar_close_utc"), bar)
            or not _same_time(derivative.get("signal_bar_close_utc", _iso(bar)), bar)
            or not _same_time(row.get("signal_bar_close_utc", _iso(bar)), bar)):
        blocks.append("BAR_MISMATCH")
    if derivative.get("data_complete") is not True or any(v is None for v in m.values()):
        blocks.append("INCOMPLETE_INPUTS")
    if row.get("liquidity_pass") is not True or derivative.get("target_depth_sufficient") is not True:
        blocks.append("LIQUIDITY_OR_DEPTH")
    if adl not in {"LOW", "MIDDLE", "HIGH"}:
        blocks.append("ADL_EXTREME_OR_UNKNOWN")
    if row.get("short_squeeze_risk") is not False:
        blocks.append("SQUEEZE_RISK_OR_UNKNOWN")
    if blocks:
        return dict(plan, reasons=blocks)

    if not 0 < m["low_4h"] < m["high_4h"]:
        blocks.append("INVALID_FUTURES_RANGE")
    if not 0 <= m["spread_bps"] <= 20:
        blocks.append("SPREAD_LIMIT")
    if abs(m["funding_24h_bps"]) > 20 or abs(m["last_funding_rate_bps"]) > 10:
        blocks.append("EXTREME_FUNDING")
    if abs(m["basis_rate_bps"]) > 50:
        blocks.append("EXTREME_BASIS")
    if min(m["oi_contract_change_4h_pct"], m["oi_contract_change_24h_pct"]) <= 0:
        blocks.append("CONTRACT_OI_NOT_EXPANDING")
    if blocks:
        return dict(plan, reasons=blocks)

    p4, p24 = m["price_change_4h_pct"], m["price_change_24h_pct"]
    relative = p24 - btc_return
    m["futures_minus_btc_spot_24h_pp"] = relative
    if (p4 > 0 and p24 > 0 and relative > 0 and m["spot_return_24h_pct"] > 0
            and row.get("four_hour_uptrend") is True):
        direction, trigger, invalidation = "LONG_WATCH", m["high_4h"], m["low_4h"]
        reasons = ["FUTURES_RISING_AND_STRONGER_THAN_BTC", "CONTRACT_OI_EXPANDING"]
    elif (p4 < 0 and p24 < 0 and relative < 0 and m["spot_return_24h_pct"] < 0
            and row.get("four_hour_uptrend") is False and row.get("above_ema20") is False):
        direction, trigger, invalidation = "SHORT_WATCH", m["low_4h"], m["high_4h"]
        reasons = ["FUTURES_FALLING_AND_WEAKER_THAN_BTC", "CONTRACT_OI_EXPANDING"]
    else:
        return dict(plan, reasons=["PRICE_TREND_OR_RELATIVE_STRENGTH_NOT_ALIGNED"])
    allowed = _direction_allowed(direction, plan["regime"])
    if not allowed:
        reasons.append("REGIME_BLOCKED")
    if adl == "HIGH":
        reasons.append("ADL_HIGH")
    return dict(plan, direction=direction, trigger_price=trigger, invalidation_price=invalidation,
                confirmation_allowed=allowed, reasons=reasons)


def build_direction_report(metadata, ranking_rows, derivatives_rows, *, max_strength_rank=50):
    """Classify the current ranked universe. Missing inputs are never inferred from OI notional."""
    bar = _time(metadata["signal_bar_close_utc"])
    if bar.microsecond % 1000 or (_ms_ceiling(bar) + 1) % FOUR_HOURS_MS:
        raise ValueError("expected Binance inclusive 4h close timestamp")
    available = max(_time(metadata["generated_utc"]), _time(metadata.get("direction_available_utc")
                                                             or metadata["generated_utc"]))
    if available < bar:
        raise ValueError("publication precedes signal bar")
    regime_data = metadata.get("market_regime") or {}
    regime = str(regime_data.get("state") or "unknown").lower()
    if regime not in {"risk_on", "caution", "crash"}:
        regime = "unknown"
    execution_id = metadata.get("execution_id")
    if not isinstance(execution_id, str) or not execution_id:
        raise ValueError("missing execution ID")
    derivatives = {}
    for row in derivatives_rows:
        symbol = row["symbol"]
        if symbol in derivatives:
            raise ValueError("duplicate derivatives symbol")
        derivatives[symbol] = row
        if row.get("observed_utc"):
            available = max(available, _time(row["observed_utc"]))
    shared = dict(execution_id=execution_id, signal_bar_close_utc=_iso(bar), available_utc=_iso(available),
                  expires_utc=_iso(bar + timedelta(hours=4)), regime=regime, can_authorize_execution=False)
    ranked = sorted((row for row in ranking_rows if type(row.get("strength_rank")) is int
                     and row["strength_rank"] >= 1
                     and (max_strength_rank is None or row["strength_rank"] <= max_strength_rank)),
                    key=lambda row: row["strength_rank"])
    if len({r["symbol"] for r in ranked}) != len(ranked) or len({r["strength_rank"] for r in ranked}) != len(ranked):
        raise ValueError("duplicate Top50 symbol or rank")
    plans = []
    for row in ranked:
        source = derivatives.get(row["symbol"], {})
        if source.get("execution_id", execution_id) != execution_id or row.get("execution_id", execution_id) != execution_id:
            raise ValueError("mixed execution IDs")
        plan = _plan(shared, row, source, bar, _number(regime_data.get("btc_return_24h_pct")))
        plan["reference_levels"] = directional_levels(plan)
        plans.append(plan)
    counts = Counter(p["direction"] for p in plans)
    return dict(shared, schema_version=SCHEMA_VERSION, counts={k: counts[k] for k in DIRECTIONS}, plans=plans)


def _closed_bars(candles, first_open, as_of_ms):
    """Require the complete post-publication grid. A partial current candle contributes nothing."""
    last_boundary = as_of_ms // BAR_MS * BAR_MS
    rows = {}
    for bar in candles:
        if isinstance(bar, Mapping):
            start = bar["open_time"]
        else:
            start = bar[0]
        if type(start) is not int:
            raise ValueError("invalid open time")
        if start < first_open or start >= last_boundary:
            continue
        if isinstance(bar, Mapping):
            o, h, l, c, end = (bar[k] for k in ("open", "high", "low", "close", "close_time"))
        else:
            o, h, l, c, end = bar[1], bar[2], bar[3], bar[4], bar[6]
        o, h, l, c = map(_number, (o, h, l, c))
        if (start % BAR_MS or type(end) is not int or end != start + BAR_MS - 1
                or None in (o, h, l, c) or not 0 < l <= min(o, c) <= max(o, c) <= h):
            raise ValueError("invalid closed candle")
        values = (o, h, l, c, end)
        if start in rows and rows[start] != values:
            raise ValueError("conflicting duplicate")
        rows[start] = values
    return [rows[t] for t in range(first_open, last_boundary, BAR_MS)]


def _reached_level(levels, long, high, low):
    stop, tp1, tp2 = (levels[key] for key in ("stop_price", "tp1_price", "tp2_price"))
    stopped = low <= stop if long else high >= stop
    reached = high >= tp1 if long else low <= tp1
    if stopped:
        return "STOP_AND_TARGET_SAME_BAR" if reached else "STOP_TOUCHED"
    if reached:
        if tp2 is not None and (high >= tp2 if long else low <= tp2):
            return "TP2_TOUCHED"
        return "TP1_TOUCHED"
    return None


def evaluate_direction(plan, candles, as_of_ms):
    """Replay one immutable watch on complete 15m candles. All confirmations are observational."""
    result = dict(symbol=plan["symbol"], direction=plan["direction"], status="NEUTRAL",
                  breakout_close_ms=None, confirmation_close_ms=None, can_authorize_execution=False,
                  reference_levels=None, levels_status=None, levels_closed_ms=None)
    if plan["direction"] not in {"LONG_WATCH", "SHORT_WATCH"}:
        return result
    if type(as_of_ms) is not int:
        raise ValueError("as_of_ms must be UTC epoch milliseconds")
    start = _ms_ceiling(_time(plan["signal_bar_close_utc"])) + 1
    available = _ms_ceiling(_time(plan["available_utc"]))
    if as_of_ms >= _ms_ceiling(_time(plan["expires_utc"])):
        return dict(result, status="EXPIRED")
    if as_of_ms < max(available, start):
        return dict(result, status="NOT_AVAILABLE")
    long = plan["direction"] == "LONG_WATCH"
    if plan.get("confirmation_allowed") is not True or not _direction_allowed(plan["direction"], plan.get("regime")):
        return dict(result, status="REGIME_BLOCKED")

    first_open = (max(available, start) + BAR_MS - 1) // BAR_MS * BAR_MS
    try:
        bars = _closed_bars(candles, first_open, as_of_ms)
    except (KeyError, ValueError, IndexError, TypeError, OverflowError):
        return dict(result, status="DATA_GAP")
    trigger, invalidation = _number(plan.get("trigger_price")), _number(plan.get("invalidation_price"))
    if (None in (trigger, invalidation) or min(trigger, invalidation) <= 0
            or (trigger <= invalidation if long else trigger >= invalidation)):
        return dict(result, status="INVALIDATED")
    status = "WAIT_BREAKOUT"
    levels = directional_levels(plan)
    levels_status = "WAIT_CONFIRMATION" if levels else "NO_VALID_LEVELS"
    previous_close = bars[0][0] if bars else None
    for _, high, low, close, end in bars:
        if levels_status == "CONFIRMED_REFERENCE":
            reached = _reached_level(levels, long, high, low)
            if reached:
                levels_status = reached
                levels = None
                # Keep the settled observation even if the larger 4h shape invalidates.
                result.update(levels_status=reached, levels_closed_ms=end)
        if (low <= invalidation if long else high >= invalidation):
            return dict(result, status="INVALIDATED")
        if status == "WAIT_BREAKOUT":
            crossed = previous_close <= trigger < close if long else previous_close >= trigger > close
            if crossed:
                result["breakout_close_ms"] = end
                status = "WAIT_RETEST"
        elif (close < trigger if long else close > trigger):
            return dict(result, status="INVALIDATED")
        elif status == "WAIT_RETEST" and low <= trigger <= high:
            result["confirmation_close_ms"] = end
            status = "LONG_CONFIRMED" if long else "SHORT_CONFIRMED"
            levels = directional_levels(plan, entry=close, stop=low if long else high)
            levels_status = "CONFIRMED_REFERENCE" if levels else "NO_VALID_LEVELS"
        previous_close = close
    return dict(result, status=status, reference_levels=levels, levels_status=levels_status)
