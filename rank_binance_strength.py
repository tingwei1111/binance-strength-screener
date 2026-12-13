#!/usr/bin/env python3
"""Rank the Binance spot/perpetual universe by spot-market strength.

Strength and derivative risk deliberately remain separate:

* strength score: BTC-residual momentum, trend quality, spot volume confirmation
* risk context: funding, mark/index premium, spread, futures liquidity, ADL risk

Only fully closed 4-hour spot candles are used.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import statistics
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

from binance_rate_limit import BinanceRateLimitError, BinanceBudgetError, RateLimitStateError

from pipeline_utils import (
    atomic_write_csv,
    atomic_write_json,
    atomic_write_text,
    version_metadata,
)


SPOT_BASE = "https://api.binance.com"
INTERVAL_MS = 4 * 60 * 60 * 1000
HORIZONS = ((6, 0.10), (18, 0.20), (42, 0.30), (180, 0.40))

CSV_FIELDS = [
    "signal_low_4h",
    "ranking_raw_factors",
    "liquidity_comparison",
    "ema20_slope_atr",
    "resistance_levels_4h",
    "timing_context",
    "rank_tracking",
    "strength_rank",
    "strength_percentile",
    "symbol",
    "base_asset",
    "strength_score",
    "strength_tiebreak_score",
    "alpha_z",
    "trend_z",
    "volume_confirmation_z",
    "shadow_cvd_score",
    "alpha_raw_pct",
    "trend_raw_pct",
    "volume_confirmation_raw",
    "shadow_cvd_raw",
    "net_cvd_24h_base",
    "taker_buy_base_volume_24h",
    "taker_ratio_24h",
    "beta_to_btc",
    "correlation_cluster",
    "max_peer_correlation",
    "return_24h_pct",
    "return_3d_pct",
    "return_7d_pct",
    "return_30d_pct",
    "close",
    "ema20",
    "ema50",
    "daily_close",
    "daily_ema20",
    "daily_ema50",
    "four_hour_uptrend",
    "daily_uptrend",
    "spot_volume_ratio",
    "breakout_pct",
    "breakout_volume_ratio",
    "healthy_pullback",
    "pullback_from_recent_high_pct",
    "pullback_volume_ratio",
    "atr14",
    "atr14_pct",
    "prior_high_20",
    "vcp_contraction_ratio",
    "volume_dryup_ratio",
    "ma_spread_pct",
    "pivot_distance_atr",
    "support_20",
    "shakeout",
    "alpha_positive",
    "trend_positive",
    "above_ema20",
    "market_regime_state",
    "market_regime_not_crash",
    "regime_multiplier",
    "absolute_strength_pass",
    "top_10_percent",
    "long_candidate",
    "spot_quote_volume_24h_usdt",
    "futures_quote_volume_24h_usdt",
    "spot_liquidity_pass",
    "futures_liquidity_pass",
    "liquidity_pass",
    "futures_spread_bps",
    "mark_index_premium_bps",
    "last_funding_rate_bps",
    "funding_interval_hours",
    "funding_24h_cost_bps",
    "adl_risk",
    "futures_tick_size",
    "futures_step_size",
    "contract_data_complete",
    "extreme_positive_funding",
    "short_squeeze_risk",
    "quality_contract_risk_pass",
    "contract_risk_reasons",
    "trade_setup",
    "entry_strategy",
    "execution_state",
    "execution_reasons",
    "execution_ready",
    "crowding_multiplier",
    "oi_quadrant_4h",
    "oi_quadrant_24h",
    "oi_multiplier",
    "oi_stop_distance_multiplier",
    "oi_trade_allowed",
    "price_change_4h_pct",
    "price_change_24h_pct",
    "oi_change_4h_pct",
    "oi_change_24h_pct",
    "open_quote_time_utc",
    "open_spot_bid",
    "open_spot_ask",
    "open_futures_bid",
    "open_futures_ask",
    "simulated_entry_price",
    "entry_slippage_bps",
    "exit_slippage_bps",
    "entry_slippage_source",
    "execution_model_version",
    "entry_status",
    "quote_depth_valid",
    "execution_quote_time_utc",
    "final_risk_multiplier",
    "entry_zone_low",
    "entry_zone_high",
    "initial_stop",
    "trend_invalidation",
    "stop_distance_pct",
    "stop_distance_multiplier",
    "reference_risk_budget_usdt",
    "effective_risk_budget_usdt",
    "assumed_leverage",
    "maintenance_margin_rate",
    "taker_fee_rate",
    "estimated_liquidation_price",
    "stop_to_liquidation_buffer_pct",
    "minimum_liquidation_buffer_pct",
    "liquidation_safe",
    "liquidation_model",
    "risk_budget_usdt",
    "pre_portfolio_notional_usdt",
    "recommended_notional_usdt",
    "recommended_quantity",
    "portfolio_adjustment_multiplier",
    "estimated_loss_at_stop_usdt",
    "portfolio_constraint_reasons",
    "quality_long_pick",
    "quality_long_rank",
    "recommendation_reason",
    "signal_bar_close_utc",
    "volume_acceleration",
    "atr_compression",
    "breakout_quality",
]

FUNDING_CROWDING_LIMIT_BPS = 10.0  # 0.1%
QUALITY_PICK_LIMIT = 5
DEFAULT_MIN_SPOT_VOLUME_USDT = 1_000_000.0
DEFAULT_MIN_FUTURES_VOLUME_USDT = 5_000_000.0
MIN_RANKING_COVERAGE = 0.98
CORRELATION_LOOKBACK_BARS = 42
CORRELATION_CLUSTER_THRESHOLD = 0.80
CORRELATION_CLUSTER_UNIVERSE = 50


def fetch_json(url: str, *, attempts: int = 3) -> Any:
    from binance_rate_limit import run_public_curl
    cmd = [
        "curl", "--fail", "--silent", "--show-error", "--location",
        "--connect-timeout", "10", "--max-time", "45",
        "--header", "Accept: application/json",
        "--header", "User-Agent: binance-strength-ranker/1.0",
        url,
    ]
    last_error = "unknown error"
    for attempt in range(1, attempts + 1):
        result = run_public_curl(cmd, url, runner=subprocess.run)
        if result.returncode == 0:
            try:
                return json.loads(result.stdout)
            except json.JSONDecodeError as exc:
                last_error = f"invalid JSON: {exc}"
        else:
            last_error = result.stderr.strip() or f"curl exit {result.returncode}"
        if attempt < attempts:
            time.sleep(0.5 * (2 ** (attempt - 1)) + random.uniform(0.0, 0.25))
    raise RuntimeError(f"GET {url} failed after {attempts} attempts: {last_error}")


def server_time_ms() -> int:
    return int(fetch_json(f"{SPOT_BASE}/api/v3/time")["serverTime"])


def fetch_closed_klines(symbol: str, bars: int, server_ms: int) -> list[dict[str, float | int]]:
    query = urlencode({"symbol": symbol, "interval": "4h", "limit": bars})
    payload = fetch_json(f"{SPOT_BASE}/api/v3/klines?{query}")
    rows = []
    for item in payload:
        close_time = int(item[6])
        if close_time >= server_ms:
            continue
        rows.append({
            "open_time": int(item[0]),
            "close_time": close_time,
            "high": float(item[2]),
            "low": float(item[3]),
            "close": float(item[4]),
            "base_volume": float(item[5]),
            "quote_volume": float(item[7]),
            "taker_buy_base_volume": float(item[9]),
        })
    return rows


def fetch_all_klines(symbols: list[str], bars: int, workers: int, server_ms: int) -> tuple[dict[str, list[dict[str, float | int]]], dict[str, str]]:
    results: dict[str, list[dict[str, float | int]]] = {}
    errors: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(fetch_closed_klines, symbol, bars, server_ms): symbol for symbol in symbols}
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                results[symbol] = future.result()
            except (BinanceRateLimitError, BinanceBudgetError, RateLimitStateError):
                for pending in futures:
                    pending.cancel()
                raise
            except Exception as exc:
                errors[symbol] = str(exc)
                print(f"warning: kline unavailable for {symbol}: {exc}", file=sys.stderr)
    return results, errors


def ema(values: list[float], period: int) -> list[float]:
    if not values:
        return []
    alpha = 2.0 / (period + 1.0)
    result = [values[0]]
    for value in values[1:]:
        result.append(alpha * value + (1.0 - alpha) * result[-1])
    return result


def average_true_range(
    highs: list[float], lows: list[float], closes: list[float], period: int = 14
) -> float:
    """Return the simple 14-bar average true range from closed candles."""
    if len(closes) < period + 1 or not (len(highs) == len(lows) == len(closes)):
        raise ValueError(f"need at least {period + 1} aligned OHLC bars for ATR")
    true_ranges = []
    for index in range(1, len(closes)):
        true_ranges.append(
            max(
                highs[index] - lows[index],
                abs(highs[index] - closes[index - 1]),
                abs(lows[index] - closes[index - 1]),
            )
        )
    return statistics.fmean(true_ranges[-period:])


def pct_from_log(value: float) -> float:
    return math.expm1(value) * 100.0


def log_return(values: list[float], bars: int) -> float:
    if len(values) <= bars or values[-1 - bars] <= 0 or values[-1] <= 0:
        raise ValueError(f"need more than {bars} positive closes")
    return math.log(values[-1] / values[-1 - bars])


def ols_beta(coin_by_time: dict[int, float], btc_by_time: dict[int, float], lookback: int = 360) -> float:
    times = sorted(coin_by_time.keys() & btc_by_time.keys())
    returns: list[tuple[float, float]] = []
    for previous, current in zip(times, times[1:]):
        coin_prev, coin_now = coin_by_time[previous], coin_by_time[current]
        btc_prev, btc_now = btc_by_time[previous], btc_by_time[current]
        if min(coin_prev, coin_now, btc_prev, btc_now) <= 0:
            continue
        returns.append((math.log(coin_now / coin_prev), math.log(btc_now / btc_prev)))
    returns = returns[-lookback:]
    if len(returns) < 120:
        raise ValueError("fewer than 120 aligned returns for beta")
    coin_returns = [item[0] for item in returns]
    btc_returns = [item[1] for item in returns]
    coin_mean = statistics.fmean(coin_returns)
    btc_mean = statistics.fmean(btc_returns)
    covariance = sum((c - coin_mean) * (b - btc_mean) for c, b in returns)
    variance = sum((b - btc_mean) ** 2 for b in btc_returns)
    if variance <= 0:
        raise ValueError("zero BTC return variance")
    return covariance / variance


def linear_trend_quality(closes: list[float], window: int = 20) -> float:
    values = [math.log(value) for value in closes[-window:]]
    x_mean = (window - 1) / 2.0
    y_mean = statistics.fmean(values)
    variance_x = sum((x - x_mean) ** 2 for x in range(window))
    covariance = sum((x - x_mean) * (y - y_mean) for x, y in enumerate(values))
    slope = covariance / variance_x
    fitted = [y_mean + slope * (x - x_mean) for x in range(window)]
    total = sum((y - y_mean) ** 2 for y in values)
    residual = sum((y - f) ** 2 for y, f in zip(values, fitted))
    r_squared = max(0.0, 1.0 - residual / total) if total > 0 else 0.0
    return slope * window * r_squared


def robust_z(values: list[float], *, clip: float | None = 4.0) -> list[float]:
    center = statistics.median(values)
    mad = statistics.median(abs(value - center) for value in values)
    scale = 1.4826 * mad
    if scale <= 1e-12:
        scale = statistics.pstdev(values) or 1.0
    scores = [(value - center) / scale for value in values]
    if clip is None:
        return scores
    return [max(-clip, min(clip, score)) for score in scores]


def recent_return_series(
    bars: list[dict[str, float | int]], lookback: int = CORRELATION_LOOKBACK_BARS
) -> dict[int, float]:
    """Return timestamp-keyed, gap-safe 4h log returns for correlation checks."""
    returns: list[tuple[int, float]] = []
    for previous, current in zip(bars, bars[1:]):
        previous_time = int(previous["open_time"])
        current_time = int(current["open_time"])
        previous_close = float(previous["close"])
        current_close = float(current["close"])
        if current_time - previous_time != INTERVAL_MS:
            continue
        if previous_close <= 0 or current_close <= 0:
            continue
        returns.append((current_time, math.log(current_close / previous_close)))
    return dict(returns[-lookback:])


def pearson_correlation(
    left: dict[int, float],
    right: dict[int, float],
    *,
    minimum_overlap: int = 30,
) -> float | None:
    times = sorted(left.keys() & right.keys())
    if len(times) < minimum_overlap:
        return None
    left_values = [left[timestamp] for timestamp in times]
    right_values = [right[timestamp] for timestamp in times]
    left_mean = statistics.fmean(left_values)
    right_mean = statistics.fmean(right_values)
    covariance = sum(
        (left_value - left_mean) * (right_value - right_mean)
        for left_value, right_value in zip(left_values, right_values)
    )
    left_variance = sum((value - left_mean) ** 2 for value in left_values)
    right_variance = sum((value - right_mean) ** 2 for value in right_values)
    denominator = math.sqrt(left_variance * right_variance)
    if denominator <= 1e-18:
        return None
    return max(-1.0, min(1.0, covariance / denominator))


def assign_correlation_clusters(
    rows: list[dict[str, Any]],
    *,
    limit: int = CORRELATION_CLUSTER_UNIVERSE,
    threshold: float = CORRELATION_CLUSTER_THRESHOLD,
) -> None:
    """Assign complete-link clusters so every pair in a cluster is highly correlated."""
    clusters: list[list[dict[str, Any]]] = []
    selected = rows[:limit]
    for row in selected:
        best_cluster: list[dict[str, Any]] | None = None
        best_average = -2.0
        for cluster in clusters:
            correlations = [
                pearson_correlation(
                    row["_return_series_4h"], member["_return_series_4h"]
                )
                for member in cluster
            ]
            if any(value is None or value < threshold for value in correlations):
                continue
            average = statistics.fmean(
                value for value in correlations if value is not None
            )
            if average > best_average:
                best_cluster = cluster
                best_average = average
        if best_cluster is None:
            clusters.append([row])
        else:
            best_cluster.append(row)

    for cluster_number, cluster in enumerate(clusters, start=1):
        cluster_id = f"C{cluster_number:02d}"
        for row in cluster:
            row["correlation_cluster"] = cluster_id

    for row in selected:
        correlations = [
            pearson_correlation(
                row["_return_series_4h"], peer["_return_series_4h"]
            )
            for peer in selected
            if peer is not row
        ]
        available = [value for value in correlations if value is not None]
        row["max_peer_correlation"] = max(available) if available else None

    for row in rows[limit:]:
        row["correlation_cluster"] = None
        row["max_peer_correlation"] = None


def format_number(value: float, digits: int = 6) -> float:
    """Round a JSON number without converting it into presentation text."""
    return round(value, digits)


def finite_number(value: Any) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def evaluate_liquidity(
    spot_volume: float | None,
    futures_volume: float | None,
    *,
    min_spot_volume: float = DEFAULT_MIN_SPOT_VOLUME_USDT,
    min_futures_volume: float = DEFAULT_MIN_FUTURES_VOLUME_USDT,
) -> dict[str, bool]:
    spot_pass = bool(spot_volume is not None and spot_volume >= min_spot_volume)
    futures_pass = bool(futures_volume is not None and futures_volume >= min_futures_volume)
    return {
        "spot": spot_pass,
        "futures": futures_pass,
        "all": bool(spot_pass and futures_pass),
    }


def evaluate_market_regime(
    *,
    btc_close: float,
    btc_ema20: float,
    btc_ema50: float,
    btc_return_24h_pct: float,
    btc_return_7d_pct: float,
    positive_24h_ratio: float,
    above_ema20_ratio: float,
    alpha_positive_ratio: float,
    previous_state: str | None = None,
) -> dict[str, Any]:
    """Classify the market without turning a minor EMA20 breach into a crash."""
    crash_reasons: list[str] = []
    if btc_return_24h_pct <= -5.0:
        crash_reasons.append("BTC_24h<=-5%")
    if btc_return_7d_pct <= -10.0:
        crash_reasons.append("BTC_7d<=-10%")
    if btc_close < btc_ema50 and btc_return_24h_pct <= -3.0:
        crash_reasons.append("BTC_below_EMA50_and_24h<=-3%")
    if positive_24h_ratio <= 0.20 and btc_return_24h_pct <= -2.0:
        crash_reasons.append("breadth_24h<=20%")
    if alpha_positive_ratio <= 0.15 and btc_return_7d_pct <= -4.0:
        crash_reasons.append("alpha_breadth<=15%")

    caution_reasons: list[str] = []
    if btc_close <= btc_ema20:
        caution_reasons.append("BTC_below_EMA20")
    if btc_ema20 <= btc_ema50:
        caution_reasons.append("BTC_EMA20_not_above_EMA50")
    if btc_return_24h_pct <= -2.0:
        caution_reasons.append("BTC_24h<=-2%")
    if btc_return_7d_pct <= -6.0:
        caution_reasons.append("BTC_7d<=-6%")
    if positive_24h_ratio < 0.45:
        caution_reasons.append("positive_24h_breadth<45%")
    if above_ema20_ratio < 0.40:
        caution_reasons.append("above_EMA20_breadth<40%")
    if alpha_positive_ratio < 0.30:
        caution_reasons.append("positive_alpha_breadth<30%")

    if crash_reasons:
        tentative_state = "crash"
        reasons = crash_reasons
    elif caution_reasons:
        tentative_state = "caution"
        reasons = caution_reasons
    else:
        tentative_state = "risk_on"
        reasons = ["BTC_trend_and_market_breadth_healthy"]

    state = tentative_state
    hysteresis_applied = False
    # A direct crash -> risk-on jump must spend one run in caution. Deterioration
    # still takes effect immediately.
    if previous_state == "crash" and tentative_state == "risk_on":
        state = "caution"
        reasons = ["crash_recovery_confirmation_required"]
        hysteresis_applied = True

    multiplier = {"risk_on": 1.0, "caution": 0.5, "crash": 0.0}[state]
    return {
        "state": state,
        "tentative_state": tentative_state,
        "not_crash": state != "crash",
        "multiplier": multiplier,
        "reasons": reasons,
        "hysteresis_applied": hysteresis_applied,
        "previous_state": previous_state,
    }


def complete_utc_daily_bars(bars: list[dict[str, float | int]]) -> list[dict[str, float]]:
    """Aggregate six closed 4h candles into complete UTC daily bars."""
    grouped: dict[str, list[dict[str, float | int]]] = {}
    for bar in bars:
        day = datetime.fromtimestamp(
            int(bar["close_time"]) / 1000, tz=timezone.utc
        ).date().isoformat()
        grouped.setdefault(day, []).append(bar)
    result = []
    for day in sorted(grouped):
        items = sorted(grouped[day], key=lambda item: int(item["close_time"]))
        if len(items) != 6:
            continue
        result.append({
            "close": float(items[-1]["close"]),
            "quote_volume": sum(float(item["quote_volume"]) for item in items),
        })
    return result


def prior_breakout_exists(closes: list[float], quote_volumes: list[float]) -> bool:
    """Detect a recent volume-confirmed breakout before the current pullback."""
    start = max(20, len(closes) - 42)
    stop = len(closes) - 3
    for index in range(start, stop):
        prior_high = max(closes[index - 20:index])
        prior_volume = statistics.median(quote_volumes[index - 20:index])
        if (
            prior_high > 0
            and prior_volume > 0
            and closes[index] >= prior_high * 1.005
            and quote_volumes[index] >= prior_volume * 1.30
        ):
            return True
    return False


def pre_breakout_metrics(
    highs: list[float],
    lows: list[float],
    closes: list[float],
    quote_volumes: list[float],
    *,
    atr14: float,
) -> dict[str, float | bool]:
    """Calculate current-only compression metrics for the pre-breakout layer.

    All windows end at the latest closed 4H candle.  The previous window is
    intentionally separated from the recent window so the ratios cannot use
    future bars or the currently forming candle.
    """
    if len(closes) < 40 or len(highs) != len(lows) or len(closes) != len(quote_volumes):
        raise ValueError("pre-breakout metrics require 40 aligned OHLCV bars")
    ranges = [
        (high - low) / close if close > 0 else 0.0
        for high, low, close in zip(highs, lows, closes)
    ]
    recent_range = statistics.fmean(ranges[-5:])
    prior_range = statistics.fmean(ranges[-20:-5])
    vcp_ratio = recent_range / prior_range if prior_range > 0 else 1.0
    recent_volume = statistics.fmean(quote_volumes[-3:])
    prior_volume = statistics.median(quote_volumes[-23:-3])
    dryup_ratio = recent_volume / prior_volume if prior_volume > 0 else 1.0
    ema10 = ema(closes, 10)[-1]
    ema20 = ema(closes, 20)[-1]
    ema50 = ema(closes, 50)[-1]
    ma_spread_pct = (max(ema10, ema20, ema50) - min(ema10, ema20, ema50)) / closes[-1] * 100.0
    prior_high = max(closes[-21:-1])
    support = min(closes[-21:-1])
    pivot_distance_atr = (prior_high - closes[-1]) / atr14 if atr14 > 0 else 999.0
    lower_wick = min(closes[-1], highs[-1]) - lows[-1]
    candle_range = max(highs[-1] - lows[-1], 1e-12)
    shakeout = bool(lows[-1] < support and closes[-1] > support and lower_wick / candle_range >= 0.45)
    return {
        "vcp_contraction_ratio": vcp_ratio,
        "volume_dryup_ratio": dryup_ratio,
        "ma_spread_pct": ma_spread_pct,
        "pivot_distance_atr": pivot_distance_atr,
        "support_20": support,
        "shakeout": shakeout,
    }


def calculate_shadow_cvd_metrics(
    bars: list[dict[str, float | int]], *, lookback_bars: int = 6
) -> dict[str, float]:
    """Calculate the 24H Spot Taker CVD shadow factor from closed 4H bars.

    Binance reports total base volume and taker-buy base volume.  The taker-sell
    side is therefore ``total - taker_buy`` and Net CVD is ``2*taker_buy-total``.
    The normalized value is used for the cross-sectional Z-score so large-cap
    coins do not win merely because their raw base volume is larger.
    """
    selected = bars[-lookback_bars:]
    if len(selected) < lookback_bars:
        raise ValueError(f"need {lookback_bars} bars for shadow CVD")
    total_volume = sum(float(row.get("base_volume") or 0.0) for row in selected)
    taker_buy = sum(
        float(row.get("taker_buy_base_volume") or 0.0) for row in selected
    )
    if total_volume <= 0:
        raise ValueError("shadow CVD requires positive base volume")
    net_cvd = 2.0 * taker_buy - total_volume
    taker_ratio = taker_buy / total_volume
    return {
        "net_cvd_24h_base": net_cvd,
        "taker_buy_base_volume_24h": taker_buy,
        "taker_ratio_24h": taker_ratio,
        "shadow_cvd_raw": net_cvd / total_volume,
    }


def closed_bar_diagnostics(highs, lows, closes, quote_volumes, atr14):
    """Shadow features only. Both ATR and volume baselines exclude the recent window."""
    previous_atr = average_true_range(highs[-29:-14], lows[-29:-14], closes[-29:-14])
    previous_volume = math.fsum(quote_volumes[-12:-6])
    return {
        "volume_acceleration": math.fsum(quote_volumes[-6:]) / previous_volume - 1
        if previous_volume > 0 else None,
        "atr_compression": 1 - atr14 / previous_atr if previous_atr > 0 else None,
        "breakout_quality": (closes[-1] - max(closes[-21:-1])) / atr14 if atr14 > 0 else None,
    }


def analyze_symbol(symbol: str, bars: list[dict[str, float | int]], btc: list[dict[str, float | int]]) -> dict[str, Any]:
    if len(bars) < 220:
        raise ValueError("fewer than 220 closed 4h bars")
    closes = [float(item["close"]) for item in bars]
    highs = [float(item["high"]) for item in bars]
    lows = [float(item["low"]) for item in bars]
    quote_volumes = [float(item["quote_volume"]) for item in bars]
    shadow_cvd = calculate_shadow_cvd_metrics(bars)
    coin_by_time = {int(item["open_time"]): float(item["close"]) for item in bars}
    btc_by_time = {int(item["open_time"]): float(item["close"]) for item in btc}
    beta = ols_beta(coin_by_time, btc_by_time)

    btc_closes_for_coin = [btc_by_time[int(item["open_time"])] for item in bars if int(item["open_time"]) in btc_by_time]
    coin_closes_aligned = [float(item["close"]) for item in bars if int(item["open_time"]) in btc_by_time]
    if len(coin_closes_aligned) < 220:
        raise ValueError("fewer than 220 BTC-aligned bars")

    residuals = []
    returns = {}
    for horizon, weight in HORIZONS:
        coin_return = log_return(coin_closes_aligned, horizon)
        btc_return = log_return(btc_closes_for_coin, horizon)
        residuals.append(weight * (coin_return - beta * btc_return))
        returns[horizon] = coin_return
    alpha_raw = sum(residuals)

    ema20_values = ema(closes, 20)
    ema50_values = ema(closes, 50)
    distance_ema20 = math.log(closes[-1] / ema20_values[-1])
    ema_structure = math.log(ema20_values[-1] / ema50_values[-1])
    quality = linear_trend_quality(closes)
    trend_raw = 0.40 * distance_ema20 + 0.35 * ema_structure + 0.25 * quality

    recent_volume = statistics.fmean(quote_volumes[-6:])
    baseline_volume = statistics.median(quote_volumes[-48:-6])
    volume_ratio = recent_volume / baseline_volume if baseline_volume > 0 else 1.0
    volume_confirmation_raw = returns[6] * math.log1p(max(0.0, volume_ratio))

    daily_bars = complete_utc_daily_bars(bars)
    if len(daily_bars) < 52:
        raise ValueError("fewer than 52 complete UTC daily bars")
    daily_closes = [item["close"] for item in daily_bars]
    daily_ema20_values = ema(daily_closes, 20)
    daily_ema50_values = ema(daily_closes, 50)
    four_hour_uptrend = bool(
        closes[-1] > ema20_values[-1] > ema50_values[-1]
        and ema20_values[-1] > ema20_values[-7]
    )
    daily_uptrend = bool(
        daily_closes[-1] > daily_ema20_values[-1] > daily_ema50_values[-1]
        and daily_ema20_values[-1] > daily_ema20_values[-4]
    )

    prior_high_20 = max(closes[-21:-1])
    atr14 = average_true_range(highs, lows, closes)
    compression = pre_breakout_metrics(
        highs,
        lows,
        closes,
        quote_volumes,
        atr14=atr14,
    )
    breakout_pct = (closes[-1] / prior_high_20 - 1.0) * 100.0
    breakout_volume_baseline = statistics.median(quote_volumes[-42:-2])
    breakout_volume_ratio = (
        statistics.fmean(quote_volumes[-2:]) / breakout_volume_baseline
        if breakout_volume_baseline > 0 else 1.0
    )
    volume_breakout = bool(
        four_hour_uptrend
        and daily_uptrend
        and breakout_pct >= 0.0
        and breakout_volume_ratio >= 1.50
        and returns[6] > 0
    )

    recent_high = max(closes[-18:])
    pullback_from_high = (closes[-1] / recent_high - 1.0) * 100.0
    recent_pullback_volume = statistics.fmean(quote_volumes[-3:])
    pre_pullback_volume = statistics.fmean(quote_volumes[-9:-3])
    pullback_volume_ratio = (
        recent_pullback_volume / pre_pullback_volume if pre_pullback_volume > 0 else 1.0
    )
    healthy_pullback = bool(
        four_hour_uptrend
        and daily_uptrend
        and prior_breakout_exists(closes, quote_volumes)
        and -8.0 <= pullback_from_high <= -1.0
        and ema20_values[-1] <= closes[-1] <= ema20_values[-1] * 1.04
        and pullback_volume_ratio <= 0.85
    )

    return {
        "symbol": symbol,
        "alpha_raw": alpha_raw,
        "trend_raw": trend_raw,
        "volume_confirmation_raw": volume_confirmation_raw,
        **shadow_cvd,
        "beta_to_btc": beta,
        "_return_series_4h": recent_return_series(bars),
        "return_24h_pct": pct_from_log(returns[6]),
        "return_3d_pct": pct_from_log(returns[18]),
        "return_7d_pct": pct_from_log(returns[42]),
        "return_30d_pct": pct_from_log(returns[180]),
        "close": closes[-1],
        "signal_low_4h": lows[-1],
        "ema20": ema20_values[-1],
        "ema20_slope_atr": (ema20_values[-1]-ema20_values[-7])/atr14 if atr14 > 0 else None,
        "resistance_levels_4h": sorted(set(float(bars[i]['high']) for i in range(max(1, len(bars)-120), len(bars)-1)
                                          if float(bars[i]['high']) > max(float(bars[i-1]['high']), float(bars[i+1]['high'])))),
        "ema50": ema50_values[-1],
        "daily_close": daily_closes[-1],
        "daily_ema20": daily_ema20_values[-1],
        "daily_ema50": daily_ema50_values[-1],
        "four_hour_uptrend": four_hour_uptrend,
        "daily_uptrend": daily_uptrend,
        "spot_volume_ratio": volume_ratio,
        "volume_breakout": volume_breakout,
        "breakout_pct": breakout_pct,
        "breakout_volume_ratio": breakout_volume_ratio,
        "healthy_pullback": healthy_pullback,
        "pullback_from_recent_high_pct": pullback_from_high,
        "pullback_volume_ratio": pullback_volume_ratio,
        "atr14": atr14,
        "atr14_pct": atr14 / closes[-1] * 100.0,
        "prior_high_20": prior_high_20,
        **compression,
        **closed_bar_diagnostics(highs, lows, closes, quote_volumes, atr14),
        "alpha_positive": alpha_raw > 0,
        "trend_positive": trend_raw > 0,
        "above_ema20": closes[-1] > ema20_values[-1],
        "signal_bar_close_utc": datetime.fromtimestamp(int(bars[-1]["close_time"]) / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
    }


def build_ranking(
    universe_path: Path,
    bars_count: int,
    workers: int,
    *,
    previous_regime_state: str | None = None,
    min_spot_volume_usdt: float = DEFAULT_MIN_SPOT_VOLUME_USDT,
    min_futures_volume_usdt: float = DEFAULT_MIN_FUTURES_VOLUME_USDT,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    universe_payload = json.loads(universe_path.read_text(encoding="utf-8"))
    universe_rows = [row for row in universe_payload["symbols"] if row.get("passes_min_history") is True]
    universe = {row["symbol"]: row for row in universe_rows}
    symbols = sorted(set(universe) | {"BTCUSDT"})
    server_ms = server_time_ms()
    klines, fetch_errors = fetch_all_klines(symbols, bars_count, workers, server_ms)
    if "BTCUSDT" not in klines:
        raise RuntimeError("BTCUSDT klines are required")

    btc_bars = klines["BTCUSDT"]
    btc_closes = [float(item["close"]) for item in btc_bars]
    btc_ema20 = ema(btc_closes, 20)[-1]
    btc_ema50 = ema(btc_closes, 50)[-1]
    btc_24h = pct_from_log(log_return(btc_closes, 6))
    btc_7d = pct_from_log(log_return(btc_closes, 42))

    raw_rows = []
    analysis_errors = dict(fetch_errors)
    for symbol in sorted(universe):
        if symbol not in klines:
            continue
        try:
            raw_rows.append(analyze_symbol(symbol, klines[symbol], btc_bars))
        except Exception as exc:
            analysis_errors[symbol] = str(exc)

    coverage_ratio = len(raw_rows) / len(universe) if universe else 0.0
    if coverage_ratio < MIN_RANKING_COVERAGE:
        raise RuntimeError(
            f"ranking coverage {coverage_ratio:.2%} is below {MIN_RANKING_COVERAGE:.0%}; "
            f"ranked {len(raw_rows)} of {len(universe)} symbols"
        )
    if len(raw_rows) < 50:
        raise RuntimeError(f"only {len(raw_rows)} symbols could be ranked; need at least 50")

    breadth = {
        "positive_24h_ratio": sum(row["return_24h_pct"] > 0 for row in raw_rows) / len(raw_rows),
        "above_ema20_ratio": sum(row["above_ema20"] for row in raw_rows) / len(raw_rows),
        "alpha_positive_ratio": sum(row["alpha_positive"] for row in raw_rows) / len(raw_rows),
    }
    market_regime = evaluate_market_regime(
        btc_close=btc_closes[-1],
        btc_ema20=btc_ema20,
        btc_ema50=btc_ema50,
        btc_return_24h_pct=btc_24h,
        btc_return_7d_pct=btc_7d,
        positive_24h_ratio=breadth["positive_24h_ratio"],
        above_ema20_ratio=breadth["above_ema20_ratio"],
        alpha_positive_ratio=breadth["alpha_positive_ratio"],
        previous_state=previous_regime_state,
    )

    alpha_values = [row["alpha_raw"] for row in raw_rows]
    trend_values = [row["trend_raw"] for row in raw_rows]
    volume_values = [row["volume_confirmation_raw"] for row in raw_rows]
    shadow_cvd_values = [row["shadow_cvd_raw"] for row in raw_rows]
    alpha_z = robust_z(alpha_values)
    trend_z = robust_z(trend_values)
    volume_z = robust_z(volume_values)
    alpha_tail = robust_z(alpha_values, clip=None)
    trend_tail = robust_z(trend_values, clip=None)
    volume_tail = robust_z(volume_values, clip=None)
    shadow_cvd_z = robust_z(shadow_cvd_values)
    for row, az, tz, vz, at, tt, vt, cvdz in zip(
        raw_rows, alpha_z, trend_z, volume_z, alpha_tail, trend_tail, volume_tail,
        shadow_cvd_z,
    ):
        row["alpha_z"] = az
        row["trend_z"] = tz
        row["volume_confirmation_z"] = vz
        row["shadow_cvd_score"] = cvdz
        row["strength_score"] = 0.50 * az + 0.35 * tz + 0.15 * vz
        row["strength_tiebreak_score"] = 0.50 * at + 0.35 * tt + 0.15 * vt

    raw_rows.sort(
        key=lambda row: (
            -row["strength_score"],
            -row["strength_tiebreak_score"],
            row["symbol"],
        )
    )
    assign_correlation_clusters(raw_rows)
    count = len(raw_rows)
    output_rows = []
    for index, row in enumerate(raw_rows, start=1):
        source = universe[row["symbol"]]
        percentile = 100.0 if count == 1 else 100.0 * (count - index) / (count - 1)
        top_10 = percentile >= 90.0
        absolute_pass = bool(row["alpha_positive"] and row["trend_positive"] and row["above_ema20"])
        funding_bps = finite_number(source.get("last_funding_rate_bps"))
        premium_bps = finite_number(source.get("mark_index_premium_bps"))
        spread_bps = finite_number(source.get("futures_spread_bps"))
        spot_volume = finite_number(source.get("spot_quote_volume_24h_usdt"))
        futures_volume = finite_number(source.get("futures_quote_volume_24h_usdt"))
        funding_interval = finite_number(source.get("funding_interval_hours"))
        adl_risk = str(source.get("adl_risk", "")).upper()
        liquidity = evaluate_liquidity(
            spot_volume,
            futures_volume,
            min_spot_volume=min_spot_volume_usdt,
            min_futures_volume=min_futures_volume_usdt,
        )
        funding_24h_cost_bps = (
            funding_bps * 24.0 / funding_interval
            if funding_bps is not None and funding_interval is not None and funding_interval > 0
            else None
        )
        futures_to_spot = (
            futures_volume / spot_volume
            if futures_volume is not None and spot_volume is not None and spot_volume > 0
            else None
        )
        extreme_positive_funding = bool(
            funding_bps is not None and funding_bps > FUNDING_CROWDING_LIMIT_BPS
        )
        short_squeeze_risk = bool(
            extreme_positive_funding
            or (
                row["return_24h_pct"] >= 15.0
                and funding_bps is not None and funding_bps >= 5.0
                and premium_bps is not None and premium_bps >= 30.0
                and futures_to_spot is not None and futures_to_spot >= 5.0
                and row["spot_volume_ratio"] < 1.20
            )
        )
        contract_data_complete = bool(
            funding_bps is not None
            and premium_bps is not None
            and spread_bps is not None
            and funding_interval is not None
            and funding_interval > 0
            and spot_volume is not None
            and futures_volume is not None
            and adl_risk in {"LOW", "MIDDLE", "HIGH"}
        )
        contract_risk_reasons: list[str] = []
        if not contract_data_complete:
            contract_risk_reasons.append("合約資料不完整")
        if not liquidity["spot"]:
            contract_risk_reasons.append("現貨成交額不足")
        if not liquidity["futures"]:
            contract_risk_reasons.append("合約成交額不足")
        if extreme_positive_funding:
            contract_risk_reasons.append("正資金費率過高")
        if short_squeeze_risk:
            contract_risk_reasons.append("疑似軋空擁擠")
        if spread_bps is not None and spread_bps > 20.0:
            contract_risk_reasons.append("spread過寬")
        if premium_bps is not None and premium_bps > 100.0:
            contract_risk_reasons.append("正premium過高")
        if adl_risk == "HIGH":
            contract_risk_reasons.append("ADL高風險")
        contract_risk_pass = bool(
            contract_data_complete
            and liquidity["all"]
            and not extreme_positive_funding
            and not short_squeeze_risk
            and spread_bps is not None
            and premium_bps is not None
            and spread_bps <= 20.0
            and premium_bps <= 100.0
            and adl_risk != "HIGH"
        )
        if row["volume_breakout"]:
            trade_setup = "volume_breakout"
            entry_strategy = "突破進場"
        elif row["healthy_pullback"]:
            trade_setup = "healthy_pullback"
            entry_strategy = "回踩進場"
        else:
            trade_setup = "trend_continuation"
            entry_strategy = "回踩進場"
        output_rows.append({
            "strength_rank": index,
            "strength_percentile": format_number(percentile, 2),
            "symbol": row["symbol"],
            "signal_low_4h": row["signal_low_4h"],
            "ranking_raw_factors": {key: row[key] for key in (
                "alpha_raw", "trend_raw", "volume_confirmation_raw", "shadow_cvd_raw")},
            "ema20_slope_atr": row.get('ema20_slope_atr'),
            "resistance_levels_4h": row.get('resistance_levels_4h', []),
            "base_asset": source.get("base_asset", ""),
            "strength_score": format_number(row["strength_score"], 4),
            "strength_tiebreak_score": format_number(
                row["strength_tiebreak_score"], 6
            ),
            "alpha_z": format_number(row["alpha_z"], 4),
            "trend_z": format_number(row["trend_z"], 4),
            "volume_confirmation_z": format_number(row["volume_confirmation_z"], 4),
            "shadow_cvd_score": format_number(row["shadow_cvd_score"], 4),
            "volume_acceleration": row.get("volume_acceleration"),
            "atr_compression": row.get("atr_compression"),
            "breakout_quality": row.get("breakout_quality"),
            "alpha_raw_pct": format_number(pct_from_log(row["alpha_raw"]), 4),
            "trend_raw_pct": format_number(pct_from_log(row["trend_raw"]), 4),
            "volume_confirmation_raw": format_number(row["volume_confirmation_raw"], 6),
            "shadow_cvd_raw": format_number(row["shadow_cvd_raw"], 6),
            "net_cvd_24h_base": format_number(row["net_cvd_24h_base"], 8),
            "taker_buy_base_volume_24h": format_number(
                row["taker_buy_base_volume_24h"], 8
            ),
            "taker_ratio_24h": format_number(row["taker_ratio_24h"], 6),
            "beta_to_btc": format_number(row["beta_to_btc"], 4),
            "correlation_cluster": row["correlation_cluster"],
            "max_peer_correlation": (
                None
                if row["max_peer_correlation"] is None
                else format_number(row["max_peer_correlation"], 4)
            ),
            "return_24h_pct": format_number(row["return_24h_pct"], 4),
            "return_3d_pct": format_number(row["return_3d_pct"], 4),
            "return_7d_pct": format_number(row["return_7d_pct"], 4),
            "return_30d_pct": format_number(row["return_30d_pct"], 4),
            "close": format_number(row["close"], 10),
            "ema20": format_number(row["ema20"], 10),
            "ema50": format_number(row["ema50"], 10),
            "daily_close": format_number(row["daily_close"], 10),
            "daily_ema20": format_number(row["daily_ema20"], 10),
            "daily_ema50": format_number(row["daily_ema50"], 10),
            "four_hour_uptrend": row["four_hour_uptrend"],
            "daily_uptrend": row["daily_uptrend"],
            "spot_volume_ratio": format_number(row["spot_volume_ratio"], 4),
            "breakout_pct": format_number(row["breakout_pct"], 4),
            "breakout_volume_ratio": format_number(row["breakout_volume_ratio"], 4),
            "healthy_pullback": row["healthy_pullback"],
            "pullback_from_recent_high_pct": format_number(row["pullback_from_recent_high_pct"], 4),
            "pullback_volume_ratio": format_number(row["pullback_volume_ratio"], 4),
            "atr14": format_number(row["atr14"], 10),
            "atr14_pct": format_number(row["atr14_pct"], 4),
            "prior_high_20": format_number(row["prior_high_20"], 10),
            "vcp_contraction_ratio": format_number(row["vcp_contraction_ratio"], 6),
            "volume_dryup_ratio": format_number(row["volume_dryup_ratio"], 6),
            "ma_spread_pct": format_number(row["ma_spread_pct"], 6),
            "pivot_distance_atr": format_number(row["pivot_distance_atr"], 6),
            "support_20": format_number(row["support_20"], 10),
            "shakeout": row["shakeout"],
            "alpha_positive": row["alpha_positive"],
            "trend_positive": row["trend_positive"],
            "above_ema20": row["above_ema20"],
            "market_regime_state": market_regime["state"],
            "market_regime_not_crash": market_regime["not_crash"],
            "regime_multiplier": format_number(market_regime["multiplier"], 2),
            "absolute_strength_pass": absolute_pass,
            "top_10_percent": top_10,
            "long_candidate": bool(absolute_pass and top_10 and market_regime["not_crash"]),
            "spot_quote_volume_24h_usdt": source.get("spot_quote_volume_24h_usdt", ""),
            "futures_quote_volume_24h_usdt": source.get("futures_quote_volume_24h_usdt", ""),
            "spot_liquidity_pass": liquidity["spot"],
            "futures_liquidity_pass": liquidity["futures"],
            "liquidity_pass": liquidity["all"],
            "futures_spread_bps": source.get("futures_spread_bps", ""),
            "mark_index_premium_bps": source.get("mark_index_premium_bps", ""),
            "last_funding_rate_bps": source.get("last_funding_rate_bps", ""),
            "funding_interval_hours": source.get("funding_interval_hours", ""),
            "funding_24h_cost_bps": (
                None
                if funding_24h_cost_bps is None
                else format_number(funding_24h_cost_bps, 4)
            ),
            "adl_risk": source.get("adl_risk", ""),
            "futures_tick_size": source.get("futures_tick_size", ""),
            "futures_step_size": source.get("futures_market_step_size") or source.get("futures_step_size", ""),
            "contract_data_complete": contract_data_complete,
            "extreme_positive_funding": extreme_positive_funding,
            "short_squeeze_risk": short_squeeze_risk,
            "quality_contract_risk_pass": contract_risk_pass,
            "contract_risk_reasons": "；".join(contract_risk_reasons),
            "trade_setup": trade_setup,
            "entry_strategy": entry_strategy,
            "execution_state": "pending_enrichment",
            "execution_reasons": "等待第二階段合約資料",
            "execution_ready": False,
            "crowding_multiplier": None,
            "oi_quadrant_4h": None,
            "oi_quadrant_24h": None,
            "oi_multiplier": None,
            "oi_stop_distance_multiplier": None,
            "oi_trade_allowed": None,
            "price_change_4h_pct": None,
            "price_change_24h_pct": None,
            "oi_change_4h_pct": None,
            "oi_change_24h_pct": None,
            "open_quote_time_utc": None,
            "open_spot_bid": None,
            "open_spot_ask": None,
            "open_futures_bid": None,
            "open_futures_ask": None,
            "simulated_entry_price": None,
            "entry_slippage_bps": None,
            "exit_slippage_bps": None,
            "entry_slippage_source": None,
            "execution_model_version": None,
            "final_risk_multiplier": None,
            "entry_zone_low": None,
            "entry_zone_high": None,
            "initial_stop": None,
            "trend_invalidation": None,
            "stop_distance_pct": None,
            "stop_distance_multiplier": None,
            "risk_budget_usdt": None,
            "pre_portfolio_notional_usdt": None,
            "recommended_notional_usdt": None,
            "recommended_quantity": None,
            "portfolio_adjustment_multiplier": None,
            "estimated_loss_at_stop_usdt": None,
            "portfolio_constraint_reasons": "",
            "quality_long_pick": False,
            "quality_long_rank": None,
            "recommendation_reason": "",
            "signal_bar_close_utc": row["signal_bar_close_utc"],
        })

    eligible_quality_rows = [
        row for row in output_rows
        if row["strength_rank"] <= 50
        and row["long_candidate"]
        and row["four_hour_uptrend"]
        and row["daily_uptrend"]
        and row["quality_contract_risk_pass"]
    ]
    setup_priority = {"volume_breakout": 0, "healthy_pullback": 1, "trend_continuation": 2}
    eligible_quality_rows.sort(
        key=lambda row: (setup_priority[row["trade_setup"]], row["strength_rank"])
    )
    quality_picks = eligible_quality_rows[:QUALITY_PICK_LIMIT]
    for quality_rank, row in enumerate(quality_picks, start=1):
        row["quality_long_pick"] = True
        row["quality_long_rank"] = quality_rank
        last_funding_bps = finite_number(row["last_funding_rate_bps"])
        funding_24h_bps = finite_number(row["funding_24h_cost_bps"])
        funding_text = (
            "資金費率資料缺值"
            if last_funding_bps is None or funding_24h_bps is None
            else (
                f"單次資金費率 {last_funding_bps / 100:.4f}%、"
                f"24H估算 {funding_24h_bps / 100:.4f}%"
            )
        )
        regime_text = (
            "市場風險正常"
            if market_regime["state"] == "risk_on"
            else f"市場謹慎，風險乘數 {market_regime['multiplier']:.1f}"
        )
        if row["trade_setup"] == "volume_breakout":
            row["recommendation_reason"] = (
                f"日線與4H多頭排列；突破前20根4H高點 {row['breakout_pct']}%，"
                f"近2根現貨量為基準 {row['breakout_volume_ratio']} 倍；{funding_text}；{regime_text}。"
            )
        elif row["trade_setup"] == "healthy_pullback":
            row["recommendation_reason"] = (
                f"日線與4H多頭排列；近期突破後距高點 {row['pullback_from_recent_high_pct']}%，"
                f"回踩量縮至前段 {row['pullback_volume_ratio']} 倍並守住EMA20；{funding_text}；{regime_text}。"
            )
        else:
            row["recommendation_reason"] = (
                f"日線與4H多頭排列；Alpha {row['alpha_raw_pct']}%，"
                f"24H {row['return_24h_pct']}%，現貨量比 {row['spot_volume_ratio']}；"
                f"{funding_text}；{regime_text}，等待回踩EMA20。"
            )

    metadata = {
        "execution_id": universe_payload["metadata"].get("execution_id"),
        "generated_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "signal_bar_close_utc": output_rows[0]["signal_bar_close_utc"] if output_rows else None,
        "source_universe": universe_path.name,
        "source_universe_snapshot_utc": universe_payload["metadata"].get("snapshot_utc"),
        "requested_symbols": len(universe),
        "ranked_symbols": len(output_rows),
        "ranking_coverage_ratio": coverage_ratio,
        "excluded_symbols": analysis_errors,
        "score": {
            "alpha_weight": 0.50,
            "trend_weight": 0.35,
            "spot_volume_confirmation_weight": 0.15,
            "cross_section_normalization": "median / (1.4826 * MAD), clipped to [-4, 4]",
            "tie_break": "when clipped strength scores are equal, use the same weighted robust z-scores without clipping; symbol is only the final deterministic fallback",
            "alpha": "weighted 1d/3d/7d/30d log return minus beta * BTC log return; weights 10%/20%/30%/40%",
            "beta": "OLS on up to 360 aligned 4h log returns; minimum 120",
            "trend": "40% close-vs-EMA20 + 35% EMA20-vs-EMA50 + 25% 20-bar log-price slope * R-squared",
            "volume_confirmation": "24h log return * log1p(recent-24h average quote-volume / prior-7d median 4h quote-volume)",
            "shadow_cvd": (
                "24h normalized Spot Taker base-volume delta, robust Z-score; "
                "recorded for research only and excluded from strength_score"
            ),
            "correlation_groups": (
                f"Top {CORRELATION_CLUSTER_UNIVERSE} use {CORRELATION_LOOKBACK_BARS} "
                f"closed 4h returns; complete-link threshold {CORRELATION_CLUSTER_THRESHOLD:.2f}"
            ),
        },
        "absolute_gate": "alpha_raw > 0, trend_raw > 0, close > EMA20",
        "market_regime": {
            **market_regime,
            "rule": "risk_on/caution/crash; only severe price/return/breadth deterioration triggers crash",
            "btc_close": btc_closes[-1],
            "btc_ema20": btc_ema20,
            "btc_ema50": btc_ema50,
            "btc_return_24h_pct": btc_24h,
            "btc_return_7d_pct": btc_7d,
            "positive_24h_breadth_pct": breadth["positive_24h_ratio"] * 100.0,
            "above_ema20_breadth_pct": breadth["above_ema20_ratio"] * 100.0,
            "positive_alpha_breadth_pct": breadth["alpha_positive_ratio"] * 100.0,
        },
        "candidate_rule": "top 10% AND absolute gate AND regime != crash; apply regime_multiplier to risk",
        "quality_long_filter": {
            "source": "Top 50 strength ranking only",
            "trend": "closed 4h close > EMA20 > EMA50 with rising EMA20, and complete UTC daily close > EMA20 > EMA50 with rising EMA20",
            "crowding": "exclude positive funding > 0.1% (10 bps) and multi-signal short-squeeze risk",
            "liquidity": (
                f"spot 24h quote volume >= {min_spot_volume_usdt:.0f} USDT and "
                f"futures 24h quote volume >= {min_futures_volume_usdt:.0f} USDT"
            ),
            "contract_risk": "complete risk snapshot, spread <= 20 bps, positive premium <= 100 bps, ADL risk not HIGH",
            "setup_priority": ["volume_breakout", "healthy_pullback", "trend_continuation"],
            "pipeline_finalization": "preliminary candidates are re-filtered after OI, basis, funding and target-notional depth enrichment",
            "strength_score_unchanged": True,
            "shadow_cvd_affects_strength_score": False,
        },
        "data_quality": {
            "minimum_ranking_coverage_ratio": MIN_RANKING_COVERAGE,
            "actual_ranking_coverage_ratio": coverage_ratio,
            "all_signal_bars_aligned": len({row["signal_bar_close_utc"] for row in output_rows}) == 1,
        },
        "quality_long_pick_count": len(quality_picks),
    }
    strategy_config = {
        "score": metadata["score"],
        "absolute_gate": metadata["absolute_gate"],
        "candidate_rule": metadata["candidate_rule"],
        "quality_long_filter": metadata["quality_long_filter"],
        "funding_crowding_limit_bps": FUNDING_CROWDING_LIMIT_BPS,
        "minimum_spot_volume_usdt": min_spot_volume_usdt,
        "minimum_futures_volume_usdt": min_futures_volume_usdt,
        "minimum_ranking_coverage": MIN_RANKING_COVERAGE,
    }
    metadata["versions"] = version_metadata(strategy_config)
    return metadata, output_rows


def write_outputs(output_dir: Path, metadata: dict[str, Any], rows: list[dict[str, Any]]) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    csv_path = output_dir / "binance_strength_ranking.csv"
    json_path = output_dir / "binance_strength_ranking.json"
    atomic_write_csv(csv_path, CSV_FIELDS, rows)
    atomic_write_json(json_path, {"metadata": metadata, "ranking": rows})

    for size in (10, 20, 50):
        selected = rows[:size]
        atomic_write_text(
            output_dir / f"tradingview_strength_top{size}.txt",
            ",".join(f"BINANCE:{row['symbol']}.P" for row in selected) + "\n",
        )
    candidates = [row for row in rows if row["long_candidate"]]
    atomic_write_text(
        output_dir / "tradingview_strength_long_candidates.txt",
        ",".join(f"BINANCE:{row['symbol']}.P" for row in candidates) + "\n",
    )
    quality_picks = sorted(
        (row for row in rows if row["quality_long_pick"]),
        key=lambda row: int(row["quality_long_rank"]),
    )
    quality_csv_path = output_dir / "binance_quality_long_picks.csv"
    atomic_write_csv(quality_csv_path, CSV_FIELDS, quality_picks)
    atomic_write_json(
        output_dir / "binance_quality_long_picks.json",
        {"metadata": metadata, "picks": quality_picks},
    )
    atomic_write_text(
        output_dir / "tradingview_quality_long_picks.txt",
        ",".join(f"BINANCE:{row['symbol']}.P" for row in quality_picks) + "\n",
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--universe", type=Path, default=Path("data/binance_universe.json"))
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    parser.add_argument(
        "--previous-ranking",
        type=Path,
        help="Optional prior ranking JSON used for one-step crash recovery hysteresis.",
    )
    parser.add_argument("--bars", type=int, default=500)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--min-spot-volume-usdt", type=float, default=DEFAULT_MIN_SPOT_VOLUME_USDT)
    parser.add_argument("--min-futures-volume-usdt", type=float, default=DEFAULT_MIN_FUTURES_VOLUME_USDT)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.universe.exists():
        raise SystemExit(f"universe not found: {args.universe}; run build_binance_universe.py first")
    if not 220 <= args.bars <= 1000:
        raise SystemExit("--bars must be between 220 and 1000")
    if not 1 <= args.workers <= 16:
        raise SystemExit("--workers must be between 1 and 16")
    if args.min_spot_volume_usdt < 0 or args.min_futures_volume_usdt < 0:
        raise SystemExit("liquidity thresholds must be >= 0")
    previous_state = None
    if args.previous_ranking and args.previous_ranking.exists():
        try:
            previous_payload = json.loads(args.previous_ranking.read_text(encoding="utf-8"))
            previous_state = previous_payload.get("metadata", {}).get("market_regime", {}).get("state")
        except (json.JSONDecodeError, OSError):
            previous_state = None
    metadata, rows = build_ranking(
        args.universe,
        args.bars,
        args.workers,
        previous_regime_state=previous_state,
        min_spot_volume_usdt=args.min_spot_volume_usdt,
        min_futures_volume_usdt=args.min_futures_volume_usdt,
    )
    write_outputs(args.output_dir, metadata, rows)
    candidates = sum(bool(row["long_candidate"]) for row in rows)
    quality_picks = sum(bool(row["quality_long_pick"]) for row in rows)
    print(
        f"ranked {len(rows)} symbols; {candidates} pass top-10%, absolute-strength, "
        f"and market-regime gates; regime={metadata['market_regime']['state']} "
        f"(risk x{metadata['market_regime']['multiplier']}); {quality_picks} quality long picks; "
        f"signal bar {metadata['signal_bar_close_utc']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
