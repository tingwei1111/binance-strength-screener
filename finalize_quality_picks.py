#!/usr/bin/env python3
"""Finalize quality-long picks after derivative enrichment.

The spot strength score is never changed. Derivative data decides whether an
otherwise eligible setup is normal, caution, or blocked, and scales the
reference risk plan separately.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_UP
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from execution_model import model_long_entry, model_long_exit
from margin_risk import margin_safety
from pending_execution import PENDING_STATE_FILE, arm_candidates
from pre_breakout import build_watchlist, write_outputs as write_pre_breakout_outputs
from pipeline_utils import parse_utc, version_metadata
from rank_binance_strength import finite_number, write_outputs
from strategy_policy import CURRENT_STRATEGY_VERSION, exit_policy_for_version


TAIPEI = ZoneInfo("Asia/Taipei")
QUALITY_PICK_LIMIT = 5
DEFAULT_RISK_BUDGET_USDT = 100.0
DEFAULT_PORTFOLIO_NOTIONAL_CAP_USDT = 10_000.0
DEFAULT_BTC_BETA_NOTIONAL_CAP_USDT = 10_000.0
DEFAULT_SINGLE_SYMBOL_WEIGHT_CAP = 0.30
DEFAULT_CORRELATION_CLUSTER_WEIGHT_CAP = 0.50

REASON_LABELS = {
    "ADL_HIGH": "ADL 高風險",
    "TARGET_DEPTH_INSUFFICIENT": "目標名目深度不足",
    "SPREAD_GT_20BPS": "價差超過 20 bps",
    "PREMIUM_GT_100BPS": "正溢價超過 100 bps",
    "FUNDING_EVENT_GT_10BPS": "單次正資金費率超過 10 bps",
    "ABS_FUNDING_24H_GT_20BPS": "24H 資金費率絕對值過高",
    "ABS_BASIS_GT_50BPS": "Basis 絕對值過高",
    "OI_AND_PRICE_ACCELERATION": "OI 與價格同步加速",
    "TARGET_SLIPPAGE_GT_10BPS": "目標名目滑價超過 10 bps",
    "PARTIAL_ENRICHMENT": "第二階段合約資料不完整",
    "OI_A_HEALTHY_LONG_BUILDUP": "OI/價格健康增倉",
    "OI_B_SHORT_SQUEEZE": "OI/價格顯示軋空",
    "OI_C_SHORT_BUILDUP_BLOCK": "OI/價格顯示空頭增倉",
    "OI_D_HEALTHY_PULLBACK": "OI下降且為健康回踩",
    "OI_D_UNCONFIRMED_PULLBACK_BLOCK": "OI下降但非健康回踩",
    "OI_PRICE_NEUTRAL": "OI/價格方向中性",
    "OI_PRICE_DATA_UNAVAILABLE": "OI/價格資料不足",
    "PORTFOLIO_SINGLE_SYMBOL_CAP": "觸及單幣上限",
    "PORTFOLIO_GROSS_CAP": "觸及組合總名目上限",
    "PORTFOLIO_CORRELATION_CAP": "觸及高相關群組上限",
    "PORTFOLIO_BTC_BETA_CAP": "觸及組合 BTC beta 上限",
}


def decimal_increment(value: Any) -> Decimal | None:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return result if result.is_finite() and result > 0 else None


def format_increment(value: float, increment: Any, *, round_up: bool = False) -> float:
    step = decimal_increment(increment)
    if step is None:
        return round(value, 10)
    rounded = (
        Decimal(str(value)) / step
    ).to_integral_value(rounding=ROUND_UP if round_up else ROUND_DOWN) * step
    return float(rounded)


def schedule_observation(
    started_utc: str,
    expected_local_time: str | None,
    *,
    warning_minutes: float = 5.0,
) -> dict[str, Any]:
    started = parse_utc(started_utc).astimezone(TAIPEI)
    if not expected_local_time:
        return {
            "mode": "manual",
            "started_taipei": started.isoformat(),
            "expected_local_time": None,
            "lateness_minutes": None,
            "late_warning": False,
        }
    try:
        expected_clock = datetime.strptime(
            expected_local_time,
            "%H:%M:%S" if expected_local_time.count(":") == 2 else "%H:%M",
        ).time()
    except ValueError as exc:
        raise ValueError("expected local time must use HH:MM or HH:MM:SS") from exc
    expected = datetime.combine(started.date(), expected_clock, tzinfo=TAIPEI)
    lateness = max(0.0, (started - expected).total_seconds() / 60.0)
    return {
        "mode": "scheduled",
        "started_taipei": started.isoformat(),
        "expected_taipei": expected.isoformat(),
        "expected_local_time": expected_local_time,
        "lateness_minutes": round(lateness, 2),
        "warning_threshold_minutes": warning_minutes,
        "late_warning": lateness > warning_minutes,
    }


def translated_reasons(reasons: Any) -> str:
    if not isinstance(reasons, list):
        return ""
    return "；".join(REASON_LABELS.get(str(reason), str(reason)) for reason in reasons)


def base_quality_eligible(row: dict[str, Any]) -> bool:
    return bool(
        int(row.get("strength_rank") or 999999) <= 50
        and row.get("long_candidate") is True
        and row.get("four_hour_uptrend") is True
        and row.get("daily_uptrend") is True
        and row.get("quality_contract_risk_pass") is True
    )


def execution_state(
    derivative: dict[str, Any] | None,
) -> tuple[str, float, list[str]]:
    if not derivative:
        return "blocked", 0.0, ["SECOND_STAGE_MISSING"]
    reasons = [str(reason) for reason in derivative.get("crowding_reasons", [])]
    if derivative.get("data_complete") is not True:
        if "PARTIAL_ENRICHMENT" not in reasons:
            reasons.append("PARTIAL_ENRICHMENT")
        return "blocked", 0.0, reasons
    state = str(derivative.get("crowding_state") or "caution")
    multiplier = finite_number(derivative.get("crowding_multiplier"))
    if state == "blocked" or multiplier is None or multiplier <= 0:
        return "blocked", 0.0, reasons
    if state == "normal":
        return "normal", min(1.0, multiplier), reasons
    return "caution", min(0.5, multiplier), reasons


def validate_final_entry(row: dict[str, Any], derivative: dict[str, Any]) -> None:
    """Fail closed; size from fill and rounded stop, including conservative costs.

    A 15m confirmation must be supplied by a verified closed-bar producer.
    Missing confirmation is deliberately not inferred from the 4h setup.
    """
    fill = finite_number(row.get("simulated_entry_price")) or 0.0
    stop = finite_number(row.get("initial_stop")) or 0.0
    low = finite_number(row.get("entry_zone_low")) or 0.0
    high = finite_number(row.get("entry_zone_high")) or 0.0
    slip = finite_number(row.get("entry_slippage_bps"))
    state = "invalidated"
    try:
        quote_time = parse_utc(str(row.get("execution_quote_time_utc")))
        depth_time = parse_utc(str(derivative.get("depth_observed_utc")))
        from datetime import timezone
        age = (datetime.now(timezone.utc) - depth_time).total_seconds()
        fresh = 0 <= age <= 60 and abs((depth_time - quote_time).total_seconds()) <= 5
    except (ValueError, TypeError, AttributeError):
        fresh = False
    if fill > stop > 0 and low > 0 and high >= low:
        if fill > high:
            state = "waiting_pullback"
        elif fill < low:
            state = "waiting_entry_zone"
        elif fill >= low:
            state = "waiting_15m_confirmation"
            if fresh and slip is not None and 0 <= slip <= 20:
                if derivative.get("entry_15m_confirmed") is True:
                    state = "ready"
    if row.get("liquidation_safe") is False:
        state = "rejected_margin"
    row["entry_status"] = state
    row["execution_ready"] = state == "ready"
    row["quote_depth_valid"] = fresh
    if fill <= stop or stop <= 0:
        row.update(recommended_quantity=0.0, recommended_notional_usdt=0.0)
        return
    # 10bps round-trip fees plus at least 15bps adverse stop execution.
    exit_bps = max(15.0, finite_number(row.get("exit_slippage_bps")) or 0.0)
    loss_per_unit = fill - stop + fill * (10.0 + exit_bps) / 10000.0
    budget = finite_number(row.get("risk_budget_usdt")) or 0.0
    cap = finite_number(row.get("recommended_notional_usdt")) or 0.0
    quantity = min(cap / fill, budget / loss_per_unit)
    quantity = float(format_increment(quantity, row.get("futures_step_size")))
    row.update(recommended_quantity=quantity,
               recommended_notional_usdt=quantity * fill,
               estimated_loss_at_stop_usdt=quantity * loss_per_unit,
               stop_distance_pct=(fill - stop) / fill * 100.0)


def build_execution_plan(
    row: dict[str, Any],
    *,
    crowding_multiplier: float,
    risk_budget_usdt: float,
    target_notional_usdt: float,
    stop_distance_multiplier: float = 1.0,
    assumed_leverage: float = 1.0,
    maintenance_margin_rate: float = 0.005,
    minimum_liquidation_buffer_pct: float = 0.5,
    sizing_trace: dict[str, Any] | None = None,
) -> dict[str, Any]:
    close = finite_number(row.get("close"))
    ema20 = finite_number(row.get("ema20"))
    ema50 = finite_number(row.get("ema50"))
    atr14 = finite_number(row.get("atr14"))
    prior_high = finite_number(row.get("prior_high_20"))
    regime_multiplier = finite_number(row.get("regime_multiplier"))
    if (
        close is None
        or ema20 is None
        or ema50 is None
        or atr14 is None
        or regime_multiplier is None
        or min(close, ema20, ema50, atr14) <= 0
    ):
        raise ValueError(f"{row.get('symbol')} lacks valid price/ATR inputs")

    setup = str(row.get("trade_setup") or "trend_continuation")
    if setup == "volume_breakout" and prior_high is not None and prior_high > 0:
        entry_low = max(ema20, prior_high - 0.15 * atr14)
        entry_high = min(close, prior_high + 0.35 * atr14)
        stop_anchor = min(ema20, prior_high)
    elif setup == "healthy_pullback":
        entry_low = max(ema20, close - 0.50 * atr14)
        entry_high = min(close, ema20 + 0.50 * atr14)
        stop_anchor = ema20
    else:
        entry_low = ema20
        entry_high = min(close, ema20 + 0.50 * atr14)
        stop_anchor = ema20
    if entry_high < entry_low:
        entry_high = entry_low

    initial_stop = max(0.0, min(stop_anchor - atr14, entry_low - 0.50 * atr14))
    entry_mid = (entry_low + entry_high) / 2.0
    if not 0 < stop_distance_multiplier <= 1.0:
        raise ValueError("stop distance multiplier must be in (0, 1]")
    # Quadrant B (short squeeze) tightens the protective distance while keeping
    # the entry zone unchanged.  The risk-sized notional is recalculated below.
    initial_stop = entry_mid - (entry_mid - initial_stop) * stop_distance_multiplier
    stop_distance_pct = (entry_mid - initial_stop) / entry_mid * 100.0
    if not math.isfinite(stop_distance_pct) or stop_distance_pct <= 0:
        raise ValueError(f"{row.get('symbol')} produced an invalid stop distance")
    margin = margin_safety(
        entry_mid,
        initial_stop,
        leverage=assumed_leverage,
        maintenance_margin_rate=maintenance_margin_rate,
        minimum_buffer_pct=minimum_liquidation_buffer_pct,
    )

    final_multiplier = max(0.0, min(1.0, regime_multiplier * crowding_multiplier))
    effective_budget = risk_budget_usdt * final_multiplier
    risk_based_notional = effective_budget / (stop_distance_pct / 100.0)
    risk_cap = target_notional_usdt * final_multiplier
    recommended_notional = min(risk_based_notional, risk_cap)
    if sizing_trace is not None:
        sizing_trace.update(
            risk_at_initial_stop_usdt=risk_based_notional,
            scaled_symbol_target_usdt=risk_cap,
        )
    recommended_quantity = recommended_notional / entry_mid if entry_mid > 0 else 0.0

    tick = row.get("futures_tick_size")
    step = row.get("futures_step_size")
    return {
        "final_risk_multiplier": round(final_multiplier, 4),
        "entry_zone_low": format_increment(entry_low, tick),
        "entry_zone_high": format_increment(entry_high, tick, round_up=True),
        "initial_stop": format_increment(initial_stop, tick),
        "trend_invalidation": format_increment(ema50, tick),
        "stop_distance_pct": round(stop_distance_pct, 4),
        "reference_risk_budget_usdt": risk_budget_usdt,
        "effective_risk_budget_usdt": effective_budget,
        "risk_budget_usdt": effective_budget,
        "pre_portfolio_notional_usdt": round(recommended_notional, 2),
        "recommended_notional_usdt": round(recommended_notional, 2),
        "recommended_quantity": format_increment(recommended_quantity, step),
        "portfolio_adjustment_multiplier": None,
        "estimated_loss_at_stop_usdt": None,
        "portfolio_constraint_reasons": "",
        "stop_distance_multiplier": stop_distance_multiplier,
        **margin,
    }


def allocation_priority(row: dict[str, Any]) -> tuple[int, int, int]:
    return (
        {"normal": 0, "caution": 1}.get(str(row.get("execution_state")), 9),
        {"volume_breakout": 0, "healthy_pullback": 1, "trend_continuation": 2}.get(
            str(row.get("trade_setup")), 9),
        int(row.get("strength_rank") or 999999),
    )


def allocate_portfolio(
    candidates: list[dict[str, Any]],
    *,
    limit: int,
    portfolio_notional_cap_usdt: float,
    btc_beta_notional_cap_usdt: float,
    single_symbol_weight_cap: float,
    correlation_cluster_weight_cap: float,
    sizing_traces: dict[str, dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Allocate picks sequentially while enforcing portfolio-level risk caps."""
    if portfolio_notional_cap_usdt <= 0 or btc_beta_notional_cap_usdt <= 0:
        raise ValueError("portfolio notional and BTC beta caps must be positive")
    if not 0 < single_symbol_weight_cap <= 1:
        raise ValueError("single-symbol weight cap must be in (0, 1]")
    if not 0 < correlation_cluster_weight_cap <= 1:
        raise ValueError("correlation-cluster weight cap must be in (0, 1]")

    single_cap = portfolio_notional_cap_usdt * single_symbol_weight_cap
    cluster_cap = portfolio_notional_cap_usdt * correlation_cluster_weight_cap
    gross_notional = 0.0
    beta_notional = 0.0
    cluster_notionals: dict[str, float] = {}
    skipped_for_capacity: list[str] = []
    picks: list[dict[str, Any]] = []

    for row in candidates:
        raw_notional = finite_number(row.get("pre_portfolio_notional_usdt"))
        if raw_notional is None or raw_notional <= 0:
            continue
        cluster = str(row.get("correlation_cluster") or row.get("symbol") or "unknown")
        beta = finite_number(row.get("beta_to_btc"))
        absolute_beta = abs(beta) if beta is not None else 1.0
        gross_remaining = max(0.0, portfolio_notional_cap_usdt - gross_notional)
        cluster_remaining = max(
            0.0, cluster_cap - cluster_notionals.get(cluster, 0.0)
        )
        beta_remaining = max(0.0, btc_beta_notional_cap_usdt - beta_notional)
        beta_allowed = (
            beta_remaining / absolute_beta if absolute_beta > 1e-12 else math.inf
        )
        caps = {
            "PORTFOLIO_SINGLE_SYMBOL_CAP": single_cap,
            "PORTFOLIO_GROSS_CAP": gross_remaining,
            "PORTFOLIO_CORRELATION_CAP": cluster_remaining,
            "PORTFOLIO_BTC_BETA_CAP": beta_allowed,
        }
        allocated = min(raw_notional, *caps.values())
        allocated = math.floor(max(0.0, allocated) * 100.0 + 1e-9) / 100.0
        if sizing_traces is not None:
            sizing_traces[str(row["symbol"])] = {
                "headroom_usdt": {"requested": raw_notional, **caps},
                "allocated_before_fill_usdt": allocated,
            }
        reasons = [
            code for code, cap in caps.items() if cap + 0.005 < raw_notional
        ]
        if allocated <= 0:
            row["recommended_notional_usdt"] = 0.0
            row["recommended_quantity"] = 0.0
            row["portfolio_adjustment_multiplier"] = 0.0
            row["estimated_loss_at_stop_usdt"] = 0.0
            row["portfolio_constraint_reasons"] = "；".join(reasons)
            skipped_for_capacity.append(str(row.get("symbol")))
            continue

        entry_low = finite_number(row.get("entry_zone_low"))
        entry_high = finite_number(row.get("entry_zone_high"))
        if entry_low is None or entry_high is None or min(entry_low, entry_high) <= 0:
            raise ValueError(f"{row.get('symbol')} lacks a valid entry zone")
        entry_mid = (entry_low + entry_high) / 2.0
        quantity = allocated / entry_mid
        stop_distance_pct = finite_number(row.get("stop_distance_pct")) or 0.0
        row["recommended_notional_usdt"] = round(allocated, 2)
        row["recommended_quantity"] = format_increment(
            quantity, row.get("futures_step_size")
        )
        row["portfolio_adjustment_multiplier"] = round(
            allocated / raw_notional, 4
        )
        row["estimated_loss_at_stop_usdt"] = round(
            allocated * stop_distance_pct / 100.0, 2
        )
        row["portfolio_constraint_reasons"] = "；".join(reasons)

        gross_notional += allocated
        beta_notional += allocated * absolute_beta
        cluster_notionals[cluster] = cluster_notionals.get(cluster, 0.0) + allocated
        picks.append(row)
        if len(picks) >= limit:
            break

    summary = {
        "portfolio_notional_cap_usdt": round(portfolio_notional_cap_usdt, 2),
        "allocated_gross_notional_usdt": round(gross_notional, 2),
        "btc_beta_notional_cap_usdt": round(btc_beta_notional_cap_usdt, 2),
        "allocated_abs_btc_beta_notional_usdt": round(beta_notional, 2),
        "single_symbol_weight_cap": single_symbol_weight_cap,
        "correlation_cluster_weight_cap": correlation_cluster_weight_cap,
        "correlation_cluster_notionals_usdt": {
            cluster: round(notional, 2)
            for cluster, notional in sorted(cluster_notionals.items())
        },
        "skipped_for_capacity": skipped_for_capacity,
        "selected_count": len(picks),
        "allocation_order": "derivative state, setup quality, then strength rank",
        "beta_measure": "sum(abs(beta_to_btc) * allocated_notional)",
    }
    return picks, summary


def recommendation_reason(row: dict[str, Any]) -> str:
    funding = finite_number(row.get("last_funding_rate_bps"))
    funding_24h = finite_number(row.get("funding_24h_cost_bps"))
    funding_text = (
        "資金費率資料缺值"
        if funding is None
        else f"單次資金費率 {funding / 100:.4f}%、24H估算 {(funding_24h or 0.0) / 100:.4f}%"
    )
    if row.get("trade_setup") == "volume_breakout":
        setup_text = (
            f"突破前20根4H高點 {row.get('breakout_pct')}%，"
            f"近2根現貨量為基準 {row.get('breakout_volume_ratio')} 倍"
        )
    elif row.get("trade_setup") == "healthy_pullback":
        setup_text = (
            f"近期突破後距高點 {row.get('pullback_from_recent_high_pct')}%，"
            f"回踩量縮至前段 {row.get('pullback_volume_ratio')} 倍並守住 EMA20"
        )
    else:
        setup_text = (
            f"Alpha {row.get('alpha_raw_pct')}%，24H {row.get('return_24h_pct')}%，"
            f"現貨量比 {row.get('spot_volume_ratio')}，等待回踩 EMA20"
        )
    state_text = "合約正常" if row.get("execution_state") == "normal" else "合約謹慎"
    return (
        f"日線與4H多頭排列；{setup_text}；{funding_text}；{state_text}，"
        f"總風險乘數 {row.get('final_risk_multiplier')}。"
    )


def finalize_quality_picks(
    ranking_payload: dict[str, Any],
    enrichment_payload: dict[str, Any],
    *,
    risk_budget_usdt: float,
    target_notional_usdt: float,
    pipeline_started_utc: str,
    portfolio_notional_cap_usdt: float = DEFAULT_PORTFOLIO_NOTIONAL_CAP_USDT,
    btc_beta_notional_cap_usdt: float = DEFAULT_BTC_BETA_NOTIONAL_CAP_USDT,
    single_symbol_weight_cap: float = DEFAULT_SINGLE_SYMBOL_WEIGHT_CAP,
    correlation_cluster_weight_cap: float = DEFAULT_CORRELATION_CLUSTER_WEIGHT_CAP,
    expected_local_time: str | None = None,
    lateness_warning_minutes: float = 5.0,
    assumed_leverage: float = 1.0,
    maintenance_margin_rate: float = 0.005,
    minimum_liquidation_buffer_pct: float = 0.5,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    metadata = ranking_payload["metadata"]
    rows = ranking_payload.get("ranking", [])
    derivative_metadata = enrichment_payload.get("metadata", {})
    derivatives = {
        str(row["symbol"]): row for row in enrichment_payload.get("symbols", [])
    }
    if derivative_metadata.get("source_signal_bar_close_utc") != metadata.get(
        "signal_bar_close_utc"
    ):
        raise ValueError("derivative enrichment and ranking signal bars are not aligned")

    candidates: list[dict[str, Any]] = []
    for row in rows:
        row["quality_long_pick"] = False
        row["quality_long_rank"] = None
        row["recommendation_reason"] = ""
        row["portfolio_adjustment_multiplier"] = None
        row["estimated_loss_at_stop_usdt"] = None
        row["portfolio_constraint_reasons"] = ""
        derivative = derivatives.get(str(row["symbol"]))
        if derivative:
            for field in (
                "oi_quadrant_4h", "oi_quadrant_24h", "oi_multiplier",
                "oi_stop_distance_multiplier", "oi_trade_allowed",
                "price_change_4h_pct", "price_change_24h_pct",
                "oi_change_4h_pct", "oi_change_24h_pct",
                "open_quote_time_utc", "open_spot_bid", "open_spot_ask",
                "open_futures_bid", "open_futures_ask",
                "simulated_entry_price", "entry_slippage_bps",
                "exit_slippage_bps", "entry_slippage_source",
                "execution_model_version",
            ):
                row[field] = derivative.get(field)
        if not base_quality_eligible(row):
            row["execution_state"] = "not_eligible"
            row["execution_reasons"] = str(row.get("contract_risk_reasons") or "")
            row["execution_ready"] = False
            continue

        state, crowding_multiplier, reasons = execution_state(derivative)
        row["execution_state"] = state
        row["execution_reasons"] = translated_reasons(reasons)
        row["execution_ready"] = state in {"normal", "caution"}
        row["crowding_multiplier"] = round(crowding_multiplier, 2)
        if not row["execution_ready"]:
            continue
        row.update(
            build_execution_plan(
                row,
                crowding_multiplier=crowding_multiplier,
                risk_budget_usdt=risk_budget_usdt,
                target_notional_usdt=target_notional_usdt,
                stop_distance_multiplier=(
                    finite_number((derivative or {}).get("oi_stop_distance_multiplier"))
                    or 1.0
                ),
                assumed_leverage=assumed_leverage,
                maintenance_margin_rate=maintenance_margin_rate,
                minimum_liquidation_buffer_pct=minimum_liquidation_buffer_pct,
            )
        )
        candidates.append(row)

    candidates.sort(key=allocation_priority)
    picks, portfolio_summary = allocate_portfolio(
        candidates,
        limit=QUALITY_PICK_LIMIT,
        portfolio_notional_cap_usdt=portfolio_notional_cap_usdt,
        btc_beta_notional_cap_usdt=btc_beta_notional_cap_usdt,
        single_symbol_weight_cap=single_symbol_weight_cap,
        correlation_cluster_weight_cap=correlation_cluster_weight_cap,
    )
    for quality_rank, row in enumerate(picks, start=1):
        derivative = derivatives.get(str(row["symbol"]), {})
        allocated_notional = finite_number(row.get("recommended_notional_usdt"))
        ask1 = finite_number(derivative.get("open_futures_ask"))
        bid1 = finite_number(derivative.get("open_futures_bid"))
        # Use the same depth snapshot for best quote and VWAP, preserving the
        # original opening snapshot separately for research/audit purposes.
        asks = derivative.get("depth_top5_asks") or []
        bids = derivative.get("depth_top5_bids") or []
        if asks and bids:
            ask1, bid1 = float(asks[0][0]), float(bids[0][0])
            row["execution_quote_time_utc"] = derivative.get("depth_observed_utc")
        if allocated_notional and ask1 and bid1:
            depth_payload = {
                "asks": derivative.get("depth_top5_asks") or [],
                "bids": derivative.get("depth_top5_bids") or [],
            }
            entry_fill = model_long_entry(
                ask1=ask1,
                depth_payload=depth_payload,
                requested_notional=allocated_notional,
                strength_rank=int(row.get("strength_rank") or 999999),
            )
            exit_fill = model_long_exit(
                bid1=bid1,
                depth_payload=depth_payload,
                requested_notional=allocated_notional,
                strength_rank=int(row.get("strength_rank") or 999999),
            )
            row.update(
                {
                    "simulated_entry_price": entry_fill.fill_price,
                    "entry_slippage_bps": entry_fill.slippage_bps,
                    "exit_slippage_bps": exit_fill.slippage_bps,
                    "entry_slippage_source": entry_fill.source,
                    "execution_model_version": entry_fill.model_version,
                }
            )
        validate_final_entry(row, derivative)
        # The scan publishes plans. A separate fresh watcher observation is
        # required even when the scan's transient quote passed every check.
        if row['execution_ready']:
            row.update(execution_ready=False, entry_status='waiting_15m_confirmation')
        row["quality_long_pick"] = row["execution_ready"]
        row["quality_long_rank"] = quality_rank
        row["recommendation_reason"] = recommendation_reason(row)

    picks = [row for row in picks if row["execution_ready"]]
    selected_symbols = {row["symbol"] for row in picks}
    for row in candidates:
        if row["symbol"] not in selected_symbols:
            row["execution_ready"] = False
    for quality_rank, row in enumerate(picks, start=1):
        row["quality_long_rank"] = quality_rank
    portfolio_summary["selected_count"] = len(picks)
    portfolio_summary["allocated_gross_notional_usdt"] = sum(float(r["recommended_notional_usdt"]) for r in picks)
    portfolio_summary["allocated_abs_btc_beta_notional_usdt"] = sum(float(r["recommended_notional_usdt"]) * abs(finite_number(r.get("beta_to_btc")) or 0.0) for r in picks)
    portfolio_summary["correlation_cluster_notionals_usdt"] = {}
    for row in picks:
        cluster = str(row.get("correlation_cluster"))
        totals = portfolio_summary["correlation_cluster_notionals_usdt"]
        totals[cluster] = totals.get(cluster, 0.0) + float(row["recommended_notional_usdt"])
    state_counts = {"normal": 0, "caution": 0, "blocked": 0}
    for derivative in derivatives.values():
        state = str(derivative.get("crowding_state") or "caution")
        if state not in state_counts:
            state = "caution"
        state_counts[state] += 1
    metadata["quality_long_pick_count"] = len(picks)
    metadata["quality_long_filter"]["second_stage"] = (
        "exclude incomplete or blocked enrichment; prioritize normal before caution; "
        "apply regime_multiplier * crowding_multiplier only to risk sizing"
    )
    metadata["quality_long_filter"]["execution_plan"] = (
        "ATR14 reference entry zone and initial stop; risk notional is capped by "
        "target_notional * regime * crowding multiplier"
    )
    metadata["derivative_enrichment"] = {
        "requested_symbols": int(derivative_metadata.get("requested_symbols") or 0),
        "complete_symbols": int(derivative_metadata.get("complete_symbols") or 0),
        "coverage_ratio": finite_number(derivative_metadata.get("coverage_ratio")) or 0.0,
        "crowding_state_counts": state_counts,
        "oi_price_rule": "4h and 24h aligned futures-price/OI quadrants; final contract multiplier is min(base crowding, oi_multiplier)",
        "target_notional_usdt": target_notional_usdt,
    }
    metadata["risk_plan"] = {
        "reference_risk_budget_usdt": risk_budget_usdt,
        "per_symbol_target_notional_cap_usdt": target_notional_usdt,
        "position_formula": "first min(risk_budget / stop_distance_pct, per-symbol target_notional * regime * crowding), then apply single-symbol, gross, correlation-cluster and BTC-beta portfolio caps",
        "leverage_note": "assumed leverage is a research safety gate only; verify account-specific liquidation remains beyond the strategy stop before live execution",
        "assumed_leverage": assumed_leverage,
        "maintenance_margin_rate": maintenance_margin_rate,
        "minimum_liquidation_buffer_pct": minimum_liquidation_buffer_pct,
        "liquidation_model": "conservative isolated-long approximation; replace with signed Binance leverageBracket before live execution",
    }
    metadata["portfolio_risk"] = portfolio_summary
    metadata["exit_policy"] = exit_policy_for_version(CURRENT_STRATEGY_VERSION)
    metadata["schedule"] = schedule_observation(
        pipeline_started_utc,
        expected_local_time,
        warning_minutes=lateness_warning_minutes,
    )
    prior_versions = metadata.get("versions", {})
    metadata["versions"] = version_metadata(
        {
            "ranking_strategy_config_hash": prior_versions.get(
                "strategy_config_hash"
            ),
            "entry_timing_policy": "timing-v3: fixed zones and stop; closed confirmation held under level/freshness checks for <60m; no rollover; expiry at original signal+4h",
            "exit_policy": metadata["exit_policy"],
            "pending_risk_budget_cap_usdt": 50.0,
            "liquidity_ranking_policy": "full-universe primary; liquid-universe robust ranking comparison only",
            "risk_plan": metadata["risk_plan"],
            "portfolio_risk_limits": {
                "portfolio_notional_cap_usdt": portfolio_notional_cap_usdt,
                "btc_beta_notional_cap_usdt": btc_beta_notional_cap_usdt,
                "single_symbol_weight_cap": single_symbol_weight_cap,
                "correlation_cluster_weight_cap": correlation_cluster_weight_cap,
            },
        }
    )
    return metadata, rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--ranking", type=Path, default=Path("data/binance_strength_ranking.json")
    )
    parser.add_argument(
        "--enrichment", type=Path, default=Path("data/binance_derivatives_top50.json")
    )
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    parser.add_argument("--previous-pending", type=Path,
                        help="Previous committed pending state, used only for bounded v3 rollover.")
    parser.add_argument("--previous-commit", type=Path,
                        help="Publication receipt belonging to --previous-pending.")
    parser.add_argument("--risk-budget-usdt", type=float, default=DEFAULT_RISK_BUDGET_USDT)
    parser.add_argument("--target-notional-usdt", type=float, default=10_000.0)
    parser.add_argument(
        "--portfolio-notional-cap-usdt",
        type=float,
        default=DEFAULT_PORTFOLIO_NOTIONAL_CAP_USDT,
    )
    parser.add_argument(
        "--btc-beta-notional-cap-usdt",
        type=float,
        default=DEFAULT_BTC_BETA_NOTIONAL_CAP_USDT,
    )
    parser.add_argument(
        "--single-symbol-weight-cap",
        type=float,
        default=DEFAULT_SINGLE_SYMBOL_WEIGHT_CAP,
    )
    parser.add_argument(
        "--correlation-cluster-weight-cap",
        type=float,
        default=DEFAULT_CORRELATION_CLUSTER_WEIGHT_CAP,
    )
    parser.add_argument("--pipeline-started-utc", required=True)
    parser.add_argument("--expected-local-time")
    parser.add_argument("--lateness-warning-minutes", type=float, default=5.0)
    parser.add_argument("--assumed-leverage", type=float, default=1.0)
    parser.add_argument("--maintenance-margin-rate", type=float, default=0.005)
    parser.add_argument("--minimum-liquidation-buffer-pct", type=float, default=0.5)
    return parser.parse_args()


def load_rollover_source(pending_path: Path | None, commit_path: Path | None) -> tuple[dict[str, Any] | None, str]:
    """A missing or mismatched publication can never extend a plan's life."""
    if pending_path is None and commit_path is None:
        return None, "NO_PREVIOUS_PUBLICATION"
    if pending_path is None or commit_path is None:
        return None, "PREVIOUS_PUBLICATION_INCOMPLETE"
    try:
        pending_bytes = pending_path.read_bytes()
        previous = json.loads(pending_bytes)
        commit = json.loads(commit_path.read_text(encoding="utf-8"))
        artifact = commit.get('artifacts', {}).get(PENDING_STATE_FILE, {})
        if (commit.get('status') != 'committed'
                or not previous.get("execution_id") or previous["execution_id"] != commit.get("execution_id")
                or not previous.get('signal_bar_close_utc')
                or previous['signal_bar_close_utc'] != commit.get('signal_bar_close_utc')
                or not previous.get('strategy_versions')
                or previous['strategy_versions'] != commit.get('versions')
                or artifact.get('bytes') != len(pending_bytes)
                or artifact.get('sha256') != hashlib.sha256(pending_bytes).hexdigest()):
            return None, "PREVIOUS_PUBLICATION_MISMATCH"
        return previous, "PREVIOUS_PUBLICATION_VERIFIED"
    except (OSError, ValueError, TypeError, AttributeError):
        return None, "PREVIOUS_PUBLICATION_UNAVAILABLE"


def apply_pending_rollover_policy(pending: dict[str, Any], *, rows: list[dict[str, Any]],
                                  previous_pending: Path | None, previous_commit: Path | None,
                                  now: datetime | None = None) -> dict[str, Any]:
    """Keep legacy rollover available while new publications keep their original TTL."""
    expected_strategy_version = (pending.get('strategy_versions') or {}).get('strategy_version')
    from strategy_policy import validate_plan_policy
    for candidate in pending.get('candidates', []):
        validate_plan_policy(candidate, expected_strategy_version=expected_strategy_version)
    policy = exit_policy_for_version(expected_strategy_version)
    if policy is not None:
        pending['rollover_source_status'] = 'disabled_by_strategy_policy'
        pending['rollover_diagnostics'] = {
            'status': 'disabled_by_strategy_policy', 'carried_count': 0,
        }
        return pending
    from plan_rollover import roll_forward_pending
    previous, source_status = load_rollover_source(previous_pending, previous_commit)
    if previous is not None:
        pending = roll_forward_pending(previous, pending, rows=rows,
                                       now=now or datetime.now(timezone.utc))
        from pending_execution import size_rollover_reference
        for candidate in pending['candidates']:
            if candidate.get('rollover'):
                size_rollover_reference(candidate)
    pending['rollover_source_status'] = source_status
    return pending


def main() -> int:
    args = parse_args()
    if (
        args.risk_budget_usdt <= 0
        or args.target_notional_usdt <= 0
        or args.portfolio_notional_cap_usdt <= 0
        or args.btc_beta_notional_cap_usdt <= 0
    ):
        raise SystemExit("risk budget and notional/beta caps must be positive")
    if not 0 < args.single_symbol_weight_cap <= 1:
        raise SystemExit("--single-symbol-weight-cap must be in (0, 1]")
    if not 0 < args.correlation_cluster_weight_cap <= 1:
        raise SystemExit("--correlation-cluster-weight-cap must be in (0, 1]")
    if args.lateness_warning_minutes < 0:
        raise SystemExit("lateness warning minutes must be non-negative")
    if args.assumed_leverage < 1.0:
        raise SystemExit("--assumed-leverage must be >= 1")
    if args.maintenance_margin_rate < 0 or args.minimum_liquidation_buffer_pct < 0:
        raise SystemExit("margin rate and liquidation buffer must be non-negative")
    ranking_payload = json.loads(args.ranking.read_text(encoding="utf-8"))
    enrichment_payload = json.loads(args.enrichment.read_text(encoding="utf-8"))
    metadata, rows = finalize_quality_picks(
        ranking_payload,
        enrichment_payload,
        risk_budget_usdt=args.risk_budget_usdt,
        target_notional_usdt=args.target_notional_usdt,
        pipeline_started_utc=args.pipeline_started_utc,
        portfolio_notional_cap_usdt=args.portfolio_notional_cap_usdt,
        btc_beta_notional_cap_usdt=args.btc_beta_notional_cap_usdt,
        single_symbol_weight_cap=args.single_symbol_weight_cap,
        correlation_cluster_weight_cap=args.correlation_cluster_weight_cap,
        expected_local_time=args.expected_local_time,
        lateness_warning_minutes=args.lateness_warning_minutes,
        assumed_leverage=args.assumed_leverage,
        maintenance_margin_rate=args.maintenance_margin_rate,
        minimum_liquidation_buffer_pct=args.minimum_liquidation_buffer_pct,
    )
    from entry_timing import add_rank_history
    add_rank_history(rows, metadata, Path(__file__).parent / 'data' / 'binance_research.sqlite3')
    pending = arm_candidates(
        metadata,
        rows,
        armed_at=parse_utc(str(metadata.get("generated_utc") or args.pipeline_started_utc)),
    )
    _, watchlist = build_watchlist({"metadata": metadata, "ranking": rows})
    from pending_execution import merge_pre_breakout
    pending = merge_pre_breakout(metadata, rows, watchlist, pending)
    pending = apply_pending_rollover_policy(
        pending, rows=rows, previous_pending=args.previous_pending, previous_commit=args.previous_commit)
    source_status = pending['rollover_source_status']
    from liquidity_ranking import compare_liquidity_ranking
    comparison = compare_liquidity_ranking(rows)
    metadata['liquidity_ranking_comparison'] = comparison['metadata']
    comparisons = {item['symbol']: item for item in comparison['rows']}
    for row in rows:
        row['liquidity_comparison'] = comparisons[row['symbol']]
    from strategy_diagnostics import build_entry_screening, screening_report
    metadata['selection_diagnostics'] = screening_report(rows, pending)
    pending['entry_screening'] = build_entry_screening(metadata, pending)
    metadata["pending_execution"] = {
        "state": pending.get("status"),
        "candidate_count": pending.get("candidate_count", 0),
        "expires_utc": pending.get("expires_utc"),
        "state_file": PENDING_STATE_FILE,
        "watch_interval": "15m",
        "rollover_source_status": source_status,
        "rollover_diagnostics": pending.get("rollover_diagnostics", []),
    }
    # Publish the research view only after the executable candidates are finalized.
    from top50_direction import build_direction_report
    direction_metadata = dict(metadata, direction_available_utc=datetime.now(timezone.utc).isoformat())
    metadata["direction_report"] = build_direction_report(
        direction_metadata, rows, enrichment_payload.get("symbols", []),
    )
    write_outputs(args.output_dir, metadata, rows)
    # The watchlist is produced after derivative enrichment/finalization so it
    # can apply the same contract-risk state without changing the strength
    # ranking or the executable quality-pick set.
    write_pre_breakout_outputs(
        args.output_dir,
        {"metadata": metadata, "ranking": rows},
    )
    # Keep the 4H arm state beside the report.  The 15m watcher updates this
    # file atomically and emits execution_ready.json when a candidate passes.
    from pipeline_utils import atomic_write_json

    atomic_write_json(args.output_dir / PENDING_STATE_FILE, pending)
    picks = [row for row in rows if row.get("quality_long_pick") is True]
    print(
        f"finalized {len(picks)} quality picks after derivative enrichment: "
        + ", ".join(str(row["symbol"]) for row in picks)
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
