#!/usr/bin/env python3
"""Finalize quality-long picks after derivative enrichment.

The spot strength score is never changed. Derivative data decides whether an
otherwise eligible setup is normal, caution, or blocked, and scales the
reference risk plan separately.
"""

from __future__ import annotations

import argparse
import json
import math
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_UP
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from pipeline_utils import parse_utc
from rank_binance_strength import finite_number, write_outputs


TAIPEI = ZoneInfo("Asia/Taipei")
QUALITY_PICK_LIMIT = 5
DEFAULT_RISK_BUDGET_USDT = 100.0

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
        expected_clock = datetime.strptime(expected_local_time, "%H:%M").time()
    except ValueError as exc:
        raise ValueError("expected local time must use HH:MM") from exc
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


def build_execution_plan(
    row: dict[str, Any],
    *,
    crowding_multiplier: float,
    risk_budget_usdt: float,
    target_notional_usdt: float,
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
    stop_distance_pct = (entry_mid - initial_stop) / entry_mid * 100.0
    if not math.isfinite(stop_distance_pct) or stop_distance_pct <= 0:
        raise ValueError(f"{row.get('symbol')} produced an invalid stop distance")

    final_multiplier = max(0.0, min(1.0, regime_multiplier * crowding_multiplier))
    risk_based_notional = risk_budget_usdt / (stop_distance_pct / 100.0)
    risk_cap = target_notional_usdt * final_multiplier
    recommended_notional = min(risk_based_notional, risk_cap)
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
        "risk_budget_usdt": round(risk_budget_usdt, 2),
        "recommended_notional_usdt": round(recommended_notional, 2),
        "recommended_quantity": format_increment(recommended_quantity, step),
    }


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
    expected_local_time: str | None = None,
    lateness_warning_minutes: float = 5.0,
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
        if not base_quality_eligible(row):
            row["execution_state"] = "not_eligible"
            row["execution_reasons"] = str(row.get("contract_risk_reasons") or "")
            row["execution_ready"] = False
            continue

        derivative = derivatives.get(str(row["symbol"]))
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
            )
        )
        candidates.append(row)

    state_priority = {"normal": 0, "caution": 1}
    setup_priority = {
        "volume_breakout": 0,
        "healthy_pullback": 1,
        "trend_continuation": 2,
    }
    candidates.sort(
        key=lambda row: (
            state_priority.get(str(row.get("execution_state")), 9),
            setup_priority.get(str(row.get("trade_setup")), 9),
            int(row.get("strength_rank") or 999999),
        )
    )
    picks = candidates[:QUALITY_PICK_LIMIT]
    for quality_rank, row in enumerate(picks, start=1):
        row["quality_long_pick"] = True
        row["quality_long_rank"] = quality_rank
        row["recommendation_reason"] = recommendation_reason(row)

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
        "target_notional_usdt": target_notional_usdt,
    }
    metadata["risk_plan"] = {
        "reference_risk_budget_usdt": risk_budget_usdt,
        "target_notional_cap_usdt": target_notional_usdt,
        "position_formula": "min(risk_budget / stop_distance_pct, target_notional * regime_multiplier * crowding_multiplier)",
        "leverage_note": "leverage and liquidation price are not assumed; verify liquidation remains beyond the strategy stop before live execution",
    }
    metadata["schedule"] = schedule_observation(
        pipeline_started_utc,
        expected_local_time,
        warning_minutes=lateness_warning_minutes,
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
    parser.add_argument("--risk-budget-usdt", type=float, default=DEFAULT_RISK_BUDGET_USDT)
    parser.add_argument("--target-notional-usdt", type=float, default=10_000.0)
    parser.add_argument("--pipeline-started-utc", required=True)
    parser.add_argument("--expected-local-time")
    parser.add_argument("--lateness-warning-minutes", type=float, default=5.0)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.risk_budget_usdt <= 0 or args.target_notional_usdt <= 0:
        raise SystemExit("risk budget and target notional must be positive")
    if args.lateness_warning_minutes < 0:
        raise SystemExit("lateness warning minutes must be non-negative")
    ranking_payload = json.loads(args.ranking.read_text(encoding="utf-8"))
    enrichment_payload = json.loads(args.enrichment.read_text(encoding="utf-8"))
    metadata, rows = finalize_quality_picks(
        ranking_payload,
        enrichment_payload,
        risk_budget_usdt=args.risk_budget_usdt,
        target_notional_usdt=args.target_notional_usdt,
        pipeline_started_utc=args.pipeline_started_utc,
        expected_local_time=args.expected_local_time,
        lateness_warning_minutes=args.lateness_warning_minutes,
    )
    write_outputs(args.output_dir, metadata, rows)
    picks = [row for row in rows if row.get("quality_long_pick") is True]
    print(
        f"finalized {len(picks)} quality picks after derivative enrichment: "
        + ", ".join(str(row["symbol"]) for row in picks)
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
