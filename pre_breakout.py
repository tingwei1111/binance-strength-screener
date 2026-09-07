#!/usr/bin/env python3
"""Find strong Top-50 symbols that are compressing before a possible breakout.

This module is deliberately separate from the strength score and from the
execution-ready list.  It produces a watchlist only; a 15m confirmation is
still required before a pending candidate can become executable.
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from typing import Any

from pipeline_utils import (
    atomic_write_csv,
    atomic_write_json,
    atomic_write_text,
    version_metadata,
)


PRE_BREAKOUT_SCHEMA_VERSION = 2
PRE_BREAKOUT_LIMIT = 5
MIN_PRE_BREAKOUT_SCORE = 50.0
PRE_BREAKOUT_CONFIG: dict[str, Any] = {
    "score_weights": {
        "vcp_contraction": 0.25,
        "volume_dryup": 0.20,
        "moving_average_squeeze": 0.20,
        "relative_strength": 0.20,
        "pivot_proximity": 0.15,
    },
    "gates": {
        "min_pivot_distance_atr": -0.20,
        "max_pivot_distance_atr": 1.50,
        "max_vcp_contraction_ratio_exclusive": 1.0,
        "max_volume_dryup_ratio_exclusive": 1.0,
        "minimum_consolidation_squeeze_score": 0.5,
        "max_ma_spread_pct": 12.0,
        "max_risk_distance_pct": 8.0,
        "minimum_score": MIN_PRE_BREAKOUT_SCORE,
    },
    "trigger": {
        "breakout_buffer_pct": 0.20,
        "pullback_atr": 0.50,
        "stop_atr": 0.50,
    },
}

CSV_FIELDS = [
    "pre_breakout_rank",
    "strength_rank",
    "symbol",
    "status",
    "pre_breakout_score",
    "setup_category",
    "setup_label",
    "weaknesses",
    "pivot_distance_pct",
    "vcp_score",
    "volume_dryup_score",
    "ma_squeeze_score",
    "relative_strength_score",
    "pivot_proximity_score",
    "vcp_contraction_ratio",
    "volume_dryup_ratio",
    "ma_spread_pct",
    "pivot_distance_atr",
    "shakeout",
    "close",
    "prior_high_20",
    "atr14",
    "ema20",
    "ema50",
    "support_20",
    "entry_trigger",
    "entry_zone_low",
    "entry_zone_high",
    "initial_stop",
    "trend_invalidation",
    "risk_distance_pct",
    "two_r_reference",
    "strength_score",
    "alpha_raw_pct",
    "return_24h_pct",
    "atr14_pct",
    "execution_state",
    "execution_ready",
    "crowding_multiplier",
    "market_regime_state",
    "signal_bar_close_utc",
    "reasons",
]


def finite(value: Any) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def boolean(value: Any) -> bool:
    return value is True or str(value).lower() == "true"


def clamp(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


def component_scores(row: dict[str, Any]) -> dict[str, float]:
    """Convert compression and proximity metrics into stable 0..1 scores."""
    vcp_ratio = finite(row.get("vcp_contraction_ratio"))
    dryup_ratio = finite(row.get("volume_dryup_ratio"))
    ma_spread = finite(row.get("ma_spread_pct"))
    distance = finite(row.get("pivot_distance_atr"))
    alpha = finite(row.get("alpha_raw_pct"))

    # A ratio below 0.40 is already excellent; ratios above 0.95 receive no
    # compression credit. Missing metrics fail the watchlist gate later.
    vcp = 0.0 if vcp_ratio is None else clamp((0.95 - vcp_ratio) / 0.55)
    dryup = 0.0 if dryup_ratio is None else clamp((0.95 - dryup_ratio) / 0.55)
    squeeze = 0.0 if ma_spread is None else clamp((4.0 - ma_spread) / 4.0)
    # Alpha is already a residual return percentage. This mapping is only a
    # ranking aid; it never replaces the absolute alpha > 0 gate.
    relative_strength = 0.0 if alpha is None else clamp((alpha + 2.0) / 8.0)
    if distance is None:
        proximity = 0.0
    else:
        proximity = clamp(1.0 - max(0.0, distance) / 2.0)
        if boolean(row.get("shakeout")):
            proximity = clamp(proximity + 0.15)
    return {
        "vcp_score": vcp,
        "volume_dryup_score": dryup,
        "ma_squeeze_score": squeeze,
        "relative_strength_score": relative_strength,
        "pivot_proximity_score": proximity,
    }


def _eligible(row: dict[str, Any]) -> bool:
    """Apply only current-information gates; no future outcome is consulted."""
    rank = finite(row.get("strength_rank"))
    distance = finite(row.get("pivot_distance_atr"))
    ratios = (
        finite(row.get("vcp_contraction_ratio")),
        finite(row.get("volume_dryup_ratio")),
        finite(row.get("ma_spread_pct")),
    )
    execution_state = str(row.get("execution_state") or "")
    if not (
        rank is not None
        and rank <= 50
        and boolean(row.get("long_candidate"))
        and boolean(row.get("four_hour_uptrend"))
        and boolean(row.get("daily_uptrend"))
        and boolean(row.get("market_regime_not_crash"))
        and execution_state in {"normal", "caution"}
        and boolean(row.get("contract_data_complete"))
        and boolean(row.get("quality_contract_risk_pass"))
        and distance is not None
        and PRE_BREAKOUT_CONFIG["gates"]["min_pivot_distance_atr"] <= distance <= PRE_BREAKOUT_CONFIG["gates"]["max_pivot_distance_atr"]
        and all(value is not None for value in ratios)
        and 0.0 < ratios[0] < PRE_BREAKOUT_CONFIG["gates"]["max_vcp_contraction_ratio_exclusive"]
        and 0.0 < ratios[1] < PRE_BREAKOUT_CONFIG["gates"]["max_volume_dryup_ratio_exclusive"]
        and 0.0 <= ratios[2] <= PRE_BREAKOUT_CONFIG["gates"]["max_ma_spread_pct"]
    ):
        return False
    return True


def _setup_levels(row: dict[str, Any]) -> dict[str, float | None]:
    close = finite(row.get("close"))
    pivot = finite(row.get("prior_high_20"))
    atr = finite(row.get("atr14"))
    ema20 = finite(row.get("ema20"))
    ema50 = finite(row.get("ema50"))
    support = finite(row.get("support_20"))
    if not all(value is not None and value > 0 for value in (close, pivot, atr, ema20, ema50, support)):
        return {
            "entry_trigger": None,
            "entry_zone_low": None,
            "entry_zone_high": None,
            "initial_stop": None,
            "trend_invalidation": None,
            "risk_distance_pct": None,
            "two_r_reference": None,
        }
    trigger = pivot * (1.0 + PRE_BREAKOUT_CONFIG["trigger"]["breakout_buffer_pct"] / 100.0)
    zone_low = max(ema20, pivot - PRE_BREAKOUT_CONFIG["trigger"]["pullback_atr"] * atr)
    zone_high = min(trigger, pivot + 0.15 * atr)
    # Keep the stop below the breakout pivot but above the long-term trend
    # invalidation when possible.  Using the 20-bar absolute low here would
    # often create a 20%+ stop on volatile altcoins and make the watchlist
    # unusable for risk-based sizing.
    stop = max(0.0, max(ema50, pivot - 1.0 * atr))
    if zone_high < zone_low:
        zone_high = zone_low
    if stop >= zone_low:
        stop = max(0.0, zone_low - 0.25 * atr)
    distance = (zone_low - stop) / zone_low * 100.0 if zone_low > stop > 0 else None
    two_r = trigger + 2.0 * (trigger - stop) if stop > 0 else None
    return {
        "entry_trigger": trigger,
        "entry_zone_low": zone_low,
        "entry_zone_high": zone_high,
        "initial_stop": stop,
        "trend_invalidation": ema50,
        "risk_distance_pct": distance,
        "two_r_reference": two_r,
    }


def build_watchlist(
    ranking_payload: dict[str, Any], *, limit: int = PRE_BREAKOUT_LIMIT
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    metadata = dict(ranking_payload.get("metadata") or {})
    rows = list(ranking_payload.get("ranking") or [])
    scored: list[dict[str, Any]] = []
    for row in rows:
        if not _eligible(row):
            continue
        scores = component_scores(row)
        if scores['ma_squeeze_score'] >= PRE_BREAKOUT_CONFIG['gates']['minimum_consolidation_squeeze_score']:
            category, label = 'consolidation', '盤整蓄勢'
        elif boolean(row.get('healthy_pullback')):
            category, label = 'strong_pullback', '強勢回踩'
        else:
            # A high total score alone does not establish either setup.
            continue
        weighted = (
            0.25 * scores["vcp_score"]
            + 0.20 * scores["volume_dryup_score"]
            + 0.20 * scores["ma_squeeze_score"]
            + 0.20 * scores["relative_strength_score"]
            + 0.15 * scores["pivot_proximity_score"]
        ) * 100.0
        if weighted < MIN_PRE_BREAKOUT_SCORE:
            continue
        levels = _setup_levels(row)
        risk_distance = finite(levels.get("risk_distance_pct"))
        if risk_distance is None or not 0.0 < risk_distance <= PRE_BREAKOUT_CONFIG["gates"]["max_risk_distance_pct"]:
            continue
        close = finite(row.get("close")) or 0.0
        pivot = finite(row.get("prior_high_20")) or 0.0
        status = "TRIGGERED_4H" if close >= pivot else "WATCH"
        reasons: list[str] = []
        if scores["vcp_score"] >= 0.5:
            reasons.append("波動收縮")
        if scores["volume_dryup_score"] >= 0.5:
            reasons.append("量能枯竭")
        if scores["ma_squeeze_score"] >= 0.5:
            reasons.append("均線糾結")
        if scores["relative_strength_score"] >= 0.5:
            reasons.append("相對BTC強勢")
        if boolean(row.get("shakeout")):
            reasons.append("假跌破回收")
        weaknesses = []
        if scores['ma_squeeze_score'] < 0.5:
            weaknesses.append('均線仍分散')
        if row.get('execution_state') == 'caution':
            weaknesses.append('合約狀態謹慎')
        if row.get('market_regime_state') == 'caution':
            weaknesses.append('大盤狀態謹慎')
        scored.append({
            "symbol": str(row["symbol"]),
            "strength_rank": int(row["strength_rank"]),
            "status": status,
            "pre_breakout_score": round(weighted, 4),
            "setup_category": category,
            "setup_label": label,
            "weaknesses": '；'.join(weaknesses),
            "pivot_distance_pct": (pivot / close - 1.0) * 100.0 if close > 0 else None,
            **{key: round(value, 4) for key, value in scores.items()},
            "vcp_contraction_ratio": finite(row.get("vcp_contraction_ratio")),
            "volume_dryup_ratio": finite(row.get("volume_dryup_ratio")),
            "ma_spread_pct": finite(row.get("ma_spread_pct")),
            "pivot_distance_atr": finite(row.get("pivot_distance_atr")),
            "shakeout": boolean(row.get("shakeout")),
            "close": finite(row.get("close")),
            "prior_high_20": finite(row.get("prior_high_20")),
            "atr14": finite(row.get("atr14")),
            "ema20": finite(row.get("ema20")),
            "ema50": finite(row.get("ema50")),
            "support_20": finite(row.get("support_20")),
            **levels,
            "strength_score": finite(row.get("strength_score")),
            "alpha_raw_pct": finite(row.get("alpha_raw_pct")),
            "return_24h_pct": finite(row.get("return_24h_pct")),
            "atr14_pct": finite(row.get("atr14_pct")),
            "execution_state": str(row.get("execution_state") or "unknown"),
            "execution_ready": boolean(row.get("execution_ready")),
            "crowding_multiplier": finite(row.get("crowding_multiplier")),
            "market_regime_state": str(row.get("market_regime_state") or "unknown"),
            "signal_bar_close_utc": metadata.get("signal_bar_close_utc"),
            "reasons": "；".join(reasons) if reasons else "條件收斂",
        })
    scored.sort(key=lambda item: (-float(item["pre_breakout_score"]), int(item["strength_rank"]), item["symbol"]))
    selected = scored[: max(0, int(limit))]
    for index, row in enumerate(selected, start=1):
        row["pre_breakout_rank"] = index
    output_metadata = {
        "schema_version": PRE_BREAKOUT_SCHEMA_VERSION,
        "execution_id": metadata.get("execution_id"),
        "generated_utc": metadata.get("generated_utc"),
        "signal_bar_close_utc": metadata.get("signal_bar_close_utc"),
        "source_ranking": "binance_strength_ranking.json",
        "source_ranked_symbols": len(rows),
        "candidate_count": len(scored),
        "selected_count": len(selected),
        "selection_rule": "Top 50 + trend/contract gates + positive range and volume ratios < 1 + consolidation or confirmed healthy pullback + score >= 50",
        "status_definitions": {
            "WATCH": "4H 尚未突破，等待 15m 突破確認",
            "TRIGGERED_4H": "4H 已越過前高，仍須 15m 收盤與滑價確認",
        },
        "config": PRE_BREAKOUT_CONFIG,
        "versions": version_metadata(PRE_BREAKOUT_CONFIG),
    }
    return output_metadata, selected


def write_outputs(
    output_dir: Path,
    ranking_payload: dict[str, Any],
    *,
    limit: int = PRE_BREAKOUT_LIMIT,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    output_dir.mkdir(parents=True, exist_ok=True)
    metadata, rows = build_watchlist(ranking_payload, limit=limit)
    atomic_write_json(output_dir / "binance_pre_breakout_watchlist.json", {"metadata": metadata, "watchlist": rows})
    atomic_write_csv(output_dir / "binance_pre_breakout_watchlist.csv", CSV_FIELDS, rows)
    symbols = [f"BINANCE:{row['symbol']}.P" for row in rows]
    atomic_write_text(output_dir / "tradingview_pre_breakout_top5.txt", ",".join(symbols) + "\n")
    return metadata, rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ranking", type=Path, default=Path("data/binance_strength_ranking.json"))
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    parser.add_argument("--limit", type=int, default=PRE_BREAKOUT_LIMIT)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.ranking.exists():
        raise SystemExit(f"ranking not found: {args.ranking}")
    if not 1 <= args.limit <= 20:
        raise SystemExit("--limit must be between 1 and 20")
    payload = json.loads(args.ranking.read_text(encoding="utf-8"))
    metadata, rows = write_outputs(args.output_dir, payload, limit=args.limit)
    print(
        f"pre-breakout watchlist: {len(rows)} selected from {metadata['candidate_count']} candidates; "
        f"signal bar {metadata.get('signal_bar_close_utc')}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
