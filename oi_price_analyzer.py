#!/usr/bin/env python3
"""Price/OI quadrant classifier kept separate from the spot strength score."""

from __future__ import annotations

from bisect import bisect_right
from dataclasses import asdict, dataclass
from enum import Enum
import math
from typing import Any, Sequence


class OIPriceQuadrant(str, Enum):
    A_LONG_BUILDUP = "A_LONG_BUILDUP"
    B_SHORT_SQUEEZE = "B_SHORT_SQUEEZE"
    C_SHORT_BUILDUP = "C_SHORT_BUILDUP"
    D_LONG_LIQUIDATION = "D_LONG_LIQUIDATION"
    NEUTRAL = "NEUTRAL"
    UNAVAILABLE = "UNAVAILABLE"


@dataclass(frozen=True)
class QuadrantAssessment:
    window: str
    quadrant: OIPriceQuadrant
    price_change_pct: float | None
    oi_change_pct: float | None
    multiplier: float
    stop_distance_multiplier: float
    allowed: bool
    reason: str

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["quadrant"] = self.quadrant.value
        return payload


def _finite(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def classify_quadrant(
    *,
    window: str,
    price_change_pct: float | None,
    oi_change_pct: float | None,
    healthy_pullback: bool,
    price_dead_zone_pct: float = 0.0,
    oi_dead_zone_pct: float = 0.0,
) -> QuadrantAssessment:
    """Classify one aligned window according to the requested A/B/C/D matrix."""
    price = _finite(price_change_pct)
    oi = _finite(oi_change_pct)
    if price is None or oi is None:
        return QuadrantAssessment(
            window, OIPriceQuadrant.UNAVAILABLE, price, oi, 0.0, 1.0, False,
            "OI_PRICE_DATA_UNAVAILABLE",
        )
    if abs(price) <= price_dead_zone_pct or abs(oi) <= oi_dead_zone_pct:
        return QuadrantAssessment(
            window, OIPriceQuadrant.NEUTRAL, price, oi, 0.5, 1.0, True,
            "OI_PRICE_NEUTRAL",
        )
    if price > 0 and oi > 0:
        return QuadrantAssessment(
            window, OIPriceQuadrant.A_LONG_BUILDUP, price, oi, 1.0, 1.0, True,
            "OI_A_HEALTHY_LONG_BUILDUP",
        )
    if price > 0 and oi < 0:
        return QuadrantAssessment(
            window, OIPriceQuadrant.B_SHORT_SQUEEZE, price, oi, 0.5, 0.75, True,
            "OI_B_SHORT_SQUEEZE",
        )
    if price < 0 and oi > 0:
        return QuadrantAssessment(
            window, OIPriceQuadrant.C_SHORT_BUILDUP, price, oi, 0.0, 1.0, False,
            "OI_C_SHORT_BUILDUP_BLOCK",
        )
    if healthy_pullback:
        return QuadrantAssessment(
            window, OIPriceQuadrant.D_LONG_LIQUIDATION, price, oi, 0.5, 1.0, True,
            "OI_D_HEALTHY_PULLBACK",
        )
    return QuadrantAssessment(
        window, OIPriceQuadrant.D_LONG_LIQUIDATION, price, oi, 0.0, 1.0, False,
        "OI_D_UNCONFIRMED_PULLBACK_BLOCK",
    )


def aligned_price_changes(
    oi_rows: Sequence[dict[str, Any]],
    futures_bars: Sequence[dict[str, Any]],
) -> dict[str, float | None]:
    """Align futures closes to OI period-end timestamps before computing changes.

    The latest OI observation can lag the newest exchange candle.  Pairing each OI
    timestamp to the latest already-closed futures candle prevents mixing a newer
    price observation with an older OI observation.
    """
    closes_by_time = sorted(
        (
            (int(row["close_time"]), float(row["close"]))
            for row in futures_bars
            if row.get("close_time") is not None and _finite(row.get("close")) is not None
        ),
        key=lambda item: item[0],
    )
    if not closes_by_time or not oi_rows:
        return {"price_change_4h_pct": None, "price_change_24h_pct": None}
    close_times = [item[0] for item in closes_by_time]
    aligned: list[float] = []
    for row in oi_rows:
        timestamp_text = str(row.get("timestamp_utc") or "")
        try:
            from datetime import datetime

            timestamp_ms = int(
                datetime.fromisoformat(timestamp_text.replace("Z", "+00:00")).timestamp()
                * 1000
            )
        except ValueError:
            continue
        index = bisect_right(close_times, timestamp_ms) - 1
        if index >= 0:
            aligned.append(closes_by_time[index][1])

    def change(periods: int) -> float | None:
        if len(aligned) <= periods or aligned[-1 - periods] <= 0:
            return None
        return (aligned[-1] / aligned[-1 - periods] - 1.0) * 100.0

    return {
        "price_change_4h_pct": change(1),
        "price_change_24h_pct": change(6),
    }


def analyze_oi_price(
    *,
    price_change_4h_pct: float | None,
    price_change_24h_pct: float | None,
    oi_change_4h_pct: float | None,
    oi_change_24h_pct: float | None,
    healthy_pullback: bool,
) -> dict[str, Any]:
    four_hour = classify_quadrant(
        window="4h",
        price_change_pct=price_change_4h_pct,
        oi_change_pct=oi_change_4h_pct,
        healthy_pullback=healthy_pullback,
    )
    day = classify_quadrant(
        window="24h",
        price_change_pct=price_change_24h_pct,
        oi_change_pct=oi_change_24h_pct,
        healthy_pullback=healthy_pullback,
    )
    assessments = (four_hour, day)
    multiplier = min(item.multiplier for item in assessments)
    stop_multiplier = min(item.stop_distance_multiplier for item in assessments)
    return {
        "oi_price_4h": four_hour.to_dict(),
        "oi_price_24h": day.to_dict(),
        "oi_multiplier": multiplier,
        "oi_stop_distance_multiplier": stop_multiplier,
        "oi_trade_allowed": all(item.allowed for item in assessments),
        "oi_reasons": [item.reason for item in assessments],
    }


def combined_contract_multiplier(
    base_risk_multiplier: float, oi_multiplier: float
) -> float:
    """Apply the contract integration rule without allowing either layer to loosen risk."""
    values = (float(base_risk_multiplier), float(oi_multiplier))
    if any(not math.isfinite(value) or not 0.0 <= value <= 1.0 for value in values):
        raise ValueError("contract multipliers must be finite values in [0, 1]")
    return min(values)
