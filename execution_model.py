#!/usr/bin/env python3
"""Deterministic quote/depth based fill models for research simulations.

The model deliberately separates the quoted spread from market impact.  A long
entry starts at Ask1 and adds only the extra price impact implied by consuming
the first five ask levels.  This avoids charging the half-spread twice.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import Enum
import math
from typing import Any, Iterable, Sequence


TOP_DEPTH_LEVELS = 5
REGULAR_FALLBACK_SLIPPAGE_RATE = 0.0005  # 0.05%
TAIL_FALLBACK_SLIPPAGE_RATE = 0.0015  # 0.15%
TAIL_RANK_START = 36
EXECUTION_MODEL_VERSION = "ask1-top5-depth-v1"


class FillSide(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


@dataclass(frozen=True)
class FillEstimate:
    side: FillSide
    reference_price: float
    fill_price: float
    slippage_rate: float
    slippage_bps: float
    requested_notional: float
    depth_notional_used: float
    depth_levels_used: int
    source: str
    depth_sufficient: bool
    model_version: str = EXECUTION_MODEL_VERSION

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["side"] = self.side.value
        return payload


def _finite_positive(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) and number > 0 else None


def fallback_slippage_rate(strength_rank: int | None) -> float:
    """Return the documented conservative fallback for the Top-50 tail."""
    return (
        TAIL_FALLBACK_SLIPPAGE_RATE
        if strength_rank is not None and strength_rank >= TAIL_RANK_START
        else REGULAR_FALLBACK_SLIPPAGE_RATE
    )


def estimate_fill_from_depth(
    *,
    side: FillSide,
    reference_price: float,
    levels: Sequence[Sequence[Any]],
    requested_notional: float,
    fallback_rate: float,
) -> FillEstimate:
    """Estimate a marketable fill from at most five order-book levels.

    ``reference_price`` must be Ask1 for BUY and Bid1 for SELL.  The depth VWAP
    represents the complete spread plus impact cost.  When five levels cannot
    fill the requested notional, the model uses the explicit conservative
    fallback rather than understating the fill cost with a partial VWAP.
    """
    reference = _finite_positive(reference_price)
    notional = _finite_positive(requested_notional)
    if reference is None or notional is None:
        raise ValueError("reference price and requested notional must be positive")
    if not math.isfinite(fallback_rate) or fallback_rate < 0:
        raise ValueError("fallback rate must be finite and non-negative")

    remaining = notional
    filled_quote = 0.0
    filled_base = 0.0
    levels_used = 0
    for level in list(levels)[:TOP_DEPTH_LEVELS]:
        if len(level) < 2:
            continue
        price = _finite_positive(level[0])
        quantity = _finite_positive(level[1])
        if price is None or quantity is None:
            continue
        available_quote = price * quantity
        used_quote = min(remaining, available_quote)
        filled_quote += used_quote
        filled_base += used_quote / price
        remaining -= used_quote
        levels_used += 1
        if remaining <= max(0.01, notional * 1e-9):
            break

    sufficient = remaining <= max(0.01, notional * 1e-6) and filled_base > 0
    if sufficient:
        depth_vwap = filled_quote / filled_base
        if side is FillSide.BUY:
            rate = max(0.0, depth_vwap / reference - 1.0)
            fill_price = reference * (1.0 + rate)
        else:
            rate = max(0.0, 1.0 - depth_vwap / reference)
            fill_price = reference * (1.0 - rate)
        source = "top5_depth_vwap"
    else:
        rate = fallback_rate
        fill_price = reference * (
            1.0 + rate if side is FillSide.BUY else 1.0 - rate
        )
        source = "fallback_tail" if fallback_rate >= TAIL_FALLBACK_SLIPPAGE_RATE else "fallback_regular"

    return FillEstimate(
        side=side,
        reference_price=reference,
        fill_price=fill_price,
        slippage_rate=rate,
        slippage_bps=rate * 10_000.0,
        requested_notional=notional,
        depth_notional_used=filled_quote,
        depth_levels_used=levels_used,
        source=source,
        depth_sufficient=sufficient,
    )


def levels_from_payload(payload: dict[str, Any], side: FillSide) -> list[list[Any]]:
    key = "asks" if side is FillSide.BUY else "bids"
    raw = payload.get(key)
    if not isinstance(raw, list):
        return []
    return [list(level) for level in raw if isinstance(level, (list, tuple))]


def model_long_entry(
    *,
    ask1: float,
    depth_payload: dict[str, Any],
    requested_notional: float,
    strength_rank: int | None,
) -> FillEstimate:
    return estimate_fill_from_depth(
        side=FillSide.BUY,
        reference_price=ask1,
        levels=levels_from_payload(depth_payload, FillSide.BUY),
        requested_notional=requested_notional,
        fallback_rate=fallback_slippage_rate(strength_rank),
    )


def model_long_exit(
    *,
    bid1: float,
    depth_payload: dict[str, Any],
    requested_notional: float,
    strength_rank: int | None,
) -> FillEstimate:
    return estimate_fill_from_depth(
        side=FillSide.SELL,
        reference_price=bid1,
        levels=levels_from_payload(depth_payload, FillSide.SELL),
        requested_notional=requested_notional,
        fallback_rate=fallback_slippage_rate(strength_rank),
    )

