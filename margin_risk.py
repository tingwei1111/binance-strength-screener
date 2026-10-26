#!/usr/bin/env python3
"""Conservative isolated-long margin checks for research sizing.

Binance's exact liquidation price depends on the account's maintenance-margin
bracket, wallet balance and position mode.  This module intentionally exposes
an approximation and fails closed when the strategy stop is not above the
estimated liquidation level.  It is a safety gate, not a replacement for the
signed ``leverageBracket`` response before live execution.
"""

from __future__ import annotations

from typing import Any


def estimate_isolated_long_liquidation(
    entry_price: float,
    leverage: float,
    *,
    maintenance_margin_rate: float = 0.005,
    taker_fee_rate: float = 0.0004,
) -> dict[str, Any]:
    if entry_price <= 0 or leverage < 1.0:
        raise ValueError("entry_price must be positive and leverage must be >= 1")
    if maintenance_margin_rate < 0 or taker_fee_rate < 0:
        raise ValueError("margin and fee rates must be non-negative")
    # Conservative isolated-long approximation: initial margin is 1/L and
    # liquidation occurs after maintenance margin plus an entry fee is lost.
    liquidation = entry_price * (
        1.0 - 1.0 / leverage + maintenance_margin_rate + taker_fee_rate
    )
    return {
        "assumed_leverage": leverage,
        "maintenance_margin_rate": maintenance_margin_rate,
        "taker_fee_rate": taker_fee_rate,
        "estimated_liquidation_price": max(0.0, liquidation),
        "liquidation_model": "isolated_long_approximation; verify exchange leverageBracket before live trading",
    }


def margin_safety(
    entry_price: float,
    initial_stop: float,
    *,
    leverage: float = 1.0,
    maintenance_margin_rate: float = 0.005,
    taker_fee_rate: float = 0.0004,
    minimum_buffer_pct: float = 0.5,
) -> dict[str, Any]:
    import strategy_core
    values = dict(entry_price=entry_price, initial_stop=initial_stop, leverage=leverage,
                  maintenance_margin_rate=maintenance_margin_rate, taker_fee_rate=taker_fee_rate,
                  minimum_buffer_pct=minimum_buffer_pct)
    if strategy_core.backend() == 'python':
        return _margin_safety_python(**values)
    return strategy_core.call('margin_safety', **values)


def _margin_safety_python(
    entry_price: float,
    initial_stop: float,
    *,
    leverage: float = 1.0,
    maintenance_margin_rate: float = 0.005,
    taker_fee_rate: float = 0.0004,
    minimum_buffer_pct: float = 0.5,
) -> dict[str, Any]:
    if initial_stop <= 0 or entry_price <= initial_stop:
        raise ValueError("initial_stop must be positive and below entry_price")
    if minimum_buffer_pct < 0:
        raise ValueError("minimum_buffer_pct must be non-negative")
    estimate = estimate_isolated_long_liquidation(
        entry_price,
        leverage,
        maintenance_margin_rate=maintenance_margin_rate,
        taker_fee_rate=taker_fee_rate,
    )
    liquidation = float(estimate["estimated_liquidation_price"])
    buffer_pct = (initial_stop - liquidation) / entry_price * 100.0
    estimate.update(
        {
            "stop_to_liquidation_buffer_pct": buffer_pct,
            "minimum_liquidation_buffer_pct": minimum_buffer_pct,
            "liquidation_safe": buffer_pct >= minimum_buffer_pct,
        }
    )
    return estimate
