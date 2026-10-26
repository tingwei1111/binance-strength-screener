"""Executable quotes and diagnostic evidence for simulation (no order API)."""
from __future__ import annotations

from datetime import datetime, timezone
import math
from typing import Any

from pipeline_utils import parse_utc

QUOTE_MAX_AGE_SECONDS = 15.0
MODEL_VERSION = 'perpetual-quantity-depth-v2'


class QuoteError(ValueError):
    pass


def finite(value: Any) -> float | None:
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (ValueError, TypeError):
        return None


def utc_ms(value: Any) -> str:
    return datetime.fromtimestamp(float(value) / 1000, timezone.utc).isoformat()


def validate_depth(depth: dict, at: datetime, *, after_ms: int | None = None) -> dict:
    event = finite(depth.get('T', depth.get('E')))
    if event is None:
        raise QuoteError('DEPTH_TIME_MISSING')
    age = at.timestamp() - event / 1000
    if not -2 <= age <= QUOTE_MAX_AGE_SECONDS:
        raise QuoteError('DEPTH_STALE_OR_FUTURE')
    if after_ms is not None and event <= after_ms:
        raise QuoteError('QUOTE_BEFORE_CONFIRMATION')
    parsed = {}
    for side in ('asks', 'bids'):
        raw = depth.get(side)
        if not isinstance(raw, list) or not raw:
            raise QuoteError('DEPTH_MISSING')
        levels = []
        for level in raw:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                raise QuoteError('DEPTH_MALFORMED')
            price, qty = finite(level[0]), finite(level[1])
            if price is None or qty is None or price <= 0 or qty <= 0:
                raise QuoteError('DEPTH_MALFORMED')
            levels.append((price, qty))
        prices = [p for p, _ in levels]
        if len(set(prices)) != len(prices) or prices != sorted(prices, reverse=side == 'bids'):
            raise QuoteError('DEPTH_UNSORTED')
        parsed[side] = levels
    if parsed['asks'][0][0] <= parsed['bids'][0][0]:
        raise QuoteError('DEPTH_CROSSED')
    return parsed


def quantity_fill(depth: dict, quantity: float, side: str) -> dict:
    import strategy_core
    if strategy_core.backend() == 'python':
        return _quantity_fill_python(depth, quantity, side)
    try:
        return strategy_core.call('quantity_fill', depth=depth, quantity=quantity, side=side)
    except ValueError as error:
        raise QuoteError(str(error)) from error


def _quantity_fill_python(depth: dict, quantity: float, side: str) -> dict:
    """Fill an exact base quantity; insufficient depth never implies a fill."""
    if side not in ('BUY', 'SELL') or finite(quantity) is None or quantity <= 0:
        raise QuoteError('INVALID_FILL_REQUEST')
    levels = depth['asks' if side == 'BUY' else 'bids'][:5]
    remaining, value = quantity, 0.0
    for raw_price, raw_qty in levels:
        price, qty = float(raw_price), float(raw_qty)
        take = min(remaining, qty)
        value += take * price
        remaining -= take
        if remaining <= quantity * 1e-10:
            break
    if remaining > quantity * 1e-8:
        raise QuoteError('INSUFFICIENT_EXECUTABLE_DEPTH')
    reference = float(levels[0][0])
    fill = value / quantity
    bps = abs(fill / reference - 1) * 10000
    return {'price': fill, 'quantity': quantity, 'notional': value,
            'reference_price': reference, 'slippage_bps': bps,
            'model_version': MODEL_VERSION, 'slippage_included': True}


def entry_costs(row: dict) -> dict:
    """Cost in R is descriptive. Funding is a scenario, never a future fact."""
    fill, stop, qty = (finite(row.get(k)) for k in ('simulated_entry_price', 'initial_stop', 'recommended_quantity'))
    if not fill or not stop or not qty or fill <= stop:
        return {'cost_in_r': None, 'cost_status': 'INSUFFICIENT_INPUT'}
    risk = qty * (fill - stop)
    fee = fill * qty * .001
    exit_bps = max(15.0, finite(row.get('exit_slippage_bps')) or 0.0)
    bid = finite(row.get('reference_bid')) or fill
    # Entry VWAP already includes entry impact. This is informational, not
    # another deduction from realized P&L.
    ask = finite(row.get('reference_ask')) or fill
    entry_impact = max(0, fill - ask) * qty
    exit_cost = max(0, fill - bid) * qty + bid * qty * exit_bps / 10000
    funding_bps = finite(row.get('funding_24h_cost_bps'))
    funding = max(0, funding_bps) / 10000 * fill * qty if funding_bps is not None else None
    known = fee + exit_cost
    return {'cost_status': 'SCENARIO' if funding is not None else 'FUNDING_UNKNOWN',
            'initial_price_risk_usdt': risk, 'fees_estimate_usdt': fee,
            'entry_impact_in_fill_usdt': entry_impact,
            'exit_spread_and_impact_estimate_usdt': exit_cost,
            'funding_24h_scenario_usdt': funding,
            'cost_in_r': (known + funding) / risk if funding is not None else None,
            'cost_excluding_funding_in_r': known / risk,
            'funding_scenario': '24h at last known normalized rate; positive costs only; future rates unknown',
            'entry_impact_already_in_fill': True}


def decision_trace(row: dict) -> dict:
    """Retain all observed blockers; distinguish unknown from failed gates."""
    failures = list(dict.fromkeys(row.get('why_not') or []))
    status = row.get('entry_status', '')
    if row.get('last_error') and str(row['last_error']) not in failures:
        failures.append(str(row['last_error']))
    hard = (status in {'waiting_data', 'rejected_risk', 'invalid_stop', 'rejected_margin', 'waiting_liquidity'}
            or row.get('status') in {'REJECTED', 'EXPIRED'} or row.get('entry_policy_allowed') is False
            or row.get('liquidation_safe') is False or row.get('execution_quote_valid') is False)
    allocation = status in {'waiting_portfolio', 'waiting_existing_position'}
    category = ('entered' if row.get('status') == 'ENTERED' else 'cannot_buy' if hard else
                'unallocated' if allocation else 'ready' if row.get('execution_ready') is True else 'waiting')
    return {'version': 1, 'category': category, 'primary_reason': failures[0] if failures else status,
            'all_reasons': failures,
            'stages': {'confirmation': row.get('entry_15m_confirmed'),
                       'execution_quote': row.get('execution_quote_valid'),
                       'margin': row.get('liquidation_safe'),
                       'market': row.get('entry_policy_allowed'),
                       'portfolio': False if allocation else True if category == 'entered' else None,
                       'fill': category == 'entered'},
            'scope': '15m monitored candidates; earlier scan exclusions are separate'}


def validate_entry_clock(row: dict, at: datetime) -> None:
    if row.get('execution_model_version') != MODEL_VERSION:
        raise QuoteError('EXECUTION_EVIDENCE_MISSING')
    event = parse_utc(row['market_event_time'])
    received = parse_utc(row['received_at'])
    decision = parse_utc(row['decision_at'])
    confirm = parse_utc(row['confirmation_bar_close_utc'])
    if not confirm < event or not event.timestamp() <= received.timestamp() + 2 or received > decision:
        raise QuoteError('EXECUTION_TIME_ORDER_INVALID')
    if not -2 <= (at - event).total_seconds() <= QUOTE_MAX_AGE_SECONDS:
        raise QuoteError('ENTRY_QUOTE_EXPIRED_BEFORE_ALLOCATION')
