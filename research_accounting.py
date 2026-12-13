"""V2.18 fixed-target research fills. No market access or execution permissions.

An intrabar touch is known only by the next boundary. Funding exactly on
that boundary belongs to the next bar. A timed exit instead owns the close.
A nonzero payment inside the touch bar has no provable order relative to
the exit. Ambiguous observations deliberately have no numerical P&L.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Mapping

from execution_risk import number

ACCOUNTING_VERSION = "fixed-exit-v2.18"
FEE_RATE = 0.0005
EXIT_SLIPPAGE = 0.0015
BAR_MS = 300_000
DAY_MS = 86_400_000
PARTIAL = "partial_entry_bar_or_both_levels_touched"
UNKNOWN_FUNDING = "exit_and_funding_order_unknown"


def stress_long_exit(row, result):
    """Double fees and entry/exit impact on a frozen long trade, leaving funding unchanged."""
    entry, stop, ask = (number(row[key]) for key in ('simulated_entry_price', 'initial_stop', 'reference_ask'))
    if not 0 < stop < entry or not 0 < ask <= entry * Decimal('1.0000000001'):
        raise ValueError('INVALID_ENTRY_SLIPPAGE')
    extra = float(max(entry - ask, 0) / (entry - stop))
    return extra, result['net_r'] - result['fees_r'] - result['exit_slippage_r'] - extra


def horizon_ms(entry_ms):
    return ((entry_ms + DAY_MS + BAR_MS - 1) // BAR_MS) * BAR_MS


def _timestamp(value):
    if isinstance(value, bool) or not isinstance(value, (int, str)) or not str(value).isdecimal():
        raise ValueError("INVALID_MILLISECOND_TIMESTAMP")
    return int(value)


@dataclass(frozen=True)
class Fill:
    exit_ms: int
    reason: str
    price: Decimal | None = None
    ambiguity: str | None = None
    gross: Decimal | None = None
    fees: Decimal | None = None
    slip: Decimal | None = None
    funding: Decimal | None = None
    net: Decimal | None = None


def _payment(events, entry_ms, end, timed, side, qty, symbol):
    seen = set()
    total = Decimal(0)
    for event in events:
        at = _timestamp(event["fundingTime"])
        if at <= entry_ms or at > end or (at == end and not timed):
            continue
        kind = str(event.get("rateType") or "REGULAR").upper()
        if (at, kind) in seen or kind not in ("REGULAR", "SPECIAL"):
            raise ValueError("DUPLICATE_OR_INVALID_FUNDING")
        seen.add((at, kind))
        rate, mark = number(event["fundingRate"]), number(event.get("markPrice"))
        if mark <= 0 or (symbol and event.get("symbol", symbol) != symbol):
            raise ValueError("INVALID_FUNDING_MARK_OR_SYMBOL")
        if not timed and at > end - BAR_MS and rate != 0:
            return None
        total += qty * mark * rate * side
    return total


def account_fill(decision, *, entry_ms, entry, funding, symbol, qty=Decimal(1), side=1,
                 fee_rate=Decimal(str(FEE_RATE)), slippage=Decimal(str(EXIT_SLIPPAGE))):
    """Apply the common V2.18 cash flows to a validated Decimal exit decision."""
    if decision is None or decision.ambiguity:
        return decision
    price = decision.price
    events = funding(decision.exit_ms) if callable(funding) else funding
    paid = _payment(events, entry_ms, decision.exit_ms, decision.reason == "TIME_24H",
                    side, qty, symbol)
    if paid is None:
        return Fill(decision.exit_ms, "AMBIGUOUS", ambiguity=UNKNOWN_FUNDING)
    gross = qty * side * (price - entry)
    fees = qty * (entry + price) * fee_rate
    slip = qty * price * slippage
    return Fill(decision.exit_ms, decision.reason, price, None, gross, fees, slip,
                paid, gross-fees-slip-paid)


def validated_bars(bars, first, through):
    """Yield adjacent, fully closed five-minute candles in [first, through)."""
    expected = first
    for bar in bars:
        if isinstance(bar, Mapping):
            at, end = _timestamp(bar["open_time"]), _timestamp(bar["close_time"])+1
            prices = (bar[k] for k in ("open", "high", "low", "close"))
        else:
            at, end = _timestamp(bar[0]), _timestamp(bar[6])+1
            prices = bar[1:5]
        if at < first or at >= through:
            continue
        o, h, l, c = map(number, prices)
        if at != expected or end != at + BAR_MS or not 0 < l <= min(o, c) <= max(o, c) <= h:
            raise ValueError("INCOMPLETE_OR_INVALID_5M_PATH")
        expected = end
        yield at, end, o, h, l, c
    if expected != through:
        raise ValueError("INCOMPLETE_OR_INVALID_5M_PATH")


def settle_exit(*, entry_ms, entry_price, initial_stop, target_price, bars, funding,
                quantity=1, side=1, through_ms=None, symbol=None,
                fee_rate=FEE_RATE, slippage=EXIT_SLIPPAGE, reserve_partial=False):
    """Return a decimal cash fill, or None when more bars are required.

    Funding can be an iterable or a deferred provider taking exit_ms.
    through_ms is the last known boundary, defaulting to the full 24h
    horizon. A single-slot allocator can retain the slot on a partial
    entry-bar touch until the first subsequent certain exit or timeout.
    """
    entry_ms = _timestamp(entry_ms)
    entry, stop, target, qty = map(number, (entry_price, initial_stop, target_price, quantity))
    fee_rate, slippage = number(fee_rate), number(slippage)
    if (type(side) is not int or side not in (-1, 1) or min(entry, stop, qty, target) <= 0
            or side*(entry-stop) <= 0 or side*(target-entry) <= 0 or min(fee_rate, slippage) < 0):
        raise ValueError("INVALID_FIXED_EXIT_INPUT")
    horizon = horizon_ms(entry_ms)
    through = horizon if through_ms is None else min(horizon, _timestamp(through_ms)//BAR_MS*BAR_MS)
    first = entry_ms // BAR_MS * BAR_MS
    partial = False
    decision = None
    for at, end, o, h, l, c in validated_bars(bars, first, through):
        if decision is not None:
            continue
        stopped = l <= stop if side == 1 else h >= stop
        reached = h >= target if side == 1 else l <= target
        if not (stopped or reached or end == horizon):
            continue
        if at < entry_ms and reserve_partial:
            partial = True
            continue
        if partial or at < entry_ms or (stopped and reached):
            decision = Fill(end, "AMBIGUOUS", ambiguity=PARTIAL)
        elif stopped:
            decision = Fill(end, "STOP", min(o, stop) if side == 1 else max(o, stop))
        elif reached:
            decision = Fill(end, "TARGET", target)
        else:
            decision = Fill(end, "TIME_24H", c)
    return account_fill(decision, entry_ms=entry_ms, entry=entry, funding=funding,
                        symbol=symbol, qty=qty, side=side, fee_rate=fee_rate, slippage=slippage)


def evaluate_exit(*, entry_ms, entry_price, initial_stop, bars, funding, target_r=1,
                  fee_rate=FEE_RATE, slippage=EXIT_SLIPPAGE, side=1,
                  target_price=None, symbol=None):
    """Score one fully observed 24h path. Returns floats in original price-risk units."""
    entry, stop, multiple = map(number, (entry_price, initial_stop, target_r))
    if multiple <= 0:
        raise ValueError("INVALID_TARGET_MULTIPLE")
    risk = abs(entry-stop)
    target = entry + side * multiple * risk if target_price is None else number(target_price)
    fill = settle_exit(entry_ms=entry_ms, entry_price=entry, initial_stop=stop, target_price=target,
                       bars=bars, funding=funding, fee_rate=fee_rate, slippage=slippage,
                       side=side, symbol=symbol)
    if fill is None:
        raise ValueError("HORIZON_PENDING")
    reason = f"TARGET_{float(multiple):g}R" if fill.reason == "TARGET" else fill.reason
    return fill_in_r(fill, risk, reason, target)


def fill_in_r(fill, risk, reason, target=None):
    """Report a single fill in original price-risk units, withholding uncertain outcomes."""
    amounts = dict(gross_r=fill.gross, fees_r=fill.fees, exit_slippage_r=fill.slip,
                   funding_r=fill.funding, net_r=fill.net)
    return dict(accounting_version=ACCOUNTING_VERSION, target_price=None if target is None else float(target),
                exit_ms=fill.exit_ms,
                exit_price=None if fill.price is None else float(fill.price), exit_reason=reason,
                ambiguous=bool(fill.ambiguity), ambiguity_reason=fill.ambiguity,
                **{k: float(v/risk) if v is not None else None for k, v in amounts.items()})
