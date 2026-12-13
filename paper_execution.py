"""Conservative paper fills using public USD-M testnet market data only.

These are synthetic estimates, not exchange orders or profitability evidence.
Funding is not modelled. Missing history and ambiguous candle paths remain
explicitly unresolved and continue occupying execution capacity.
"""

from __future__ import annotations

import hashlib
import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from time import monotonic
from typing import Any

from execution_ledger import ExecutionLedger


MINUTE_MS = 60_000
MAX_BARS = 1000
MAX_QUOTE_AGE_MS = 10_000


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("an aware datetime is required")
    return value.astimezone(timezone.utc)


def _iso(value: datetime) -> str:
    return _utc(value).isoformat().replace("+00:00", "Z")


def _parse(value: str) -> datetime:
    return _utc(datetime.fromisoformat(value.replace("Z", "+00:00")))


def _decimal(value: Any, name: str, *, zero: bool = False) -> Decimal:
    if isinstance(value, bool):
        raise ValueError(f"invalid {name}")
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"invalid {name}") from None
    if not number.is_finite() or (number < 0 if zero else number <= 0):
        raise ValueError(f"invalid {name}")
    return number


def _ms(value: datetime) -> int:
    return int(_utc(value).timestamp() * 1000)


def _at_ms(value: int) -> str:
    return _iso(datetime.fromtimestamp(value / 1000, timezone.utc))


def _client_id(signal_id: str, suffix: str) -> str:
    return f"paper-{suffix}-" + hashlib.sha256(signal_id.encode("utf-8")).hexdigest()[:24]


def _quote(payload: Any, symbol: str, now_ms: int) -> Decimal:
    if not isinstance(payload, dict) or payload.get("symbol") != symbol:
        raise ValueError("QUOTE_INVALID_SYMBOL")
    timestamp = payload.get("time")
    if isinstance(timestamp, bool) or not isinstance(timestamp, int):
        raise ValueError("QUOTE_TIMESTAMP_MISSING")
    age = now_ms - timestamp
    if age < 0 or age > MAX_QUOTE_AGE_MS:
        raise ValueError("QUOTE_STALE_OR_FUTURE")
    bid = _decimal(payload.get("bidPrice"), "QUOTE_BID_INVALID")
    ask = _decimal(payload.get("askPrice"), "QUOTE_ASK_INVALID")
    if ask < bid:
        raise ValueError("QUOTE_CROSSED")
    return bid


def _bars(payload: Any, start: int, end: int, now_ms: int) -> list[dict]:
    """Require an unbroken, fully closed window before making exit claims."""
    if not isinstance(payload, list):
        raise ValueError("KLINES_INVALID")
    expected_count = max(0, (end - start) // MINUTE_MS + 1)
    if expected_count > MAX_BARS:
        raise ValueError("KLINES_WINDOW_CAP")
    indexed: dict[int, dict] = {}
    for raw in payload:
        if not isinstance(raw, (list, tuple)) or len(raw) < 7:
            raise ValueError("KLINE_INVALID")
        opened, closed = raw[0], raw[6]
        if (isinstance(opened, bool) or not isinstance(opened, int)
                or isinstance(closed, bool) or not isinstance(closed, int)
                or opened % MINUTE_MS or closed != opened + MINUTE_MS - 1):
            raise ValueError("KLINE_TIMESTAMP_INVALID")
        if opened > now_ms:
            raise ValueError("KLINE_FUTURE")
        if closed >= now_ms or opened < start or opened > end:
            continue
        if opened in indexed:
            raise ValueError("KLINE_DUPLICATE")
        opening = _decimal(raw[1], "KLINE_OPEN_INVALID")
        high = _decimal(raw[2], "KLINE_HIGH_INVALID")
        low = _decimal(raw[3], "KLINE_LOW_INVALID")
        closing = _decimal(raw[4], "KLINE_CLOSE_INVALID")
        if not low <= min(opening, closing) <= max(opening, closing) <= high:
            raise ValueError("KLINE_OHLC_INVALID")
        indexed[opened] = {"open_time": opened, "close_time": closed,
                           "open": opening, "high": high, "low": low, "close": closing}
    expected = range(start, end + 1, MINUTE_MS)
    if any(opened not in indexed for opened in expected):
        raise ValueError("KLINES_GAP_OR_MISSING")
    return [indexed[opened] for opened in expected]


def _closed_history(client: Any, symbol: str, start: int, end: int, now_ms: int) -> list[dict]:
    """Fetch complete, disjoint pages. A gap leaves the saved watermark unchanged."""
    bars = []
    while start <= end:
        count = min(MAX_BARS, (end - start) // MINUTE_MS + 1)
        page_end = start + (count - 1) * MINUTE_MS
        raw = client.klines(symbol, interval="1m", start_time=start, limit=count)
        bars.extend(_bars(raw, start, page_end, now_ms))
        start = page_end + MINUTE_MS
    return bars


def open_paper(ledger: ExecutionLedger, signal: dict, plan: dict,
               now: datetime) -> dict:
    """Persist a paper position after the caller claims and validates a signal.

    No network call is made. A repeat call returns the existing position; an
    interrupted write can be recovered from its durable synthetic entry order.
    """
    now = _utc(now)
    signal_id, symbol = signal["signal_id"], signal["symbol"]
    row = ledger.get("paper", signal_id)
    if row is None:
        raise KeyError("paper signal must be claimed before opening")
    if row["signal"].get("symbol") != symbol:
        raise ValueError("paper signal symbol mismatch")
    if row["status"] in {"OPEN", "UNKNOWN", "CLOSED", "AMBIGUOUS"}:
        return row
    if row["status"] != "CLAIMED":
        raise ValueError("paper signal is not claimable")
    direction = signal.get("side", signal.get("direction", "LONG"))
    if str(direction).upper() not in {"BUY", "LONG"}:
        raise ValueError("paper service supports long positions only")
    quantity = _decimal(plan["quantity"], "quantity")
    entry = _decimal(plan["entry_price"], "entry_price")
    stop = _decimal(plan["stop_price"], "stop_price")
    target = _decimal(plan["target_price"], "target_price")
    hold_hours = _decimal(plan["max_hold_hours"], "max_hold_hours")
    fee_bps = _decimal(plan.get("fee_bps", "5"), "fee_bps", zero=True)
    if not stop < entry < target or hold_hours > 24 or fee_bps >= 10000:
        raise ValueError("invalid paper entry plan")
    client_id = _client_id(signal_id, "entry")
    request = {"symbol": symbol, "side": "BUY", "type": "PAPER_SIMULATION",
               "quantity": str(quantity), "reference_price": str(entry),
               "stop_price": str(stop), "target_price": str(target),
               "max_hold_hours": str(hold_hours), "fee_bps": str(fee_bps)}
    existing = next((order for order in ledger.orders("paper", signal_id)
                     if order["client_id"] == client_id), None)
    if existing is not None:
        if existing["request"] != request or existing["response"] is None:
            raise ValueError("paper entry recovery requires its unchanged saved plan")
        fields = existing["response"]["ledger_fields"]
    else:
        opened_ms = _ms(now)
        partial = opened_ms % MINUTE_MS != 0
        fields = {
            "quantity": str(quantity), "entry_price": str(entry),
            "stop_price": str(stop), "target_price": str(target),
            "opened_at": _iso(now),
            "hold_until": _iso(now + timedelta(seconds=float(hold_hours * Decimal(3600)))),
            "last_checked_at": _iso(now),
            "next_bar_open_ms": opened_ms // MINUTE_MS * MINUTE_MS,
            "market_source": "binance_usdm_testnet", "fee_bps": str(fee_bps),
            "paper": True, "funding_status": "not_modelled",
            "partial_bar_unobserved": partial, "partial_entry_bar_checked": not partial,
            "valuation_complete": not partial, "review_required": False,
            "net_pnl_usdt": None, "entry_client_id": client_id,
        }
        ledger.record_order("paper", signal_id, client_id, "PAPER_ENTRY", request,
                            response={"synthetic": True, "ledger_fields": fields},
                            status="SIMULATED_FILLED")
    ledger.update("paper", signal_id, status="OPEN", **fields)
    return ledger.get("paper", signal_id)


def _unknown(ledger: ExecutionLedger, row: dict, now: datetime, reason: str,
             *, review_required: bool = False) -> dict:
    ledger.update("paper", row["signal_id"], status="UNKNOWN",
                  last_checked_at=_iso(now), reconciliation_error=reason,
                  valuation_complete=False, net_pnl_usdt=None,
                  funding_status="not_modelled", review_required=review_required)
    return ledger.get("paper", row["signal_id"])


def _close(ledger: ExecutionLedger, row: dict, exit_price: Decimal,
           closed_at: str, now: datetime, reason: str, fee_bps: Decimal,
           *, bar: dict | None = None) -> dict:
    quantity = _decimal(row["quantity"], "quantity")
    entry = _decimal(row["entry_price"], "entry_price")
    entry_fee_bps = _decimal(row["fee_bps"], "fee_bps", zero=True)
    gross = (exit_price - entry) * quantity
    fees = quantity * (entry * entry_fee_bps + exit_price * fee_bps) / Decimal(10000)
    fields = {
        "exit_price": str(exit_price), "closed_at": closed_at,
        "exit_reason": reason, "last_checked_at": _iso(now),
        "gross_pnl": str(gross), "fees_usdt": str(fees), "net_pnl_usdt": str(gross - fees),
        "funding_status": "not_modelled", "exit_fee_bps": str(fee_bps),
        "valuation_complete": True, "review_required": False,
        "partial_entry_bar_checked": bool(row.get("partial_entry_bar_checked")),
        "reconciliation_error": None,
        "exit_time_precision": "1m_bar" if bar else "quote_observed",
        "exit_bar_open_time": bar["open_time"] if bar else None,
        "exit_bar_close_time": bar["close_time"] if bar else None,
    }
    if reason == "TIME_LIMIT":
        # A late service restart cannot reconstruct the historical executable bid.
        fields["time_limit_delay_ms"] = _ms(now) - _ms(_parse(row["hold_until"]))
    client_id = _client_id(row["signal_id"], "exit")
    fields["exit_client_id"] = client_id
    ledger.record_order("paper", row["signal_id"], client_id, "PAPER_EXIT",
                        {"symbol": row["signal"]["symbol"], "side": "SELL",
                         "type": "PAPER_SIMULATION", "quantity": str(quantity),
                         "reference_price": str(exit_price), "exit_reason": reason},
                        response={"synthetic": True, "ledger_fields": fields},
                        status="SIMULATED_FILLED")
    ledger.update("paper", row["signal_id"], status="CLOSED", **fields)
    return ledger.get("paper", row["signal_id"])


def reconcile_paper(ledger: ExecutionLedger, client: Any, now: datetime,
                    fee_bps: Decimal = Decimal("5")) -> list[dict]:
    """Recover interrupted claims and reconcile positions without signed calls.

    ``client`` needs only public ``klines`` and ``ticker`` methods. An incomplete
    history, stale quote or inaccessible source never fabricates a fill. Missing
    windows can recover next run; a partial entry candle that may have touched a
    barrier requires review because its pre-entry path cannot be separated.
    """
    now = _utc(now)
    fee_bps = _decimal(fee_bps, "fee_bps", zero=True)
    if fee_bps >= 10000:
        raise ValueError("invalid fee_bps")
    now_ms = _ms(now)
    started = monotonic()
    results = []
    for row in ledger.list("paper", ("CLAIMED", "OPEN", "UNKNOWN")):
        signal_id = row["signal_id"]
        saved_orders = ledger.orders("paper", signal_id)
        if row["status"] == "CLAIMED":
            saved_entry = next((order for order in saved_orders
                                if order["kind"] == "PAPER_ENTRY"), None)
            if saved_entry is None:
                # A plan is not a fill. A crash before durable entry intent
                # must never create a backdated fill at an old quoted price.
                ledger.update("paper", signal_id, status="REJECTED",
                              reason="INTERRUPTED_BEFORE_PAPER_ENTRY",
                              last_checked_at=_iso(now), recovery_action="ABORTED_WITHOUT_FILL",
                              paper=True, market_source="binance_usdm_testnet",
                              valuation_complete=True, review_required=False,
                              net_pnl_usdt=None, funding_status="not_modelled")
                results.append(ledger.get("paper", signal_id))
                continue
            response = saved_entry["response"]
            fields = response.get("ledger_fields") if isinstance(response, dict) else None
            required = {"quantity", "entry_price", "stop_price", "target_price", "opened_at",
                        "hold_until", "next_bar_open_ms", "fee_bps", "paper"}
            if (not isinstance(fields, dict) or not required.issubset(fields)
                    or response.get("synthetic") is not True or fields.get("paper") is not True):
                results.append(_unknown(ledger, row, now, "PAPER_ENTRY_RECOVERY_INVALID",
                                        review_required=True))
                continue
            ledger.update("paper", signal_id, status="OPEN", **fields)
            row = ledger.get("paper", signal_id)
        # Restore an exit persisted before a process crash interrupted its state update.
        saved_exit = next((order for order in saved_orders
                           if order["kind"] == "PAPER_EXIT" and order["response"]), None)
        if saved_exit is not None:
            ledger.update("paper", signal_id, status="CLOSED",
                          **saved_exit["response"]["ledger_fields"])
            results.append(ledger.get("paper", signal_id))
            continue
        if row.get("review_required"):
            results.append(row)
            continue
        symbol = row["signal"]["symbol"]
        observed_now = now
        try:
            opened_ms = _ms(_parse(row["opened_at"]))
            if opened_ms > now_ms:
                raise ValueError("POSITION_OPENED_IN_FUTURE")
            start = row["next_bar_open_ms"]
            if isinstance(start, bool) or not isinstance(start, int) or start % MINUTE_MS:
                raise ValueError("POSITION_WATERMARK_INVALID")
            if start > now_ms // MINUTE_MS * MINUTE_MS:
                raise ValueError("POSITION_WATERMARK_IN_FUTURE")
            hold_until = _parse(row["hold_until"])
            deadline_ms = _ms(hold_until)
            if not 0 < deadline_ms - opened_ms <= 24 * 60 * MINUTE_MS:
                raise ValueError("POSITION_HOLD_LIMIT_INVALID")
            if not opened_ms // MINUTE_MS <= start // MINUTE_MS <= deadline_ms // MINUTE_MS:
                raise ValueError("POSITION_WATERMARK_INVALID")
            # The 24h position limit bounds work to two pages even after a long
            # outage. Never attribute a post-deadline candle to the strategy.
            end = min(now_ms, deadline_ms) // MINUTE_MS * MINUTE_MS - MINUTE_MS
            bars = _closed_history(client, symbol, start, end, now_ms)
            quote = client.ticker(symbol)
            # The quote is acquired after the caller's as-of instant. Account
            # for request latency instead of accepting genuinely future quotes
            # or accidentally rejecting every fresh exchange response.
            observed_now = now + timedelta(seconds=max(0.0, monotonic() - started))
            observed_ms = _ms(observed_now)
            bid = _quote(quote, symbol, observed_ms)
            if observed_ms // MINUTE_MS != now_ms // MINUTE_MS:
                raise ValueError("MARKET_WINDOW_ADVANCED")
            stop = _decimal(row["stop_price"], "stop_price")
            target = _decimal(row["target_price"], "target_price")
            entry = _decimal(row["entry_price"], "entry_price")
            quantity = _decimal(row["quantity"], "quantity")
            if not stop < entry < target:
                raise ValueError("POSITION_PLAN_INVALID")
            partial_checked = row.get("partial_entry_bar_checked", False)
            finished = False
            for bar in bars:
                touched_stop, touched_target = bar["low"] <= stop, bar["high"] >= target
                if bar["open_time"] < opened_ms:
                    if touched_stop or touched_target:
                        results.append(_unknown(ledger, row, observed_now, "PARTIAL_ENTRY_BAR_TOUCH",
                                                review_required=True))
                        finished = True
                        break
                    partial_checked = True
                    row = {**row, "partial_entry_bar_checked": True}
                    continue
                if touched_stop and touched_target:
                    ledger.update("paper", signal_id, status="AMBIGUOUS",
                                  last_checked_at=_iso(observed_now), exit_reason="BOTH_BARRIERS_IN_ONE_BAR",
                                  ambiguous_bar_open_time=bar["open_time"],
                                  ambiguous_bar_close_time=bar["close_time"],
                                  gross_pnl=None, fees_usdt=None, net_pnl_usdt=None,
                                  funding_status="not_modelled", valuation_complete=False,
                                  review_required=True, reconciliation_error=None)
                    results.append(ledger.get("paper", signal_id))
                    finished = True
                    break
                if touched_stop or touched_target:
                    # A gap below the long stop loses the opening-price gap;
                    # a favourable gap above the target receives no extra gain.
                    price = min(stop, bar["open"]) if touched_stop else target
                    results.append(_close(ledger, row, price, _at_ms(bar["close_time"]), observed_now,
                                          "STOP" if touched_stop else "TARGET", fee_bps, bar=bar))
                    finished = True
                    break
            if finished:
                continue
            if hold_until <= observed_now:
                if row.get("partial_bar_unobserved") and not partial_checked:
                    results.append(_unknown(ledger, row, observed_now, "PARTIAL_ENTRY_BAR_UNOBSERVED"))
                else:
                    results.append(_close(ledger, row, bid, _iso(observed_now), observed_now, "TIME_LIMIT", fee_bps))
                continue
            ledger.update("paper", signal_id, status="OPEN", last_checked_at=_iso(observed_now),
                          next_bar_open_ms=end + MINUTE_MS if bars else start,
                          partial_entry_bar_checked=partial_checked,
                          mark_price=str(bid), mark_time=_iso(observed_now),
                          unrealized_pnl_usdt=str((bid - entry) * quantity),
                          valuation_complete=partial_checked,
                          reconciliation_error=None, funding_status="not_modelled")
            results.append(ledger.get("paper", signal_id))
        except (KeyError, ValueError, TypeError, InvalidOperation) as error:
            # Validation reasons are fixed labels; raw responses and URLs are not logged.
            reason = str(error) if (isinstance(error, ValueError)
                                   and re.fullmatch(r"[A-Z_]{1,64}", str(error))) else type(error).__name__
            results.append(_unknown(ledger, row, observed_now, reason))
        except Exception as error:
            results.append(_unknown(ledger, row, observed_now, "MARKET_DATA_ERROR:" + type(error).__name__))
    return results
