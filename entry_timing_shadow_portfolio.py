"""Five-minute marked equity of the completed, paired timing-shadow plans."""
from __future__ import annotations

from collections import defaultdict
from contextlib import closing, nullcontext
from functools import lru_cache, partial
import json
import math
import sqlite3

from strategy_research import BAR_MS, EXIT_SLIPPAGE, FEE_RATE, timestamp


INITIAL_CASH_USDT = 10000.0


def _mark_closes(db, symbol, first, end):
    # At exit the position settles at its modeled fill. Only preceding closes
    # while it was open require a mark. No contract-close price substitution.
    if first == end:
        return {}
    if db is None:
        raise ValueError("MARK_CACHE_UNAVAILABLE")
    rows = db.execute(
        "SELECT open_ms,payload FROM market_bars WHERE symbol=? AND kind='marks' "
        "AND open_ms>=? AND open_ms<? ORDER BY open_ms", (symbol, first, end))
    closes = {}
    for at, payload in rows:
        bar = json.loads(payload)
        price = float(bar["close"])
        if (at != first + len(closes) * BAR_MS or bar["open_time"] != at
                or bar["close_time"] != at + BAR_MS - 1 or not math.isfinite(price) or price <= 0):
            raise ValueError("INVALID_MARK_PATH")
        closes[at + BAR_MS] = price
    if len(closes) != (end - first) // BAR_MS:
        raise ValueError("INCOMPLETE_MARK_PATH")
    return closes


def _position_events(events, mark_closes, entry, outcome, market):
    path = outcome["replay"]
    start, end = path["entry_ms"], path["exit_ms"]
    price, exit_price, quantity = path["entry_price"], path["exit_price"], float(entry["recommended_quantity"])
    if (outcome["status"] != "complete" or path["execution_ambiguous"]
            or start != timestamp(entry["quote_observed_utc"]) or end <= start or end % BAR_MS
            or path["symbol"] != entry["symbol"] or price != float(entry["simulated_entry_price"])
            or not all(math.isfinite(v) and v > 0 for v in (price, exit_price, quantity))
            or not math.isclose(quantity * (price - float(entry["initial_stop"])), outcome["initial_price_risk_usdt"])):
        raise ValueError("INVALID_PAIRED_TRADE")

    notional = price * quantity
    events[start].append(("entry", -notional * FEE_RATE, notional, 0.0))
    previous_unrealized = 0.0
    for at, mark in mark_closes(entry["symbol"], start // BAR_MS * BAR_MS, end - BAR_MS).items():
        unrealized = (mark - price) * quantity
        events[at].append(("mark", 0.0, 0.0, unrealized - previous_unrealized))
        previous_unrealized = unrealized
    funding_times = set()
    for event in market["funding"]:
        at = int(event["fundingTime"])
        if start < at <= end:
            amount = quantity * float(event["markPrice"]) * float(event["fundingRate"])
            if (at in funding_times or not math.isfinite(amount)
                    or event.get("symbol", entry["symbol"]) != entry["symbol"]):
                raise ValueError("INVALID_FUNDING_PATH")
            funding_times.add(at)
            events[at].append(("funding", -amount, 0.0, 0.0))
    realized = quantity * (exit_price - price) - quantity * exit_price * (FEE_RATE + EXIT_SLIPPAGE)
    events[end].append(("exit", realized, -notional, -previous_unrealized))


def portfolio_drawdown(outcomes, entries, market_inputs, paired_count, mark_database):
    """Drawdown conditional on the resolved cohort, never an account statement.

    Each branch has its own unlevered 10,000 USDT starting equity. Use each
    captured quantity, reserve its full notional, and mark concurrent positions
    together at 5m closes. If all captured entries cannot be funded, the
    matched portfolio is unknown; do not resize or drop an entry after the fact.
    """
    result = {"portfolio_drawdown_status": "incomplete_data", "portfolio_drawdown_reason": None,
              "portfolio_max_drawdown_usdt": None, "portfolio_max_drawdown_pct": None,
              "portfolio_ending_equity_usdt": None, "portfolio_peak_open_positions": None}
    if not paired_count:
        return dict(result, portfolio_drawdown_status="no_paired_plans",
                    portfolio_drawdown_reason="NO_COMPLETE_PAIRED_PLANS")
    events = defaultdict(list)
    if outcomes:
        try:
            source = (closing(sqlite3.connect(mark_database.resolve().as_uri() + "?mode=ro", uri=True, timeout=1))
                      if mark_database.is_file() else nullcontext())
            with source as db:
                if db is not None:
                    db.execute("BEGIN")
                mark_closes = lru_cache(maxsize=64)(partial(_mark_closes, db))
                for outcome in outcomes:
                    sid = outcome["shadow_id"]
                    _position_events(events, mark_closes, entries[sid], outcome, market_inputs[sid])
        except sqlite3.Error:
            return dict(result, portfolio_drawdown_reason="MARK_CACHE_UNAVAILABLE")
        except (ValueError, OverflowError, TypeError, KeyError) as exc:
            reason = str(exc)
            known = {"INVALID_PAIRED_TRADE", "INCOMPLETE_MARK_PATH", "INVALID_MARK_PATH", "INVALID_FUNDING_PATH",
                     "MARK_CACHE_UNAVAILABLE"}
            return dict(result, portfolio_drawdown_reason=reason if reason in known else "INVALID_PORTFOLIO_INPUT")

    cash = peak = INITIAL_CASH_USDT
    reserved = unrealized = max_drawdown = max_drawdown_pct = 0.0
    active = peak_active = 0
    priority = {"funding": 0, "exit": 1, "entry": 2, "mark": 3}
    for at in sorted(events):
        for kind, cash_delta, reserve_delta, mark_delta in sorted(events[at], key=lambda e: priority[e[0]]):
            cash += cash_delta
            reserved += reserve_delta
            unrealized += mark_delta
            if kind == "entry":
                if reserved > cash + 1e-8:
                    return dict(result, portfolio_drawdown_reason="INSUFFICIENT_UNLEVERED_CASH")
                active += 1
            elif kind == "exit":
                active -= 1
        peak_active = max(peak_active, active)
        if at % BAR_MS == 0:
            equity = cash + unrealized
            peak = max(peak, equity)
            max_drawdown = max(max_drawdown, peak - equity)
            max_drawdown_pct = max(max_drawdown_pct, (peak - equity) / peak * 100)
    net = sum(o["net_pnl_usdt"] for o in outcomes)
    if not math.isclose(cash - INITIAL_CASH_USDT, net, abs_tol=1e-7, rel_tol=1e-9):
        return dict(result, portfolio_drawdown_reason="NET_PNL_RECONCILIATION_FAILED")
    return dict(result, portfolio_drawdown_status="complete",
                portfolio_max_drawdown_usdt=max_drawdown, portfolio_max_drawdown_pct=max_drawdown_pct,
                portfolio_ending_equity_usdt=cash, portfolio_peak_open_positions=peak_active)
