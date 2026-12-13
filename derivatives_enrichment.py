#!/usr/bin/env python3
"""Collect bounded USDⓈ-M derivative context for the current Top 50.

The output deliberately remains separate from the spot-strength score.  It is
used for research, contract-risk filtering, and preliminary position scaling.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, NamedTuple
from urllib.parse import urlencode

from binance_history_cache import FOUR_HOURS_MS, fetch_closed_klines, fetch_published_funding
from binance_rate_limit import BinanceBudgetError, BinanceRateLimitError, RateLimitStateError
from execution_model import model_long_entry, model_long_exit
from oi_price_analyzer import (
    OIPriceQuadrant,
    aligned_price_changes,
    analyze_oi_price,
    combined_contract_multiplier,
)
from pipeline_utils import atomic_write_csv, atomic_write_json


FUTURES_BASE = "https://fapi.binance.com"
HISTORY_PERIOD = "4h"
HISTORY_LIMIT = 180  # Backfill the maximum documented 30-day window at 4h grain.
DEFAULT_TARGET_NOTIONAL_USDT = 10_000.0
HISTORY_OUTPUT_NAME = "binance_derivatives_history.json"
HISTORY_KEYS = (
    "open_interest_history",
    "basis_history",
    "funding_history",
    "futures_price_history",
)

CSV_FIELDS = [
    "strength_rank",
    "symbol",
    "signal_bar_close_utc",
    "observed_utc",
    "open_interest",
    "open_interest_value_usdt",
    "oi_change_4h_pct",
    "oi_change_24h_pct",
    "price_change_4h_pct",
    "price_change_24h_pct",
    "oi_quadrant_4h",
    "oi_quadrant_24h",
    "oi_multiplier",
    "oi_stop_distance_multiplier",
    "oi_trade_allowed",
    "basis_rate_bps",
    "annualized_basis_rate_pct",
    "basis_source",
    "funding_24h_bps",
    "last_funding_rate_bps",
    "mark_price",
    "index_price",
    "premium_bps",
    "best_bid",
    "best_ask",
    "open_quote_time_utc",
    "open_spot_bid",
    "open_spot_ask",
    "open_futures_bid",
    "open_futures_ask",
    "simulated_entry_price",
    "entry_slippage_bps",
    "exit_slippage_bps",
    "entry_slippage_source",
    "execution_model_version",
    "spread_bps",
    "bid_depth_10bps_usdt",
    "ask_depth_10bps_usdt",
    "bid_depth_50bps_usdt",
    "ask_depth_50bps_usdt",
    "target_notional_usdt",
    "buy_slippage_bps",
    "sell_slippage_bps",
    "target_depth_sufficient",
    "adl_risk",
    "base_crowding_state",
    "base_crowding_multiplier",
    "crowding_state",
    "crowding_multiplier",
    "crowding_reasons",
    "data_complete",
    "data_errors",
    "data_warnings",
]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def utc_from_ms(value: Any) -> str:
    return datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc).isoformat().replace(
        "+00:00", "Z"
    )


def finite_float(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def rounded(value: float | None, digits: int = 8) -> float | None:
    return None if value is None else round(value, digits)


def require_object_rows(payload: Any, *, endpoint: str) -> list[dict[str, Any]]:
    """Validate an endpoint that must return a JSON array of objects."""
    if not isinstance(payload, list):
        api_detail = ""
        if isinstance(payload, dict):
            code = payload.get("code")
            message = payload.get("msg")
            if code is not None or message is not None:
                api_detail = f" (code={code}, message={message})"
        raise ValueError(
            f"{endpoint} expected an array, received {type(payload).__name__}"
            f"{api_detail}"
        )
    invalid_index = next(
        (index for index, item in enumerate(payload) if not isinstance(item, dict)),
        None,
    )
    if invalid_index is not None:
        raise ValueError(
            f"{endpoint} item {invalid_index} expected an object, received "
            f"{type(payload[invalid_index]).__name__}"
        )
    return payload


def require_object(payload: Any, *, endpoint: str) -> dict[str, Any]:
    """Validate an endpoint that must return one JSON object."""
    if not isinstance(payload, dict):
        raise ValueError(
            f"{endpoint} expected an object, received {type(payload).__name__}"
        )
    return payload


def fetch_json(
    url: str,
    *,
    attempts: int = 4,
    timeout_seconds: int = 45,
    validator: Callable[[Any], Any] | None = None,
) -> Any:
    """Fetch public Binance JSON using curl and bounded exponential backoff."""
    from binance_rate_limit import run_public_curl
    command = [
        "curl",
        "--fail",
        "--silent",
        "--show-error",
        "--location",
        "--connect-timeout",
        str(min(10, timeout_seconds)),
        "--max-time",
        str(timeout_seconds),
        "--header",
        "Accept: application/json",
        "--header",
        "User-Agent: binance-derivatives-research/1.0",
        url,
    ]
    last_error = "unknown error"
    for attempt in range(1, attempts + 1):
        result = run_public_curl(command, url, runner=subprocess.run)
        if result.returncode == 0:
            try:
                payload = json.loads(result.stdout)
                if validator is not None:
                    validator(payload)
                return payload
            except json.JSONDecodeError as exc:
                last_error = f"invalid JSON: {exc}"
            except (TypeError, ValueError) as exc:
                # Binance can occasionally return a JSON error object with a
                # successful HTTP status. Treat an unexpected response shape
                # as retryable instead of letting a parser iterate its keys.
                last_error = f"unexpected JSON shape: {exc}"
        else:
            last_error = result.stderr.strip() or f"curl exit {result.returncode}"
        if attempt < attempts:
            time.sleep(0.75 * (2 ** (attempt - 1)) + random.uniform(0.0, 0.35))
    raise RuntimeError(f"GET {url} failed after {attempts} attempts: {last_error}")


def futures_url(path: str, **params: Any) -> str:
    clean = {key: value for key, value in params.items() if value is not None}
    return f"{FUTURES_BASE}{path}?{urlencode(clean)}"


def pct_change(current: float | None, previous: float | None) -> float | None:
    if current is None or previous is None or previous <= 0:
        return None
    return (current / previous - 1.0) * 100.0


def normalize_oi_history(payload: list[dict[str, Any]]) -> list[dict[str, Any]]:
    payload = require_object_rows(payload, endpoint="openInterestHist")
    output = []
    for item in sorted(payload, key=lambda row: int(row.get("timestamp") or 0)):
        timestamp = item.get("timestamp")
        if timestamp in (None, ""):
            continue
        output.append(
            {
                "timestamp_utc": utc_from_ms(timestamp),
                "sum_open_interest": finite_float(item.get("sumOpenInterest")),
                "sum_open_interest_value_usdt": finite_float(
                    item.get("sumOpenInterestValue")
                ),
            }
        )
    return output


def compute_oi_metrics(rows: list[dict[str, Any]]) -> dict[str, float | None]:
    if not rows:
        return {
            "open_interest": None,
            "open_interest_value_usdt": None,
            "oi_change_4h_pct": None,
            "oi_change_24h_pct": None,
        }
    values = [finite_float(row.get("sum_open_interest_value_usdt")) for row in rows]
    latest = values[-1]
    return {
        "open_interest": finite_float(rows[-1].get("sum_open_interest")),
        "open_interest_value_usdt": latest,
        "oi_change_4h_pct": pct_change(latest, values[-2] if len(values) >= 2 else None),
        "oi_change_24h_pct": pct_change(latest, values[-7] if len(values) >= 7 else None),
    }


def _exact_utc_ms(value: Any) -> int | None:
    if not isinstance(value, str):
        return None
    try:
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if stamp.tzinfo is None or stamp.microsecond % 1000:
            return None
        return round(stamp.timestamp() * 1000)
    except (ValueError, OverflowError, OSError):
        return None


def _positive_market_value(value: Any) -> float | None:
    parsed = finite_float(value)
    return parsed if not isinstance(value, bool) and parsed is not None and parsed > 0 else None


class _AlignedObservations(NamedTuple):
    slots: list[int]
    contracts: dict[int, float]
    notional_usdt: dict[int, float]
    bars: dict[int, tuple[float, float, float, float]]


def _aligned_observations(signal_bar_close_utc: str | None, oi_history: list[dict],
                          futures_bars: list[dict]) -> _AlignedObservations:
    """Require unique observations on the exact UTC grid; a candle closes at T-1ms."""
    close_ms = _exact_utc_ms(signal_bar_close_utc)
    if close_ms is None or (close_ms + 1) % FOUR_HOURS_MS:
        return _AlignedObservations([], {}, {}, {})
    boundary = close_ms + 1
    slots = list(range(boundary - 6 * FOUR_HOURS_MS, boundary + 1, FOUR_HOURS_MS))
    counts = {slot: set() for slot in slots}
    notionals = {slot: set() for slot in slots}
    candles = {slot: set() for slot in slots}
    for row in oi_history:
        at = _exact_utc_ms(row.get("timestamp_utc"))
        if at in counts:
            counts[at].add(_positive_market_value(row.get("sum_open_interest")))
            notionals[at].add(_positive_market_value(row.get("sum_open_interest_value_usdt")))
    for row in futures_bars:
        at = row.get("close_time")
        if type(at) is not int or at + 1 not in candles:
            continue
        cell = candles[at + 1]
        open_price, high, low, close = (_positive_market_value(row.get(key))
                                         for key in ("open", "high", "low", "close"))
        if (row.get("open_time") != at + 1 - FOUR_HOURS_MS
                or None in (open_price, high, low, close)
                or not low <= min(open_price, close) <= max(open_price, close) <= high):
            cell.add(None)
        else:
            cell.add((open_price, high, low, close))

    def unique(cells):
        return {at: next(iter(values)) for at, values in cells.items()
                if len(values) == 1 and None not in values}

    return _AlignedObservations(slots, unique(counts), unique(notionals), unique(candles))


def _direction_inputs(signal_bar_close_utc: str | None, aligned: _AlignedObservations) -> dict:
    result = {"as_of_bar_close_utc": None, "oi_contract_change_4h_pct": None,
              "oi_contract_change_24h_pct": None, "price_change_4h_pct": None,
              "price_change_24h_pct": None, "high_4h": None, "low_4h": None}
    if not aligned.slots:
        return result
    result["as_of_bar_close_utc"] = signal_bar_close_utc
    boundary = aligned.slots[-1]
    if boundary in aligned.bars:
        result["high_4h"], result["low_4h"] = aligned.bars[boundary][1:3]
    for hours in (4, 24):
        horizon = aligned.slots[-(hours // 4 + 1):]
        if all(at in aligned.bars and at in aligned.contracts for at in horizon):
            first = horizon[0]
            result[f"oi_contract_change_{hours}h_pct"] = pct_change(aligned.contracts[boundary], aligned.contracts[first])
            result[f"price_change_{hours}h_pct"] = pct_change(aligned.bars[boundary][3], aligned.bars[first][3])
    return result


def build_direction_inputs(signal_bar_close_utc: str | None, oi_history: list[dict],
                           futures_bars: list[dict]) -> dict:
    """Directional research requires complete paired price and contract OI in each horizon."""
    aligned = _aligned_observations(signal_bar_close_utc, oi_history, futures_bars)
    return _direction_inputs(signal_bar_close_utc, aligned)


def _oi_diagnostics(signal_bar_close_utc: str | None, aligned: _AlignedObservations,
                    healthy_pullback: bool | None) -> dict:
    """Compare OI definitions on one grid and classify with the existing long-policy rules."""
    healthy_pullback = healthy_pullback if isinstance(healthy_pullback, bool) else None
    prices = {at: bar[3] for at, bar in aligned.bars.items()}

    def endpoint(at):
        return {"oi_utc": utc_from_ms(at), "price_close_utc": utc_from_ms(at - 1),
                "contract_oi": aligned.contracts.get(at), "notional_oi_usdt": aligned.notional_usdt.get(at),
                "price_close": prices.get(at)}

    windows = {}
    series = {"price": prices, "contract": aligned.contracts, "notional": aligned.notional_usdt}
    for hours in (4, 24):
        horizon = aligned.slots[-(hours // 4 + 1):]
        window = {
            "start": endpoint(horizon[0]) if horizon else None,
            "end": endpoint(horizon[-1]) if horizon else None,
            "unavailable_cells_utc": {},
        }
        for name, values in series.items():
            unavailable = [utc_from_ms(at) for at in horizon if at not in values]
            if unavailable:
                # Keys always refer to the OI boundary, including for its price at T-1ms.
                window["unavailable_cells_utc"][name] = unavailable
            window[f"{name}_change_pct"] = (
                pct_change(values[horizon[-1]], values[horizon[0]]) if horizon and not unavailable else None
            )
        window["available"] = bool(horizon) and not window["unavailable_cells_utc"]
        windows[f"{hours}h"] = window

    result = {
        "schema_version": "2.13.0",
        "signal_bar_close_utc": signal_bar_close_utc,
        "alignment_error": None if aligned.slots else "INVALID_SIGNAL_CLOSE",
        "healthy_pullback": healthy_pullback,
        "windows": windows,
        "paired_both_windows": all(window["available"] for window in windows.values()),
    }
    for unit in ("contract", "notional"):
        assessment = analyze_oi_price(
            price_change_4h_pct=windows["4h"]["price_change_pct"],
            price_change_24h_pct=windows["24h"]["price_change_pct"],
            oi_change_4h_pct=windows["4h"][f"{unit}_change_pct"],
            oi_change_24h_pct=windows["24h"][f"{unit}_change_pct"],
            healthy_pullback=healthy_pullback is True,
        )
        decisions = []
        for horizon_name, window in windows.items():
            item = assessment[f"oi_price_{horizon_name}"]
            window[f"{unit}_quadrant"] = item["quadrant"]
            missing_pullback = (healthy_pullback is None
                                and item["quadrant"] == OIPriceQuadrant.D_LONG_LIQUIDATION.value)
            window[f"{unit}_reason"] = "HEALTHY_PULLBACK_UNAVAILABLE" if missing_pullback else item["reason"]
            decisions.append(None if missing_pullback else item["allowed"])
        available = all(w["price_change_pct"] is not None and w[f"{unit}_change_pct"] is not None
                        for w in windows.values())
        decision = None
        if available:
            if False in decisions:
                decision = False
            elif None not in decisions:
                decision = assessment["oi_trade_allowed"]
        result[f"{unit}_trade_allowed"] = decision
    for window in windows.values():
        window["quadrant_differs"] = (window["contract_quadrant"] != window["notional_quadrant"]
                                      if window["available"] else None)
    contract, notional = result["contract_trade_allowed"], result["notional_trade_allowed"]
    result["trade_allowed_differs"] = contract != notional if None not in (contract, notional) else None
    return result


def _history_sources(history_row, signal_bar_close_utc, public_klines):
    oi = list(history_row.get("open_interest_history") or [])
    bars = list(history_row.get("futures_price_history") or [])
    close_ms = _exact_utc_ms(signal_bar_close_utc)
    if public_klines is not None and close_ms is not None:
        bars.extend(normalize_futures_price_history(public_klines, observed_ms=close_ms + 1))
    return oi, bars


def oi_diagnostics_from_history(history_row: dict, *, signal_bar_close_utc: str | None,
                                healthy_pullback: bool | None, public_klines: list | None = None) -> dict:
    """Read contemporaneous OI and symbol-scoped closed futures bars without fetching."""
    oi, bars = _history_sources(history_row, signal_bar_close_utc, public_klines)
    aligned = _aligned_observations(signal_bar_close_utc, oi, bars)
    return _oi_diagnostics(signal_bar_close_utc, aligned, healthy_pullback)


def direction_inputs_from_history(history_row: dict, *, signal_bar_close_utc: str,
                                  public_klines: list | None = None,
                                  public_oi_history: list | None = None) -> dict:
    """Rebuild one archive symbol, optionally merging its public Binance 4h responses.

    Supply /fapi/v1/klines for the archive symbol (the arrays omit the symbol).
    Public OI rows from /futures/data/openInterestHist must identify that same
    symbol. This function never fetches. Source provenance and availability
    at the historical decision time must be recorded by the caller.
    """
    oi, bars = _history_sources(history_row, signal_bar_close_utc, public_klines)
    if public_oi_history is not None:
        if not history_row.get("symbol") or any(r.get("symbol") != history_row["symbol"]
                                                for r in public_oi_history):
            raise ValueError("public OI symbol does not match archived symbol")
        oi.extend(normalize_oi_history(public_oi_history))
    return build_direction_inputs(signal_bar_close_utc, oi, bars)


def normalize_basis_history(payload: list[dict[str, Any]]) -> list[dict[str, Any]]:
    payload = require_object_rows(payload, endpoint="basis")
    output = []
    for item in sorted(payload, key=lambda row: int(row.get("timestamp") or 0)):
        timestamp = item.get("timestamp")
        if timestamp in (None, ""):
            continue
        output.append(
            {
                "timestamp_utc": utc_from_ms(timestamp),
                "contract_type": str(item.get("contractType") or ""),
                "index_price": finite_float(item.get("indexPrice")),
                # The current Binance response uses futuresPrice. Keep the old
                # name as a compatibility fallback for archived fixtures.
                "contract_price": finite_float(
                    item.get("futuresPrice", item.get("contractPrice"))
                ),
                "basis": finite_float(item.get("basis")),
                "basis_rate": finite_float(item.get("basisRate")),
                "annualized_basis_rate": finite_float(item.get("annualizedBasisRate")),
            }
        )
    return output


def compute_basis_metrics(rows: list[dict[str, Any]]) -> dict[str, float | None]:
    latest = rows[-1] if rows else {}
    basis_rate = finite_float(latest.get("basis_rate"))
    annualized = finite_float(latest.get("annualized_basis_rate"))
    return {
        "basis_rate_bps": None if basis_rate is None else basis_rate * 10_000.0,
        "annualized_basis_rate_pct": None if annualized is None else annualized * 100.0,
    }


def normalize_funding_history(payload: list[dict[str, Any]]) -> list[dict[str, Any]]:
    payload = require_object_rows(payload, endpoint="fundingRate")
    output = []
    for item in sorted(payload, key=lambda row: int(row.get("fundingTime") or 0)):
        timestamp = item.get("fundingTime")
        if timestamp in (None, ""):
            continue
        output.append(
            {
                "funding_time_utc": utc_from_ms(timestamp),
                "funding_rate": finite_float(item.get("fundingRate")),
                "mark_price": finite_float(item.get("markPrice")),
                "rate_type": str(item.get("rateType") or "REGULAR").upper(),
            }
        )
    return output


def compute_funding_metrics(
    rows: list[dict[str, Any]], *, observed_at: datetime
) -> dict[str, float | None]:
    cutoff = observed_at - timedelta(hours=24)
    recent_rates = []
    for row in rows:
        timestamp = datetime.fromisoformat(
            str(row["funding_time_utc"]).replace("Z", "+00:00")
        )
        rate = finite_float(row.get("funding_rate"))
        if timestamp >= cutoff and rate is not None:
            recent_rates.append(rate)
    latest = finite_float(rows[-1].get("funding_rate")) if rows else None
    return {
        "funding_24h_bps": sum(recent_rates) * 10_000.0 if recent_rates else None,
        "last_funding_rate_bps": None if latest is None else latest * 10_000.0,
    }


def _depth_within(
    levels: list[list[str]], mid: float, bps: float, *, bids: bool
) -> float:
    boundary = mid * (1.0 - bps / 10_000.0 if bids else 1.0 + bps / 10_000.0)
    total = 0.0
    for price_text, quantity_text, *_ in levels:
        price = finite_float(price_text)
        quantity = finite_float(quantity_text)
        if price is None or quantity is None or price <= 0 or quantity <= 0:
            continue
        if (bids and price < boundary) or (not bids and price > boundary):
            continue
        total += price * quantity
    return total


def _estimated_slippage_bps(
    levels: list[list[str]], mid: float, target_notional: float, *, buy: bool
) -> float | None:
    remaining = target_notional
    filled_base = 0.0
    filled_quote = 0.0
    for price_text, quantity_text, *_ in levels:
        price = finite_float(price_text)
        quantity = finite_float(quantity_text)
        if price is None or quantity is None or price <= 0 or quantity <= 0:
            continue
        available_quote = price * quantity
        used_quote = min(remaining, available_quote)
        filled_quote += used_quote
        filled_base += used_quote / price
        remaining -= used_quote
        if remaining <= max(1e-8, target_notional * 1e-10):
            break
    if remaining > max(0.01, target_notional * 1e-6) or filled_base <= 0:
        return None
    average_price = filled_quote / filled_base
    cost = average_price / mid - 1.0 if buy else 1.0 - average_price / mid
    return max(0.0, cost * 10_000.0)


def clean_depth_levels(levels: Any, *, limit: int = 5) -> list[list[float]]:
    """Project raw Binance depth levels to bounded numeric JSON pairs."""
    if not isinstance(levels, list):
        return []
    output: list[list[float]] = []
    for level in levels:
        if not isinstance(level, (list, tuple)) or len(level) < 2:
            continue
        price = finite_float(level[0])
        quantity = finite_float(level[1])
        if price is None or quantity is None or price <= 0 or quantity <= 0:
            continue
        output.append([price, quantity])
        if len(output) >= limit:
            break
    return output


def compute_depth_metrics(
    payload: dict[str, Any], target_notional_usdt: float
) -> dict[str, float | bool | None]:
    bids = payload.get("bids") or []
    asks = payload.get("asks") or []
    best_bid = finite_float(bids[0][0]) if bids else None
    best_ask = finite_float(asks[0][0]) if asks else None
    if best_bid is None or best_ask is None or best_bid <= 0 or best_ask <= 0:
        return {
            "best_bid": best_bid,
            "best_ask": best_ask,
            "spread_bps": None,
            "bid_depth_10bps_usdt": None,
            "ask_depth_10bps_usdt": None,
            "bid_depth_50bps_usdt": None,
            "ask_depth_50bps_usdt": None,
            "buy_slippage_bps": None,
            "sell_slippage_bps": None,
            "target_depth_sufficient": False,
        }
    mid = (best_bid + best_ask) / 2.0
    buy_slippage = _estimated_slippage_bps(
        asks, mid, target_notional_usdt, buy=True
    )
    sell_slippage = _estimated_slippage_bps(
        bids, mid, target_notional_usdt, buy=False
    )
    return {
        "best_bid": best_bid,
        "best_ask": best_ask,
        "spread_bps": (best_ask - best_bid) / mid * 10_000.0,
        "bid_depth_10bps_usdt": _depth_within(bids, mid, 10.0, bids=True),
        "ask_depth_10bps_usdt": _depth_within(asks, mid, 10.0, bids=False),
        "bid_depth_50bps_usdt": _depth_within(bids, mid, 50.0, bids=True),
        "ask_depth_50bps_usdt": _depth_within(asks, mid, 50.0, bids=False),
        "buy_slippage_bps": buy_slippage,
        "sell_slippage_bps": sell_slippage,
        "target_depth_sufficient": buy_slippage is not None and sell_slippage is not None,
    }


def fetch_oi_history(symbol: str, *, limit: int = HISTORY_LIMIT) -> list[dict[str, Any]]:
    payload = fetch_json(
        futures_url(
            "/futures/data/openInterestHist",
            symbol=symbol,
            period=HISTORY_PERIOD,
            limit=limit,
        ),
        validator=lambda value: require_object_rows(
            value, endpoint="openInterestHist"
        ),
    )
    return normalize_oi_history(payload)


def normalize_futures_price_history(
    payload: list[list[Any]], *, observed_ms: int
) -> list[dict[str, Any]]:
    output: list[dict[str, Any]] = []
    for item in payload:
        if len(item) < 7:
            continue
        close_time = int(item[6])
        if close_time >= observed_ms:
            continue
        output.append(
            {
                "open_time": int(item[0]),
                "close_time": close_time,
                "open": finite_float(item[1]),
                "high": finite_float(item[2]),
                "low": finite_float(item[3]),
                "close": float(item[4]),
            }
        )
    return sorted(output, key=lambda row: int(row["close_time"]))


def fetch_futures_price_history(
    symbol: str, *, observed_ms: int, limit: int = HISTORY_LIMIT
) -> list[dict[str, Any]]:
    if not 1 <= limit <= 1500:
        raise ValueError("futures history limit must be between 1 and 1500")
    # The original latest-LIMIT request includes the current unfinished bar.
    # Keep that same time window while fetching only missing, closed cells.
    end_ms = observed_ms // FOUR_HOURS_MS * FOUR_HOURS_MS
    start_ms = max(0, end_ms - (limit - 1) * FOUR_HOURS_MS)
    payload = fetch_closed_klines(
        symbol, interval=HISTORY_PERIOD, start_ms=start_ms, end_ms=end_ms,
        fetch=fetch_json, make_url=futures_url,
    )
    return normalize_futures_price_history(payload, observed_ms=observed_ms)


def fetch_basis_history(symbol: str, *, limit: int = HISTORY_LIMIT) -> list[dict[str, Any]]:
    payload = fetch_json(
        futures_url(
            "/futures/data/basis",
            pair=symbol,
            contractType="PERPETUAL",
            period=HISTORY_PERIOD,
            limit=limit,
        ),
        validator=lambda value: require_object_rows(value, endpoint="basis"),
    )
    return normalize_basis_history(payload)


def fetch_funding_history(
    symbol: str, *, start_ms: int, end_ms: int
) -> list[dict[str, Any]]:
    payload = fetch_published_funding(
        symbol, start_ms=start_ms, end_ms=end_ms,
        fetch=fetch_json, make_url=futures_url,
    )
    return normalize_funding_history(payload)


def preliminary_crowding_state(row: dict[str, Any]) -> dict[str, Any]:
    """Return a transparent safety heuristic, not a fitted alpha model."""
    hard: list[str] = []
    caution: list[str] = []

    def number(name: str) -> float | None:
        return finite_float(row.get(name))

    if str(row.get("adl_risk") or "").upper() == "HIGH":
        hard.append("ADL_HIGH")
    if row.get("target_depth_sufficient") is False:
        hard.append("TARGET_DEPTH_INSUFFICIENT")
    if (number("spread_bps") or 0.0) > 20.0:
        hard.append("SPREAD_GT_20BPS")
    if (number("premium_bps") or 0.0) > 100.0:
        hard.append("PREMIUM_GT_100BPS")
    if (number("last_funding_rate_bps") or 0.0) > 10.0:
        hard.append("FUNDING_EVENT_GT_10BPS")

    funding_24h = number("funding_24h_bps")
    if funding_24h is not None and abs(funding_24h) > 20.0:
        caution.append("ABS_FUNDING_24H_GT_20BPS")
    basis_bps = number("basis_rate_bps")
    if basis_bps is not None and abs(basis_bps) > 50.0:
        caution.append("ABS_BASIS_GT_50BPS")
    oi_24h = number("oi_change_24h_pct")
    price_24h = number("price_change_24h_pct")
    if oi_24h is not None and price_24h is not None and oi_24h > 25.0 and abs(price_24h) > 8.0:
        caution.append("OI_AND_PRICE_ACCELERATION")
    slippages = [number("buy_slippage_bps"), number("sell_slippage_bps")]
    if any(value is not None and value > 10.0 for value in slippages):
        caution.append("TARGET_SLIPPAGE_GT_10BPS")
    if not row.get("data_complete"):
        caution.append("PARTIAL_ENRICHMENT")

    if hard:
        return {"state": "blocked", "multiplier": 0.0, "reasons": hard + caution}
    if caution:
        return {"state": "caution", "multiplier": 0.5, "reasons": caution}
    return {"state": "normal", "multiplier": 1.0, "reasons": []}


def enrich_symbol(
    rank_row: dict[str, Any],
    universe_row: dict[str, Any],
    open_quote: dict[str, Any],
    *,
    observed_at: datetime,
    target_notional_usdt: float,
) -> dict[str, Any]:
    symbol = str(rank_row["symbol"])
    observed_ms = int(observed_at.timestamp() * 1000)
    funding_start_ms = int((observed_at - timedelta(days=8)).timestamp() * 1000)
    errors: dict[str, str] = {}

    oi_history: list[dict[str, Any]] = []
    futures_price_history: list[dict[str, Any]] = []
    basis_history: list[dict[str, Any]] = []
    funding_history: list[dict[str, Any]] = []
    depth: dict[str, Any] = {}
    depth_observed_utc = None
    entry_15m_confirmed = False
    for name, loader in (
        ("oi", lambda: fetch_oi_history(symbol)),
        (
            "futures_price",
            lambda: fetch_futures_price_history(symbol, observed_ms=observed_ms),
        ),
        ("basis", lambda: fetch_basis_history(symbol)),
        (
            "funding",
            lambda: fetch_funding_history(
                symbol, start_ms=funding_start_ms, end_ms=observed_ms
            ),
        ),
        (
            "depth",
            lambda: fetch_json(
                futures_url("/fapi/v1/depth", symbol=symbol, limit=100),
                validator=lambda value: require_object(value, endpoint="depth"),
            ),
        ),
    ):
        try:
            result = loader()
            if name == "oi":
                oi_history = result
            elif name == "futures_price":
                futures_price_history = result
            elif name == "basis":
                basis_history = result
            elif name == "funding":
                funding_history = result
            else:
                depth = result
                depth_observed_utc = datetime.now(timezone.utc).isoformat()
        except (BinanceRateLimitError, BinanceBudgetError, RateLimitStateError):
            raise  # Defer the whole run; never publish a cooldown as partial data.
        except Exception as exc:  # One unavailable endpoint must not discard the report.
            errors[name] = str(exc)

    try:
        bars = fetch_json(futures_url("/fapi/v1/klines", symbol=symbol, interval="15m", limit=5))
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        closed = [bar for bar in bars if int(bar[6]) < now_ms]
        if len(closed) >= 2:
            previous, latest = closed[-2:]
            # Closed candle: higher low and close above the preceding high.
            entry_15m_confirmed = (
                now_ms - int(latest[6]) <= 900000
                and float(latest[3]) > float(previous[3])
                and float(latest[4]) > float(previous[2])
            )
    except (BinanceRateLimitError, BinanceBudgetError, RateLimitStateError):
        raise
    except Exception:
        errors["entry_15m"] = "confirmation unavailable"
    oi_metrics = compute_oi_metrics(oi_history)
    price_metrics = aligned_price_changes(oi_history, futures_price_history)
    oi_price = analyze_oi_price(
        price_change_4h_pct=price_metrics["price_change_4h_pct"],
        price_change_24h_pct=price_metrics["price_change_24h_pct"],
        oi_change_4h_pct=oi_metrics["oi_change_4h_pct"],
        oi_change_24h_pct=oi_metrics["oi_change_24h_pct"],
        healthy_pullback=bool(rank_row.get("healthy_pullback")),
    )
    basis_metrics = compute_basis_metrics(basis_history)
    mark_price = finite_float(universe_row.get("mark_price"))
    index_price = finite_float(universe_row.get("index_price"))
    live_basis_bps = None
    if mark_price is not None and index_price is not None and index_price != 0.0:
        live_basis_bps = (mark_price / index_price - 1.0) * 10_000.0
    basis_source = "basis_history"
    warnings: dict[str, str] = {}
    if basis_metrics.get("basis_rate_bps") is None and live_basis_bps is not None:
        # The historical basis endpoint occasionally returns a successful HTTP
        # response containing a rate-limit object.  Current mark/index prices are
        # captured in the same run and provide an auditable, conservative fallback.
        basis_metrics["basis_rate_bps"] = live_basis_bps
        basis_source = "mark_index_snapshot"
        if "basis" in errors:
            warnings["basis"] = errors.pop("basis")
    funding_metrics = compute_funding_metrics(funding_history, observed_at=observed_at)
    depth_metrics = compute_depth_metrics(depth, target_notional_usdt)
    raw_spot_open = open_quote.get("spot")
    raw_futures_open = open_quote.get("futures")
    spot_open: dict[str, Any] = raw_spot_open if isinstance(raw_spot_open, dict) else {}
    futures_open: dict[str, Any] = (
        raw_futures_open if isinstance(raw_futures_open, dict) else {}
    )
    open_futures_ask = finite_float(futures_open.get("ask"))
    open_futures_bid = finite_float(futures_open.get("bid"))
    entry_fill = None
    exit_fill = None
    if open_futures_ask is not None:
        entry_fill = model_long_entry(
            ask1=open_futures_ask,
            depth_payload=depth,
            requested_notional=target_notional_usdt,
            strength_rank=int(rank_row.get("strength_rank") or 999999),
        )
    if open_futures_bid is not None:
        exit_fill = model_long_exit(
            bid1=open_futures_bid,
            depth_payload=depth,
            requested_notional=target_notional_usdt,
            strength_rank=int(rank_row.get("strength_rank") or 999999),
        )
    data_complete = bool(
        oi_history
        and futures_price_history
        and basis_metrics.get("basis_rate_bps") is not None
        and funding_history
        and depth
        and spot_open
        and futures_open
        and entry_fill is not None
        and exit_fill is not None
        and depth_metrics.get("target_depth_sufficient") is not None
        and not errors
    )
    signal_close = rank_row.get("signal_bar_close_utc")
    signal_close_ms = _exact_utc_ms(signal_close)
    aligned = _aligned_observations(signal_close, oi_history, futures_price_history)
    row: dict[str, Any] = {
        "strength_rank": int(rank_row["strength_rank"]),
        "symbol": symbol,
        "signal_bar_close_utc": signal_close,
        "direction_inputs": _direction_inputs(signal_close, aligned),
        "oi_diagnostics": _oi_diagnostics(signal_close, aligned, rank_row.get("healthy_pullback")),
        "observed_utc": observed_at.isoformat().replace("+00:00", "Z"),
        **oi_metrics,
        **price_metrics,
        "oi_quadrant_4h": oi_price["oi_price_4h"]["quadrant"],
        "oi_quadrant_24h": oi_price["oi_price_24h"]["quadrant"],
        "oi_multiplier": oi_price["oi_multiplier"],
        "oi_stop_distance_multiplier": oi_price["oi_stop_distance_multiplier"],
        "oi_trade_allowed": oi_price["oi_trade_allowed"],
        "oi_reasons": oi_price["oi_reasons"],
        **basis_metrics,
        **funding_metrics,
        "basis_source": basis_source,
        "mark_price": mark_price,
        "index_price": index_price,
        "premium_bps": finite_float(rank_row.get("mark_index_premium_bps")),
        **depth_metrics,
        "depth_top5_bids": clean_depth_levels(depth.get("bids")),
        "depth_observed_utc": depth_observed_utc,
        "entry_15m_confirmed": entry_15m_confirmed,
        "depth_top5_asks": clean_depth_levels(depth.get("asks")),
        "open_quote_time_utc": open_quote.get("captured_utc"),
        "open_spot_bid": finite_float(spot_open.get("bid")),
        "open_spot_ask": finite_float(spot_open.get("ask")),
        "open_futures_bid": open_futures_bid,
        "open_futures_ask": open_futures_ask,
        "simulated_entry_price": entry_fill.fill_price if entry_fill else None,
        "entry_slippage_bps": entry_fill.slippage_bps if entry_fill else None,
        "exit_slippage_bps": exit_fill.slippage_bps if exit_fill else None,
        "entry_slippage_source": entry_fill.source if entry_fill else "unavailable",
        "execution_model_version": entry_fill.model_version if entry_fill else None,
        "target_notional_usdt": target_notional_usdt,
        "adl_risk": str(rank_row.get("adl_risk") or "").upper(),
        "return_24h_pct": finite_float(rank_row.get("return_24h_pct")),
        "data_complete": data_complete,
        "data_errors": errors,
        "data_warnings": warnings,
        "open_interest_history": oi_history,
        "futures_price_history": [bar for bar in futures_price_history
                                  if signal_close_ms is not None
                                  and signal_close_ms - 6 * FOUR_HOURS_MS <= bar["close_time"] <= signal_close_ms],
        "basis_history": basis_history,
        "funding_history": funding_history,
    }
    crowding = preliminary_crowding_state(row)
    base_multiplier = float(crowding["multiplier"])
    combined_multiplier = combined_contract_multiplier(
        base_multiplier, float(oi_price["oi_multiplier"])
    )
    combined_reasons = list(crowding["reasons"]) + list(oi_price["oi_reasons"])
    if combined_multiplier <= 0:
        combined_state = "blocked"
    elif combined_multiplier < 1.0:
        combined_state = "caution"
    else:
        combined_state = "normal"
    row.update(
        {
            "base_crowding_state": crowding["state"],
            "base_crowding_multiplier": base_multiplier,
            "crowding_state": combined_state,
            "crowding_multiplier": combined_multiplier,
            "crowding_reasons": combined_reasons,
        }
    )
    return row


def collect_enrichment(
    ranking_path: Path,
    universe_path: Path,
    open_snapshot_path: Path,
    *,
    workers: int,
    target_notional_usdt: float,
) -> dict[str, Any]:
    ranking_payload = json.loads(ranking_path.read_text(encoding="utf-8"))
    universe_payload = json.loads(universe_path.read_text(encoding="utf-8"))
    open_snapshot_payload = json.loads(
        open_snapshot_path.read_text(encoding="utf-8")
    )
    rank_rows = ranking_payload.get("ranking", [])[:50]
    universe_by_symbol = {
        str(row["symbol"]): row for row in universe_payload.get("symbols", [])
    }
    snapshot_metadata = open_snapshot_payload.get("metadata", {})
    if snapshot_metadata.get("execution_id") != ranking_payload["metadata"].get(
        "execution_id"
    ):
        raise ValueError("opening book snapshot and ranking execution ids are not aligned")
    open_quote_by_symbol = {
        str(row["symbol"]): {
            **row,
            "captured_utc": snapshot_metadata.get("captured_utc"),
        }
        for row in open_snapshot_payload.get("symbols", [])
    }
    if not rank_rows:
        raise ValueError("ranking contains no Top 50 rows")

    observed_at = datetime.now(timezone.utc)
    rows: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(
                enrich_symbol,
                rank_row,
                universe_by_symbol.get(str(rank_row["symbol"]), {}),
                open_quote_by_symbol.get(str(rank_row["symbol"]), {}),
                observed_at=observed_at,
                target_notional_usdt=target_notional_usdt,
            ): str(rank_row["symbol"])
            for rank_row in rank_rows
        }
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                rows.append(future.result())
            except (BinanceRateLimitError, BinanceBudgetError, RateLimitStateError):
                for pending in futures:
                    pending.cancel()
                raise
            except Exception as exc:
                print(f"warning: derivative enrichment unavailable for {symbol}: {exc}", file=sys.stderr)
                rank_row = next(row for row in rank_rows if row["symbol"] == symbol)
                fallback = {
                    "strength_rank": int(rank_row["strength_rank"]),
                    "symbol": symbol,
                    "signal_bar_close_utc": rank_row.get("signal_bar_close_utc"),
                    "direction_inputs": build_direction_inputs(rank_row.get("signal_bar_close_utc"), [], []),
                    "oi_diagnostics": oi_diagnostics_from_history(
                        {}, signal_bar_close_utc=rank_row.get("signal_bar_close_utc"),
                        healthy_pullback=rank_row.get("healthy_pullback"),
                    ),
                    "observed_utc": observed_at.isoformat().replace("+00:00", "Z"),
                    "target_notional_usdt": target_notional_usdt,
                    "adl_risk": str(rank_row.get("adl_risk") or "").upper(),
                    "data_complete": False,
                    "data_errors": {"symbol": str(exc)},
                    "open_interest_history": [],
                    "basis_history": [],
                    "funding_history": [],
                    "crowding_state": "caution",
                    "crowding_multiplier": 0.5,
                    "crowding_reasons": ["PARTIAL_ENRICHMENT"],
                }
                rows.append(fallback)
    rows.sort(key=lambda row: int(row["strength_rank"]))
    complete = sum(bool(row.get("data_complete")) for row in rows)
    return {
        "metadata": {
            "execution_id": ranking_payload["metadata"].get("execution_id"),
            "versions": ranking_payload["metadata"].get("versions", {}),
            "generated_utc": utc_now(),
            "observed_utc": observed_at.isoformat().replace("+00:00", "Z"),
            "source_signal_bar_close_utc": ranking_payload["metadata"].get(
                "signal_bar_close_utc"
            ),
            "source_ranking": ranking_path.name,
            "requested_symbols": len(rank_rows),
            "complete_symbols": complete,
            "coverage_ratio": complete / len(rank_rows),
            "target_notional_usdt": target_notional_usdt,
            "open_snapshot": open_snapshot_path.name,
            "open_snapshot_captured_utc": snapshot_metadata.get("captured_utc"),
            "history_period": HISTORY_PERIOD,
            "history_limit": HISTORY_LIMIT,
            "history_storage": (
                "time-series are emitted separately for database ingestion and are "
                "not embedded in binance_derivatives_top50.json"
            ),
            "crowding_multiplier_status": "preliminary safety heuristic; validate with walk-forward outcomes before live sizing",
            "endpoints": {
                "oi_history": f"{FUTURES_BASE}/futures/data/openInterestHist",
                "basis_history": f"{FUTURES_BASE}/futures/data/basis",
                "funding_history": f"{FUTURES_BASE}/fapi/v1/fundingRate",
                "order_book": f"{FUTURES_BASE}/fapi/v1/depth",
                "open_book_snapshot": "spot and futures bookTicker captured as the first pipeline step",
            },
        },
        "symbols": rows,
    }


def write_outputs(output_dir: Path, payload: dict[str, Any]) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    compact_rows: list[dict[str, Any]] = []
    history_rows: list[dict[str, Any]] = []
    for row in payload["symbols"]:
        compact_rows.append(
            {key: value for key, value in row.items() if key not in HISTORY_KEYS}
        )
        history_rows.append(
            {
                "symbol": row["symbol"],
                **{key: row.get(key, []) for key in HISTORY_KEYS},
            }
        )
    compact_payload = {"metadata": payload["metadata"], "symbols": compact_rows}
    history_payload = {
        "metadata": {
            "execution_id": payload["metadata"].get("execution_id"),
            "versions": payload["metadata"].get("versions", {}),
            "generated_utc": payload["metadata"].get("generated_utc"),
            "observed_utc": payload["metadata"].get("observed_utc"),
            "source_signal_bar_close_utc": payload["metadata"].get(
                "source_signal_bar_close_utc"
            ),
            "history_period": payload["metadata"].get("history_period"),
            "history_limit": payload["metadata"].get("history_limit"),
        },
        "symbols": history_rows,
    }
    atomic_write_json(output_dir / "binance_derivatives_top50.json", compact_payload)
    atomic_write_json(output_dir / HISTORY_OUTPUT_NAME, history_payload)
    csv_rows = []
    for row in compact_rows:
        csv_row = {field: row.get(field, "") for field in CSV_FIELDS}
        for field in ("crowding_reasons", "data_errors"):
            value = csv_row[field]
            if isinstance(value, list):
                csv_row[field] = ";".join(str(item) for item in value)
            elif isinstance(value, dict):
                csv_row[field] = ";".join(
                    f"{key}:{value[key]}" for key in sorted(value)
                )
        for field, value in list(csv_row.items()):
            if isinstance(value, float):
                csv_row[field] = rounded(value)
        csv_rows.append(csv_row)
    atomic_write_csv(output_dir / "binance_derivatives_top50.csv", CSV_FIELDS, csv_rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--ranking", type=Path, default=Path("data/binance_strength_ranking.json")
    )
    parser.add_argument(
        "--universe", type=Path, default=Path("data/binance_universe.json")
    )
    parser.add_argument(
        "--open-snapshot",
        type=Path,
        default=Path("data/binance_open_book_snapshot.json"),
    )
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument(
        "--target-notional-usdt",
        type=float,
        default=DEFAULT_TARGET_NOTIONAL_USDT,
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.ranking.exists():
        raise SystemExit(f"ranking not found: {args.ranking}")
    if not args.universe.exists():
        raise SystemExit(f"universe not found: {args.universe}")
    if not args.open_snapshot.exists():
        raise SystemExit(f"opening book snapshot not found: {args.open_snapshot}")
    if not 1 <= args.workers <= 8:
        raise SystemExit("--workers must be between 1 and 8")
    if args.target_notional_usdt <= 0:
        raise SystemExit("--target-notional-usdt must be positive")
    payload = collect_enrichment(
        args.ranking,
        args.universe,
        args.open_snapshot,
        workers=args.workers,
        target_notional_usdt=args.target_notional_usdt,
    )
    write_outputs(args.output_dir, payload)
    metadata = payload["metadata"]
    print(
        f"derivative enrichment complete: {metadata['complete_symbols']}/"
        f"{metadata['requested_symbols']} complete; target notional "
        f"{metadata['target_notional_usdt']:.0f} USDT"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
