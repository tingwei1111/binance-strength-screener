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
from typing import Any, Callable
from urllib.parse import urlencode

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
    "basis_rate_bps",
    "annualized_basis_rate_pct",
    "funding_24h_bps",
    "last_funding_rate_bps",
    "mark_price",
    "index_price",
    "premium_bps",
    "best_bid",
    "best_ask",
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
    "crowding_state",
    "crowding_multiplier",
    "crowding_reasons",
    "data_complete",
    "data_errors",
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
        raise ValueError(
            f"{endpoint} expected an array, received {type(payload).__name__}"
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
    validator: Callable[[Any], Any] | None = None,
) -> Any:
    """Fetch public Binance JSON using curl and bounded exponential backoff."""
    command = [
        "curl",
        "--fail",
        "--silent",
        "--show-error",
        "--location",
        "--connect-timeout",
        "10",
        "--max-time",
        "45",
        "--header",
        "Accept: application/json",
        "--header",
        "User-Agent: binance-derivatives-research/1.0",
        url,
    ]
    last_error = "unknown error"
    for attempt in range(1, attempts + 1):
        result = subprocess.run(command, capture_output=True, text=True)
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
    payload = fetch_json(
        futures_url(
            "/fapi/v1/fundingRate",
            symbol=symbol,
            startTime=start_ms,
            endTime=end_ms,
            limit=1000,
        ),
        validator=lambda value: require_object_rows(value, endpoint="fundingRate"),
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
    price_24h = number("return_24h_pct")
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
    *,
    observed_at: datetime,
    target_notional_usdt: float,
) -> dict[str, Any]:
    symbol = str(rank_row["symbol"])
    observed_ms = int(observed_at.timestamp() * 1000)
    funding_start_ms = int((observed_at - timedelta(days=8)).timestamp() * 1000)
    errors: dict[str, str] = {}

    oi_history: list[dict[str, Any]] = []
    basis_history: list[dict[str, Any]] = []
    funding_history: list[dict[str, Any]] = []
    depth: dict[str, Any] = {}
    for name, loader in (
        ("oi", lambda: fetch_oi_history(symbol)),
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
            elif name == "basis":
                basis_history = result
            elif name == "funding":
                funding_history = result
            else:
                depth = result
        except Exception as exc:  # One unavailable endpoint must not discard the report.
            errors[name] = str(exc)

    oi_metrics = compute_oi_metrics(oi_history)
    basis_metrics = compute_basis_metrics(basis_history)
    funding_metrics = compute_funding_metrics(funding_history, observed_at=observed_at)
    depth_metrics = compute_depth_metrics(depth, target_notional_usdt)
    data_complete = bool(
        oi_history
        and basis_history
        and funding_history
        and depth
        and depth_metrics.get("target_depth_sufficient") is not None
        and not errors
    )
    row: dict[str, Any] = {
        "strength_rank": int(rank_row["strength_rank"]),
        "symbol": symbol,
        "signal_bar_close_utc": rank_row.get("signal_bar_close_utc"),
        "observed_utc": observed_at.isoformat().replace("+00:00", "Z"),
        **oi_metrics,
        **basis_metrics,
        **funding_metrics,
        "mark_price": finite_float(universe_row.get("mark_price")),
        "index_price": finite_float(universe_row.get("index_price")),
        "premium_bps": finite_float(rank_row.get("mark_index_premium_bps")),
        **depth_metrics,
        "target_notional_usdt": target_notional_usdt,
        "adl_risk": str(rank_row.get("adl_risk") or "").upper(),
        "return_24h_pct": finite_float(rank_row.get("return_24h_pct")),
        "data_complete": data_complete,
        "data_errors": errors,
        "open_interest_history": oi_history,
        "basis_history": basis_history,
        "funding_history": funding_history,
    }
    crowding = preliminary_crowding_state(row)
    row.update(
        {
            "crowding_state": crowding["state"],
            "crowding_multiplier": crowding["multiplier"],
            "crowding_reasons": crowding["reasons"],
        }
    )
    return row


def collect_enrichment(
    ranking_path: Path,
    universe_path: Path,
    *,
    workers: int,
    target_notional_usdt: float,
) -> dict[str, Any]:
    ranking_payload = json.loads(ranking_path.read_text(encoding="utf-8"))
    universe_payload = json.loads(universe_path.read_text(encoding="utf-8"))
    rank_rows = ranking_payload.get("ranking", [])[:50]
    universe_by_symbol = {
        str(row["symbol"]): row for row in universe_payload.get("symbols", [])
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
                observed_at=observed_at,
                target_notional_usdt=target_notional_usdt,
            ): str(rank_row["symbol"])
            for rank_row in rank_rows
        }
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                rows.append(future.result())
            except Exception as exc:
                print(f"warning: derivative enrichment unavailable for {symbol}: {exc}", file=sys.stderr)
                rank_row = next(row for row in rank_rows if row["symbol"] == symbol)
                fallback = {
                    "strength_rank": int(rank_row["strength_rank"]),
                    "symbol": symbol,
                    "signal_bar_close_utc": rank_row.get("signal_bar_close_utc"),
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
    if not 1 <= args.workers <= 8:
        raise SystemExit("--workers must be between 1 and 8")
    if args.target_notional_usdt <= 0:
        raise SystemExit("--target-notional-usdt must be positive")
    payload = collect_enrichment(
        args.ranking,
        args.universe,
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
