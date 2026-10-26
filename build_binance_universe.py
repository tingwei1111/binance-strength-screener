#!/usr/bin/env python3
"""Build a point-in-time Binance spot / USDⓈ-M perpetual trading universe.

The script intentionally keeps selection and derivative-risk fields separate.  It
only defines the mechanically tradable universe and captures a market snapshot;
it does not turn funding, premium, spread, or ADL risk into a strength score.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

from binance_rate_limit import run_public_curl, BinanceRateLimitError, BinanceBudgetError, RateLimitStateError

from pipeline_utils import (
    atomic_write_csv,
    atomic_write_json,
    atomic_write_text,
    version_metadata,
)


SPOT_BASE = "https://api.binance.com"
FUTURES_BASE = "https://fapi.binance.com"

ENDPOINTS = {
    "spot_exchange_info": f"{SPOT_BASE}/api/v3/exchangeInfo?showPermissionSets=false",
    "futures_exchange_info": f"{FUTURES_BASE}/fapi/v1/exchangeInfo",
    "spot_24h": f"{SPOT_BASE}/api/v3/ticker/24hr?type=MINI",
    "futures_24h": f"{FUTURES_BASE}/fapi/v1/ticker/24hr",
    "futures_book": f"{FUTURES_BASE}/fapi/v1/ticker/bookTicker",
    "premium_index": f"{FUTURES_BASE}/fapi/v1/premiumIndex",
    "funding_info": f"{FUTURES_BASE}/fapi/v1/fundingInfo",
    "adl_risk": f"{FUTURES_BASE}/fapi/v1/symbolAdlRisk",
}

# Pegged assets are not directional altcoin candidates even when both markets exist.
EXCLUDED_BASE_ASSETS = {
    "BUSD", "DAI", "FDUSD", "PYUSD", "TUSD", "USDC", "USDD", "USDE",
    "USDP", "USDS", "USD1",
}

CSV_FIELDS = [
    "symbol",
    "base_asset",
    "quote_asset",
    "margin_asset",
    "spot_status",
    "futures_status",
    "contract_type",
    "futures_onboard_utc",
    "spot_first_daily_kline_utc",
    "spot_history_date_is_proxy",
    "joint_history_days",
    "passes_min_history",
    "spot_tick_size",
    "spot_step_size",
    "spot_market_step_size",
    "spot_min_notional_usdt",
    "futures_tick_size",
    "futures_step_size",
    "futures_market_step_size",
    "futures_min_notional_usdt",
    "spot_last_price",
    "spot_quote_volume_24h_usdt",
    "futures_last_price",
    "futures_quote_volume_24h_usdt",
    "futures_bid_price",
    "futures_ask_price",
    "futures_spread_bps",
    "mark_price",
    "index_price",
    "mark_index_premium_bps",
    "last_funding_rate",
    "last_funding_rate_bps",
    "funding_interval_hours",
    "funding_interval_source",
    "next_funding_utc",
    "adl_risk",
    "adl_updated_utc",
    "snapshot_utc",
]


def fetch_json(url: str, *, attempts: int = 3) -> Any:
    """Fetch public JSON with system curl (uses the host's trusted CA setup)."""
    cmd = [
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
        "User-Agent: binance-universe-builder/1.0",
        url,
    ]
    last_error = "unknown error"
    for attempt in range(1, attempts + 1):
        result = run_public_curl(cmd, url, runner=subprocess.run)
        if result.returncode == 0:
            try:
                return json.loads(result.stdout)
            except json.JSONDecodeError as exc:
                last_error = f"invalid JSON: {exc}"
        else:
            last_error = result.stderr.strip() or f"curl exit {result.returncode}"
        if attempt < attempts:
            time.sleep(0.5 * (2 ** (attempt - 1)) + random.uniform(0.0, 0.25))
    raise RuntimeError(f"GET {url} failed after {attempts} attempts: {last_error}")


def as_decimal(value: Any) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def decimal_number(value: Any) -> float | None:
    number = as_decimal(value)
    if number is None:
        return None
    result = float(number)
    return result if math.isfinite(result) else None


def utc_text(timestamp_ms: Any) -> str | None:
    if timestamp_ms in (None, "", 0, "0"):
        return None
    return datetime.fromtimestamp(int(timestamp_ms) / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def filter_by_type(symbol: dict[str, Any], filter_type: str) -> dict[str, Any]:
    return next((item for item in symbol.get("filters", []) if item.get("filterType") == filter_type), {})


def min_notional(symbol: dict[str, Any]) -> float | None:
    item = filter_by_type(symbol, "NOTIONAL") or filter_by_type(symbol, "MIN_NOTIONAL")
    return decimal_number(item.get("minNotional", item.get("notional")))


def symbol_map(items: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {item["symbol"]: item for item in items if "symbol" in item}


def ratio_bps(numerator: Any, denominator: Any, *, difference: bool = False) -> float | None:
    num = as_decimal(numerator)
    den = as_decimal(denominator)
    if num is None or den is None or den == 0:
        return None
    value = ((num - den) / den if difference else num / den) * Decimal("10000")
    return float(value.quantize(Decimal("0.0001")))


def spread_bps(book: dict[str, Any]) -> float | None:
    bid = as_decimal(book.get("bidPrice"))
    ask = as_decimal(book.get("askPrice"))
    if bid is None or ask is None or bid <= 0 or ask <= 0:
        return None
    mid = (bid + ask) / 2
    return float(
        ((ask - bid) / mid * Decimal("10000")).quantize(Decimal("0.0001"))
    )


def first_spot_kline(symbol: str) -> int | None:
    query = urlencode({"symbol": symbol, "interval": "1d", "startTime": 0, "limit": 1})
    payload = fetch_json(f"{SPOT_BASE}/api/v3/klines?{query}")
    return int(payload[0][0]) if payload else None


def load_first_kline_times(symbols: list[str], workers: int) -> dict[str, int | None]:
    results: dict[str, int | None] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(first_spot_kline, symbol): symbol for symbol in symbols}
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                results[symbol] = future.result()
            except (BinanceRateLimitError, BinanceBudgetError, RateLimitStateError):
                for pending in futures:
                    pending.cancel()
                raise
            except Exception as exc:  # Keep the universe usable if one enrichment call fails.
                print(f"warning: first kline unavailable for {symbol}: {exc}", file=sys.stderr)
                results[symbol] = None
    return results


def finite_float(value: Any) -> float | None:
    number = as_decimal(value)
    if number is None:
        return None
    result = float(number)
    return result if math.isfinite(result) else None


def build_rows(
    min_history_days: int,
    history_workers: int,
    skip_spot_history: bool,
    *,
    execution_id: str,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    payloads = {name: fetch_json(url) for name, url in ENDPOINTS.items()}
    spot_all = payloads["spot_exchange_info"]["symbols"]
    futures_all = payloads["futures_exchange_info"]["symbols"]

    spot = {
        item["symbol"]: item
        for item in spot_all
        if item.get("status") == "TRADING"
        and item.get("quoteAsset") == "USDT"
        and item.get("isSpotTradingAllowed") is True
    }
    futures = {
        item["symbol"]: item
        for item in futures_all
        if item.get("status") == "TRADING"
        and item.get("contractType") == "PERPETUAL"
        and item.get("quoteAsset") == "USDT"
        and item.get("marginAsset") == "USDT"
    }
    symbols = sorted(
        symbol for symbol in spot.keys() & futures.keys()
        if spot[symbol].get("baseAsset") == futures[symbol].get("baseAsset")
        and spot[symbol].get("baseAsset") not in EXCLUDED_BASE_ASSETS
    )

    first_klines = {} if skip_spot_history else load_first_kline_times(symbols, history_workers)
    spot_24h = symbol_map(payloads["spot_24h"])
    futures_24h = symbol_map(payloads["futures_24h"])
    futures_book = symbol_map(payloads["futures_book"])
    premium = symbol_map(payloads["premium_index"])
    funding_info = symbol_map(payloads["funding_info"])
    adl = symbol_map(payloads["adl_risk"])

    snapshot_dt = datetime.now(timezone.utc)
    snapshot_utc = snapshot_dt.isoformat().replace("+00:00", "Z")
    snapshot_ms = int(snapshot_dt.timestamp() * 1000)
    rows: list[dict[str, Any]] = []

    for symbol in symbols:
        s = spot[symbol]
        f = futures[symbol]
        s_price_filter = filter_by_type(s, "PRICE_FILTER")
        s_lot = filter_by_type(s, "LOT_SIZE")
        s_market_lot = filter_by_type(s, "MARKET_LOT_SIZE")
        f_price_filter = filter_by_type(f, "PRICE_FILTER")
        f_lot = filter_by_type(f, "LOT_SIZE")
        f_market_lot = filter_by_type(f, "MARKET_LOT_SIZE")
        s24 = spot_24h.get(symbol, {})
        f24 = futures_24h.get(symbol, {})
        book = futures_book.get(symbol, {})
        prem = premium.get(symbol, {})
        fund = funding_info.get(symbol, {})
        risk = adl.get(symbol, {})

        onboard_ms = int(f.get("onboardDate") or 0) or None
        first_kline_ms = first_klines.get(symbol)
        effective_start_ms = max(value for value in (onboard_ms, first_kline_ms) if value is not None)
        joint_history_days = max(0, (snapshot_ms - effective_start_ms) // 86_400_000)
        history_known = onboard_ms is not None and (skip_spot_history or first_kline_ms is not None)
        passes_history = bool(history_known and joint_history_days >= min_history_days)

        # The endpoint lists non-default funding configurations. Missing symbols use
        # Binance's standard 8-hour interval, while the provenance stays explicit.
        funding_hours = fund.get("fundingIntervalHours", 8)
        funding_source = "fundingInfo_adjusted" if fund else "exchange_default_8h"

        row = {
            "symbol": symbol,
            "base_asset": s.get("baseAsset"),
            "quote_asset": s.get("quoteAsset"),
            "margin_asset": f.get("marginAsset"),
            "spot_status": s.get("status"),
            "futures_status": f.get("status"),
            "contract_type": f.get("contractType"),
            "futures_onboard_utc": utc_text(onboard_ms),
            "spot_first_daily_kline_utc": utc_text(first_kline_ms),
            "spot_history_date_is_proxy": True,
            "joint_history_days": joint_history_days,
            "passes_min_history": passes_history,
            "spot_tick_size": decimal_number(s_price_filter.get("tickSize")),
            "spot_step_size": decimal_number(s_lot.get("stepSize")),
            "spot_market_step_size": decimal_number(s_market_lot.get("stepSize")),
            "spot_min_notional_usdt": min_notional(s),
            "futures_tick_size": decimal_number(f_price_filter.get("tickSize")),
            "futures_step_size": decimal_number(f_lot.get("stepSize")),
            "futures_market_step_size": decimal_number(f_market_lot.get("stepSize")),
            "futures_min_notional_usdt": min_notional(f),
            "spot_last_price": decimal_number(s24.get("lastPrice")),
            "spot_quote_volume_24h_usdt": decimal_number(s24.get("quoteVolume")),
            "futures_last_price": decimal_number(f24.get("lastPrice")),
            "futures_quote_volume_24h_usdt": decimal_number(f24.get("quoteVolume")),
            "futures_bid_price": decimal_number(book.get("bidPrice")),
            "futures_ask_price": decimal_number(book.get("askPrice")),
            "futures_spread_bps": spread_bps(book),
            "mark_price": decimal_number(prem.get("markPrice")),
            "index_price": decimal_number(prem.get("indexPrice")),
            "mark_index_premium_bps": ratio_bps(prem.get("markPrice"), prem.get("indexPrice"), difference=True),
            "last_funding_rate": decimal_number(prem.get("lastFundingRate")),
            "last_funding_rate_bps": ratio_bps(prem.get("lastFundingRate"), 1),
            "funding_interval_hours": funding_hours,
            "funding_interval_source": funding_source,
            "next_funding_utc": utc_text(prem.get("nextFundingTime")),
            "adl_risk": risk.get("adlRisk"),
            "adl_updated_utc": utc_text(risk.get("updateTime")),
            "snapshot_utc": snapshot_utc,
        }
        rows.append(row)

    criteria = {
        "spot": "status=TRADING, quoteAsset=USDT, isSpotTradingAllowed=true",
        "futures": "status=TRADING, contractType=PERPETUAL, quoteAsset=USDT, marginAsset=USDT",
        "join": "same symbol and same baseAsset",
        "excluded_base_assets": sorted(EXCLUDED_BASE_ASSETS),
        "min_history_days": min_history_days,
        "spot_history_date": "earliest visible 1d kline; proxy, not an official listing timestamp",
    }
    metadata = {
        "execution_id": execution_id,
        "snapshot_utc": snapshot_utc,
        "versions": version_metadata({"universe_criteria": criteria}),
        "criteria": criteria,
        "counts": {
            "spot_usdt_trading": len(spot),
            "usdt_perpetual_trading": len(futures),
            "intersection": len(rows),
            "passes_min_history": sum(bool(row["passes_min_history"]) for row in rows),
        },
        "endpoints": ENDPOINTS,
    }
    return metadata, rows


def write_outputs(output_dir: Path, metadata: dict[str, Any], rows: list[dict[str, Any]]) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    csv_path = output_dir / "binance_universe.csv"
    json_path = output_dir / "binance_universe.json"
    watchlist_path = output_dir / "binance_watchlist.txt"
    tradingview_spot_path = output_dir / "tradingview_binance_spot.txt"
    tradingview_perpetual_path = output_dir / "tradingview_binance_perpetual.txt"

    atomic_write_csv(csv_path, CSV_FIELDS, rows)
    atomic_write_json(json_path, {"metadata": metadata, "symbols": rows})

    eligible_rows = [row for row in rows if row["passes_min_history"]]

    atomic_write_text(
        watchlist_path,
        "".join(f"{row['symbol']}\n" for row in eligible_rows),
    )

    # TradingView imports a comma-separated .txt file.  The .P suffix selects
    # Binance's perpetual-contract feed rather than the same-named spot pair.
    atomic_write_text(
        tradingview_spot_path,
        ",".join(f"BINANCE:{row['symbol']}" for row in eligible_rows) + "\n",
    )
    atomic_write_text(
        tradingview_perpetual_path,
        ",".join(f"BINANCE:{row['symbol']}.P" for row in eligible_rows) + "\n",
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    parser.add_argument("--min-history-days", type=int, default=90)
    parser.add_argument("--history-workers", type=int, default=8)
    parser.add_argument("--execution-id")
    parser.add_argument(
        "--skip-spot-history",
        action="store_true",
        help="Skip per-symbol first-kline enrichment; history eligibility will use the futures onboard date only.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.min_history_days < 0:
        raise SystemExit("--min-history-days must be >= 0")
    if not 1 <= args.history_workers <= 16:
        raise SystemExit("--history-workers must be between 1 and 16")
    execution_id = args.execution_id or str(uuid.uuid4())
    metadata, rows = build_rows(
        args.min_history_days,
        args.history_workers,
        args.skip_spot_history,
        execution_id=execution_id,
    )
    write_outputs(args.output_dir, metadata, rows)
    counts = metadata["counts"]
    print(
        f"wrote {counts['intersection']} symbols to {args.output_dir}; "
        f"{counts['passes_min_history']} pass the {args.min_history_days}-day history rule"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
