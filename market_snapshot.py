#!/usr/bin/env python3
"""Capture the first public Spot/Futures bookTicker snapshot of a pipeline run."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import random
import subprocess
import time
from typing import Any

from pipeline_utils import atomic_write_json, version_metadata


SPOT_BOOK_URL = "https://api.binance.com/api/v3/ticker/bookTicker"
FUTURES_BOOK_URL = "https://fapi.binance.com/fapi/v1/ticker/bookTicker"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def fetch_json(url: str, *, attempts: int = 4) -> Any:
    from binance_rate_limit import run_public_curl
    command = [
        "curl", "--fail", "--silent", "--show-error", "--location",
        "--connect-timeout", "5", "--max-time", "20",
        "--header", "Accept: application/json",
        "--header", "User-Agent: binance-open-snapshot/1.0",
        url,
    ]
    last_error = "unknown error"
    for attempt in range(1, attempts + 1):
        result = run_public_curl(command, url, runner=subprocess.run)
        if result.returncode == 0:
            try:
                return json.loads(result.stdout)
            except json.JSONDecodeError as exc:
                last_error = f"invalid JSON: {exc}"
        else:
            last_error = result.stderr.strip() or f"curl exit {result.returncode}"
        if attempt < attempts:
            time.sleep(0.25 * (2 ** (attempt - 1)) + random.uniform(0.0, 0.1))
    raise RuntimeError(f"GET {url} failed after {attempts} attempts: {last_error}")


def _book_map(payload: Any, *, endpoint: str) -> dict[str, dict[str, float]]:
    if not isinstance(payload, list):
        raise ValueError(f"{endpoint} expected an array")
    output: dict[str, dict[str, float]] = {}
    for row in payload:
        if not isinstance(row, dict) or not row.get("symbol"):
            continue
        try:
            bid = float(row["bidPrice"])
            ask = float(row["askPrice"])
        except (KeyError, TypeError, ValueError):
            continue
        if bid <= 0 or ask <= 0 or ask < bid:
            continue
        output[str(row["symbol"])] = {
            "bid": bid,
            "ask": ask,
            "spread_bps": (ask - bid) / ((ask + bid) / 2.0) * 10_000.0,
        }
    return output


def capture_market_snapshot(
    execution_id: str,
    *,
    started_utc: str | None = None,
) -> dict[str, Any]:
    capture_started_utc = started_utc or utc_now()
    # Both requests begin together so Spot and Futures quotes are as close in
    # wall-clock time as the public REST interfaces allow.
    with ThreadPoolExecutor(max_workers=2) as pool:
        spot_future = pool.submit(fetch_json, SPOT_BOOK_URL)
        futures_future = pool.submit(fetch_json, FUTURES_BOOK_URL)
        spot = _book_map(spot_future.result(), endpoint="spot bookTicker")
        futures = _book_map(futures_future.result(), endpoint="futures bookTicker")
    captured_utc = utc_now()
    symbols = sorted(set(spot) | set(futures))
    return {
        "metadata": {
            "execution_id": execution_id,
            "capture_started_utc": capture_started_utc,
            "captured_utc": captured_utc,
            "versions": version_metadata({"snapshot": "parallel spot/futures bookTicker"}),
            "endpoints": {
                "spot_book_ticker": SPOT_BOOK_URL,
                "futures_book_ticker": FUTURES_BOOK_URL,
            },
            "spot_symbols": len(spot),
            "futures_symbols": len(futures),
        },
        "symbols": [
            {
                "symbol": symbol,
                "spot": spot.get(symbol),
                "futures": futures.get(symbol),
            }
            for symbol in symbols
        ],
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--started-utc")
    parser.add_argument(
        "--output", type=Path, default=Path("data/binance_open_book_snapshot.json")
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    payload = capture_market_snapshot(args.execution_id, started_utc=args.started_utc)
    atomic_write_json(args.output, payload)
    print(
        "captured open book snapshot: "
        f"spot={payload['metadata']['spot_symbols']}, "
        f"futures={payload['metadata']['futures_symbols']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

