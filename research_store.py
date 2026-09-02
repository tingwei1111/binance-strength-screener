#!/usr/bin/env python3
"""Persist daily signals, derivative history, and forward outcome labels.

SQLite provides an idempotent append-only research ledger without introducing a
service dependency.  Only quality-long picks receive forward performance labels;
all Top 50 rows are retained as contemporaneous signal evidence.
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlencode

from derivatives_enrichment import (
    FUTURES_BASE,
    fetch_funding_history,
    fetch_json,
    finite_float,
)
from pipeline_utils import atomic_write_json, parse_utc
from pipeline_utils import DATA_SCHEMA_VERSION


HORIZONS = {"4h": 1, "24h": 6, "3d": 18, "7d": 42}
DEFAULT_ROUND_TRIP_FEE_BPS = 10.0
DEFAULT_ROUND_TRIP_SLIPPAGE_BPS = 10.0
DEFAULT_MIN_OUTCOMES_PER_HORIZON = 100

SCHEMA = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS signal_runs (
    run_id TEXT PRIMARY KEY,
    signal_bar_close_utc TEXT NOT NULL,
    generated_utc TEXT NOT NULL,
    recorded_utc TEXT NOT NULL,
    regime TEXT NOT NULL,
    regime_multiplier REAL NOT NULL,
    ranked_symbols INTEGER NOT NULL,
    quality_pick_count INTEGER NOT NULL,
    ranking_source TEXT NOT NULL,
    run_type TEXT NOT NULL,
    data_schema_version INTEGER NOT NULL,
    strategy_version TEXT NOT NULL,
    code_version TEXT NOT NULL,
    strategy_config_hash TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS signals (
    run_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    strength_rank INTEGER NOT NULL,
    strength_percentile REAL,
    strength_score REAL,
    alpha_raw_pct REAL,
    trend_raw_pct REAL,
    beta_to_btc REAL,
    signal_close REAL,
    long_candidate INTEGER NOT NULL,
    quality_long_pick INTEGER NOT NULL,
    quality_long_rank INTEGER,
    trade_setup TEXT,
    entry_strategy TEXT,
    regime_multiplier REAL,
    crowding_state TEXT,
    crowding_multiplier REAL,
    PRIMARY KEY (run_id, symbol),
    FOREIGN KEY (run_id) REFERENCES signal_runs(run_id)
);

CREATE INDEX IF NOT EXISTS idx_signals_symbol_run
ON signals(symbol, run_id);

CREATE TABLE IF NOT EXISTS derivative_snapshots (
    run_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    observed_utc TEXT NOT NULL,
    open_interest REAL,
    open_interest_value_usdt REAL,
    oi_change_4h_pct REAL,
    oi_change_24h_pct REAL,
    basis_rate_bps REAL,
    annualized_basis_rate_pct REAL,
    funding_24h_bps REAL,
    last_funding_rate_bps REAL,
    mark_price REAL,
    index_price REAL,
    premium_bps REAL,
    spread_bps REAL,
    bid_depth_10bps_usdt REAL,
    ask_depth_10bps_usdt REAL,
    bid_depth_50bps_usdt REAL,
    ask_depth_50bps_usdt REAL,
    target_notional_usdt REAL,
    buy_slippage_bps REAL,
    sell_slippage_bps REAL,
    target_depth_sufficient INTEGER,
    adl_risk TEXT,
    crowding_state TEXT,
    crowding_multiplier REAL,
    crowding_reasons_json TEXT NOT NULL,
    data_complete INTEGER NOT NULL,
    data_errors_json TEXT NOT NULL,
    PRIMARY KEY (run_id, symbol, observed_utc),
    FOREIGN KEY (run_id, symbol) REFERENCES signals(run_id, symbol)
);

CREATE TABLE IF NOT EXISTS oi_history (
    symbol TEXT NOT NULL,
    timestamp_utc TEXT NOT NULL,
    sum_open_interest REAL,
    sum_open_interest_value_usdt REAL,
    first_observed_utc TEXT NOT NULL,
    PRIMARY KEY (symbol, timestamp_utc)
);

CREATE TABLE IF NOT EXISTS basis_history (
    symbol TEXT NOT NULL,
    timestamp_utc TEXT NOT NULL,
    contract_type TEXT,
    index_price REAL,
    contract_price REAL,
    basis REAL,
    basis_rate REAL,
    annualized_basis_rate REAL,
    first_observed_utc TEXT NOT NULL,
    PRIMARY KEY (symbol, timestamp_utc, contract_type)
);

CREATE TABLE IF NOT EXISTS funding_history (
    symbol TEXT NOT NULL,
    funding_time_utc TEXT NOT NULL,
    funding_rate REAL NOT NULL,
    mark_price REAL,
    rate_type TEXT NOT NULL,
    first_observed_utc TEXT NOT NULL,
    PRIMARY KEY (symbol, funding_time_utc)
);

CREATE TABLE IF NOT EXISTS signal_outcomes (
    run_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    horizon TEXT NOT NULL,
    horizon_bars INTEGER NOT NULL,
    entry_time_utc TEXT NOT NULL,
    exit_time_utc TEXT NOT NULL,
    entry_price REAL NOT NULL,
    exit_price REAL NOT NULL,
    gross_return_pct REAL NOT NULL,
    mfe_pct REAL NOT NULL,
    mae_pct REAL NOT NULL,
    funding_cost_pct REAL NOT NULL,
    fee_bps REAL NOT NULL,
    slippage_bps REAL NOT NULL,
    net_return_pct REAL NOT NULL,
    cost_model TEXT NOT NULL,
    resolved_utc TEXT NOT NULL,
    PRIMARY KEY (run_id, symbol, horizon),
    FOREIGN KEY (run_id, symbol) REFERENCES signals(run_id, symbol)
);
"""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def utc_from_ms(value: int) -> str:
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc).isoformat().replace(
        "+00:00", "Z"
    )


def bool_int(value: Any) -> int:
    if isinstance(value, str):
        return int(value.strip().lower() in {"1", "true", "yes"})
    return int(bool(value))


def integer_or_none(value: Any) -> int | None:
    number = finite_float(value)
    return None if number is None else int(number)


def connect_database(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path, timeout=30.0)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = 30000")
    connection.execute("PRAGMA journal_mode = WAL")
    connection.executescript(SCHEMA)
    migrate_schema(connection)
    return connection


def migrate_schema(connection: sqlite3.Connection) -> None:
    """Apply additive migrations without discarding the existing research ledger."""
    columns = {
        str(row["name"])
        for row in connection.execute("PRAGMA table_info(signal_runs)").fetchall()
    }
    additions = {
        "signal_bar_close_utc": "TEXT",
        "run_type": "TEXT NOT NULL DEFAULT 'legacy'",
        "data_schema_version": "INTEGER NOT NULL DEFAULT 1",
        "strategy_version": "TEXT NOT NULL DEFAULT 'legacy'",
        "code_version": "TEXT NOT NULL DEFAULT 'legacy'",
        "strategy_config_hash": "TEXT NOT NULL DEFAULT 'legacy'",
    }
    with connection:
        for name, declaration in additions.items():
            if name not in columns:
                connection.execute(
                    f"ALTER TABLE signal_runs ADD COLUMN {name} {declaration}"
                )
        connection.execute(
            """
            UPDATE signal_runs
            SET signal_bar_close_utc = run_id
            WHERE signal_bar_close_utc IS NULL OR signal_bar_close_utc = ''
            """
        )
        connection.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_signal_runs_bar_version
            ON signal_runs(signal_bar_close_utc, strategy_version)
            """
        )
        connection.execute(f"PRAGMA user_version = {DATA_SCHEMA_VERSION}")


def _insert_histories(
    connection: sqlite3.Connection,
    symbol_row: dict[str, Any],
    observed_utc: str,
) -> dict[str, int]:
    symbol = str(symbol_row["symbol"])
    counts = {"oi": 0, "basis": 0, "funding": 0}
    for row in symbol_row.get("open_interest_history", []):
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO oi_history (
                symbol, timestamp_utc, sum_open_interest,
                sum_open_interest_value_usdt, first_observed_utc
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (
                symbol,
                row["timestamp_utc"],
                finite_float(row.get("sum_open_interest")),
                finite_float(row.get("sum_open_interest_value_usdt")),
                observed_utc,
            ),
        )
        counts["oi"] += max(0, cursor.rowcount)
    for row in symbol_row.get("basis_history", []):
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO basis_history (
                symbol, timestamp_utc, contract_type, index_price,
                contract_price, basis, basis_rate, annualized_basis_rate,
                first_observed_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                symbol,
                row["timestamp_utc"],
                str(row.get("contract_type") or ""),
                finite_float(row.get("index_price")),
                finite_float(row.get("contract_price")),
                finite_float(row.get("basis")),
                finite_float(row.get("basis_rate")),
                finite_float(row.get("annualized_basis_rate")),
                observed_utc,
            ),
        )
        counts["basis"] += max(0, cursor.rowcount)
    for row in symbol_row.get("funding_history", []):
        rate = finite_float(row.get("funding_rate"))
        if rate is None:
            continue
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO funding_history (
                symbol, funding_time_utc, funding_rate, mark_price,
                rate_type, first_observed_utc
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                symbol,
                row["funding_time_utc"],
                rate,
                finite_float(row.get("mark_price")),
                str(row.get("rate_type") or "REGULAR").upper(),
                observed_utc,
            ),
        )
        counts["funding"] += max(0, cursor.rowcount)
    return counts


def record_daily_research(
    connection: sqlite3.Connection,
    ranking_payload: dict[str, Any],
    enrichment_payload: dict[str, Any],
    *,
    ranking_source: str,
    history_payload: dict[str, Any] | None = None,
) -> dict[str, int | str]:
    metadata = ranking_payload["metadata"]
    signal_bar_close_utc = str(metadata["signal_bar_close_utc"])
    run_id = str(metadata.get("execution_id") or signal_bar_close_utc)
    recorded_utc = utc_now()
    regime = metadata.get("market_regime", {})
    versions = metadata.get("versions", {})
    rows = ranking_payload.get("ranking", [])
    enrichment_rows = enrichment_payload.get("symbols", [])
    enrichment_by_symbol = {str(row["symbol"]): row for row in enrichment_rows}
    history_by_symbol = {
        str(row["symbol"]): row
        for row in (history_payload or {}).get("symbols", [])
    }
    counts = {
        "runs_inserted": 0,
        "signals_inserted": 0,
        "snapshots_inserted": 0,
        "oi_rows_inserted": 0,
        "basis_rows_inserted": 0,
        "funding_rows_inserted": 0,
    }

    with connection:
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO signal_runs (
                run_id, signal_bar_close_utc, generated_utc, recorded_utc, regime,
                regime_multiplier, ranked_symbols, quality_pick_count,
                ranking_source, run_type, data_schema_version,
                strategy_version, code_version, strategy_config_hash
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                signal_bar_close_utc,
                str(metadata["generated_utc"]),
                recorded_utc,
                str(regime.get("state") or "unknown"),
                finite_float(regime.get("multiplier")) or 0.0,
                int(metadata.get("ranked_symbols") or len(ranking_payload.get("ranking", []))),
                int(metadata.get("quality_long_pick_count") or 0),
                ranking_source,
                str(metadata.get("schedule", {}).get("mode") or "standalone"),
                int(versions.get("data_schema_version") or DATA_SCHEMA_VERSION),
                str(versions.get("strategy_version") or "unknown"),
                str(versions.get("code_version") or "unknown"),
                str(versions.get("strategy_config_hash") or "unknown"),
            ),
        )
        counts["runs_inserted"] += max(0, cursor.rowcount)

        for row in rows:
            symbol = str(row["symbol"])
            enriched = dict(enrichment_by_symbol.get(symbol, {}))
            enriched.update(history_by_symbol.get(symbol, {}))
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO signals (
                    run_id, symbol, strength_rank, strength_percentile,
                    strength_score, alpha_raw_pct, trend_raw_pct, beta_to_btc,
                    signal_close, long_candidate, quality_long_pick,
                    quality_long_rank, trade_setup, entry_strategy,
                    regime_multiplier, crowding_state, crowding_multiplier
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    symbol,
                    int(row["strength_rank"]),
                    finite_float(row.get("strength_percentile")),
                    finite_float(row.get("strength_score")),
                    finite_float(row.get("alpha_raw_pct")),
                    finite_float(row.get("trend_raw_pct")),
                    finite_float(row.get("beta_to_btc")),
                    finite_float(row.get("close")),
                    bool_int(row.get("long_candidate")),
                    bool_int(row.get("quality_long_pick")),
                    integer_or_none(row.get("quality_long_rank")),
                    str(row.get("trade_setup") or ""),
                    str(row.get("entry_strategy") or ""),
                    finite_float(row.get("regime_multiplier")),
                    str(enriched.get("crowding_state") or "unavailable"),
                    finite_float(enriched.get("crowding_multiplier")),
                ),
            )
            counts["signals_inserted"] += max(0, cursor.rowcount)

            if not enriched:
                continue
            observed_utc = str(enriched.get("observed_utc") or recorded_utc)
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO derivative_snapshots (
                    run_id, symbol, observed_utc, open_interest,
                    open_interest_value_usdt, oi_change_4h_pct,
                    oi_change_24h_pct, basis_rate_bps,
                    annualized_basis_rate_pct, funding_24h_bps,
                    last_funding_rate_bps, mark_price, index_price,
                    premium_bps, spread_bps, bid_depth_10bps_usdt,
                    ask_depth_10bps_usdt, bid_depth_50bps_usdt,
                    ask_depth_50bps_usdt, target_notional_usdt,
                    buy_slippage_bps, sell_slippage_bps,
                    target_depth_sufficient, adl_risk, crowding_state,
                    crowding_multiplier, crowding_reasons_json,
                    data_complete, data_errors_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    symbol,
                    observed_utc,
                    finite_float(enriched.get("open_interest")),
                    finite_float(enriched.get("open_interest_value_usdt")),
                    finite_float(enriched.get("oi_change_4h_pct")),
                    finite_float(enriched.get("oi_change_24h_pct")),
                    finite_float(enriched.get("basis_rate_bps")),
                    finite_float(enriched.get("annualized_basis_rate_pct")),
                    finite_float(enriched.get("funding_24h_bps")),
                    finite_float(enriched.get("last_funding_rate_bps")),
                    finite_float(enriched.get("mark_price")),
                    finite_float(enriched.get("index_price")),
                    finite_float(enriched.get("premium_bps")),
                    finite_float(enriched.get("spread_bps")),
                    finite_float(enriched.get("bid_depth_10bps_usdt")),
                    finite_float(enriched.get("ask_depth_10bps_usdt")),
                    finite_float(enriched.get("bid_depth_50bps_usdt")),
                    finite_float(enriched.get("ask_depth_50bps_usdt")),
                    finite_float(enriched.get("target_notional_usdt")),
                    finite_float(enriched.get("buy_slippage_bps")),
                    finite_float(enriched.get("sell_slippage_bps")),
                    bool_int(enriched.get("target_depth_sufficient")),
                    str(enriched.get("adl_risk") or ""),
                    str(enriched.get("crowding_state") or "unavailable"),
                    finite_float(enriched.get("crowding_multiplier")),
                    json.dumps(enriched.get("crowding_reasons", []), ensure_ascii=False),
                    bool_int(enriched.get("data_complete")),
                    json.dumps(enriched.get("data_errors", {}), ensure_ascii=False),
                ),
            )
            counts["snapshots_inserted"] += max(0, cursor.rowcount)
            inserted = _insert_histories(connection, enriched, observed_utc)
            counts["oi_rows_inserted"] += inserted["oi"]
            counts["basis_rows_inserted"] += inserted["basis"]
            counts["funding_rows_inserted"] += inserted["funding"]
    return {"run_id": run_id, **counts}


def normalize_futures_klines(payload: Iterable[list[Any]], server_ms: int) -> list[dict[str, Any]]:
    output = []
    for item in payload:
        close_time = int(item[6])
        if close_time >= server_ms:
            continue
        output.append(
            {
                "open_time": int(item[0]),
                "close_time": close_time,
                "open": float(item[1]),
                "high": float(item[2]),
                "low": float(item[3]),
                "close": float(item[4]),
            }
        )
    return sorted(output, key=lambda row: row["open_time"])


def fetch_futures_klines(
    symbol: str, *, start_ms: int, end_ms: int, server_ms: int
) -> list[dict[str, Any]]:
    query = urlencode(
        {
            "symbol": symbol,
            "interval": "4h",
            "startTime": start_ms,
            "endTime": end_ms,
            "limit": 1000,
        }
    )
    payload = fetch_json(f"{FUTURES_BASE}/fapi/v1/klines?{query}")
    return normalize_futures_klines(payload, server_ms)


def calculate_outcome(
    bars: list[dict[str, Any]],
    funding_rows: list[dict[str, Any]],
    *,
    horizon_bars: int,
    fee_bps: float,
    slippage_bps: float,
) -> dict[str, Any] | None:
    if len(bars) < horizon_bars or horizon_bars <= 0:
        return None
    selected = bars[:horizon_bars]
    entry_price = finite_float(selected[0].get("open"))
    exit_price = finite_float(selected[-1].get("close"))
    if entry_price is None or exit_price is None or entry_price <= 0:
        return None
    entry_ms = int(selected[0]["open_time"])
    exit_ms = int(selected[-1]["close_time"])
    funding_cost_pct = 0.0
    for row in funding_rows:
        timestamp = int(parse_utc(str(row["funding_time_utc"])).timestamp() * 1000)
        rate = finite_float(row.get("funding_rate"))
        if entry_ms <= timestamp <= exit_ms and rate is not None:
            funding_cost_pct += rate * 100.0
    gross_return_pct = (exit_price / entry_price - 1.0) * 100.0
    mfe_pct = (max(float(row["high"]) for row in selected) / entry_price - 1.0) * 100.0
    mae_pct = (min(float(row["low"]) for row in selected) / entry_price - 1.0) * 100.0
    net_return_pct = (
        gross_return_pct
        - funding_cost_pct
        - fee_bps / 100.0
        - slippage_bps / 100.0
    )
    return {
        "entry_time_utc": utc_from_ms(entry_ms),
        "exit_time_utc": utc_from_ms(exit_ms),
        "entry_price": entry_price,
        "exit_price": exit_price,
        "gross_return_pct": gross_return_pct,
        "mfe_pct": mfe_pct,
        "mae_pct": mae_pct,
        "funding_cost_pct": funding_cost_pct,
        "fee_bps": fee_bps,
        "slippage_bps": slippage_bps,
        "net_return_pct": net_return_pct,
    }


def _archive_funding_rows(
    connection: sqlite3.Connection,
    symbol: str,
    rows: list[dict[str, Any]],
    observed_utc: str,
) -> int:
    inserted = 0
    with connection:
        for row in rows:
            rate = finite_float(row.get("funding_rate"))
            if rate is None:
                continue
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO funding_history (
                    symbol, funding_time_utc, funding_rate, mark_price,
                    rate_type, first_observed_utc
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    symbol,
                    row["funding_time_utc"],
                    rate,
                    finite_float(row.get("mark_price")),
                    str(row.get("rate_type") or "REGULAR").upper(),
                    observed_utc,
                ),
            )
            inserted += max(0, cursor.rowcount)
    return inserted


def update_forward_outcomes(
    connection: sqlite3.Connection,
    *,
    fee_bps: float = DEFAULT_ROUND_TRIP_FEE_BPS,
    default_slippage_bps: float = DEFAULT_ROUND_TRIP_SLIPPAGE_BPS,
    now: datetime | None = None,
) -> dict[str, Any]:
    now = now or datetime.now(timezone.utc)
    cutoff = (now - timedelta(days=9)).isoformat().replace("+00:00", "Z")
    pending = connection.execute(
        """
        SELECT s.run_id, s.symbol, r.signal_bar_close_utc
        FROM signals AS s
        JOIN signal_runs AS r ON r.run_id = s.run_id
        WHERE s.quality_long_pick = 1 AND r.signal_bar_close_utc >= ?
        ORDER BY s.symbol, r.signal_bar_close_utc, s.run_id
        """,
        (cutoff,),
    ).fetchall()
    by_symbol: dict[str, list[sqlite3.Row]] = {}
    for row in pending:
        by_symbol.setdefault(str(row["symbol"]), []).append(row)
    if not by_symbol:
        return {"outcomes_inserted": 0, "funding_rows_inserted": 0, "errors": {}}

    errors: dict[str, str] = {}
    inserted = 0
    funding_inserted = 0
    try:
        server_ms = int(fetch_json(f"{FUTURES_BASE}/fapi/v1/time")["serverTime"])
    except Exception as exc:
        return {
            "outcomes_inserted": 0,
            "funding_rows_inserted": 0,
            "errors": {"server_time": str(exc)},
        }

    for symbol, signals in by_symbol.items():
        earliest_ms = min(
            int(parse_utc(str(row["signal_bar_close_utc"])).timestamp() * 1000) + 1
            for row in signals
        )
        try:
            bars = fetch_futures_klines(
                symbol,
                start_ms=earliest_ms,
                end_ms=server_ms,
                server_ms=server_ms,
            )
            funding = fetch_funding_history(
                symbol, start_ms=earliest_ms, end_ms=server_ms
            )
            funding_inserted += _archive_funding_rows(
                connection, symbol, funding, utc_now()
            )
        except Exception as exc:
            errors[symbol] = str(exc)
            continue

        for signal in signals:
            run_id = str(signal["run_id"])
            signal_start_ms = (
                int(
                    parse_utc(str(signal["signal_bar_close_utc"])).timestamp()
                    * 1000
                )
                + 1
            )
            signal_bars = [row for row in bars if int(row["open_time"]) >= signal_start_ms]
            if signal_bars and int(signal_bars[0]["open_time"]) > signal_start_ms + 1_000:
                errors[f"{symbol}:{run_id}"] = "next 4h perpetual entry bar is missing"
                continue
            depth = connection.execute(
                """
                SELECT buy_slippage_bps, sell_slippage_bps,
                       target_depth_sufficient
                FROM derivative_snapshots
                WHERE run_id = ? AND symbol = ?
                ORDER BY observed_utc ASC
                LIMIT 1
                """,
                (run_id, symbol),
            ).fetchone()
            buy = finite_float(depth["buy_slippage_bps"]) if depth else None
            sell = finite_float(depth["sell_slippage_bps"]) if depth else None
            if depth and bool(depth["target_depth_sufficient"]) and buy is not None and sell is not None:
                slippage_bps = buy + sell
                cost_model = "actual_funding+snapshot_depth+configured_taker_fee"
            else:
                slippage_bps = default_slippage_bps
                cost_model = "actual_funding+fallback_slippage+configured_taker_fee"

            for horizon, horizon_bars in HORIZONS.items():
                if connection.execute(
                    """
                    SELECT 1 FROM signal_outcomes
                    WHERE run_id = ? AND symbol = ? AND horizon = ?
                    """,
                    (run_id, symbol, horizon),
                ).fetchone():
                    continue
                outcome = calculate_outcome(
                    signal_bars,
                    funding,
                    horizon_bars=horizon_bars,
                    fee_bps=fee_bps,
                    slippage_bps=slippage_bps,
                )
                if outcome is None:
                    continue
                with connection:
                    cursor = connection.execute(
                        """
                        INSERT OR IGNORE INTO signal_outcomes (
                            run_id, symbol, horizon, horizon_bars,
                            entry_time_utc, exit_time_utc, entry_price,
                            exit_price, gross_return_pct, mfe_pct, mae_pct,
                            funding_cost_pct, fee_bps, slippage_bps,
                            net_return_pct, cost_model, resolved_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            run_id,
                            symbol,
                            horizon,
                            horizon_bars,
                            outcome["entry_time_utc"],
                            outcome["exit_time_utc"],
                            outcome["entry_price"],
                            outcome["exit_price"],
                            outcome["gross_return_pct"],
                            outcome["mfe_pct"],
                            outcome["mae_pct"],
                            outcome["funding_cost_pct"],
                            outcome["fee_bps"],
                            outcome["slippage_bps"],
                            outcome["net_return_pct"],
                            cost_model,
                            utc_now(),
                        ),
                    )
                    inserted += max(0, cursor.rowcount)
    return {
        "outcomes_inserted": inserted,
        "funding_rows_inserted": funding_inserted,
        "errors": errors,
    }


def database_counts(connection: sqlite3.Connection) -> dict[str, int]:
    tables = (
        "signal_runs",
        "signals",
        "derivative_snapshots",
        "oi_history",
        "basis_history",
        "funding_history",
        "signal_outcomes",
    )
    return {
        table: int(connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
        for table in tables
    }


def outcome_maturity(
    connection: sqlite3.Connection, *, min_outcomes_per_horizon: int
) -> dict[str, Any]:
    """Expose a calibration gate without claiming statistical validity."""
    rows = connection.execute(
        """
        SELECT horizon, COUNT(*) AS outcome_count
        FROM signal_outcomes
        GROUP BY horizon
        """
    ).fetchall()
    counts = {horizon: 0 for horizon in HORIZONS}
    for row in rows:
        horizon = str(row["horizon"])
        if horizon in counts:
            counts[horizon] = int(row["outcome_count"])
    ready = all(
        count >= min_outcomes_per_horizon for count in counts.values()
    )
    return {
        "status": "calibration_ready" if ready else "collecting",
        "calibration_ready": ready,
        "minimum_outcomes_per_horizon": min_outcomes_per_horizon,
        "outcomes_by_horizon": counts,
        "total_outcomes": sum(counts.values()),
        "note": (
            "This gate only prevents premature tuning; reaching it does not prove "
            "that the strategy is profitable or statistically stable."
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--ranking", type=Path, default=Path("data/binance_strength_ranking.json")
    )
    parser.add_argument(
        "--enrichment", type=Path, default=Path("data/binance_derivatives_top50.json")
    )
    parser.add_argument(
        "--history",
        type=Path,
        help="Separate derivative time-series payload used for database ingestion.",
    )
    parser.add_argument(
        "--ranking-source",
        help="Durable lineage path or artifact identifier stored with the run.",
    )
    parser.add_argument(
        "--database", type=Path, default=Path("data/binance_research.sqlite3")
    )
    parser.add_argument(
        "--status-file", type=Path, default=Path("data/research_update_status.json")
    )
    parser.add_argument("--skip-outcomes", action="store_true")
    parser.add_argument(
        "--round-trip-fee-bps", type=float, default=DEFAULT_ROUND_TRIP_FEE_BPS
    )
    parser.add_argument(
        "--default-round-trip-slippage-bps",
        type=float,
        default=DEFAULT_ROUND_TRIP_SLIPPAGE_BPS,
    )
    parser.add_argument(
        "--min-outcomes-per-horizon",
        type=int,
        default=DEFAULT_MIN_OUTCOMES_PER_HORIZON,
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.ranking.exists():
        raise SystemExit(f"ranking not found: {args.ranking}")
    if not args.enrichment.exists():
        raise SystemExit(f"enrichment not found: {args.enrichment}")
    if args.round_trip_fee_bps < 0 or args.default_round_trip_slippage_bps < 0:
        raise SystemExit("cost assumptions must be non-negative")
    if args.min_outcomes_per_horizon <= 0:
        raise SystemExit("--min-outcomes-per-horizon must be positive")

    ranking_payload = json.loads(args.ranking.read_text(encoding="utf-8"))
    enrichment_payload = json.loads(args.enrichment.read_text(encoding="utf-8"))
    history_payload = (
        json.loads(args.history.read_text(encoding="utf-8"))
        if args.history is not None
        else None
    )
    if history_payload is not None:
        ranking_metadata = ranking_payload.get("metadata", {})
        history_metadata = history_payload.get("metadata", {})
        if history_metadata.get("source_signal_bar_close_utc") != ranking_metadata.get(
            "signal_bar_close_utc"
        ):
            raise SystemExit("derivative history and ranking signal bars are not aligned")
        if history_metadata.get("execution_id") != ranking_metadata.get("execution_id"):
            raise SystemExit("derivative history and ranking execution ids are not aligned")
    connection = connect_database(args.database)
    try:
        record = record_daily_research(
            connection,
            ranking_payload,
            enrichment_payload,
            ranking_source=args.ranking_source or str(args.ranking),
            history_payload=history_payload,
        )
        outcomes = (
            {"outcomes_inserted": 0, "funding_rows_inserted": 0, "errors": {}}
            if args.skip_outcomes
            else update_forward_outcomes(
                connection,
                fee_bps=args.round_trip_fee_bps,
                default_slippage_bps=args.default_round_trip_slippage_bps,
            )
        )
        status = {
            "status": "success" if not outcomes["errors"] else "success_with_warnings",
            "completed_utc": utc_now(),
            "database": str(args.database.resolve()),
            "record": record,
            "outcomes": outcomes,
            "counts": database_counts(connection),
            "maturity": outcome_maturity(
                connection,
                min_outcomes_per_horizon=args.min_outcomes_per_horizon,
            ),
            "cost_assumptions": {
                "round_trip_taker_fee_bps": args.round_trip_fee_bps,
                "fallback_round_trip_slippage_bps": args.default_round_trip_slippage_bps,
                "funding": "actual published funding events between simulated entry and exit",
                "entry": "next fully closed 4h USDⓈ-M perpetual bar open",
            },
        }
        atomic_write_json(args.status_file, status)
        print(json.dumps(status, ensure_ascii=False))
        return 0
    finally:
        connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
