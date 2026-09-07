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
from pipeline_utils import DATA_SCHEMA_VERSION, STRATEGY_VERSION


HORIZONS = {"4h": 48, "24h": 288, "3d": 864, "7d": 2016}  # 5-minute bars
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
    strength_tiebreak_score REAL,
    old_vol_score REAL,
    shadow_cvd_score REAL,
    shadow_cvd_raw REAL,
    net_cvd_24h_base REAL,
    taker_ratio_24h REAL,
    alpha_raw_pct REAL,
    trend_raw_pct REAL,
    beta_to_btc REAL,
    correlation_cluster TEXT,
    max_peer_correlation REAL,
    signal_close REAL,
    long_candidate INTEGER NOT NULL,
    quality_long_pick INTEGER NOT NULL,
    quality_long_rank INTEGER,
    trade_setup TEXT,
    entry_strategy TEXT,
    regime_multiplier REAL,
    crowding_state TEXT,
    crowding_multiplier REAL,
    pre_portfolio_notional_usdt REAL,
    recommended_notional_usdt REAL,
    portfolio_adjustment_multiplier REAL,
    estimated_loss_at_stop_usdt REAL,
    portfolio_constraint_reasons TEXT,
    open_quote_time_utc TEXT,
    open_futures_ask REAL,
    open_futures_bid REAL,
    simulated_entry_price REAL,
    entry_slippage_bps REAL,
    exit_slippage_bps REAL,
    entry_slippage_source TEXT,
    execution_model_version TEXT,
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
    price_change_4h_pct REAL,
    price_change_24h_pct REAL,
    oi_quadrant_4h TEXT,
    oi_quadrant_24h TEXT,
    oi_multiplier REAL,
    oi_stop_distance_multiplier REAL,
    oi_trade_allowed INTEGER,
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
    open_quote_time_utc TEXT,
    open_spot_bid REAL,
    open_spot_ask REAL,
    open_futures_bid REAL,
    open_futures_ask REAL,
    simulated_entry_price REAL,
    entry_slippage_bps REAL,
    exit_slippage_bps REAL,
    entry_slippage_source TEXT,
    execution_model_version TEXT,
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
    decision_time_utc TEXT,
    quote_time_utc TEXT,
    reference_ask REAL,
    entry_slippage_bps REAL,
    exit_slippage_bps REAL,
    execution_model_version TEXT,
    resolved_utc TEXT NOT NULL,
    PRIMARY KEY (run_id, symbol, horizon),
    FOREIGN KEY (run_id, symbol) REFERENCES signals(run_id, symbol)
);

CREATE TABLE IF NOT EXISTS shadow_factor_observations (
    run_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    signal_date TEXT NOT NULL,
    strength_rank INTEGER NOT NULL,
    old_vol_score REAL NOT NULL,
    shadow_cvd_score REAL NOT NULL,
    forward_4h_ret REAL,
    forward_24h_ret REAL,
    updated_utc TEXT NOT NULL,
    PRIMARY KEY (run_id, symbol),
    FOREIGN KEY (run_id, symbol) REFERENCES signals(run_id, symbol)
);

CREATE INDEX IF NOT EXISTS idx_shadow_factor_date
ON shadow_factor_observations(signal_date, strength_rank);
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
    run_additions = {
        "signal_bar_close_utc": "TEXT",
        "run_type": "TEXT NOT NULL DEFAULT 'legacy'",
        "data_schema_version": "INTEGER NOT NULL DEFAULT 1",
        "strategy_version": "TEXT NOT NULL DEFAULT 'legacy'",
        "code_version": "TEXT NOT NULL DEFAULT 'legacy'",
        "strategy_config_hash": "TEXT NOT NULL DEFAULT 'legacy'",
    }
    signal_columns = {
        str(row["name"])
        for row in connection.execute("PRAGMA table_info(signals)").fetchall()
    }
    signal_additions = {
        "strength_tiebreak_score": "REAL",
        "correlation_cluster": "TEXT",
        "max_peer_correlation": "REAL",
        "pre_portfolio_notional_usdt": "REAL",
        "recommended_notional_usdt": "REAL",
        "portfolio_adjustment_multiplier": "REAL",
        "estimated_loss_at_stop_usdt": "REAL",
        "portfolio_constraint_reasons": "TEXT",
        "old_vol_score": "REAL",
        "shadow_cvd_score": "REAL",
        "shadow_cvd_raw": "REAL",
        "net_cvd_24h_base": "REAL",
        "taker_ratio_24h": "REAL",
        "open_quote_time_utc": "TEXT",
        "open_futures_ask": "REAL",
        "open_futures_bid": "REAL",
        "simulated_entry_price": "REAL",
        "entry_slippage_bps": "REAL",
        "exit_slippage_bps": "REAL",
        "entry_slippage_source": "TEXT",
        "execution_model_version": "TEXT",
    }
    derivative_columns = {
        str(row["name"])
        for row in connection.execute("PRAGMA table_info(derivative_snapshots)").fetchall()
    }
    derivative_additions = {
        "price_change_4h_pct": "REAL",
        "price_change_24h_pct": "REAL",
        "oi_quadrant_4h": "TEXT",
        "oi_quadrant_24h": "TEXT",
        "oi_multiplier": "REAL",
        "oi_stop_distance_multiplier": "REAL",
        "oi_trade_allowed": "INTEGER",
        "open_quote_time_utc": "TEXT",
        "open_spot_bid": "REAL",
        "open_spot_ask": "REAL",
        "open_futures_bid": "REAL",
        "open_futures_ask": "REAL",
        "simulated_entry_price": "REAL",
        "entry_slippage_bps": "REAL",
        "exit_slippage_bps": "REAL",
        "entry_slippage_source": "TEXT",
        "execution_model_version": "TEXT",
    }
    outcome_columns = {
        str(row["name"])
        for row in connection.execute("PRAGMA table_info(signal_outcomes)").fetchall()
    }
    outcome_additions = {
        "decision_time_utc": "TEXT",
        "quote_time_utc": "TEXT",
        "reference_ask": "REAL",
        "entry_slippage_bps": "REAL",
        "exit_slippage_bps": "REAL",
        "execution_model_version": "TEXT",
    }
    with connection:
        for name, declaration in run_additions.items():
            if name not in columns:
                connection.execute(
                    f"ALTER TABLE signal_runs ADD COLUMN {name} {declaration}"
                )
        for name, declaration in signal_additions.items():
            if name not in signal_columns:
                connection.execute(
                    f"ALTER TABLE signals ADD COLUMN {name} {declaration}"
                )
        for name, declaration in derivative_additions.items():
            if name not in derivative_columns:
                connection.execute(
                    f"ALTER TABLE derivative_snapshots ADD COLUMN {name} {declaration}"
                )
        for name, declaration in outcome_additions.items():
            if name not in outcome_columns:
                connection.execute(
                    f"ALTER TABLE signal_outcomes ADD COLUMN {name} {declaration}"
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
            signal_values: dict[str, Any] = {
                "run_id": run_id,
                "symbol": symbol,
                "strength_rank": int(row["strength_rank"]),
                "strength_percentile": finite_float(row.get("strength_percentile")),
                "strength_score": finite_float(row.get("strength_score")),
                "strength_tiebreak_score": finite_float(row.get("strength_tiebreak_score")),
                "old_vol_score": finite_float(row.get("volume_confirmation_z")),
                "shadow_cvd_score": finite_float(row.get("shadow_cvd_score")),
                "shadow_cvd_raw": finite_float(row.get("shadow_cvd_raw")),
                "net_cvd_24h_base": finite_float(row.get("net_cvd_24h_base")),
                "taker_ratio_24h": finite_float(row.get("taker_ratio_24h")),
                "alpha_raw_pct": finite_float(row.get("alpha_raw_pct")),
                "trend_raw_pct": finite_float(row.get("trend_raw_pct")),
                "beta_to_btc": finite_float(row.get("beta_to_btc")),
                "correlation_cluster": str(row.get("correlation_cluster") or ""),
                "max_peer_correlation": finite_float(row.get("max_peer_correlation")),
                "signal_close": finite_float(row.get("close")),
                "long_candidate": bool_int(row.get("long_candidate")),
                "quality_long_pick": bool_int(row.get("quality_long_pick")),
                "quality_long_rank": integer_or_none(row.get("quality_long_rank")),
                "trade_setup": str(row.get("trade_setup") or ""),
                "entry_strategy": str(row.get("entry_strategy") or ""),
                "regime_multiplier": finite_float(row.get("regime_multiplier")),
                "crowding_state": str(enriched.get("crowding_state") or "unavailable"),
                "crowding_multiplier": finite_float(enriched.get("crowding_multiplier")),
                "pre_portfolio_notional_usdt": finite_float(row.get("pre_portfolio_notional_usdt")),
                "recommended_notional_usdt": finite_float(row.get("recommended_notional_usdt")),
                "portfolio_adjustment_multiplier": finite_float(row.get("portfolio_adjustment_multiplier")),
                "estimated_loss_at_stop_usdt": finite_float(row.get("estimated_loss_at_stop_usdt")),
                "portfolio_constraint_reasons": str(row.get("portfolio_constraint_reasons") or ""),
                "open_quote_time_utc": row.get("open_quote_time_utc"),
                "open_futures_ask": finite_float(row.get("open_futures_ask")),
                "open_futures_bid": finite_float(row.get("open_futures_bid")),
                "simulated_entry_price": finite_float(row.get("simulated_entry_price")),
                "entry_slippage_bps": finite_float(row.get("entry_slippage_bps")),
                "exit_slippage_bps": finite_float(row.get("exit_slippage_bps")),
                "entry_slippage_source": str(row.get("entry_slippage_source") or ""),
                "execution_model_version": str(row.get("execution_model_version") or ""),
            }
            signal_columns = tuple(signal_values)
            cursor = connection.execute(
                f"INSERT OR IGNORE INTO signals ({', '.join(signal_columns)}) "
                f"VALUES ({', '.join('?' for _ in signal_columns)})",
                tuple(signal_values[column] for column in signal_columns),
            )
            counts["signals_inserted"] += max(0, cursor.rowcount)

            old_vol_score = signal_values["old_vol_score"]
            shadow_cvd_score = signal_values["shadow_cvd_score"]
            if old_vol_score is not None and shadow_cvd_score is not None:
                connection.execute(
                    """
                    INSERT OR IGNORE INTO shadow_factor_observations (
                        run_id, symbol, signal_date, strength_rank,
                        old_vol_score, shadow_cvd_score, updated_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        run_id, symbol, signal_bar_close_utc[:10],
                        int(row["strength_rank"]), old_vol_score,
                        shadow_cvd_score, recorded_utc,
                    ),
                )

            if not enriched:
                continue
            observed_utc = str(enriched.get("observed_utc") or recorded_utc)
            derivative_values: dict[str, Any] = {
                "run_id": run_id,
                "symbol": symbol,
                "observed_utc": observed_utc,
                "open_interest": finite_float(enriched.get("open_interest")),
                "open_interest_value_usdt": finite_float(enriched.get("open_interest_value_usdt")),
                "oi_change_4h_pct": finite_float(enriched.get("oi_change_4h_pct")),
                "oi_change_24h_pct": finite_float(enriched.get("oi_change_24h_pct")),
                "price_change_4h_pct": finite_float(enriched.get("price_change_4h_pct")),
                "price_change_24h_pct": finite_float(enriched.get("price_change_24h_pct")),
                "oi_quadrant_4h": str(enriched.get("oi_quadrant_4h") or ""),
                "oi_quadrant_24h": str(enriched.get("oi_quadrant_24h") or ""),
                "oi_multiplier": finite_float(enriched.get("oi_multiplier")),
                "oi_stop_distance_multiplier": finite_float(enriched.get("oi_stop_distance_multiplier")),
                "oi_trade_allowed": bool_int(enriched.get("oi_trade_allowed")),
                "basis_rate_bps": finite_float(enriched.get("basis_rate_bps")),
                "annualized_basis_rate_pct": finite_float(enriched.get("annualized_basis_rate_pct")),
                "funding_24h_bps": finite_float(enriched.get("funding_24h_bps")),
                "last_funding_rate_bps": finite_float(enriched.get("last_funding_rate_bps")),
                "mark_price": finite_float(enriched.get("mark_price")),
                "index_price": finite_float(enriched.get("index_price")),
                "premium_bps": finite_float(enriched.get("premium_bps")),
                "spread_bps": finite_float(enriched.get("spread_bps")),
                "bid_depth_10bps_usdt": finite_float(enriched.get("bid_depth_10bps_usdt")),
                "ask_depth_10bps_usdt": finite_float(enriched.get("ask_depth_10bps_usdt")),
                "bid_depth_50bps_usdt": finite_float(enriched.get("bid_depth_50bps_usdt")),
                "ask_depth_50bps_usdt": finite_float(enriched.get("ask_depth_50bps_usdt")),
                "target_notional_usdt": finite_float(enriched.get("target_notional_usdt")),
                "buy_slippage_bps": finite_float(enriched.get("buy_slippage_bps")),
                "sell_slippage_bps": finite_float(enriched.get("sell_slippage_bps")),
                "open_quote_time_utc": enriched.get("open_quote_time_utc"),
                "open_spot_bid": finite_float(enriched.get("open_spot_bid")),
                "open_spot_ask": finite_float(enriched.get("open_spot_ask")),
                "open_futures_bid": finite_float(enriched.get("open_futures_bid")),
                "open_futures_ask": finite_float(enriched.get("open_futures_ask")),
                "simulated_entry_price": finite_float(enriched.get("simulated_entry_price")),
                "entry_slippage_bps": finite_float(enriched.get("entry_slippage_bps")),
                "exit_slippage_bps": finite_float(enriched.get("exit_slippage_bps")),
                "entry_slippage_source": str(enriched.get("entry_slippage_source") or ""),
                "execution_model_version": str(enriched.get("execution_model_version") or ""),
                "target_depth_sufficient": bool_int(enriched.get("target_depth_sufficient")),
                "adl_risk": str(enriched.get("adl_risk") or ""),
                "crowding_state": str(enriched.get("crowding_state") or "unavailable"),
                "crowding_multiplier": finite_float(enriched.get("crowding_multiplier")),
                "crowding_reasons_json": json.dumps(enriched.get("crowding_reasons", []), ensure_ascii=False),
                "data_complete": bool_int(enriched.get("data_complete")),
                "data_errors_json": json.dumps(enriched.get("data_errors", {}), ensure_ascii=False),
            }
            derivative_columns = tuple(derivative_values)
            cursor = connection.execute(
                f"INSERT OR IGNORE INTO derivative_snapshots ({', '.join(derivative_columns)}) "
                f"VALUES ({', '.join('?' for _ in derivative_columns)})",
                tuple(derivative_values[column] for column in derivative_columns),
            )
            counts["snapshots_inserted"] += max(0, cursor.rowcount)
            inserted = _insert_histories(connection, enriched, observed_utc)
            counts["oi_rows_inserted"] += inserted["oi"]
            counts["basis_rows_inserted"] += inserted["basis"]
            counts["funding_rows_inserted"] += inserted["funding"]
    return {"run_id": run_id, **counts}


FIVE_MINUTE_MS = 5 * 60 * 1000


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
    """Fetch closed 5m futures bars with pagination through the 7-day horizon."""
    cursor = max(0, start_ms - start_ms % FIVE_MINUTE_MS)
    rows: list[dict[str, Any]] = []
    while cursor <= end_ms:
        query = urlencode(
            {
                "symbol": symbol,
                "interval": "5m",
                "startTime": cursor,
                "endTime": end_ms,
                "limit": 1500,
            }
        )
        payload = fetch_json(f"{FUTURES_BASE}/fapi/v1/klines?{query}")
        if not isinstance(payload, list):
            raise ValueError("futures klines expected an array")
        page = normalize_futures_klines(payload, server_ms)
        if not page:
            break
        rows.extend(page)
        next_cursor = int(page[-1]["open_time"]) + FIVE_MINUTE_MS
        if next_cursor <= cursor:
            raise RuntimeError("futures kline pagination did not advance")
        cursor = next_cursor
        if len(payload) < 1500:
            break
    return sorted(
        {int(row["open_time"]): row for row in rows}.values(),
        key=lambda row: int(row["open_time"]),
    )


def calculate_outcome(
    bars: list[dict[str, Any]],
    funding_rows: list[dict[str, Any]],
    *,
    horizon_bars: int,
    fee_bps: float,
    entry_price: float,
    entry_time_ms: int,
    entry_slippage_bps: float,
    exit_slippage_bps: float,
) -> dict[str, Any] | None:
    if len(bars) < horizon_bars or horizon_bars <= 0:
        return None
    selected = bars[:horizon_bars]
    modeled_entry = finite_float(entry_price)
    reference_exit = finite_float(selected[-1].get("close"))
    if modeled_entry is None or reference_exit is None or modeled_entry <= 0:
        return None
    exit_price = reference_exit * (1.0 - exit_slippage_bps / 10_000.0)
    entry_ms = int(entry_time_ms)
    exit_ms = int(selected[-1]["close_time"])
    funding_cost_pct = 0.0
    for row in funding_rows:
        timestamp = int(parse_utc(str(row["funding_time_utc"])).timestamp() * 1000)
        rate = finite_float(row.get("funding_rate"))
        if entry_ms <= timestamp <= exit_ms and rate is not None:
            funding_cost_pct += rate * 100.0
    gross_return_pct = (exit_price / modeled_entry - 1.0) * 100.0
    mfe_pct = (max(float(row["high"]) for row in selected) / modeled_entry - 1.0) * 100.0
    mae_pct = (min(float(row["low"]) for row in selected) / modeled_entry - 1.0) * 100.0
    net_return_pct = (
        gross_return_pct
        - funding_cost_pct
        - fee_bps / 100.0
    )
    return {
        "entry_time_utc": utc_from_ms(entry_ms),
        "exit_time_utc": utc_from_ms(exit_ms),
        "entry_price": modeled_entry,
        "exit_price": exit_price,
        "gross_return_pct": gross_return_pct,
        "mfe_pct": mfe_pct,
        "mae_pct": mae_pct,
        "funding_cost_pct": funding_cost_pct,
        "fee_bps": fee_bps,
        "slippage_bps": entry_slippage_bps + exit_slippage_bps,
        "entry_slippage_bps": entry_slippage_bps,
        "exit_slippage_bps": exit_slippage_bps,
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
    """Resolve quality-pick returns from captured Ask1 fills and 5m futures bars.

    ``default_slippage_bps`` is retained for CLI compatibility with legacy runs.
    New schema-v4 runs already persist rank-aware fallback or Top-5 depth impact
    in ``signals`` and never substitute a next-bar open.
    """
    now = now or datetime.now(timezone.utc)
    cutoff = (now - timedelta(days=9)).isoformat().replace("+00:00", "Z")
    pending = connection.execute(
        """
        WITH eligible AS (
            SELECT s.run_id, s.symbol, r.signal_bar_close_utc, r.generated_utc,
                   s.open_quote_time_utc, s.open_futures_ask,
                   s.simulated_entry_price, s.entry_slippage_bps,
                   s.exit_slippage_bps, s.entry_slippage_source,
                   s.execution_model_version,
                   ROW_NUMBER() OVER (
                       PARTITION BY r.signal_bar_close_utc, s.symbol,
                                    r.strategy_version, r.strategy_config_hash
                       ORDER BY r.generated_utc, s.run_id
                   ) AS duplicate_rank
            FROM signals AS s
            JOIN signal_runs AS r ON r.run_id = s.run_id
            WHERE s.strength_rank <= 50
              AND r.run_type = 'scheduled'
              AND r.signal_bar_close_utc >= ?
              AND s.open_quote_time_utc IS NOT NULL
              AND s.simulated_entry_price IS NOT NULL
        )
        SELECT *
        FROM eligible
        WHERE duplicate_rank = 1
        ORDER BY symbol, signal_bar_close_utc, run_id
        """,
        (cutoff,),
    ).fetchall()
    by_symbol: dict[str, list[sqlite3.Row]] = {}
    for row in pending:
        by_symbol.setdefault(str(row["symbol"]), []).append(row)
    if not by_symbol:
        return {
            "outcomes_inserted": 0,
            "funding_rows_inserted": 0,
            "errors": {},
            "execution_model": "captured Ask1 plus Top-5 depth; no next-bar open",
        }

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
            int(parse_utc(str(row["open_quote_time_utc"])).timestamp() * 1000)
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
            entry_ms = int(
                parse_utc(str(signal["open_quote_time_utc"])).timestamp() * 1000
            )
            # Include the 5m candle containing the 08:00:05 quote.  Entry itself
            # comes from the captured quote/depth model, never the candle open.
            signal_bars = [row for row in bars if int(row["close_time"]) >= entry_ms]
            entry_price = finite_float(signal["simulated_entry_price"])
            entry_slippage = finite_float(signal["entry_slippage_bps"])
            exit_slippage = finite_float(signal["exit_slippage_bps"])
            if entry_price is None or entry_slippage is None or exit_slippage is None:
                errors[f"{symbol}:{run_id}"] = "captured execution model is incomplete"
                continue
            cost_model = (
                "captured_ask1+top5_depth_or_rank_fallback+actual_funding+"
                "configured_taker_fee"
            )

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
                    entry_price=entry_price,
                    entry_time_ms=entry_ms,
                    entry_slippage_bps=entry_slippage,
                    exit_slippage_bps=exit_slippage,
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
                            net_return_pct, cost_model, decision_time_utc,
                            quote_time_utc, reference_ask, entry_slippage_bps,
                            exit_slippage_bps, execution_model_version, resolved_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                            str(signal["generated_utc"]),
                            str(signal["open_quote_time_utc"]),
                            finite_float(signal["open_futures_ask"]),
                            outcome["entry_slippage_bps"],
                            outcome["exit_slippage_bps"],
                            str(signal["execution_model_version"] or "unknown"),
                            utc_now(),
                        ),
                    )
                    inserted += max(0, cursor.rowcount)
    return {
        "outcomes_inserted": inserted,
        "funding_rows_inserted": funding_inserted,
        "errors": errors,
        "execution_model": "captured Ask1 plus Top-5 depth; no next-bar open",
    }


def sync_shadow_forward_returns(connection: sqlite3.Connection) -> int:
    """Attach gross 4H/24H returns to shadow observations when resolved."""
    with connection:
        cursor = connection.execute(
            """
            UPDATE shadow_factor_observations AS shadow
            SET forward_4h_ret = COALESCE(
                    forward_4h_ret,
                    (SELECT gross_return_pct FROM signal_outcomes AS outcome
                     WHERE outcome.run_id = shadow.run_id
                       AND outcome.symbol = shadow.symbol
                       AND outcome.horizon = '4h')
                ),
                forward_24h_ret = COALESCE(
                    forward_24h_ret,
                    (SELECT gross_return_pct FROM signal_outcomes AS outcome
                     WHERE outcome.run_id = shadow.run_id
                       AND outcome.symbol = shadow.symbol
                       AND outcome.horizon = '24h')
                ),
                updated_utc = ?
            WHERE EXISTS (
                SELECT 1 FROM signal_outcomes AS outcome
                WHERE outcome.run_id = shadow.run_id
                  AND outcome.symbol = shadow.symbol
                  AND outcome.horizon IN ('4h', '24h')
            )
            """,
            (utc_now(),),
        )
    return max(0, cursor.rowcount)


def database_counts(connection: sqlite3.Connection) -> dict[str, int]:
    tables = (
        "signal_runs",
        "signals",
        "derivative_snapshots",
        "oi_history",
        "basis_history",
        "funding_history",
        "signal_outcomes",
        "shadow_factor_observations",
        "positions",
        "position_events",
    )
    return {
        table: int(connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
        for table in tables
        if connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
    }


def outcome_maturity(
    connection: sqlite3.Connection,
    *,
    min_outcomes_per_horizon: int,
    strategy_version: str = STRATEGY_VERSION,
    strategy_config_hash: str | None = None,
) -> dict[str, Any]:
    """Expose a calibration gate without claiming statistical validity."""
    if strategy_config_hash is None:
        latest = connection.execute(
            """
            SELECT strategy_config_hash
            FROM signal_runs
            WHERE run_type = 'scheduled' AND strategy_version = ?
            ORDER BY generated_utc DESC, run_id DESC
            LIMIT 1
            """,
            (strategy_version,),
        ).fetchone()
        strategy_config_hash = (
            str(latest["strategy_config_hash"]) if latest is not None else None
        )
    raw_rows = connection.execute(
        """
        SELECT horizon, COUNT(*) AS outcome_count
        FROM signal_outcomes AS o
        JOIN signals AS s ON s.run_id = o.run_id AND s.symbol = o.symbol
        WHERE s.quality_long_pick = 1
        GROUP BY horizon
        """
    ).fetchall()
    scheduled_rows = connection.execute(
        """
        SELECT o.horizon, COUNT(*) AS raw_count
        FROM signal_outcomes AS o
        JOIN signal_runs AS r ON r.run_id = o.run_id
        JOIN signals AS s ON s.run_id = o.run_id AND s.symbol = o.symbol
        WHERE r.run_type = 'scheduled' AND s.quality_long_pick = 1
        GROUP BY o.horizon
        """
    ).fetchall()
    eligible_rows = []
    if strategy_config_hash is not None:
        eligible_rows = connection.execute(
            """
            SELECT o.horizon, COUNT(*) AS raw_count,
                   COUNT(DISTINCT r.signal_bar_close_utc || '|' || o.symbol) AS outcome_count,
                   COUNT(DISTINCT r.signal_bar_close_utc) AS signal_bar_count
            FROM signal_outcomes AS o
            JOIN signal_runs AS r ON r.run_id = o.run_id
            JOIN signals AS s ON s.run_id = o.run_id AND s.symbol = o.symbol
            WHERE r.run_type = 'scheduled'
              AND s.quality_long_pick = 1
              AND r.strategy_version = ?
              AND r.strategy_config_hash = ?
            GROUP BY o.horizon
            """,
            (strategy_version, strategy_config_hash),
        ).fetchall()
    counts = {horizon: 0 for horizon in HORIZONS}
    raw_counts = {horizon: 0 for horizon in HORIZONS}
    scheduled_raw_counts = {horizon: 0 for horizon in HORIZONS}
    current_strategy_raw_counts = {horizon: 0 for horizon in HORIZONS}
    signal_bar_counts = {horizon: 0 for horizon in HORIZONS}
    for row in raw_rows:
        horizon = str(row["horizon"])
        if horizon in raw_counts:
            raw_counts[horizon] = int(row["outcome_count"])
    for row in scheduled_rows:
        horizon = str(row["horizon"])
        if horizon in scheduled_raw_counts:
            scheduled_raw_counts[horizon] = int(row["raw_count"])
    for row in eligible_rows:
        horizon = str(row["horizon"])
        if horizon in counts:
            counts[horizon] = int(row["outcome_count"])
            current_strategy_raw_counts[horizon] = int(row["raw_count"])
            signal_bar_counts[horizon] = int(row["signal_bar_count"])
    ready = all(
        count >= min_outcomes_per_horizon for count in counts.values()
    )
    return {
        "status": "calibration_ready" if ready else "collecting",
        "calibration_ready": ready,
        "minimum_outcomes_per_horizon": min_outcomes_per_horizon,
        "outcomes_by_horizon": counts,
        "raw_outcomes_by_horizon": raw_counts,
        "scheduled_raw_outcomes_by_horizon": scheduled_raw_counts,
        "current_strategy_raw_outcomes_by_horizon": current_strategy_raw_counts,
        "independent_signal_bars_by_horizon": signal_bar_counts,
        "included_run_types": ["scheduled"],
        "strategy_version": strategy_version,
        "strategy_config_hash": strategy_config_hash,
        "total_outcomes": sum(counts.values()),
        "note": (
            "Calibration counts only scheduled runs from the selected strategy "
            "version and configuration, then deduplicates the same signal bar plus "
            "symbol. Manual tests and reruns remain auditable but do not inflate "
            "maturity. Reaching the gate does not prove profitability."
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
        shadow_rows_updated = sync_shadow_forward_returns(connection)
        status = {
            "status": "success" if not outcomes["errors"] else "success_with_warnings",
            "completed_utc": utc_now(),
            "database": str(args.database.resolve()),
            "record": record,
            "outcomes": outcomes,
            "shadow_forward_rows_updated": shadow_rows_updated,
            "counts": database_counts(connection),
            "maturity": outcome_maturity(
                connection,
                min_outcomes_per_horizon=args.min_outcomes_per_horizon,
                strategy_version=str(
                    ranking_payload.get("metadata", {})
                    .get("versions", {})
                    .get("strategy_version")
                    or STRATEGY_VERSION
                ),
                strategy_config_hash=(
                    ranking_payload.get("metadata", {})
                    .get("versions", {})
                    .get("strategy_config_hash")
                ),
            ),
            "cost_assumptions": {
                "round_trip_taker_fee_bps": args.round_trip_fee_bps,
                "fallback_round_trip_slippage_bps": args.default_round_trip_slippage_bps,
                "funding": "actual published funding events between simulated entry and exit",
                "entry": "captured USDⓈ-M Ask1 plus Top-5 depth impact or rank-aware conservative fallback; never next-bar open",
                "path_resolution": "closed 5m USDⓈ-M perpetual bars",
            },
        }
        atomic_write_json(args.status_file, status)
        print(json.dumps(status, ensure_ascii=False))
        return 0
    finally:
        connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
