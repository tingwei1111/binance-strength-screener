#!/usr/bin/env python3
"""Persist daily signals, derivative history, and forward outcome labels.

SQLite provides an idempotent append-only research ledger without introducing a
service dependency. Scheduled original Top 50 names with opening quotes can
receive forward performance labels. Factor diagnostics never change selection.
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from derivatives_enrichment import (
    FUTURES_BASE,
    fetch_funding_history,
    fetch_json,
    finite_float,
    futures_url,
)
from binance_history_cache import fetch_closed_klines
from pipeline_utils import atomic_write_json, parse_utc
from pipeline_utils import DATA_SCHEMA_VERSION, STRATEGY_VERSION


HORIZONS = {"4h": 48, "24h": 288, "3d": 864, "7d": 2016}  # 5-minute bars
DEFAULT_ROUND_TRIP_FEE_BPS = 10.0
DEFAULT_ROUND_TRIP_SLIPPAGE_BPS = 10.0
DEFAULT_MIN_OUTCOMES_PER_HORIZON = 100
DEFAULT_OUTCOME_MAX_SYMBOLS = 8
DEFAULT_OUTCOME_MAX_RANGES = 16
DEFAULT_OUTCOME_MAX_JOBS = 64
OUTCOME_RETRY_MS = 5 * 60 * 1000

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
    volume_acceleration REAL,
    atr_compression REAL,
    breakout_quality REAL,
    cost_efficiency REAL,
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

CREATE TABLE IF NOT EXISTS research_outcome_jobs (
    run_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    horizon TEXT NOT NULL,
    mature_at_ms INTEGER NOT NULL,
    next_retry_ms INTEGER NOT NULL DEFAULT 0,
    last_attempt_ms INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    PRIMARY KEY (run_id, symbol, horizon),
    FOREIGN KEY (run_id, symbol) REFERENCES signals(run_id, symbol)
);
CREATE INDEX IF NOT EXISTS idx_research_outcome_jobs_due
ON research_outcome_jobs(next_retry_ms, last_attempt_ms, mature_at_ms);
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
        "volume_acceleration": "REAL",
        "atr_compression": "REAL",
        "breakout_quality": "REAL",
        "cost_efficiency": "REAL",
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


def cost_efficiency(row: dict[str, Any]) -> float | None:
    """One spot ATR in bps / (25 bps fixed budget + opening futures half spread).

    A scale diagnostic, never a fill prediction. No later order book, realized
    funding or final outcome enters the denominator.
    """
    ask = finite_float(row.get("open_futures_ask"))
    bid = finite_float(row.get("open_futures_bid"))
    atr_pct = finite_float(row.get("atr14_pct"))
    if ask is None or bid is None or atr_pct is None or not 0 < bid <= ask or atr_pct <= 0:
        return None
    half_spread_bps = (ask - bid) / (ask + bid) * 10_000
    return finite_float(100 * atr_pct / (25 + half_spread_bps))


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
                "volume_acceleration": finite_float(row.get("volume_acceleration")),
                "atr_compression": finite_float(row.get("atr_compression")),
                "breakout_quality": finite_float(row.get("breakout_quality")),
                "cost_efficiency": cost_efficiency(row),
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
    """Fetch available closed 5m bars, sharing immutable transport rows.

    Preserve the public API's inclusive open-time end and floor-aligned start.
    The transport cache uses an exclusive aligned end, capped at server time;
    missing cells remain absent and must be checked by each outcome consumer.
    """
    start = max(0, start_ms // FIVE_MINUTE_MS * FIVE_MINUTE_MS)
    end = min((end_ms // FIVE_MINUTE_MS + 1) * FIVE_MINUTE_MS,
              server_ms // FIVE_MINUTE_MS * FIVE_MINUTE_MS)
    if end <= start:
        return []
    return normalize_futures_klines(
        fetch_closed_klines(symbol, interval="5m", start_ms=start, end_ms=end,
                            fetch=fetch_json, make_url=futures_url,
                            now_ms=server_ms),
        server_ms,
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


def _missing_forward_horizons(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    """Select absent labels before I/O, including backlog older than nine days."""
    horizons = " UNION ALL ".join("SELECT ?, ?" for _ in HORIZONS)
    rows = connection.execute(
        f"""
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
            FROM signals AS s JOIN signal_runs AS r ON r.run_id = s.run_id
            WHERE s.strength_rank <= 50 AND r.run_type = 'scheduled'
              AND s.open_quote_time_utc IS NOT NULL
              AND s.simulated_entry_price IS NOT NULL
        ), horizons(horizon, horizon_bars) AS ({horizons})
        SELECT e.*, h.horizon, h.horizon_bars
        FROM eligible e CROSS JOIN horizons h
        WHERE e.duplicate_rank = 1 AND NOT EXISTS (
            SELECT 1 FROM signal_outcomes o
            WHERE o.run_id=e.run_id AND o.symbol=e.symbol AND o.horizon=h.horizon)
        ORDER BY e.signal_bar_close_utc, e.run_id, e.symbol, h.horizon_bars
        """,
        tuple(value for pair in HORIZONS.items() for value in pair),
    ).fetchall()
    result = []
    for row in rows:
        job = dict(row)
        entry_ms = int(parse_utc(str(job["open_quote_time_utc"])).timestamp() * 1000)
        job["entry_ms"] = entry_ms
        job["start_ms"] = entry_ms // FIVE_MINUTE_MS * FIVE_MINUTE_MS
        job["mature_at_ms"] = job["start_ms"] + int(job["horizon_bars"]) * FIVE_MINUTE_MS
        result.append(job)
    return result


def _job_key(job: dict[str, Any]) -> tuple[str, str, str]:
    return str(job["run_id"]), str(job["symbol"]), str(job["horizon"])


def _coalesce_outcome_ranges(jobs: list[dict[str, Any]]) -> list[tuple[int, int]]:
    """Union needed paths, retaining separate gaps and bounded seven-day chunks."""
    merged: list[list[int]] = []
    for start, end in sorted((job["start_ms"], job["mature_at_ms"]) for job in jobs):
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    max_span = max(HORIZONS.values()) * FIVE_MINUTE_MS
    return [(start, min(start + max_span, end))
            for left, end in merged for start in range(left, end, max_span)]


def _covered_interval(ranges: list[tuple[int, int]], start: int, end: int) -> bool:
    cursor = start
    for left, right in sorted(ranges):
        if left > cursor:
            return False
        cursor = max(cursor, right)
        if cursor >= end:
            return True
    return cursor >= end


def _insert_forward_outcome(connection: sqlite3.Connection, job: dict[str, Any],
                            outcome: dict[str, Any]) -> int:
    """A completed label is immutable; queue bookkeeping is transactional."""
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
            (*_job_key(job), int(job["horizon_bars"]),
             outcome["entry_time_utc"], outcome["exit_time_utc"],
             outcome["entry_price"], outcome["exit_price"], outcome["gross_return_pct"],
             outcome["mfe_pct"], outcome["mae_pct"], outcome["funding_cost_pct"],
             outcome["fee_bps"], outcome["slippage_bps"], outcome["net_return_pct"],
             "captured_ask1+top5_depth_or_rank_fallback+actual_funding+configured_taker_fee",
             str(job["generated_utc"]), str(job["open_quote_time_utc"]),
             finite_float(job["open_futures_ask"]), outcome["entry_slippage_bps"],
             outcome["exit_slippage_bps"], str(job["execution_model_version"] or "unknown"),
             utc_now()),
        )
        connection.execute("DELETE FROM research_outcome_jobs WHERE run_id=? AND symbol=? AND horizon=?",
                           _job_key(job))
        return max(0, cursor.rowcount)


def update_forward_outcomes(
    connection: sqlite3.Connection,
    *,
    fee_bps: float = DEFAULT_ROUND_TRIP_FEE_BPS,
    default_slippage_bps: float = DEFAULT_ROUND_TRIP_SLIPPAGE_BPS,
    now: datetime | None = None,
    as_of: datetime | None = None,
    max_symbols: int = DEFAULT_OUTCOME_MAX_SYMBOLS,
    max_ranges: int = DEFAULT_OUTCOME_MAX_RANGES,
    max_jobs: int = DEFAULT_OUTCOME_MAX_JOBS,
) -> dict[str, Any]:
    """Resolve absent mature labels with a persistent, fair, bounded work queue.

    ``as_of`` freezes maturity for one pipeline job; ``now`` remains its retry
    clock. Captured Ask1 fills and stored impact assumptions are unchanged.
    Missing bars/funding never become a zero return or a completed label.
    ``default_slippage_bps`` remains a legacy CLI compatibility argument.
    """
    if min(max_symbols, max_ranges, max_jobs) <= 0:
        raise ValueError("outcome work bounds must be positive")
    now = now or datetime.now(timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    as_of_ms = min(now_ms, int((as_of or now).timestamp() * 1000))
    pending = _missing_forward_horizons(connection)
    with connection:
        connection.executemany(
            "INSERT OR IGNORE INTO research_outcome_jobs(run_id,symbol,horizon,mature_at_ms) VALUES(?,?,?,?)",
            [(*_job_key(job), job["mature_at_ms"]) for job in pending])
        connection.execute("""DELETE FROM research_outcome_jobs WHERE EXISTS (
            SELECT 1 FROM signal_outcomes o WHERE o.run_id=research_outcome_jobs.run_id
            AND o.symbol=research_outcome_jobs.symbol AND o.horizon=research_outcome_jobs.horizon)""")
    queue = {_job_key(dict(row)): dict(row)
             for row in connection.execute("SELECT * FROM research_outcome_jobs")}
    for job in pending:
        job.update(queue[_job_key(job)])
    completed: set[tuple[str, str, str]] = set()
    attempted: set[tuple[str, str, str]] = set()
    errors: dict[str, str] = {}
    inserted = funding_inserted = range_attempts = 0
    market_symbols: set[str] = set()

    def summary() -> dict[str, Any]:
        remaining = [job for job in pending if _job_key(job) not in completed]
        mature = [job for job in remaining if job["mature_at_ms"] <= as_of_ms]
        # Unattempted due work can resume on the next scheduler minute. Persisted
        # transport cooldowns/backoff survive restart and take precedence.
        retry_ms = min((max(now_ms + 60_000, int(job["next_retry_ms"]))
                        for job in mature), default=None)
        return {
            "outcomes_inserted": inserted, "funding_rows_inserted": funding_inserted,
            "errors": errors, "coverage_complete": not mature,
            "coverage_as_of_utc": utc_from_ms(as_of_ms),
            "pending_mature_jobs": len(mature),
            "pending_unmatured_jobs": len(remaining) - len(mature),
            "pending_due_jobs": sum(job["next_retry_ms"] <= now_ms for job in mature),
            "deferred_next_retry_utc": utc_from_ms(retry_ms) if retry_ms is not None else None,
            "deferred_next_retry_ms": retry_ms,
            "progress": {"missing_horizons_before": len(pending),
                         "mature_jobs_attempted": len(attempted),
                         "mature_jobs_completed": len(completed),
                         "symbols_attempted": len(market_symbols), "ranges_attempted": range_attempts},
            "work_bounds": {"max_symbols": max_symbols, "max_ranges": max_ranges, "max_jobs": max_jobs},
            "execution_model": "captured Ask1 plus Top-5 depth; no next-bar open",
        }

    def defer(job: dict[str, Any], reason: str, retry_at: int | None = None) -> None:
        deadline = max(now_ms + OUTCOME_RETRY_MS, retry_at or 0)
        job["next_retry_ms"] = deadline
        with connection:
            connection.execute("""UPDATE research_outcome_jobs SET next_retry_ms=?, last_error=?
                WHERE run_id=? AND symbol=? AND horizon=?""", (deadline, reason, *_job_key(job)))

    due = sorted((job for job in pending if job["mature_at_ms"] <= as_of_ms
                  and job["next_retry_ms"] <= now_ms),
                 key=lambda job: (job["last_attempt_ms"] if job["last_attempt_ms"] is not None else -1,
                                  job["mature_at_ms"], _job_key(job)))
    if not due:
        return summary()  # Includes no /time request when all mature labels exist.
    by_symbol: dict[str, list[dict[str, Any]]] = {}
    for job in due:
        symbol = str(job["symbol"])
        if symbol not in by_symbol and len(by_symbol) >= max_symbols:
            continue
        by_symbol.setdefault(symbol, []).append(job)
    selected: list[dict[str, Any]] = []
    depth = 0
    while len(selected) < max_jobs:
        layer = [jobs[depth] for jobs in by_symbol.values() if len(jobs) > depth]
        if not layer:
            break
        selected.extend(layer[:max_jobs - len(selected)])
        depth += 1
    try:
        server_ms = int(fetch_json(f"{FUTURES_BASE}/fapi/v1/time")["serverTime"])
        as_of_ms = min(as_of_ms, server_ms)
    except Exception as exc:
        errors["server_time"] = str(exc)
        retry = int(getattr(exc, "retry_at", 0) * 1000)
        for job in selected:
            defer(job, str(exc), retry)
        return summary()
    selected = [job for job in selected if job["mature_at_ms"] <= as_of_ms]
    by_symbol = {}
    for job in selected:
        by_symbol.setdefault(str(job["symbol"]), []).append(job)
    plans = {symbol: _coalesce_outcome_ranges(jobs) for symbol, jobs in by_symbol.items()}
    # Round-robin symbols before allocating a second range to one symbol.
    ranges = []
    depth = 0
    while len(ranges) < max_ranges:
        layer = [(symbol, spans[depth]) for symbol, spans in plans.items() if len(spans) > depth]
        if not layer:
            break
        ranges.extend(layer[:max_ranges - len(ranges)])
        depth += 1
    bars_by_symbol: dict[str, dict[int, dict[str, Any]]] = {}
    funding_by_symbol: dict[str, dict[tuple[str, str], dict[str, Any]]] = {}
    covered_by_symbol: dict[str, list[tuple[int, int]]] = {}
    for symbol, (start, end) in ranges:
        affected = [job for job in by_symbol[symbol]
                    if job["start_ms"] < end and job["mature_at_ms"] > start]
        with connection:
            for job in affected:
                key = _job_key(job)
                if key not in attempted:
                    connection.execute("""UPDATE research_outcome_jobs SET last_attempt_ms=?, attempts=attempts+1
                        WHERE run_id=? AND symbol=? AND horizon=?""", (now_ms, *key))
                    attempted.add(key)
        market_symbols.add(symbol)
        range_attempts += 1
        try:
            bars = fetch_futures_klines(symbol, start_ms=start, end_ms=end - 1, server_ms=server_ms)
            funding = fetch_funding_history(symbol, start_ms=start, end_ms=end - 1)
            funding_inserted += _archive_funding_rows(connection, symbol, funding, utc_now())
            bars_by_symbol.setdefault(symbol, {}).update({int(bar["open_time"]): bar for bar in bars})
            funding_by_symbol.setdefault(symbol, {}).update({
                (str(row["funding_time_utc"]), str(row.get("rate_type", "REGULAR"))): row for row in funding})
            covered_by_symbol.setdefault(symbol, []).append((start, end))
        except Exception as exc:
            errors[f"{symbol}:{start}:{end}"] = str(exc)
            retry = int(getattr(exc, "retry_at", 0) * 1000)
            for job in affected:
                defer(job, str(exc), retry)
            # These errors represent a shared host gate, not symbol-specific
            # data. Stop this invocation instead of hammering each other symbol.
            from binance_rate_limit import BinanceBudgetError, BinanceRateLimitError, RateLimitStateError
            if isinstance(exc, (BinanceBudgetError, BinanceRateLimitError, RateLimitStateError)):
                for job in selected:
                    defer(job, str(exc), retry)
                break

    for job in selected:
        if _job_key(job) not in attempted:
            continue
        symbol = str(job["symbol"])
        entry_price = finite_float(job["simulated_entry_price"])
        entry_impact = finite_float(job["entry_slippage_bps"])
        exit_impact = finite_float(job["exit_slippage_bps"])
        if entry_price is None or entry_price <= 0 or entry_impact is None or exit_impact is None:
            reason = "captured execution model is incomplete"
        elif not _covered_interval(covered_by_symbol.get(symbol, []), job["entry_ms"], job["mature_at_ms"]):
            reason = "market range incomplete or deferred"
        else:
            bar_map = bars_by_symbol.get(symbol, {})
            expected = list(range(job["start_ms"], job["mature_at_ms"], FIVE_MINUTE_MS))
            valid = all(at in bar_map and int(bar_map[at]["close_time"]) == at + FIVE_MINUTE_MS - 1
                        and all(finite_float(bar_map[at].get(field)) is not None
                                and float(bar_map[at][field]) > 0 for field in ("open", "high", "low", "close"))
                        for at in expected)
            if valid:
                outcome = calculate_outcome([bar_map[at] for at in expected],
                    list(funding_by_symbol.get(symbol, {}).values()),
                    horizon_bars=int(job["horizon_bars"]), fee_bps=fee_bps,
                    entry_price=entry_price, entry_time_ms=job["entry_ms"],
                    entry_slippage_bps=entry_impact, exit_slippage_bps=exit_impact)
                if outcome is not None:
                    inserted += _insert_forward_outcome(connection, job, outcome)
                    completed.add(_job_key(job))
                    continue
            reason = "missing or invalid closed 5m bars for exact horizon"
        # Retain a more specific transport error/deadline if one already exists.
        key = ":".join(_job_key(job))
        errors.setdefault(key, reason)
        defer(job, reason, int(job["next_retry_ms"]))
    return summary()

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
    parser.add_argument("--outcomes-only", action="store_true",
                        help="Resume outcome collection without re-ingesting an archive.")
    parser.add_argument("--source-run-id", help="Existing research run for --outcomes-only lineage.")
    parser.add_argument("--outcomes-cutoff-utc", help="Freeze maturity coverage for this pipeline job.")
    parser.add_argument("--outcomes-max-symbols", type=int, default=DEFAULT_OUTCOME_MAX_SYMBOLS)
    parser.add_argument("--outcomes-max-ranges", type=int, default=DEFAULT_OUTCOME_MAX_RANGES)
    parser.add_argument("--outcomes-max-jobs", type=int, default=DEFAULT_OUTCOME_MAX_JOBS)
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
    if not args.outcomes_only and not args.ranking.exists():
        raise SystemExit(f"ranking not found: {args.ranking}")
    if not args.outcomes_only and not args.enrichment.exists():
        raise SystemExit(f"enrichment not found: {args.enrichment}")
    if args.outcomes_only and (not args.source_run_id or args.skip_outcomes):
        raise SystemExit("--outcomes-only requires --source-run-id and cannot skip outcomes")
    if min(args.outcomes_max_symbols, args.outcomes_max_ranges, args.outcomes_max_jobs) <= 0:
        raise SystemExit("outcome work bounds must be positive")
    if args.round_trip_fee_bps < 0 or args.default_round_trip_slippage_bps < 0:
        raise SystemExit("cost assumptions must be non-negative")
    if args.min_outcomes_per_horizon <= 0:
        raise SystemExit("--min-outcomes-per-horizon must be positive")

    ranking_payload = {} if args.outcomes_only else json.loads(args.ranking.read_text(encoding="utf-8"))
    enrichment_payload = {} if args.outcomes_only else json.loads(args.enrichment.read_text(encoding="utf-8"))
    history_payload = (
        json.loads(args.history.read_text(encoding="utf-8"))
        if args.history is not None and not args.outcomes_only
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
        if args.outcomes_only:
            source = connection.execute("SELECT * FROM signal_runs WHERE run_id=?",
                                        (args.source_run_id,)).fetchone()
            if source is None:
                raise SystemExit("--source-run-id is not present in the research ledger")
            record = {"run_id": args.source_run_id, "ingestion": "already_recorded"}
            ranking_payload = {"metadata": {"versions": {
                "strategy_version": source["strategy_version"],
                "strategy_config_hash": source["strategy_config_hash"]}}}
        else:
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
                as_of=parse_utc(args.outcomes_cutoff_utc) if args.outcomes_cutoff_utc else None,
                max_symbols=args.outcomes_max_symbols,
                max_ranges=args.outcomes_max_ranges,
                max_jobs=args.outcomes_max_jobs,
            )
        )
        shadow_rows_updated = sync_shadow_forward_returns(connection)
        status = {
            "status": ("deferred" if outcomes.get("coverage_complete") is False else
                       "success" if not outcomes["errors"] else "success_with_warnings"),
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
