#!/usr/bin/env python3
"""Run, validate, publish, and deliver one complete 4H Binance report."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from healthcheck import PingState, ping_healthcheck
from pending_execution import PENDING_STATE_FILE
from scheduler_recovery import PipelineRateLimited
from pipeline_utils import (
    DATA_SCHEMA_VERSION,
    PipelineBusyError,
    atomic_write_bytes,
    atomic_write_json,
    exclusive_lock,
    parse_utc,
)


PROJECT_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT_DIR = PROJECT_DIR / "data"
DEFAULT_CONFIG = PROJECT_DIR / ".telegram_config.json"

PUBLISHED_FILES = (
    "binance_open_book_snapshot.json",
    "binance_universe.csv",
    "binance_universe.json",
    "binance_watchlist.txt",
    "tradingview_binance_spot.txt",
    "tradingview_binance_perpetual.txt",
    "binance_strength_ranking.csv",
    "binance_strength_ranking.json",
    "tradingview_strength_top10.txt",
    "tradingview_strength_top20.txt",
    "tradingview_strength_top50.txt",
    "tradingview_strength_long_candidates.txt",
    "binance_quality_long_picks.csv",
    "binance_quality_long_picks.json",
    "tradingview_quality_long_picks.txt",
    "binance_pre_breakout_watchlist.csv",
    "binance_pre_breakout_watchlist.json",
    "tradingview_pre_breakout_top5.txt",
    PENDING_STATE_FILE,
    "binance_derivatives_top50.csv",
    "binance_derivatives_top50.json",
)

DERIVATIVE_HISTORY_FILE = "binance_derivatives_history.json"
CURRENT_COMMIT_FILE = "data_commit.json"

UNIVERSE_NUMERIC_FIELDS = {
    "joint_history_days",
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
}

RANKING_NUMERIC_FIELDS = {
    "volume_acceleration",
    "atr_compression",
    "breakout_quality",
    "strength_rank",
    "strength_percentile",
    "strength_score",
    "strength_tiebreak_score",
    "alpha_z",
    "trend_z",
    "volume_confirmation_z",
    "shadow_cvd_score",
    "alpha_raw_pct",
    "trend_raw_pct",
    "volume_confirmation_raw",
    "shadow_cvd_raw",
    "net_cvd_24h_base",
    "taker_buy_base_volume_24h",
    "taker_ratio_24h",
    "beta_to_btc",
    "max_peer_correlation",
    "return_24h_pct",
    "return_3d_pct",
    "return_7d_pct",
    "return_30d_pct",
    "close",
    "ema20",
    "ema50",
    "daily_close",
    "daily_ema20",
    "daily_ema50",
    "spot_volume_ratio",
    "breakout_pct",
    "breakout_volume_ratio",
    "pullback_from_recent_high_pct",
    "pullback_volume_ratio",
    "atr14",
    "atr14_pct",
    "prior_high_20",
    "vcp_contraction_ratio",
    "volume_dryup_ratio",
    "ma_spread_pct",
    "pivot_distance_atr",
    "support_20",
    "regime_multiplier",
    "spot_quote_volume_24h_usdt",
    "futures_quote_volume_24h_usdt",
    "futures_spread_bps",
    "mark_index_premium_bps",
    "last_funding_rate_bps",
    "funding_interval_hours",
    "funding_24h_cost_bps",
    "futures_tick_size",
    "futures_step_size",
    "crowding_multiplier",
    "oi_multiplier",
    "oi_stop_distance_multiplier",
    "price_change_4h_pct",
    "price_change_24h_pct",
    "oi_change_4h_pct",
    "oi_change_24h_pct",
    "open_spot_bid",
    "open_spot_ask",
    "open_futures_bid",
    "open_futures_ask",
    "simulated_entry_price",
    "entry_slippage_bps",
    "exit_slippage_bps",
    "final_risk_multiplier",
    "entry_zone_low",
    "entry_zone_high",
    "initial_stop",
    "trend_invalidation",
    "stop_distance_pct",
    "stop_distance_multiplier",
    "reference_risk_budget_usdt",
    "effective_risk_budget_usdt",
    "assumed_leverage",
    "maintenance_margin_rate",
    "taker_fee_rate",
    "estimated_liquidation_price",
    "stop_to_liquidation_buffer_pct",
    "minimum_liquidation_buffer_pct",
    "risk_budget_usdt",
    "pre_portfolio_notional_usdt",
    "recommended_notional_usdt",
    "recommended_quantity",
    "portfolio_adjustment_multiplier",
    "estimated_loss_at_stop_usdt",
    "quality_long_rank",
}


class PipelineError(RuntimeError):
    pass


def validate_numeric_fields(
    rows: list[dict[str, Any]], fields: set[str], *, label: str
) -> None:
    invalid: list[str] = []
    for row in rows:
        for field in fields:
            value = row.get(field)
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                invalid.append(f"{row.get('symbol', '?')}.{field}={value!r}")
                if len(invalid) >= 8:
                    break
        if len(invalid) >= 8:
            break
    if invalid:
        raise PipelineError(
            f"{label} contains non-numeric JSON values in numeric fields: "
            + ", ".join(invalid)
        )


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def archive_outputs(
    staging_dir: Path,
    output_dir: Path,
    *,
    metadata: dict[str, Any],
    extra_files: dict[str, Path] | None = None,
) -> Path:
    """Atomically create one read-only, never-overwritten run archive."""
    execution_id = str(metadata.get("execution_id") or "").strip()
    if not execution_id:
        raise PipelineError("ranking metadata lacks execution_id")
    signal_bar = parse_utc(str(metadata["signal_bar_close_utc"]))
    bar_key = signal_bar.strftime("%Y%m%dT%H%M%S%fZ")
    parent = (
        output_dir
        / "history"
        / signal_bar.strftime("%Y")
        / signal_bar.strftime("%m")
        / signal_bar.strftime("%d")
        / bar_key
    )
    parent.mkdir(parents=True, exist_ok=True)
    final_dir = parent / execution_id
    if final_dir.exists():
        raise PipelineError(f"immutable archive already exists: {final_dir}")
    temporary_dir = Path(tempfile.mkdtemp(prefix=".archive-", dir=parent))
    try:
        artifacts: dict[str, dict[str, Any]] = {}
        sources = {name: staging_dir / name for name in PUBLISHED_FILES}
        for name, source in (extra_files or {}).items():
            if Path(name).name != name or name in sources or name == "manifest.json":
                raise PipelineError("invalid additional archive artifact")
            sources[name] = source
        for name, source in sources.items():
            destination = temporary_dir / name
            atomic_write_bytes(destination, source.read_bytes())
            artifacts[name] = {
                "bytes": destination.stat().st_size,
                "sha256": file_sha256(destination),
            }
        manifest = {
            "execution_id": execution_id,
            "signal_bar_close_utc": metadata["signal_bar_close_utc"],
            "generated_utc": metadata["generated_utc"],
            "archived_utc": datetime.now(timezone.utc)
            .isoformat()
            .replace("+00:00", "Z"),
            "versions": metadata.get("versions", {}),
            "artifacts": artifacts,
        }
        atomic_write_json(temporary_dir / "manifest.json", manifest)
        os.replace(temporary_dir, final_dir)
        for path in final_dir.iterdir():
            path.chmod(0o444)
        final_dir.chmod(0o555)
    finally:
        if temporary_dir.exists():
            for path in temporary_dir.iterdir():
                path.unlink(missing_ok=True)
            temporary_dir.rmdir()
    return final_dir


def request_deferral_from_stderr(stderr: str) -> PipelineRateLimited | None:
    """Decode only the failing child's terminal request-error marker.

    Earlier warnings or an unrelated shared cooldown cannot relabel an ordinary
    failure. HTTP deferrals must also match a persisted shared host deadline.
    """
    lines = stderr.rstrip().splitlines()
    if not lines:
        return None
    terminal = lines[-1].strip()
    http = re.fullmatch(
        r'(?:[\w.]+: )?BINANCE_COOLDOWN_HTTP_(418|429) host=(\S+) '
        r'retry_after=([\d.]+)s retry_at=([\d.]+)', terminal)
    if http:
        from binance_rate_limit import cooldown_snapshot
        status, host, _, retry_at = http.groups()
        retry_at = float(retry_at)
        entry = cooldown_snapshot().get(host, {})
        if (entry.get('status') not in (418, 429)
                or entry.get('retry_at', 0) + 0.002 < retry_at):
            return None
        return PipelineRateLimited(host, entry['status'], entry['retry_at'])
    budget = re.fullmatch(
        r'(?:[\w.]+: )?BINANCE_BUDGET_WAIT host=(\S+) reason=(\S+) '
        r'retry_after=([\d.]+)s retry_at=([\d.]+)', terminal)
    if budget:
        host, reason, _, retry_at = budget.groups()
        if reason not in {'weight_1m', 'raw_1m', 'funding_5m',
                          'statistics_5m', 'concurrency'}:
            return None
        return PipelineRateLimited(host, 0, float(retry_at), reason='local_budget')
    return None


def run_command(command: list[str]) -> str:
    result = subprocess.run(
        command,
        cwd=PROJECT_DIR,
        capture_output=True,
        text=True,
    )
    if result.stdout:
        print(result.stdout, end="")
    if result.stderr:
        print(result.stderr, end="", file=sys.stderr)
    if result.returncode != 0:
        deferred = request_deferral_from_stderr(result.stderr or '')
        if deferred is not None:
            raise deferred
        raise PipelineError(
            f"command failed ({result.returncode}): {' '.join(command[:2])}"
        )
    return result.stdout


def validate_derivative_coverage(
    complete: int, requested: int, minimum_ratio: float
) -> float:
    coverage = complete / requested if requested else 0.0
    if requested <= 0 or coverage < minimum_ratio:
        raise PipelineError(
            f"derivative enrichment coverage {complete}/{requested} "
            f"({coverage:.2%}) is below {minimum_ratio:.0%}"
        )
    return coverage


def valid_initial_pending_candidate(row: dict[str, Any], *, expected_strategy_version: str | None = None) -> bool:
    """Accept fresh plans or an audited, bounded v3 child; never publish READY."""
    if row.get("execution_ready") is True or int(row.get("strength_rank") or 999999) > 50:
        return False
    plan = row.get("timing_plan") or {}
    from plan_rollover import validate_rollover_candidate
    from strategy_policy import validate_plan_policy
    try:
        validate_plan_policy(row, expected_strategy_version=expected_strategy_version)
        if not validate_rollover_candidate(row):
            return False
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
        return False
    if plan.get("timing_version") in {"timing-v2", "timing-v3"}:
        mode = plan.get("entry_mode")
        if mode == "OBSERVE":
            return row.get("status") == "OBSERVING" and row.get("entry_status") == "observation_only"
        return (mode in {"PULLBACK", "BREAKOUT"}
                and plan.get("prepared_" + mode.lower()) is True
                and row.get("status") == "PENDING"
                and row.get("entry_status") == "waiting_timing_trigger")
    return row.get("status") == "PENDING" and row.get("entry_status") in {
        "waiting_pullback", "waiting_15m_confirmation", "waiting_entry_zone",
    }


def validate_pipeline_outputs(
    output_dir: Path, *, min_derivative_coverage: float = 0.90
) -> dict[str, Any]:
    missing = [name for name in PUBLISHED_FILES if not (output_dir / name).exists()]
    if missing:
        raise PipelineError(f"staged output files missing: {', '.join(missing)}")

    universe_payload = json.loads(
        (output_dir / "binance_universe.json").read_text(encoding="utf-8")
    )
    universe_metadata = universe_payload.get("metadata", {})
    universe_rows = universe_payload.get("symbols", [])
    validate_numeric_fields(
        universe_rows, UNIVERSE_NUMERIC_FIELDS, label="universe JSON"
    )

    ranking_payload = json.loads(
        (output_dir / "binance_strength_ranking.json").read_text(encoding="utf-8")
    )
    metadata = ranking_payload["metadata"]
    rows = ranking_payload["ranking"]
    execution_id = str(metadata.get("execution_id") or "")
    versions = metadata.get("versions", {})
    if not execution_id or execution_id != str(universe_metadata.get("execution_id") or ""):
        raise PipelineError("universe and ranking execution ids are missing or misaligned")
    required_versions = {
        "data_schema_version",
        "strategy_version",
        "code_version",
        "strategy_config_hash",
    }
    if not required_versions.issubset(versions):
        raise PipelineError("ranking version metadata is incomplete")
    if int(versions["data_schema_version"]) != DATA_SCHEMA_VERSION:
        raise PipelineError("ranking data schema version is unsupported")
    open_snapshot = json.loads(
        (output_dir / "binance_open_book_snapshot.json").read_text(encoding="utf-8")
    )
    if open_snapshot.get("metadata", {}).get("execution_id") != execution_id:
        raise PipelineError("opening book snapshot execution id is misaligned")
    validate_numeric_fields(rows, RANKING_NUMERIC_FIELDS, label="ranking JSON")
    requested = int(metadata.get("requested_symbols") or 0)
    ranked = int(metadata.get("ranked_symbols") or 0)
    coverage = ranked / requested if requested else 0.0
    if ranked != len(rows) or len(rows) < 50 or coverage < 0.98:
        raise PipelineError(
            f"invalid ranking coverage: rows={len(rows)}, ranked={ranked}, "
            f"requested={requested}, coverage={coverage:.2%}"
        )
    expected_ranks = list(range(1, len(rows) + 1))
    if [int(row["strength_rank"]) for row in rows] != expected_ranks:
        raise PipelineError("strength_rank is not continuous")
    signal_times = {row.get("signal_bar_close_utc") for row in rows}
    if signal_times != {metadata.get("signal_bar_close_utc")}:
        raise PipelineError("signal_bar_close_utc is not aligned across the ranking")
    if any(not row.get("correlation_cluster") for row in rows[:50]):
        raise PipelineError("Top 50 correlation clusters are incomplete")

    generated = parse_utc(str(metadata["generated_utc"]))
    universe_snapshot = parse_utc(str(metadata["source_universe_snapshot_utc"]))
    if not 0 <= (generated - universe_snapshot).total_seconds() <= 20 * 60:
        raise PipelineError("universe snapshot and ranking generation are not from one fresh run")

    required_contract_fields = (
        "spot_quote_volume_24h_usdt",
        "futures_quote_volume_24h_usdt",
        "futures_spread_bps",
        "mark_index_premium_bps",
        "last_funding_rate_bps",
        "funding_interval_hours",
        "adl_risk",
    )
    incomplete = [
        row["symbol"]
        for row in rows[:50]
        if any(row.get(field, "") in (None, "") for field in required_contract_fields)
    ]
    if incomplete:
        raise PipelineError(f"Top 50 contract snapshot incomplete: {', '.join(incomplete[:8])}")

    quality_payload = json.loads(
        (output_dir / "binance_quality_long_picks.json").read_text(encoding="utf-8")
    )
    quality_picks = quality_payload.get("picks", [])
    if len(quality_picks) != int(metadata.get("quality_long_pick_count") or 0):
        raise PipelineError("quality-pick count does not match ranking metadata")
    if any(int(row["strength_rank"]) > 50 for row in quality_picks):
        raise PipelineError("a quality pick falls outside the Top 50")

    pre_breakout_payload = json.loads(
        (output_dir / "binance_pre_breakout_watchlist.json").read_text(encoding="utf-8")
    )
    pre_breakout_metadata = pre_breakout_payload.get("metadata", {})
    pre_breakout_rows = pre_breakout_payload.get("watchlist", [])
    if pre_breakout_metadata.get("execution_id") != execution_id:
        raise PipelineError("pre-breakout watchlist execution id is misaligned")
    if pre_breakout_metadata.get("signal_bar_close_utc") != metadata.get(
        "signal_bar_close_utc"
    ):
        raise PipelineError("pre-breakout watchlist signal bar is misaligned")
    if int(pre_breakout_metadata.get("selected_count") or 0) != len(pre_breakout_rows):
        raise PipelineError("pre-breakout selected count is inconsistent")
    if len(pre_breakout_rows) > 5:
        raise PipelineError("pre-breakout watchlist exceeds Top 5")
    validate_numeric_fields(
        pre_breakout_rows,
        {
            "pre_breakout_rank",
            "strength_rank",
            "pre_breakout_score",
            "vcp_score",
            "volume_dryup_score",
            "ma_squeeze_score",
            "relative_strength_score",
            "pivot_proximity_score",
            "vcp_contraction_ratio",
            "volume_dryup_ratio",
            "ma_spread_pct",
            "pivot_distance_atr",
            "close",
            "prior_high_20",
            "atr14",
            "ema20",
            "ema50",
            "support_20",
            "entry_trigger",
            "entry_zone_low",
            "entry_zone_high",
            "initial_stop",
            "trend_invalidation",
            "risk_distance_pct",
            "two_r_reference",
            "strength_score",
            "alpha_raw_pct",
            "return_24h_pct",
            "atr14_pct",
            "crowding_multiplier",
        },
        label="pre-breakout JSON",
    )
    if [int(row.get("pre_breakout_rank") or 0) for row in pre_breakout_rows] != list(
        range(1, len(pre_breakout_rows) + 1)
    ):
        raise PipelineError("pre-breakout ranks are not continuous")
    invalid_pre_breakout = [
        str(row.get("symbol"))
        for row in pre_breakout_rows
        if int(row.get("strength_rank") or 999999) > 50
        or row.get("status") not in {"WATCH", "TRIGGERED_4H"}
        or not str(row.get("entry_trigger") or "").strip()
        or not str(row.get("initial_stop") or "").strip()
    ]
    if invalid_pre_breakout:
        raise PipelineError(
            "pre-breakout watchlist contains invalid rows: "
            + ", ".join(invalid_pre_breakout[:8])
        )
    required_execution_fields = (
        "execution_state",
        "crowding_multiplier",
        "final_risk_multiplier",
        "entry_zone_low",
        "entry_zone_high",
        "initial_stop",
        "trend_invalidation",
        "stop_distance_pct",
        "risk_budget_usdt",
        "pre_portfolio_notional_usdt",
        "recommended_notional_usdt",
        "recommended_quantity",
        "portfolio_adjustment_multiplier",
        "estimated_loss_at_stop_usdt",
        "simulated_entry_price",
        "entry_slippage_bps",
        "entry_status",
        "quote_depth_valid",
        "execution_quote_time_utc",
        "entry_slippage_source",
        "execution_model_version",
        "assumed_leverage",
        "maintenance_margin_rate",
        "taker_fee_rate",
        "estimated_liquidation_price",
        "stop_to_liquidation_buffer_pct",
        "liquidation_safe",
        "liquidation_model",
        "oi_quadrant_4h",
        "oi_quadrant_24h",
        "oi_multiplier",
    )
    invalid_quality_picks = [
        row.get("symbol")
        for row in quality_picks
        if row.get("execution_ready") is not True
        or row.get("execution_state") not in {"normal", "caution"}
        or any(row.get(field, "") in (None, "") for field in required_execution_fields)
    ]
    if invalid_quality_picks:
        raise PipelineError(
            "quality picks lack a complete second-stage execution plan: "
            + ", ".join(str(symbol) for symbol in invalid_quality_picks)
        )

    pending_payload = json.loads(
        (output_dir / PENDING_STATE_FILE).read_text(encoding="utf-8")
    )
    if int(pending_payload.get("schema_version") or 0) != 1:
        raise PipelineError("pending execution schema version is unsupported")
    if pending_payload.get("execution_id") != execution_id:
        raise PipelineError("pending execution and ranking execution ids are misaligned")
    if pending_payload.get("signal_bar_close_utc") != metadata.get("signal_bar_close_utc"):
        raise PipelineError("pending execution signal bar is misaligned")
    pending_version = (pending_payload.get('strategy_versions') or {}).get('strategy_version')
    if pending_version is not None and pending_version != versions.get('strategy_version'):
        raise PipelineError("pending execution and ranking strategy versions are misaligned")
    pending_rows = pending_payload.get("candidates", [])
    if int(pending_payload.get("candidate_count") or 0) != len(pending_rows):
        raise PipelineError("pending execution candidate count is inconsistent")
    invalid_pending = [
        str(row.get("symbol"))
        for row in pending_rows
        if not valid_initial_pending_candidate(row, expected_strategy_version=versions.get('strategy_version'))
    ]
    if invalid_pending:
        raise PipelineError(
            "pending execution contains invalid armed candidates: "
            + ", ".join(invalid_pending[:8])
        )

    portfolio = metadata.get("portfolio_risk", {})
    portfolio_cap = float(portfolio.get("portfolio_notional_cap_usdt") or 0.0)
    beta_cap = float(portfolio.get("btc_beta_notional_cap_usdt") or 0.0)
    single_weight_cap = float(portfolio.get("single_symbol_weight_cap") or 0.0)
    cluster_weight_cap = float(
        portfolio.get("correlation_cluster_weight_cap") or 0.0
    )
    if (
        portfolio_cap <= 0
        or beta_cap <= 0
        or not 0 < single_weight_cap <= 1
        or not 0 < cluster_weight_cap <= 1
    ):
        raise PipelineError("portfolio risk metadata is incomplete")
    gross_notional = sum(
        float(row["recommended_notional_usdt"]) for row in quality_picks
    )
    beta_notional = sum(
        abs(float(row["beta_to_btc"])) * float(row["recommended_notional_usdt"])
        for row in quality_picks
    )
    cluster_notionals: dict[str, float] = {}
    for row in quality_picks:
        cluster = str(row["correlation_cluster"])
        cluster_notionals[cluster] = cluster_notionals.get(cluster, 0.0) + float(
            row["recommended_notional_usdt"]
        )
        if float(row["recommended_notional_usdt"]) > portfolio_cap * single_weight_cap + 0.02:
            raise PipelineError(f"{row['symbol']} exceeds the single-symbol cap")
    if gross_notional > portfolio_cap + 0.02:
        raise PipelineError("quality picks exceed the portfolio gross-notional cap")
    if beta_notional > beta_cap + 0.10:
        raise PipelineError("quality picks exceed the BTC-beta-notional cap")
    if any(
        notional > portfolio_cap * cluster_weight_cap + 0.02
        for notional in cluster_notionals.values()
    ):
        raise PipelineError("quality picks exceed a correlation-cluster cap")
    if abs(
        gross_notional - float(portfolio.get("allocated_gross_notional_usdt") or 0.0)
    ) > 0.02:
        raise PipelineError("portfolio gross-notional metadata is inconsistent")

    with (output_dir / "binance_strength_ranking.csv").open(
        encoding="utf-8-sig", newline=""
    ) as handle:
        csv_rows = list(csv.DictReader(handle))
    if len(csv_rows) != len(rows):
        raise PipelineError("ranking CSV and JSON row counts do not match")

    enrichment_payload = json.loads(
        (output_dir / "binance_derivatives_top50.json").read_text(encoding="utf-8")
    )
    enrichment_metadata = enrichment_payload.get("metadata", {})
    enrichment_rows = enrichment_payload.get("symbols", [])
    if enrichment_metadata.get("execution_id") != execution_id:
        raise PipelineError("derivative enrichment execution id is misaligned")
    forbidden_history_fields = {
        "open_interest_history",
        "basis_history",
        "funding_history",
    }
    if any(forbidden_history_fields.intersection(row) for row in enrichment_rows):
        raise PipelineError("Top 50 derivative JSON still embeds time-series history")
    expected_top = rows[: min(50, len(rows))]
    if enrichment_metadata.get("source_signal_bar_close_utc") != metadata.get(
        "signal_bar_close_utc"
    ):
        raise PipelineError("derivative enrichment and ranking signal bars are not aligned")
    if len(enrichment_rows) != len(expected_top):
        raise PipelineError(
            f"derivative enrichment row count is invalid: {len(enrichment_rows)}"
        )
    if [row.get("symbol") for row in enrichment_rows] != [
        row.get("symbol") for row in expected_top
    ]:
        raise PipelineError("derivative enrichment symbols do not match ranked Top 50")

    history_path = output_dir / DERIVATIVE_HISTORY_FILE
    if not history_path.exists():
        raise PipelineError("separate derivative history payload is missing")
    history_payload = json.loads(history_path.read_text(encoding="utf-8"))
    history_metadata = history_payload.get("metadata", {})
    history_rows = history_payload.get("symbols", [])
    if (
        history_metadata.get("execution_id") != execution_id
        or history_metadata.get("source_signal_bar_close_utc")
        != metadata.get("signal_bar_close_utc")
    ):
        raise PipelineError("derivative history lineage is misaligned")
    if [row.get("symbol") for row in history_rows] != [
        row.get("symbol") for row in expected_top
    ]:
        raise PipelineError("derivative history symbols do not match ranked Top 50")
    complete_enrichment = sum(
        bool(row.get("data_complete")) for row in enrichment_rows
    )
    declared_complete = int(enrichment_metadata.get("complete_symbols") or 0)
    if complete_enrichment != declared_complete:
        raise PipelineError("derivative enrichment completeness metadata is inconsistent")
    derivative_coverage = validate_derivative_coverage(
        complete_enrichment,
        len(enrichment_rows),
        min_derivative_coverage,
    )
    enrichment_by_symbol = {
        str(row.get("symbol")): row for row in enrichment_rows
    }
    unsafe_quality_picks = [
        row.get("symbol")
        for row in quality_picks
        if enrichment_by_symbol.get(str(row.get("symbol")), {}).get("data_complete")
        is not True
        or enrichment_by_symbol.get(str(row.get("symbol")), {}).get("crowding_state")
        == "blocked"
    ]
    if unsafe_quality_picks:
        raise PipelineError(
            "a quality pick failed final derivative risk checks: "
            + ", ".join(str(symbol) for symbol in unsafe_quality_picks)
        )

    return {
        "execution_id": execution_id,
        "versions": versions,
        "signal_bar_close_utc": metadata["signal_bar_close_utc"],
        "generated_utc": metadata["generated_utc"],
        "regime": metadata["market_regime"]["state"],
        "regime_multiplier": metadata["market_regime"]["multiplier"],
        "ranked_symbols": ranked,
        "coverage_ratio": coverage,
        "quality_long_pick_count": len(quality_picks),
        "pre_breakout_watchlist_count": len(pre_breakout_rows),
        "pre_breakout_candidate_count": int(
            pre_breakout_metadata.get("candidate_count") or 0
        ),
        "pending_execution_count": len(pending_rows),
        "derivative_enrichment_complete": complete_enrichment,
        "derivative_enrichment_requested": len(enrichment_rows),
        "derivative_enrichment_coverage_ratio": derivative_coverage,
        "derivative_enrichment_minimum_ratio": min_derivative_coverage,
        "schedule": metadata.get("schedule", {}),
    }


def publish_outputs(
    staging_dir: Path,
    output_dir: Path,
    *,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Publish all current artifacts with rollback and a final commit marker.

    Individual files are still replaced atomically, but a reader can now rely
    on ``data_commit.json``: it is written only after every artifact has been
    verified.  Any failure restores the previous complete set, preventing a
    half-published report from becoming the next Telegram input.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    staged: dict[str, bytes] = {}
    for name in PUBLISHED_FILES:
        source = staging_dir / name
        if not source.is_file():
            raise PipelineError(f"staged output missing before publish: {name}")
        staged[name] = source.read_bytes()

    previous: dict[str, bytes | None] = {
        name: (output_dir / name).read_bytes() if (output_dir / name).exists() else None
        for name in PUBLISHED_FILES
    }
    commit_path = output_dir / CURRENT_COMMIT_FILE
    previous_commit = commit_path.read_bytes() if commit_path.exists() else None
    execution_id = str((metadata or {}).get("execution_id") or "")
    if not execution_id:
        raise PipelineError("cannot publish without an execution_id")
    artifacts = {
        name: {"bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}
        for name, payload in staged.items()
    }
    commit = {
        "status": "committed",
        "execution_id": execution_id,
        "signal_bar_close_utc": (metadata or {}).get("signal_bar_close_utc"),
        "committed_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "versions": (metadata or {}).get("versions", {}),
        "artifacts": artifacts,
    }
    try:
        for name, payload in staged.items():
            atomic_write_bytes(output_dir / name, payload)
        # Verify the bytes that readers will consume before advertising commit.
        for name, expected in artifacts.items():
            current = output_dir / name
            if not current.is_file() or file_sha256(current) != expected["sha256"]:
                raise PipelineError(f"published artifact verification failed: {name}")
        atomic_write_json(commit_path, commit)
    except Exception:
        for name, payload in previous.items():
            target = output_dir / name
            if payload is None:
                target.unlink(missing_ok=True)
            else:
                atomic_write_bytes(target, payload)
        if previous_commit is None:
            commit_path.unlink(missing_ok=True)
        else:
            atomic_write_bytes(commit_path, previous_commit)
        raise
    return commit


def read_last_success(status_path: Path) -> str | None:
    if not status_path.exists():
        return None
    try:
        return json.loads(status_path.read_text(encoding="utf-8")).get("last_success_utc")
    except (json.JSONDecodeError, OSError):
        return None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--execution-id", help="Optional UUID assigned by the invoking scheduler.")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--skip-telegram", action="store_true")
    parser.add_argument("--skip-outcomes", action="store_true")
    parser.add_argument("--skip-research", action="store_true", help="Do not enqueue post-commit research work.")
    parser.add_argument(
        "--disable-healthcheck",
        action="store_true",
        help="Do not send start/success/failure pings even when HEALTHCHECK_PING_URL is set.",
    )
    parser.add_argument("--enrichment-workers", type=int, default=4)
    parser.add_argument("--target-notional-usdt", type=float, default=10_000.0)
    parser.add_argument("--risk-budget-usdt", type=float, default=100.0)
    parser.add_argument("--portfolio-notional-cap-usdt", type=float, default=10_000.0)
    parser.add_argument("--btc-beta-notional-cap-usdt", type=float, default=10_000.0)
    parser.add_argument("--single-symbol-weight-cap", type=float, default=0.30)
    parser.add_argument("--correlation-cluster-weight-cap", type=float, default=0.50)
    parser.add_argument("--min-derivative-coverage", type=float, default=0.90)
    parser.add_argument(
        "--expected-local-time",
        help="Optional HH:MM or HH:MM:SS schedule target used only for lateness reporting.",
    )
    parser.add_argument("--lateness-warning-minutes", type=float, default=5.0)
    parser.add_argument("--min-outcomes-per-horizon", type=int, default=100)
    parser.add_argument("--round-trip-fee-bps", type=float, default=10.0)
    parser.add_argument(
        "--default-round-trip-slippage-bps", type=float, default=10.0
    )
    parser.add_argument("--assumed-leverage", type=float, default=1.0)
    parser.add_argument("--maintenance-margin-rate", type=float, default=0.005)
    parser.add_argument("--minimum-liquidation-buffer-pct", type=float, default=0.5)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and validate in staging, preview Telegram, but publish nothing.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not 1 <= args.enrichment_workers <= 8:
        raise SystemExit("--enrichment-workers must be between 1 and 8")
    if (
        args.target_notional_usdt <= 0
        or args.risk_budget_usdt <= 0
        or args.portfolio_notional_cap_usdt <= 0
        or args.btc_beta_notional_cap_usdt <= 0
    ):
        raise SystemExit("target notional, risk budget and portfolio caps must be positive")
    if not 0 < args.single_symbol_weight_cap <= 1:
        raise SystemExit("--single-symbol-weight-cap must be in (0, 1]")
    if not 0 < args.correlation_cluster_weight_cap <= 1:
        raise SystemExit("--correlation-cluster-weight-cap must be in (0, 1]")
    if not 0 < args.min_derivative_coverage <= 1:
        raise SystemExit("--min-derivative-coverage must be in (0, 1]")
    if args.lateness_warning_minutes < 0:
        raise SystemExit("--lateness-warning-minutes must be non-negative")
    if args.min_outcomes_per_horizon <= 0:
        raise SystemExit("--min-outcomes-per-horizon must be positive")
    if args.round_trip_fee_bps < 0 or args.default_round_trip_slippage_bps < 0:
        raise SystemExit("cost assumptions must be non-negative")
    if args.assumed_leverage < 1.0:
        raise SystemExit("--assumed-leverage must be >= 1")
    if args.maintenance_margin_rate < 0 or args.minimum_liquidation_buffer_pct < 0:
        raise SystemExit("margin rate and liquidation buffer must be non-negative")
    output_dir = args.output_dir.resolve()
    lock_path = output_dir / ".daily_pipeline.lock"
    status_path = output_dir / "daily_pipeline_status.json"
    started_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    supplied_execution_id = getattr(args, 'execution_id', None)
    execution_id = str(uuid.UUID(supplied_execution_id)) if supplied_execution_id else str(uuid.uuid4())
    last_success = read_last_success(status_path)
    archive_dir: Path | None = None
    data_commit: dict[str, Any] | None = None
    research_status: dict[str, Any] = {"status": "skipped"}
    healthcheck_enabled = not args.disable_healthcheck and not args.dry_run
    start_ping = (
        ping_healthcheck(PingState.START)
        if healthcheck_enabled
        else None
    )

    try:
        with exclusive_lock(lock_path):
            with tempfile.TemporaryDirectory(prefix="binance-pipeline-") as temporary:
                staging_dir = Path(temporary) / "data"
                run_command([
                    sys.executable,
                    str(PROJECT_DIR / "market_snapshot.py"),
                    "--execution-id",
                    execution_id,
                    "--started-utc",
                    started_utc,
                    "--output",
                    str(staging_dir / "binance_open_book_snapshot.json"),
                ])
                run_command([
                    sys.executable,
                    str(PROJECT_DIR / "build_binance_universe.py"),
                    "--output-dir",
                    str(staging_dir),
                    "--execution-id",
                    execution_id,
                ])
                rank_command = [
                    sys.executable,
                    str(PROJECT_DIR / "rank_binance_strength.py"),
                    "--universe",
                    str(staging_dir / "binance_universe.json"),
                    "--output-dir",
                    str(staging_dir),
                ]
                previous_ranking = output_dir / "binance_strength_ranking.json"
                if previous_ranking.exists():
                    rank_command.extend(["--previous-ranking", str(previous_ranking)])
                run_command(rank_command)
                run_command([
                    sys.executable,
                    str(PROJECT_DIR / "derivatives_enrichment.py"),
                    "--ranking",
                    str(staging_dir / "binance_strength_ranking.json"),
                    "--universe",
                    str(staging_dir / "binance_universe.json"),
                    "--open-snapshot",
                    str(staging_dir / "binance_open_book_snapshot.json"),
                    "--output-dir",
                    str(staging_dir),
                    "--workers",
                    str(args.enrichment_workers),
                    "--target-notional-usdt",
                    str(args.target_notional_usdt),
                ])
                finalize_command = [
                    sys.executable,
                    str(PROJECT_DIR / "finalize_quality_picks.py"),
                    "--ranking",
                    str(staging_dir / "binance_strength_ranking.json"),
                    "--enrichment",
                    str(staging_dir / "binance_derivatives_top50.json"),
                    "--output-dir",
                    str(staging_dir),
                    "--risk-budget-usdt",
                    str(args.risk_budget_usdt),
                    "--target-notional-usdt",
                    str(args.target_notional_usdt),
                    "--portfolio-notional-cap-usdt",
                    str(args.portfolio_notional_cap_usdt),
                    "--btc-beta-notional-cap-usdt",
                    str(args.btc_beta_notional_cap_usdt),
                    "--single-symbol-weight-cap",
                    str(args.single_symbol_weight_cap),
                    "--correlation-cluster-weight-cap",
                    str(args.correlation_cluster_weight_cap),
                    "--pipeline-started-utc",
                    started_utc,
                    "--lateness-warning-minutes",
                    str(args.lateness_warning_minutes),
                    "--assumed-leverage",
                    str(args.assumed_leverage),
                    "--maintenance-margin-rate",
                    str(args.maintenance_margin_rate),
                    "--minimum-liquidation-buffer-pct",
                    str(args.minimum_liquidation_buffer_pct),
                ]
                if args.expected_local_time:
                    finalize_command.extend(
                        ["--expected-local-time", args.expected_local_time]
                    )
                previous_pending = output_dir / PENDING_STATE_FILE
                previous_commit = output_dir / CURRENT_COMMIT_FILE
                if previous_pending.exists() and previous_commit.exists():
                    finalize_command.extend(["--previous-pending", str(previous_pending),
                                             "--previous-commit", str(previous_commit)])
                run_command(finalize_command)
                summary = validate_pipeline_outputs(
                    staging_dir,
                    min_derivative_coverage=args.min_derivative_coverage,
                )

                if args.dry_run:
                    if args.config.exists() and not args.skip_telegram:
                        run_command([
                            sys.executable,
                            str(PROJECT_DIR / "telegram_delivery.py"),
                            "--ranking",
                            str(staging_dir / "binance_strength_ranking.csv"),
                            "--metadata",
                            str(staging_dir / "binance_strength_ranking.json"),
                            "--derivatives",
                            str(staging_dir / "binance_derivatives_top50.json"),
                            "--tradingview-file",
                            str(staging_dir / "tradingview_strength_top50.txt"),
                            "--pending",
                            str(staging_dir / "pending_execution.json"),
                            "--pre-breakout",
                            str(staging_dir / "binance_pre_breakout_watchlist.json"),
                            "--pre-breakout-file",
                            str(staging_dir / "tradingview_pre_breakout_top5.txt"),
                            "--dry-run",
                        ])
                    print(f"dry-run validated: {json.dumps(summary, ensure_ascii=False)}")
                    return 0

                ranking_metadata = json.loads(
                    (staging_dir / "binance_strength_ranking.json").read_text(
                        encoding="utf-8"
                    )
                )["metadata"]
                from pipeline_postprocess import SNAPSHOT_EXTRAS, activate_job, prepare_job
                extras = {DERIVATIVE_HISTORY_FILE: staging_dir / DERIVATIVE_HISTORY_FILE}
                extras.update({name: output_dir / name for name in SNAPSHOT_EXTRAS
                               if (output_dir / name).is_file()})
                archive_dir = archive_outputs(
                    staging_dir, output_dir, metadata=ranking_metadata, extra_files=extras,
                )
                # Persist postprocess intent before advertising the new commit.
                # Recovery only activates this intent after matching data_commit.
                prepare_job(
                    output_dir, archive_dir, metadata=ranking_metadata,
                    config_path=args.config, skip_telegram=args.skip_telegram,
                    skip_research=args.skip_research, skip_outcomes=args.skip_outcomes,
                    round_trip_fee_bps=args.round_trip_fee_bps,
                    default_round_trip_slippage_bps=args.default_round_trip_slippage_bps,
                    min_outcomes_per_horizon=args.min_outcomes_per_horizon,
                    pipeline_summary=summary, started_utc=started_utc,
                )
                data_commit = publish_outputs(staging_dir, output_dir, metadata=ranking_metadata)
                activate_job(output_dir, execution_id, data_commit, publication_lock_held=True)

            completed_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            atomic_write_json(status_path, {
                "status": "success", "success_scope": "data_commit",
                "started_utc": started_utc, "completed_utc": completed_utc,
                "last_success_utc": completed_utc, "data_commit": data_commit,
                "data_commit_status": "committed",
                "telegram": "skipped" if args.skip_telegram or not args.config.exists() else "pending",
                "telegram_error": None,
                "research": {"status": "skipped" if args.skip_research else "pending"},
                "healthcheck": {"status": "pending" if healthcheck_enabled else "disabled",
                                "enabled": healthcheck_enabled,
                                "scope": "data_commit", "start_delivered": bool(start_ping and start_ping.delivered)},
                "archive_dir": str(archive_dir), **summary,
            })
        # The market-data lock is released before any post-commit network work.
        # A notification failure is durable pending work, never a failed scan.
        if not args.skip_research:
            from top50_forward_studies import launch_studies
            launch_studies(output_dir, 'published_4h')
        from pipeline_postprocess import recover_postprocess
        recover_postprocess(output_dir, phase="telegram", execution_id=execution_id)
        success_ping = ping_healthcheck(PingState.SUCCESS) if healthcheck_enabled else None
        try:
            with exclusive_lock(lock_path):
                current_status = json.loads(status_path.read_text())
                if current_status.get("execution_id") == execution_id:
                    current_status["healthcheck"] = {
                        "status": ("disabled" if not healthcheck_enabled else
                                   "not_configured" if not success_ping or not success_ping.attempted else
                                   "success" if success_ping.delivered else "failed"),
                        "enabled": healthcheck_enabled, "scope": "data_commit",
                        "start_delivered": bool(start_ping and start_ping.delivered),
                        "success_delivered": bool(success_ping and success_ping.delivered),
                        "success_error": success_ping.error if success_ping else None,
                    }
                    atomic_write_json(status_path, current_status)
        except PipelineBusyError:
            pass
        print(f"pipeline committed: {json.dumps(summary, ensure_ascii=False)}")
        return 0
    except PipelineBusyError as exc:
        if healthcheck_enabled:
            ping_healthcheck(PingState.FAILURE)
        print(f"pipeline skipped: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        if data_commit is not None:
            # Postprocess intent was saved before publication. Recovery can
            # activate it from the commit even if this process dies immediately
            # after publication. Preserve scan success and avoid duplicate scans.
            print(f"pipeline committed; postprocess recovery needed: {type(exc).__name__}", file=sys.stderr)
            return 0
        failed_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        # A dry run promises not to publish or mutate production state.  Its
        # failure is returned to the caller but must not overwrite the latest
        # successful scheduled-run status used by monitoring and Telegram.
        if not args.dry_run:
            atomic_write_json(status_path, {
                "status": "failed",
                "execution_id": execution_id,
                "data_commit_status": "not_committed",
                "started_utc": started_utc,
                "failed_utc": failed_utc,
                "last_success_utc": last_success,
                "error": str(exc),
                "retry_error": exc.retry_error() if isinstance(exc, PipelineRateLimited) else None,
                "expected_local_time": args.expected_local_time,
            })
        if healthcheck_enabled:
            ping_healthcheck(PingState.FAILURE)
        print(f"pipeline failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
