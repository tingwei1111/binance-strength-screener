#!/usr/bin/env python3
"""Run, validate, publish, and deliver one complete daily Binance report."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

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
    "binance_derivatives_top50.csv",
    "binance_derivatives_top50.json",
)

DERIVATIVE_HISTORY_FILE = "binance_derivatives_history.json"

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
    "strength_rank",
    "strength_percentile",
    "strength_score",
    "alpha_z",
    "trend_z",
    "volume_confirmation_z",
    "alpha_raw_pct",
    "trend_raw_pct",
    "volume_confirmation_raw",
    "beta_to_btc",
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
    "final_risk_multiplier",
    "entry_zone_low",
    "entry_zone_high",
    "initial_stop",
    "trend_invalidation",
    "stop_distance_pct",
    "risk_budget_usdt",
    "recommended_notional_usdt",
    "recommended_quantity",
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
        for name in PUBLISHED_FILES:
            source = staging_dir / name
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
        "recommended_notional_usdt",
        "recommended_quantity",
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
        "derivative_enrichment_complete": complete_enrichment,
        "derivative_enrichment_requested": len(enrichment_rows),
        "derivative_enrichment_coverage_ratio": derivative_coverage,
        "derivative_enrichment_minimum_ratio": min_derivative_coverage,
        "schedule": metadata.get("schedule", {}),
    }


def publish_outputs(staging_dir: Path, output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    for name in PUBLISHED_FILES:
        atomic_write_bytes(output_dir / name, (staging_dir / name).read_bytes())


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
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--skip-telegram", action="store_true")
    parser.add_argument("--skip-outcomes", action="store_true")
    parser.add_argument("--enrichment-workers", type=int, default=4)
    parser.add_argument("--target-notional-usdt", type=float, default=10_000.0)
    parser.add_argument("--risk-budget-usdt", type=float, default=100.0)
    parser.add_argument("--min-derivative-coverage", type=float, default=0.90)
    parser.add_argument(
        "--expected-local-time",
        help="Optional HH:MM schedule target used only for lateness reporting.",
    )
    parser.add_argument("--lateness-warning-minutes", type=float, default=5.0)
    parser.add_argument("--min-outcomes-per-horizon", type=int, default=100)
    parser.add_argument("--round-trip-fee-bps", type=float, default=10.0)
    parser.add_argument(
        "--default-round-trip-slippage-bps", type=float, default=10.0
    )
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
    if args.target_notional_usdt <= 0 or args.risk_budget_usdt <= 0:
        raise SystemExit("target notional and risk budget must be positive")
    if not 0 < args.min_derivative_coverage <= 1:
        raise SystemExit("--min-derivative-coverage must be in (0, 1]")
    if args.lateness_warning_minutes < 0:
        raise SystemExit("--lateness-warning-minutes must be non-negative")
    if args.min_outcomes_per_horizon <= 0:
        raise SystemExit("--min-outcomes-per-horizon must be positive")
    if args.round_trip_fee_bps < 0 or args.default_round_trip_slippage_bps < 0:
        raise SystemExit("cost assumptions must be non-negative")
    output_dir = args.output_dir.resolve()
    lock_path = output_dir / ".daily_pipeline.lock"
    status_path = output_dir / "daily_pipeline_status.json"
    started_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    execution_id = str(uuid.uuid4())
    last_success = read_last_success(status_path)
    archive_dir: Path | None = None
    research_status: dict[str, Any] = {"status": "skipped"}

    try:
        with exclusive_lock(lock_path):
            with tempfile.TemporaryDirectory(prefix="binance-pipeline-") as temporary:
                staging_dir = Path(temporary) / "data"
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
                    "--pipeline-started-utc",
                    started_utc,
                    "--lateness-warning-minutes",
                    str(args.lateness_warning_minutes),
                ]
                if args.expected_local_time:
                    finalize_command.extend(
                        ["--expected-local-time", args.expected_local_time]
                    )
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
                            "--dry-run",
                        ])
                    print(f"dry-run validated: {json.dumps(summary, ensure_ascii=False)}")
                    return 0

                ranking_metadata = json.loads(
                    (staging_dir / "binance_strength_ranking.json").read_text(
                        encoding="utf-8"
                    )
                )["metadata"]
                archive_dir = archive_outputs(
                    staging_dir,
                    output_dir,
                    metadata=ranking_metadata,
                )
                publish_outputs(staging_dir, output_dir)

                try:
                    research_command = [
                        sys.executable,
                        str(PROJECT_DIR / "research_store.py"),
                        "--ranking",
                        str(staging_dir / "binance_strength_ranking.json"),
                        "--enrichment",
                        str(staging_dir / "binance_derivatives_top50.json"),
                        "--history",
                        str(staging_dir / DERIVATIVE_HISTORY_FILE),
                        "--ranking-source",
                        str(archive_dir / "binance_strength_ranking.json"),
                        "--database",
                        str(output_dir / "binance_research.sqlite3"),
                        "--status-file",
                        str(output_dir / "research_update_status.json"),
                        "--round-trip-fee-bps",
                        str(args.round_trip_fee_bps),
                        "--default-round-trip-slippage-bps",
                        str(args.default_round_trip_slippage_bps),
                        "--min-outcomes-per-horizon",
                        str(args.min_outcomes_per_horizon),
                    ]
                    if args.skip_outcomes:
                        research_command.append("--skip-outcomes")
                    run_command(research_command)
                    research_status = json.loads(
                        (output_dir / "research_update_status.json").read_text(
                            encoding="utf-8"
                        )
                    )
                except (PipelineError, OSError, json.JSONDecodeError) as exc:
                    # The report and immutable archive are already valid. Preserve
                    # them while surfacing the research-ledger warning in status.
                    research_status = {"status": "failed", "error": str(exc)}

            telegram_status = "skipped"
            if args.config.exists() and not args.skip_telegram:
                run_command([
                    sys.executable,
                    str(PROJECT_DIR / "telegram_delivery.py"),
                    "--config",
                    str(args.config),
                    "--ranking",
                    str(output_dir / "binance_strength_ranking.csv"),
                    "--metadata",
                    str(output_dir / "binance_strength_ranking.json"),
                    "--derivatives",
                    str(output_dir / "binance_derivatives_top50.json"),
                    "--research-status",
                    str(output_dir / "research_update_status.json"),
                    "--state-file",
                    str(output_dir / "telegram_delivery_state.json"),
                ])
                telegram_status = "delivered_or_already_complete"

            completed_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            atomic_write_json(status_path, {
                "status": "success",
                "started_utc": started_utc,
                "completed_utc": completed_utc,
                "last_success_utc": completed_utc,
                "telegram": telegram_status,
                "research": research_status,
                "archive_dir": str(archive_dir) if archive_dir else None,
                **summary,
            })
            print(f"pipeline complete: {json.dumps(summary, ensure_ascii=False)}")
            return 0
    except PipelineBusyError as exc:
        print(f"pipeline skipped: {exc}", file=sys.stderr)
        return 2
    except (PipelineError, OSError, ValueError, json.JSONDecodeError) as exc:
        failed_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        atomic_write_json(status_path, {
            "status": "failed",
            "started_utc": started_utc,
            "failed_utc": failed_utc,
            "last_success_utc": last_success,
            "error": str(exc),
        })
        print(f"pipeline failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
