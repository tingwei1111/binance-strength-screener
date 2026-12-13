#!/usr/bin/env python3
"""Small reliability helpers shared by the daily Binance pipeline."""

from __future__ import annotations

import csv
import fcntl
import hashlib
import io
import json
import os
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Sequence


DATA_SCHEMA_VERSION = 5
from strategy_policy import CURRENT_STRATEGY_VERSION

STRATEGY_VERSION = CURRENT_STRATEGY_VERSION
VERSIONED_SOURCE_FILES = (
    "strategy_policy.py",
    "strategy_core.py",
    "scripts/build_rust_core.py",
    "rust/strategy_core/Cargo.toml",
    "rust/strategy_core/Cargo.lock",
    "rust/strategy_core/build.rs",
    "rust/strategy_core/src/lib.rs",
    "rust/strategy_core/src/timing.rs",
    "rust/strategy_core/src/lifecycle.rs",
    "rust/strategy_core/src/rollover.rs",
    "rust/strategy_core/src/execution.rs",
    "plan_rollover.py",
    "liquidity_ranking.py",
    "process_control.py",
    "early_warning.py",
    "binance_rate_limit.py",
    "pipeline_postprocess.py",
    "scheduler_recovery.py",
    "monitor_recovery.py",
    "research_nav_cache.py",
    "research_nav.py",
    "research_evidence.py",
    "entry_timing.py",
    "waiting_comparison.py",
    "execution_audit.py",
    "strategy_diagnostics.py",
    "strategy_research.py",
    "research_accounting.py",
    "research_validation.py",
    "top50_walk_forward.py",
    "top50_quality_shadow.py",
    "dynamic_warmup.py",
    "dynamic_exits.py",
    "top50_dynamic_study.py",
    "research_experiment.py",
    "exit_comparison.py",
    "scripts/compare_exits.py",
    "entry_quality.py",
    "entry_research.py",
    "signal_lifecycle.py",
    "execution_model.py",
    "execution_risk.py",
    "execution_signals.py",
    "entry_timing_shadow.py",
    "entry_timing_shadow_portfolio.py",
    "entry_timing_shadow_settlement.py",
    "top50_execution_report.py",
    "top50_observability.py",
    "top50_direction.py",
    "top50_direction_archive.py",
    "top50_direction_monitor.py",
    "top50_gate_diagnostics.py",
    "top50_sizing_diagnostics.py",
    "top50_strategy_diagnostics.py",
    "top50_forward_studies.py",
    "top50_leverage_study.py",
    "top50_paired_exits.py",
    "top50_weak_study.py",
    "market_snapshot.py",
    "oi_price_analyzer.py",
    "evaluate_shadow_cvd.py",
    "factor_research.py",
    "healthcheck.py",
    "scheduler.py",
    "build_binance_universe.py",
    "rank_binance_strength.py",
    "pre_breakout.py",
    "derivatives_enrichment.py",
    "finalize_quality_picks.py",
    "research_store.py",
    "run_daily_pipeline.py",
    "telegram_delivery.py",
    "pending_execution.py",
    "margin_risk.py",
    "pipeline_utils.py",
)


class PipelineBusyError(RuntimeError):
    """Raised when another daily pipeline process already owns the run lock."""


def parse_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def canonical_sha256(payload: Any) -> str:
    """Return a stable digest for JSON-compatible configuration data."""
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def project_code_version(project_dir: Path | None = None) -> str:
    """Fingerprint the pipeline source even when the project is not committed."""
    root = project_dir or Path(__file__).resolve().parent
    digest = hashlib.sha256()
    for name in VERSIONED_SOURCE_FILES:
        path = root / name
        if not path.exists():
            continue
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()[:16]


def version_metadata(strategy_config: Any | None = None) -> dict[str, Any]:
    """Build the version block embedded in every durable JSON artifact."""
    from strategy_core import implementation_metadata
    implementation = implementation_metadata()
    return {
        "data_schema_version": DATA_SCHEMA_VERSION,
        "strategy_version": STRATEGY_VERSION,
        "code_version": project_code_version(),
        "strategy_config_hash": canonical_sha256({'strategy_config': strategy_config or {},
                                                  'implementation': implementation}),
        "implementation": implementation,
    }


def atomic_write_bytes(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_path, path)
    finally:
        temporary_path.unlink(missing_ok=True)


def atomic_write_text(path: Path, payload: str, *, encoding: str = "utf-8") -> None:
    atomic_write_bytes(path, payload.encode(encoding))


def atomic_write_json(path: Path, payload: Any) -> None:
    atomic_write_text(
        path,
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
    )


def atomic_write_csv(
    path: Path,
    fieldnames: Sequence[str],
    rows: Sequence[dict[str, Any]],
) -> None:
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
    atomic_write_text(path, buffer.getvalue(), encoding="utf-8-sig")


@contextmanager
def exclusive_lock(path: Path) -> Iterator[None]:
    """Acquire a non-blocking advisory lock for one complete pipeline run."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+", encoding="utf-8") as handle:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PipelineBusyError(f"another pipeline run holds {path}") from exc
        handle.seek(0)
        handle.truncate()
        handle.write(
            json.dumps(
                {
                    "pid": os.getpid(),
                    "acquired_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                }
            )
        )
        handle.flush()
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
