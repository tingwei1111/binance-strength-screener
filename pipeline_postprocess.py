#!/usr/bin/env python3
"""Durable post-commit notification and research work on immutable run snapshots.

This module never rebuilds rankings or replaces a published market snapshot.
Each phase has its own journal and worker lock, so slow research cannot block
notification recovery or the shared market-data lock.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from pipeline_utils import PipelineBusyError, atomic_write_json, exclusive_lock, parse_utc

PROJECT_DIR = Path(__file__).resolve().parent
TERMINAL = {"success", "skipped", "expired", "superseded", "blocked"}
RETRY_SECONDS = {"telegram": 60, "research": 300}
SNAPSHOT_EXTRAS = (
    "research_update_status.json", "research_nav_report.json",
    "waiting_comparison_report.json", "research_evidence_report.json",
    "early_warning.json",
)


class SnapshotError(ValueError):
    """A job cannot be matched to its validated immutable input."""


class DeliveryExpired(RuntimeError):
    pass


class DeliverySuperseded(RuntimeError):
    pass


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text()) if path.exists() else {}


def job_directory(directory: Path, execution_id: str) -> Path:
    if not re.fullmatch(r"[A-Za-z0-9_-]+", execution_id):
        raise SnapshotError("invalid execution id")
    return directory / "pipeline_postprocess" / execution_id


def prepare_job(directory: Path, archive: Path, *, metadata: dict[str, Any],
                config_path: Path, skip_telegram: bool = False,
                skip_research: bool = False,
                skip_outcomes: bool = False, round_trip_fee_bps: float = 10,
                default_round_trip_slippage_bps: float = 10,
                min_outcomes_per_horizon: int = 100,
                pipeline_summary: dict[str, Any] | None = None,
                started_utc: str | None = None) -> Path:
    """Write intent before publication; intent alone never authorizes workers."""
    execution_id = str(metadata["execution_id"])
    target = job_directory(directory, execution_id)
    target.mkdir(parents=True, exist_ok=True)
    path = target / "job.json"
    if path.exists():
        raise SnapshotError("postprocess job already exists")
    job = {
        "schema_version": 1, "execution_id": execution_id,
        "signal_bar_close_utc": metadata["signal_bar_close_utc"],
        "generated_utc": metadata["generated_utc"],
        "schedule": metadata.get("schedule", {}),
        "archive_dir": str(archive.resolve()), "commit_status": "awaiting_commit",
        "config_path": str(config_path.resolve()),
        "created_utc": utc_now().isoformat(),
        "started_utc": started_utc or metadata["generated_utc"],
        "pipeline_summary": pipeline_summary or {},
        "published_artifacts": {
            name: value for name, value in read_json(archive / "manifest.json").get("artifacts", {}).items()
            if name not in {*SNAPSHOT_EXTRAS, "binance_derivatives_history.json"}
        },
        "research_options": {
            "skip_outcomes": skip_outcomes, "round_trip_fee_bps": round_trip_fee_bps,
            "default_round_trip_slippage_bps": default_round_trip_slippage_bps,
            "min_outcomes_per_horizon": min_outcomes_per_horizon,
        },
    }
    verify_snapshot(directory, job)
    for phase in ("telegram", "research"):
        skipped = ((phase == "telegram" and (skip_telegram or not config_path.exists()))
                   or (phase == "research" and skip_research))
        atomic_write_json(target / (phase + ".json"), {
            "status": "skipped" if skipped else "pending", "attempts": 0,
            "error_type": None, "next_retry_utc": None,
            "skip_reason": ("requested" if skip_telegram or phase == "research" else "not_configured") if skipped else None,
        })
    # Publish job metadata last, so a worker never sees partially prepared state.
    atomic_write_json(path, job)
    return path


def verify_snapshot(directory: Path, job: dict[str, Any]) -> Path:
    archive = Path(job["archive_dir"]).resolve()
    if not archive.is_relative_to((directory / "history").resolve()):
        raise SnapshotError("archive is outside run history")
    manifest = read_json(archive / "manifest.json")
    for key in ("execution_id", "signal_bar_close_utc", "generated_utc"):
        if not job.get(key) or manifest.get(key) != job[key]:
            raise SnapshotError("archive lineage mismatch")
    artifacts = manifest.get("artifacts", {})
    required = {"binance_strength_ranking.json", "binance_strength_ranking.csv",
                "binance_derivatives_top50.json", "binance_derivatives_history.json",
                "pending_execution.json"}
    if not required.issubset(artifacts):
        raise SnapshotError("archive lacks durable postprocess inputs")
    for name, expected in artifacts.items():
        if Path(name).name != name:
            raise SnapshotError("invalid archive artifact name")
        payload = (archive / name).read_bytes()
        if len(payload) != expected["bytes"] or hashlib.sha256(payload).hexdigest() != expected["sha256"]:
            raise SnapshotError("archive artifact checksum mismatch")
    ranking = read_json(archive / "binance_strength_ranking.json").get("metadata", {})
    pending = read_json(archive / "pending_execution.json")
    history = read_json(archive / "binance_derivatives_history.json").get("metadata", {})
    derivatives = read_json(archive / "binance_derivatives_top50.json").get("metadata", {})
    for payload, bar_key in ((ranking, "signal_bar_close_utc"), (pending, "signal_bar_close_utc"),
                             (history, "source_signal_bar_close_utc"),
                             (derivatives, "source_signal_bar_close_utc")):
        if payload.get("execution_id") != job["execution_id"] or payload.get(bar_key) != job["signal_bar_close_utc"]:
            raise SnapshotError("postprocess input lineage mismatch")
    return archive


def activate_job(directory: Path, execution_id: str, commit: dict[str, Any], *,
                 publication_lock_held: bool = False) -> None:
    if not publication_lock_held:
        with exclusive_lock(directory / ".daily_pipeline.lock"):
            return activate_job(directory, execution_id, commit, publication_lock_held=True)
    path = job_directory(directory, execution_id) / "job.json"
    job = read_json(path)
    if (commit.get("status") != "committed" or commit.get("execution_id") != execution_id
            or commit.get("signal_bar_close_utc") != job.get("signal_bar_close_utc")):
        raise SnapshotError("publication does not match postprocess intent")
    verify_snapshot(directory, job)
    current = read_json(directory / "data_commit.json")
    if (current.get("execution_id") != execution_id or current.get("status") != "committed"
            or current.get("signal_bar_close_utc") != job["signal_bar_close_utc"]):
        raise SnapshotError("current publication does not match postprocess intent")
    artifacts = job["published_artifacts"]
    if set(current.get("artifacts", {})) != set(artifacts) or any(
            artifacts.get(name) != expected for name, expected in current["artifacts"].items()
            if name != "pending_execution.json"):
        raise SnapshotError("published artifacts do not match archive")
    # The watcher legitimately changes pending state and its hash after commit.
    # Validate that mutable artifact under the same lock, while retaining the
    # initial pending snapshot in the archive for deterministic notification.
    pending_bytes = (directory / "pending_execution.json").read_bytes()
    pending = json.loads(pending_bytes)
    expected = current["artifacts"].get("pending_execution.json", {})
    if (pending.get("execution_id") != execution_id
            or pending.get("signal_bar_close_utc") != job["signal_bar_close_utc"]
            or expected.get("bytes") != len(pending_bytes)
            or expected.get("sha256") != hashlib.sha256(pending_bytes).hexdigest()):
        raise SnapshotError("mutable pending state does not match committed lineage")
    job.update(commit_status="committed", data_commit=current)
    atomic_write_json(path, job)


def reconcile_current_commit(directory: Path) -> dict[str, Any] | None:
    """Repair post-publication journals locally, without sending or fetching."""
    directory = Path(directory).resolve()
    try:
        with exclusive_lock(directory / ".daily_pipeline.lock"):
            current = read_json(directory / "data_commit.json")
            execution_id = current.get("execution_id")
            if current.get("status") != "committed" or not execution_id:
                return None
            path = job_directory(directory, execution_id) / "job.json"
            if not path.exists():
                return None  # Older archives lack the durable history input.
            job = read_json(path)
            if job.get("commit_status") != "committed":
                activate_job(directory, execution_id, current, publication_lock_held=True)
            else:
                verify_snapshot(directory, job)
    except PipelineBusyError:
        return None
    refresh_pipeline_status(directory, execution_id)
    return {"execution_id": execution_id, "data_commit_status": "committed"}


def _run_command(command: list[str]) -> None:
    environment = dict(os.environ, BINANCE_REQUEST_PRIORITY='research',
                       BINANCE_REQUEST_CALLER='pipeline-research', BINANCE_BUDGET_MAX_WAIT_SECONDS='10')
    result = subprocess.run(command, cwd=PROJECT_DIR, timeout=900, env=environment)
    if result.returncode:
        raise RuntimeError("postprocess subprocess failed")


def run_research(directory: Path, job: dict[str, Any], archive: Path) -> dict[str, Any]:
    target = job_directory(directory, job["execution_id"])
    status_file = target / "research_update_status.json"
    options = job["research_options"]
    command = [sys.executable, str(PROJECT_DIR / "research_store.py"),
               "--ranking", str(archive / "binance_strength_ranking.json"),
               "--enrichment", str(archive / "binance_derivatives_top50.json"),
               "--history", str(archive / "binance_derivatives_history.json"),
               "--ranking-source", str(archive / "binance_strength_ranking.json"),
               "--database", str(directory / "binance_research.sqlite3"),
               "--status-file", str(status_file)]
    for flag in ("round_trip_fee_bps", "default_round_trip_slippage_bps", "min_outcomes_per_horizon"):
        command.extend(["--" + flag.replace("_", "-"), str(options[flag])])
    if options["skip_outcomes"]:
        command.append("--skip-outcomes")
    # Freeze this job's maturity horizon across retries. A later committed run
    # advances the cutoff; this job cannot chase newly maturing outcomes forever.
    command.extend(["--outcomes-cutoff-utc", job["generated_utc"]])
    previous = read_json(status_file)
    if not options["skip_outcomes"] and (previous.get("record") or {}).get("run_id") == job["execution_id"]:
        command.extend(["--outcomes-only", "--source-run-id", job["execution_id"]])
    _run_command(command)
    result = read_json(status_file)
    _run_command([sys.executable, str(PROJECT_DIR / "evaluate_shadow_cvd.py"),
                  "--database", str(directory / "binance_research.sqlite3"),
                  "--output", str(target / "shadow_cvd_ic_report.json"),
                  "--net-output", str(target / "net_factor_report.json")])
    return result


def research_incomplete(result: Any) -> bool:
    """A subprocess exit code establishes execution, not outcome coverage."""
    if not isinstance(result, dict):
        return False
    outcomes = result.get("outcomes") or {}
    if not isinstance(outcomes, dict):
        return True
    if outcomes.get("coverage_complete") is False:
        return True
    if outcomes.get("pending_mature_jobs", 0):
        return True
    # Legacy success_with_warnings results predate structured coverage. Keep
    # their recorded market-data failures eligible for one audited recovery.
    return bool(outcomes.get("errors")) or result.get("status") == "deferred"


def research_retry_utc(result: dict[str, Any], now: datetime) -> str:
    retry = now + timedelta(seconds=RETRY_SECONDS["research"])
    value = (result.get("outcomes") or {}).get("deferred_next_retry_utc")
    if value:
        try:
            retry = max(retry, parse_utc(value))
        except (ValueError, TypeError):
            pass
    return retry.isoformat()


def deliver_telegram(directory: Path, job: dict[str, Any], archive: Path) -> dict[str, Any]:
    from telegram_delivery import (
        TelegramClient, build_messages, build_research_summary, load_derivative_enrichment,
        load_pending_execution, load_pre_breakout, load_ranking, load_research_status,
        read_config, send_documents_idempotently, send_messages_idempotently,
    )
    target = job_directory(directory, job["execution_id"])
    payload_path = target / "telegram_payload.json"
    # The sender also checks freshness, including when a queued attempt starts
    # just before its expiry. The 30-minute guard is deliberately unchanged.
    metadata, rows = load_ranking(archive / "binance_strength_ranking.csv",
                                  archive / "binance_strength_ranking.json", 50)
    payload = read_json(payload_path)
    if not payload:
        derivative_metadata, derivatives = load_derivative_enrichment(
            archive / "binance_derivatives_top50.json", job["signal_bar_close_utc"])
        messages = build_messages(
            metadata, rows, derivative_metadata=derivative_metadata, derivatives=derivatives,
            research_status=load_research_status(archive / "research_update_status.json"),
            pending_execution=load_pending_execution(archive / "pending_execution.json"),
            pre_breakout=load_pre_breakout(archive / "binance_pre_breakout_watchlist.json", job["signal_bar_close_utc"]),
            early_warning=read_json(archive / "early_warning.json"),
        )
        research_message = build_research_summary(archive)
        if research_message:
            messages.append(research_message)
        documents = ["tradingview_strength_top50.txt"]
        extra = archive / "tradingview_pre_breakout_top5.txt"
        if extra.is_file() and extra.read_text().strip():
            documents.append(extra.name)
        payload = {"execution_id": job["execution_id"], "messages": messages,
                   "documents": documents, "created_utc": utc_now().isoformat()}
        atomic_write_json(payload_path, payload)
    if payload.get("execution_id") != job["execution_id"]:
        raise SnapshotError("notification payload lineage mismatch")
    config = read_config(Path(job["config_path"]))
    client = TelegramClient(config["bot_token"])
    class CurrentSnapshotClient:
        def check_current(self):
            if read_json(directory / "data_commit.json").get("execution_id") != job["execution_id"]:
                raise DeliverySuperseded()
            if (utc_now() - parse_utc(job["generated_utc"])).total_seconds() > 1800:
                raise DeliveryExpired()

        def send_html(self, *args, **kwargs):
            self.check_current()
            return client.send_html(*args, **kwargs)

        def send_document(self, *args, **kwargs):
            self.check_current()
            return client.send_document(*args, **kwargs)
    guarded_client = CurrentSnapshotClient()
    state_path = directory / "telegram_delivery_state.json"
    # Persist exact rendered parts before the first send; retries keep the same
    # hashes even when clock-dependent diagnostics would render differently.
    sent, skipped = send_messages_idempotently(
        guarded_client, config["chat_id"], payload["messages"], run_id=job["signal_bar_close_utc"],
        state_path=state_path)
    documents = [archive / name for name in payload["documents"]]
    attachment_sent, attachment_skipped = send_documents_idempotently(
        guarded_client, config["chat_id"], documents, run_id=job["signal_bar_close_utc"], state_path=state_path)
    return {"sent_messages": sent, "skipped_messages": skipped,
            "sent_attachments": attachment_sent, "skipped_attachments": attachment_skipped}


def refresh_pipeline_status(directory: Path, execution_id: str) -> None:
    """Merge only this run's phase state; never replace newer scan status."""
    try:
        with exclusive_lock(directory / ".daily_pipeline.lock"):
            path = directory / "daily_pipeline_status.json"
            status = read_json(path)
            target = job_directory(directory, execution_id)
            current = read_json(directory / "data_commit.json")
            if current.get("execution_id") != execution_id or current.get("status") != "committed":
                return
            if status.get("execution_id") != execution_id:
                job = read_json(target / "job.json")
                if (current.get("execution_id") != execution_id
                        or current.get("status") != "committed"
                        or job.get("commit_status") != "committed"):
                    return
                if (status.get("started_utc") and
                        parse_utc(status["started_utc"]) > parse_utc(job["started_utc"])):
                    # A newer scan can fail before publication, leaving this
                    # older commit current. Do not erase that new failure.
                    return
                # Repair the status projection after a process death between
                # publishing the commit marker and writing scan status.
                status = {
                    **job.get("pipeline_summary", {}), "execution_id": execution_id,
                    "signal_bar_close_utc": job["signal_bar_close_utc"],
                    "schedule": job.get("schedule", {}),
                    "status": "success", "success_scope": "data_commit",
                    "data_commit_status": "committed", "data_commit": current,
                    "started_utc": job["started_utc"],
                    "completed_utc": current.get("committed_utc"),
                    "last_success_utc": current.get("committed_utc"),
                    "archive_dir": job["archive_dir"],
                    "healthcheck": {"status": "unknown_after_recovery", "scope": "data_commit"},
                }
            phases = {phase: read_json(target / (phase + ".json")) for phase in ("telegram", "research")}
            status["postprocess"] = phases
            status["telegram"] = ("delivered_or_already_complete" if phases["telegram"].get("status") == "success"
                                  else phases["telegram"].get("status", "pending"))
            status["telegram_error"] = phases["telegram"].get("error_type")
            research_result = phases["research"].get("result")
            status["research"] = research_result or phases["research"]
            status["research_postprocess_status"] = phases["research"].get("status", "pending")
            if research_result:
                atomic_write_json(directory / "research_update_status.json", research_result)
                for name in ("shadow_cvd_ic_report.json", "net_factor_report.json"):
                    source = target / name
                    if source.exists():
                        atomic_write_json(directory / name, read_json(source))
            atomic_write_json(path, status)
    except PipelineBusyError:
        # The per-phase journals remain authoritative; the next recovery tick
        # can merge them after the current scan releases its publication lock.
        return


def recover_postprocess(directory: Path, *, phase: str = "all", limit: int = 1,
                        now: datetime | None = None, execution_id: str | None = None,
                        callbacks: dict[str, Callable] | None = None) -> list[dict[str, Any]]:
    directory = Path(directory).resolve()
    if phase not in {"all", "telegram", "research"} or limit < 1:
        raise ValueError("invalid phase or limit")
    now = now or utc_now()
    callbacks = callbacks or {"telegram": deliver_telegram, "research": run_research}
    reconcile_current_commit(directory)
    phases = ("telegram", "research") if phase == "all" else (phase,)
    results = []
    for name in phases:
        try:
            with exclusive_lock(directory / (".pipeline_postprocess_" + name + ".lock")):
                paths = ([job_directory(directory, execution_id) / "job.json"] if execution_id else
                         list((directory / "pipeline_postprocess").glob("*/job.json")))
                if not execution_id:
                    def priority(path):
                        item = read_json(path)
                        if name == "telegram":
                            # A backlog of obsolete reports must not consume the
                            # retry budget before the newest fresh report.
                            return (-parse_utc(item["generated_utc"]).timestamp(),)
                        state = read_json(path.with_name("research.json"))
                        # Failed work yields to unattempted work, then retries
                        # rotate by last attempt instead of starving new runs.
                        return (state.get("last_attempt_utc") or "", item["created_utc"])
                    paths.sort(key=priority)
                attempted = 0
                for path in paths:
                    if not path.exists():
                        continue
                    job = read_json(path)
                    current = read_json(directory / "data_commit.json")
                    if job.get("commit_status") != "committed":
                        if current.get("execution_id") != job.get("execution_id"):
                            continue
                        # Recover a process death after publish but before activation.
                        activate_job(directory, job["execution_id"], current)
                        job = read_json(path)
                    state_path = path.with_name(name + ".json")
                    state = read_json(state_path)
                    if (name == "research" and state.get("status") == "success"
                            and current.get("execution_id") == job["execution_id"]
                            and research_incomplete(state.get("result"))):
                        # Repair the evidenced pre-upgrade false completion for
                        # the current commit only. Preserve its result/attempts.
                        state.setdefault("completion_repair", {
                            "previous_status": "success", "noticed_utc": now.isoformat(),
                            "reason": "recorded_outcome_coverage_incomplete",
                            "previous_completed_utc": state.get("completed_utc"),
                        })
                        state.update(status="retry_pending", error_type="ResearchCoverageIncomplete",
                                     next_retry_utc=now.isoformat())
                        state.pop("completed_utc", None)
                        atomic_write_json(state_path, state)
                    refresh_pipeline_status(directory, job["execution_id"])
                    if state.get("status") in TERMINAL:
                        continue
                    if state.get("next_retry_utc") and parse_utc(state["next_retry_utc"]) > now:
                        continue
                    if attempted >= limit:
                        break
                    attempted += 1
                    state.update(status="running", attempts=int(state.get("attempts", 0)) + 1,
                                 last_attempt_utc=now.isoformat(), error_type=None,
                                 next_retry_utc=(now + timedelta(seconds=RETRY_SECONDS[name])).isoformat())
                    atomic_write_json(state_path, state)
                    try:
                        archive = verify_snapshot(directory, job)
                        if name == "telegram" and current.get("execution_id") != job["execution_id"]:
                            state.update(status="superseded", error_type="NewerCommittedRun")
                        elif name == "telegram" and (now - parse_utc(job["generated_utc"])).total_seconds() > 1800:
                            state.update(status="expired", error_type="RankingFreshnessExpired")
                        else:
                            result = callbacks[name](directory, job, archive)
                            state.update(result=result, status="success")
                            if name == "research" and research_incomplete(result):
                                has_errors = bool((result.get("outcomes") or {}).get("errors"))
                                state.update(status="retry_pending", error_type=("ResearchCoverageIncomplete"
                                             if has_errors else "ResearchWorkPending"),
                                             next_retry_utc=research_retry_utc(result, now))
                                state.pop("completed_utc", None)
                    except DeliveryExpired:
                        state.update(status="expired", error_type="RankingFreshnessExpired")
                    except DeliverySuperseded:
                        state.update(status="superseded", error_type="NewerCommittedRun")
                    except (SnapshotError, FileNotFoundError, json.JSONDecodeError) as exc:
                        state.update(status="blocked", error_type=type(exc).__name__)
                    except Exception as exc:
                        # Never persist exception text: it can contain secrets or URLs.
                        state.update(status="retry_pending", error_type=type(exc).__name__)
                    if state["status"] in TERMINAL:
                        state.update(completed_utc=utc_now().isoformat(), next_retry_utc=None)
                    atomic_write_json(state_path, state)
                    refresh_pipeline_status(directory, job["execution_id"])
                    results.append({"execution_id": job["execution_id"], "phase": name,
                                    **{key: state.get(key) for key in
                                       ("status", "attempts", "error_type", "next_retry_utc")}})
        except PipelineBusyError:
            continue
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, default=PROJECT_DIR / "data")
    parser.add_argument("--phase", choices=("telegram", "research", "all"), default="all")
    parser.add_argument("--limit", type=int, default=1)
    args = parser.parse_args()
    print(json.dumps(recover_postprocess(args.directory, phase=args.phase, limit=args.limit)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
