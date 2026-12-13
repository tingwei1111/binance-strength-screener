"""Offline Top50 funnel audit. Reads SQLite and immutable archives; never trades.

Each signal is counted once by lifecycle signal_id. A repeated 15m observation
is evidence about that signal, not another opportunity. Output is created with
exclusive mode and cannot overwrite an existing diagnostic.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from strategy_diagnostics import _entry_screening_status

CONFIG = "60754bdcd4929642df54b7b2bb6d55115fd98ea89c7d056d5f442edad90b2db3"
RUN_SQL = """SELECT * FROM signal_runs WHERE strategy_version = ?
 AND strategy_config_hash = ? AND run_type = 'scheduled'
 AND julianday(generated_utc) <= julianday(?)
 ORDER BY julianday(signal_bar_close_utc), julianday(recorded_utc), run_id"""
SIGNAL_SQL = "SELECT * FROM signals WHERE run_id IN ({}) ORDER BY run_id, strength_rank, symbol"
OBS_SQL = """SELECT observation_id,signal_id,at,payload FROM entry_observations
 WHERE signal_id IN ({}) AND julianday(at) <= julianday(?)
 ORDER BY julianday(at), observation_id"""
STATE_SQL = "SELECT signal_id,payload FROM lifecycle_signals WHERE signal_id IN ({}) ORDER BY signal_id"
EVENT_SQL = """SELECT event_id,signal_id,at,payload FROM lifecycle_events
 WHERE signal_id IN ({}) AND julianday(at) <= julianday(?)
 ORDER BY julianday(at), event_id"""
IMMUTABLE = ("symbol", "signal_bar_close_utc", "armed_utc", "expires_utc", "initial_stop", "timing_plan")


def parse(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def utcnow():
    return datetime.now(timezone.utc).isoformat()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def file_info(path):
    if not path.exists():
        return {"path": str(path), "exists": False}
    data = path.read_bytes()
    stat = path.stat()
    return {"path": str(path), "exists": True, "bytes": len(data),
            "mtime_ns": stat.st_mtime_ns, "sha256": digest(data)}


def counts(items):
    return dict(sorted(Counter(str(x) for x in items).items()))


def db_read(path, reader):
    """Each DB has its own SQLite read transaction; no cross-DB atomicity claim."""
    started = utcnow()
    before = [file_info(Path(str(path) + suffix)) for suffix in ("", "-wal")]
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        schema = [dict(x) for x in db.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY type,name")]
        pragmas = {key: db.execute("PRAGMA " + key).fetchone()[0]
                   for key in ("query_only", "schema_version", "user_version", "data_version", "journal_mode")}
        result = reader(db)
        db.rollback()
    finally:
        db.close()
    after = [file_info(Path(str(path) + suffix)) for suffix in ("", "-wal")]
    return result, {"path": str(path), "transaction_started_utc": started,
                    "transaction_finished_utc": utcnow(), "access": "mode=ro; PRAGMA query_only=ON; BEGIN; ROLLBACK",
                    "pragmas": pragmas, "schema": schema, "schema_sha256": digest(canonical(schema)),
                    "file_hashes_before": before, "file_hashes_after": after,
                    "files_unchanged_during_read": before == after,
                    "read_rows_sha256": digest(canonical(result)),
                    "hash_note": "File/WAL hashes describe files at those times; read_rows_sha256 hashes the transaction result, not an atomic cross-database snapshot."}


def slim_observation(oid, sid, at, row, plan):
    matches = all(row.get(k) == plan.get(k) for k in IMMUTABLE)
    verdict = _entry_screening_status(row, same_run=matches, now=parse(at))
    timing = row.get("timing_trigger") or {}
    state = row.get("lifecycle") or {}
    value = {"observation_id": oid, "signal_id": sid, "at": at,
             "source_matches_archive": matches, "validated_category": verdict[0],
             "validated_reason": verdict[1], "phase": row.get("observation_phase"),
             "primary_reason": (row.get("decision_trace") or {}).get("primary_reason"),
             "timing_reason": timing.get("reason"), "timing_progress": timing.get("progress_stage"),
             "timing_ready": timing.get("ready"), "timing_validation_bar_close_ms": timing.get("validation_bar_close_ms"),
             "lifecycle_signal_state": state.get("signal_state"), "lifecycle_entry_state": state.get("entry_state"),
             "lifecycle_order_state": state.get("order_state"),
             "decision_stages": (row.get("decision_trace") or {}).get("stages")}
    for key in ("symbol", "plan_id", "status", "entry_status", "last_error", "execution_ready",
                "research_execution_eligible", "execution_quote_valid", "entry_15m_confirmed",
                "simulated_entry_price", "initial_stop", "entry_zone_low", "entry_zone_high",
                "recommended_quantity", "recommended_notional_usdt", "risk_budget_usdt",
                "estimated_loss_at_stop_usdt", "assumed_leverage", "liquidation_safe",
                "quote_observed_utc", "depth_observed_utc", "last_checked_utc"):
        value[key] = row.get(key)
    price, stop = row.get("simulated_entry_price"), row.get("initial_stop")
    value["stop_distance_pct"] = (price - stop) / price * 100 if price and stop else None
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cutoff", help="ISO UTC cutoff, default current UTC")
    args = parser.parse_args()
    output = args.output.resolve()
    if output.exists():
        raise FileExistsError(output)
    if ROOT / "data" in output.parents:
        raise ValueError("Diagnostic output must not be under live data")
    cutoff_text = args.cutoff or utcnow()
    cutoff = parse(cutoff_text)
    if cutoff.tzinfo is None:
        raise ValueError("cutoff must be timezone-aware")

    def research_reader(db):
        raw = [dict(x) for x in db.execute(RUN_SQL, ("2.12.0", CONFIG, cutoff_text))]
        chosen = {}
        for row in raw:
            chosen.setdefault(row["signal_bar_close_utc"], row)
        runs = list(chosen.values())
        assert runs, "No matching scheduled V2.12 runs"
        placeholders = ",".join("?" for _ in runs)
        signal_sql = SIGNAL_SQL.format(placeholders)
        signals = [dict(x) for x in db.execute(signal_sql, [r["run_id"] for r in runs])]
        return {"all_matching_runs": raw, "selected_runs": runs, "signals": signals, "signal_sql": signal_sql}

    research, research_source = db_read(ROOT / "data/binance_research.sqlite3", research_reader)
    runs = research["selected_runs"]
    plans, archives, run_stats = {}, [], []
    for run in runs:
        ranking_path = Path(run["ranking_source"]).resolve()
        assert ROOT / "data/history" in ranking_path.parents, ranking_path
        pending_path = ranking_path.parent / "pending_execution.json"
        manifest_path = ranking_path.parent / "manifest.json"
        ranking = json.loads(ranking_path.read_bytes())
        pending = json.loads(pending_path.read_bytes())
        manifest = json.loads(manifest_path.read_bytes())
        assert pending["execution_id"] == run["run_id"] == manifest["execution_id"]
        assert pending["signal_bar_close_utc"] == run["signal_bar_close_utc"]
        for path in (ranking_path, pending_path):
            info = file_info(path)
            expected = manifest["artifacts"][path.name]["sha256"]
            assert info["sha256"] == expected, f"Manifest hash mismatch: {path}"
            archives.append({**info, "manifest_sha256": expected, "manifest_matches": True})
        archives.append(file_info(manifest_path))
        top = [r for r in ranking["ranking"] if r["strength_rank"] <= 50]
        base = [r for r in top if all(r.get(k) is True for k in (
            "long_candidate", "four_hour_uptrend", "daily_uptrend", "quality_contract_risk_pass"))]
        stage_allowed = [r for r in base if r.get("execution_state") in {"normal", "caution"}]
        db_top = [r for r in research["signals"] if r["run_id"] == run["run_id"] and r["strength_rank"] <= 50]
        assert {(r["symbol"], r["strength_rank"]) for r in db_top} == {(r["symbol"], r["strength_rank"]) for r in top}
        for plan in pending["candidates"]:
            sid = plan["lifecycle"]["signal_id"]
            assert sid not in plans, f"Duplicate archived signal: {sid}"
            assert plan["strategy_version"] == "2.12.0" and sid.endswith(CONFIG)
            plans[sid] = plan
        armed_symbols = {r["symbol"] for r in pending["candidates"]}
        run_stats.append({"run_id": run["run_id"], "signal_bar_close_utc": run["signal_bar_close_utc"],
                          "generated_utc": run["generated_utc"], "recorded_utc": run["recorded_utc"],
                          "code_version": run["code_version"], "regime": run["regime"],
                          "top50_symbol_bar_count": len(top), "long_candidate_in_top50": sum(r.get("long_candidate") is True for r in top),
                          "base_quality_eligible": len(base), "base_execution_states": counts(r.get("execution_state") for r in base),
                          "base_execution_state_allowed": len(stage_allowed), "armed_count": len(pending["candidates"]),
                          "armed_signal_ids": [r["lifecycle"]["signal_id"] for r in pending["candidates"]],
                          "allowed_but_not_armed": [{k: row.get(k) for k in ("symbol", "strength_rank", "execution_reasons", "entry_status")}
                                                    for row in stage_allowed if row["symbol"] not in armed_symbols],
                          "quality_pick_count_scan_only": run["quality_pick_count"],
                          "complete_plan_window": parse(pending["expires_utc"]) <= cutoff})

    sids = sorted(plans)
    placeholders = ",".join("?" for _ in sids)
    obs_sql, state_sql, event_sql = (q.format(placeholders) for q in (OBS_SQL, STATE_SQL, EVENT_SQL))

    def lifecycle_reader(db):
        return {"observations": [dict(x) for x in db.execute(obs_sql, [*sids, cutoff_text])],
                "states": [dict(x) for x in db.execute(state_sql, sids)],
                "events": [dict(x) for x in db.execute(event_sql, [*sids, cutoff_text])]}

    lifecycle, lifecycle_source = db_read(ROOT / "data/signal_lifecycle.sqlite3", lifecycle_reader)
    observed = defaultdict(list)
    for rec in lifecycle["observations"]:
        sid = rec["signal_id"]
        observed[sid].append(slim_observation(rec["observation_id"], sid, rec["at"], json.loads(rec["payload"]), plans[sid]))
    states = {r["signal_id"]: json.loads(r["payload"]) for r in lifecycle["states"]}
    all_observations = [o for rows in observed.values() for o in rows]
    signal_stats = []
    for sid, plan in plans.items():
        rows = observed[sid]
        assert rows, f"No observations: {sid}"
        ready = [o for o in rows if o["validated_category"] == "ready"]
        times = [parse(o["at"]).timestamp() for o in rows]
        slots = {int(t // 900) for t in times}
        # The last 90 seconds of a newly started wall-clock slot are not declared missing.
        expected_end = min(parse(plan["expires_utc"]).timestamp(), cutoff.timestamp() - 90)
        expected = set(range(int(parse(plan["armed_utc"]).timestamp() // 900), int(expected_end // 900) + 1))
        missing_slots = sorted(expected - slots)
        gaps = [{"from": rows[i-1]["at"], "to": rows[i]["at"], "minutes": (times[i]-times[i-1])/60}
                for i in range(1, len(rows)) if times[i]-times[i-1] > 1200]
        complete = parse(plan["expires_utc"]) <= cutoff
        state = states.get(sid)
        signal_stats.append({"signal_id": sid, "symbol": plan["symbol"], "signal_origin": plan.get("signal_origin"),
                             "signal_bar_close_utc": plan["signal_bar_close_utc"], "plan_id": plan["plan_id"],
                             "armed_utc": plan["armed_utc"], "expires_utc": plan["expires_utc"],
                             "complete_plan_window": complete, "archived_assumed_leverage": plan.get("assumed_leverage"),
                             "observations": len(rows), "distinct_15m_observation_slots": len(slots),
                             "expected_15m_observation_slots": len(expected), "missing_15m_slots": missing_slots,
                             "gaps_over_20m": gaps,
                             "ever_validated_ready": bool(ready), "ready_observations": ready,
                             "first_observation": rows[0], "last_preexpiry_observation": rows[-1],
                             "unique_primary_reasons": sorted({o["primary_reason"] for o in rows if o["primary_reason"]}),
                             "unique_timing_reasons": sorted({o["timing_reason"] for o in rows if o["timing_reason"]}),
                             "unique_errors": sorted({o["last_error"] for o in rows if o["last_error"]}),
                             "current_lifecycle_at_extraction": state,
                             "lifecycle_as_of_after_cutoff": bool(state and parse(state["as_of_timestamp"]) > cutoff)})

    complete = [p for p in signal_stats if p["complete_plan_window"]]
    completed_never_ready = [p for p in complete if not p["ever_validated_ready"]]
    ready = [p for p in signal_stats if p["ever_validated_ready"]]
    reason_counts = Counter(r for p in signal_stats for r in p["unique_primary_reasons"])
    error_counts = Counter(r for p in signal_stats for r in p["unique_errors"])
    summary = {
        "scheduled_runs_before_bar_deduplication": len(research["all_matching_runs"]),
        "unique_signal_bars": len(runs), "top50_symbol_bar_count": sum(r["top50_symbol_bar_count"] for r in run_stats),
        "long_candidate_in_top50": sum(r["long_candidate_in_top50"] for r in run_stats),
        "base_quality_eligible": sum(r["base_quality_eligible"] for r in run_stats),
        "base_execution_state_allowed": sum(r["base_execution_state_allowed"] for r in run_stats),
        "unique_armed_signals": len(plans), "unique_observed_signals": len(observed),
        "unique_ever_validated_ready": len(ready), "ready_observation_count_not_signals": sum(len(p["ready_observations"]) for p in ready),
        "complete_plan_signals": len(complete), "complete_plan_ever_ready": sum(p["ever_validated_ready"] for p in complete),
        "complete_plan_never_ready": len(completed_never_ready), "active_plan_signals": len(signal_stats)-len(complete),
        "complete_plan_readiness_rate": sum(p["ever_validated_ready"] for p in complete)/len(complete) if complete else None,
        "current_lifecycle_signal_states": counts((p["current_lifecycle_at_extraction"] or {}).get("signal_state") for p in signal_stats),
        "current_lifecycle_order_states": counts((p["current_lifecycle_at_extraction"] or {}).get("order_state") for p in signal_stats),
        "never_ready_completed_last_timing_progress": counts(p["last_preexpiry_observation"]["timing_progress"] for p in completed_never_ready),
        "never_ready_completed_last_primary_reason": counts(p["last_preexpiry_observation"]["primary_reason"] for p in completed_never_ready),
        "unique_signals_ever_reason_nonadditive": dict(reason_counts), "unique_signals_ever_error_nonadditive": dict(error_counts),
        "observations_not_signals": len(all_observations), "observation_phases": counts(o["phase"] for o in all_observations),
        "immutable_archive_mismatches": sum(not o["source_matches_archive"] for o in all_observations),
        "observed_15m_signal_slots": sum(p["distinct_15m_observation_slots"] for p in signal_stats),
        "expected_15m_signal_slots": sum(p["expected_15m_observation_slots"] for p in signal_stats),
        "missing_15m_signal_slots": sum(len(p["missing_15m_slots"]) for p in signal_stats),
        "signals_with_gaps_over_20m": sum(bool(p["gaps_over_20m"]) for p in signal_stats),
        "observation_start_utc": min((o["at"] for o in all_observations), key=parse),
        "observation_end_utc": max((o["at"] for o in all_observations), key=parse),
    }
    report = {"generated_utc": utcnow(), "cutoff_utc": cutoff_text,
              "cohort": {"strategy_version": "2.12.0", "strategy_config_hash": CONFIG, "run_type": "scheduled",
                         "deduplication": "first recorded scheduled run per signal_bar_close_utc; signal_id once per plan",
                         "first_signal_bar": runs[0]["signal_bar_close_utc"], "last_signal_bar": runs[-1]["signal_bar_close_utc"],
                         "code_versions": counts(r["code_version"] for r in runs)},
              "definitions": {"base_quality_eligible": "Top50 AND long_candidate AND four_hour_uptrend AND daily_uptrend AND quality_contract_risk_pass",
                              "ever_validated_ready": "Recorded observation validated against its immutable archive and current _entry_screening_status at its own observation time; research eligibility only, not proof of export/submission/fill",
                              "quality_pick_count": "4H scan intentionally clears READY; never used as the candidate funnel",
                              "observation_coverage": "One observed row of any phase per wall-clock 15m slot is coverage evidence only; failed quotes can occupy a covered slot; no claim of continuous executable market data",
                              "terminal_state": "Lifecycle table current state is separately retained from last preexpiry observation; EXPIRED does not erase earlier READY",
                              "causality": "Reasons can overlap; this is an observed funnel, not a backtest or proof that loosening gates improves returns"},
              "queries": {"runs": RUN_SQL, "run_parameters": ["2.12.0", CONFIG, cutoff_text],
                          "signals": research["signal_sql"], "signal_parameters": [r["run_id"] for r in runs],
                          "observations": obs_sql, "observation_parameters": [*sids, cutoff_text],
                          "states": state_sql, "state_parameters": sids, "events": event_sql, "event_parameters": [*sids, cutoff_text]},
              "sources": {"research_db": research_source, "lifecycle_db": lifecycle_source, "archives": archives,
                          "validator_sources": [file_info(ROOT/p) for p in ("strategy_diagnostics.py", "execution_audit.py", "strategy_policy.py", "entry_timing.py", "finalize_quality_picks.py")]},
              "summary": summary, "runs": run_stats, "signals": signal_stats,
              "observations": all_observations,
              "lifecycle_events": [{**r, "payload": json.loads(r["payload"])} for r in lifecycle["events"]]}
    assert summary["immutable_archive_mismatches"] == 0
    assert summary["unique_ever_validated_ready"] <= summary["unique_armed_signals"]
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x") as handle:
        json.dump(report, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    print(json.dumps({"output": str(output), "summary": summary}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
