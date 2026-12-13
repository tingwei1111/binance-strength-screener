"""Isolated, causal comparison of confirmed pivot breakout versus later retest.

No exchange client or network call lives here. A shadow observation can never
authorize an order; its two branches share the original stop, zone and TTL.
"""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
from datetime import datetime
import json
import math
from pathlib import Path
import sqlite3
from typing import Any, Mapping, Sequence

from entry_timing import (BAR_MS, CONFIRMATION_WINDOW_MS, CURRENT_ENTRY_PLAN_VERSION,
                          _trigger_v3_python, _retest_zone_python, _plan_anchor)
from execution_audit import validate_depth
from pipeline_utils import canonical_sha256, parse_utc
from strategy_policy import CURRENT_STRATEGY_VERSION, ONE_R_STRATEGY_VERSIONS, row_strategy_version

VERSION = "pivot-breakout-shadow-v1"
VARIANTS = ("retest_baseline", "pivot_breakout")
RISK_USDT = 5.0


def _ms(value: str) -> int:
    return int(parse_utc(value).timestamp() * 1000)


def breakout_trigger(plan: Mapping[str, Any], candles: Sequence, now_ms: int) -> dict:
    """Reuse baseline pivot evidence; only remove the subsequent retest wait.

    The first known breakout is a fixed event, valid for less than 60 minutes.
    A later close below its pivot resets this branch without renewing its age.
    Future/open candles never establish a pivot, breakout or reset.
    """
    baseline = _trigger_v3_python(plan, candles, now_ms, "PULLBACK")
    result = dict(baseline, ready=False, version=VERSION, shadow_only=True,
                  can_authorize_execution=False, confirmation_event=None,
                  confirmation_id=None)
    if plan.get("timing_version") != CURRENT_ENTRY_PLAN_VERSION:
        return dict(result, reason="UNSUPPORTED_TIMING_VERSION")
    if (baseline.get("validation_bar_close_ms") is None
            or baseline.get("reason") in {"STRUCTURE_INVALIDATED", "ROLLOVER_PIVOT_UNVERIFIED"}):
        return result
    broken = baseline.get("breakout_bar_close_ms")
    pivot = baseline.get("confirmed_pivot")
    if broken is None or pivot is None:
        return result
    event = {"version": VERSION, "plan_anchor": _plan_anchor(plan),
             "mode": "PULLBACK", "event_close_ms": broken, "trigger_price": pivot,
             "pivot_bar_close_ms": baseline.get("pivot_bar_close_ms"),
             "pivot_confirmed_at_ms": baseline.get("pivot_confirmed_at_ms"),
             "touch_bar_close_ms": baseline.get("touch_bar_close_ms")}
    event["event_id"] = canonical_sha256(event)
    result.update(confirmation_event=event, confirmation_id=event["event_id"],
                  confirmation_event_close_ms=broken,
                  confirmation_expires_ms=broken + CONFIRMATION_WINDOW_MS)
    if any(broken < int(bar[6]) < now_ms and float(bar[4]) < pivot for bar in candles):
        return dict(result, reason="SHADOW_CONFIRMATION_RESET", progress_stage="confirmation_reset")
    if now_ms >= broken + CONFIRMATION_WINDOW_MS:
        return dict(result, reason="SHADOW_CONFIRMATION_EXPIRED", progress_stage="confirmation_expired")
    return dict(result, ready=True, reason="SHADOW_PIVOT_BREAKOUT_CONFIRMED", progress_stage="confirmed")


def observe_timing_shadow(candidate: Mapping[str, Any], *, quote: Mapping[str, Any],
                          depth: Mapping[str, Any], candles: Sequence,
                          observed_at: datetime, baseline_result: Mapping[str, Any] | None = None) -> dict:
    """Return evidence, not a trade signal. Inputs and formal state are unchanged.

    Fresh depth is revalidated locally and both branches use a common <=5 USDT
    research risk budget. Account/leverage compatibility remains a separate gate.
    """
    if observed_at.tzinfo is None:
        raise ValueError("SHADOW_NAIVE_OBSERVATION_TIME")
    original = deepcopy(dict(candidate))
    version = row_strategy_version(original)
    if version not in ONE_R_STRATEGY_VERSIONS or version != original.get("strategy_version"):
        raise ValueError("UNSUPPORTED_SHADOW_STRATEGY_VERSION")
    plan = original.get("timing_plan") or {}
    now_ms = int(observed_at.timestamp() * 1000)
    at = observed_at.isoformat()
    identity = {"version": VERSION, "plan_id": original.get("plan_id"),
                "symbol": original.get("symbol"), "plan_anchor": _plan_anchor(plan),
                "expires_utc": original.get("expires_utc"), "risk_cap_usdt": RISK_USDT}
    # Retain immutable 2.12 IDs and hashes on retry. Ranked replays have a distinct contract.
    if version != "2.12.0":
        identity["strategy_version"] = version
    plan_id = canonical_sha256(identity)
    evidence = {"candidate": original, "quote": deepcopy(dict(quote)),
                "depth": deepcopy(dict(depth)), "candles": deepcopy(list(candles))}
    report = {"schema_version": VERSION, "shadow_only": True, "can_authorize_execution": False,
              "execution_ready": False, "observed_at": at, "shadow_plan_id": plan_id,
              "source_plan_id": original.get("plan_id"), "symbol": original.get("symbol"),
              "source_signal_id": (original.get("lifecycle") or {}).get("signal_id"),
              "expires_utc": original.get("expires_utc"), "risk_cap_usdt": RISK_USDT,
              "input_quality_valid": False,
              "formal_research_ready": (baseline_result or original).get("execution_ready") is True,
              "identity": identity, "input_sha256": canonical_sha256(evidence),
              "inputs": evidence, "branches": {}}
    report["observation_id"] = canonical_sha256([VERSION, plan_id, at])
    common_error = None
    if not original.get("plan_id") or not original.get("symbol"):
        common_error = "SHADOW_PLAN_IDENTITY_MISSING"
    elif plan.get("timing_version") != CURRENT_ENTRY_PLAN_VERSION or plan.get("entry_mode") != "PULLBACK":
        common_error = "SHADOW_NOT_APPLICABLE"
    elif original.get("initial_stop") != plan.get("initial_stop"):
        common_error = "ORIGINAL_STOP_CHANGED"
    else:
        try:
            if now_ms >= _ms(original["expires_utc"]) or now_ms < _ms(original["armed_utc"]):
                common_error = "SHADOW_OUTSIDE_PLAN_WINDOW"
            elif original.get("status") in {"EXPIRED", "REJECTED", "ENTERED"}:
                common_error = "SHADOW_TERMINAL_PLAN"
        except (ValueError, TypeError, KeyError):
            common_error = "SHADOW_INVALID_PLAN_CLOCK"
    baseline = _trigger_v3_python(plan, candles, now_ms, "PULLBACK") if not common_error else {}
    variant = breakout_trigger(plan, candles, now_ms) if not common_error else {}
    common = None
    if not common_error:
        try:
            last_closed = baseline.get("validation_bar_close_ms")
            if last_closed is None:
                raise ValueError(baseline.get("reason", "SHADOW_TIMING_DATA_MISSING"))
            validate_depth(dict(depth), observed_at, after_ms=last_closed)
            if (float(quote.get("askPrice", quote.get("ask"))) != float(depth["asks"][0][0])
                    or float(quote.get("bidPrice", quote.get("bid"))) != float(depth["bids"][0][0])):
                raise ValueError("SHADOW_QUOTE_DEPTH_MISMATCH")
            policy = baseline_result or original
            if policy.get("entry_policy_allowed") is not True:
                raise ValueError("SHADOW_ENTRY_POLICY_NOT_VERIFIED")
            if policy.get("market_regime_state") not in {"risk_on", "caution", "crash"}:
                raise ValueError("SHADOW_REGIME_NOT_VERIFIED")
            zone = _retest_zone_python(plan, baseline)
            trial = deepcopy(original)
            if zone:
                trial.update(entry_zone_low=zone["entry_zone_low"], entry_zone_high=zone["entry_zone_high"])
            sizing = [float(trial[k]) for k in ("risk_budget_usdt", "base_notional_cap_usdt", "futures_step_size")]
            if any(not math.isfinite(value) or value <= 0 for value in sizing):
                raise ValueError("SHADOW_SIZING_INPUT_INVALID")
            trial["risk_budget_usdt"] = min(sizing[0], RISK_USDT)
            trial["base_notional_cap_usdt"] = min(sizing[1], 1000.0)
            from pending_execution import _evaluate_pending_candidate
            common = _evaluate_pending_candidate(trial, quote=quote, depth=depth,
                                                 candles=candles, observed_at=observed_at)
            report["input_quality_valid"] = common.get("entry_status") != "waiting_data"
            if policy.get("market_regime_state") not in {"risk_on", "caution"}:
                raise ValueError("SHADOW_REGIME_BLOCKED")
            if common.get("entry_status") not in {"ready", "waiting_15m_confirmation"}:
                raise ValueError(common.get("last_error") or common.get("entry_status") or "SHADOW_COMMON_GATE_FAILED")
        except (ValueError, TypeError, KeyError, OverflowError) as exc:
            common_error = str(exc)
    for name, timing in zip(VARIANTS, (baseline, variant)):
        sid = canonical_sha256([VERSION, plan_id, name])
        eligible = common_error is None and timing.get("ready") is True
        branch = {"shadow_id": sid, "variant": name, "timing": timing,
                  "shadow_only": True, "can_authorize_execution": False, "execution_ready": False,
                  "eligible": eligible, "state": "SHADOW_ELIGIBLE" if eligible else "SHADOW_WAIT",
                  "reason": common_error or timing.get("reason", "SHADOW_TIMING_UNAVAILABLE"),
                  "entry": None}
        if eligible:
            entry = {key: common.get(key) for key in (
                "symbol", "strategy_version", "signal_bar_close_utc", "quote_observed_utc",
                "simulated_entry_price", "initial_stop", "recommended_quantity", "entry_zone_low",
                "entry_zone_high", "risk_budget_usdt", "entry_slippage_bps", "exit_slippage_bps",
                "exit_policy", "entry_quality_score", "entry_quality_version", "market_regime_state")}
            entry.update(shadow_id=sid, candidate_id=sid, shadow_plan_id=plan_id, variant=name,
                         shadow_only=True, can_authorize_execution=False, execution_ready=False,
                         status="SHADOW_ELIGIBLE", signal_origin="entry_timing_shadow",
                         lifecycle={"signal_id": sid, "strategy_version": original.get("strategy_version")},
                         source_plan_id=original["plan_id"], observed_at=at,
                         input_sha256=report["input_sha256"],
                         entry_depth_verified=True,
                         target_price=2 * common["simulated_entry_price"] - common["initial_stop"])
            if version != "2.12.0":
                entry["strength_rank"] = original.get("strength_rank")
            branch["entry"] = entry
        report["branches"][name] = branch
    return report


def _connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=10)
    db.executescript("""
      CREATE TABLE IF NOT EXISTS observations(
        id TEXT PRIMARY KEY, plan_id TEXT NOT NULL, at TEXT NOT NULL, payload TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS entries(
        id TEXT PRIMARY KEY, plan_id TEXT NOT NULL, variant TEXT NOT NULL, at TEXT NOT NULL, payload TEXT NOT NULL);
    """)
    for table in ("observations", "entries"):
        for action in ("UPDATE", "DELETE"):
            db.execute(f"CREATE TRIGGER IF NOT EXISTS immutable_{table}_{action} BEFORE {action} ON {table} "
                       "BEGIN SELECT RAISE(ABORT,'immutable timing shadow evidence'); END")
    return db


def record_shadow_observation(database_path: Path, observation: Mapping[str, Any]) -> dict:
    """Append a common-cohort observation and each branch's first eligible entry."""
    if (observation.get("schema_version") != VERSION or observation.get("shadow_only") is not True
            or observation.get("can_authorize_execution") is not False):
        raise ValueError("INVALID_SHADOW_ENVELOPE")
    payload = json.dumps(observation, sort_keys=True, ensure_ascii=False, allow_nan=False)
    db = _connect(Path(database_path))
    added = []
    try:
        with db:
            old = db.execute("SELECT payload FROM observations WHERE id=?", (observation["observation_id"],)).fetchone()
            if old:
                if old[0] != payload:
                    raise ValueError("SHADOW_OBSERVATION_CONFLICT")
                return {"recorded": False, "entries_added": []}
            last = db.execute("SELECT max(julianday(at)) FROM observations WHERE plan_id=?",
                              (observation["shadow_plan_id"],)).fetchone()[0]
            when = db.execute("SELECT julianday(?)", (observation["observed_at"],)).fetchone()[0]
            if when is None or (last is not None and when < last):
                raise ValueError("SHADOW_OBSERVATION_OUT_OF_ORDER")
            db.execute("INSERT INTO observations VALUES(?,?,?,?)", (observation["observation_id"],
                       observation["shadow_plan_id"], observation["observed_at"], payload))
            for name in VARIANTS:
                branch = observation["branches"][name]
                entry = branch.get("entry")
                if not branch.get("eligible") or not entry:
                    continue
                if entry.get("can_authorize_execution") is not False or entry.get("execution_ready") is not False:
                    raise ValueError("SHADOW_ENTRY_AUTHORIZATION_FORBIDDEN")
                cursor = db.execute("INSERT OR IGNORE INTO entries VALUES(?,?,?,?,?)", (branch["shadow_id"],
                    observation["shadow_plan_id"], name, observation["observed_at"],
                    json.dumps(entry, sort_keys=True, ensure_ascii=False, allow_nan=False)))
                if cursor.rowcount:
                    added.append(branch["shadow_id"])
        return {"recorded": True, "entries_added": added}
    finally:
        db.close()


def evaluate_shadow_outcome(entry: Mapping[str, Any], market_input: Mapping[str, Any], now_ms: int) -> dict:
    """Replay net R with explicit funding coverage; ambiguous fills remain null.

    Exit impact uses the existing 15 bps model, not claimed realized liquidity.
    MAE/MFE are OHLC bounds. A portfolio NAV or account drawdown is not inferred.
    """
    result = {"shadow_id": entry.get("shadow_id"), "variant": entry.get("variant"),
              "status": "incomplete_data", "net_r": None, "net_pnl_usdt": None,
              "shadow_only": True, "can_authorize_execution": False,
              "market_input_sha256": canonical_sha256(market_input)}
    try:
        if row_strategy_version(entry) not in ONE_R_STRATEGY_VERSIONS:
            raise ValueError("UNSUPPORTED_SHADOW_STRATEGY_VERSION")
        if entry.get("entry_depth_verified") is not True:
            raise ValueError("ENTRY_DEPTH_UNVERIFIED")
        start = _ms(entry["quote_observed_utc"])
        end = math.ceil((start + 86400000) / 300000) * 300000
        if now_ms < end:
            result["status"] = "pending_horizon"
            raise ValueError("HORIZON_PENDING")
        if (market_input.get("funding_checked") is not True
                or int(market_input.get("funding_start_ms", start + 1)) > start
                or int(market_input.get("through_ms", 0)) < end):
            raise ValueError("FUNDING_OR_PRICE_COVERAGE_INCOMPLETE")
        from strategy_research import replay
        replayed = replay(entry, list(market_input["bars"]), list(market_input["funding"]), now_ms)
        result["replay"] = replayed
        if replayed.get("execution_ambiguous"):
            result["status"] = "ambiguous_path"
            result["replay"]["net_r"] = None
            raise ValueError("AMBIGUOUS_TP_SL_OR_PARTIAL_ENTRY_BAR")
        quantity = float(entry["recommended_quantity"])
        risk = quantity * (float(entry["simulated_entry_price"]) - float(entry["initial_stop"]))
        if not math.isfinite(risk) or risk <= 0:
            raise ValueError("INVALID_SHADOW_QUANTITY")
        result.update(status="complete", reason=None, net_r=replayed["net_r"],
                      initial_price_risk_usdt=risk, net_pnl_usdt=replayed["net_r"] * risk,
                      cost_model="5 bps each side; entry VWAP impact included; modeled 15 bps exit impact; settlement funding",
                      excursion_scope="5m OHLC bounds; not mark-to-market portfolio NAV")
    except (ValueError, KeyError, TypeError, OverflowError) as exc:
        result["reason"] = str(exc)
    return result


def closed_trade_drawdown_r(outcomes: Sequence[Mapping[str, Any]]) -> float | None:
    """Drawdown of completed-trade net-R sums, never a marked portfolio NAV."""
    if not outcomes:
        return None
    cumulative = peak = maximum = 0.0
    for outcome in sorted(outcomes, key=lambda item: (item["replay"]["exit_ms"], item["shadow_id"])):
        cumulative += float(outcome["net_r"])
        peak = max(peak, cumulative)
        maximum = max(maximum, peak - cumulative)
    return maximum


def shadow_report(database_path: Path, *, now_ms: int, market_inputs: Mapping[str, Mapping] | None = None,
                  excluded_plan_ids: Sequence[str] = (), mark_database_path: Path | None = None,
                  strategy_version: str | None = None) -> dict:
    """Compare both branches within one recorded strategy. Older cohorts remain queryable."""
    from entry_timing_shadow_portfolio import INITIAL_CASH_USDT, portfolio_drawdown

    result = {"schema_version": VERSION, "shadow_only": True, "can_authorize_execution": False,
              "as_of_ms": now_ms, "observations": None, "plans": None, "complete_paired_plans": None,
              "source_status": "unavailable", "source_reason": "MISSING_SHADOW_DATABASE", "variants": {},
              "research_risk_caps_usdt": None,
              "net_performance_status": "awaiting_complete_paired_evidence", "portfolio_drawdown": None,
              "paired_plan_net_r_difference": None, "portfolio_initial_cash_usdt": INITIAL_CASH_USDT,
              "portfolio_drawdown_scope": "Complete paired plans only. Independent 10000 USDT accounts, full captured quantities and unlevered notional reserved. "
                  "Concurrent open positions valued at cached Binance 5m mark-price closes. Fees and settlement funding included. "
                  "Drawdown percent uses each previous equity peak. Intrabar extrema and unpaired plans are outside scope.",
              "execution_scope": "Timing-only comparison using the captured research margin assumption; exchange eligibility and fills are separate",
              "portfolio_drawdown_reason": "MISSING_SHADOW_DATABASE"}
    if not Path(database_path).exists():
        return result
    mark_database = mark_database_path or Path(database_path).with_name("research_nav.sqlite3")
    with sqlite3.connect(Path(database_path).resolve().as_uri() + "?mode=ro", uri=True) as db:
        db.execute("BEGIN")
        observations = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM observations WHERE julianday(at)<=julianday(?, 'unixepoch') ORDER BY julianday(at),id",
            (now_ms / 1000,))]
        entries = {r[0]: json.loads(r[1]) for r in db.execute(
            "SELECT id,payload FROM entries WHERE julianday(at)<=julianday(?, 'unixepoch')", (now_ms / 1000,))}
    cohorts = Counter(row_strategy_version(o["inputs"]["candidate"]) for o in observations)
    if strategy_version is None:
        # A ledger containing only pre-upgrade data is still a labelled historical report.
        eligible = cohorts.keys() & ONE_R_STRATEGY_VERSIONS
        strategy_version = (next(iter(eligible)) if len(eligible) == 1 else CURRENT_STRATEGY_VERSION)
    if strategy_version not in ONE_R_STRATEGY_VERSIONS:
        raise ValueError("UNSUPPORTED_SHADOW_STRATEGY_VERSION")
    observations = [o for o in observations if row_strategy_version(o["inputs"]["candidate"]) == strategy_version]
    selected_ids = {o["shadow_plan_id"] for o in observations}
    entries = {sid: e for sid, e in entries.items() if e["shadow_plan_id"] in selected_ids}
    if any(row_strategy_version(e) != strategy_version for e in entries.values()):
        raise ValueError("SHADOW_ENTRY_STRATEGY_VERSION_MISMATCH")
    result.update(source_status="available", source_reason=None, portfolio_drawdown_reason="NO_COMPLETE_PAIRED_PLANS",
                  strategy_version=strategy_version, excluded_other_version_observations=sum(cohorts.values())-len(observations))
    exclusions = set(excluded_plan_ids)
    by_plan, history = {}, {}
    for obs in observations:
        by_plan[obs["shadow_plan_id"]] = obs
        history.setdefault(obs["shadow_plan_id"], []).append(obs)
    caps = [obs.get("risk_cap_usdt") for obs in observations]
    if caps and all(type(cap) in (float, int) and math.isfinite(cap) and cap > 0 for cap in caps):
        result["research_risk_caps_usdt"] = sorted(set(caps))
    outcomes = {sid: evaluate_shadow_outcome(entry, (market_inputs or {}).get(sid, {}), now_ms)
                for sid, entry in entries.items()}
    paired, coverage = [], {}
    for plan_id, obs in by_plan.items():
        armed = _ms(obs["inputs"]["candidate"]["armed_utc"])
        expires = _ms(obs["expires_utc"])
        expected = set(range(armed // BAR_MS, (min(expires, now_ms) - 1) // BAR_MS + 1))
        in_window = [o for o in history[plan_id] if armed <= _ms(o["observed_at"]) < expires]
        captured = {_ms(o["observed_at"]) // BAR_MS for o in in_window if o.get("input_quality_valid") is True}
        missing = sorted(expected - captured)
        coverage[plan_id] = {"expected_15m_slots": len(expected), "valid_15m_slots": len(captured),
                             "observed_15m_slots": len({_ms(o["observed_at"]) // BAR_MS for o in in_window}),
                             "missing_15m_slots": len(missing), "plan_window_complete": expires <= now_ms}
        if _ms(obs["expires_utc"]) > now_ms:
            continue
        ids = [obs["branches"][name]["shadow_id"] for name in VARIANTS]
        if (plan_id not in exclusions and not missing
                and all(sid not in entries or outcomes[sid]["status"] == "complete" for sid in ids)):
            paired.append(plan_id)
    result.update(observations=len(observations), plans=len(by_plan), complete_paired_plans=len(paired),
                  outcomes=list(outcomes.values()), observation_coverage=coverage,
                  incomplete_coverage_plans=sum(c["missing_15m_slots"] > 0 for c in coverage.values()),
                  excluded_source_conflict_plans=sorted(exclusions),
                  research_assumed_leverages=sorted({str(o["inputs"]["candidate"].get("assumed_leverage", "unknown"))
                                                    for o in observations}))
    if paired:
        result["net_performance_status"] = ("complete_paired_hypothetical_trades" if any(
            e["shadow_plan_id"] in paired for e in entries.values()) else "complete_paired_no_entries")
    for name in VARIANTS:
        selected = [o for sid, o in outcomes.items() if entries[sid]["variant"] == name
                    and entries[sid]["shadow_plan_id"] in paired and o["status"] == "complete"]
        all_entries = [e for e in entries.values() if e["variant"] == name]
        result["variants"][name] = {
            "observed_eligible_plans": len(all_entries), "complete_paired_trades": len(selected),
            "complete_paired_plan_count": len(paired),
            "mean_net_r": sum(o["net_r"] for o in selected) / len(selected) if selected else None,
            "net_r_per_complete_paired_plan": sum(o["net_r"] for o in selected) / len(paired) if paired else None,
            "net_pnl_usdt": sum(o["net_pnl_usdt"] for o in selected) if paired else None,
            "closed_trade_cumulative_net_r_max_drawdown": closed_trade_drawdown_r(selected),
            "drawdown_scope": "Exit-time ordered hypothetical trade net-R sums; ignores concurrent capital use; not mark-to-market or portfolio NAV",
            "worst_mae_r_upper": max((o["replay"]["mae_r_upper"] for o in selected), default=None),
            "last_reason_counts": dict(Counter(obs["branches"][name]["reason"] for obs in by_plan.values())),
            **portfolio_drawdown(selected, entries, market_inputs or {}, len(paired), Path(mark_database))}
    if paired:
        baseline, breakout = (result["variants"][name] for name in VARIANTS)
        result["paired_plan_net_r_difference"] = (breakout["net_r_per_complete_paired_plan"]
                                                 - baseline["net_r_per_complete_paired_plan"])
        if all(row["portfolio_drawdown_status"] == "complete" for row in (baseline, breakout)):
            result["portfolio_drawdown"] = {name: result["variants"][name]["portfolio_max_drawdown_usdt"] for name in VARIANTS}
            result["portfolio_drawdown_reason"] = None
        else:
            result["portfolio_drawdown_reason"] = "SEE_VARIANT_DRAWDOWN_REASON"
    return result
