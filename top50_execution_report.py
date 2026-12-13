"""Credential-free local Grok report. Reading this report never authorizes orders.

Research readiness, executor decisions, persisted intent, exchange submission,
and positive exchange fills are deliberately separate evidence classes. The
module uses read-only SQLite connections and never imports an exchange client.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import re
import sqlite3

from execution_signals import SUPPORTED_STRATEGY_VERSIONS
from monitor_recovery import candidate_gap_report, format_candidate_gap_report, is_monitor_symbol
from pipeline_utils import atomic_write_json, atomic_write_text, canonical_sha256
from strategy_policy import row_strategy_version

SCHEMA_VERSION = "top50-execution-report-v1"
CONFIG_FIELDS = ("mode", "enabled", "submit_orders", "leverage", "max_risk_usdt",
                 "max_margin_usdt", "max_notional_usdt", "max_daily_loss_usdt",
                 "max_open_positions", "margin_type", "simulated_capital_usdt", "session_started_at")
OUTCOME_STATES = frozenset({"DUPLICATE", "CLAIMED", "OPEN", "CLOSED", "NO_FILL",
                            "ENTRY_UNKNOWN", "CLOSE_UNKNOWN", "PROTECTION_FAILED",
                            "REJECTED", "HALTED"})
REASON_LABELS = {
    "STOP_TOO_FAR_FOR_LEVERAGE": "停損距離超過檢查時的槓桿上限",
    "SPREAD_LIMIT": "價差超過限制",
    "TESTNET_PRICE_OUTSIDE_ENTRY_ZONE": "測試網報價不在進場區間",
    "PRICE_OUTSIDE_ENTRY_ZONE": "研究報價不在進場區間",
    "ACTIVE_EXECUTOR_POLICY_UNAVAILABLE": "執行風控設定缺失或過時",
    "EXECUTABLE_QUOTE_UNAVAILABLE": "最新可執行報價未確認",
    "PRICE_MOVED_BEFORE_SUBMISSION": "送單前價格已移出範圍",
    "INSUFFICIENT_DEPTH_AT_LIMIT": "限價內深度不足",
    "DEPTH_STALE_OR_FUTURE": "深度時間不合格",
    "MIN_NOTIONAL": "低於交易所最小名目金額",
    "QUANTITY_FILTER": "數量不符合交易所規格",
    "POSITION_OR_UNCERTAINTY_LIMIT": "已有部位或未釐清的訂單",
    "DAILY_LOSS_LIMIT": "當日損失達限制",
    "DISABLED": "執行服務未啟用",
    "SUBMISSION_DISABLED": "測試網送單未啟用",
}


def _time(value):
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else None
    except (ValueError, TypeError):
        return None


def _iso(value):
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _code(value):
    """Never echo free-text errors, signed URLs or arbitrary log fields."""
    return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*(?::[A-Za-z0-9_-]+)*", value) else "UNCLASSIFIED_RESULT"


def _number(value):
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _safe_scalar(value):
    if isinstance(value, (bool, int)) or value is None:
        return value
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", value):
        return value
    if isinstance(value, float) and _number(value) is not None:
        return value
    return None


def _safe_symbol(value):
    return value if is_monitor_symbol(value) else None


def _executor_id(row):
    identity = {"plan_id": row.get("plan_id"), "strategy_version": row.get("strategy_version"),
                "symbol": row.get("symbol"), "side": "BUY"}
    if not all(isinstance(value, str) and value for value in identity.values()):
        return None
    try:
        if row_strategy_version(row) not in SUPPORTED_STRATEGY_VERSIONS:
            return None
    except (ValueError, AttributeError, TypeError):
        return None
    return canonical_sha256(identity)


def _read_json(path, health, label):
    try:
        raw = path.read_bytes()
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise ValueError("object required")
        health[label] = {"available": True, "path": str(path), "bytes": len(raw),
                         "sha256": hashlib.sha256(raw).hexdigest()}
        return value
    except (OSError, ValueError):
        health[label] = {"available": False, "path": str(path), "error": "MISSING_OR_INVALID_SOURCE"}
        return None


def _readonly(path):
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    conn.execute("BEGIN")
    return conn


def _research_history(path, start, now, health, tracked_observations):
    groups = {}
    try:
        conn = _readonly(path)
        try:
            rows = conn.execute("""SELECT signal_id,at,payload FROM entry_observations
                WHERE julianday(at) >= julianday(?) AND julianday(at) <= julianday(?)
                ORDER BY julianday(at),observation_id""", (_iso(start), _iso(now)))
            invalid = 0
            for record in rows:
                try:
                    row = json.loads(record["payload"])
                except (ValueError, TypeError):
                    invalid += 1
                    continue
                if (not isinstance(row, dict) or not isinstance(row.get("strategy_version"), str)
                        or row["strategy_version"] not in SUPPORTED_STRATEGY_VERSIONS
                        or row.get("status") not in ("PENDING", "READY")):
                    continue
                sid = _executor_id(row)
                at = _time(record["at"])
                symbol = _safe_symbol(row.get("symbol"))
                if sid is None or at is None or symbol is None:
                    invalid += 1
                    continue
                is_ready = row["status"] == "READY" and row.get("execution_ready") is True
                tracked_observations.append((at, sid, symbol, is_ready))
                if not is_ready:
                    continue
                group = groups.setdefault(sid, {"signal_id": sid, "symbol": symbol,
                    "strategy_version": row["strategy_version"],
                    "first_ready_at": record["at"], "last_ready_at": record["at"], "observations": 0})
                group["last_ready_at"] = record["at"]
                group["observations"] += 1
            health["research_history"] = {"available": True, "path": str(path), "invalid_rows": invalid,
                                           "access": "mode=ro; query_only; transaction"}
        finally:
            conn.rollback()
            conn.close()
    except sqlite3.Error:
        health["research_history"] = {"available": False, "path": str(path), "error": "UNAVAILABLE_DATABASE"}
    return groups


def _receipt_evidence(response, client_id, symbol):
    """Return only attributable exchange acknowledgement, rejection and cumulative quantity."""
    if not isinstance(response, dict) or (
        response.get("clientOrderId", client_id) != client_id or response.get("symbol", symbol) != symbol
    ):
        return None, False, None
    code = _number(response.get("code"))
    http_status = _number(response.get("http_status", response.get("status")))
    if response.get("ambiguous") is True or code in {-1006, -1007} or (
        http_status is not None and (http_status == 408 or http_status >= 500)
    ):
        return None, False, None
    if response.get("code") is not None and (code is None or code < 0):
        # The receipt may originate from a later lookup. Only explicit new
        # order rejection / order filter failure identifies a denied entry.
        return None, code in {-1013, -2010}, None
    order_id = str(response.get("orderId", ""))
    if (not order_id.isascii() or not order_id.isdigit() or not order_id.lstrip("0")
            or (http_status is not None and not 200 <= http_status < 300)):
        return None, False, None
    rejected = response.get("status") == "REJECTED"
    quantity = _number(response.get("executedQty"))
    return order_id.lstrip("0"), rejected, quantity if quantity is not None and quantity >= 0 and not rejected else None


def _ledger(path, health):
    signals, orders = [], []
    try:
        conn = _readonly(path)
        try:
            for row in conn.execute("SELECT * FROM execution_signals ORDER BY created_at,signal_id"):
                signal = json.loads(row["signal_json"])
                runtime = json.loads(row["runtime_json"])
                signals.append({"mode": row["mode"], "signal_id": row["signal_id"], "status": _code(row["status"]),
                    "symbol": _safe_symbol(signal.get("symbol")), "source": signal.get("source"),
                    "test_only": signal.get("test_only"), "reason": _code(runtime["reason"]) if runtime.get("reason") else None,
                    "execution_compatibility": _compatibility_summary(runtime.get("execution_compatibility"))})
            symbols = {(row["mode"], row["signal_id"]): row["symbol"] for row in signals}
            acknowledged_orders = {}
            for row in conn.execute("SELECT * FROM execution_orders WHERE kind='entry' ORDER BY created_at,client_id"):
                response = json.loads(row["response_json"]) if row["response_json"] else {}
                key = row["mode"], row["signal_id"]
                exchange_id, rejected, quantity = _receipt_evidence(response, row["client_id"], symbols.get(key))
                order = {"mode": key[0], "signal_id": key[1], "client_id": row["client_id"], "status": _code(row["status"]),
                         "created_at": row["created_at"], "updated_at": row["updated_at"], "intent_recorded": True,
                         "exchange_submission_confirmed": exchange_id is not None, "exchange_rejection_confirmed": rejected,
                         "fill_confirmed": quantity is not None and quantity > 0,
                         "executed_quantity": str(quantity) if quantity is not None else None}
                orders.append(order)
                if exchange_id and not rejected:
                    acknowledged_orders[(*key, row["client_id"], exchange_id)] = order
            has_events = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='execution_events'").fetchone() is not None
            if has_events and acknowledged_orders:
                events = conn.execute("""SELECT mode,signal_id,details_json FROM execution_events
                                         WHERE event_type IN ('ORDER_UPDATED','ORDER_PREPARED')""")
                for event in events:
                    detail = json.loads(event["details_json"])
                    if not isinstance(detail, dict) or detail.get("kind") != "entry" or not isinstance(detail.get("client_id"), str):
                        continue
                    key = event["mode"], event["signal_id"]
                    client_id = detail["client_id"]
                    exchange_id, _, quantity = _receipt_evidence(detail.get("response"), client_id, symbols.get(key))
                    order = acknowledged_orders.get((*key, client_id, exchange_id))
                    if order and quantity is not None and quantity > (_number(order["executed_quantity"]) or 0):
                        order.update(executed_quantity=str(quantity), fill_confirmed=True)
            health["ledger"] = {"available": True, "path": str(path), "access": "mode=ro; query_only; transaction"}
            health["ledger"]["order_receipt_history_available"] = has_events
        finally:
            conn.rollback()
            conn.close()
    except (sqlite3.Error, ValueError, TypeError, AttributeError):
        health["ledger"] = {"available": False, "path": str(path), "error": "UNAVAILABLE_OR_INVALID_DATABASE"}
        signals, orders = [], []
    return signals, orders


def _decision_groups(path, start, now, known, excluded, health):
    groups = {}
    first, last, malformed, unclassified, parsed_count = None, None, 0, 0, 0
    unattributed = 0
    try:
        with path.open() as source:
            for line in source:
                try:
                    row = json.loads(line)
                    at = _time(row.get("at"))
                    if at is None or not isinstance(row.get("decisions", []), list):
                        raise ValueError("invalid log row")
                except (ValueError, TypeError, AttributeError):
                    malformed += 1
                    continue
                parsed_count += 1
                first = min(first, at) if first else at
                last = max(last, at) if last else at
                if not start <= at <= now:
                    continue
                for decision in row.get("decisions", []):
                    if not isinstance(decision, dict):
                        malformed += 1
                        continue
                    sid, mode = decision.get("signal_id"), row.get("mode")
                    if not isinstance(sid, str) or not isinstance(mode, str):
                        malformed += 1
                        continue
                    if mode not in {"paper", "testnet"}:
                        unclassified += 1
                        continue
                    if sid not in known or (mode, sid) in excluded:
                        unclassified += 1
                        if (mode, sid) not in excluded:
                            unattributed += 1
                        continue
                    reason = _code(decision.get("result"))
                    key = (mode, sid, reason)
                    group = groups.setdefault(key, {"mode": mode, "signal_id": sid, "symbol": known[sid],
                        "reason": reason, "reason_zh": REASON_LABELS.get(reason, reason),
                        "category": "execution_state" if reason in OUTCOME_STATES else "blocked_or_error",
                        "first_at": at, "last_at": at, "poll_observations": 0})
                    group["first_at"] = min(group["first_at"], at)
                    group["poll_observations"] += 1
                    if at >= group["last_at"]:
                        group["last_at"] = at
                        group["execution_compatibility"] = _compatibility_summary(decision.get("execution_compatibility"))
        health["decision_log"] = {"available": True, "path": str(path), "first_at": _iso(first) if first else None,
            "last_at": _iso(last) if last else None, "parsed_rows": parsed_count, "malformed_rows": malformed,
            "unclassified_or_test_observations": unclassified,
            "unattributed_observations": unattributed,
            "full_window_covered": bool(first and first <= start and last and last >= now - timedelta(seconds=120))}
    except OSError:
        health["decision_log"] = {"available": False, "path": str(path), "error": "UNAVAILABLE_LOG"}
    for group in groups.values():
        group["first_at"] = _iso(group["first_at"])
        group["last_at"] = _iso(group["last_at"])
    return list(groups.values())


def _compatibility_summary(value):
    """Opt-in summary only; never expose arbitrary source payloads to a bot."""
    if not isinstance(value, dict):
        return None
    fields = ("schema_version", "policy_version", "status", "as_of", "checked_utc", "configured_leverage", "max_risk_usdt",
              "stop_distance_pct", "allowed_stop_distance_pct", "spread_bps", "max_spread_bps",
              "maximum_leverage_by_stop_rule", "recommended_leverage",
              "research_ready", "stop_rule_pass", "reason", "estimated_risk_usdt", "mode", "risk_cap_usdt",
              "quantity", "estimated_loss_with_fees_usdt", "notional_usdt", "margin_usdt", "policy_hash", "source",
              "can_authorize_execution")
    result = {key: _safe_scalar(value.get(key)) for key in fields if key in value}
    if isinstance(value.get("reasons"), list):
        result["reasons"] = [_code(reason) for reason in value["reasons"]]
    if isinstance(value.get("scenarios"), dict):
        result["scenarios"] = {str(leverage): _compatibility_summary({k: v for k, v in row.items() if k != "scenarios"}) for leverage, row in value["scenarios"].items()
                               if str(leverage) in {"3", "5", "10"} and isinstance(row, dict)}
    elif isinstance(value.get("scenarios"), list):
        result["scenarios"] = [_compatibility_summary({k: v for k, v in row.items() if k != "scenarios"}) for row in value["scenarios"][:3] if isinstance(row, dict)]
    if isinstance(value.get("source"), dict):
        result["source"] = {key: _safe_scalar(value["source"].get(key)) for key in ("status", "as_of", "mode", "policy_hash")}
    if isinstance(value.get("unchecked"), list):
        result["unchecked"] = [_code(item) for item in value["unchecked"]]
    return result


def _signal_reviews(decisions, history, formal):
    reviews = {}
    claimed = {(row["mode"], row["signal_id"]): row for row in formal}
    # A reason group contains the last observation of that reason. Prefer the
    # spread rejection quote to a quote that passed spread and failed the stop.
    for row in sorted(decisions, key=lambda row: _time(row["last_at"])):
        key = row["mode"], row["signal_id"]
        review = reviews.setdefault(key, {"signal_id": key[1], "mode": key[0], "symbol": row["symbol"],
                                         "results": [], "stop": None, "spread": None})
        reason = row["reason"]
        evidence = row.get("execution_compatibility") or {}
        if reason == "REJECTED" and key in claimed and claimed[key]["status"] == "REJECTED":
            reason = claimed[key]["reason"] or reason
            evidence = claimed[key].get("execution_compatibility") or {}
        review["results"].append({"reason": reason, "status": row["reason"], "poll_observations": row["poll_observations"]})
        review["last_at"] = row["last_at"]
        if reason == "STOP_TOO_FAR_FOR_LEVERAGE":
            review["stop"] = {"observed_at": row["last_at"], "actual_pct": evidence.get("stop_distance_pct"),
                              "limit_pct": evidence.get("allowed_stop_distance_pct")}
        if reason == "SPREAD_LIMIT" or ("spread_bps" in evidence and
                                        (not review["spread"] or review["spread"]["reason"] != "SPREAD_LIMIT")):
            review["spread"] = {"observed_at": row["last_at"], "reason": reason,
                                "actual_bps": evidence.get("spread_bps"), "limit_bps": evidence.get("max_spread_bps")}
    seen = {sid for _, sid in reviews}
    for sid, row in history.items():
        if sid not in seen:
            reviews[(None, sid)] = {"signal_id": sid, "mode": None, "symbol": row["symbol"], "results": [],
                                    "stop": None, "spread": None, "last_at": None}
    return list(reviews.values())


def _shadow_summary(value):
    if not isinstance(value, dict):
        return None
    keys = ("schema_version", "strategy_version", "as_of_ms", "shadow_only", "can_authorize_execution", "source_status", "observations", "plans",
            "complete_paired_plans", "incomplete_coverage_plans", "net_performance_status", "portfolio_drawdown_reason",
            "portfolio_initial_cash_usdt", "paired_plan_net_r_difference")
    result = {key: _safe_scalar(value.get(key)) for key in keys if key in value}
    drawdown = value.get("portfolio_drawdown")
    result["portfolio_drawdown"] = ({name: _safe_scalar(drawdown.get(name)) for name in ("retest_baseline", "pivot_breakout")}
                                    if isinstance(drawdown, dict) else None)
    for field in ("research_assumed_leverages", "research_risk_caps_usdt"):
        levels = value.get(field)
        result[field] = ([_safe_scalar(item) for item in levels]
                         if isinstance(levels, list) and levels and all(_number(item) is not None for item in levels)
                         else None)
    result["variants"] = {}
    for name in ("retest_baseline", "pivot_breakout"):
        row = value.get("variants", {}).get(name)
        if not isinstance(row, dict):
            continue
        result["variants"][name] = {key: _safe_scalar(row.get(key)) for key in
            ("observed_eligible_plans", "complete_paired_trades", "mean_net_r", "net_pnl_usdt", "worst_mae_r_upper",
             "net_r_per_complete_paired_plan", "portfolio_max_drawdown_usdt", "portfolio_max_drawdown_pct",
             "portfolio_drawdown_status", "portfolio_drawdown_reason")}
        result["variants"][name]["last_reason_counts"] = {_code(key): count for key, count in row.get("last_reason_counts", {}).items()
                                                         if type(count) is int and count >= 0}
    outcomes = value.get("outcomes", [])
    result["outcome_status_counts"] = dict(Counter(_code(row.get("status")) for row in outcomes if isinstance(row, dict)))
    result["incomplete_reason_counts"] = dict(Counter(_code(row.get("reason")) for row in outcomes
                                                      if isinstance(row, dict) and row.get("status") != "complete"))
    return result


def build_execution_report(data_dir, *, now=None, lookback_hours=168, compatibility=None, shadow_summary=None,
                           risk_previews=None):
    """Build a read-only snapshot. Missing evidence is unavailable, not zero.

    History/decisions use a bounded time window; ledger totals are explicitly
    cumulative and testnet exchange fills are separated from paper fills.
    """
    data_dir = Path(data_dir).resolve()
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None or not 1 <= lookback_hours <= 24 * 31:
        raise ValueError("timezone-aware now and 1..744 lookback hours required")
    now = now.astimezone(timezone.utc)
    start = now - timedelta(hours=lookback_hours)
    health = {}
    status = _read_json(data_dir / "execution/status.json", health, "service_status") or {}
    pending = _read_json(data_dir / "pending_execution.json", health, "pending") or {}
    ready = _read_json(data_dir / "execution_ready.json", health, "ready") or {}
    publication = _read_json(data_dir / "trade_signals.json", health, "publication") or {}
    if (not isinstance(ready.get("candidates"), list)
            or type(ready.get("ready_count")) is not int
            or ready["ready_count"] != len(ready["candidates"])
            or _time(ready.get("checked_utc")) is None):
        health["ready"].update(available=False, error="INVALID_READY_SCHEMA")
        ready = {}
    if not isinstance(pending.get("candidates"), list):
        health["pending"].update(available=False, error="INVALID_PENDING_SCHEMA")
        pending = {}
    tracked_observations = []
    history = _research_history(data_dir / "signal_lifecycle.sqlite3", start, now, health, tracked_observations)
    history_health = health["research_history"]
    coverage = candidate_gap_report(data_dir, start=start, now=now,
                                    observations=tracked_observations if history_health["available"]
                                    and history_health["invalid_rows"] == 0 else None)
    signals, orders = _ledger(data_dir / "execution/ledger.sqlite3", health)
    formal = [row for row in signals if row["source"] == "screener" and row["test_only"] is False]
    known = {sid: row["symbol"] for sid, row in history.items()}
    known.update({row["signal_id"]: row["symbol"] for row in formal})
    candidates = []
    for row in pending.get("candidates", []):
        if not isinstance(row, dict):
            continue
        sid = _executor_id(row)
        if sid is not None:
            known[sid] = _safe_symbol(row.get("symbol"))
        item = {"signal_id": sid, "symbol": _safe_symbol(row.get("symbol")),
                "research_ready": sid is not None and row.get("execution_ready") is True and row.get("status") == "READY",
                "entry_status": _safe_scalar(row.get("entry_status")), "status": _safe_scalar(row.get("status"))}
        preview = (risk_previews or {}).get(row.get("plan_id"), row.get("execution_compatibility"))
        item["execution_compatibility"] = _compatibility_summary(preview)
        candidates.append(item)
    for row in ready.get("candidates", []):
        if isinstance(row, dict) and _executor_id(row):
            known[_executor_id(row)] = _safe_symbol(row.get("symbol"))
    excluded = {(row["mode"], row["signal_id"]) for row in signals if row["source"] != "screener" or row["test_only"] is not False}
    decisions = _decision_groups(data_dir / "execution/logs/service.stdout.log", start, now, known, excluded, health)
    signal_reviews = _signal_reviews(decisions, history, formal)
    blocked_ids = {row["signal_id"] for row in signal_reviews if any(item["reason"] not in OUTCOME_STATES for item in row["results"])}
    log_health = health["decision_log"]
    identities_complete = history_health["available"] and not history_health["invalid_rows"] and health["ledger"]["available"]
    count_available = bool(log_health["available"] and log_health["parsed_rows"] and
                           (identities_complete or not log_health["unattributed_observations"]))
    formal_keys = {(row["mode"], row["signal_id"]) for row in formal}
    formal_orders = [row for row in orders if (row["mode"], row["signal_id"]) in formal_keys]
    testnet_orders = [row for row in formal_orders if row["mode"] == "testnet"]
    ledger_available = health["ledger"]["available"]
    as_of = _time(status.get("as_of"))
    age = (now - as_of).total_seconds() if as_of else None
    counts = {
        "formal_claimed_signals": len(formal),
        "formal_rejected_signals": sum(row["status"] == "REJECTED" for row in formal),
        "testnet_entry_intents": len(testnet_orders),
        "testnet_confirmed_submissions": sum(row["exchange_submission_confirmed"] for row in testnet_orders),
        "testnet_submission_unconfirmed": sum(not row["exchange_submission_confirmed"] and not row["exchange_rejection_confirmed"] for row in testnet_orders),
        "testnet_exchange_rejected_orders": sum(row["exchange_rejection_confirmed"] for row in testnet_orders),
        "testnet_confirmed_filled_orders": sum(row["fill_confirmed"] for row in testnet_orders),
        "testnet_confirmed_filled_signals": len({row["signal_id"] for row in testnet_orders if row["fill_confirmed"]}),
        "paper_entry_intents": sum(row["mode"] == "paper" for row in formal_orders),
        "excluded_test_or_other_signals": len(signals) - len(formal),
    }
    current_ready = [row for row in ready.get("candidates", []) if isinstance(row, dict)
                     and _executor_id(row) and row.get("status") == "READY" and row.get("execution_ready") is True]
    checked_at = _time(ready.get("checked_utc"))
    checked_age = (now - checked_at).total_seconds() if checked_at else None
    session = status.get("session_pnl") or {}
    session_pnl = None
    session_start = _time((status.get("config") or {}).get("session_started_at"))
    if (status.get("mode") == "testnet" and session_start is not None
            and isinstance(session, dict) and _time(session.get("started_at")) == session_start):
        amounts = ("initial_capital_usdt", "settled_fees_usdt", "settled_funding_usdt",
                   "settled_net_pnl_usdt", "settled_balance_usdt")
        session_pnl = {key: str(value) if (value := _number(session.get(key))) is not None else None
                       for key in amounts}
        for key in ("reconciled_trade_count", "unsettled_count"):
            session_pnl[key] = session[key] if type(session.get(key)) is int and session[key] >= 0 else None
    return {
        "schema_version": SCHEMA_VERSION, "generated_at": _iso(now), "can_authorize_execution": False,
        "window": {"start_at": _iso(start), "end_at": _iso(now), "lookback_hours": lookback_hours},
        "source_health": health,
        "monitor_coverage": coverage,
        "testnet_session_pnl": session_pnl,
        "service": {"as_of": _iso(as_of) if as_of else None, "age_seconds": age,
                    "status_stale": age is None or age < -2 or age > 120,
                    "state": _safe_scalar(status.get("state")), "mode": _safe_scalar(status.get("mode")),
                    "halted": status.get("halted") if isinstance(status.get("halted"), bool) else None,
                    "config": {key: _safe_scalar(status.get("config", {}).get(key)) for key in CONFIG_FIELDS}},
        "research": {"current_ready_count": len(current_ready) if health["ready"]["available"] else None,
                     "current_checked_at": _safe_scalar(ready.get("checked_utc")),
                     "current_snapshot_stale": checked_age is None or checked_age < -2 or checked_age > 16 * 60,
                     "historical_ready_signals": len(history) if health["research_history"]["available"] else None,
                     "historical_ready_by_strategy": (dict(Counter(row["strategy_version"] for row in history.values()))
                                                      if history_health["available"] else None),
                     "history": list(history.values()), "current_candidates": candidates,
                     "definition": "Recorded research READY only; not an execution permission or exchange fill."},
        "execution": {"decision_groups": decisions,
                      "signal_reviews": signal_reviews,
                      "observed_blocked_signals": len(blocked_ids) if count_available else None,
                      "attributable_blocked_signals": len(blocked_ids) if log_health["available"] and log_health["parsed_rows"] else None,
                      "publication_status": _safe_scalar(publication.get("status")),
                      "publication_rejections": [{"symbol": _safe_symbol(row.get("symbol")), "reason": _code(row.get("reason"))} for row in publication.get("rejected", []) if isinstance(row, dict)],
                      "ledger_counts_cumulative": counts if ledger_available else {key: None for key in counts},
                      "entry_orders": formal_orders, "claimed_signals": formal,
                      "definition": "Intent is not submission. Submission needs saved exchange orderId. Fill needs orderId and positive executedQty. Paper is separate."},
        "compatibility": _compatibility_summary(compatibility),
        "shadow_summary": _shadow_summary(shadow_summary),
        "limitations": ["This report reads saved local files, not a fresh exchange account query.",
                        "Sources are separate snapshots, not a cross-source atomic transaction.",
                        "Decision history is limited by available log coverage; an empty latest decisions array does not erase earlier blockers.",
                        "Cumulative ledger counts and windowed research/decision counts are different populations.",
                        "No credentials, raw network exceptions, order requests or full account data are included."],
    }


def render_execution_report(report):
    def count(value):
        return "資料未確認" if value is None else str(value)

    def decimal(value, places=2):
        number = _number(value)
        return "資料未確認" if number is None else f"{number:.{places}f}"

    def measured_pair(evidence, unit):
        if evidence is None:
            return "—"
        actual = _number(evidence.get(f"actual_{unit}"))
        limit = _number(evidence.get(f"limit_{unit}"))
        if actual is None and limit is None:
            return "未記錄"
        pair = f"{decimal(actual)}／{decimal(limit)}"
        if actual is not None and limit is not None and actual > limit and decimal(actual) == decimal(limit):
            pair += "（略高於上限）"
        return pair

    research, execution = report["research"], report["execution"]
    service, window = report["service"], report["window"]
    ledger = execution["ledger_counts_cumulative"]
    halt_note = ("最近一次回報顯示**暫停開新倉**。" if service.get("halted") is True
                 else "開倉暫停狀態未確認。" if service.get("halted") is None or service['status_stale']
                 else "尚未觸發開倉暫停，送單仍須通過所有檢查。")
    lines = ["# Top50 訂單阻礙報告", "", f"更新：{report['generated_at']}（UTC）",
             f"研究／拒絕紀錄期間：{window['start_at']} 至 {window['end_at']}；帳本為本機累計。", "",
             "本報告供 Grok 解釋與監督，不能授權或觸發下單。", "",
             f"{service['mode']} 服務回報 {service['state']}，狀態{'過時或未確認' if service['status_stale'] else '新鮮'}。{halt_note}",
             f"最近保存的設定為槓桿 {count(service['config'].get('leverage'))} 倍，單筆風險上限 {count(service['config'].get('max_risk_usdt'))} USDT。", "",
             "| 證據階段 | 數量 |", "|---|---:|",
             f"| 最新保存研究 READY | {count(research['current_ready_count'])} |",
             f"| 期間內曾研究 READY 的不同計畫 | {count(research['historical_ready_signals'])} |",
             f"| 期間內觀察到執行阻擋的不同策略訊號（跨模式去重） | {count(execution['observed_blocked_signals'])} |",
             f"| 測試網入場意圖已記錄（累計） | {count(ledger['testnet_entry_intents'])} |",
             f"| 測試網送單已獲交易所訂單 ID（累計） | {count(ledger['testnet_confirmed_submissions'])} |",
             f"| 入場意圖存在、送單結果未確認（累計） | {count(ledger['testnet_submission_unconfirmed'])} |",
             f"| 交易所拒絕已確認（累計） | {count(ledger['testnet_exchange_rejected_orders'])} |",
             f"| 測試網有正成交數量的不同訊號（累計） | {count(ledger['testnet_confirmed_filled_signals'])} |", "",
             f"排除 smoke／測試或其他來源計畫：{count(ledger['excluded_test_or_other_signals'])}。Paper 模擬不列為交易所成交。", ""]
    if service["mode"] == "testnet" and service["config"].get("session_started_at"):
        pnl = report.get("testnet_session_pnl") or {}
        lines += ["## 本期測試網損益", "",
                  f"自 {service['config']['session_started_at']} 起，按測試網實際成交價計算。"
                  f"已結算 {count(pnl.get('reconciled_trade_count'))} 筆，待結算 {count(pnl.get('unsettled_count'))} 筆。", "",
                  "| 起始本金 | 已結算手續費 | 已結算資金費收支 | 已結算淨損益 | 結算後餘額 |",
                  "|---:|---:|---:|---:|---:|",
                  "| " + " | ".join(decimal(pnl.get(key), 4) for key in (
                      "initial_capital_usdt", "settled_fees_usdt", "settled_funding_usdt",
                      "settled_net_pnl_usdt", "settled_balance_usdt")) + " |", "",
                  "金額單位為 USDT。成交價已反映滑價，未平倉損益另待平倉對帳。"
                  "[逐筆紀錄與進場滑價](execution/session_pnl.json)", ""]
    lines += ["## 執行判斷歷史", ""]
    reviews = execution.get("signal_reviews")
    if reviews is None:
        history = {row["signal_id"]: row for row in research.get("history", [])}
        reviews = _signal_reviews(execution["decision_groups"], history, execution["claimed_signals"])
    if reviews:
        lines += ["| 模式／幣種 | 訊號 ID（前 12 碼） | 判斷（觀察次數） | 停損距離／當時上限（%） | 價差／當時上限（bps） | 最後判斷 UTC |",
                  "|---|---|---|---:|---:|---|"]
        for row in reviews:
            reasons = "、".join(f"{REASON_LABELS.get(item['reason'], item['reason'])} ×{item['poll_observations']}" for item in row["results"])
            lines.append(f"| {row['mode'] or '未確認'}／{row['symbol']} | {row['signal_id'][:12]} | {reasons or '尚無可歸屬的執行判斷'} | "
                         f"{measured_pair(row['stop'], 'pct')} | {measured_pair(row['spread'], 'bps')} | {row['last_at'] or '—'} |")
        lines += ["", "同一訊號在同一模式下合併為一列，次數為執行器觀察次數。停損與價差各取該原因最後一筆紀錄，兩項可能發生於不同時間。"
                  "「未記錄」表示日誌保留了判斷原因但缺少數值，「—」表示沒有這項量測紀錄。"]
    else:
        lines += ["可用日誌中沒有可歸屬的歷史判斷；不能據此推論監控期間從未拒絕。"]
    lines += format_candidate_gap_report(report.get("monitor_coverage", {}))
    compatible = [row for row in research["current_candidates"] if row.get("execution_compatibility")]
    if compatible:
        lines += ["", "## 現行候選風險預檢", "",
                  "| 幣種 | 研究 READY | 停損距離 % | 該次預檢槓桿 | 距離規則容許最高倍數 | 判斷 |",
                  "|---|---|---:|---:|---:|---|"]
        for row in compatible:
            risk = row["execution_compatibility"]
            reason = risk.get('reason') or risk.get('status')
            label = REASON_LABELS.get(reason, reason)
            lines.append(f"| {row['symbol']} | {'是' if row['research_ready'] else '否'} | {decimal(risk.get('stop_distance_pct'))} | {count(risk.get('configured_leverage'))} | {count(risk.get('maximum_leverage_by_stop_rule'))} | {label} |")
        lines += ["", "風險單項通過不代表可下單；仍須確認報價、深度、最小委託、帳戶及實際清算安全。"]
    rejected = [row for row in execution["claimed_signals"] if row["status"] == "REJECTED"]
    if rejected:
        lines += ["", "## 帳本已記錄的拒絕", ""]
        for row in rejected:
            evidence = row.get("execution_compatibility") or {}
            summary = ""
            if row["reason"] == "SPREAD_LIMIT":
                spread = measured_pair({"actual_bps": evidence.get("spread_bps"), "limit_bps": evidence.get("max_spread_bps")}, "bps")
                summary = f"，價差／當時上限（bps）為 {spread}"
            lines.append(f"- {row['mode']}／{row['symbol']}：{row['reason'] or 'REASON_UNAVAILABLE'}{summary}。")
    shadow = report.get("shadow_summary")
    if shadow and shadow.get("source_status", "available") == "available":
        version = shadow.get("strategy_version")
        lines += ["", "## 進場時機影子比較" + (f"（V{version}）" if version else ""), "",
                  f"共 {count(shadow.get('plans'))} 個計畫，完整配對 {count(shadow.get('complete_paired_plans'))} 個，"
                  f"觀測時段有缺口 {count(shadow.get('incomplete_coverage_plans'))} 個。每個完整配對計畫權重相同，未觸發進場計為 0R。", "",
                  "| 路線 | 曾符合影子進場 | 完整配對中的交易 | 每筆交易平均淨 R | 每個配對計畫平均淨 R | 投組最大回撤（USDT／%） |",
                  "|---|---:|---:|---:|---:|---:|"]
        for name, label in (("retest_baseline", "等待回測確認"), ("pivot_breakout", "收盤突破即觸發")):
            row = shadow.get("variants", {}).get(name, {})
            drawdown = "資料未確認"
            if row.get("portfolio_drawdown_status") == "complete":
                drawdown = f"{decimal(row.get('portfolio_max_drawdown_usdt'))}／{decimal(row.get('portfolio_max_drawdown_pct'),4)}%"
            elif row.get("portfolio_drawdown_reason"):
                drawdown += f"（{row['portfolio_drawdown_reason']}）"
            lines.append(f"| {label} | {count(row.get('observed_eligible_plans'))} | {count(row.get('complete_paired_trades'))} | "
                         f"{decimal(row.get('mean_net_r'),4)} | {decimal(row.get('net_r_per_complete_paired_plan'),4)} | {drawdown} |")
        difference = shadow.get("paired_plan_net_r_difference")
        difference_text = f"{decimal(difference,4)}R" if difference is not None else "資料未確認"
        lines += ["", f"突破進場減去等待回測，每個配對計畫的平均淨報酬差為{difference_text}。"]
        if shadow.get("portfolio_initial_cash_usdt") is not None:
            lines.append(f"投組回撤以起始資金 {count(shadow['portfolio_initial_cash_usdt'])} USDT、同時持倉及 5 分鐘標記價格收盤值估算。")
        if shadow.get("incomplete_reason_counts"):
            lines += ["", "未完成原因：" + "；".join(f"{reason}：{value}" for reason, value in shadow["incomplete_reason_counts"].items()) + "。"]
        leverages = "、".join(str(value) for value in shadow.get("research_assumed_leverages") or ())
        caps = "、".join(str(cap) for cap in shadow.get("research_risk_caps_usdt") or ())
        shadow_risk = f"{caps} USDT" if caps else "未確認"
        shadow_leverage = f"{leverages} 倍" if leverages else "未確認"
        lines += ["", f"影子計畫採用的研究槓桿為 {shadow_leverage}，單筆研究風險上限為 {shadow_risk}。執行服務的模式及槓桿以上方設定為準。"
                  "缺行情、資金費或無法判定出場順序時，淨報酬列為未確認。"]
    else:
        lines += ["", "## 進場時機影子比較", "", "影子資料未確認。"]
    missing = [key for key, value in report["source_health"].items() if not value["available"]]
    lines += ["", "## 證據限制", "", "- READY、送單意圖、交易所接受、成交是不同狀態。",
              "- 此處使用保存的檔案，未重新查詢交易所；來源分開取樣。",
              "- 最新 decisions 為空不會清除上述歷史阻擋紀錄。"]
    if research["current_snapshot_stale"]:
        lines.append("- 最新研究 READY 快照過時或時間未確認；不得作為現在可進場的證據。")
    log = report["source_health"].get("decision_log", {})
    if log.get("unattributed_observations"):
        lines.append(f"- 期間內有 {log['unattributed_observations']} 筆日誌判斷無法對應至已知訊號，"
                     f"已能歸屬的阻擋共有 {count(execution.get('attributable_blocked_signals'))} 個不同策略訊號。")
    if not log.get("full_window_covered"):
        lines.append("- 服務日誌未覆蓋整個指定期間，歷史阻擋數只代表已觀察部分。")
    if missing:
        lines.append("- 缺少或無法讀取來源：" + "、".join(missing) + "；相關數量保留未確認。")
    return "\n".join(lines) + "\n"


def write_execution_report(data_dir, output_json=None, output_text=None, **kwargs):
    """Explicit local write; callers may catch errors without affecting monitoring."""
    data_dir = Path(data_dir)
    report = build_execution_report(data_dir, **kwargs)
    output_json = Path(output_json or data_dir / "top50_execution_report.json")
    output_text = Path(output_text or data_dir / "top50_execution_report.md")
    atomic_write_json(output_json, report)
    atomic_write_text(output_text, render_execution_report(report))
    return report
