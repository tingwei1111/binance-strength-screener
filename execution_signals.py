"""Fail-closed, versioned bridge from screener READY observations to executors.

This module never queries an exchange or submits orders. A publication proves
that three local source files describe the same completed generation; its
hashes establish consistency, not authentication against a malicious writer.
Executors must recheck their own exchange quotes and account risk before entry.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
from typing import Any, Mapping

from pipeline_utils import atomic_write_json, canonical_sha256
from strategy_policy import exit_policy_for_version, validate_plan_policy

SCHEMA_VERSION = "execution-signals-v1"
MAX_SIGNAL_AGE_SECONDS = 90
MAX_PUBLICATION_AGE_SECONDS = 16 * 60
# Explicitly reviewed paper/demo signal contracts. Research-only versions
# and future changes to CURRENT_STRATEGY_VERSION never expand this list.
SUPPORTED_STRATEGY_VERSIONS = frozenset({"2.12.0", "2.16.0"})


class SignalValidationError(ValueError):
    """A signal or publication cannot establish permission to trade."""


def _clock(value: Any, name: str) -> datetime:
    if not isinstance(value, str):
        raise SignalValidationError(f"MISSING_{name.upper()}")
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise SignalValidationError(f"INVALID_{name.upper()}") from exc
    if result.tzinfo is None:
        raise SignalValidationError(f"NAIVE_{name.upper()}")
    return result.astimezone(timezone.utc)


def _now(value: datetime | None) -> datetime:
    value = value or datetime.now(timezone.utc)
    if value.tzinfo is None:
        raise SignalValidationError("NAIVE_NOW")
    return value.astimezone(timezone.utc)


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _text(owner: Mapping[str, Any], name: str) -> str:
    value = owner.get(name)
    if not isinstance(value, str) or not value.strip():
        raise SignalValidationError(f"MISSING_{name.upper()}")
    return value


def _positive(owner: Mapping[str, Any], name: str) -> Decimal:
    value = owner.get(name)
    if isinstance(value, bool):
        raise SignalValidationError(f"INVALID_{name.upper()}")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise SignalValidationError(f"INVALID_{name.upper()}") from exc
    if not result.is_finite() or result <= 0:
        raise SignalValidationError(f"INVALID_{name.upper()}")
    return result


def _near(actual: Decimal, expected: Decimal) -> bool:
    return abs(actual - expected) <= max(Decimal("1e-12"), abs(expected) * Decimal("1e-12"))


def _normalize_row(row: Mapping[str, Any], payload: Mapping[str, Any], now: datetime) -> dict[str, Any]:
    if row.get("status") != "READY" or row.get("execution_ready") is not True:
        raise SignalValidationError("NOT_READY")
    if (row.get("side", "BUY") != "BUY" or row.get("can_authorize_execution") is False
            or row.get("direction") in ("LONG_WATCH", "SHORT_WATCH", "NEUTRAL")):
        raise SignalValidationError("NOT_AN_EXECUTABLE_LONG")
    for gate in ("entry_15m_confirmed", "execution_quote_valid", "liquidation_safe", "entry_policy_allowed"):
        if row.get(gate) is not True:
            raise SignalValidationError(f"UNVERIFIED_{gate.upper()}")
    if row.get("market_regime_state") not in {"risk_on", "caution"}:
        raise SignalValidationError("REGIME_BLOCKED")
    symbol, plan_id = _text(row, "symbol"), _text(row, "plan_id")
    base = symbol[:-4]
    if (not symbol.endswith("USDT") or not 1 <= len(base) <= 48
            or not base.isalnum() or base.upper() != base):
        raise SignalValidationError("INVALID_SYMBOL")
    version = _text(row, "strategy_version")
    expected_version = (payload.get("strategy_versions") or {}).get("strategy_version")
    if version not in SUPPORTED_STRATEGY_VERSIONS:
        raise SignalValidationError("UNSUPPORTED_STRATEGY_VERSION")
    validate_plan_policy(row, expected_strategy_version=expected_version)
    policy = exit_policy_for_version(version)
    if row.get("exit_policy") != policy:
        raise SignalValidationError("EXIT_POLICY_MISMATCH")
    state = row.get("lifecycle") or {}
    if (state.get("entry_state") != "READY" or state.get("signal_state") != "ACTIVE"
            or state.get("symbol") != symbol or state.get("strategy_version") != version):
        raise SignalValidationError("LIFECYCLE_NOT_READY")
    source_bar = _clock(row.get("signal_bar_close_utc"), "source_bar")
    if payload.get("signal_bar_close_utc") is not None and source_bar != _clock(payload["signal_bar_close_utc"], "envelope_bar"):
        raise SignalValidationError("SOURCE_BAR_MISMATCH")
    observed = _clock(row.get("quote_observed_utc"), "observed_at")
    checked = _clock(payload.get("checked_utc"), "checked_utc")
    expires = _clock(row.get("expires_utc"), "expires_at")
    confirmation = _clock(row.get("confirmation_bar_close_utc"), "confirmation_at")
    if not checked <= observed <= now or (now - observed).total_seconds() > MAX_SIGNAL_AGE_SECONDS:
        raise SignalValidationError("STALE_OR_FUTURE_QUOTE")
    if not source_bar < confirmation < observed < expires or now >= expires:
        raise SignalValidationError("INVALID_SIGNAL_CLOCK")
    if now - confirmation > timedelta(minutes=15):
        raise SignalValidationError("STALE_CONFIRMATION")
    from entry_timing import CURRENT_ENTRY_PLAN_VERSION, validate_timing_entry
    if (row.get("timing_plan") or {}).get("timing_version") != CURRENT_ENTRY_PLAN_VERSION:
        raise SignalValidationError("UNSUPPORTED_TIMING_VERSION")
    validate_timing_entry(row, int(now.timestamp() * 1000))
    low, high = (_positive(row, k) for k in ("entry_zone_low", "entry_zone_high"))
    price, stop = (_positive(row, k) for k in ("simulated_entry_price", "initial_stop"))
    quantity, budget, cap = (_positive(row, k) for k in
                             ("recommended_quantity", "risk_budget_usdt", "base_notional_cap_usdt"))
    if not stop < low <= price <= high or not _near(min(quantity * price, cap), quantity * price):
        raise SignalValidationError("PRICE_OR_NOTIONAL_OUT_OF_BOUNDS")
    if quantity * (price - stop) > budget + Decimal("1e-8"):
        raise SignalValidationError("RISK_BUDGET_EXCEEDED")
    exit_plan = row.get("trade_exit_plan") or {}
    target = _positive(exit_plan, "target_price")
    if (exit_plan.get("policy_id") != policy["policy_id"]
            or exit_plan.get("target_r") != 1.0 or exit_plan.get("max_holding_hours") != 24
            or exit_plan.get("reference_only") is not True
            or exit_plan.get("target_is_before_costs") is not True
            or not _near(_positive(exit_plan, "entry_reference_price"), price)
            or not _near(_positive(exit_plan, "initial_stop"), stop)
            or not _near(target, price + (price - stop))
            or _clock(exit_plan.get("entry_reference_utc"), "exit_reference") != observed):
        raise SignalValidationError("EXIT_REFERENCE_MISMATCH")
    slip_limit = _positive(row, "max_entry_slippage_bps")
    identity = {"plan_id": plan_id, "strategy_version": version, "symbol": symbol, "side": "BUY"}
    return {
        "signal_id": canonical_sha256(identity), **identity,
        "source_execution_id": _text(payload, "execution_id"),
        "source_bar_close_utc": _iso(source_bar), "observed_at": _iso(observed),
        "expires_at": _iso(expires), "confirmation_at": _iso(confirmation),
        "entry_low": str(low), "entry_high": str(high), "reference_price": str(price),
        "stop_price": str(stop), "target_price": str(target), "quantity": str(quantity),
        "max_risk_usdt": str(budget), "max_notional_usdt": str(cap),
        "max_entry_slippage_bps": str(slip_limit), "exit_policy": dict(policy),
        "max_hold_hours": policy["max_holding_hours"], "source": "screener", "test_only": False,
        "market_regime_state": row["market_regime_state"],
        "source_quote_market": "binance_usdm_mainnet",
    }


def _collect(payload: Mapping[str, Any], now: datetime) -> tuple[list[dict], list[dict]]:
    if not isinstance(payload, Mapping) or payload.get("schema_version") != 1:
        raise SignalValidationError("INVALID_READY_SCHEMA")
    _text(payload, "execution_id")
    checked = _clock(payload.get("checked_utc"), "checked_utc")
    if checked > now or now - checked > timedelta(seconds=MAX_PUBLICATION_AGE_SECONDS):
        raise SignalValidationError("STALE_OR_FUTURE_PUBLICATION")
    rows = payload.get("candidates")
    if not isinstance(rows, list) or payload.get("ready_count") != len(rows):
        raise SignalValidationError("READY_COUNT_MISMATCH")
    signals, rejected, conflicts = {}, [], set()
    for row in rows:
        try:
            if not isinstance(row, Mapping):
                raise SignalValidationError("INVALID_CANDIDATE")
            signal = _normalize_row(row, payload, now)
            identity = signal["signal_id"]
            if identity in conflicts:
                raise SignalValidationError("CONFLICTING_SIGNAL_IN_PUBLICATION")
            if identity in signals and signals[identity] != signal:
                del signals[identity]
                conflicts.add(identity)
                raise SignalValidationError("CONFLICTING_SIGNAL_IN_PUBLICATION")
            signals[identity] = signal
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError) as exc:
            rejected.append({"symbol": row.get("symbol") if isinstance(row, Mapping) else None,
                             "plan_id": row.get("plan_id") if isinstance(row, Mapping) else None,
                             "reason": str(exc)})
    return list(signals.values()), rejected


def normalize_ready(payload: Mapping[str, Any], now: datetime | None = None) -> list[dict[str, Any]]:
    """Normalize valid rows from the real ``execution_ready.json`` schema.

    Invalid rows never become permission to enter. Envelope failures raise;
    per-row failures are omitted and publisher exposes their diagnostics.
    """
    return _collect(payload, _now(now))[0]


def _read(path: Path) -> tuple[bytes, dict]:
    raw = path.read_bytes()
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise SignalValidationError("INVALID_SOURCE_OBJECT")
    return raw, value


def _joined_source(sources: Mapping[str, tuple[bytes, dict]], state_name: str) -> dict:
    pending, ready, commit = (sources[k][1] for k in ("pending", "ready", "commit"))
    execution_id = _text(pending, "execution_id")
    bar = _text(pending, "signal_bar_close_utc")
    version = (pending.get("strategy_versions") or {}).get("strategy_version")
    if (commit.get("status") != "committed" or commit.get("execution_id") != execution_id
            or ready.get("execution_id") != execution_id or commit.get("signal_bar_close_utc") != bar
            or ready.get("checked_utc") != pending.get("checked_utc")
            or (commit.get("versions") or {}).get("strategy_version") != version
            or not version):
        raise SignalValidationError("SOURCE_GENERATION_MISMATCH")
    artifact = (commit.get("artifacts") or {}).get(state_name) or {}
    pending_bytes = sources["pending"][0]
    if artifact.get("sha256") != hashlib.sha256(pending_bytes).hexdigest() or artifact.get("bytes") != len(pending_bytes):
        raise SignalValidationError("PENDING_COMMIT_HASH_MISMATCH")
    candidates = pending.get("candidates")
    if not isinstance(candidates, list):
        raise SignalValidationError("INVALID_PENDING_CANDIDATES")
    expected = [row for row in candidates if isinstance(row, dict) and row.get("status") == "READY"]
    if canonical_sha256(expected) != canonical_sha256(ready.get("candidates")):
        raise SignalValidationError("READY_PENDING_MISMATCH")
    return dict(ready, signal_bar_close_utc=bar, strategy_versions=pending["strategy_versions"])


def publish_trade_signals(state_path: Path, ready_path: Path, commit_path: Path,
                          output_path: Path | None = None, now: datetime | None = None) -> dict:
    """Publish after the watcher's final pending/READY/commit writes, under its lock."""
    output_path = Path(output_path or Path(ready_path).parent / "trade_signals.json")
    paths = {"pending": Path(state_path), "ready": Path(ready_path), "commit": Path(commit_path)}
    when = _now(now)
    artifact: dict[str, Any] = {"schema_version": SCHEMA_VERSION, "generated_at": _iso(when),
                                "status": "blocked", "signals": [], "rejected": [], "sources": {}}
    try:
        if (any(path.parent.resolve() != output_path.parent.resolve()
                or path.is_symlink() for path in paths.values())
                or len({path.name for path in paths.values()}) != 3
                or output_path.name in {path.name for path in paths.values()}):
            raise SignalValidationError("SOURCES_MUST_SHARE_DIRECTORY")
        sources = {key: _read(path) for key, path in paths.items()}
        artifact["sources"] = {key: {"name": paths[key].name, "sha256": hashlib.sha256(raw).hexdigest(),
                                     "bytes": len(raw)} for key, (raw, _) in sources.items()}
        ready = _joined_source(sources, paths["pending"].name)
        signals, rejected = _collect(ready, when)
        artifact.update(status="published", signals=signals, rejected=rejected,
                        source_execution_id=ready["execution_id"], checked_utc=ready["checked_utc"],
                        source_bar_close_utc=ready["signal_bar_close_utc"],
                        strategy_version=ready["strategy_versions"]["strategy_version"])
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        artifact["error"] = type(exc).__name__ + ": " + str(exc)
    artifact["publication_id"] = canonical_sha256({k: v for k, v in artifact.items() if k != "publication_id"})
    atomic_write_json(output_path, artifact)
    return artifact


def load_verified_signals(path: Path, now: datetime | None = None) -> list[dict[str, Any]]:
    """Read only a publication still matching all three local source files.

    A new scan, partial watcher write, stale data, or altered normalized payload
    invalidates the entire publication. Caller can retry at the next poll.
    """
    path = Path(path)
    try:
        _, artifact = _read(path)
        if artifact.get("schema_version") != SCHEMA_VERSION or artifact.get("status") != "published":
            raise SignalValidationError("PUBLICATION_NOT_READY")
        if artifact.get("publication_id") != canonical_sha256({k: v for k, v in artifact.items() if k != "publication_id"}):
            raise SignalValidationError("PUBLICATION_HASH_MISMATCH")
        manifests = artifact.get("sources")
        if not isinstance(manifests, dict) or set(manifests) != {"pending", "ready", "commit"}:
            raise SignalValidationError("SOURCE_MANIFEST_MISSING")
        sources = {}
        names = []
        for key, expected in manifests.items():
            name = expected.get("name")
            if (not isinstance(name, str) or not name.endswith(".json")
                    or Path(name).name != name or name in {".", "..", path.name}):
                raise SignalValidationError("INVALID_SOURCE_PATH")
            names.append(name)
            source_path = path.parent / name
            if source_path.is_symlink():
                raise SignalValidationError("INVALID_SOURCE_PATH")
            raw, document = _read(source_path)
            if expected.get("sha256") != hashlib.sha256(raw).hexdigest() or expected.get("bytes") != len(raw):
                raise SignalValidationError("SOURCE_HASH_MISMATCH")
            sources[key] = raw, document
        if len(set(names)) != 3:
            raise SignalValidationError("DUPLICATE_SOURCE_PATH")
        ready = _joined_source(sources, manifests["pending"]["name"])
        signals, rejected = _collect(ready, _now(now))
        # Freshness can legitimately expire a formerly valid signal; do not
        # silently return a partial set whose evidence differs from publication.
        if canonical_sha256(signals) != canonical_sha256(artifact.get("signals")):
            raise SignalValidationError("SIGNALS_CHANGED_OR_EXPIRED")
        return signals
    except SignalValidationError:
        raise
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        raise SignalValidationError("INVALID_PUBLICATION: " + type(exc).__name__) from exc
