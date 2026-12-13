"""Shared deterministic risk math and read-only research compatibility previews.

No exchange clients, order submission, credentials or production state writes.
Preview success covers risk math only; execution must validate fresh Demo data,
exchange filters, account state and protection independently.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN
import hashlib
import json
from pathlib import Path

POLICY_VERSION = "execution-risk-v1"
MAX_SUPPORTED_LEVERAGE = 20
STOP_MARGIN_FRACTION = Decimal("0.5")
MARGIN_RESERVE = Decimal("1.1")


def number(value):
    if isinstance(value, bool):
        raise ValueError("INVALID_RISK_NUMBER")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError("INVALID_RISK_NUMBER") from None
    if not result.is_finite():
        raise ValueError("INVALID_RISK_NUMBER")
    return result


def rounded(value, step):
    step = number(step)
    if step <= 0:
        raise ValueError("INVALID_EXCHANGE_INCREMENT")
    return (number(value) / step).to_integral_value(rounding=ROUND_DOWN) * step


@dataclass(frozen=True)
class RiskPolicy:
    leverage: int = 10
    max_risk_usdt: str = "5"
    max_notional_usdt: str = "1000"
    max_margin_usdt: str = "100"
    fee_bps: str = "5"
    max_slippage_bps: str = "20"
    stop_slippage_bps: str = "0"

    def validate(self):
        if type(self.leverage) is not int or not 1 <= self.leverage <= MAX_SUPPORTED_LEVERAGE:
            raise ValueError("UNSUPPORTED_LEVERAGE")
        for key, value in asdict(self).items():
            if key == "stop_slippage_bps":
                if not 0 <= number(value) < 10000:
                    raise ValueError("INVALID_STOP_SLIPPAGE")
            elif key != "leverage" and number(value) <= 0:
                raise ValueError("INVALID_RISK_POLICY")
        return self

    @classmethod
    def from_mapping(cls, config):
        # All fields must be present: a missing active setting cannot fall back
        # to a reassuring but potentially unrelated default.
        fields = {key: config[key] for key in cls.__dataclass_fields__ if key != "stop_slippage_bps"}
        stop_slippage = config.get("stop_slippage_bps", "0")
        if config.get("mode") == "testnet" and config.get("simulated_capital_usdt") is not None:
            from pending_execution import MIN_STOP_EXECUTION_SLIPPAGE_BPS
            stop_slippage = str(MIN_STOP_EXECUTION_SLIPPAGE_BPS)
        return cls(**fields, stop_slippage_bps=stop_slippage).validate()

    def for_session_balance(self, balance):
        """Use the strategy's reconciled demo capital with the normal margin reserve."""
        return replace(self, max_margin_usdt=str(min(number(self.max_margin_usdt),
                                                    number(balance) / MARGIN_RESERVE))).validate()


def risk_policy_digest(policy):
    fields = asdict(policy)
    if number(policy.stop_slippage_bps) == 0:
        # Preserve the identity of archived policies created before the session experiment.
        fields.pop("stop_slippage_bps")
    return hashlib.sha256(json.dumps({"version": POLICY_VERSION, **fields},
                                    sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def stop_compatibility(limit_price, stop_price, leverage):
    limit, stop = number(limit_price), number(stop_price)
    if not 0 < stop < limit:
        raise ValueError("INVALID_STOP_OR_ENTRY")
    if type(leverage) is not int or not 1 <= leverage <= MAX_SUPPORTED_LEVERAGE:
        raise ValueError("UNSUPPORTED_LEVERAGE")
    distance = (limit - stop) / limit
    maximum = max((candidate for candidate in range(1, MAX_SUPPORTED_LEVERAGE + 1)
                   if distance <= STOP_MARGIN_FRACTION / candidate), default=0)
    allowed = distance <= STOP_MARGIN_FRACTION / leverage
    return {"policy_version": POLICY_VERSION,
            "configured_leverage": leverage,
            "stop_distance_pct": str(distance * 100),
            "allowed_stop_distance_pct": str(STOP_MARGIN_FRACTION / leverage * 100),
            "maximum_leverage_by_stop_rule": maximum,
            "stop_rule_pass": allowed,
            "reason": None if allowed else "STOP_TOO_FAR_FOR_LEVERAGE",
            "limit_price": str(limit), "stop_price": str(stop),
            "is_exchange_liquidation_price": False, "can_authorize_execution": False}


def size_limits(limit_price, stop_price, *, policy, signal_quantity,
                signal_risk_usdt, signal_notional_usdt):
    """Same pre-rounding quantity bound for research preview and executor."""
    policy.validate()
    limit, stop = number(limit_price), number(stop_price)
    if not 0 < stop < limit:
        raise ValueError("INVALID_STOP_OR_ENTRY")
    supplied = [number(x) for x in (signal_quantity, signal_risk_usdt, signal_notional_usdt)]
    if any(x <= 0 for x in supplied):
        raise ValueError("INVALID_SIGNAL_RISK_LIMIT")
    stop_fill = stop * (1 - number(policy.stop_slippage_bps) / 10000)
    risk_unit = limit - stop_fill + (limit + stop_fill) * number(policy.fee_bps) / 10000
    risk_cap = min(number(policy.max_risk_usdt), supplied[1])
    notional_cap = min(number(policy.max_notional_usdt), supplied[2],
                       number(policy.max_margin_usdt) * policy.leverage)
    return {"risk_unit": risk_unit, "risk_cap": risk_cap, "notional_cap": notional_cap,
            "quantity_unrounded": min(supplied[0], risk_cap / risk_unit, notional_cap / limit)}


def load_active_risk_policy(data_directory, *, now=None, max_age_seconds=120):
    """Read only the running service's saved allowlisted settings, never secrets."""
    now = now or datetime.now(timezone.utc)
    try:
        path = Path(data_directory) / "execution/status.json"
        raw = path.read_bytes()
        status = json.loads(raw)
        if (not isinstance(status, dict) or not isinstance(status.get('as_of'), str)
                or not isinstance(status.get('config'), dict)):
            raise ValueError("INVALID_EXECUTOR_STATUS")
        at = datetime.fromisoformat(status["as_of"].replace("Z", "+00:00"))
        if at.tzinfo is None or not 0 <= (now - at).total_seconds() <= max_age_seconds:
            raise ValueError("EXECUTOR_STATUS_STALE_OR_FUTURE")
        if status.get("mode") not in {"paper", "testnet"}:
            raise ValueError("UNSUPPORTED_EXECUTOR_MODE")
        policy = RiskPolicy.from_mapping(status["config"])
        if status["mode"] == "testnet" and status["config"].get("session_started_at") is not None:
            policy = policy.for_session_balance(status["session_pnl"]["realized_balance_usdt"])
        # Current project agreement is a five-dollar ceiling. A different
        # running configuration must be exposed rather than silently copied.
        if number(policy.max_risk_usdt) > 5:
            raise ValueError("EXECUTOR_RISK_EXCEEDS_5_USDT")
        return policy, {"status": "available", "as_of": status["as_of"],
                        "mode": status["mode"], "source": "execution/status.json",
                        "policy_hash": risk_policy_digest(policy), "config": asdict(policy)}
    except (OSError, ValueError, KeyError, TypeError):
        # Error text may come from source material; expose only a fixed code.
        return None, {"status": "unavailable", "reason": "ACTIVE_EXECUTOR_POLICY_UNAVAILABLE",
                      "source": "execution/status.json"}


def preview_candidate(candidate, *, policy, quote=None, policy_source=None):
    result = {"policy_version": POLICY_VERSION, "status": "unavailable",
              "can_authorize_execution": False, "research_ready": candidate.get("execution_ready") is True,
              "source": policy_source or {}, "basis": "mainnet_research_quote_and_filters",
              "unchecked": ["fresh_demo_quote", "demo_exchange_filters", "account_margin_and_positions",
                            "executable_depth", "actual_liquidation_price", "protective_orders"]}
    if policy is None:
        return {**result, "reason": "ACTIVE_EXECUTOR_POLICY_UNAVAILABLE"}
    try:
        policy.validate()
        ask = number((quote or {}).get("askPrice", candidate.get("simulated_entry_price")))
        low, high = (number(candidate[k]) for k in ("entry_zone_low", "entry_zone_high"))
        tick, step = (number(candidate[k]) for k in ("futures_tick_size", "futures_step_size"))
        slip = min(number(policy.max_slippage_bps), number(candidate["max_entry_slippage_bps"]))
        limit = rounded(min(high, ask * (1 + slip / 10000)), tick)
        stop = rounded(candidate["initial_stop"], tick)
        if not 0 < stop < limit or ask <= 0 or not 0 < low <= high:
            raise ValueError("INVALID_STOP_OR_ENTRY")
        reasons = []
        if not low <= ask <= high:
            reasons.append("PRICE_OUTSIDE_ENTRY_ZONE")
        elif ask > limit:
            reasons.append("INVALID_STOP_OR_ENTRY")
        compatibility = stop_compatibility(limit, stop, policy.leverage)
        if compatibility["reason"]:
            reasons.append(compatibility["reason"])
        sizing = size_limits(limit, stop, policy=policy,
                             signal_quantity=candidate["recommended_quantity"],
                             signal_risk_usdt=candidate["risk_budget_usdt"],
                             signal_notional_usdt=candidate["base_notional_cap_usdt"])
        quantity = rounded(sizing["quantity_unrounded"], step)
        if quantity <= 0:
            reasons.append("ZERO_ROUNDED_QUANTITY")
        scenarios = []
        for leverage in (3, 5, 10):
            scenario_policy = RiskPolicy(**{**asdict(policy), "leverage": leverage})
            bound = size_limits(limit, stop, policy=scenario_policy,
                                signal_quantity=candidate["recommended_quantity"],
                                signal_risk_usdt=candidate["risk_budget_usdt"],
                                signal_notional_usdt=candidate["base_notional_cap_usdt"])
            qty = rounded(bound["quantity_unrounded"], step)
            scenarios.append({**stop_compatibility(limit, stop, leverage),
                              "quantity": str(qty), "estimated_loss_with_fees_usdt": str(qty * bound["risk_unit"]),
                              "margin_usdt": str(qty * limit / leverage)})
        return {**result, **compatibility, "status": "blocked" if reasons else "risk_only_pass",
                "reason": reasons[0] if reasons else None, "reasons": reasons,
                "policy_hash": risk_policy_digest(policy), "risk_cap_usdt": str(sizing["risk_cap"]),
                "quantity": str(quantity), "notional_usdt": str(quantity * limit),
                "margin_usdt": str(quantity * limit / policy.leverage),
                "stop_slippage_budget_bps": str(policy.stop_slippage_bps),
                "estimated_loss_with_fees_usdt": str(quantity * sizing["risk_unit"]),
                "scenarios": scenarios}
    except (ValueError, TypeError, KeyError, ArithmeticError):
        return {**result, "reason": "INCOMPLETE_OR_INVALID_RISK_INPUT"}
