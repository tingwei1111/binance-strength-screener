"""Read-only attribution of the published 4H allocation and the watcher's 15m size."""
from __future__ import annotations

import math

from execution_audit import validate_depth
from execution_risk import RiskPolicy, number, risk_policy_digest, rounded, size_limits
from finalize_quality_picks import (
    QUALITY_PICK_LIMIT, allocate_portfolio, allocation_priority, build_execution_plan, format_increment,
)
from pending_execution import (
    MIN_STOP_EXECUTION_SLIPPAGE_BPS, ROUND_TRIP_FEE_BPS, _evaluate_pending_candidate,
)
from pipeline_utils import parse_utc


def _num(value):
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _close(a, b):
    return math.isclose(a, b, rel_tol=1e-10, abs_tol=1e-12)


def _binding(bounds):
    finite = {k: v for k, v in bounds.items() if v is not None and math.isfinite(v)}
    if not finite:
        return []
    minimum = min(finite.values())
    return [k for k, v in finite.items() if _close(v, minimum)]


def _matches_depth_iteration(row):
    """Reproduce the watcher's monotone quantity loop against its recorded book."""
    try:
        observed = parse_utc(row["quote_observed_utc"])
        book = validate_depth(row["execution_depth"], observed)
        quote = {"ask": row["reference_ask"], "bid": row["reference_bid"]}
        if not all(_close(float(quote[k]), book[side][0][0]) for k, side in (("ask", "asks"), ("bid", "bids"))):
            return False
        inputs = {k: row[k] for k in ("entry_zone_low", "entry_zone_high", "initial_stop", "risk_budget_usdt",
                            "base_notional_cap_usdt", "futures_step_size", "expires_utc")}
        replay = _evaluate_pending_candidate(inputs, quote=quote, depth=book, candles=[], observed_at=observed)
        return all(_close(float(replay[k]), float(row[k])) for k in (
            "recommended_quantity", "simulated_entry_price", "exit_slippage_bps"))
    except (TypeError, KeyError, ValueError, ArithmeticError):
        return False


def _executor_preview(row, preview):
    source = preview.get("source") or {}
    result = {
        "status": preview["status"], "reasons": preview.get("reasons"), "mode": source.get("mode"),
        "policy_as_of": source.get("as_of"), "policy_hash": preview.get("policy_hash"),
        "configured_max_risk_usdt": _num((source.get("config") or {}).get("max_risk_usdt")),
        "effective_risk_cap_usdt": _num(preview.get("risk_cap_usdt")),
        "estimated_loss_with_fees_usdt": _num(preview.get("estimated_loss_with_fees_usdt")),
        "quantity": _num(preview.get("quantity")), "account_position_slots": "not_checked",
        "can_authorize_execution": False,
    }
    try:
        policy = RiskPolicy.from_mapping(source["config"])
        if risk_policy_digest(policy) != source["policy_hash"] or source["policy_hash"] != preview["policy_hash"]:
            raise ValueError("policy mismatch")
        limit = number(preview["limit_price"])
        size = size_limits(limit, preview["stop_price"], policy=policy,
                           signal_quantity=row["recommended_quantity"], signal_risk_usdt=row["risk_budget_usdt"],
                           signal_notional_usdt=row["base_notional_cap_usdt"])
        risk_unit = size["risk_unit"]
        bounds = {
            "signal_quantity": number(row["recommended_quantity"]),
            "executor_risk": number(policy.max_risk_usdt) / risk_unit,
            "signal_risk": number(row["risk_budget_usdt"]) / risk_unit,
            "executor_notional": number(policy.max_notional_usdt) / limit,
            "signal_notional": number(row["base_notional_cap_usdt"]) / limit,
            "executor_margin": number(policy.max_margin_usdt) * policy.leverage / limit,
        }
        unrounded = size["quantity_unrounded"]
        if (min(bounds.values()) != unrounded or rounded(unrounded, row["futures_step_size"]) != number(preview["quantity"])
                or size["risk_cap"] != number(preview["risk_cap_usdt"])):
            raise ValueError("preview mismatch")
        result.update(attribution_status="available", binding_caps=[k for k, v in bounds.items() if v == unrounded],
                      step_rounding_quantity=float(unrounded - number(preview["quantity"])))
    except (ValueError, TypeError, KeyError, ArithmeticError):
        result["attribution_status"] = "unavailable"
    return result


def _fill_size(row, notional_cap):
    budget, fill, stop, slip, quantity, step = (
        _num(row.get(key)) for key in ("risk_budget_usdt", "simulated_entry_price", "initial_stop",
                                       "exit_slippage_bps", "recommended_quantity", "futures_step_size")
    )
    result = {"effective_risk_budget_usdt": budget, "notional_cap_usdt": notional_cap,
              "published_quantity": quantity, "published_estimated_stop_loss_usdt":
                  _num(row.get("estimated_loss_at_stop_usdt"))}
    if (None in (budget, fill, stop, slip, quantity, notional_cap) or budget < 0
            or notional_cap < 0 or fill <= stop or stop <= 0 or slip < 0 or quantity < 0):
        return {**result, "status": "unavailable", "reason": "incomplete_or_invalid_fill_inputs"}
    exit_bps = max(MIN_STOP_EXECUTION_SLIPPAGE_BPS, slip)
    unit_loss = fill - stop + fill * (ROUND_TRIP_FEE_BPS + exit_bps) / 10000
    bounds = {"risk_budget": budget / unit_loss, "notional_cap": notional_cap / fill}
    ideal = min(bounds.values())
    rounded = format_increment(ideal, step)
    loss = quantity * unit_loss
    estimate = result["published_estimated_stop_loss_usdt"]
    result.update(status="available", quantity_bounds=bounds, final_quote_binding_caps=_binding(bounds),
                  binding_caps=_binding(bounds),
                  unrounded_quantity=ideal, expected_quantity_after_step=rounded,
                  step_size=step, step_rounding_quantity=ideal - rounded if step and step > 0 else None,
                  quantity_difference_after_rounding=rounded - quantity,
                  loss_per_unit_usdt=unit_loss, fee_bps_round_trip=ROUND_TRIP_FEE_BPS,
                  stop_execution_bps=exit_bps, evaluated_fill=fill,
                  estimated_stop_loss_usdt=loss,
                  risk_utilization_pct=100 * loss / budget if budget else None,
                  matches_published_risk=math.isclose(loss, estimate, rel_tol=1e-7, abs_tol=1e-8)
                  if estimate is not None else None)
    if quantity > rounded and not _close(quantity, rounded):
        result.update(status="unreconciled", binding_caps=[], reason="published_quantity_exceeds_reconstructed_limit")
    elif not _close(quantity, rounded):
        result.update(status="partial", binding_caps=[], reason="published_quantity_below_final_quote_bound")
    return result


def watcher_sizing(row):
    """Describe the saved watcher observation; never synthesize a current account policy."""
    result = {key: row.get(key) for key in ("symbol", "plan_id", "status", "entry_status",
                                            "signal_origin", "quote_observed_utc")}
    result["research_budget_usdt"] = _num(row.get("risk_budget_usdt"))
    observed = row.get("quote_observed_utc")
    if (not observed or observed != row.get("last_checked_utc") or observed != row.get("depth_observed_utc")
            or row.get("execution_quote_valid") is not True):
        result["fill_sizing"] = {"status": "unavailable", "reason": "no_verified_quote_for_this_check"}
    else:
        result["fill_sizing"] = _fill_size(row, _num(row.get("base_notional_cap_usdt")))
        fill = result["fill_sizing"]
        if fill["status"] == "partial" and _matches_depth_iteration(row):
            fill.update(status="available", reason="earlier_depth_iteration_retained",
                        binding_caps=["earlier_depth_iteration"])
    preview = row.get("execution_compatibility") or {}
    if result["fill_sizing"]["status"] == "unavailable" or preview.get("status") not in {"blocked", "risk_only_pass"}:
        result["executor_preview"] = {"status": "unavailable", "reason": "no_matching_policy_preview"}
    else:
        result["executor_preview"] = _executor_preview(row, preview)
    return result


def _plan_rows(ranking):
    metadata = ranking.get("metadata") or {}
    risk = metadata.get("risk_plan") or {}
    portfolio = metadata.get("portfolio_risk") or {}
    plans = [r for r in ranking.get("ranking", []) if _num(r.get("pre_portfolio_notional_usdt")) is not None]
    if not plans:
        return []
    # Allocation priority is the same as the publisher; the saved rank/adjustment
    # is cross-checked before attributing a portfolio constraint to this symbol.
    plans.sort(key=allocation_priority)
    traces = {}
    try:
        allocate_portfolio([dict(r) for r in plans], limit=QUALITY_PICK_LIMIT, sizing_traces=traces,
                           **{k: float(portfolio[k]) for k in ("portfolio_notional_cap_usdt",
                              "btc_beta_notional_cap_usdt", "single_symbol_weight_cap",
                              "correlation_cluster_weight_cap")})
    except (ValueError, KeyError, TypeError, OverflowError):
        traces = {}
    output = []
    for r in plans:
        symbol = r.get("symbol")
        initial = {}
        item = {k: r.get(k) for k in ("symbol", "entry_status", "regime_multiplier", "crowding_multiplier",
                    "final_risk_multiplier", "reference_risk_budget_usdt", "effective_risk_budget_usdt",
                    "pre_portfolio_notional_usdt")}
        item.update(published_quantity_field=_num(r.get("recommended_quantity")), recommended_quantity=None)
        output.append(item)
        try:
            rebuilt = build_execution_plan(r, crowding_multiplier=float(r["crowding_multiplier"]),
                risk_budget_usdt=float(r["reference_risk_budget_usdt"]),
                target_notional_usdt=float(risk["per_symbol_target_notional_cap_usdt"]),
                stop_distance_multiplier=float(r["stop_distance_multiplier"]), sizing_trace=initial)
            if any(not _close(float(r[k]), rebuilt[k]) for k in ("effective_risk_budget_usdt",
                       "pre_portfolio_notional_usdt", "initial_stop", "entry_zone_low", "entry_zone_high")):
                raise ValueError("archived inputs do not reproduce original size")
            item["initial_plan"] = {"status": "available", "bounds_usdt": initial,
                                    "binding_caps": _binding(initial)}
        except (ValueError, KeyError, TypeError, OverflowError, ZeroDivisionError):
            item["initial_plan"] = {"status": "unavailable", "reason": "unreconciled_or_missing_plan_inputs"}
        trace = traces.get(str(symbol))
        raw = _num(r.get("pre_portfolio_notional_usdt"))
        multiplier = _num(r.get("portfolio_adjustment_multiplier"))
        if raw == 0:
            item["portfolio"] = {"status": "not_allocated", "reason": "zero_planned_notional"}
            item["recommended_quantity"] = 0
        elif multiplier is None and trace is None and traces:
            item["portfolio"] = {"status": "not_allocated", "reason": "allocation_list_limit"}
            item["recommended_quantity"] = 0
        elif trace and raw > 0 and multiplier is not None and _close(
                round(trace["allocated_before_fill_usdt"] / raw, 4), multiplier):
            bounds = trace["headroom_usdt"]
            item["portfolio"] = {"status": "available", "binding_caps": _binding(bounds),
                "headroom_usdt": {name: value if math.isfinite(value) else None for name, value in bounds.items()},
                "allocated_before_fill_usdt": trace["allocated_before_fill_usdt"]}
            item["recommended_quantity"] = _num(r.get("recommended_quantity")) if trace["allocated_before_fill_usdt"] > 0 else 0
            if trace["allocated_before_fill_usdt"] > 0:
                fill_inputs = r if r.get("exit_slippage_bps") is not None else dict(r, exit_slippage_bps=0)
                item["fill_sizing"] = _fill_size(fill_inputs, trace["allocated_before_fill_usdt"])
        else:
            item["portfolio"] = {"status": "unavailable", "reason": "unreconciled_or_missing_portfolio_inputs"}
    return output


def sizing_summary(ranking, pending=None):
    metadata = ranking.get("metadata") or {}
    status = "available"
    if pending is None:
        status = "unavailable"
    elif not all(metadata.get(key) and pending.get(key) == metadata[key]
                 for key in ("signal_bar_close_utc", "execution_id")):
        status = "generation_mismatch"
    elif not isinstance(pending.get("candidates"), list):
        status = "unavailable"
    return {"plans_4h": _plan_rows(ranking), "status_15m": status,
            "observations_15m": [watcher_sizing(row) for row in pending["candidates"]] if status == "available" else [],
            "can_authorize_execution": False}


_CAP_NAMES = {
    "risk_at_initial_stop_usdt": "停損風險", "scaled_symbol_target_usdt": "單幣目標",
    "requested": "原計畫名目", "PORTFOLIO_SINGLE_SYMBOL_CAP": "組合單幣上限",
    "PORTFOLIO_GROSS_CAP": "總名目餘額", "PORTFOLIO_CORRELATION_CAP": "相關群餘額",
    "PORTFOLIO_BTC_BETA_CAP": "BTC beta 餘額", "risk_budget": "含成本停損風險", "notional_cap": "名目上限",
    "earlier_depth_iteration": "前次盤深估價數量", "signal_quantity": "訊號數量",
    "executor_risk": "執行器風險上限", "signal_risk": "訊號風險上限", "executor_notional": "執行器名目上限",
    "signal_notional": "訊號名目上限", "executor_margin": "保證金上限",
}


def _cap_text(stage):
    if stage.get("binding_caps"):
        return "、".join(_CAP_NAMES[code] for code in stage["binding_caps"])
    return {"partial": "數量差尚未重現", "unreconciled": "已發布數量超出重建上限",
            "unavailable": "資料不足", "not_allocated": "未分配"}.get(stage.get("status"), "—")


def _display(value, precision=2):
    numeric = _num(value)
    return "—" if numeric is None else f"{numeric:.{precision}f}"


def render_sizing(summary):
    lines = ["## 建議倉位與風險預算", ""]
    plans = summary["plans_4h"]
    observations = summary["observations_15m"]
    if plans:
        lines += ["| 4H 計畫 | 初始限制 | 組合分配限制 | 成交估價後限制 | 建議數量 | 有效預算 USDT | 預估停損 USDT | 預算使用率 % |",
                  "|---|---|---|---|---:|---:|---:|---:|"]
        for row in plans:
            fill = row.get("fill_sizing", {})
            lines.append(f"| {row['symbol']} | {_cap_text(row['initial_plan'])} | {_cap_text(row['portfolio'])} | "
                         f"{_cap_text(fill)} | {row['recommended_quantity'] if row['recommended_quantity'] is not None else '—'} | "
                         f"{_display(row['effective_risk_budget_usdt'])} | "
                         f"{_display(fill.get('estimated_stop_loss_usdt'))} | {_display(fill.get('risk_utilization_pct'))} |")
    else:
        lines.append("本輪 4H 沒有產生可計算數量的正式計畫。")
    lines.append("")
    if observations:
        lines += ["| 15m 幣種 | 狀態 | 研究數量限制 | 建議數量 | 研究預算 USDT | 預估停損 USDT | 預算使用率 % | 執行器預覽（上限 USDT／數量限制／狀態） |",
                  "|---|---|---|---:|---:|---:|---:|---|"]
        for row in observations:
            fill = row["fill_sizing"]
            preview = row['executor_preview']
            preview_label = "—" if preview["status"] == "unavailable" else (
                f"{_display(preview.get('effective_risk_cap_usdt'))}／{_cap_text(preview)}／"
                + ("阻擋" if preview["status"] == "blocked" else "風控通過"))
            lines.append(f"| {row['symbol']} | {row['status']} | {_cap_text(fill)} | {fill.get('published_quantity', '—')} | "
                         f"{_display(row['research_budget_usdt'])} | "
                         f"{_display(fill.get('estimated_stop_loss_usdt'))} | {_display(fill.get('risk_utilization_pct'))} | "
                         f"{preview_label} |")
        lines += ["", "研究預估停損包含雙邊費用和停損滑價。執行器預覽採當次保存的設定。"]
        differences = []
        for row in observations:
            fill = row["fill_sizing"]
            if fill.get("matches_published_risk") is False:
                differences.append(f"- {row['symbol']} 原存停損估計 {_display(fill['published_estimated_stop_loss_usdt'], 8)} USDT，"
                                   f"依建議數量重算 {_display(fill['estimated_stop_loss_usdt'], 8)} USDT。")
        if differences:
            lines.extend(["", *differences])
    elif summary["status_15m"] == "available":
        lines.append("同輪 15m 清單為空，尚無倉位估價。")
    else:
        lines.append("同輪 15m 倉位資料缺失或未配對。")
    return lines
