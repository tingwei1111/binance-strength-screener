import copy
import json
import unittest
from dataclasses import asdict
from execution_risk import RiskPolicy, preview_candidate, risk_policy_digest
from finalize_quality_picks import allocate_portfolio, build_execution_plan, validate_final_entry
from pending_execution import _evaluate_pending_candidate
from pipeline_utils import parse_utc
from top50_sizing_diagnostics import render_sizing, sizing_summary, watcher_sizing


def sample():
    at = "2026-12-01T00:15:06Z"
    return dict(symbol="XUSDT", status="READY", plan_id="p1", reference_ask=100,
                entry_zone_low=99, entry_zone_high=103, initial_stop=90, simulated_entry_price=100,
                risk_budget_usdt=20.5, base_notional_cap_usdt=200, recommended_quantity=2,
                futures_step_size=1, futures_tick_size=.1, max_entry_slippage_bps=20,
                exit_slippage_bps=15, last_checked_utc=at, quote_observed_utc=at, depth_observed_utc=at,
                execution_quote_valid=True, execution_ready=True, estimated_loss_at_stop_usdt=20.5)


def four_hour():
    row = dict(close=100, ema20=99, ema50=85, atr14=5, strength_rank=1, regime_multiplier=.5,
               crowding_multiplier=.5, futures_tick_size=.1, futures_step_size=.01,
               correlation_cluster="shared", execution_state="caution", beta_to_btc=0)
    rows = [dict(row, symbol="AUSDT"), dict(row, symbol="BUSDT", strength_rank=2)]
    for item in rows:
        item.update(build_execution_plan(item, risk_budget_usdt=100, crowding_multiplier=.5,
                                         target_notional_usdt=10000))
    limits = dict(portfolio_notional_cap_usdt=100, btc_beta_notional_cap_usdt=100,
                  single_symbol_weight_cap=.5, correlation_cluster_weight_cap=.5)
    picks, summary = allocate_portfolio(rows, limit=5, **limits)
    picks[0].update(simulated_entry_price=100, exit_slippage_bps=15)
    validate_final_entry(picks[0], {})
    return dict(metadata=dict(signal_bar_close_utc="bar", execution_id="id", portfolio_risk=summary,
                              risk_plan={"per_symbol_target_notional_cap_usdt": 10000}), ranking=rows)


class TestSizingDiagnostics(unittest.TestCase):
    def test_caps_tie_and_quantity_step_are_distinct(self):
        r = sample()
        fill = watcher_sizing(r)["fill_sizing"]
        self.assertEqual(fill["binding_caps"], ["risk_budget", "notional_cap"])
        self.assertEqual(fill["risk_utilization_pct"], 100)
        r.update(base_notional_cap_usdt=199, recommended_quantity=1, estimated_loss_at_stop_usdt=10.25)
        fill = watcher_sizing(r)["fill_sizing"]
        self.assertEqual(fill["binding_caps"], ["notional_cap"])
        self.assertAlmostEqual(fill["step_rounding_quantity"], .99)
        self.assertTrue(fill["matches_published_risk"])

    def test_stale_or_missing_observation_does_not_inherit_executor_or_size(self):
        r = sample()
        r["last_checked_utc"] = "2026-12-01T00:30:06Z"
        r["execution_compatibility"] = {"status": "blocked", "risk_cap_usdt": "5"}
        self.assertEqual(watcher_sizing(r)["fill_sizing"]["status"], "unavailable")
        self.assertEqual(watcher_sizing(r)["executor_preview"]["status"], "unavailable")
        r = sample()
        r["depth_observed_utc"] = "2026-11-30T23:45:10Z"
        self.assertEqual(watcher_sizing(r)["fill_sizing"]["status"], "unavailable")
        r = sample()
        del r["base_notional_cap_usdt"]
        self.assertEqual(watcher_sizing(r)["fill_sizing"]["status"], "unavailable")

    def test_inconsistent_size_cannot_be_attributed_to_the_final_quote(self):
        r = dict(sample(), recommended_quantity=1, estimated_loss_at_stop_usdt=10.25)
        fill = watcher_sizing(r)["fill_sizing"]
        self.assertEqual(fill["status"], "partial")
        self.assertTrue(fill["final_quote_binding_caps"])
        self.assertEqual(fill["binding_caps"], [])
        r["recommended_quantity"] = 3
        fill = watcher_sizing(r)["fill_sizing"]
        self.assertEqual(fill["status"], "unreconciled")
        self.assertEqual(fill["binding_caps"], [])

    def test_verified_earlier_depth_constraint_and_recomputed_loss(self):
        at = parse_utc("2026-12-01T00:15:06Z")
        book = {"T": int(at.timestamp() * 1000), "asks": [[100, 10], [102, 1000]], "bids": [[99, 1000]]}
        row = dict(sample(), risk_budget_usdt=1000, base_notional_cap_usdt=12000,
                   expires_utc="2026-12-01T04:00:00Z")
        observed = _evaluate_pending_candidate(
            row, quote={"ask": 100, "bid": 99}, depth=book, candles=[], observed_at=at)
        observed.update(execution_depth=book, execution_quote_valid=True)
        fill = watcher_sizing(observed)["fill_sizing"]
        self.assertEqual(fill["binding_caps"], ["earlier_depth_iteration"])
        self.assertEqual(fill["final_quote_binding_caps"], ["risk_budget"])
        self.assertEqual(fill["expected_quantity_after_step"], 83)
        self.assertEqual(fill["published_quantity"], 82)
        self.assertFalse(fill["matches_published_risk"])
        self.assertAlmostEqual(fill["estimated_stop_loss_usdt"], 984.86)

    def test_zero_risk_stays_zero(self):
        r = dict(sample(), recommended_quantity=0, risk_budget_usdt=0, estimated_loss_at_stop_usdt=0)
        result = watcher_sizing(r)["fill_sizing"]
        self.assertEqual(result["binding_caps"], ["risk_budget"])
        self.assertEqual(result["unrounded_quantity"], 0)
        self.assertIsNone(result["risk_utilization_pct"])

    def test_separate_watcher_and_exact_executor_preview(self):
        r = dict(sample(), futures_step_size=.001)
        policy = RiskPolicy(leverage=20, max_notional_usdt="2000")
        source = {"mode": "testnet", "as_of": r["quote_observed_utc"], "policy_hash": risk_policy_digest(policy),
                  "config": asdict(policy)}
        r["execution_compatibility"] = preview_candidate(r, policy=policy, quote={"askPrice":100}, policy_source=source)
        result = watcher_sizing(r)
        self.assertEqual(result["research_budget_usdt"], 20.5)
        self.assertEqual(result["executor_preview"]["binding_caps"], ["executor_risk"])
        self.assertEqual(result["executor_preview"]["status"], "blocked")
        self.assertEqual(result["executor_preview"]["effective_risk_cap_usdt"], 5)
        self.assertFalse(result["executor_preview"]["can_authorize_execution"])
        r["execution_compatibility"]["quantity"] = "1"
        self.assertEqual(watcher_sizing(r)["executor_preview"]["attribution_status"], "unavailable")

    def test_four_hour_ties_no_capacity_and_verified_generation(self):
        ranking = four_hour()
        original = copy.deepcopy(ranking)
        pending = {"signal_bar_close_utc": "bar", "execution_id": "id", "candidates": [sample()]}
        result = sizing_summary(ranking, pending)
        a, b = result["plans_4h"]
        self.assertEqual(a["initial_plan"]["binding_caps"], ["risk_at_initial_stop_usdt"])
        self.assertEqual(a["portfolio"]["binding_caps"], ["PORTFOLIO_SINGLE_SYMBOL_CAP", "PORTFOLIO_CORRELATION_CAP"])
        self.assertIsNone(a["portfolio"]["headroom_usdt"]["PORTFOLIO_BTC_BETA_CAP"])
        self.assertEqual(a["fill_sizing"]["binding_caps"], ["notional_cap"])
        self.assertEqual(b["portfolio"]["binding_caps"], ["PORTFOLIO_CORRELATION_CAP"])
        self.assertEqual(b["portfolio"]["allocated_before_fill_usdt"], 0)
        self.assertIsNone(b.get("fill_sizing"))
        self.assertEqual(result["status_15m"], "available")
        self.assertEqual(result["observations_15m"][0]["symbol"], "XUSDT")
        pending["execution_id"] = "old"
        stale = sizing_summary(ranking, pending)
        self.assertEqual(stale["observations_15m"], [])
        self.assertEqual(stale["status_15m"], "generation_mismatch")
        self.assertEqual(original, ranking)
        json.dumps(result, allow_nan=False)
        self.assertIn("組合單幣上限、相關群餘額", "\n".join(render_sizing(result)))

    def test_older_archive_with_missing_risk_inputs(self):
        ranking = four_hour()
        ranking["metadata"].pop("risk_plan")
        ranking["metadata"].pop("portfolio_risk")
        result = sizing_summary(ranking)
        self.assertEqual(result["plans_4h"][0]["initial_plan"]["status"], "unavailable")
        self.assertEqual(result["plans_4h"][0]["portfolio"]["status"], "unavailable")
        self.assertEqual(result["status_15m"], "unavailable")

    def test_plan_outside_allocation_list_does_not_report_an_executable_quantity(self):
        ranking = four_hour()
        rows = []
        for i in range(6):
            row = dict(ranking["ranking"][0], symbol=f"{i}USDT", strength_rank=i + 1)
            row.update(build_execution_plan(row, risk_budget_usdt=100, crowding_multiplier=.5,
                                            target_notional_usdt=10000))
            rows.append(row)
        _, ranking["metadata"]["portfolio_risk"] = allocate_portfolio(rows, limit=5,
            portfolio_notional_cap_usdt=10000, btc_beta_notional_cap_usdt=10000,
            single_symbol_weight_cap=1, correlation_cluster_weight_cap=1)
        ranking["ranking"] = rows
        last = sizing_summary(ranking)["plans_4h"][-1]
        self.assertEqual(last["portfolio"]["reason"], "allocation_list_limit")
        self.assertGreater(last["published_quantity_field"], 0)
        self.assertEqual(last["recommended_quantity"], 0)
