import copy
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
import tempfile
import unittest

from entry_timing import BAR_MS
from entry_timing_shadow import (breakout_trigger, observe_timing_shadow, record_shadow_observation,
                                 evaluate_shadow_outcome, shadow_report, closed_trade_drawdown_r)


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat()


def bar(index, high, low, close):
    return [index * BAR_MS, close, high, low, close, 10, (index + 1) * BAR_MS - 1]


def fixture():
    plan = {"timing_version": "timing-v3", "entry_mode": "PULLBACK", "prepared_pullback": True,
            "timing_start_ms": 0, "initial_stop": 90, "atr14": 2, "entry_zone_low": 98,
            "entry_zone_high": 101, "futures_tick_size": .01}
    candidate = {"plan_id": "original-plan", "symbol": "TESTUSDT", "strategy_version": "2.12.0",
                 "armed_utc": iso(0), "expires_utc": iso(16 * BAR_MS), "signal_bar_close_utc": iso(-1),
                 "timing_plan": plan, "initial_stop": 90, "entry_zone_low": 98, "entry_zone_high": 101,
                 "status": "PENDING", "execution_ready": False, "risk_budget_usdt": 25,
                 "base_notional_cap_usdt": 1000, "futures_step_size": .001, "assumed_leverage": 1,
                 "entry_policy_allowed": True, "market_regime_state": "risk_on",
                 "lifecycle": {"signal_id": "original-signal", "strategy_version": "2.12.0"}}
    candles = [bar(0, 101, 99, 100), bar(1, 103, 100, 102), bar(2, 102.5, 101, 102),
               bar(3, 104, 102, 103.1)]
    now = 4 * BAR_MS + 20
    depth = {"T": now, "asks": [[103.15, 100]], "bids": [[103.14, 100]]}
    quote = {"askPrice": 103.15, "bidPrice": 103.14}
    return candidate, candles, depth, quote, now


def observe(candidate, candles, depth, quote, now):
    return observe_timing_shadow(candidate, quote=quote, depth=depth, candles=candles,
                                 observed_at=datetime.fromtimestamp(now / 1000, timezone.utc))


def full_market(entry, *, ambiguous=False):
    start = int(datetime.fromisoformat(entry["quote_observed_utc"]).timestamp() * 1000)
    end = math.ceil((start + 86400000) / 300000) * 300000
    bars = [{"open_time": t, "close_time": t + 299999, "open": 103.15,
             "high": 104, "low": 100, "close": 103.15}
            for t in range(start // 300000 * 300000, end, 300000)]
    bars[1]["high"] = 120
    if ambiguous:
        bars[1]["low"] = 89
    return {"bars": bars, "funding": [], "funding_checked": True,
            "funding_start_ms": start, "through_ms": end}, end


class EntryTimingShadowTests(unittest.TestCase):
    def test_reused_plan_across_replay_versions_keeps_pnl_and_rank_separate(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "shadow.sqlite3"
            inputs = {}
            for version in ("2.12.0", "2.16.0"):
                candidate, candles, depth, quote, now = fixture()
                candidate.update(strategy_version=version, strength_rank=7, armed_utc=iso(4 * BAR_MS),
                                 expires_utc=iso(5 * BAR_MS))
                candidate["lifecycle"]["strategy_version"] = version
                observation = observe(candidate, candles, depth, quote, now)
                record_shadow_observation(path, observation)
                entry = observation["branches"]["pivot_breakout"]["entry"]
                market, end = full_market(entry)
                if version == "2.12.0":
                    market["bars"][1].update(high=104, low=89)
                inputs[entry["shadow_id"]] = market
            current = shadow_report(path, now_ms=end, market_inputs=inputs)
            old = shadow_report(path, now_ms=end, market_inputs=inputs, strategy_version="2.12.0")
            self.assertEqual(current["strategy_version"], "2.16.0")
            self.assertEqual(current["outcomes"][0]["replay"]["strength_rank"], 7)
            self.assertEqual(current["complete_paired_plans"], 1)
            self.assertGreater(current["variants"]["pivot_breakout"]["net_pnl_usdt"], 0)
            self.assertLess(old["variants"]["pivot_breakout"]["net_pnl_usdt"], 0)
            with self.assertRaises(ValueError):
                shadow_report(path, now_ms=end, strategy_version="2.17.0")

    def test_closed_trade_drawdown_tracks_peak_and_keeps_empty_unknown(self):
        values = [1, -.6, .2, -.9]
        outcomes = [{"shadow_id": str(i), "net_r": v, "replay": {"exit_ms": i}}
                    for i, v in enumerate(values)]
        self.assertAlmostEqual(closed_trade_drawdown_r(list(reversed(outcomes))), 1.3)
        self.assertIsNone(closed_trade_drawdown_r([]))

    def test_missing_database_is_unknown_not_zero_observed_plans(self):
        with tempfile.TemporaryDirectory() as folder:
            result = shadow_report(Path(folder) / "absent.sqlite3", now_ms=0)
            self.assertEqual(result["source_status"], "unavailable")
            self.assertIsNone(result["plans"])
            self.assertIsNone(result["observations"])

    def test_first_closed_breakout_can_qualify_without_retest_and_does_not_mutate_formal_state(self):
        candidate, candles, depth, quote, now = fixture()
        before = copy.deepcopy((candidate, candles, depth, quote))
        report = observe(candidate, candles, depth, quote, now)
        baseline, variant = (report["branches"][x] for x in ("retest_baseline", "pivot_breakout"))
        self.assertFalse(baseline["eligible"])
        self.assertEqual(baseline["reason"], "WAIT_RETEST_AFTER_PIVOT_BREAK")
        self.assertTrue(variant["eligible"])
        self.assertEqual(variant["entry"]["initial_stop"], 90)
        self.assertEqual(variant["entry"]["risk_budget_usdt"], 5)
        self.assertEqual(variant["entry"]["entry_zone_low"], 103)
        self.assertEqual(variant["entry"]["entry_zone_high"], 103.3)
        self.assertFalse(variant["entry"]["execution_ready"])
        self.assertFalse(variant["entry"]["can_authorize_execution"])
        self.assertEqual(before, (candidate, candles, depth, quote))

    def test_future_breakout_and_future_pivot_cannot_qualify(self):
        candidate, candles, *_ = fixture()
        self.assertFalse(breakout_trigger(candidate["timing_plan"], candles, 3 * BAR_MS + 10)["ready"])
        result = breakout_trigger(candidate["timing_plan"], candles, 2 * BAR_MS + 10)
        self.assertFalse(result["ready"])
        self.assertIsNone(result["confirmed_pivot"])

    def test_no_confirmation_renewal_or_reset_from_open_bar(self):
        candidate, candles, _, _, now = fixture()
        first = breakout_trigger(candidate["timing_plan"], candles, now)
        reset = bar(4, 104, 102, 102.9)
        self.assertEqual(first["confirmation_id"], breakout_trigger(candidate["timing_plan"], candles + [reset], now)["confirmation_id"])
        self.assertTrue(breakout_trigger(candidate["timing_plan"], candles + [reset], now)["ready"])
        self.assertEqual(breakout_trigger(candidate["timing_plan"], candles + [reset], 5 * BAR_MS + 20)["reason"], "SHADOW_CONFIRMATION_RESET")
        candles += [bar(i, 104, 103, 103.2) for i in range(4, 8)]
        expired = breakout_trigger(candidate["timing_plan"], candles, 8 * BAR_MS + 20)
        self.assertEqual(expired["reason"], "SHADOW_CONFIRMATION_EXPIRED")
        self.assertEqual(first["confirmation_id"], expired["confirmation_id"])

    def test_retest_branch_can_qualify_later_with_same_zone_stop_and_budget(self):
        candidate, candles, depth, quote, now = fixture()
        candles += [bar(4, 104, 103.1, 103.2)]
        depth["T"] = now + BAR_MS
        report = observe(candidate, candles, depth, quote, now + BAR_MS)
        entries = [report["branches"][name]["entry"] for name in ("retest_baseline", "pivot_breakout")]
        self.assertTrue(all(entries))
        for field in ("entry_zone_low", "entry_zone_high", "initial_stop", "risk_budget_usdt", "recommended_quantity"):
            self.assertEqual(entries[0][field], entries[1][field])

    def test_expiry_stop_missing_history_and_stale_depth_fail_closed(self):
        candidate, candles, depth, quote, now = fixture()
        for edit, expected in [
            (lambda c, b, d: c.update(expires_utc=iso(now)), "SHADOW_OUTSIDE_PLAN_WINDOW"),
            (lambda c, b, d: d.update(T=now - 16000), "DEPTH_STALE_OR_FUTURE"),
            (lambda c, b, d: c.update(initial_stop=91), "ORIGINAL_STOP_CHANGED"),
            (lambda c, b, d: b.pop(0), "INCOMPLETE_TIMING_HISTORY"),
            (lambda c, b, d: c.update(entry_policy_allowed=False), "SHADOW_ENTRY_POLICY_NOT_VERIFIED"),
        ]:
            c, b, d = copy.deepcopy((candidate, candles, depth))
            edit(c, b, d)
            result = observe(c, b, d, quote, now)
            self.assertFalse(result["branches"]["pivot_breakout"]["eligible"])
            self.assertEqual(result["branches"]["pivot_breakout"]["reason"], expected)

    def test_zone_failure_is_shared_and_not_relaxed(self):
        candidate, candles, depth, quote, now = fixture()
        depth["asks"][0][0] = quote["askPrice"] = 103.31
        result = observe(candidate, candles, depth, quote, now)
        self.assertTrue(result["branches"]["pivot_breakout"]["timing"]["ready"])
        self.assertFalse(result["branches"]["pivot_breakout"]["eligible"])
        self.assertEqual(result["branches"]["pivot_breakout"]["reason"], "fill above entry zone")

    def test_append_only_deduplicates_entry_and_rejects_conflicting_observation(self):
        candidate, candles, depth, quote, now = fixture()
        result = observe(candidate, candles, depth, quote, now)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "shadow.sqlite3"
            self.assertEqual(len(record_shadow_observation(path, result)["entries_added"]), 1)
            self.assertFalse(record_shadow_observation(path, result)["recorded"])
            conflict = copy.deepcopy(result)
            conflict["formal_research_ready"] = True
            with self.assertRaisesRegex(ValueError, "CONFLICT"):
                record_shadow_observation(path, conflict)
            depth["T"] = now + 1000
            later = observe(candidate, candles, depth, quote, now + 1000)
            self.assertEqual(record_shadow_observation(path, later)["entries_added"], [])
            with sqlite3.connect(path) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM entries").fetchone()[0], 1)
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute("DELETE FROM entries")

    def test_missing_funding_and_ambiguous_same_bar_never_produce_net_performance(self):
        entry = observe(*self._args())["branches"]["pivot_breakout"]["entry"]
        data, end = full_market(entry)
        missing = dict(data, funding_checked=False)
        self.assertIsNone(evaluate_shadow_outcome(entry, missing, end)["net_r"])
        ambiguous, _ = full_market(entry, ambiguous=True)
        result = evaluate_shadow_outcome(entry, ambiguous, end)
        self.assertEqual(result["status"], "ambiguous_path")
        self.assertIsNone(result["net_r"])
        self.assertIsNone(result["replay"]["net_r"])

    def test_complete_replay_includes_costs_and_known_funding(self):
        entry = observe(*self._args())["branches"]["pivot_breakout"]["entry"]
        data, end = full_market(entry)
        zero = evaluate_shadow_outcome(entry, data, end)
        self.assertEqual(zero["status"], "complete")
        self.assertLess(zero["net_r"], 1)
        data["funding"] = [{"fundingTime": data["bars"][1]["close_time"], "markPrice": 110, "fundingRate": .001}]
        paid = evaluate_shadow_outcome(entry, data, end)
        self.assertLess(paid["net_r"], zero["net_r"])
        self.assertAlmostEqual(paid["net_pnl_usdt"], paid["net_r"] * paid["initial_price_risk_usdt"])

    def test_sparse_monitoring_is_not_counted_as_no_entry_or_complete_comparison(self):
        result = observe(*self._args())
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "shadow.sqlite3"
            record_shadow_observation(path, result)
            report = shadow_report(path, now_ms=20 * BAR_MS)
            self.assertEqual(report["complete_paired_plans"], 0)
            self.assertEqual(report["incomplete_coverage_plans"], 1)
            self.assertIsNone(report["variants"]["pivot_breakout"]["mean_net_r"])
            self.assertIsNone(report["portfolio_drawdown"])

    def test_paired_portfolio_sums_concurrent_marks_fees_and_funding_and_keeps_missing_marks_unknown(self):
        with tempfile.TemporaryDirectory() as folder:
            db_path = Path(folder) / "entry_timing_shadow.sqlite3"
            mark_path = Path(folder) / "research_nav.sqlite3"
            inputs, marks = {}, []
            for symbol in ("AAAUSDT", "BBBUSDT"):
                candidate, bars, depth, quote, now = fixture()
                candidate.update(plan_id=symbol, symbol=symbol, armed_utc=iso(4 * BAR_MS),
                                 expires_utc=iso(5 * BAR_MS))
                observation = observe(candidate, bars, depth, quote, now)
                record_shadow_observation(db_path, observation)
                entry = observation["branches"]["pivot_breakout"]["entry"]
                market, end = full_market(entry)
                # Mark and contract closes differ so accidental use of traded prices fails this test.
                first_bar = market["bars"][0]
                mark = dict(first_bar, close=94, low=93)
                market["funding"] = [{"fundingTime": mark["close_time"] + 1, "markPrice": 110, "fundingRate": .001}]
                inputs[entry["shadow_id"]] = market
                marks.append((symbol, "marks", mark["open_time"], json.dumps(mark)))
            with sqlite3.connect(mark_path) as db:
                db.execute("CREATE TABLE market_bars(symbol,kind,open_ms,payload,PRIMARY KEY(symbol,kind,open_ms))")
                db.executemany("INSERT INTO market_bars VALUES(?,?,?,?)", marks)
            report = shadow_report(db_path, now_ms=end, market_inputs=inputs)
            baseline, breakout = [report["variants"][name] for name in ("retest_baseline", "pivot_breakout")]
            self.assertEqual(report["complete_paired_plans"], 2)
            self.assertEqual(report["research_risk_caps_usdt"], [5.0])
            self.assertEqual(baseline["portfolio_max_drawdown_usdt"], 0)
            self.assertEqual(baseline["net_r_per_complete_paired_plan"], 0)
            self.assertEqual(baseline["net_pnl_usdt"], 0)
            self.assertIsNone(baseline["mean_net_r"])
            self.assertEqual(report["paired_plan_net_r_difference"], breakout["mean_net_r"])
            self.assertEqual(breakout["portfolio_peak_open_positions"], 2)
            qty, price = entry["recommended_quantity"], entry["simulated_entry_price"]
            expected_loss = 2 * qty * (price - 94 + price * .0005 + 110 * .001)
            self.assertAlmostEqual(breakout["portfolio_max_drawdown_usdt"], expected_loss)
            self.assertAlmostEqual(breakout["portfolio_max_drawdown_pct"], expected_loss / 10000 * 100)
            self.assertAlmostEqual(breakout["portfolio_ending_equity_usdt"], 10000 + breakout["net_pnl_usdt"])
            with sqlite3.connect(mark_path) as db:
                db.execute("DELETE FROM market_bars WHERE symbol='BBBUSDT'")
            missing = shadow_report(db_path, now_ms=end, market_inputs=inputs)
            row = missing["variants"]["pivot_breakout"]
            self.assertIsNone(row["portfolio_max_drawdown_usdt"])
            self.assertIsNone(row["portfolio_max_drawdown_pct"])
            self.assertEqual(row["portfolio_drawdown_reason"], "INCOMPLETE_MARK_PATH")
            self.assertIsNone(missing["portfolio_drawdown"])
            self.assertEqual(missing["paired_plan_net_r_difference"], report["paired_plan_net_r_difference"])

    def test_ambiguous_exit_is_excluded_from_both_branches_of_comparison(self):
        candidate, bars, depth, quote, now = fixture()
        candidate.update(armed_utc=iso(4 * BAR_MS), expires_utc=iso(5 * BAR_MS))
        observation = observe(candidate, bars, depth, quote, now)
        entry = observation["branches"]["pivot_breakout"]["entry"]
        market, end = full_market(entry, ambiguous=True)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "entry_timing_shadow.sqlite3"
            record_shadow_observation(path, observation)
            report = shadow_report(path, now_ms=end, market_inputs={entry["shadow_id"]: market})
            self.assertEqual(report["complete_paired_plans"], 0)
            self.assertIsNone(report["paired_plan_net_r_difference"])
            for row in report["variants"].values():
                self.assertIsNone(row["net_r_per_complete_paired_plan"])
                self.assertIsNone(row["portfolio_max_drawdown_usdt"])
            earlier = shadow_report(path, now_ms=now-1)
            self.assertEqual(earlier["plans"], 0)

    def test_failed_quote_slot_is_not_a_complete_no_entry_observation(self):
        candidate, candles, depth, quote, now = fixture()
        candidate.update(armed_utc=iso(4 * BAR_MS), expires_utc=iso(5 * BAR_MS))
        depth["T"] = now - 16000
        result = observe(candidate, candles, depth, quote, now)
        self.assertFalse(result["input_quality_valid"])
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "shadow.sqlite3"
            record_shadow_observation(path, result)
            report = shadow_report(path, now_ms=6 * BAR_MS)
            self.assertEqual(report["complete_paired_plans"], 0)
            self.assertEqual(report["incomplete_coverage_plans"], 1)

    def test_missing_sizing_inputs_remain_unknown(self):
        for field in ("risk_budget_usdt", "base_notional_cap_usdt", "futures_step_size"):
            candidate, candles, depth, quote, now = fixture()
            candidate.pop(field)
            result = observe(candidate, candles, depth, quote, now)
            self.assertFalse(result["input_quality_valid"])
            self.assertFalse(result["branches"]["pivot_breakout"]["eligible"])

    @staticmethod
    def _args():
        candidate, candles, depth, quote, now = fixture()
        return candidate, candles, depth, quote, now


if __name__ == "__main__":
    unittest.main()
