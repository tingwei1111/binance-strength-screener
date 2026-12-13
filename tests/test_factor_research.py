import json
from datetime import datetime, timezone
import sqlite3
import unittest

from factor_research import build_factor_report
from research_store import HORIZONS, SCHEMA, utc_from_ms


START = 1767225600000


class FactorResearchTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript(SCHEMA)

    def add(self, run="a", n=20, *, mode="scheduled", bar=START, version="2.14.0",
            config="hash", regime="risk_on", execution="book", cost="cost", fee=10):
        quote = utc_from_ms(bar + 1500)
        generated = utc_from_ms(bar + 2000)
        self.db.execute("""INSERT INTO signal_runs VALUES
            (?,?,?,?,?,1,?,0,'fixture',?,4,?,'code',?)""",
            (run, utc_from_ms(bar - 1), generated, generated, regime, n, mode, version, config))
        for rank in range(1, n + 1):
            sym = f"S{rank:02d}"
            self.db.execute("""INSERT INTO signals
                (run_id,symbol,strength_rank,strength_score,old_vol_score,shadow_cvd_score,
                 alpha_raw_pct,long_candidate,quality_long_pick,open_quote_time_utc,
                 simulated_entry_price,execution_model_version)
                VALUES (?,?,?,?,?,?,?,0,0,?,100,?)""",
                (run, sym, rank, -.01 * rank, -rank, rank, 2 * rank, quote, execution))
            for h, bars in HORIZONS.items():
                self.db.execute("""INSERT INTO signal_outcomes
                    (run_id,symbol,horizon,horizon_bars,entry_time_utc,exit_time_utc,entry_price,
                     exit_price,gross_return_pct,mfe_pct,mae_pct,funding_cost_pct,fee_bps,
                     slippage_bps,net_return_pct,cost_model,execution_model_version,resolved_utc)
                    VALUES (?,?,?,?,?,?,100,?,?,0,0,?,?,1,?,?,?,?)""",
                    (run, sym, h, bars, quote, utc_from_ms(bar + 300000 * bars - 1),
                     100 - rank / 100, -rank / 100, -rank / 50, fee, rank / 100 - fee / 100,
                     cost, execution, utc_from_ms(bar + 300000 * bars)))

    def report(self):
        r = build_factor_report(self.db)
        json.dumps(r, allow_nan=False)
        self.assertIsNone(self.db.row_factory)
        self.assertIs(r["promotion_allowed"], False)
        return r

    def test_empty_or_unscheduled(self):
        self.add(mode="manual")
        r = self.report()
        self.assertEqual(r["status"], "no_data")
        self.assertEqual(r["cohorts"], [])

    def test_only_original_top50_net_returns_and_read_only(self):
        self.add(n=51)
        self.db.execute("PRAGMA query_only = ON")
        r = self.report()
        self.assertEqual(r["status"], "ok")
        self.assertEqual(r["coverage"]["valid_labels"], dict.fromkeys(HORIZONS, 50))
        self.assertEqual(r["coverage"]["quotes_before_generation"], 50)
        self.assertEqual({g["horizon"] for g in r["cohorts"]}, set(HORIZONS))
        for group in r["cohorts"]:
            f = group["factors"]
            self.assertAlmostEqual(f["old_volume"]["mean_ic"], -1)
            self.assertAlmostEqual(f["shadow_cvd"]["mean_ic"], 1)
            self.assertAlmostEqual(f["strength_cvd"]["mean_spread_pct"], .4)
            self.assertAlmostEqual(group["paired"]["mean_ic_delta"], 2)
            self.assertAlmostEqual(group["paired"]["mean_top_delta_pct"], .4)
            self.assertAlmostEqual(group["paired"]["mean_volume_score_correlation"], -1)

    def test_cohorts_and_run_weighting(self):
        self.add(n=50)
        self.add("b", bar=START + 14400000)
        self.add("c", config="other")
        self.add("d", version="other")
        self.add("e", bar=START + 28800000, regime="caution")
        self.add("f", bar=START + 43200000, execution="v2")
        self.add("g", bar=START + 57600000, cost="v2")
        self.add("h", bar=START + 72000000, fee=15)
        rows = self.report()["cohorts"]
        self.assertEqual(len(rows), 7 * 4)
        paired = [c for c in rows if c["runs"] == 2]
        self.assertEqual(len(paired), 4)
        self.assertAlmostEqual(paired[0]["paired"]["mean_top_delta_pct"], .25)

    def test_partial_outcomes_cannot_be_backfilled_by_rerun(self):
        self.add()
        self.add("b")
        self.db.execute("DELETE FROM signal_outcomes WHERE run_id='a' AND symbol='S01' AND horizon='24h'")
        r = self.report()
        self.assertEqual(r["status"], "incomplete_data")
        self.assertEqual(r["coverage"]["runs"], 1)
        self.assertEqual(r["coverage"]["valid_labels"]["24h"], 19)
        self.assertNotIn("24h", [g["horizon"] for g in r["cohorts"]])

    def test_mixed_costs_or_bad_times_do_not_enter_results(self):
        self.add()
        self.db.execute("UPDATE signal_outcomes SET fee_bps=25 WHERE symbol='S01' AND horizon='4h'")
        self.db.execute("UPDATE signal_outcomes SET exit_time_utc=entry_time_utc WHERE horizon='24h'")
        self.db.execute("UPDATE signal_outcomes SET entry_price=200 WHERE horizon='3d'")
        self.db.execute("UPDATE signal_outcomes SET net_return_pct=1e999 WHERE horizon='7d'")
        r = self.report()
        self.assertEqual(r["cohorts"], [])
        self.assertEqual(r["coverage"]["excluded_run_horizons"],
                         {"mixed_execution_or_cost": 1, "missing_or_invalid_mature_label": 3})

    def test_pending_is_distinct_from_missing_and_future_labels_are_hidden(self):
        self.add()
        def at(hours):
            return build_factor_report(self.db, now=datetime.fromtimestamp(
                START / 1000 + hours * 3600, timezone.utc))
        first = at(1)
        self.assertEqual(first["status"], "pending")
        self.assertEqual(first["cohorts"], [])
        self.assertEqual(first["coverage"]["pending_runs"], dict.fromkeys(HORIZONS, 1))
        later = at(5)
        self.assertEqual(later["status"], "ok")
        self.assertEqual([c["horizon"] for c in later["cohorts"]], ["4h"])
        self.assertEqual(later["coverage"]["valid_labels"]["24h"], 0)

    def test_factor_correlation_uses_only_intersection_of_prior_names(self):
        self.add()
        self.snapshot("a", START + 1900, last_rank=12)
        self.add("b", bar=START + 14400000, regime="second")
        groups = {g["regime"]: g["factor_correlations"] for g in self.report()["cohorts"]}
        self.assertEqual(len(groups["risk_on"]), 1)
        pair = next(p for p in groups["second"] if p["left"] == "lagged_oi_change_24h_pct"
                    and p["right"] == "lagged_funding_24h_bps")
        self.assertEqual(pair["mean_names"], 12)
        self.assertEqual(pair["mean_rho"], -1)
        self.assertEqual(pair["mean_absolute_rho"], 1)

    def test_timestamp_precision_and_impossible_resolution(self):
        self.add()
        self.db.execute("UPDATE signals SET open_quote_time_utc='2026-01-01T00:00:01.500901Z'")
        self.db.execute("UPDATE signal_outcomes SET resolved_utc=entry_time_utc WHERE horizon='4h'")
        self.db.execute("UPDATE signal_outcomes SET quote_time_utc=exit_time_utc WHERE horizon='7d'")
        self.assertEqual(self.report()["coverage"]["complete_runs"], {"4h":0, "24h":1, "3d":1, "7d":0})

    def test_missing_capture_excludes_run(self):
        self.add()
        self.db.execute("UPDATE signals SET open_quote_time_utc=NULL WHERE symbol='S01'")
        r = self.report()
        self.assertEqual(r["coverage"]["quoted"], 19)
        self.assertFalse(r["cohorts"])

    def test_no_lookahead_or_duplicate_derivative_labels(self):
        self.add()
        for delay, sign in [(500, 1), (1900, -1)]:
            self.db.execute("""INSERT INTO derivative_snapshots
                (run_id,symbol,observed_utc,oi_change_24h_pct,funding_24h_bps,
                 crowding_reasons_json,data_complete,data_errors_json)
                SELECT run_id,symbol,?,strength_rank * ?,strength_rank * ?,'[]',1,'[]' FROM signals""",
                (utc_from_ms(START + delay), sign, -sign))
        f = self.report()["cohorts"][0]["factors"]
        self.assertEqual(f["oi_change_24h_pct"]["mean_ic"], 1)
        self.assertEqual(f["funding_24h_bps"]["mean_ic"], -1)
        self.db.execute("DELETE FROM derivative_snapshots WHERE oi_change_24h_pct > 0")
        f = self.report()["cohorts"][0]["factors"]
        self.assertIsNone(f["oi_change_24h_pct"]["mean_ic"])

    def test_tied_cutoff_and_incomplete_scores(self):
        self.add()
        self.db.execute("UPDATE signals SET shadow_cvd_score=10.5 WHERE strength_rank IN (10,11)")
        self.db.execute("UPDATE signals SET old_vol_score=NULL WHERE strength_rank=1")
        g = self.report()["cohorts"][0]
        self.assertAlmostEqual(g["factors"]["shadow_cvd"]["mean_top_net_pct"], .0545)
        self.assertIsNone(g["paired"]["mean_ic_delta"])
        self.assertEqual(g["factors"]["strength_cvd"]["ic_runs"], 0)

    def test_optional_closed_bar_columns_and_missing_coverage(self):
        self.add()
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(signals)")}
        for field in ("volume_acceleration", "atr_compression", "breakout_quality", "cost_efficiency"):
            if field not in columns:
                self.db.execute(f"ALTER TABLE signals ADD COLUMN {field} REAL")
            self.db.execute(f"UPDATE signals SET {field} = strength_rank")
        self.db.execute("UPDATE signals SET atr_compression=NULL WHERE symbol='S01'")
        f = self.report()["cohorts"][0]["factors"]
        self.assertEqual(f["cost_efficiency"]["mean_ic"], 1)
        self.assertIsNone(f["atr_compression"]["mean_ic"])

    def test_ineligible_cohort_and_time_reversal(self):
        self.add(config="unknown")
        self.add("b", bar=START + 14400000)
        self.db.execute("UPDATE signal_runs SET recorded_utc=signal_bar_close_utc WHERE run_id='b'")
        r = self.report()
        self.assertEqual(r["coverage"]["excluded_run_horizons"],
                         {"unknown_cohort": 4, "invalid_run_time": 4})
        self.assertFalse(r["cohorts"])

    def snapshot(self, run, observed, sign=1, last_rank=20):
        self.db.execute("""INSERT INTO derivative_snapshots
            (run_id,symbol,observed_utc,oi_change_24h_pct,funding_24h_bps,
             crowding_reasons_json,data_complete,data_errors_json)
            SELECT run_id,symbol,?,strength_rank * ?,strength_rank * ?,'[]',1,'[]'
            FROM signals WHERE run_id=? AND strength_rank<=?""",
            (utc_from_ms(observed), sign, -sign, run, last_rank))

    def test_lagged_snapshots_use_covered_names_only_and_expire(self):
        self.add()
        self.snapshot("a", START + 1900, last_rank=17)
        self.add("b", bar=START + 8 * 3600000, regime="second")
        self.add("c", bar=START + 12 * 3600000, regime="third")
        self.add("d", bar=START + 4 * 3600000, regime="other", config="different")
        groups = {r["regime"]: r["factors"] for r in self.report()["cohorts"]}
        for regime in ("risk_on", "third", "other"):
            self.assertIsNone(groups[regime]["lagged_oi_change_24h_pct"]["mean_ic"])
        f = groups["second"]
        self.assertEqual(f["lagged_oi_change_24h_pct"]["mean_ic"], 1)
        self.assertEqual(f["lagged_funding_24h_bps"]["mean_ic"], -1)
        self.assertEqual(f["lagged_oi_change_24h_pct"]["mean_names"], 17)
        self.assertIsNone(f["lagged_oi_change_24h_pct"]["mean_top_net_pct"])

    def test_lagged_snapshots_use_latest_first_run_recorded_by_close(self):
        self.add()
        self.snapshot("a", START + 1900)
        self.add("b", bar=START + 14400000)
        self.snapshot("b", START + 14401900, sign=-1)
        self.add("c", bar=START + 28800000, regime="now")
        self.add("z", bar=START + 14400000)
        self.snapshot("z", START + 14401900)
        def now_ic():
            g = next(g for g in self.report()["cohorts"] if g["regime"] == "now")
            return g["factors"]["lagged_oi_change_24h_pct"]["mean_ic"]
        self.assertEqual(now_ic(), -1)
        self.db.execute("UPDATE signal_runs SET recorded_utc=? WHERE run_id='b'",
                        (utc_from_ms(START + 28800001),))
        self.assertEqual(now_ic(), 1)

    def test_tiny_ledger(self):
        self.add(n=2)
        self.assertEqual(self.report()["coverage"]["excluded_run_horizons"], {"too_few_symbols": 4})
        self.add("b", bar=START + 14400000, n=3)
        g = self.report()["cohorts"][0]
        self.assertEqual(g["paired"]["mean_ic_delta"], 2)
        self.assertIsNone(g["paired"]["mean_top_delta_pct"])


if __name__ == "__main__":
    unittest.main()
