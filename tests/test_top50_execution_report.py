from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from pipeline_utils import canonical_sha256
from top50_execution_report import build_execution_report, render_execution_report, write_execution_report


class Top50ExecutionReportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.data = Path(self.temp.name) / "data"
        (self.data / "execution/logs").mkdir(parents=True)
        self.now = datetime(2026, 10, 28, 14, tzinfo=timezone.utc)
        self.row = {"plan_id": "p1", "strategy_version": "2.12.0", "symbol": "BABYUSDT",
                    "execution_ready": True, "status": "READY"}
        self.sid = canonical_sha256({key: self.row[key] for key in ("plan_id", "strategy_version", "symbol")} | {"side": "BUY"})
        self.save("pending_execution.json", {"candidates": [self.row]})
        self.save("execution_ready.json", {"checked_utc": self.stamp(), "ready_count": 1, "candidates": [self.row]})
        self.save("trade_signals.json", {"status": "published", "rejected": []})
        self.save("execution/status.json", {"as_of": self.stamp(), "state": "ok", "mode": "testnet",
            "halted": False, "decisions": [], "config": {"mode": "testnet", "leverage": 10, "max_risk_usdt": "5"}})
        self.log([])
        with sqlite3.connect(self.data / "signal_lifecycle.sqlite3") as conn:
            conn.execute("CREATE TABLE entry_observations(observation_id TEXT,signal_id TEXT,at TEXT,payload TEXT)")
        with sqlite3.connect(self.data / "execution/ledger.sqlite3") as conn:
            conn.executescript("""
                CREATE TABLE execution_signals(mode TEXT,signal_id TEXT,status TEXT,signal_json TEXT,runtime_json TEXT,created_at TEXT,updated_at TEXT);
                CREATE TABLE execution_orders(client_id TEXT,mode TEXT,signal_id TEXT,kind TEXT,response_json TEXT,status TEXT,created_at TEXT,updated_at TEXT);
            """)

    def stamp(self, seconds=0):
        return (self.now + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")

    def test_healthy_process_does_not_hide_halted_entries(self):
        self.save("execution/status.json", {"as_of": self.stamp(), "state": "ok",
                  "mode": "testnet", "halted": True, "config": {}})
        report = self.build()
        self.assertTrue(report["service"]["halted"])
        self.assertIn("暫停開新倉", render_execution_report(report))

    def test_testnet_session_reports_only_the_configured_period(self):
        start = self.stamp(-3600)
        status = {"as_of": self.stamp(), "mode": "testnet", "state": "ok",
                  "config": {"session_started_at": start, "simulated_capital_usdt": "100"},
                  "session_pnl": {"started_at": start, "initial_capital_usdt": "100",
                                  "reconciled_trade_count": 1, "unsettled_count": 0,
                                  "settled_fees_usdt": "0.02", "settled_funding_usdt": "-0.01",
                                  "settled_net_pnl_usdt": "0.77", "settled_balance_usdt": "100.77"}}
        self.save("execution/status.json", status)
        report = self.build()
        self.assertEqual(report["testnet_session_pnl"]["settled_net_pnl_usdt"], "0.77")
        self.assertIn("100.0000 | 0.0200 | -0.0100 | 0.7700 | 100.7700", render_execution_report(report))
        status["session_pnl"]["started_at"] = self.stamp(-7200)
        self.save("execution/status.json", status)
        self.assertIsNone(self.build()["testnet_session_pnl"])

    def save(self, name, payload):
        (self.data / name).write_text(json.dumps(payload))

    def log(self, decisions):
        with (self.data / "execution/logs/service.stdout.log").open("w") as out:
            for index, decision in enumerate(decisions):
                out.write(json.dumps({"at": self.stamp(-30 + index), "mode": "testnet", "decisions": [decision]}) + "\n")
            out.write(json.dumps({"at": self.stamp(), "mode": "testnet", "decisions": []}) + "\n")

    def history(self, row=None, seconds=-60):
        with sqlite3.connect(self.data / "signal_lifecycle.sqlite3") as conn:
            conn.execute("INSERT INTO entry_observations VALUES(?,?,?,?)",
                         (self.stamp(seconds), "lifecycle1", self.stamp(seconds), json.dumps(row or self.row)))

    def order(self, sid, *, mode="testnet", source="screener", test_only=False,
              response=None, status="PREPARED", runtime=None):
        with sqlite3.connect(self.data / "execution/ledger.sqlite3") as conn:
            conn.execute("INSERT INTO execution_signals VALUES(?,?,?,?,?,?,?)", (mode, sid, "OPEN",
                json.dumps({"source": source, "test_only": test_only, "symbol": "BABYUSDT"}),
                json.dumps(runtime or {}), self.stamp(-120), self.stamp()))
            conn.execute("INSERT INTO execution_orders VALUES(?,?,?,?,?,?,?,?)", ("entry-" + sid, mode,
                sid, "entry", json.dumps(response) if response is not None else None, status,
                self.stamp(-120), self.stamp()))

    def build(self, **kwargs):
        return build_execution_report(self.data, now=self.now, **kwargs)

    def test_ready_history_separates_approved_versions_and_excludes_incompatible_rows(self):
        for version in ("2.12.0", "2.16.0", "2.15.0", "2.17.0"):
            self.history(dict(self.row, strategy_version=version))
        self.history(dict(self.row, lifecycle={"strategy_version": "2.16.0"}))
        bad = dict(self.row, strategy_version="2.17.0")
        self.save("execution_ready.json", {"checked_utc": self.stamp(), "ready_count": 1, "candidates": [bad]})
        report = self.build()["research"]
        self.assertEqual(report["historical_ready_by_strategy"], {"2.12.0": 1, "2.16.0": 1})
        self.assertEqual(report["current_ready_count"], 0)
        self.assertEqual(len({r["signal_id"] for r in report["history"]}), 2)

    def test_coverage_uses_supported_archive_version_and_excludes_mixed_candidates(self):
        from tests.test_candidate_monitor_gaps import CandidateMonitorGapTests
        fixture = CandidateMonitorGapTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        for i, version in enumerate(("2.16.0", "2.17.0", "2.16.0"), 1):
            run = f"archive-{i}"
            fixture.snapshot(run, i*900, ["ABCUSDT"])
            path = next((fixture.root / "history").rglob(f"{run}/pending_execution.json"))
            payload = json.loads(path.read_bytes())
            payload["strategy_versions"]["strategy_version"] = version
            payload["candidates"][0]["strategy_version"] = version if i < 3 else "2.12.0"
            raw = json.dumps(payload).encode()
            path.write_bytes(raw)
            manifest = fixture.root / "pipeline_postprocess" / run / "job.json"
            job = json.loads(manifest.read_bytes())
            job["published_artifacts"][path.name] = {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
            manifest.write_text(json.dumps(job))
        report = fixture.report([])
        self.assertEqual(report["verified_archives"], 1)
        self.assertEqual(report["invalid_archives"], 1)
        self.assertEqual(report["candidate_evidence_slots"], 1)

    def test_empty_latest_decisions_preserve_history_and_deduplicate(self):
        self.history(seconds=-120)
        self.history(seconds=-60)
        self.log([{"signal_id": self.sid, "result": "STOP_TOO_FAR_FOR_LEVERAGE"}] * 3
                 + [{"signal_id": self.sid, "result": "SPREAD_LIMIT"}])
        result = self.build()
        self.assertEqual(result["research"]["historical_ready_signals"], 1)
        self.assertEqual(result["research"]["history"][0]["observations"], 2)
        self.assertEqual(result["execution"]["observed_blocked_signals"], 1)
        groups = result["execution"]["decision_groups"]
        self.assertEqual(len(groups), 2)
        self.assertEqual(sorted(g["poll_observations"] for g in groups), [1, 3])
        row, = result["execution"]["signal_reviews"]
        self.assertIsNone(row["spread"]["actual_bps"])
        self.assertIsNone(row["spread"]["limit_bps"])
        self.assertEqual(render_execution_report(result).count(self.sid[:12]), 1)
        self.assertIn("未記錄", render_execution_report(result))

    def test_report_groups_both_guards_and_preserves_the_limits_at_observation(self):
        self.history()
        self.log([{"signal_id": self.sid, "result": "SPREAD_LIMIT",
                   "execution_compatibility": {"spread_bps": "30.15", "max_spread_bps": "19"}},
                  {"signal_id": self.sid, "result": "STOP_TOO_FAR_FOR_LEVERAGE",
                   "execution_compatibility": {"stop_distance_pct": "5.52", "allowed_stop_distance_pct": "2.5",
                                               "spread_bps": "1.25", "max_spread_bps": "20"}},
                  {"signal_id": self.sid, "result": "SPREAD_LIMIT",
                   "execution_compatibility": {"spread_bps": "22.1", "max_spread_bps": "20.5"}}])
        report = self.build()
        row, = report["execution"]["signal_reviews"]
        self.assertEqual(row["spread"]["actual_bps"], "22.1")
        self.assertEqual(row["spread"]["limit_bps"], "20.5")
        self.assertEqual(row["stop"]["actual_pct"], "5.52")
        self.assertEqual(row["stop"]["limit_pct"], "2.5")
        text = render_execution_report(report)
        self.assertEqual(text.count(self.sid[:12]), 1)
        self.assertIn("5.52／2.50", text)
        self.assertIn("22.10／20.50", text)
        self.assertIn("價差超過限制 ×2", text)

    def test_claimed_rejection_uses_the_persisted_diagnostic(self):
        runtime = {"reason": "SPREAD_LIMIT", "execution_compatibility": {"spread_bps": "29", "max_spread_bps": "22"}}
        with sqlite3.connect(self.data / "execution/ledger.sqlite3") as conn:
            conn.execute("INSERT INTO execution_signals VALUES(?,?,?,?,?,?,?)", ("testnet", self.sid, "REJECTED",
                         json.dumps({"source": "screener", "test_only": False, "symbol": "BABYUSDT"}),
                         json.dumps(runtime), self.stamp(-120), self.stamp()))
        self.log([{"signal_id": self.sid, "result": "REJECTED"}])
        report = self.build()
        row, = report["execution"]["signal_reviews"]
        self.assertEqual(row["spread"]["actual_bps"], "29")
        self.assertEqual(row["results"][0]["status"], "REJECTED")
        self.assertEqual(report["execution"]["observed_blocked_signals"], 1)
        self.assertEqual(report["execution"]["ledger_counts_cumulative"]["testnet_entry_intents"], 0)

    def test_ready_without_a_logged_decision_keeps_unicode_symbol(self):
        self.history({**self.row, "symbol": "幣安人生USDT"})
        report = self.build()
        row, = report["execution"]["signal_reviews"]
        self.assertEqual(row["symbol"], "幣安人生USDT")
        self.assertEqual(row["results"], [])
        self.assertIsNone(row["mode"])
        self.assertIn("尚無可歸屬的執行判斷", render_execution_report(report))

    def test_shadow_report_uses_dynamic_assumptions_and_common_denominator(self):
        self.save("execution/status.json", {"as_of": self.stamp(), "state": "ok", "mode": "testnet",
                  "config": {"leverage": 20, "max_risk_usdt": "7"}})
        shadow = {"source_status": "available", "plans": 9, "complete_paired_plans": 8, "incomplete_coverage_plans": 1,
                  "research_assumed_leverages": ["1.5"], "research_risk_caps_usdt": [4.5], "portfolio_initial_cash_usdt": 10000,
                  "portfolio_drawdown": {"retest_baseline": 0, "pivot_breakout": 1.25},
                  "paired_plan_net_r_difference": 0.125, "variants": {"pivot_breakout": {
                      "complete_paired_trades": 2, "mean_net_r": 0.5, "net_r_per_complete_paired_plan": 0.125,
                      "portfolio_drawdown_status": "complete", "portfolio_max_drawdown_usdt": 1.25,
                      "portfolio_max_drawdown_pct": 0.0125}}}
        report = self.build(shadow_summary=shadow)
        self.assertEqual(report["shadow_summary"]["portfolio_drawdown"], shadow["portfolio_drawdown"])
        text = render_execution_report(report)
        for expected in ("20 倍", "7 USDT", "1.5 倍", "4.5 USDT", "0.1250R", "1.25／0.0125%", "完整配對 8 個", "資料未確認"):
            self.assertIn(expected, text)
        self.assertNotIn("10 倍", text)
        self.assertIn("影子資料未確認", render_execution_report(self.build(shadow_summary={"source_status": "unavailable"})))

    def test_intent_submission_fill_and_paper_are_separate(self):
        self.order("intent")
        self.order("false-filled", response={"orderId": 0, "executedQty": "2"}, status="FILLED")
        self.order("partial", response={"orderId": 123, "executedQty": "0.25"}, status="EXPIRED")
        self.order("accepted", response={"orderId": 124, "executedQty": "0"}, status="NEW")
        self.order("smoke", source="smoke", test_only=True, response={"orderId": 125, "executedQty": "1"}, status="FILLED")
        self.order("paper", mode="paper", response={"orderId": 126, "executedQty": "1"}, status="FILLED")
        counts = self.build()["execution"]["ledger_counts_cumulative"]
        self.assertEqual(counts["testnet_entry_intents"], 4)
        self.assertEqual(counts["testnet_confirmed_submissions"], 2)
        self.assertEqual(counts["testnet_submission_unconfirmed"], 2)
        self.assertEqual(counts["testnet_confirmed_filled_signals"], 1)
        self.assertEqual(counts["paper_entry_intents"], 1)
        self.assertEqual(counts["excluded_test_or_other_signals"], 1)

    def test_filled_status_or_runtime_quantity_alone_is_not_exchange_fill(self):
        self.order("not-evidence", status="FILLED", runtime={"quantity": "100", "fills": [{"qty": "100"}]})
        counts = self.build()["execution"]["ledger_counts_cumulative"]
        self.assertEqual(counts["testnet_confirmed_filled_orders"], 0)
        self.assertEqual(counts["testnet_submission_unconfirmed"], 1)

    def test_exchange_rejection_and_invalid_order_id_are_not_fills(self):
        self.order("exchange-no", response={"code": -1013, "msg": "invalid"}, status="REJECTED")
        self.order("bad-id", response={"orderId": "not-an-exchange-id", "executedQty": "1"}, status="FILLED")
        counts = self.build()["execution"]["ledger_counts_cumulative"]
        self.assertEqual(counts["testnet_exchange_rejected_orders"], 1)
        self.assertEqual(counts["testnet_submission_unconfirmed"], 1)
        self.assertEqual(counts["testnet_confirmed_filled_orders"], 0)

    def test_timeout_transport_and_query_errors_keep_intent_outcome_unknown(self):
        for sid, response in {
            "unexpected-response": {"code": -1006},
            "timeout": {"code": -1007, "orderId": 123, "executedQty": "4"},
            "unknown-order-query": {"code": -2013},
            "server-error": {"code": -1013, "http_status": 503},
            "ambiguous": {"code": -2010, "ambiguous": True},
            "transport": None,
        }.items():
            self.order(sid, response=response, status="ENTRY_UNKNOWN")
        self.order("denied", response={"orderId": 91, "status": "REJECTED", "executedQty": "0"})
        counts = self.build()["execution"]["ledger_counts_cumulative"]
        self.assertEqual(counts["testnet_submission_unconfirmed"], 6)
        self.assertEqual(counts["testnet_exchange_rejected_orders"], 1)
        self.assertEqual(counts["testnet_confirmed_submissions"], 1)
        self.assertEqual(counts["testnet_confirmed_filled_signals"], 0)

    def test_canceled_order_keeps_maximum_cumulative_fill_from_matching_receipts(self):
        self.order("match", response={"orderId": 10, "status": "CANCELED"}, status="CANCELED")
        self.order("mismatch", response={"orderId": 11, "status": "CANCELED"})
        self.order("unknown", response={"status": "CANCELED"})
        with sqlite3.connect(self.data / "execution/ledger.sqlite3") as conn:
            conn.execute("CREATE TABLE execution_events(mode TEXT, signal_id TEXT, event_type TEXT, details_json TEXT)")
            def update(sid, exchange_id, quantity, *, mode="testnet", client=None, kind="entry", response_client=None):
                response = {"orderId": exchange_id, "executedQty": quantity, "status": "PARTIALLY_FILLED"}
                if response_client:
                    response["clientOrderId"] = response_client
                conn.execute("INSERT INTO execution_events VALUES (?,?,?,?)", (mode, sid, "ORDER_UPDATED",
                    json.dumps({"kind": kind, "client_id": client or "entry-" + sid, "response": response})))
            update("match", "10", ".4")
            update("match", 10, ".3")
            update("match", 10, "7", mode="paper")
            update("match", 10, "8", client="entry-someone")
            update("other", 10, "9", client="entry-match")
            update("match", 10, "10", kind="exit")
            update("match", 10, "11", response_client="entry-other")
            update("mismatch", 10, "12")
            update("unknown", 18, "13")
        report = self.build()["execution"]
        by_id = {row["signal_id"]: row for row in report["entry_orders"]}
        self.assertEqual(by_id["match"]["executed_quantity"], "0.4")
        self.assertIsNone(by_id["mismatch"]["executed_quantity"])
        self.assertIsNone(by_id["unknown"]["executed_quantity"])
        counts = report["ledger_counts_cumulative"]
        self.assertEqual(counts["testnet_confirmed_filled_signals"], 1)
        self.assertEqual(counts["testnet_submission_unconfirmed"], 1)

    def test_blocked_counts_are_unique_across_modes_and_unknown_with_missing_identity_sources(self):
        self.history()
        self.log([{"signal_id": self.sid, "result": "SPREAD_LIMIT"}])
        with (self.data / "execution/logs/service.stdout.log").open("a") as source:
            source.write(json.dumps({"at": self.stamp(), "mode": "paper",
                "decisions": [{"signal_id": self.sid, "result": "SPREAD_LIMIT"}]}) + "\n")
        report = self.build()["execution"]
        self.assertEqual(len(report["signal_reviews"]), 2)
        self.assertEqual(report["observed_blocked_signals"], 1)
        (self.data / "execution/ledger.sqlite3").unlink()
        self.log([{"signal_id": "no-identity", "result": "SPREAD_LIMIT"}])
        report = self.build()
        self.assertIsNone(report["execution"]["observed_blocked_signals"])
        self.assertEqual(report["execution"]["attributable_blocked_signals"], 0)
        self.assertIn("無法對應", render_execution_report(report))

    def test_missing_sources_are_unknown_not_zero_and_never_created(self):
        absent = Path(self.temp.name) / "not-there"
        report = build_execution_report(absent, now=self.now)
        self.assertFalse(absent.exists())
        self.assertIsNone(report["research"]["historical_ready_signals"])
        self.assertIsNone(report["execution"]["observed_blocked_signals"])
        self.assertIsNone(report["execution"]["ledger_counts_cumulative"]["testnet_confirmed_filled_signals"])
        self.assertIn("資料未確認", render_execution_report(report))

    def test_secrets_and_raw_network_errors_are_not_rendered(self):
        self.save("execution/status.json", {"as_of": self.stamp(), "mode": "testnet", "api_key": "SECRET1",
            "config": {"leverage": 10, "max_risk_usdt": "5", "token": "SECRET2"}, "reason": "https://x/?signature=SECRET3"})
        self.row["execution_compatibility"] = {"stop_distance_pct": "7", "reason": "STOP_TOO_FAR_FOR_LEVERAGE", "secret": "SECRET4"}
        self.save("pending_execution.json", {"candidates": [self.row]})
        self.log([{"signal_id": self.sid, "result": "https://x/?signature=SECRET5", "token": "SECRET6"}])
        result = self.build(compatibility={"status": "blocked", "signature": "SECRET7"})
        output = json.dumps(result) + render_execution_report(result)
        self.assertNotIn("SECRET", output)
        self.assertNotIn("https://x", output)
        self.assertEqual(result["execution"]["decision_groups"][0]["reason"], "UNCLASSIFIED_RESULT")

    def test_missing_or_stale_snapshot_is_not_current_authority(self):
        self.save("execution/status.json", {"as_of": self.stamp(-121), "mode": "testnet", "config": {}})
        self.save("execution_ready.json", {"checked_utc": self.stamp(-961), "ready_count": 1, "candidates": [self.row]})
        report = self.build()
        self.assertTrue(report["service"]["status_stale"])
        self.assertTrue(report["research"]["current_snapshot_stale"])
        self.assertFalse(report["can_authorize_execution"])
        self.assertIn("快照過時", render_execution_report(report))

    def test_report_reads_without_changing_ledger(self):
        self.order("known", response={"orderId": 1, "executedQty": "0"})
        path = self.data / "execution/ledger.sqlite3"
        before = hashlib.sha256(path.read_bytes()).hexdigest()
        self.build()
        self.assertEqual(before, hashlib.sha256(path.read_bytes()).hexdigest())

    def test_invalid_ready_source_is_unknown_not_confirmed_zero(self):
        for payload in ({}, {"candidates": None}, {"candidates": [], "ready_count": 1, "checked_utc": self.stamp()}):
            with self.subTest(payload=payload):
                self.save("execution_ready.json", payload)
                report = self.build()
                self.assertIsNone(report["research"]["current_ready_count"])
                self.assertFalse(report["source_health"]["ready"]["available"])
        self.save("execution_ready.json", {"candidates": [], "ready_count": 0, "checked_utc": self.stamp()})
        self.assertEqual(self.build()["research"]["current_ready_count"], 0)

    def test_smoke_unknown_and_wrong_window_decisions_do_not_become_strategy(self):
        self.log([{"signal_id": "smoke", "result": "OPEN"}, {"signal_id": self.sid, "result": "OPEN"}])
        path = self.data / "execution/logs/service.stdout.log"
        with path.open("a") as out:
            out.write(json.dumps({"at": self.stamp(-8 * 86400), "mode": "testnet", "decisions": [{"signal_id": self.sid, "result": "SPREAD_LIMIT"}]}) + "\n")
            out.write("truncated line\n")
        report = self.build()
        self.assertEqual(report["execution"]["observed_blocked_signals"], 0)
        self.assertEqual(report["source_health"]["decision_log"]["unclassified_or_test_observations"], 1)
        self.assertEqual(report["source_health"]["decision_log"]["malformed_rows"], 1)

    def test_candidate_risk_summary_and_decision_metrics_are_allowlisted(self):
        risk = {"policy_version": "execution-risk-v1", "status": "blocked", "configured_leverage": 10,
                "stop_distance_pct": "7.08", "maximum_leverage_by_stop_rule": 7, "risk_cap_usdt": "5",
                "reason": "STOP_TOO_FAR_FOR_LEVERAGE", "can_authorize_execution": False,
                "source": {"as_of": self.stamp(), "config": {"secret": "NO"}},
                "scenarios": [{"configured_leverage": 3, "stop_rule_pass": True, "secret": "NO"}]}
        self.save("pending_execution.json", {"candidates": [{**self.row, "execution_compatibility": risk}]})
        self.log([{"signal_id": self.sid, "result": "STOP_TOO_FAR_FOR_LEVERAGE", "execution_compatibility": risk}])
        report = self.build()
        self.assertEqual(report["research"]["current_candidates"][0]["execution_compatibility"]["maximum_leverage_by_stop_rule"], 7)
        self.assertNotIn("secret", json.dumps(report))
        self.assertIn("7.08", render_execution_report(report))
        self.assertEqual(report["execution"]["decision_groups"][0]["execution_compatibility"]["risk_cap_usdt"], "5")

    def test_explicit_writer_only_writes_requested_outputs(self):
        output = Path(self.temp.name) / "output"
        report = write_execution_report(self.data, output / "report.json", output / "report.md", now=self.now)
        self.assertEqual(json.loads((output / "report.json").read_text())["schema_version"], report["schema_version"])
        self.assertIn("Top50 訂單阻礙報告", (output / "report.md").read_text())
        self.assertFalse((self.data / "top50_execution_report.json").exists())

    def test_risk_override_and_shadow_summary_do_not_modify_live_pending(self):
        pending = self.data / "pending_execution.json"
        before = pending.read_bytes()
        shadow = {"schema_version": "pivot-breakout-shadow-v1", "shadow_only": True,
                  "can_authorize_execution": False, "plans": 2, "complete_paired_plans": 0,
                  "net_performance_status": "awaiting_complete_paired_evidence",
                  "variants": {"retest_baseline": {"observed_eligible_plans": 0, "complete_paired_trades": 0,
                                                     "mean_net_r": None, "last_reason_counts": {"WAITING": 2}},
                               "pivot_breakout": {"observed_eligible_plans": 1, "complete_paired_trades": 0,
                                                    "mean_net_r": None, "last_reason_counts": {"READY": 1}}},
                  "outcomes": [{"status": "incomplete_data", "reason": "FUNDING_OR_PRICE_COVERAGE_INCOMPLETE",
                                "private_input": "SECRET"}]}
        report = self.build(risk_previews={"p1": {"stop_distance_pct": "7.08", "configured_leverage": 10,
            "maximum_leverage_by_stop_rule": 7, "status": "blocked"}}, shadow_summary=shadow)
        self.assertEqual(pending.read_bytes(), before)
        self.assertEqual(report["research"]["current_candidates"][0]["execution_compatibility"]["stop_distance_pct"], "7.08")
        text = render_execution_report(report)
        self.assertIn("收盤突破即觸發", text)
        self.assertIn("FUNDING_OR_PRICE_COVERAGE_INCOMPLETE", text)
        self.assertNotIn("SECRET", json.dumps(report))


if __name__ == "__main__":
    unittest.main()
