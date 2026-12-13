import json
import os
import sqlite3
import stat
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from threading import Barrier

from execution_ledger import ExecutionLedger


class ExecutionLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "execution.sqlite3"
        self.ledger = ExecutionLedger(self.path)
        self.signal = {"signal_id": "plan-1", "symbol": "BTCUSDT", "version": "2.12.0",
                       "quantity": Decimal("0.00100000000000000001")}

    def test_claim_is_atomic_across_independent_instances(self):
        workers = 12
        barrier = Barrier(workers)

        def attempt(_):
            ledger = ExecutionLedger(self.path)
            barrier.wait(timeout=15)
            return ledger.claim("testnet", self.signal)

        with ThreadPoolExecutor(max_workers=workers) as executor:
            claims = list(executor.map(attempt, range(workers)))
        self.assertEqual(sum(claims), 1)
        self.assertEqual(len(self.ledger.list("testnet")), 1)
        self.assertEqual(len(self.ledger.export("testnet")["events"]), 1)

    def test_restart_deduplicates_without_replacing_the_signal(self):
        self.assertTrue(self.ledger.claim("paper", self.signal))
        self.ledger.update("paper", "plan-1", status="CLOSED", realized_pnl=Decimal("2.30"))
        restarted = ExecutionLedger(self.path)
        self.assertFalse(restarted.claim("paper", {**self.signal, "symbol": "ETHUSDT"}))
        row = restarted.get("paper", "plan-1")
        self.assertEqual(row["status"], "CLOSED")
        self.assertEqual(row["signal"]["symbol"], "BTCUSDT")
        self.assertEqual(row["realized_pnl"], "2.30")

    def test_mode_isolation_and_exact_decimal_serialization(self):
        self.assertTrue(self.ledger.claim("paper", self.signal))
        self.assertTrue(self.ledger.claim("testnet", self.signal))
        self.ledger.update("paper", "plan-1", status="OPEN", entry_price=Decimal("103.12000"))
        paper = self.ledger.get("paper", "plan-1")
        testnet = self.ledger.get("testnet", "plan-1")
        self.assertEqual(paper["signal"]["quantity"], "0.00100000000000000001")
        self.assertEqual(paper["entry_price"], "103.12000")
        self.assertEqual(testnet["status"], "CLAIMED")
        self.assertNotIn("entry_price", testnet)

    def test_runtime_updates_merge_and_preserve_metadata(self):
        self.ledger.claim("paper", self.signal)
        original = self.ledger.get("paper", "plan-1")
        self.ledger.update("paper", "plan-1", status="OPEN", filled_qty="0.01")
        self.ledger.update("paper", "plan-1", stop_order_id="stop-1")
        row = self.ledger.get("paper", "plan-1")
        self.assertEqual(row["status"], "OPEN")
        self.assertEqual(row["filled_qty"], "0.01")
        self.assertEqual(row["stop_order_id"], "stop-1")
        self.assertEqual(row["created_at"], original["created_at"])
        self.assertEqual(row["signal"], original["signal"])
        with self.assertRaises(ValueError):
            self.ledger.update("paper", "plan-1", signal={"symbol": "ETHUSDT"})

    def test_concurrent_updates_do_not_lose_distinct_fields(self):
        self.ledger.claim("paper", self.signal)
        barrier = Barrier(8)

        def update(index):
            barrier.wait(timeout=15)
            self.ledger.update("paper", "plan-1", **{f"field_{index}": index})

        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(update, range(8)))
        row = self.ledger.get("paper", "plan-1")
        for index in range(8):
            self.assertEqual(row[f"field_{index}"], index)

    def test_orders_persist_before_response_and_reconcile_in_place(self):
        self.ledger.claim("testnet", self.signal)
        request = {"symbol": "BTCUSDT", "quantity": Decimal("0.001"), "side": "BUY"}
        self.ledger.record_order("testnet", "plan-1", "t-entry-1", "ENTRY", request)
        prepared = self.ledger.orders("testnet", "plan-1")[0]
        self.assertEqual(prepared["status"], "PREPARED")
        self.assertIsNone(prepared["response"])
        self.ledger.record_order("testnet", "plan-1", "t-entry-1", "ENTRY", request,
                                 {"orderId": 1234, "executedQty": "0.001"}, "FILLED")
        restarted = ExecutionLedger(self.path)
        restarted.record_order("testnet", "plan-1", "t-entry-1", "ENTRY", request,
                                status="FILLED")
        rows = restarted.orders("testnet", "plan-1")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["response"]["orderId"], 1234)
        self.assertEqual(rows[0]["request"]["quantity"], "0.001")
        self.assertEqual(rows[0]["created_at"], prepared["created_at"])
        self.assertEqual(len(restarted.export("testnet")["events"]), 3)

    def test_existing_client_order_identity_and_request_cannot_change(self):
        self.ledger.claim("testnet", self.signal)
        self.ledger.claim("testnet", {**self.signal, "signal_id": "plan-2"})
        self.ledger.claim("paper", self.signal)
        request = {"symbol": "BTCUSDT", "quantity": "0.001", "side": "BUY"}
        self.ledger.record_order("testnet", "plan-1", "t-entry-1", "ENTRY", request)
        changes = [
            ("testnet", "plan-2", "ENTRY", request),
            ("paper", "plan-1", "ENTRY", request),
            ("testnet", "plan-1", "STOP", request),
            ("testnet", "plan-1", "ENTRY", {**request, "quantity": "0.002"}),
            ("testnet", "plan-1", "ENTRY", {**request, "symbol": "ETHUSDT"}),
        ]
        for mode, signal_id, kind, changed in changes:
            with self.subTest(mode=mode, signal_id=signal_id, kind=kind, request=changed):
                with self.assertRaises(ValueError):
                    self.ledger.record_order(mode, signal_id, "t-entry-1", kind, changed)
        self.assertEqual(self.ledger.orders("testnet", "plan-1")[0]["request"], request)

    def test_new_order_symbol_must_match_its_signal(self):
        self.ledger.claim("testnet", self.signal)
        with self.assertRaises(ValueError):
            self.ledger.record_order("testnet", "plan-1", "wrong-symbol", "ENTRY",
                                     {"symbol": "ETHUSDT"})
        self.assertEqual(self.ledger.orders("testnet", "plan-1"), [])

    def test_append_only_events_survive_restart_and_sql_cannot_mutate_them(self):
        self.ledger.claim("paper", self.signal)
        self.ledger.event("paper", "plan-1", "AMBIGUOUS_BAR", {"open_time": 1234})
        events = ExecutionLedger(self.path).export("paper")["events"]
        self.assertEqual([event["event_type"] for event in events], ["SIGNAL_CLAIMED", "AMBIGUOUS_BAR"])
        self.assertEqual(events[-1]["details"], {"open_time": 1234})
        with sqlite3.connect(self.path) as db:
            for statement in ("DELETE FROM execution_events", "UPDATE execution_events SET event_type='CHANGED'"):
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute(statement)

    def test_database_blocks_direct_identity_mutation(self):
        self.ledger.claim("testnet", self.signal)
        self.ledger.record_order("testnet", "plan-1", "t-entry-1", "ENTRY", {"symbol": "BTCUSDT"})
        with sqlite3.connect(self.path) as db:
            for statement in (
                "UPDATE execution_signals SET signal_json='{}'",
                "UPDATE execution_orders SET request_json='{}'",
            ):
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute(statement)

    def test_export_redacts_credentials_in_nested_payloads_and_signed_urls(self):
        self.ledger.claim("testnet", {**self.signal, "api_key": "key-secret-value"})
        self.ledger.update("testnet", "plan-1", credentials={"api_secret": "secret-value"})
        self.ledger.record_order("testnet", "plan-1", "t-entry-1", "ENTRY",
                                 {"symbol": "BTCUSDT", "signature": "signature-value",
                                  "headers": {"X-MBX-APIKEY": "header-value"}},
                                 {"trace": "https://example.test/order?signature=url-value&symbol=BTCUSDT"})
        self.ledger.event("testnet", "plan-1", "ERROR", {
            "nested": [{"Authorization": "Bearer auth-value"}],
            "error": "Request failed with Bearer unlabelled-auth-value",
        })
        payload = self.ledger.export("testnet")
        text = json.dumps(payload)
        for secret in ("key-secret-value", "secret-value", "signature-value", "header-value",
                       "url-value", "auth-value", "unlabelled-auth-value"):
            self.assertNotIn(secret, text)
            self.assertNotIn(secret.encode(), self.path.read_bytes())
        self.assertIn("[REDACTED]", text)
        self.assertEqual(payload["mode"], "testnet")
        self.assertEqual(len(payload["entries"]), 1)
        self.assertTrue(all(event["mode"] == "testnet" for event in payload["events"]))

    def test_live_and_invalid_modes_are_rejected_by_every_entrypoint(self):
        actions = (
            lambda mode: self.ledger.claim(mode, self.signal),
            lambda mode: self.ledger.get(mode, "plan-1"),
            lambda mode: self.ledger.update(mode, "plan-1", status="OPEN"),
            lambda mode: self.ledger.list(mode),
            lambda mode: self.ledger.event(mode, "plan-1", "EVENT", {}),
            lambda mode: self.ledger.record_order(mode, "plan-1", "id", "ENTRY", {}),
            lambda mode: self.ledger.orders(mode, "plan-1"),
            lambda mode: self.ledger.export(mode),
        )
        for mode in ("live", "mainnet", "", None, []):
            for action in actions:
                with self.subTest(mode=mode, action=action):
                    with self.assertRaises(ValueError):
                        action(mode)

    def test_unknown_signals_fail_without_orphaned_orders_or_events(self):
        self.assertIsNone(self.ledger.get("paper", "absent"))
        for action in (
            lambda: self.ledger.update("paper", "absent", status="OPEN"),
            lambda: self.ledger.event("paper", "absent", "OPENED", {}),
            lambda: self.ledger.record_order("paper", "absent", "id", "ENTRY", {}),
        ):
            with self.assertRaises(KeyError):
                action()
        payload = self.ledger.export("paper")
        self.assertEqual(payload["entries"], [])
        self.assertEqual(payload["orders"], [])
        self.assertEqual(payload["events"], [])

    def test_status_filter_and_invalid_numeric_data(self):
        self.ledger.claim("paper", self.signal)
        self.ledger.claim("paper", {**self.signal, "signal_id": "closed"})
        self.ledger.update("paper", "closed", status="CLOSED")
        self.assertEqual([row["signal_id"] for row in self.ledger.list("paper", ("CLAIMED",))], ["plan-1"])
        self.assertEqual(self.ledger.list("paper", ()), [])
        for number in (float("nan"), float("inf"), Decimal("NaN")):
            with self.subTest(number=number):
                with self.assertRaises(ValueError):
                    self.ledger.update("paper", "plan-1", pnl=number)
        self.assertNotIn("pnl", self.ledger.get("paper", "plan-1"))

    def test_permissions_only_change_the_ledger_file(self):
        unrelated = self.path.parent / "unrelated.txt"
        unrelated.write_text("keep")
        unrelated.chmod(0o644)
        self.path.chmod(0o644)
        ExecutionLedger(self.path)
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(unrelated.stat().st_mode), 0o644)
        with sqlite3.connect(self.path) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO execution_signals VALUES ('paper','wal','CLAIMED','{}','{}','t','t')")
            for suffix in ("-wal", "-shm"):
                sidecar = Path(str(self.path) + suffix)
                if sidecar.exists():
                    self.assertEqual(stat.S_IMODE(sidecar.stat().st_mode), 0o600)
            db.rollback()

    def test_symlink_and_memory_paths_are_rejected(self):
        with self.assertRaises(ValueError):
            ExecutionLedger(":memory:")
        linked = self.path.parent / "alias.sqlite3"
        os.symlink(self.path, linked)
        with self.assertRaises(ValueError):
            ExecutionLedger(linked)


if __name__ == "__main__":
    unittest.main()
