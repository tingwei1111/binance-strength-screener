import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from execution_ledger import ExecutionLedger
from paper_execution import open_paper, reconcile_paper


def milliseconds(at):
    return int(at.timestamp() * 1000)


def candle(at, opening="100", high="105", low="95", close="101"):
    start = milliseconds(at)
    return [start, opening, high, low, close, "100", start + 59999, "10000"]


class PublicOnlyClient:
    def __init__(self, bars, now, *, bid="101", age_ms=0):
        self.bars = bars
        self.quote = {"symbol": "BTCUSDT", "bidPrice": bid, "askPrice": str(Decimal(bid) + Decimal("0.1")),
                      "time": milliseconds(now) - age_ms}
        self.calls = []

    def klines(self, symbol, *, interval, start_time, limit):
        self.calls.append(("klines", symbol, interval, start_time, limit))
        return [bar for bar in self.bars if bar[0] >= start_time][:limit]

    def ticker(self, symbol):
        self.calls.append(("ticker", symbol))
        return self.quote

    def __getattr__(self, name):
        raise AssertionError("Paper execution must not call " + name)


class PaperExecutionTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "paper.sqlite3"
        self.ledger = ExecutionLedger(self.path)
        self.monotonic = patch("paper_execution.monotonic", return_value=0)
        self.monotonic.start()
        self.addCleanup(self.monotonic.stop)
        self.start = datetime(2026, 10, 27, tzinfo=timezone.utc)
        self.signal = {"signal_id": "paper-plan-1", "symbol": "BTCUSDT"}
        self.plan = {"quantity": "2", "entry_price": "100", "stop_price": "90",
                     "target_price": "110", "max_hold_hours": "24"}
        self.ledger.claim("paper", self.signal)

    def open(self, *, at=None, **plan):
        return open_paper(self.ledger, self.signal, {**self.plan, **plan}, at or self.start)

    def reconcile(self, bars, *, now=None, bid="101", age_ms=0, fee_bps=Decimal("5")):
        now = now or self.start + timedelta(minutes=1)
        client = PublicOnlyClient(bars, now, bid=bid, age_ms=age_ms)
        rows = reconcile_paper(self.ledger, client, now, fee_bps)
        return rows, client

    def test_open_records_synthetic_fill_without_network_and_restart_is_idempotent(self):
        first = self.open()
        second = open_paper(ExecutionLedger(self.path), self.signal, self.plan,
                            self.start + timedelta(minutes=5))
        self.assertEqual(first, second)
        self.assertTrue(first["paper"])
        self.assertEqual(first["market_source"], "binance_usdm_testnet")
        self.assertEqual(first["funding_status"], "not_modelled")
        self.assertEqual(first["hold_until"], "2026-10-28T00:00:00Z")
        orders = self.ledger.orders("paper", self.signal["signal_id"])
        self.assertEqual(len(orders), 1)
        self.assertTrue(orders[0]["client_id"].startswith("paper-entry-"))
        self.assertEqual(orders[0]["status"], "SIMULATED_FILLED")
        self.assertTrue(orders[0]["response"]["synthetic"])
        self.assertEqual(self.ledger.list("testnet"), [])

    def test_entry_crash_recovers_original_open_time_and_plan(self):
        with patch.object(self.ledger, "update", side_effect=RuntimeError("simulated crash")):
            with self.assertRaises(RuntimeError):
                self.open()
        row = open_paper(ExecutionLedger(self.path), self.signal, self.plan,
                         self.start + timedelta(minutes=5))
        self.assertEqual(row["opened_at"], "2026-10-27T00:00:00Z")
        self.assertEqual(len(self.ledger.orders("paper", self.signal["signal_id"])), 1)

    def test_reconcile_aborts_claim_without_an_entry_instead_of_making_a_fill(self):
        now = self.start + timedelta(minutes=1)
        client = PublicOnlyClient([candle(self.start, high="111")], now)
        row = reconcile_paper(ExecutionLedger(self.path), client, now)[0]
        self.assertEqual(row["status"], "REJECTED")
        self.assertEqual(row["reason"], "INTERRUPTED_BEFORE_PAPER_ENTRY")
        self.assertEqual(row["recovery_action"], "ABORTED_WITHOUT_FILL")
        self.assertEqual(client.calls, [])
        self.assertEqual(self.ledger.orders("paper", self.signal["signal_id"]), [])
        self.assertNotIn("opened_at", row)
        self.assertIsNone(row["net_pnl_usdt"])

    def test_reconcile_does_not_fill_from_only_a_persisted_stale_plan(self):
        self.ledger.update("paper", self.signal["signal_id"], plan=self.plan)
        now = self.start + timedelta(hours=4)
        client = PublicOnlyClient([], now)
        row = reconcile_paper(ExecutionLedger(self.path), client, now)[0]
        self.assertEqual(row["status"], "REJECTED")
        self.assertEqual(row["plan"], self.plan)
        self.assertNotIn("entry_price", row)
        self.assertEqual(client.calls, [])
        self.assertFalse(self.ledger.claim("paper", self.signal))

    def test_reconcile_recovers_entry_order_before_open_state_without_reopening(self):
        self.ledger.update("paper", self.signal["signal_id"], plan=self.plan)
        with patch.object(self.ledger, "update", side_effect=RuntimeError("simulated crash")):
            with self.assertRaises(RuntimeError):
                self.open()
        self.assertEqual(self.ledger.get("paper", self.signal["signal_id"])["status"], "CLAIMED")
        self.ledger = ExecutionLedger(self.path)
        rows, _ = self.reconcile([candle(self.start, high="111")])
        row = rows[0]
        self.assertEqual(row["status"], "CLOSED")
        self.assertEqual(row["opened_at"], "2026-10-27T00:00:00Z")
        self.assertEqual(row["entry_price"], "100")
        self.assertEqual(row["exit_price"], "110")
        self.assertEqual(len(self.ledger.orders("paper", self.signal["signal_id"])), 2)
        rows, client = self.reconcile([])
        self.assertEqual(rows, [])
        self.assertEqual(client.calls, [])

    def test_claim_with_incomplete_entry_record_requires_review_without_fill(self):
        self.ledger.record_order("paper", self.signal["signal_id"], "paper-incomplete", "PAPER_ENTRY",
                                 {"symbol": "BTCUSDT"}, response={"synthetic": True})
        rows, client = self.reconcile([])
        self.assertEqual(rows[0]["status"], "UNKNOWN")
        self.assertEqual(rows[0]["reconciliation_error"], "PAPER_ENTRY_RECOVERY_INVALID")
        self.assertTrue(rows[0]["review_required"])
        self.assertEqual(client.calls, [])

    def test_target_fill_accounts_for_entry_and_exit_fees(self):
        self.open()
        rows, client = self.reconcile([candle(self.start, high="111", close="110")])
        row = rows[0]
        self.assertEqual(row["status"], "CLOSED")
        self.assertEqual(row["exit_reason"], "TARGET")
        self.assertEqual(row["exit_price"], "110")
        self.assertEqual(Decimal(row["gross_pnl"]), Decimal("20"))
        self.assertEqual(Decimal(row["fees_usdt"]), Decimal("0.210"))
        self.assertEqual(Decimal(row["net_pnl_usdt"]), Decimal("19.790"))
        self.assertEqual([call[0] for call in client.calls], ["klines", "ticker"])
        self.assertEqual(row["exit_time_precision"], "1m_bar")
        self.assertEqual(len(self.ledger.orders("paper", self.signal["signal_id"])), 2)

    def test_stop_fill_and_unfavourable_gap(self):
        self.open()
        rows, _ = self.reconcile([candle(self.start, opening="85", high="95", low="80", close="90")])
        self.assertEqual(rows[0]["exit_reason"], "STOP")
        self.assertEqual(rows[0]["exit_price"], "85")
        self.assertEqual(Decimal(rows[0]["gross_pnl"]), Decimal("-30"))

    def test_favourable_target_gap_does_not_create_extra_profit(self):
        self.open()
        rows, _ = self.reconcile([candle(self.start, opening="115", high="120", low="112", close="119")])
        self.assertEqual(rows[0]["exit_price"], "110")

    def test_both_barriers_are_terminal_ambiguous_and_do_not_release_capacity(self):
        self.open()
        rows, _ = self.reconcile([candle(self.start, high="111", low="89")])
        row = rows[0]
        self.assertEqual(row["status"], "AMBIGUOUS")
        self.assertIsNone(row["net_pnl_usdt"])
        self.assertFalse(row["valuation_complete"])
        self.assertTrue(row["review_required"])
        self.assertNotIn("closed_at", row)
        self.assertEqual(len(self.ledger.orders("paper", self.signal["signal_id"])), 1)
        client = PublicOnlyClient([], self.start + timedelta(minutes=2))
        self.assertEqual(reconcile_paper(self.ledger, client, self.start + timedelta(minutes=2)), [])
        self.assertEqual(client.calls, [])

    def test_missing_history_keeps_unknown_without_fabricated_pnl(self):
        self.open()
        rows, _ = self.reconcile([])
        self.assertEqual(rows[0]["status"], "UNKNOWN")
        self.assertEqual(rows[0]["reconciliation_error"], "KLINES_GAP_OR_MISSING")
        self.assertIsNone(rows[0]["net_pnl_usdt"])
        self.assertFalse(rows[0]["valuation_complete"])

    def test_a_gap_prevents_using_later_bars_to_close(self):
        self.open()
        bars = [candle(self.start), candle(self.start + timedelta(minutes=2), high="111")]
        rows, _ = self.reconcile(bars, now=self.start + timedelta(minutes=3))
        self.assertEqual(rows[0]["status"], "UNKNOWN")
        self.assertNotIn("exit_price", rows[0])

    def test_unknown_gap_recovers_from_original_watermark_after_restart(self):
        self.open()
        self.reconcile([])
        self.ledger = ExecutionLedger(self.path)
        rows, client = self.reconcile([candle(self.start, high="111")])
        self.assertEqual(rows[0]["status"], "CLOSED")
        self.assertEqual(client.calls[0][3], milliseconds(self.start))

    def test_stale_future_or_missing_quote_time_prevents_exit(self):
        self.open()
        now = self.start + timedelta(minutes=1)
        for age in (10001, -1):
            with self.subTest(age=age):
                rows, _ = self.reconcile([candle(self.start, high="111")], age_ms=age)
                self.assertEqual(rows[0]["status"], "UNKNOWN")
                self.assertEqual(rows[0]["reconciliation_error"], "QUOTE_STALE_OR_FUTURE")
        client = PublicOnlyClient([candle(self.start, high="111")], now)
        del client.quote["time"]
        row = reconcile_paper(self.ledger, client, now)[0]
        self.assertEqual(row["reconciliation_error"], "QUOTE_TIMESTAMP_MISSING")

    def test_quote_freshness_uses_request_completion_time(self):
        self.open()
        now = self.start + timedelta(minutes=1)
        client = PublicOnlyClient([candle(self.start, high="111")], now, age_ms=-2000)
        with patch("paper_execution.monotonic", side_effect=[0, 2]):
            row = reconcile_paper(self.ledger, client, now)[0]
        self.assertEqual(row["status"], "CLOSED")
        self.assertEqual(row["last_checked_at"], "2026-10-27T00:01:02Z")

    def test_request_crossing_bar_boundary_requires_fresh_history(self):
        self.open()
        now = self.start + timedelta(seconds=119)
        client = PublicOnlyClient([candle(self.start)], now, age_ms=-2000)
        with patch("paper_execution.monotonic", side_effect=[0, 2]):
            row = reconcile_paper(self.ledger, client, now)[0]
        self.assertEqual(row["status"], "UNKNOWN")
        self.assertEqual(row["reconciliation_error"], "MARKET_WINDOW_ADVANCED")

    def test_initial_partial_entry_bar_never_uses_preentry_touch_as_exit(self):
        self.open(at=self.start + timedelta(seconds=30))
        rows, _ = self.reconcile([candle(self.start, high="111")])
        row = rows[0]
        self.assertEqual(row["status"], "UNKNOWN")
        self.assertEqual(row["reconciliation_error"], "PARTIAL_ENTRY_BAR_TOUCH")
        self.assertTrue(row["partial_bar_unobserved"])
        self.assertTrue(row["review_required"])
        self.assertNotIn("exit_price", row)

    def test_safe_partial_bar_is_skipped_and_first_full_bar_may_exit(self):
        self.open(at=self.start + timedelta(seconds=30))
        bars = [candle(self.start), candle(self.start + timedelta(minutes=1), high="111")]
        rows, _ = self.reconcile(bars, now=self.start + timedelta(minutes=2))
        self.assertEqual(rows[0]["status"], "CLOSED")
        self.assertEqual(rows[0]["exit_bar_open_time"], milliseconds(self.start + timedelta(minutes=1)))
        self.assertTrue(rows[0]["partial_entry_bar_checked"])

    def test_unclosed_candle_is_not_used_for_barrier_exit(self):
        self.open()
        rows, _ = self.reconcile([candle(self.start, high="120", low="80")],
                                  now=self.start + timedelta(seconds=30))
        self.assertEqual(rows[0]["status"], "OPEN")
        self.assertIsNone(rows[0]["net_pnl_usdt"])

    def test_time_exit_uses_fresh_current_bid_after_complete_history(self):
        self.open(max_hold_hours=str(Decimal(1) / Decimal(60)))
        rows, _ = self.reconcile([candle(self.start)], bid="99")
        self.assertEqual(rows[0]["status"], "CLOSED")
        self.assertEqual(rows[0]["exit_reason"], "TIME_LIMIT")
        self.assertEqual(rows[0]["exit_price"], "99")
        self.assertEqual(rows[0]["closed_at"], "2026-10-27T00:01:00Z")
        self.assertEqual(Decimal(rows[0]["net_pnl_usdt"]), Decimal("-2.199"))

    def test_stale_quote_does_not_time_exit(self):
        self.open(max_hold_hours=str(Decimal(1) / Decimal(60)))
        rows, _ = self.reconcile([candle(self.start)], age_ms=10001)
        self.assertEqual(rows[0]["status"], "UNKNOWN")
        self.assertNotIn("closed_at", rows[0])

    def test_recover_late_second_page_target_without_resubmitting(self):
        self.open()
        bars = [candle(self.start + timedelta(minutes=i)) for i in range(1000)]
        bars.append(candle(self.start + timedelta(minutes=1000), high="111"))
        now = self.start + timedelta(minutes=1001)
        self.ledger = ExecutionLedger(self.path)
        rows, client = self.reconcile(bars, now=now)
        self.assertEqual(rows[0]["status"], "CLOSED")
        self.assertEqual(rows[0]["exit_reason"], "TARGET")
        self.assertEqual(rows[0]["exit_bar_open_time"], bars[-1][0])
        self.assertEqual([(c[3], c[4]) for c in client.calls if c[0] == "klines"],
                         [(bars[0][0], 1000), (bars[1000][0], 1)])
        self.assertEqual(self.reconcile(bars, now=now)[0], [])
        self.assertEqual(len(self.ledger.orders("paper", self.signal["signal_id"])), 2)

    def test_recovery_gap_on_page_two_keeps_original_watermark_and_can_retry(self):
        self.open()
        bars = [candle(self.start + timedelta(minutes=i)) for i in range(1200)]
        now = self.start + timedelta(minutes=1200)
        rows, _ = self.reconcile(bars[:1000] + bars[1001:], now=now)
        self.assertEqual(rows[0]["status"], "UNKNOWN")
        self.assertEqual(rows[0]["reconciliation_error"], "KLINES_GAP_OR_MISSING")
        self.assertEqual(rows[0]["next_bar_open_ms"], milliseconds(self.start))
        self.assertIsNone(rows[0]["net_pnl_usdt"])
        self.ledger = ExecutionLedger(self.path)
        rows, _ = self.reconcile(bars, now=now)
        self.assertEqual(rows[0]["status"], "OPEN")
        self.assertEqual(rows[0]["next_bar_open_ms"], milliseconds(now))

    def test_26_hour_gap_uses_only_in_period_barriers_and_fresh_recovery_quote(self):
        self.open()
        bars = [candle(self.start + timedelta(minutes=i)) for i in range(1440)]
        bars.append(candle(self.start + timedelta(hours=24), high="111"))
        now = self.start + timedelta(hours=26)
        rows, client = self.reconcile(bars, now=now, bid="99")
        self.assertEqual(rows[0]["status"], "CLOSED")
        self.assertEqual(rows[0]["exit_reason"], "TIME_LIMIT")
        self.assertEqual(rows[0]["exit_price"], "99")
        self.assertEqual(rows[0]["closed_at"], "2026-10-28T02:00:00Z")
        self.assertEqual(rows[0]["time_limit_delay_ms"], 7200000)
        self.assertEqual([call[4] for call in client.calls if call[0] == "klines"], [1000, 440])

    def test_long_window_must_not_skip_empty_page(self):
        self.open()
        rows, client = self.reconcile([], now=self.start + timedelta(minutes=1001))
        self.assertEqual(rows[0]["status"], "UNKNOWN")
        self.assertEqual(rows[0]["reconciliation_error"], "KLINES_GAP_OR_MISSING")
        self.assertEqual(len(client.calls), 1)

    def test_long_window_stale_quote_still_blocks_valuation(self):
        self.open()
        bars = [candle(self.start + timedelta(minutes=i)) for i in range(1440)]
        now = self.start + timedelta(days=5)
        rows, _ = self.reconcile(bars, now=now, age_ms=11000)
        self.assertEqual(rows[0]["status"], "UNKNOWN")
        self.assertEqual(rows[0]["reconciliation_error"], "QUOTE_STALE_OR_FUTURE")
        self.assertIsNone(rows[0]["net_pnl_usdt"])

    def test_successful_checks_advance_watermark_and_do_not_replay_old_bars(self):
        self.open()
        rows, _ = self.reconcile([candle(self.start)])
        self.assertEqual(rows[0]["status"], "OPEN")
        self.assertEqual(rows[0]["next_bar_open_ms"], milliseconds(self.start + timedelta(minutes=1)))
        rows, client = self.reconcile([candle(self.start, high="111"),
                                       candle(self.start + timedelta(minutes=1), high="111")],
                                      now=self.start + timedelta(minutes=2))
        self.assertEqual(client.calls[0][3], milliseconds(self.start + timedelta(minutes=1)))
        self.assertEqual(rows[0]["exit_bar_open_time"], milliseconds(self.start + timedelta(minutes=1)))

    def test_closed_position_is_not_reconciled_twice_after_restart(self):
        self.open()
        self.reconcile([candle(self.start, high="111")])
        self.ledger = ExecutionLedger(self.path)
        rows, client = self.reconcile([candle(self.start, high="111")])
        self.assertEqual(rows, [])
        self.assertEqual(client.calls, [])
        self.assertEqual(len(self.ledger.orders("paper", self.signal["signal_id"])), 2)

    def test_exit_crash_recovers_persisted_price_without_market_request(self):
        self.open()
        original_update = self.ledger.update

        def crash_on_closed(*args, **kwargs):
            if kwargs.get("status") == "CLOSED":
                raise RuntimeError("crash")
            return original_update(*args, **kwargs)

        with patch.object(self.ledger, "update", side_effect=crash_on_closed):
            rows, _ = self.reconcile([candle(self.start, high="111")])
        self.assertEqual(rows[0]["status"], "UNKNOWN")
        self.ledger = ExecutionLedger(self.path)
        rows, client = self.reconcile([], now=self.start + timedelta(minutes=2), bid="50")
        self.assertEqual(rows[0]["status"], "CLOSED")
        self.assertEqual(rows[0]["exit_price"], "110")
        self.assertEqual(client.calls, [])

    def test_untrusted_client_error_is_not_written_to_ledger(self):
        self.open()
        client = PublicOnlyClient([], self.start + timedelta(minutes=1))
        client.klines = lambda *args, **kwargs: (_ for _ in ()).throw(ValueError("https://host/?key=sensitive"))
        row = reconcile_paper(self.ledger, client, self.start + timedelta(minutes=1))[0]
        self.assertEqual(row["reconciliation_error"], "ValueError")
        self.assertNotIn(b"sensitive", self.path.read_bytes())

    def test_invalid_plan_and_naive_time_rejected(self):
        for patch_plan in ({"quantity": "0"}, {"stop_price": "101"},
                           {"target_price": "99"}, {"max_hold_hours": "25"}, {"fee_bps": "NaN"}):
            with self.subTest(plan=patch_plan):
                with self.assertRaises(ValueError):
                    self.open(**patch_plan)
        with self.assertRaises(ValueError):
            self.open(at=self.start.replace(tzinfo=None))
        self.assertEqual(self.ledger.orders("paper", self.signal["signal_id"]), [])


if __name__ == "__main__":
    unittest.main()
