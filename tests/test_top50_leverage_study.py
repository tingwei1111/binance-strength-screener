import hashlib
import json
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import sqlite3
import tempfile
import unittest

from execution_signals import publish_trade_signals
from pipeline_utils import atomic_write_json
from tests import test_execution_signals as fixtures
import top50_leverage_study as study
import top50_paired_exits as paired
import strategy_research as formal


def candle(t, op, hi, lo, close):
    return [t, op, hi, lo, close, 0, t + study.STEP - 1]


class Prices:
    def __init__(self, bars=(), events=()):
        self.path, self.events = list(bars), events

    def bars(self, symbol, start, end):
        return [bar for bar in self.path if start <= bar[0] < end]

    def funding(self, symbol, start, end):
        return self.events


class LeverageStudyTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.now = datetime(2026, 12, 5, 0, 0, 20, tzinfo=timezone.utc)
        self.at = int(self.now.timestamp() * 1000)
        self.instrument = dict(
            symbol="TESTUSDT",
            futures_status="TRADING",
            contract_type="PERPETUAL",
            quote_asset="USDT",
            margin_asset="USDT",
            futures_tick_size=".01",
            futures_step_size=".001",
            futures_min_notional_usdt="5",
        )
        self.sample = dict(
            universe=self.instrument,
            depth={"T": self.at - 100, "asks": [["100", "8"]], "bids": [["99.99", "8"]]},
            wick="99",
            signal={
                "strategy_version": "2.12.0",
                "symbol": "TESTUSDT",
                "entry_low": "99",
                "entry_high": "101",
                "stop_price": "90",
                "max_entry_slippage_bps": "20",
                "quantity": "100",
                "max_risk_usdt": "25",
                "max_notional_usdt": "2000",
                "observed_at": self.now.isoformat(),
                "confirmation_at": (self.now - timedelta(seconds=21)).isoformat(),
            },
        )

    def test_three_branches_and_shared_cap(self):
        four = study._plan(self.sample, "original_4x")
        with self.assertRaisesRegex(ValueError, "STOP_TOO_FAR"):
            study._plan(self.sample, "original_20x")
        wick = study._plan(self.sample, "retest_wick_20x")
        for result in (four, wick):
            self.assertLessEqual(float(result["estimated_risk"]), 5)
            self.assertEqual(float(result["fill"]), 100)
        self.assertGreater(float(wick["qty"]), float(four["qty"]))
        with self.assertRaisesRegex(ValueError, "WICK_UNAVAILABLE"):
            study._plan(dict(self.sample, wick=None), "retest_wick_20x")

    def test_same_timestamp_all_slots_use_the_formal_strength_order(self):
        choices = []
        with closing(sqlite3.connect(":memory:")) as db:
            study._init(db, self.now)
            for rank in range(1, 5):
                symbol = f"TEST{rank}USDT"
                key = str(5 - rank)
                signal = dict(self.sample['signal'], strategy_version='2.16.0', strength_rank=rank,
                              symbol=symbol, signal_id=key, stop_price="99")
                payload = dict(self.sample, signal=signal, universe=dict(self.instrument, symbol=symbol))
                db.execute("INSERT INTO samples VALUES(?,?,?,?)", (key, self.at, key, json.dumps(payload)))
                choices.append(dict(signal, entry_ms=self.at, exit_ms=self.at+1,
                                    entry_price=100, initial_stop=99, net_r=1))
            self.assertEqual(study._process(db, self.at, Prices()), {})
            selected = [r[0] for r in db.execute("SELECT symbol FROM positions")]
            expected = formal.independently_select(choices, 0)[0]['symbol']
            self.assertEqual(expected, 'TEST1USDT')
            self.assertEqual(selected, [expected] * 3)

    def test_funding_exactly_at_target_candle_end_agrees_with_paired(self):
        t = self.at // study.STEP * study.STEP
        raw = candle(t, 100, 110, 100, 105)
        bars = [dict(open_time=t, close_time=raw[6], open=100, high=110, low=100, close=105)]
        funding = [dict(fundingTime=t+study.STEP, fundingRate="0.001", markPrice="110")]
        plan = ("XUSDT", t, json.dumps(dict(fill="100", qty="1", stop="90", target="110")))
        event = dict(entry_ms=t, side=1, entry="100", quantity="1", stop="90", price_risk="10")
        a = paired._outcome(event, Decimal("110"), bars, funding, t+study.DAY)
        b = study._outcome(plan, t+study.STEP, Prices([raw], funding))
        self.assertAlmostEqual(a[3], 9.73)
        self.assertAlmostEqual(a[3], b[2])

    def test_frozen_legacy_positions_finish_without_entering_new_results(self):
        start = self.at // study.STEP * study.STEP
        plan = json.dumps(dict(fill="100", qty="1", stop="90", target="110"))
        market = Prices([candle(start, 100, 110, 100, 105)],
                        [dict(fundingTime=start+study.STEP, fundingRate=".001", markPrice="110")])
        with closing(sqlite3.connect(self.path / study.LEGACY_DATABASE)) as old:
            study._init(old, self.now)
            with old:
                old.execute("INSERT INTO positions(branch,plan_id,symbol,entry_ms,plan) VALUES(?,?,?,?,?)",
                            ('original_4x','legacy','TESTUSDT',start,plan))
                old.execute("INSERT INTO samples VALUES(?,?,?,?)",
                            ("sample",self.at,"unused",json.dumps(self.sample)))
            report = study.refresh_leverage_study(self.path, now=self.now + timedelta(minutes=5),
                                                  market=market)
            self.assertEqual(report['legacy_settlement']['pending'], 0)
            self.assertFalse(report['legacy_settlement']['included_in_current_study'])
            self.assertEqual(report['captured_quotes'], 0)
            self.assertEqual(report['scenarios']['original_4x']['entries'], 0)
            self.assertIsNone(report['scenarios']['original_4x']['net_usdt'])
            self.assertEqual(old.execute("SELECT plan_id,net FROM positions").fetchall(), [('legacy',9.62)])
            self.assertEqual(old.execute("SELECT count(*) FROM decisions").fetchone()[0], 0)
            study.refresh_leverage_study(self.path, now=self.now + timedelta(days=1), market=Prices())
            self.assertEqual(old.execute("SELECT plan_id,net FROM positions").fetchall(), [('legacy',9.62)])

    def test_equal_rank_uses_symbol_candidate_and_then_id_not_hash(self):
        def key(at, rank, sym, candidate_id, sample_id):
            signal = dict(strategy_version='2.16.0', symbol=sym, candidate_id=candidate_id,
                          strength_rank=rank)
            return study._selection_key(('plan', sample_id, at, {'signal': signal}))
        self.assertLess(key(1,None,'Z','z','z'), key(2,1,'A','a','a'))
        self.assertLess(key(1,'2','Z','z','z'), key(1,False,'A','a','a'))
        self.assertLess(key(1,2,'A','z','z'), key(1,2,'Z','a','a'))
        self.assertLess(key(1,2,'A','a','z'), key(1,2,'A','z','a'))

    def test_slot_allocation_retries_and_post_ready_settlement(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        study._init(db, self.now)
        start = self.at // study.STEP * study.STEP
        rows = [candle(start, 100, 100.5, 99.5, 100), candle(start + study.STEP, 100, 111, 99.5, 110)]
        market = Prices(
            rows, [{"fundingTime": start + study.STEP, "fundingRate": "0.001", "markPrice": "100"}]
        )
        for i, name in enumerate(("plan-a", "plan-b")):
            with db:
                db.execute(
                    "INSERT INTO samples VALUES(?,?,?,?)",
                    (str(i), self.at + i * 1000, name, json.dumps(self.sample)),
                )
        study._process(db, self.at + 1000, market)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM positions").fetchone()[0], 2)
        study._process(db, start + 2 * study.STEP, market)
        records = db.execute("SELECT outcome,net,settlement FROM positions").fetchall()
        self.assertTrue(
            all(
                row[0] == "TARGET_1R" and row[1] > 0 and json.loads(row[2])["funding"] != "0"
                for row in records
            )
        )
        self.assertEqual(db.execute("SELECT COUNT(*) FROM decisions").fetchone()[0], 6)
        # A new captured quote on the second plan can enter after the first plan exited.
        with db:
            db.execute(
                "INSERT INTO samples VALUES(?,?,?,?)",
                ("3", start + 2 * study.STEP + 1, "plan-b", json.dumps(self.sample)),
            )
        study._process(db, start + 2 * study.STEP + 1, market)
        self.assertEqual(db.execute("SELECT count(*) FROM positions WHERE exit_ms IS NULL").fetchone()[0], 2)
        study._process(db, start + 2 * study.STEP + 1, market)
        self.assertEqual(db.execute("SELECT count(*) FROM positions").fetchone()[0], 4)

    def test_ambiguous_and_missing_path_have_no_invented_profit(self):
        pos = ("XUSDT", self.at, json.dumps(dict(fill="100", qty="1", stop="99", target="101")))
        t = self.at // study.STEP * study.STEP
        with self.assertRaisesRegex(ValueError, "INCOMPLETE"):
            study._outcome(pos, t + 2 * study.STEP, Prices([candle(t + study.STEP, 100, 101, 99, 100)]))
        both = candle(t + study.STEP, 100, 102, 98, 100)
        out = study._outcome(pos, t + 2 * study.STEP, Prices([candle(t, 100, 100, 100, 100), both]))
        self.assertEqual(out[1:3], ("AMBIGUOUS", None))

        self.assertIsNone(study._outcome(pos, t + study.STEP, Prices([candle(t, 100, 102, 100, 100)])))
        out = study._outcome(
            pos,
            t + 2 * study.STEP,
            Prices([candle(t, 100, 102, 100, 100), candle(t + study.STEP, 100, 101, 100, 100)]),
        )
        self.assertEqual(out[1:3], ("AMBIGUOUS", None))

    def test_versioned_slots_and_settled_pnl_are_independent(self):
        with closing(sqlite3.connect(":memory:")) as db:
            study._init(db, self.now)
            for version in ("2.12.0", "2.16.0", "2.17.0"):
                payload = dict(self.sample, signal=dict(self.sample["signal"], strategy_version=version))
                db.execute("INSERT INTO samples VALUES(?,?,?,?)", (version, self.at, "plan", json.dumps(payload)))
            db.execute("INSERT INTO capture VALUES(1,?,'verified','now',1)", (self.at,))
            db.execute("INSERT INTO coverage_versions VALUES('now','2.16.0')")
            start = self.at // study.STEP * study.STEP
            market = Prices([candle(start, 100, 100, 100, 100), candle(start+study.STEP, 100, 111, 100, 110)])
            gaps = study._process(db, start + 2*study.STEP, market)
            self.assertEqual(gaps, {})
            positions = db.execute("SELECT net FROM positions WHERE branch LIKE '%original_4x'").fetchall()
            self.assertEqual(len(positions), 2)
            report = study._summary(db, self.now, self.now, gaps)
            self.assertEqual(report["captured_quotes"], 1)
            self.assertEqual(report["scenarios"]["original_4x"]["entries"], 1)
            self.assertAlmostEqual(report["scenarios"]["original_4x"]["net_usdt"], positions[0][0])
            self.assertEqual(db.execute("SELECT count(*) FROM decisions").fetchone()[0], 6)

    def test_unknown_and_loss_limits_block_until_new_utc_day(self):
        with closing(sqlite3.connect(":memory:")) as db:
            study._init(db, self.now)
            for branch, net in [("original_4x", -20), ("retest_wick_20x", None)]:
                db.execute(
                    "INSERT INTO positions VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        branch,
                        "previous",
                        "TESTUSDT",
                        self.at - 5000,
                        "{}",
                        self.at - 1,
                        "AMBIGUOUS" if net is None else "STOP",
                        net,
                        "{}",
                    ),
                )
            self.assertEqual(
                study._decide(db, "original_4x", "next", self.at, self.sample), "DAILY_LOSS_LIMIT"
            )
            self.assertEqual(
                study._decide(db, "retest_wick_20x", "next", self.at, self.sample), "DAILY_PNL_UNKNOWN"
            )
            self.assertEqual(
                study._decide(db, "original_4x", "next", self.at + study.DAY, self.sample), "SIMULATED_ENTRY"
            )

    def test_verified_publication_causal_launch_dedup_and_source_integrity(self):
        fixture = fixtures.ExecutionSignalsTests()
        fixture.setUp()
        now = fixture.now
        for row in (fixture.pending["candidates"][0], fixture.ready["candidates"][0]):
            row.update(
                strength_rank=7,
                execution_depth={
                    "T": int(now.timestamp() * 1000) - 10,
                    "asks": [["103.4", "88"]],
                    "bids": [["103.39", "88"]],
                },
                timing_shadow={"observation_id": "specific"},
            )
        item = fixture.ready["candidates"][0]
        when = item["timing_trigger"]["retest_bar_close_ms"]
        obs = {
            "source_plan_id": item["plan_id"],
            "symbol": item["symbol"],
            "observed_at": item["quote_observed_utc"],
            "inputs": {
                "depth": item["execution_depth"],
                "candles": [[when + 1 - 900000, 103, 104, 102.9, 103, 0, when]],
            },
        }
        with closing(sqlite3.connect(self.path / "entry_timing_shadow.sqlite3")) as db:
            with db:
                db.execute("CREATE TABLE observations(id TEXT PRIMARY KEY,payload TEXT)")
                db.execute("INSERT INTO observations VALUES(?,?)", ("specific", json.dumps(obs)))
        universe = self.path / "binance_universe.json"
        atomic_write_json(
            universe, {"metadata": {"execution_id": "integration"}, "symbols": [self.instrument]}
        )
        fixture.publish(self.path)
        commit = self.path / "data_commit.json"
        data = json.loads(commit.read_bytes())
        data["artifacts"][universe.name] = {
            "sha256": hashlib.sha256(universe.read_bytes()).hexdigest(),
            "bytes": universe.stat().st_size,
        }
        atomic_write_json(commit, data)
        publish_trade_signals(
            self.path / "pending_execution.json", self.path / "execution_ready.json", commit, now=now
        )
        study.refresh_leverage_study(self.path, now=now - timedelta(seconds=1), market=Prices())
        first = study.refresh_leverage_study(self.path, now=now, capture_only=True)
        self.assertEqual(first["snapshot_ready"], 1)
        report = study.refresh_leverage_study(self.path, now=now, market=Prices())
        self.assertEqual(report["captured_quotes"], 1)
        with closing(sqlite3.connect(self.path / study.DATABASE)) as db:
            sample = json.loads(db.execute("SELECT payload FROM samples").fetchone()[0])
            self.assertEqual(sample["signal"]["strength_rank"], 7)
            self.assertEqual(sample["signal"]["candidate_id"], item["candidate_id"])
        self.assertEqual(report["scenarios"]["retest_wick_20x"]["entries"], 1)
        self.assertEqual(report["scenarios"]["original_20x"]["entries"], 0)
        universe.write_text("{}")
        self.assertIn(
            "SOURCE_UNAVAILABLE",
            study.refresh_leverage_study(self.path, now=now, capture_only=True)["source_status"],
        )
        with tempfile.TemporaryDirectory() as new:
            new_path = Path(new)
            for filename in (
                "trade_signals.json",
                "data_commit.json",
                "pending_execution.json",
                "execution_ready.json",
            ):
                (new_path / filename).write_bytes((self.path / filename).read_bytes())
            late = study.refresh_leverage_study(new_path, now=now + timedelta(seconds=1), market=Prices())
            self.assertEqual(late["captured_quotes"], 0)
            self.assertEqual(late["source_status"], "verified")


if __name__ == "__main__":
    unittest.main()
