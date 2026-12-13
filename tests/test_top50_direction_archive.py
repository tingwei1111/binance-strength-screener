import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from derivatives_enrichment import FOUR_HOURS_MS, utc_from_ms
from pipeline_postprocess import SnapshotError
from top50_direction_archive import rebuild_archived_direction


class DirectionArchiveTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.archive = self.root / "history" / "job"
        self.archive.mkdir(parents=True)
        self.t = 100 * FOUR_HOURS_MS
        signal = utc_from_ms(self.t - 1)
        self.meta = {"execution_id":"a", "signal_bar_close_utc":signal, "generated_utc":utc_from_ms(self.t+1),
                     "market_regime":{"state":"crash", "btc_return_24h_pct":-10}}
        self.job = {**self.meta, "archive_dir":str(self.archive), "commit_status":"committed"}
        dm = {"execution_id":"a", "source_signal_bar_close_utc":signal}
        self.oi = [{"timestamp_utc":utc_from_ms(self.t+n*FOUR_HOURS_MS), "sum_open_interest":100+n}
                   for n in range(-6,1)]
        self.inputs = {
            "binance_strength_ranking.json":{"metadata":self.meta,
                "ranking":[{"symbol":"ABCUSDT", "strength_rank":1, "return_24h_pct":-15}]},
            "binance_strength_ranking.csv":"strength_rank,symbol\n1,ABCUSDT\n",
            "binance_derivatives_top50.json":{"metadata":dm,"symbols":[{"symbol":"ABCUSDT"}]},
            "binance_derivatives_history.json":{"metadata":dm,
                "symbols":[{"symbol":"ABCUSDT", "open_interest_history":self.oi}]},
            "pending_execution.json":{"execution_id":"a", "signal_bar_close_utc":signal},
        }
        self.cache = self.root / "binance_history_cache.sqlite3"
        self.publish()

    def publish(self):
        hashes = {}
        for name, data in self.inputs.items():
            raw = (data if isinstance(data,str) else json.dumps(data)).encode()
            (self.archive / name).write_bytes(raw)
            hashes[name] = {"sha256":hashlib.sha256(raw).hexdigest(),"bytes":len(raw)}
        (self.archive / "manifest.json").write_text(json.dumps({**self.meta,"artifacts":hashes}))
        self.job["data_commit"] = {**self.meta, "status":"committed", "artifacts":hashes,
                                   "committed_utc":utc_from_ms(self.t+61500)}

    def insert_bars(self):
        with sqlite3.connect(self.cache) as conn:
            conn.execute("CREATE TABLE history_rows(kind,symbol,at_ms,variant,payload)")
            for n in range(-7,1):
                pos = self.t+n*FOUR_HOURS_MS
                price = 100-n
                payload = json.dumps([pos,price+1,price+2,price-1,price,100,pos+FOUR_HOURS_MS-1])
                for symbol in ("ABCUSDT","OTHERUSDT"):
                    conn.execute("INSERT INTO history_rows VALUES ('usd-m-klines:4h',?,?, '',?)",
                                 (symbol,pos,payload))

    def replay(self):
        return rebuild_archived_direction(self.root,self.job)

    def test_reads_only_verified_archive_oi_and_matching_closed_bars(self):
        self.insert_bars()
        before = {p.relative_to(self.root):p.read_bytes() for p in self.root.rglob("*") if p.is_file()}
        report = self.replay()
        self.assertEqual(report["available_utc"],self.job["data_commit"]["committed_utc"])
        plan, = report["plans"]
        self.assertAlmostEqual(plan["metrics"]["oi_contract_change_24h_pct"],100*(100/94-1))
        self.assertEqual(plan["metrics"]["high_4h"],103)
        self.assertEqual(plan["metrics"]["low_4h"],100)
        self.assertEqual(before,{p.relative_to(self.root):p.read_bytes() for p in self.root.rglob("*") if p.is_file()})

    def test_missing_archived_oi_cannot_be_filled_from_later_oi_db(self):
        self.insert_bars()
        self.oi.pop()
        self.publish()
        (self.root / "binance_research.sqlite3").write_bytes(b"must not be opened")
        plan, = self.replay()["plans"]
        self.assertEqual(plan["direction"],"NEUTRAL")
        self.assertIsNone(plan["metrics"]["oi_contract_change_4h_pct"])

    def test_bad_or_missing_cached_prices_leave_plan_neutral(self):
        self.assertFalse(self.cache.exists())
        plan, = self.replay()["plans"]
        self.assertIsNone(plan["metrics"]["high_4h"])
        self.assertFalse(self.cache.exists())
        self.insert_bars()
        with sqlite3.connect(self.cache) as c:
            broken = json.dumps([self.t-FOUR_HOURS_MS,102,103,100,None,100,self.t-1])
            c.execute("UPDATE history_rows SET payload=? WHERE symbol='ABCUSDT' AND at_ms=?",
                      (broken,self.t-FOUR_HOURS_MS))
        plan, = self.replay()["plans"]
        self.assertIsNone(plan["metrics"]["high_4h"])
        self.assertEqual(plan["direction"],"NEUTRAL")

    def test_uncommitted_job_tampered_snapshot_or_mismatched_receipt_rejected(self):
        self.job["commit_status"]="awaiting_commit"
        with self.assertRaises(SnapshotError):
            self.replay()
        self.job["commit_status"]="committed"
        self.job["data_commit"]["artifacts"]["binance_derivatives_top50.json"]["bytes"] += 1
        with self.assertRaises(SnapshotError):
            self.replay()
        self.publish()
        (self.archive / "binance_derivatives_history.json").write_text("{}")
        with self.assertRaises(SnapshotError):
            self.replay()
