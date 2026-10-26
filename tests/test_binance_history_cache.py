"""Offline cache/freshness/recovery contracts; every test uses an isolated DB."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import binance_history_cache as history
from binance_rate_limit import BinanceBudgetError, BinanceRateLimitError, RateLimitStateError
import derivatives_enrichment as derivatives


BAR = history.FOUR_HOURS_MS
DAY = history.FUNDING_REFRESH_MS


def bar(at):
    return [at, "100", "102", "99", "101", "2", at + BAR - 1]


def funding(at, *, rate="0.0001", variant="Regular"):
    return {"symbol": "BTCUSDT", "fundingTime": at, "fundingRate": rate,
            "markPrice": "100", "rateType": variant}


class FakeAPI:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def __call__(self, url, *, validator):
        query = parse_qs(urlsplit(url).query)
        start, end, limit = [int(query[key][0]) for key in ("startTime", "endTime", "limit")]
        self.calls.append((start, end, limit))
        at = (lambda row: int(row[0])) if urlsplit(url).path.endswith("klines") else (lambda row: int(row["fundingTime"]))
        result = [row for row in sorted(self.rows, key=at) if start <= at(row) <= end][:limit]
        validator(result)
        return result


class HistoryCacheTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.path = Path(self.folder.name) / "history.sqlite3"
        env = patch.dict(os.environ, {history.CACHE_ENV: str(self.path)})
        env.start()
        self.addCleanup(env.stop)

    def klines(self, api, start=0, end=3 * BAR):
        return history.fetch_closed_klines("BTCUSDT", interval="4h", start_ms=start,
                    end_ms=end, fetch=api, make_url=derivatives.futures_url, now_ms=end)

    def funding(self, api, start=0, end=3 * DAY, now=4 * DAY):
        return history.fetch_published_funding("BTCUSDT", start_ms=start, end_ms=end,
                    fetch=api, make_url=derivatives.futures_url, now_ms=now)

    def test_closed_bars_reused_and_next_slot_fetches_only_missing_bar(self):
        api = FakeAPI([bar(at) for at in range(0, 4 * BAR, BAR)])
        first = self.klines(api)
        self.assertEqual(self.klines(api), first)
        self.assertEqual(len(api.calls), 1)
        shifted = self.klines(api, start=BAR, end=4 * BAR)
        self.assertEqual([row[0] for row in shifted], [BAR, 2 * BAR, 3 * BAR])
        self.assertEqual(api.calls, [(0, 3 * BAR - 1, 3), (3 * BAR, 4 * BAR - 1, 1)])

    def test_missing_prefix_or_middle_never_becomes_cached_coverage(self):
        api = FakeAPI([bar(BAR)])
        self.assertEqual(len(self.klines(api)), 1)
        api.rows += [bar(0), bar(2 * BAR)]
        self.assertEqual(len(self.klines(api)), 3)
        self.assertEqual(api.calls[1:], [(0, BAR - 1, 1), (2 * BAR, 3 * BAR - 1, 1)])

    def test_future_or_unclosed_rows_not_cached(self):
        api = FakeAPI([])
        with self.assertRaisesRegex(ValueError, "INVALID_CLOSED_HISTORY_RANGE"):
            history.fetch_closed_klines("BTCUSDT", interval="4h", start_ms=0,
                end_ms=BAR, fetch=api, make_url=derivatives.futures_url, now_ms=BAR - 1)
        self.assertFalse(self.path.exists())
        invalid = bar(0)
        invalid[6] = 2 * BAR - 1
        api.rows = [invalid]
        with self.assertRaisesRegex(ValueError, "INVALID_HISTORY_KLINE_TIME"):
            self.klines(api)
        with sqlite3.connect(self.path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM history_rows").fetchone()[0], 0)

    def test_same_symbol_concurrent_readers_share_one_fetch(self):
        api = FakeAPI([bar(at) for at in range(0, 3 * BAR, BAR)])
        def delayed(*args, **kwargs):
            time.sleep(0.02)
            return api(*args, **kwargs)
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: self.klines(delayed), range(4)))
        self.assertTrue(all(result == results[0] for result in results))
        self.assertEqual(len(api.calls), 1)

    def test_separate_processes_coalesce_same_symbol_fetch(self):
        log = Path(self.folder.name) / "fetches.log"
        script = '''
import sys,time
from pathlib import Path
from binance_history_cache import fetch_closed_klines,FOUR_HOURS_MS
from derivatives_enrichment import futures_url
def fake(url,validator):
    with Path(sys.argv[1]).open('a') as handle:
        handle.write('fetch\\n')
    time.sleep(.03)
    rows=[[0,'100','102','99','101','2',FOUR_HOURS_MS-1]]
    validator(rows)
    return rows
assert len(fetch_closed_klines('BTCUSDT',interval='4h',start_ms=0,
    end_ms=FOUR_HOURS_MS,fetch=fake,make_url=futures_url,now_ms=FOUR_HOURS_MS))==1
'''
        def invoke(_):
            return subprocess.run([sys.executable, "-c", script, str(log)],
                                  cwd=Path(history.__file__).parent, text=True,
                                  capture_output=True, timeout=15)
        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(invoke, range(3)))
        self.assertTrue(all(result.returncode == 0 for result in results),
                        [result.stderr for result in results])
        self.assertEqual(log.read_text().splitlines(), ["fetch"])

    def test_derivative_window_and_normalization_contract_are_preserved(self):
        now = 100 * BAR + 1000
        api = FakeAPI([bar(at) for at in range(95 * BAR, 101 * BAR, BAR)])
        with patch.object(derivatives, "fetch_json", side_effect=api):
            result = derivatives.fetch_futures_price_history("BTCUSDT", observed_ms=now, limit=4)
            again = derivatives.fetch_futures_price_history("BTCUSDT", observed_ms=now, limit=4)
        self.assertEqual(result, again)
        self.assertEqual([row["open_time"] for row in result], [97 * BAR, 98 * BAR, 99 * BAR])
        self.assertEqual(len(api.calls), 1)
        self.assertEqual(result[-1]["close"], 101.0)

    def test_recent_funding_is_refetched_and_late_publication_is_discovered(self):
        api = FakeAPI([funding(DAY), funding(2 * DAY)])
        first = self.funding(api, now=3 * DAY)
        api.rows.append(funding(3 * DAY))
        second = self.funding(api, now=3 * DAY)
        self.assertEqual(len(first), 2)
        self.assertEqual(len(second), 3)
        self.assertEqual(api.calls[1], (2 * DAY + 1, 3 * DAY, 1000))
        # Once historical coverage has been checked after publication settles,
        # wholly older requests share the persisted result without network I/O.
        self.funding(api, now=5 * DAY)
        before = len(api.calls)
        self.funding(api, start=DAY, end=3 * DAY, now=5 * DAY)
        self.assertEqual(len(api.calls), before)

    def test_empty_recent_funding_is_not_frozen_as_historical_coverage(self):
        api = FakeAPI([])
        self.assertEqual(self.funding(api, start=3 * DAY, now=3 * DAY), [])
        api.rows = [funding(3 * DAY)]
        self.assertEqual(len(self.funding(api, start=3 * DAY, now=3 * DAY)), 1)
        self.assertEqual(len(api.calls), 2)

    def test_funding_conflict_rolls_back_new_rows_and_coverage(self):
        api = FakeAPI([funding(DAY)])
        self.funding(api, now=2 * DAY)
        api.rows = [funding(DAY, rate=".5"), funding(2 * DAY)]
        # Force an overlapping old interval by extending the requested prefix.
        with sqlite3.connect(self.path) as db:
            db.execute("DELETE FROM funding_coverage")
        with self.assertRaisesRegex(ValueError, "CONFLICTING_HISTORY_ROW"):
            self.funding(api, now=4 * DAY)
        with sqlite3.connect(self.path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM history_rows").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM funding_coverage").fetchone()[0], 0)

    def test_disappearing_published_event_fails_instead_of_synthesizing_complete_data(self):
        api = FakeAPI([funding(3 * DAY)])
        self.funding(api, now=3 * DAY)
        api.rows = []
        with self.assertRaisesRegex(ValueError, "INCOMPLETE_FUNDING_REFRESH"):
            self.funding(api, now=3 * DAY)

    def test_funding_paginates_with_timestamp_overlap_and_keeps_both_types(self):
        rows = [funding(at) for at in range(1, 1001)]
        rows.append(funding(1000, variant="Special"))
        rows.append(funding(1001))
        api = FakeAPI(rows)
        result = self.funding(api, end=2000)
        self.assertEqual(len(result), 1002)
        self.assertEqual(api.calls[1], (1000, 2000, 1000))
        self.assertEqual({row["rateType"] for row in result if row["fundingTime"] == 1000},
                         {"REGULAR", "SPECIAL"})
        self.assertEqual(self.funding(api, end=2000), result)
        self.assertEqual(len(api.calls), 2)

    def test_failed_funding_page_does_not_record_incomplete_coverage(self):
        api = FakeAPI([funding(at) for at in range(1, 1001)])
        calls = 0
        def fail_second(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise RuntimeError("offline simulated failure")
            return api(*args, **kwargs)
        with self.assertRaisesRegex(RuntimeError, "simulated failure"):
            self.funding(fail_second, end=2000)
        with sqlite3.connect(self.path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM funding_coverage").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM history_rows").fetchone()[0], 0)

    def test_funding_future_end_never_records_future_coverage(self):
        api = FakeAPI([funding(3 * DAY), funding(4 * DAY)])
        rows = self.funding(api, end=4 * DAY, now=3 * DAY)
        self.assertEqual([row["fundingTime"] for row in rows], [3 * DAY])
        self.assertEqual(api.calls[0][1], 3 * DAY)

    def test_derivative_funding_output_is_still_normalized(self):
        api = FakeAPI([funding(DAY)])
        with patch.object(derivatives, "fetch_json", side_effect=api):
            result = derivatives.fetch_funding_history("BTCUSDT", start_ms=0, end_ms=2 * DAY)
        self.assertEqual(result[0]["funding_rate"], .0001)
        self.assertEqual(result[0]["mark_price"], 100.0)
        self.assertEqual(result[0]["rate_type"], "REGULAR")

    def test_enrichment_propagates_cooldown_budget_and_state_errors(self):
        errors = [BinanceRateLimitError("fapi.binance.com", 429, 120, 0),
                  BinanceBudgetError("fapi.binance.com", "concurrency", 120, 0),
                  RateLimitStateError("invalid shared gate")]
        for error in errors:
            with self.subTest(error=type(error).__name__):
                with patch.object(derivatives, "fetch_oi_history", side_effect=error):
                    with self.assertRaises(type(error)):
                        derivatives.enrich_symbol({"symbol": "BTCUSDT", "strength_rank": 1}, {}, {},
                            observed_at=datetime.now(timezone.utc), target_notional_usdt=10000)

    def test_collect_enrichment_does_not_turn_cooldown_into_fallback_rows(self):
        root = Path(self.folder.name)
        ranking = root / "ranking.json"
        universe = root / "universe.json"
        snapshot = root / "snapshot.json"
        ranking.write_text(json.dumps({"metadata": {"execution_id": "x"},
                                      "ranking": [{"symbol": "BTCUSDT", "strength_rank": 1}]}))
        universe.write_text(json.dumps({"symbols": []}))
        snapshot.write_text(json.dumps({"metadata": {"execution_id": "x"}, "symbols": []}))
        with patch.object(derivatives, "enrich_symbol",
                          side_effect=BinanceRateLimitError("fapi.binance.com", 429, 120, 0)):
            with self.assertRaises(BinanceRateLimitError):
                derivatives.collect_enrichment(ranking, universe, snapshot, workers=1,
                                               target_notional_usdt=10000)


if __name__ == "__main__":
    unittest.main()
