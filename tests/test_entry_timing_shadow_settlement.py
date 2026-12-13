from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from urllib.parse import parse_qs, urlsplit

from entry_timing_shadow import record_shadow_observation
from entry_timing_shadow_settlement import load_shadow_market_inputs, settle_shadow_entries
from tests.test_entry_timing_shadow import fixture, observe


class EntryTimingShadowSettlementTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.data = Path(self.temp.name)
        candidate, bars, depth, quote, at = fixture()
        observation = observe(candidate, bars, depth, quote, at)
        record_shadow_observation(self.data / "entry_timing_shadow.sqlite3", observation)
        self.entry = observation["branches"]["pivot_breakout"]["entry"]
        self.now = datetime.fromtimestamp((at + 25 * 3600000) / 1000, timezone.utc)
        self.at = at
        self.calls = []

    def fake_fetch(self, url, *, attempts):
        self.assertEqual(attempts, 1)
        self.assertTrue(url.startswith("https://fapi.binance.com/fapi/v1/"))
        self.calls.append(url)
        parsed = urlsplit(url)
        query = parse_qs(parsed.query)
        if parsed.path.endswith("klines"):
            self.assertEqual(query["interval"], ["5m"])
            start, end = int(query["startTime"][0]), int(query["endTime"][0])
            return [[t, "103.15", "104", "100", "103.15", "10", t + 299999]
                    for t in range(start, end + 1, 300000)]
        self.assertTrue(parsed.path.endswith("fundingRate"))
        return []

    def settle(self, **kwargs):
        return settle_shadow_entries(self.data, now=self.now, fetcher=self.fake_fetch, **kwargs)

    def test_mature_entry_settles_and_repeat_uses_no_network(self):
        db = self.data / "entry_timing_shadow.sqlite3"
        before = hashlib.sha256(db.read_bytes()).hexdigest()
        result = self.settle()
        self.assertEqual(result["requests_this_run"], 2)
        self.assertEqual(result["settled_entries"], 1)
        inputs = load_shadow_market_inputs(self.data)
        self.assertTrue(inputs[self.entry["shadow_id"]]["funding_checked"])
        self.assertEqual(hashlib.sha256(db.read_bytes()).hexdigest(), before)
        repeat = self.settle()
        self.assertEqual(repeat["requests_this_run"], 0)
        self.assertEqual(repeat["skipped_complete"], 1)
        self.assertEqual(len(self.calls), 2)
        report = json.loads((self.data / "entry_timing_shadow_report.json").read_text())
        self.assertFalse(report["can_authorize_execution"])
        self.assertEqual(report["outcomes"][0]["status"], "complete")

    def test_unmatured_entry_does_not_fetch(self):
        result = settle_shadow_entries(self.data, now=datetime.fromtimestamp(self.at / 1000, timezone.utc), fetcher=self.fake_fetch)
        self.assertEqual(result["pending_horizon"], 1)
        self.assertEqual(result["requests_this_run"], 0)
        self.assertEqual(self.calls, [])
        self.assertFalse((self.data / "entry_timing_shadow_market_inputs.json").exists())

    def test_unicode_exchange_symbol_does_not_block_other_entries(self):
        candidate, bars, depth, quote, at = fixture()
        candidate.update(symbol='測試USDT',plan_id='unicode-plan')
        candidate['lifecycle']['signal_id']='unicode-signal'
        record_shadow_observation(self.data / 'entry_timing_shadow.sqlite3',observe(candidate,bars,depth,quote,at))
        result=self.settle()
        self.assertEqual(result['status'],'complete')
        self.assertEqual(result['settled_entries'],2)
        self.assertEqual(result['requests_this_run'],4)
        self.assertEqual(len(load_shadow_market_inputs(self.data)),2)

    def test_one_request_budget_preserves_prices_and_resumes_funding(self):
        result = self.settle(max_requests=1)
        self.assertEqual(result["requests_this_run"], 1)
        self.assertEqual(result["errors"][0]["reason"], "PUBLIC_REQUEST_BUDGET_EXHAUSTED")
        partial = load_shadow_market_inputs(self.data)[self.entry["shadow_id"]]
        self.assertTrue(partial["bars"])
        self.assertNotEqual(partial.get("funding_checked"), True)
        resumed = self.settle(max_requests=1)
        self.assertEqual(resumed["requests_this_run"], 1)
        self.assertEqual(resumed["settled_entries"], 1)
        self.assertEqual(len(self.calls), 2)

    def test_http_451_stops_without_fallback(self):
        calls = []
        def rejected(url, *, attempts):
            calls.append(url)
            raise RuntimeError("HTTP 451 restricted")
        result = settle_shadow_entries(self.data, now=self.now, fetcher=rejected)
        self.assertEqual(len(calls), 1)
        self.assertEqual(result["requests_this_run"], 1)
        self.assertEqual(result["errors"][0]["reason"], "PUBLIC_HTTP_451")
        self.assertEqual(result["settled_entries"], 0)

    def test_offline_only_reads_public_cache(self):
        result = self.settle(fetch_market=False)
        self.assertEqual(result["requests_this_run"], 0)
        self.assertEqual(self.calls, [])
        self.assertEqual(result["errors"][0]["reason"], "PUBLIC_CACHE_MISSING_OR_INCOMPLETE")

    def test_invalid_cache_is_preserved_and_fail_closed(self):
        cache = self.data / "entry_timing_shadow_market_inputs.json"
        cache.write_text('{"broken":true}')
        result = self.settle()
        self.assertEqual(result["reason"], "SHADOW_OR_MARKET_CACHE_INVALID")
        self.assertEqual(cache.read_text(), '{"broken":true}')
        self.assertEqual(self.calls, [])
        with self.assertRaises(ValueError):
            load_shadow_market_inputs(self.data)

    def test_market_hash_mismatch_is_not_used_or_overwritten(self):
        self.settle()
        cache = self.data / "entry_timing_shadow_market_inputs.json"
        value = json.loads(cache.read_text())
        value["entries"][self.entry["shadow_id"]]["market"]["funding_checked"] = False
        cache.write_text(json.dumps(value))
        before = cache.read_bytes()
        result = self.settle()
        self.assertEqual(result["reason"], "SHADOW_OR_MARKET_CACHE_INVALID")
        self.assertEqual(cache.read_bytes(), before)
        self.assertEqual(len(self.calls), 2)

    def test_incomplete_price_response_stops_and_can_be_retried(self):
        def incomplete(url, *, attempts):
            self.calls.append(url)
            return []
        result = settle_shadow_entries(self.data, now=self.now, fetcher=incomplete)
        self.assertEqual(result["requests_this_run"], 1)
        self.assertEqual(result["settled_entries"], 0)
        self.assertEqual(result["errors"][0]["reason"], "PUBLIC_FETCH_OR_VALIDATION_FAILED")
        repaired = self.settle()
        self.assertEqual(repaired["settled_entries"], 1)
        self.assertEqual(repaired["requests_this_run"], 2)

    def test_request_cap_and_missing_database(self):
        with self.assertRaises(ValueError):
            self.settle(max_requests=9)
        absent = self.data / "absent"
        result = settle_shadow_entries(absent, now=self.now, fetcher=self.fake_fetch)
        self.assertEqual(result["reason"], "SHADOW_DATABASE_UNAVAILABLE")
        self.assertFalse(absent.exists())


if __name__ == "__main__":
    unittest.main()
