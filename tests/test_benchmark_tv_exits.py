"""Offline completeness and provenance tests for the TradingView proxy sample."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import benchmark_tv_exits as tv


class TradingViewExitBenchmarkTests(unittest.TestCase):
    def test_frozen_entry_window_and_exact_original_counts(self):
        hashes = {}
        manifest = json.loads(tv.source(tv.TV / 'run_manifest.json', hashes))
        for mode, symbol, total, matched in [
            ('A', 'BTCUSDT', 54, 46), ('A', 'ETHUSDT', 46, 41),
            ('B', 'BTCUSDT', 124, 107), ('B', 'ETHUSDT', 110, 97),
        ]:
            rows = tv.read_entries(symbol, mode, manifest, hashes)
            self.assertEqual(len(rows), total)
            self.assertEqual(sum(tv.START <= t < tv.END for t in rows), matched)
        self.assertEqual(len(hashes), 5)
        self.assertEqual(tv.utc(tv.START), '2026-02-01T00:00:00Z')
        self.assertEqual(tv.utc(tv.END), '2026-08-01T00:00:00Z')
        next(r for r in manifest['runs'] if r['file'] == 'btc_a_legacy10.csv')['sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'INPUT_HASH_MISMATCH'):
            tv.read_entries('BTCUSDT', 'A', manifest, hashes)

    def test_funding_continuity_and_missing_slot(self):
        for symbol in tv.TICKS:
            self.assertEqual(len(tv.read_funding(symbol, {})), 182 * 3)
        data = json.loads((tv.FUNDING / 'BTCUSDT_funding.json').read_text())
        data['records'].pop(10)
        with patch.object(tv, 'source', return_value=json.dumps(data)):
            with self.assertRaisesRegex(ValueError, 'INCOMPLETE_FUNDING_SLOTS'):
                tv.read_funding('BTCUSDT', {})

    def test_missing_path_and_wrong_time_units_fail(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'BTCUSDT.csv'
            for t in [tv.START, tv.START * 1000]:
                path.write_text('open_time,close_time,open,high,low,close,volume\n'
                                f'{t},{t+tv.BAR_MS-1},100,101,99,100,100\n')
                with self.assertRaisesRegex(ValueError, 'INCOMPLETE_PRICE_PATH'):
                    tv.read_market(path, {})

    def test_aligned_entry_projection_no_double_slippage_or_late_truncation(self):
        at = tv.END - tv.BAR_MS
        end = at + tv.HORIZON_MS
        bars = {t: {'open': 100., 'open_time': t} for t in range(at, end, tv.BAR_MS)}
        events = [{'fundingTime': t} for t in (at, at+1, end, end+1)]
        s = tv.sample('BTCUSDT', 'A', at, 101., 3., bars, events)
        self.assertEqual(s['row']['simulated_entry_price'], 101.)
        self.assertEqual(s['row']['initial_stop'], 98.)
        self.assertEqual(s['funding'], events[1:3])
        self.assertEqual(len(s['bars']), 288)
        self.assertEqual(s['through_ms'], end)
        with self.assertRaisesRegex(ValueError, 'ENTRY_OPEN_MISMATCH'):
            tv.sample('BTCUSDT', 'A', at, 100., 3., bars, events)
        with self.assertRaisesRegex(ValueError, 'INVALID_ENTRY'):
            tv.sample('BTCUSDT', 'A', tv.END, 101., 3., bars, events)


if __name__ == '__main__':
    unittest.main()
