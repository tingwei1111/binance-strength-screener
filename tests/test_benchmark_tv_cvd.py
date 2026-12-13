"""Offline checks for the frozen-entry spot CVD diagnostic."""
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import benchmark_tv_cvd as cvd


class TradingViewSpotCvdTests(unittest.TestCase):
    def test_original_csv_hash_and_zip_digest_guard(self):
        self.assertEqual(len(cvd.SPOT_SHA), 2)
        self.assertTrue(all(len(hashes) == 7 for hashes in cvd.SPOT_SHA.values()))
        cvd.verified(cvd.ENTRIES, cvd.ENTRIES_SHA)
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'BTCUSDT-5m-2026-01.zip'
            path.write_bytes(b'untrusted archive')
            with self.assertRaisesRegex(ValueError, 'INPUT_HASH_MISMATCH'):
                cvd.read_spot(Path(tmp), 'BTCUSDT')

    def test_spot_microseconds_and_base_volume_checks(self):
        step = cvd.FIVE_MIN_US
        rows = [[t, 1, 1, 1, 1, 4, t + step - 1, 30, 4, 3, 27, 0]
                for t in range(0, 48 * step, step)]
        self.assertEqual(cvd.aggregate(rows, 0, 48 * step),
                         {cvd.INTERVAL_MS: {'base_volume': 192., 'taker_buy_base_volume': 144.}})
        for invalid in (rows[:-1], rows + rows[:1], rows[1:], rows[:47] + rows[:1]):
            with self.assertRaises(ValueError):
                cvd.aggregate(invalid, 0, 48 * step)
        for column, value in [(6, 299999), (5, float('inf')), (9, float('nan')), (9, 4.1), (9, -1)]:
            with self.subTest(column=column, value=value), self.assertRaises(ValueError):
                first = rows[0][:]
                first[column] = value
                cvd.aggregate([first] + rows[1:], 0, 48 * step)

    def test_boundary_cannot_use_just_closed_candle(self):
        h = cvd.INTERVAL_MS
        bars = {i * h: {'base_volume': 10, 'taker_buy_base_volume': 4} for i in range(1, 7)}
        bars[7*h] = {'base_volume': 100, 'taker_buy_base_volume': 100}
        self.assertEqual(cvd.prior_cvd(bars, 7*h), (6*h, -.2))
        self.assertEqual(cvd.prior_cvd(bars, 7*h+1), (7*h, .6))
        del bars[3*h]
        with self.assertRaises(KeyError):
            cvd.prior_cvd(bars, 7*h)

    def test_skips_and_empty_groups(self):
        rows = [{'positive': True, '1R_net_r': -.3}, {'positive': False, '1R_net_r': .5}]
        s = cvd.summarize(rows)
        self.assertEqual(s['all']['wins'], 1)
        self.assertEqual(s['positive']['retained_pct'], 50.)
        self.assertEqual(s['positive']['net_r_per_original'], -.15)
        empty = cvd.summarize(rows[:1])['nonpositive']
        self.assertIsNone(empty['mean_net_r'])
        self.assertEqual(empty['net_r_per_original'], 0.)

    def test_frozen_sample_is_not_pooled_and_zero_is_nonpositive(self):
        h = cvd.INTERVAL_MS
        bars = {t: {'base_volume': 4, 'taker_buy_base_volume': 2}
                for t in range(1767225600000, 1785542400000, h)}
        with patch.object(cvd, 'read_spot', return_value=bars):
            rows, report = cvd.benchmark(Path('unused'))
        self.assertFalse(report['promotion_allowed'])
        self.assertEqual(len(rows), 291)
        for row in rows:
            self.assertLess(datetime.fromisoformat(row['cvd_through_utc']),
                            datetime.fromisoformat(row['entry_utc']))
        for mode, btc, eth in [('A', 46, 41), ('B', 107, 97)]:
            group = report['modes'][mode]
            self.assertEqual(group['nonpositive']['n'], btc + eth)
            self.assertEqual(group['by_symbol']['BTCUSDT']['all']['n'], btc)
            self.assertEqual(group['by_symbol']['ETHUSDT']['all']['n'], eth)


if __name__ == '__main__':
    unittest.main()
