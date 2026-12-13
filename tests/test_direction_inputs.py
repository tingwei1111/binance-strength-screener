"""Time and contract-unit guarantees for directional research inputs."""
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import derivatives_enrichment as d


class DirectionInputsTests(unittest.TestCase):
    def setUp(self):
        self.end = 100 * d.FOUR_HOURS_MS
        self.signal = d.utc_from_ms(self.end - 1)
        self.oi, self.klines = [], []
        for n in range(8):  # Includes one future sample as a leakage check.
            boundary = self.end + (n - 6) * d.FOUR_HOURS_MS
            close = 100 - n
            self.oi.append({"symbol": "ETHFIUSDT", "timestamp": boundary, "sumOpenInterest": 100 + n,
                            "sumOpenInterestValue": 1000 - n * 10})
            self.klines.append([boundary - d.FOUR_HOURS_MS, close + 1, close + 3,
                                close - 2, close, 99, boundary - 1])
        self.history = {"symbol": "ETHFIUSDT", "open_interest_history": d.normalize_oi_history(self.oi)}

    def replay(self, *, history=None, klines=None):
        return d.direction_inputs_from_history(
            self.history if history is None else history, signal_bar_close_utc=self.signal,
            public_klines=self.klines if klines is None else klines,
        )

    def test_pairing_at_close_ignores_future_and_notional(self):
        out = self.replay()
        self.assertEqual(out["as_of_bar_close_utc"], self.signal)
        self.assertAlmostEqual(out["oi_contract_change_24h_pct"], 6.0)
        self.assertAlmostEqual(out["oi_contract_change_4h_pct"], (106 / 105 - 1) * 100)
        self.assertAlmostEqual(out["price_change_24h_pct"], -6.0)
        self.assertAlmostEqual(out["price_change_4h_pct"], (94 / 95 - 1) * 100)
        self.assertEqual((out["high_4h"], out["low_4h"]), (97.0, 92.0))
        old = d.compute_oi_metrics(self.history["open_interest_history"][:-1])
        self.assertAlmostEqual(old["oi_change_24h_pct"], -6.0)

    def test_missing_historical_cell_rejects_only_affected_horizon(self):
        out = self.replay(klines=self.klines[:2] + self.klines[3:])
        self.assertIsNone(out["oi_contract_change_24h_pct"])
        self.assertIsNone(out["price_change_24h_pct"])
        self.assertIsNotNone(out["oi_contract_change_4h_pct"])
        self.assertIsNotNone(out["price_change_4h_pct"])

    def test_stale_or_conflicting_oi_is_not_pairable(self):
        for source in [self.oi[:6], self.oi[:6] + [dict(self.oi[6], timestamp=self.end + 1)],
                       self.oi + [dict(self.oi[6], sumOpenInterest=2)]]:
            with self.subTest(oi=source[-1]):
                out = self.replay(history={"open_interest_history": d.normalize_oi_history(source)})
                for key in ("oi_contract_change_4h_pct", "oi_contract_change_24h_pct",
                            "price_change_4h_pct", "price_change_24h_pct"):
                    self.assertIsNone(out[key])
                self.assertEqual(out["low_4h"], 92.0)

    def test_wrong_candle_interval_and_invalid_ohlc_drop_levels(self):
        for field, value in ((0, self.end - 900000), (2, 80.0), (3, 0.0), (4, float("nan"))):
            bars = [r.copy() for r in self.klines]
            bars[6][field] = value
            with self.subTest(field=field):
                out = self.replay(klines=bars)
                self.assertIsNone(out["price_change_4h_pct"])
                self.assertIsNone(out["high_4h"])
                self.assertIsNone(out["low_4h"])

    def test_raw_archive_supplement_is_read_only_and_symbol_scoped(self):
        old = {"symbol": "ETHFIUSDT", "open_interest_history": self.history["open_interest_history"][:4]}
        self.assertEqual(d.direction_inputs_from_history(old, signal_bar_close_utc=self.signal,
                         public_klines=self.klines, public_oi_history=self.oi[3:]), self.replay())
        self.assertEqual(len(old["open_interest_history"]), 4)
        with self.assertRaisesRegex(ValueError, "symbol"):
            d.direction_inputs_from_history(old, signal_bar_close_utc=self.signal,
                                            public_oi_history=[dict(self.oi[0], symbol="BTCUSDT")])
        for bad in [None, self.signal.replace("Z", ""), d.utc_from_ms(self.end)]:
            self.assertTrue(all(v is None for v in d.build_direction_inputs(bad, [], []).values()))

    def test_published_symbol_and_archive_can_reproduce_existing_fetch_inputs(self):
        observed = datetime.fromtimestamp((self.end + 1000) / 1000, timezone.utc)
        bars = d.normalize_futures_price_history(self.klines, observed_ms=self.end + 1000)
        with (patch.object(d, "fetch_oi_history", return_value=self.history["open_interest_history"][:-1]) as oi,
              patch.object(d, "fetch_futures_price_history", return_value=bars) as price,
              patch.object(d, "fetch_basis_history", return_value=[]),
              patch.object(d, "fetch_funding_history", return_value=[]),
              patch.object(d, "fetch_json", side_effect=[{}, []]) as public):
            row = d.enrich_symbol({"symbol":"ETHFIUSDT","strength_rank":1,"signal_bar_close_utc":self.signal},
                                  {}, {}, observed_at=observed, target_notional_usdt=100)
        self.assertEqual(row["direction_inputs"], self.replay())
        self.assertAlmostEqual(row["oi_change_24h_pct"], -6.0)
        oi.assert_called_once()
        price.assert_called_once()
        self.assertEqual(public.call_count, 2)  # Existing depth and 15m requests.
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            d.write_outputs(folder, {"metadata": {}, "symbols": [row]})
            compact = json.loads((folder / "binance_derivatives_top50.json").read_text())["symbols"][0]
            archived = json.loads((folder / d.HISTORY_OUTPUT_NAME).read_text())["symbols"][0]
        self.assertEqual(compact["direction_inputs"], self.replay())
        self.assertNotIn("futures_price_history", compact)
        self.assertEqual(len(archived["futures_price_history"]), 7)
        self.assertEqual(d.direction_inputs_from_history(archived, signal_bar_close_utc=self.signal), self.replay())


if __name__ == "__main__":
    unittest.main()
