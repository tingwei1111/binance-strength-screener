"""Dual-unit OI diagnostics use closed USD-M bars and the published healthy-pullback flag."""
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import derivatives_enrichment as de


class DualOIDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        self.boundary = 100 * de.FOUR_HOURS_MS
        self.signal = de.utc_from_ms(self.boundary - 1)
        self.samples = []
        self.klines = []
        for i in range(8):
            at = self.boundary + (i - 6) * de.FOUR_HOURS_MS
            price = 100 - i
            self.samples.append({"timestamp_utc": de.utc_from_ms(at),
                                 "sum_open_interest": 100 + i,
                                 "sum_open_interest_value_usdt": 1000 - 10 * i})
            self.klines.append([at - de.FOUR_HOURS_MS, price, price + 1, price - 1,
                                price, 50, at - 1])

    def replay(self, *, samples=None, klines=None, pullback=False):
        return de.oi_diagnostics_from_history(
            {"open_interest_history": self.samples if samples is None else samples},
            signal_bar_close_utc=self.signal, healthy_pullback=pullback,
            public_klines=self.klines if klines is None else klines)

    def test_two_units_on_same_price_grid_without_lookahead(self):
        result = self.replay()
        self.assertTrue(result["paired_both_windows"])
        day = result["windows"]["24h"]
        self.assertTrue(day["quadrant_differs"])
        self.assertEqual(day["start"]["contract_oi"], 100)
        self.assertEqual(day["end"]["contract_oi"], 106)
        self.assertEqual(day["end"]["price_close_utc"], self.signal)
        self.assertEqual(day["end"]["oi_utc"], de.utc_from_ms(self.boundary))
        self.assertAlmostEqual(day["price_change_pct"], -6.0)
        self.assertAlmostEqual(day["notional_change_pct"], -6.0)
        self.assertAlmostEqual(day["contract_change_pct"], 6.0)
        self.assertEqual(day["contract_quadrant"], "C_SHORT_BUILDUP")
        self.assertEqual(day["notional_quadrant"], "D_LONG_LIQUIDATION")
        self.assertFalse(result["trade_allowed_differs"])
        result = self.replay(pullback=True)
        self.assertTrue(result["notional_trade_allowed"])
        self.assertFalse(result["contract_trade_allowed"])
        self.assertTrue(result["trade_allowed_differs"])
        self.assertEqual(result["windows"]["4h"]["notional_reason"], "OI_D_HEALTHY_PULLBACK")

    def test_stale_oi_has_exact_missing_grid_and_no_prior_substitution(self):
        result = self.replay(samples=self.samples[:6] + self.samples[7:])
        self.assertFalse(result["paired_both_windows"])
        self.assertIsNone(result["trade_allowed_differs"])
        self.assertIsNone(result["contract_trade_allowed"])
        day = result["windows"]["24h"]
        self.assertIsNone(day["quadrant_differs"])
        self.assertIsNone(day["contract_change_pct"])
        self.assertEqual(day["contract_quadrant"], "UNAVAILABLE")
        self.assertEqual(day["unavailable_cells_utc"],
                         {"contract": [de.utc_from_ms(self.boundary)], "notional": [de.utc_from_ms(self.boundary)]})
        self.assertAlmostEqual(day["price_change_pct"], -6.0)

    def test_conflicting_duplicate_is_unit_and_horizon_specific(self):
        samples = self.samples + [dict(self.samples[2], sum_open_interest_value_usdt=500)]
        result = self.replay(samples=samples)
        self.assertTrue(result["windows"]["4h"]["available"])
        self.assertFalse(result["windows"]["24h"]["available"])
        self.assertEqual(result["windows"]["24h"]["unavailable_cells_utc"],
                         {"notional": [self.samples[2]["timestamp_utc"]]})
        self.assertIsNone(result["notional_trade_allowed"])
        self.assertFalse(result["contract_trade_allowed"])
        self.assertIsNone(result["trade_allowed_differs"])

    def test_duplicate_matches_and_missing_prices(self):
        self.assertEqual(self.replay(samples=list(reversed(self.samples + self.samples[2:3]))), self.replay())
        result = self.replay(klines=self.klines[:3] + self.klines[4:])
        self.assertFalse(result["paired_both_windows"])
        self.assertEqual(result["windows"]["24h"]["unavailable_cells_utc"], {"price": [self.samples[3]["timestamp_utc"]]})
        self.assertTrue(result["windows"]["4h"]["available"])
        self.assertIsNone(result["windows"]["24h"]["price_change_pct"])
        self.assertIsNone(result["windows"]["24h"]["quadrant_differs"])

    def test_unknown_pullback_keeps_d_direction_but_marks_undetermined_permission(self):
        result = self.replay(pullback=None)
        self.assertTrue(result["paired_both_windows"])
        self.assertTrue(result["windows"]["4h"]["quadrant_differs"])
        self.assertEqual(result["windows"]["4h"]["notional_reason"], "HEALTHY_PULLBACK_UNAVAILABLE")
        self.assertIsNone(result["healthy_pullback"])
        self.assertFalse(result["contract_trade_allowed"])
        self.assertIsNone(result["notional_trade_allowed"])
        self.assertIsNone(result["trade_allowed_differs"])

    def test_bad_signal_never_creates_endpoints(self):
        result = de.oi_diagnostics_from_history({}, signal_bar_close_utc=de.utc_from_ms(self.boundary),
                                                healthy_pullback=False)
        self.assertEqual(result["alignment_error"], "INVALID_SIGNAL_CLOSE")
        self.assertIsNone(result["windows"]["4h"]["start"])
        self.assertFalse(result["paired_both_windows"])

    def test_live_payload_and_archived_replay_match_and_keep_formal_notional_rule(self):
        observed = datetime.fromtimestamp((self.boundary + 1) / 1000, timezone.utc)
        bars = de.normalize_futures_price_history(self.klines, observed_ms=self.boundary)
        with (patch.object(de, "fetch_oi_history", return_value=self.samples[:-1]),
              patch.object(de, "fetch_futures_price_history", return_value=bars),
              patch.object(de, "fetch_basis_history", return_value=[]),
              patch.object(de, "fetch_funding_history", return_value=[]),
              patch.object(de, "fetch_json", side_effect=[{}, []]) as fetch):
            row = de.enrich_symbol({"symbol": "AAAUSDT", "strength_rank": 1,
                                    "signal_bar_close_utc": self.signal, "healthy_pullback": True},
                                   {}, {}, observed_at=observed, target_notional_usdt=10000)
        self.assertEqual(fetch.call_count, 2)
        self.assertTrue(row["oi_trade_allowed"])
        self.assertFalse(row["oi_diagnostics"]["contract_trade_allowed"])
        self.assertAlmostEqual(row["oi_change_24h_pct"], -6.0)
        with tempfile.TemporaryDirectory() as path:
            out = Path(path)
            de.write_outputs(out, {"metadata": {}, "symbols": [row]})
            published = json.loads((out / "binance_derivatives_top50.json").read_text())["symbols"][0]
            archived = json.loads((out / de.HISTORY_OUTPUT_NAME).read_text())["symbols"][0]
        self.assertEqual(published["oi_diagnostics"], self.replay(pullback=True))
        self.assertEqual(published["oi_diagnostics"], de.oi_diagnostics_from_history(
            archived, signal_bar_close_utc=self.signal, healthy_pullback=True))


if __name__ == "__main__":
    unittest.main()
