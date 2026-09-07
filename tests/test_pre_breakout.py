from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from pre_breakout import build_watchlist, write_outputs


def row(symbol: str, rank: int = 1, *, score_inputs: bool = True) -> dict[str, object]:
    return {
        "symbol": symbol,
        "strength_rank": rank,
        "long_candidate": True,
        "four_hour_uptrend": True,
        "daily_uptrend": True,
        "market_regime_not_crash": True,
        "execution_state": "normal",
        "contract_data_complete": True,
        "quality_contract_risk_pass": True,
        "execution_ready": False,
        "vcp_contraction_ratio": 0.55 if score_inputs else 1.10,
        "volume_dryup_ratio": 0.55 if score_inputs else 1.10,
        "ma_spread_pct": 1.5 if score_inputs else 5.0,
        "pivot_distance_atr": 0.8 if score_inputs else 3.0,
        "shakeout": True,
        "close": 98.0,
        "prior_high_20": 100.0,
        "atr14": 2.0,
        "ema20": 95.0,
        "ema50": 90.0,
        "support_20": 92.0,
        "strength_score": 2.0,
        "alpha_raw_pct": 4.0,
        "return_24h_pct": 3.0,
        "atr14_pct": 2.0,
        "crowding_multiplier": 1.0,
        "market_regime_state": "risk_on",
    }


class PreBreakoutTests(unittest.TestCase):
    def test_selects_compressed_top50_without_marking_it_executable(self) -> None:
        metadata, selected = build_watchlist(
            {
                "metadata": {
                    "execution_id": "run-1",
                    "generated_utc": "2026-09-06T10:00:00Z",
                    "signal_bar_close_utc": "2026-09-06T07:59:59.999000Z",
                },
                "ranking": [row("AAAUSDT"), row("BBBUSDT", 2, score_inputs=False)],
            }
        )
        self.assertEqual(metadata["selected_count"], 1)
        self.assertEqual(selected[0]["symbol"], "AAAUSDT")
        self.assertEqual(selected[0]["status"], "WATCH")
        self.assertFalse(selected[0]["execution_ready"])
        self.assertGreaterEqual(selected[0]["pre_breakout_score"], 50.0)
        self.assertGreater(selected[0]["entry_trigger"], selected[0]["close"])

    def test_already_above_pivot_is_triggered_4h_but_not_a_live_order(self) -> None:
        candidate = row("AAAUSDT")
        candidate["close"] = 100.2
        metadata, selected = build_watchlist(
            {
                "metadata": {"signal_bar_close_utc": "bar"},
                "ranking": [candidate],
            }
        )
        self.assertEqual(metadata["selected_count"], 1)
        self.assertEqual(selected[0]["status"], "TRIGGERED_4H")
        self.assertFalse(selected[0]["execution_ready"])

    def test_outputs_have_lineage_and_tradingview_file(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            metadata, rows = write_outputs(
                output,
                {
                    "metadata": {
                        "execution_id": "run-1",
                        "signal_bar_close_utc": "bar",
                    },
                    "ranking": [row("AAAUSDT")],
                },
            )
            payload = json.loads((output / "binance_pre_breakout_watchlist.json").read_text())
            self.assertEqual(payload["metadata"]["execution_id"], "run-1")
            self.assertEqual(payload["metadata"]["selected_count"], len(rows))
            self.assertEqual(
                (output / "tradingview_pre_breakout_top5.txt").read_text(),
                "BINANCE:AAAUSDT.P\n",
            )


if __name__ == "__main__":
    unittest.main()
