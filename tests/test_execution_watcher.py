from __future__ import annotations

import tempfile
import unittest
import json
from unittest.mock import patch
from datetime import datetime, timezone
from pathlib import Path

from pending_execution import (
    PENDING_SCHEMA_VERSION,
    arm_candidates,
    evaluate_pending_candidate,
    watch_pending,
)
from margin_risk import margin_safety
import run_daily_pipeline
from run_daily_pipeline import PUBLISHED_FILES, publish_outputs


class ExecutionWatcherTests(unittest.TestCase):
    observed = datetime(2026, 9, 6, 12, 0, 20, tzinfo=timezone.utc)

    @staticmethod
    def candidate(**overrides: object) -> dict[str, object]:
        row: dict[str, object] = {
            "candidate_id": "AAAUSDT:2026-09-06T11:59:59Z",
            "status": "PENDING",
            "market_regime_state": "risk_on",
            "entry_status": "waiting_15m_confirmation",
            "expires_utc": "2026-09-06T12:30:00Z",
            "symbol": "AAAUSDT",
            "strength_rank": 1,
            "entry_zone_low": 99.0,
            "entry_zone_high": 101.0,
            "initial_stop": 90.0,
            "futures_step_size": 0.1,
            "recommended_notional_usdt": 1_000.0,
            "risk_budget_usdt": 50.0,
            "max_entry_slippage_bps": 20.0,
        }
        row.update(overrides)
        return row

    def depth(self) -> dict[str, list[list[float]]]:
        return {
            "asks": [[100.0, 100.0], [101.0, 100.0]],
            "bids": [[99.9, 100.0], [99.0, 100.0]],
        }

    def candles(self) -> list[list[object]]:
        def ms(hour: int, minute: int, second: int = 59) -> int:
            return int(
                datetime(2026, 9, 6, hour, minute, second, tzinfo=timezone.utc).timestamp()
                * 1000
            )

        return [
            [0, "99", "100", "98", "99", 0, ms(11, 44)],
            [0, "100", "102", "99", "101", 0, ms(11, 59)],
        ]

    def test_ready_requires_zone_slippage_and_closed_15m_confirmation(self) -> None:
        result = evaluate_pending_candidate(
            self.candidate(),
            quote={"askPrice": "100", "bidPrice": "99.9"},
            depth=self.depth(),
            candles=self.candles(),
            observed_at=self.observed,
        )
        self.assertEqual(result["status"], "READY")
        self.assertTrue(result["execution_ready"])
        self.assertLessEqual(float(result["estimated_loss_at_stop_usdt"]), 50.0)
        self.assertAlmostEqual(float(result["recommended_notional_usdt"]), float(result["recommended_quantity"]) * 100.0)

    def test_price_above_zone_stays_pending_for_pullback(self) -> None:
        result = evaluate_pending_candidate(
            self.candidate(),
            quote={"askPrice": "105", "bidPrice": "104.9"},
            depth={"asks": [[105.0, 100.0]], "bids": [[104.9, 100.0]]},
            candles=self.candles(),
            observed_at=self.observed,
        )
        self.assertEqual(result["status"], "PENDING")
        self.assertEqual(result["entry_status"], "waiting_pullback")
        self.assertFalse(result["execution_ready"])

    def test_expired_candidate_is_never_ready(self) -> None:
        result = evaluate_pending_candidate(
            self.candidate(expires_utc="2026-09-06T11:59:00Z"),
            quote={"askPrice": "100", "bidPrice": "99.9"},
            depth=self.depth(),
            candles=self.candles(),
            observed_at=self.observed,
        )
        self.assertEqual(result["status"], "EXPIRED")
        self.assertFalse(result["execution_ready"])

    def test_arm_candidates_persists_only_waiting_rows(self) -> None:
        metadata = {
            "execution_id": "run-1",
            "market_regime": {"state": "risk_on"},
            "signal_bar_close_utc": "2026-09-06T11:59:59Z",
            "versions": {"strategy_version": "2.3.0"},
        }
        rows = [
            {
                "symbol": "AAAUSDT",
                "strength_rank": 1,
                "long_candidate": True,
                "quality_contract_risk_pass": True,
                "execution_state": "normal",
                "execution_ready": False,
                "entry_status": "waiting_15m_confirmation",
                "recommended_notional_usdt": 1000.0,
                "entry_zone_low": 99.0,
                "entry_zone_high": 101.0,
                "initial_stop": 90.0,
                "risk_budget_usdt": 50.0,
            },
            {"symbol": "READYUSDT", "strength_rank": 2, "long_candidate": True,
             "quality_contract_risk_pass": True, "execution_state": "normal",
             "execution_ready": True, "entry_status": "ready"},
        ]
        result = arm_candidates(
            metadata,
            rows,
            armed_at=self.observed,
        )
        self.assertEqual(result["schema_version"], PENDING_SCHEMA_VERSION)
        self.assertEqual(result["candidate_count"], 1)
        self.assertEqual(result["candidates"][0]["symbol"], "AAAUSDT")

    def test_watch_pending_writes_ready_snapshot(self) -> None:
        metadata = {
            "execution_id": "run-1",
            "market_regime": {"state": "risk_on"},
            "signal_bar_close_utc": "2026-09-06T11:44:59Z",
            "versions": {},
        }
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = root / "pending.json"
            output = root / "ready.json"
            state.write_text(
                json.dumps(arm_candidates(metadata, [
                    {
                        "symbol": "AAAUSDT", "strength_rank": 1,
                        "long_candidate": True, "quality_contract_risk_pass": True,
                        "execution_state": "normal", "execution_ready": False,
                        "entry_status": "waiting_15m_confirmation",
                        "recommended_notional_usdt": 1000.0, "entry_zone_low": 99.0,
                        "entry_zone_high": 101.0, "initial_stop": 90.0,
                        "risk_budget_usdt": 50.0, "futures_step_size": 0.1,
                    }
                ], armed_at=self.observed)),
                encoding="utf-8",
            )

            def fetcher(url: str) -> object:
                if "bookTicker" in url:
                    self.fail("watcher must use the depth snapshot without fetching bookTicker")
                if "/depth" in url:
                    return dict(self.depth(), T=int(self.observed.timestamp()*1000))
                return self.candles()

            result = watch_pending(state, output, observed_at=self.observed, fetcher=fetcher)
            self.assertEqual(result["ready_count"], 1)
            self.assertEqual(json.loads(output.read_text())["ready_count"], 1)

    def test_twenty_x_requires_stop_above_liquidation(self) -> None:
        safe = margin_safety(100.0, 98.0, leverage=20.0)
        unsafe = margin_safety(100.0, 90.0, leverage=20.0)
        self.assertTrue(safe["liquidation_safe"])
        self.assertFalse(unsafe["liquidation_safe"])
        self.assertGreater(float(safe["estimated_liquidation_price"]), 90.0)

    def test_ready_candidate_is_reconciled_once_into_simulation(self) -> None:
        from pending_execution import reconcile_ready_positions

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            ranking = root / "ranking.json"
            derivatives = root / "derivatives.json"
            database = root / "research.sqlite3"
            position_output = root / "position.json"
            ranking.write_text(json.dumps({
                "metadata": {
                    "execution_id": "run-1",
                    "market_regime": {"state": "risk_on"},
                    "ranking": [],
                },
                "ranking": [{
                    "symbol": "AAAUSDT", "strength_rank": 1, "strength_score": 2.0,
                    "quality_long_pick": False, "execution_ready": False,
                    "close": 100.0, "ema20": 95.0, "atr14": 5.0,
                    "alpha_raw_pct": 3.0,
                }],
            }), encoding="utf-8")
            derivatives.write_text(json.dumps({"symbols": [{"symbol": "AAAUSDT", "mark_price": 100.0}]}), encoding="utf-8")
            # PositionManager creates its own schema in the supplied database.
            ready = self.candidate(
                status="READY",
                execution_ready=True,
                entry_status="ready",
                candidate_id="AAAUSDT:2026-09-06T11:59:59Z",
                simulated_entry_price=100.0,
                quote_observed_utc="2026-09-06T12:00:20Z",
            )
            summary = reconcile_ready_positions(
                {"checked_utc": "2026-09-06T12:00:20Z", "candidates": [ready]}, strict=False,
                ranking_path=ranking,
                derivatives_path=derivatives,
                database_path=database,
                output_path=position_output,
            )
            self.assertIsNotNone(summary)
            self.assertEqual(summary["counts"]["open"], 1)
            self.assertTrue(position_output.exists())


class PublishTransactionTests(unittest.TestCase):
    def test_publish_writes_commit_marker_after_all_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            staging = root / "staging"
            output = root / "output"
            staging.mkdir()
            for name in PUBLISHED_FILES:
                (staging / name).write_text(name, encoding="utf-8")
            commit = publish_outputs(
                staging,
                output,
                metadata={
                    "execution_id": "run-1",
                    "signal_bar_close_utc": "2026-09-06T11:59:59Z",
                    "versions": {"strategy_version": "2.3.0"},
                },
            )
            self.assertEqual(commit["status"], "committed")
            self.assertEqual(commit["execution_id"], "run-1")
            self.assertEqual((output / "data_commit.json").exists(), True)
            self.assertEqual((output / PUBLISHED_FILES[0]).read_text(), PUBLISHED_FILES[0])

    def test_publish_failure_restores_previous_complete_set(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            staging = root / "staging"
            output = root / "output"
            staging.mkdir()
            for name in PUBLISHED_FILES:
                (staging / name).write_text("new-" + name, encoding="utf-8")
                (output / name).parent.mkdir(parents=True, exist_ok=True)
                (output / name).write_text("old-" + name, encoding="utf-8")
            original = run_daily_pipeline.atomic_write_bytes
            failed = {"value": False}

            def flaky(path: Path, payload: bytes) -> None:
                if path.name == "binance_universe.json" and not failed["value"]:
                    failed["value"] = True
                    raise OSError("simulated disk failure")
                original(path, payload)

            with patch.object(run_daily_pipeline, "atomic_write_bytes", side_effect=flaky):
                with self.assertRaises(OSError):
                    publish_outputs(
                        staging,
                        output,
                        metadata={"execution_id": "run-2", "signal_bar_close_utc": "t"},
                    )
            self.assertEqual((output / PUBLISHED_FILES[0]).read_text(), "old-" + PUBLISHED_FILES[0])
            self.assertFalse((output / "data_commit.json").exists())
