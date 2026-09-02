from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from derivatives_enrichment import (
    compute_depth_metrics,
    compute_funding_metrics,
    compute_oi_metrics,
    normalize_basis_history,
    require_object_rows,
    write_outputs as write_derivative_outputs,
)
from finalize_quality_picks import (
    build_execution_plan,
    finalize_quality_picks,
    schedule_observation,
)
from rank_binance_strength import (
    average_true_range,
    evaluate_liquidity,
    evaluate_market_regime,
)
from research_store import (
    calculate_outcome,
    connect_database,
    database_counts,
    outcome_maturity,
    record_daily_research,
)
from run_daily_pipeline import (
    PUBLISHED_FILES,
    PipelineError,
    archive_outputs,
    validate_derivative_coverage,
    validate_numeric_fields,
)
from telegram_delivery import risk_marker, send_messages_idempotently


class FakeTelegramClient:
    def __init__(self) -> None:
        self.messages: list[str] = []

    def send_html(self, chat_id: str, text: str) -> dict[str, int]:
        self.messages.append(f"{chat_id}:{text}")
        return {"message_id": len(self.messages)}


class MarketRegimeTests(unittest.TestCase):
    def healthy_inputs(self) -> dict[str, float]:
        return {
            "btc_close": 105.0,
            "btc_ema20": 103.0,
            "btc_ema50": 100.0,
            "btc_return_24h_pct": 1.0,
            "btc_return_7d_pct": 3.0,
            "positive_24h_ratio": 0.60,
            "above_ema20_ratio": 0.55,
            "alpha_positive_ratio": 0.45,
        }

    def test_healthy_market_is_risk_on(self) -> None:
        result = evaluate_market_regime(**self.healthy_inputs())
        self.assertEqual(result["state"], "risk_on")
        self.assertEqual(result["multiplier"], 1.0)

    def test_minor_ema20_breach_is_caution_not_crash(self) -> None:
        values = self.healthy_inputs()
        values["btc_close"] = 102.8
        result = evaluate_market_regime(**values)
        self.assertEqual(result["state"], "caution")
        self.assertTrue(result["not_crash"])
        self.assertEqual(result["multiplier"], 0.5)

    def test_severe_daily_drop_is_crash(self) -> None:
        values = self.healthy_inputs()
        values["btc_return_24h_pct"] = -5.5
        result = evaluate_market_regime(**values)
        self.assertEqual(result["state"], "crash")
        self.assertFalse(result["not_crash"])
        self.assertEqual(result["multiplier"], 0.0)

    def test_crash_recovery_requires_one_caution_run(self) -> None:
        result = evaluate_market_regime(**self.healthy_inputs(), previous_state="crash")
        self.assertEqual(result["state"], "caution")
        self.assertTrue(result["hysteresis_applied"])


class LiquidityTests(unittest.TestCase):
    def test_both_markets_must_pass(self) -> None:
        self.assertTrue(evaluate_liquidity(2_000_000, 8_000_000)["all"])
        self.assertFalse(evaluate_liquidity(900_000, 8_000_000)["all"])
        self.assertFalse(evaluate_liquidity(2_000_000, None)["all"])

    def test_warning_severity_distinguishes_middle_from_hard_risk(self) -> None:
        base = {
            "last_funding_rate_bps": "1",
            "mark_index_premium_bps": "2",
            "futures_spread_bps": "1",
            "adl_risk": "MIDDLE",
            "liquidity_pass": "True",
            "contract_data_complete": "True",
        }
        self.assertEqual(risk_marker(base), "🟡")
        self.assertEqual(risk_marker({**base, "adl_risk": "HIGH"}), "🔴")
        self.assertEqual(risk_marker({**base, "adl_risk": "LOW"}), "")


class TelegramIdempotencyTests(unittest.TestCase):
    def test_retry_sends_only_missing_or_changed_parts(self) -> None:
        client = FakeTelegramClient()
        with tempfile.TemporaryDirectory() as temporary:
            state_path = Path(temporary) / "telegram-state.json"
            first = send_messages_idempotently(
                client,
                "123",
                ["part one", "part two"],
                run_id="2026-09-01T12:00:00Z",
                state_path=state_path,
            )
            second = send_messages_idempotently(
                client,
                "123",
                ["part one", "part two"],
                run_id="2026-09-01T12:00:00Z",
                state_path=state_path,
            )
            third = send_messages_idempotently(
                client,
                "123",
                ["part one", "part two revised"],
                run_id="2026-09-01T12:00:00Z",
                state_path=state_path,
            )

            self.assertEqual(first, (2, 0))
            self.assertEqual(second, (0, 2))
            self.assertEqual(third, (1, 1))
            self.assertEqual(len(client.messages), 3)
            state = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(len(state["deliveries"]), 1)


class DerivativesEnrichmentTests(unittest.TestCase):
    def test_basis_parser_uses_current_futures_price_field(self) -> None:
        rows = normalize_basis_history([
            {
                "timestamp": 1_788_278_400_000,
                "contractType": "PERPETUAL",
                "indexPrice": "100.0",
                "futuresPrice": "100.2",
                "basis": "0.2",
                "basisRate": "0.002",
                "annualizedBasisRate": "",
            }
        ])
        self.assertEqual(rows[0]["contract_price"], 100.2)
        self.assertEqual(rows[0]["basis_rate"], 0.002)

    def test_endpoint_shape_validation_rejects_error_objects_and_strings(self) -> None:
        with self.assertRaisesRegex(ValueError, "expected an array"):
            require_object_rows({"code": -1, "msg": "temporary error"}, endpoint="basis")
        with self.assertRaisesRegex(ValueError, "item 0 expected an object"):
            require_object_rows(["temporary error"], endpoint="basis")

    def test_oi_metrics_use_notional_value_and_4h_24h_windows(self) -> None:
        rows = [
            {
                "sum_open_interest": 100 + index,
                "sum_open_interest_value_usdt": 1_000 + index * 100,
            }
            for index in range(7)
        ]
        result = compute_oi_metrics(rows)
        self.assertAlmostEqual(result["open_interest_value_usdt"], 1_600)
        self.assertAlmostEqual(result["oi_change_4h_pct"], 6.6666666667)
        self.assertAlmostEqual(result["oi_change_24h_pct"], 60.0)

    def test_depth_metrics_are_target_notional_aware(self) -> None:
        result = compute_depth_metrics(
            {
                "bids": [["99.9", "100"], ["99.8", "100"]],
                "asks": [["100.1", "100"], ["100.2", "100"]],
            },
            5_000,
        )
        self.assertTrue(result["target_depth_sufficient"])
        self.assertAlmostEqual(result["spread_bps"], 20.0)
        self.assertAlmostEqual(result["buy_slippage_bps"], 10.0)
        self.assertAlmostEqual(result["sell_slippage_bps"], 10.0)

    def test_funding_24h_sums_actual_events(self) -> None:
        result = compute_funding_metrics(
            [
                {"funding_time_utc": "2026-08-31T16:00:00Z", "funding_rate": 0.0001},
                {"funding_time_utc": "2026-09-01T00:00:00Z", "funding_rate": -0.00005},
                {"funding_time_utc": "2026-09-01T08:00:00Z", "funding_rate": 0.0002},
            ],
            observed_at=datetime(2026, 9, 1, 12, tzinfo=timezone.utc),
        )
        self.assertAlmostEqual(result["funding_24h_bps"], 2.5)
        self.assertAlmostEqual(result["last_funding_rate_bps"], 2.0)

    def test_atr_uses_closed_ohlc_true_ranges(self) -> None:
        self.assertAlmostEqual(
            average_true_range(
                highs=[10.0, 12.0, 13.0],
                lows=[8.0, 9.0, 10.0],
                closes=[9.0, 11.0, 12.0],
                period=2,
            ),
            3.0,
        )

    def test_published_derivative_json_does_not_embed_histories(self) -> None:
        payload = {
            "metadata": {
                "execution_id": "run-1",
                "generated_utc": "2026-09-02T00:01:00Z",
                "observed_utc": "2026-09-02T00:01:00Z",
                "source_signal_bar_close_utc": "2026-09-02T00:00:00Z",
                "history_period": "4h",
                "history_limit": 180,
            },
            "symbols": [
                {
                    "strength_rank": 1,
                    "symbol": "AAAUSDT",
                    "data_complete": True,
                    "crowding_reasons": [],
                    "data_errors": {},
                    "open_interest_history": [{"timestamp_utc": "t1"}],
                    "basis_history": [{"timestamp_utc": "t1"}],
                    "funding_history": [{"funding_time_utc": "t1"}],
                }
            ],
        }
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            write_derivative_outputs(output, payload)
            compact = json.loads(
                (output / "binance_derivatives_top50.json").read_text()
            )
            history = json.loads(
                (output / "binance_derivatives_history.json").read_text()
            )
        self.assertNotIn("open_interest_history", compact["symbols"][0])
        self.assertEqual(
            history["symbols"][0]["open_interest_history"][0]["timestamp_utc"],
            "t1",
        )


class DataStructureTests(unittest.TestCase):
    def test_numeric_schema_rejects_numeric_strings(self) -> None:
        validate_numeric_fields(
            [{"symbol": "AAAUSDT", "score": 1.25, "missing": None}],
            {"score", "missing"},
            label="fixture",
        )
        with self.assertRaises(PipelineError):
            validate_numeric_fields(
                [{"symbol": "AAAUSDT", "score": "1.25"}],
                {"score"},
                label="fixture",
            )

    def test_archive_is_unique_read_only_and_has_manifest(self) -> None:
        metadata = {
            "execution_id": "fixture-execution",
            "signal_bar_close_utc": "2026-09-02T11:59:59.999000Z",
            "generated_utc": "2026-09-02T12:01:00Z",
            "versions": {"data_schema_version": 2},
        }
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            staging = root / "staging"
            output = root / "output"
            staging.mkdir()
            for name in PUBLISHED_FILES:
                (staging / name).write_text(name, encoding="utf-8")
            archive = archive_outputs(staging, output, metadata=metadata)
            manifest = json.loads((archive / "manifest.json").read_text())
            self.assertEqual(manifest["execution_id"], "fixture-execution")
            self.assertEqual(set(manifest["artifacts"]), set(PUBLISHED_FILES))
            self.assertEqual(archive.stat().st_mode & 0o222, 0)
            with self.assertRaises(PipelineError):
                archive_outputs(staging, output, metadata=metadata)
            archive.chmod(0o755)
            for path in archive.iterdir():
                path.chmod(0o644)


class ExecutionPlanningTests(unittest.TestCase):
    def test_plan_combines_regime_and_crowding_without_changing_strength(self) -> None:
        plan = build_execution_plan(
            {
                "symbol": "AAAUSDT",
                "trade_setup": "trend_continuation",
                "close": "100",
                "ema20": "95",
                "ema50": "90",
                "atr14": "5",
                "regime_multiplier": "0.5",
                "futures_tick_size": "0.1",
                "futures_step_size": "0.01",
            },
            crowding_multiplier=0.5,
            risk_budget_usdt=100.0,
            target_notional_usdt=10_000.0,
        )
        self.assertEqual(plan["final_risk_multiplier"], 0.25)
        self.assertEqual(plan["entry_zone_low"], 95.0)
        self.assertEqual(plan["entry_zone_high"], 97.5)
        self.assertEqual(plan["initial_stop"], 90.0)
        self.assertGreater(float(plan["recommended_notional_usdt"]), 0)
        self.assertLessEqual(float(plan["recommended_notional_usdt"]), 2_500.0)

    def test_schedule_lateness_is_measured_in_taipei_time(self) -> None:
        result = schedule_observation(
            "2026-09-02T00:15:25Z", "08:05", warning_minutes=5.0
        )
        self.assertAlmostEqual(result["lateness_minutes"], 10.42, places=2)
        self.assertTrue(result["late_warning"])

    def test_derivative_coverage_gate_rejects_partial_success(self) -> None:
        with self.assertRaises(PipelineError):
            validate_derivative_coverage(35, 50, 0.90)
        self.assertEqual(validate_derivative_coverage(49, 50, 0.90), 0.98)

    def test_final_selection_prioritizes_normal_and_excludes_blocked(self) -> None:
        def ranking_row(rank: int, symbol: str) -> dict[str, object]:
            return {
                "strength_rank": rank,
                "symbol": symbol,
                "long_candidate": True,
                "four_hour_uptrend": True,
                "daily_uptrend": True,
                "quality_contract_risk_pass": True,
                "trade_setup": "volume_breakout",
                "entry_strategy": "突破進場",
                "close": "100",
                "ema20": "95",
                "ema50": "90",
                "atr14": "5",
                "prior_high_20": "99",
                "regime_multiplier": "0.5",
                "futures_tick_size": "0.1",
                "futures_step_size": "0.01",
                "breakout_pct": "1.0",
                "breakout_volume_ratio": "2.0",
                "last_funding_rate_bps": "1",
                "funding_24h_cost_bps": "3",
            }

        ranking = {
            "metadata": {
                "signal_bar_close_utc": "2026-09-02T00:00:00Z",
                "quality_long_filter": {},
            },
            "ranking": [
                ranking_row(1, "CAUTIONUSDT"),
                ranking_row(2, "NORMALUSDT"),
                ranking_row(3, "BLOCKEDUSDT"),
            ],
        }
        enrichment = {
            "metadata": {
                "source_signal_bar_close_utc": "2026-09-02T00:00:00Z",
                "requested_symbols": 3,
                "complete_symbols": 3,
                "coverage_ratio": 1.0,
            },
            "symbols": [
                {
                    "symbol": "CAUTIONUSDT",
                    "data_complete": True,
                    "crowding_state": "caution",
                    "crowding_multiplier": 0.5,
                    "crowding_reasons": ["TARGET_SLIPPAGE_GT_10BPS"],
                },
                {
                    "symbol": "NORMALUSDT",
                    "data_complete": True,
                    "crowding_state": "normal",
                    "crowding_multiplier": 1.0,
                    "crowding_reasons": [],
                },
                {
                    "symbol": "BLOCKEDUSDT",
                    "data_complete": True,
                    "crowding_state": "blocked",
                    "crowding_multiplier": 0.0,
                    "crowding_reasons": ["ADL_HIGH"],
                },
            ],
        }
        _, rows = finalize_quality_picks(
            ranking,
            enrichment,
            risk_budget_usdt=100.0,
            target_notional_usdt=10_000.0,
            pipeline_started_utc="2026-09-02T00:05:00Z",
        )
        picks = sorted(
            (row for row in rows if row["quality_long_pick"]),
            key=lambda row: int(row["quality_long_rank"]),
        )
        self.assertEqual(
            [row["symbol"] for row in picks],
            ["NORMALUSDT", "CAUTIONUSDT"],
        )
        self.assertFalse(rows[2]["execution_ready"])


class ResearchStoreTests(unittest.TestCase):
    def test_outcome_uses_next_perpetual_bar_and_deducts_costs(self) -> None:
        outcome = calculate_outcome(
            [
                {
                    "open_time": 1_000,
                    "close_time": 2_000,
                    "open": 100.0,
                    "high": 110.0,
                    "low": 95.0,
                    "close": 105.0,
                }
            ],
            [
                {
                    "funding_time_utc": "1970-01-01T00:00:01.500000Z",
                    "funding_rate": 0.0001,
                }
            ],
            horizon_bars=1,
            fee_bps=10.0,
            slippage_bps=5.0,
        )
        assert outcome is not None
        self.assertAlmostEqual(outcome["gross_return_pct"], 5.0)
        self.assertAlmostEqual(outcome["mfe_pct"], 10.0)
        self.assertAlmostEqual(outcome["mae_pct"], -5.0)
        self.assertAlmostEqual(outcome["funding_cost_pct"], 0.01)
        self.assertAlmostEqual(outcome["net_return_pct"], 4.84)

    def test_daily_recording_is_idempotent(self) -> None:
        ranking = {
            "metadata": {
                "signal_bar_close_utc": "2026-09-01T11:59:59.999000Z",
                "generated_utc": "2026-09-01T13:00:00Z",
                "market_regime": {"state": "caution", "multiplier": 0.5},
                "ranked_symbols": 2,
                "quality_long_pick_count": 1,
            },
            "ranking": [
                {
                    "symbol": "AAAUSDT",
                    "strength_rank": 1,
                    "strength_percentile": "100",
                    "strength_score": "2.1",
                    "alpha_raw_pct": "3",
                    "trend_raw_pct": "2",
                    "beta_to_btc": "1.2",
                    "close": "1.5",
                    "long_candidate": True,
                    "quality_long_pick": True,
                    "quality_long_rank": 1,
                    "trade_setup": "volume_breakout",
                    "entry_strategy": "突破進場",
                    "regime_multiplier": "0.5",
                },
                {
                    "symbol": "BBBUSDT",
                    "strength_rank": 2,
                    "strength_percentile": 50.0,
                    "strength_score": 1.1,
                    "alpha_raw_pct": 1.0,
                    "trend_raw_pct": 1.0,
                    "beta_to_btc": 0.8,
                    "close": 2.5,
                    "long_candidate": False,
                    "quality_long_pick": False,
                    "quality_long_rank": None,
                    "trade_setup": "trend_continuation",
                    "entry_strategy": "回踩進場",
                    "regime_multiplier": 0.5,
                },
            ],
        }
        enrichment = {
            "symbols": [
                {
                    "symbol": "AAAUSDT",
                    "observed_utc": "2026-09-01T13:01:00Z",
                    "open_interest": 100,
                    "open_interest_value_usdt": 200,
                    "target_notional_usdt": 10_000,
                    "target_depth_sufficient": True,
                    "crowding_state": "normal",
                    "crowding_multiplier": 1.0,
                    "crowding_reasons": [],
                    "data_complete": True,
                    "data_errors": {},
                    "open_interest_history": [
                        {
                            "timestamp_utc": "2026-09-01T12:00:00Z",
                            "sum_open_interest": 100,
                            "sum_open_interest_value_usdt": 200,
                        }
                    ],
                    "basis_history": [
                        {
                            "timestamp_utc": "2026-09-01T12:00:00Z",
                            "contract_type": "PERPETUAL",
                            "basis_rate": 0.0001,
                        }
                    ],
                    "funding_history": [
                        {
                            "funding_time_utc": "2026-09-01T08:00:00Z",
                            "funding_rate": 0.0001,
                            "rate_type": "REGULAR",
                        }
                    ],
                }
            ]
        }
        with tempfile.TemporaryDirectory() as temporary:
            connection = connect_database(Path(temporary) / "research.sqlite3")
            try:
                first = record_daily_research(
                    connection, ranking, enrichment, ranking_source="fixture.json"
                )
                second = record_daily_research(
                    connection, ranking, enrichment, ranking_source="fixture.json"
                )
                counts = database_counts(connection)
            finally:
                connection.close()

        self.assertEqual(first["runs_inserted"], 1)
        self.assertEqual(second["runs_inserted"], 0)
        self.assertEqual(counts["signal_runs"], 1)
        self.assertEqual(counts["signals"], 2)
        self.assertEqual(counts["derivative_snapshots"], 1)
        self.assertEqual(counts["oi_history"], 1)
        self.assertEqual(counts["basis_history"], 1)
        self.assertEqual(counts["funding_history"], 1)

    def test_outcome_maturity_prevents_early_calibration(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            connection = connect_database(Path(temporary) / "research.sqlite3")
            try:
                maturity = outcome_maturity(
                    connection, min_outcomes_per_horizon=100
                )
            finally:
                connection.close()
        self.assertEqual(maturity["status"], "collecting")
        self.assertFalse(maturity["calibration_ready"])
        self.assertEqual(maturity["outcomes_by_horizon"]["4h"], 0)


if __name__ == "__main__":
    unittest.main()
