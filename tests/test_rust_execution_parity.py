"""Offline Python/Rust differential tests for execution arithmetic and safety gates."""

from copy import deepcopy
import math
import os
import random
import unittest
from unittest.mock import patch

import entry_timing
import execution_audit
import margin_risk
import pending_execution
import strategy_core


class RustExecutionParityTests(unittest.TestCase):
    def setUp(self):
        self.backend = patch.dict(os.environ, {"STRATEGY_CORE_BACKEND": "rust"})
        self.backend.start()
        self.addCleanup(self.backend.stop)

    def native(self, operation, **payload):
        return strategy_core.call(operation, **payload)

    def round_native(self, value, step):
        return self.native("round_quantity", value=str(value), step=str(step),
                           fallback_value=round(value, 10))

    def test_quantity_fill_randomized_exact_parity(self):
        rng = random.Random(261026)
        for case in range(150):
            price = 10 ** rng.uniform(-5, 5)
            depth = {
                "asks": [[str(price * (1 + index / 1000)), str(rng.uniform(.01, 100))]
                         for index in range(7)],
                "bids": [[str(price * (1 - index / 1000)), str(rng.uniform(.01, 100))]
                         for index in range(7)],
            }
            for side, key in (("BUY", "asks"), ("SELL", "bids")):
                quantity = sum(float(level[1]) for level in depth[key][:5]) * rng.uniform(.001, .999)
                expected = execution_audit._quantity_fill_python(depth, quantity, side)
                actual = self.native("quantity_fill", depth=depth, quantity=quantity, side=side)
                self.assertEqual(actual, expected, (case, side))

    def test_quantity_fill_top_five_and_existing_tolerance(self):
        depth = {"asks": [[100 + i, 1.] for i in range(6)],
                 "bids": [[99 - i, 1.] for i in range(6)]}
        for quantity in (5., 5. + 2e-8, 5. + 6e-8, 6.):
            with self.subTest(quantity=quantity):
                try:
                    expected = execution_audit._quantity_fill_python(depth, quantity, "BUY")
                except ValueError as error:
                    with self.assertRaisesRegex(ValueError, str(error)):
                        self.native("quantity_fill", depth=depth, quantity=quantity, side="BUY")
                else:
                    self.assertEqual(self.native("quantity_fill", depth=depth, quantity=quantity, side="BUY"), expected)
        # Preserve early-loop tolerance too, including the existing tiny underfill.
        depth["asks"] = [[100., 1. - 5e-11], [101., 2.]]
        self.assertEqual(self.native("quantity_fill", depth=depth, quantity=1., side="BUY"),
                         execution_audit._quantity_fill_python(depth, 1., "BUY"))

    def test_quantity_fill_invalid_values_fail_closed(self):
        depth = {"asks": [[100., 10.]], "bids": [[99., 10.]]}
        for quantity in (0., -1., "NaN", "Infinity", None):
            with self.subTest(quantity=quantity), self.assertRaises(ValueError):
                self.native("quantity_fill", depth=depth, quantity=quantity, side="BUY")
        for malformed in ({}, {"asks": []}, {"asks": [["NaN", 1.]]},
                          {"asks": [[100., 0.]]}, {"asks": [[100.]]}):
            with self.subTest(depth=malformed), self.assertRaises(ValueError):
                self.native("quantity_fill", depth=malformed, quantity=1., side="BUY")
        with self.assertRaisesRegex(ValueError, "INVALID_FILL_REQUEST"):
            self.native("quantity_fill", depth=depth, quantity=1., side="HOLD")

    def test_quantity_decimal_steps_and_invalid_step_fallback(self):
        values = (0., -0., -1.23456, 1.0000000000000002, .3, .29999999999999993,
                  12345678.12345678, 1e-15, 0.00010000000000000002)
        steps = ("0.1", "0.00001", "0.000000000001", "0.000000000000000001", "1e-8")
        for value in values:
            for step in steps:
                with self.subTest(value=value, step=step):
                    self.assertEqual(self.round_native(value, step),
                                     pending_execution._round_quantity_python(value, step))
        for step in (None, "bad", 0., -1., "NaN", "Infinity"):
            self.assertEqual(self.round_native(1.23456789012345, step),
                             pending_execution._round_quantity_python(1.23456789012345, step))
        self.assertEqual(math.copysign(1., self.round_native(-.01, .1)), -1.)

    def test_decimal_out_of_range_is_explicit_and_public_bridge_preserves_python(self):
        for step in ("1e-40", "1e-100", "1e-500", "1e500"):
            with self.subTest(step=step):
                with self.assertRaisesRegex(ValueError, "DECIMAL_RANGE_UNSUPPORTED"):
                    self.round_native(.1234567890123456, step)
                self.assertEqual(pending_execution.round_quantity(.1234567890123456, step),
                                 pending_execution._round_quantity_python(.1234567890123456, step))

    def test_decimal_range_sweep_matches_or_explicitly_uses_compatibility(self):
        rng = random.Random(262628)
        native_cases = fallback_cases = 0
        for _ in range(1000):
            value = rng.uniform(-9, 9) * 10 ** rng.randrange(-25, 20)
            step = str(rng.uniform(.01, 5) * 10 ** rng.randrange(-25, 15))
            expected = pending_execution._round_quantity_python(value, step)
            try:
                actual = self.round_native(value, step)
            except ValueError as error:
                self.assertEqual(str(error), "DECIMAL_RANGE_UNSUPPORTED")
                fallback_cases += 1
                self.assertEqual(pending_execution.round_quantity(value, step), expected)
            else:
                native_cases += 1
                self.assertEqual(actual, expected, (value, step))
        self.assertGreater(native_cases, 0)
        self.assertGreater(fallback_cases, 0)

    def test_risk_size_randomized_and_budget_cap_parity(self):
        rng = random.Random(311026)
        for case in range(200):
            price = 10 ** rng.uniform(-4, 5)
            candidate = {
                "initial_stop": price * rng.uniform(.5, .9999),
                "risk_budget_usdt": rng.uniform(.001, 1000),
                "base_notional_cap_usdt": rng.uniform(.01, 100000),
                "futures_step_size": 10 ** rng.randrange(-8, 1),
            }
            slippage = rng.uniform(-1, 200)
            expected = deepcopy(candidate)
            with patch.object(pending_execution, "round_quantity", pending_execution._round_quantity_python):
                pending_execution._recalculate_size_python(expected, price, slippage)
            intermediate = self.native("risk_size", candidate=candidate, fill_price=price,
                                       exit_slippage_bps=slippage)
            quantity = self.round_native(intermediate["base_quantity"], candidate["futures_step_size"])
            self.assertEqual(quantity, expected["recommended_quantity"], case)
            self.assertEqual(round(quantity * price, 8), expected["recommended_notional_usdt"], case)
            self.assertEqual(round(quantity * intermediate["loss_per_unit"], 8),
                             expected["estimated_loss_at_stop_usdt"], case)
            actual = deepcopy(candidate)
            pending_execution._recalculate_size(actual, price, slippage)
            self.assertEqual(actual, expected, case)
            self.assertLessEqual(actual["estimated_loss_at_stop_usdt"], candidate["risk_budget_usdt"] + 1e-8)
            self.assertLessEqual(actual["recommended_notional_usdt"], candidate["base_notional_cap_usdt"] + 1e-8)

    def test_risk_zero_missing_cap_and_cap_precedence(self):
        base = {"initial_stop": 90., "risk_budget_usdt": 50., "recommended_notional_usdt": 1000.,
                "futures_step_size": .001}
        cases = [base, {}, dict(base, initial_stop=100.), dict(base, initial_stop=0.),
                 dict(base, risk_budget_usdt=0.), dict(base, base_notional_cap_usdt=None),
                 dict(base, base_notional_cap_usdt=0.), dict(base, base_notional_cap_usdt=1.)]
        for candidate in cases:
            expected, actual = deepcopy(candidate), deepcopy(candidate)
            with patch.object(pending_execution, "round_quantity", pending_execution._round_quantity_python):
                pending_execution._recalculate_size_python(expected, 100., 10.)
            pending_execution._recalculate_size(actual, 100., 10.)
            self.assertEqual(actual, expected, candidate)
        for field in ("fill_price", "exit_slippage_bps"):
            payload = dict(candidate=base, fill_price=100., exit_slippage_bps=15.)
            payload[field] = "NaN"
            with self.assertRaises(ValueError):
                self.native("risk_size", **payload)
        for field in ("initial_stop", "risk_budget_usdt", "base_notional_cap_usdt"):
            candidate = dict(base, **{field: "NaN"})
            with self.subTest(field=field):
                self.assertEqual(self.native("risk_size", candidate=candidate, fill_price=100.,
                                             exit_slippage_bps=15.),
                                 {"base_quantity": 0., "loss_per_unit": 0.})

    def zone_native(self, plan, timing):
        return self.native("retest_zone", plan=plan, timing=timing, decimal_text={
            "pivot": str(float(timing.get("trigger_price", 0))),
            "atr": str(float(plan.get("atr14", 0))),
            "tick": str(float(plan.get("futures_tick_size", 0))), "fraction": "0.15"})

    def test_retest_zone_randomized_exact_decimal_parity(self):
        rng = random.Random(151026)
        for case in range(200):
            price = 10 ** rng.uniform(-6, 6)
            tick = 10 ** (math.floor(math.log10(price)) - 5)
            plan = dict(timing_version="timing-v3", entry_mode="PULLBACK", timing_start_ms=1000,
                        initial_stop=price * .8, atr14=price * rng.uniform(.01, .2), futures_tick_size=tick)
            timing = dict(breakout_bar_close_ms=900999, trigger_price=price)
            self.assertEqual(self.zone_native(plan, timing), entry_timing._retest_zone_python(plan, timing), case)
            self.assertEqual(entry_timing.retest_zone(plan, timing), entry_timing._retest_zone_python(plan, timing), case)

    def test_retest_zone_legacy_absent_and_invalid_inputs(self):
        base = dict(timing_version="timing-v3", entry_mode="PULLBACK", timing_start_ms=1000,
                    initial_stop=.05, atr14=.1, futures_tick_size=.01)
        timing = dict(breakout_bar_close_ms=1000, trigger_price=.1)
        for plan, event in ((dict(base, timing_version="timing-v1"), timing),
                            (dict(base, entry_mode="BREAKOUT"), timing), (base, {})):
            self.assertEqual(self.zone_native(plan, event), entry_timing._retest_zone_python(plan, event))
        for plan, event in ((base, dict(timing, breakout_bar_close_ms=999)),
                            (dict(base, atr14=0), timing), (dict(base, futures_tick_size=0), timing),
                            (dict(base, initial_stop=.1), timing), (dict(base, atr14=.0001, futures_tick_size=1.), timing)):
            with self.assertRaises(ValueError) as old:
                entry_timing._retest_zone_python(plan, event)
            with self.assertRaisesRegex(ValueError, str(old.exception)):
                self.zone_native(plan, event)
        self.assertEqual(self.zone_native(base, timing)["entry_zone_high"], .11)

    def test_retest_zone_python_integer_timestamp_coercion(self):
        plan = dict(timing_version="timing-v3", entry_mode="PULLBACK", timing_start_ms=1000.9,
                    initial_stop=90., atr14=2., futures_tick_size=.01)
        for at in (1000, 1000.0, 1000.9, " 1000 ", 1793000000000.75):
            timing = dict(breakout_bar_close_ms=at, trigger_price=100.)
            self.assertEqual(self.zone_native(plan, timing), entry_timing._retest_zone_python(plan, timing), at)
        with self.assertRaises(ValueError):
            self.zone_native(plan, dict(breakout_bar_close_ms="1000.0", trigger_price=100.))

    def test_margin_randomized_exact_threshold_parity(self):
        rng = random.Random(41026)
        for case in range(150):
            entry = 10 ** rng.uniform(-5, 6)
            payload = dict(entry_price=entry, initial_stop=entry * rng.uniform(.01, .999),
                           leverage=rng.uniform(1, 100), maintenance_margin_rate=rng.uniform(0, .1),
                           taker_fee_rate=rng.uniform(0, .01), minimum_buffer_pct=rng.uniform(0, 10))
            expected = margin_risk._margin_safety_python(**payload)
            self.assertEqual(self.native("margin_safety", **payload), expected, case)
            self.assertEqual(margin_risk.margin_safety(**payload), expected, case)
        # Use a positive boundary so validation accepts the threshold itself.
        payload = dict(entry_price=100., initial_stop=95., leverage=10.)
        boundary = margin_risk._margin_safety_python(**payload)["stop_to_liquidation_buffer_pct"]
        for minimum in (math.nextafter(boundary, -math.inf), boundary, math.nextafter(boundary, math.inf)):
            payload["minimum_buffer_pct"] = minimum
            self.assertEqual(self.native("margin_safety", **payload), margin_risk._margin_safety_python(**payload))

    def test_margin_invalid_inputs_never_grant_safety(self):
        for values in (dict(entry_price=100., initial_stop=100.), dict(entry_price=100., initial_stop=-1.),
                       dict(entry_price=100., initial_stop=90., leverage=.5),
                       dict(entry_price=100., initial_stop=90., maintenance_margin_rate=-.01),
                       dict(entry_price=100., initial_stop=90., minimum_buffer_pct=-1.),
                       dict(entry_price="NaN", initial_stop=90.),
                       dict(entry_price=100., initial_stop="NaN"),
                       dict(entry_price=100., initial_stop=90., maintenance_margin_rate="NaN"),
                       dict(entry_price=100., initial_stop=90., taker_fee_rate="NaN"),
                       dict(entry_price=100., initial_stop=90., minimum_buffer_pct="NaN"),
                       dict(entry_price=100., initial_stop=90., leverage="Infinity")):
            with self.subTest(values=values), self.assertRaises(ValueError):
                self.native("margin_safety", **values)


if __name__ == "__main__":
    unittest.main()
