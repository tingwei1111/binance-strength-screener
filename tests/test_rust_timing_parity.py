"""Offline differential coverage for the timing-v3 native kernel.

The Python implementation is an explicit reference, not an automatic fallback.
Every comparison includes progress, failure reasons, timestamps and evidence IDs.
"""
import copy
import math
import os
import random
import unittest
from unittest.mock import patch

import entry_timing as timing


class RustTimingParityTests(unittest.TestCase):
    origin = 1_800_000_000_000

    def setUp(self):
        self.backend = patch.dict(os.environ, {'STRATEGY_CORE_BACKEND': 'rust'})
        self.backend.start()
        self.addCleanup(self.backend.stop)

    def bar(self, index, high=100., low=99., close=99.5, volume=10.):
        opened = self.origin + index * timing.BAR_MS
        return [opened, (low + close) / 2, high, low, close, volume,
                opened + timing.BAR_MS - 1]

    def plan(self, mode='PULLBACK'):
        return {'timing_version': 'timing-v3', 'timing_start_ms': self.origin,
                'entry_mode': mode, 'atr14': 4., 'initial_stop': 90.,
                'entry_zone_low': 99. if mode == 'PULLBACK' else 100.,
                'entry_zone_high': 101., 'box_top': 100.,
                'futures_tick_size': .01, 'prepared_pullback': True,
                'prepared_breakout': True}

    def bars(self, mode='PULLBACK'):
        history = [self.bar(index) for index in range(-20, 0)]
        if mode == 'BREAKOUT':
            return history + [self.bar(0, 103., 99.5, 102.5, 20.)]
        return history + [self.bar(0, 101., 99., 100.),
                          self.bar(1, 103., 100., 102.),
                          self.bar(2, 102.5, 100.5, 101.),
                          self.bar(3, 105., 102.5, 104.),
                          self.bar(4, 104., 103., 103.2)]

    def assert_parity(self, plan, bars, now=None, mode=None):
        if now is None:
            now = int(bars[-1][6]) + 20_001
        mode = plan['entry_mode'] if mode is None else mode
        expected = timing._trigger_v3_python(copy.deepcopy(plan), copy.deepcopy(bars), now, mode)
        actual = timing._trigger_v3(copy.deepcopy(plan), copy.deepcopy(bars), now, mode)
        self.assertEqual(actual, expected)
        return actual

    def test_every_pullback_progress_stage_and_confirmation_hash(self):
        plan, bars = self.plan(), self.bars()
        stages = ['waiting_pivot', 'waiting_pivot', 'waiting_breakout', 'waiting_retest', 'confirmed']
        for index, stage in enumerate(stages):
            with self.subTest(stage=stage):
                result = self.assert_parity(plan, bars[:21 + index])
                self.assertEqual(result['progress_stage'], stage)
        self.assertEqual(result['confirmation_id'], result['confirmation_event']['event_id'])
        self.assertEqual(result['confirmation_event']['plan_anchor'], timing._plan_anchor(plan))

    def test_breakout_reset_new_cross_and_unchanged_first_event(self):
        plan, bars = self.plan('BREAKOUT'), self.bars('BREAKOUT')
        first = self.assert_parity(plan, bars)
        additions = [(1, 101., 99.8, 100., 1.), (2, 102., 100., 101., 30.),
                     (3, 101., 99., 99.5, 10.), (4, 102., 99.5, 101., 1.),
                     (5, 101., 99., 99.5, 10.), (6, 102., 99.5, 101., 40.)]
        results = []
        for args in additions:
            bars.append(self.bar(*args))
            results.append(self.assert_parity(plan, bars))
        self.assertEqual(results[1]['confirmation_id'], first['confirmation_id'])
        self.assertEqual(results[2]['reason'], 'TIMING_CONFIRMATION_RESET')
        self.assertEqual(results[3]['reason'], 'TIMING_CONFIRMATION_RESET')
        self.assertTrue(results[-1]['ready'])
        self.assertNotEqual(results[-1]['confirmation_id'], first['confirmation_id'])

    def test_both_windows_expire_without_renewing(self):
        for mode in ('PULLBACK', 'BREAKOUT'):
            plan, bars = self.plan(mode), self.bars(mode)
            first = self.assert_parity(plan, bars)
            level = first['trigger_price']
            next_index = (bars[-1][0] - self.origin) // timing.BAR_MS + 1
            for offset in range(4):
                bars.append(self.bar(next_index + offset, level + 1., level, level + .2, 1.))
                with self.subTest(mode=mode, offset=offset):
                    result = self.assert_parity(plan, bars)
                    self.assertEqual(result['confirmation_id'], first['confirmation_id'])
                    self.assertEqual(result['ready'], offset < 3)
            self.assertEqual(result['reason'], 'TIMING_CONFIRMATION_EXPIRED')

    def test_distinct_pullback_retest_after_reset_or_expiry(self):
        plan, original = self.plan(), self.bars()
        first = self.assert_parity(plan, original)
        reset = original + [self.bar(5, 104., 102., 102.5), self.bar(6, 104., 103., 103.2)]
        self.assertEqual(self.assert_parity(plan, reset[:-1])['reason'], 'TIMING_CONFIRMATION_RESET')
        self.assertNotEqual(self.assert_parity(plan, reset)['confirmation_id'], first['confirmation_id'])
        expired = original + [self.bar(i, 104., 103., 103.2) for i in range(5, 9)]
        self.assertEqual(self.assert_parity(plan, expired)['reason'], 'TIMING_CONFIRMATION_EXPIRED')
        expired += [self.bar(9, 105., 104., 104.5), self.bar(10, 104., 103., 103.2)]
        self.assertNotEqual(self.assert_parity(plan, expired)['confirmation_id'], first['confirmation_id'])

    def test_window_boundary_and_future_candles(self):
        plan, bars = self.plan('BREAKOUT'), self.bars('BREAKOUT')
        event = bars[-1][6]
        for i in range(1, 4):
            bars.append(self.bar(i, 101., 100., 100.5, 1.))
        expires = event + 4 * timing.BAR_MS
        for now in (expires - 1, expires, expires + 1):
            with self.subTest(now=now):
                self.assert_parity(plan, bars, now)
        future = self.bar(4, 200., 1., 190., 1_000_000.)
        now = bars[-1][6] + 20_001
        self.assertEqual(self.assert_parity(plan, bars + [future], now), self.assert_parity(plan, bars, now))

    def test_stop_including_containing_arming_bar_is_irreversible(self):
        for mode in ('PULLBACK', 'BREAKOUT'):
            plan, bars = self.plan(mode), self.bars(mode)
            plan['timing_start_ms'] += 120_000
            bars[20] = self.bar(0, 103., 89., 102., 30.)
            bars += [self.bar(i, 104., 100., 101.) for i in range(len(bars) - 20, 7)]
            for snapshot in (bars[:21], bars):
                with self.subTest(mode=mode, length=len(snapshot)):
                    self.assertEqual(self.assert_parity(plan, snapshot)['reason'], 'STRUCTURE_INVALIDATED')
            self.assertEqual(self.assert_parity(plan, bars[21:])['reason'], 'INCOMPLETE_TIMING_HISTORY')

    def test_frozen_rollover_pivot_and_original_event_anchor(self):
        plan, bars = self.plan(), self.bars()[:23]
        pivot = self.assert_parity(plan, bars)
        plan['rollover_pivot'] = {'price': pivot['confirmed_pivot'],
            'confirmed_at_ms': pivot['pivot_confirmed_at_ms'],
            'pivot_bar_close_ms': pivot['pivot_bar_close_ms']}
        plan['required_history_start_ms'] = plan['timing_start_ms']
        bars += [self.bar(3, 104., 101., 102.), self.bar(4, 103.5, 101., 102.),
                 self.bar(5, 105., 102., 103.5), self.bar(6, 104., 103., 103.2)]
        valid = self.assert_parity(plan, bars)
        self.assertTrue(valid['ready'])
        self.assertEqual(valid['confirmed_pivot'], 103.)
        for retained in (None, {}, {'price': 103.}, dict(plan['rollover_pivot'], price=999.),
                         dict(plan['rollover_pivot'], price='103'),
                         dict(plan['rollover_pivot'], confirmed_at_ms=float(pivot['pivot_confirmed_at_ms']))):
            with self.subTest(retained=retained):
                self.assert_parity(dict(plan, rollover_pivot=retained), bars)

    def test_data_errors_and_error_precedence(self):
        plan, bars = self.plan(), self.bars()
        now = bars[-1][6] + 20_001
        cases = [[], bars[:2], bars[21:], bars[:22] + bars[23:], bars + [bars[-1]],
                 list(reversed(bars)), bars + [[]], bars + [None], bars + [{}]]
        for column, bad in ((0, 'bad'), (1, None), (2, math.nan), (3, 0),
                            (4, 1000.), (5, -1.), (6, 'bad'), (0, bars[0][0] + 1)):
            value = copy.deepcopy(bars)
            value[0][column] = bad
            cases.append(value)
        for index, value in enumerate(cases):
            with self.subTest(index=index):
                self.assert_parity(plan, value, now)
        bad = copy.deepcopy(bars)
        bad[0][1] = None
        self.assertEqual(self.assert_parity(plan, bad, now + timing.BAR_MS)['reason'], 'WAIT_FRESH_15M')
        for key, value in [('timing_start_ms', None), ('required_history_start_ms', 'bad'),
                           ('initial_stop', 0.), ('initial_stop', math.inf), ('initial_stop', None),
                           ('atr14', -1.), ('atr14', 'nan')]:
            with self.subTest(key=key, value=value):
                self.assert_parity(dict(plan, **{key: value}), bars, now)
        for mode in ('unknown', 'BREAKOUT'):
            self.assert_parity(plan, bars, now, mode)
        self.assert_parity(dict(plan, prepared_pullback=False), bars, now)

    def test_numeric_string_and_boolean_boundary_compatibility(self):
        for mode in ('PULLBACK', 'BREAKOUT'):
            plan, bars = self.plan(mode), self.bars(mode)
            plan = {key: str(value) if isinstance(value, (float, int)) and not isinstance(value, bool)
                    else value for key, value in plan.items()}
            text_bars = [[str(value) for value in bar] for bar in bars]
            self.assert_parity(plan, text_bars)
        plan, bars = self.plan('BREAKOUT'), self.bars('BREAKOUT')
        for bar in bars[:-1]:
            bar[5] = True
        self.assert_parity(plan, bars)

    def test_compensated_volume_sum_thresholds(self):
        plan = self.plan('BREAKOUT')
        for exponent in (0, 8, 16, 40, 200):
            volumes = [10. ** exponent] + [1.] * 19
            threshold = 1.5 * (sum(volumes) / 20)
            for latest in (math.nextafter(threshold, -math.inf), threshold,
                           math.nextafter(threshold, math.inf)):
                bars = [self.bar(i - 20, volume=value) for i, value in enumerate(volumes)]
                bars.append(self.bar(0, 102., 99.5, 101., latest))
                with self.subTest(exponent=exponent, latest=latest):
                    self.assert_parity(plan, bars)

    def test_native_rejects_unrepresentable_epoch_inputs_without_ready(self):
        # Native timestamps must fit the datetime receipts used by Python;
        # arbitrary huge epochs are intentionally outside the bridge contract.
        def rejected(plan, bars, now):
            try:
                result = timing._trigger_v3(plan, bars, now, plan['entry_mode'])
            except ValueError:
                return
            self.assertFalse(result['ready'])

        for value in (-(2 ** 63), 2 ** 63 - 1):
            plan, bars = self.plan('BREAKOUT'), self.bars('BREAKOUT')
            now = bars[-1][6] + 20_001
            rejected(plan, bars, value)
            for key in ('timing_start_ms', 'required_history_start_ms'):
                rejected(dict(plan, **{key: value}), bars, now)
            for column in (0, 6):
                changed = copy.deepcopy(bars)
                changed[0][column] = value
                rejected(plan, changed, now)
        for origin in ((-(2 ** 63) // timing.BAR_MS + 22) * timing.BAR_MS,
                       ((2 ** 63 - 1) // timing.BAR_MS - 2) * timing.BAR_MS):
            plan, bars = self.plan('BREAKOUT'), self.bars('BREAKOUT')
            plan['timing_start_ms'] = origin
            shift = origin - self.origin
            for bar in bars:
                bar[0] += shift
                bar[6] += shift
            rejected(plan, bars, bars[-1][6] + 20_001)

    def test_deterministic_random_closed_histories_and_scaled_prices(self):
        rng = random.Random(211)
        for scenario in range(120):
            mode = 'PULLBACK' if scenario % 2 else 'BREAKOUT'
            plan, bars = self.plan(mode), self.bars(mode)
            # Start with a known reachable event, then explore resets, new
            # events, expiry, zero volume and prices on either side of anchors.
            first_index = len(bars) - 20
            for index in range(first_index, first_index + rng.randrange(1, 15)):
                close = rng.choice([99., 99.5, 100., 100.5, 102.5, 103., 103.2, 104.5])
                low = max(91., close - rng.uniform(0., 2.))
                high = close + rng.uniform(0., 2.)
                bars.append(self.bar(index, high, low, close, rng.choice([0., 1., 10., 30., 100.])))
            if scenario % 7 == 0:
                plan['timing_start_ms'] += 120_000
            scale = rng.choice([1e-7, .01, 1., 1000., 1e7])
            for field in ('atr14', 'initial_stop', 'entry_zone_low', 'entry_zone_high', 'box_top', 'futures_tick_size'):
                plan[field] *= scale
            for bar in bars:
                for column in (1, 2, 3, 4):
                    bar[column] *= scale
            # Every visible prefix must reproduce the same replay state.
            for length in range(21, len(bars) + 1):
                with self.subTest(scenario=scenario, length=length, scale=scale):
                    self.assert_parity(plan, bars[:length])


if __name__ == '__main__':
    unittest.main()
