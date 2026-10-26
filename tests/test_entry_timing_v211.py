"""Deterministic v3 confirmation windows with synthetic, fully closed bars."""
import copy
import unittest
from datetime import datetime, timezone

import entry_timing as timing


class TimingV211Tests(unittest.TestCase):
    origin = int(datetime(2026, 10, 26, tzinfo=timezone.utc).timestamp() * 1000)

    def bar(self, index, high=100., low=99., close=99.5, volume=10.):
        start = self.origin + index * timing.BAR_MS
        return [start, (low+close)/2, high, low, close, volume, start+timing.BAR_MS-1]

    def plan(self, mode='PULLBACK', version=timing.CURRENT_ENTRY_PLAN_VERSION):
        row = dict(atr14=4., ema20=98., initial_stop=90., entry_zone_low=99., entry_zone_high=101.,
                   prior_high_20=100., four_hour_uptrend=True, ema20_slope_atr=.1,
                   vcp_contraction_ratio=.8, volume_dryup_ratio=.7, futures_tick_size=.01,
                   signal_origin='pre_breakout' if mode == 'BREAKOUT' else 'strength',
                   trade_setup='volume_breakout')
        if mode == 'BREAKOUT':
            row['entry_zone_low'] = 100.
        return timing.make_plan(row, self.origin, timing_version=version)

    def pullback(self):
        return [self.bar(i) for i in range(-20, 0)] + [
            self.bar(0, 101., 99., 100.), self.bar(1, 103., 100., 102.),
            self.bar(2, 102.5, 100.5, 101.), self.bar(3, 105., 102.5, 104.),
            self.bar(4, 104., 103., 103.2)]

    def breakout(self):
        return [self.bar(i) for i in range(-20, 0)] + [self.bar(0, 103., 99.5, 102.5, 20.)]

    def run_trigger(self, plan, bars, now=None):
        return timing.trigger(plan, bars, now or int(bars[-1][6])+20_001, plan['entry_mode'])

    def row(self, plan, result, plan_id='test-plan'):
        iso = lambda stamp: datetime.fromtimestamp(stamp/1000, timezone.utc).isoformat()
        low, high = plan['entry_zone_low'], plan['entry_zone_high']
        row = dict(plan_id=plan_id, timing_plan=plan, timing_trigger=result, initial_stop=plan['initial_stop'],
                   signal_bar_close_utc=iso(self.origin-1),
                   confirmation_bar_close_utc=iso(result['validation_bar_close_ms']))
        if plan['entry_mode'] == 'PULLBACK':
            zone = timing.retest_zone(plan, result)
            low, high = zone['entry_zone_low'], zone['entry_zone_high']
            row['entry_zone_revision'] = dict(timing.zone_revision(plan_id, zone),
                    first_observed_utc=iso(zone['breakout_bar_close_ms']+20_000))
        row.update(entry_zone_low=low, entry_zone_high=high,
                   lifecycle={'entry_mode': plan['entry_mode'], 'entry_zone_low': low, 'entry_zone_high': high})
        return row

    def test_breakout_keeps_confirmation_when_price_returns_to_fixed_zone(self):
        plan, bars = self.plan('BREAKOUT'), self.breakout()
        first = self.run_trigger(plan, bars)
        bars.append(self.bar(1, 102., 100.1, 100.5, 1.))
        later = self.run_trigger(plan, bars)
        self.assertTrue(first['ready']); self.assertTrue(later['ready'])
        self.assertEqual(first['confirmation_id'], later['confirmation_id'])
        self.assertEqual(first['confirmation_event_close_ms'], later['confirmation_event_close_ms'])
        self.assertEqual((plan['entry_zone_low'], plan['entry_zone_high']), (100., 101.))
        timing.validate_timing_entry(self.row(plan, later), bars[-1][6]+20_001, candles=bars)

    def test_breakout_expires_after_four_bars_without_renewing(self):
        plan, bars = self.plan('BREAKOUT'), self.breakout()
        original = self.run_trigger(plan, bars)
        for i in range(1, 5):
            bars.append(self.bar(i, 101., 100.1, 100.5, 1.))
            result = self.run_trigger(plan, bars)
            self.assertEqual(result['ready'], i < 4)
            self.assertEqual(result['confirmation_id'], original['confirmation_id'])
        self.assertEqual(result['reason'], 'TIMING_CONFIRMATION_EXPIRED')

    def test_below_box_resets_until_a_new_qualified_cross(self):
        plan, bars = self.plan('BREAKOUT'), self.breakout()
        original = self.run_trigger(plan, bars)
        bars.append(self.bar(1, 101., 99., 99.5))
        self.assertEqual(self.run_trigger(plan, bars)['reason'], 'TIMING_CONFIRMATION_RESET')
        bars.append(self.bar(2, 101., 99.5, 100.5, 1.))
        self.assertFalse(self.run_trigger(plan, bars)['ready'])
        bars.extend([self.bar(3, 101., 99., 99.5), self.bar(4, 101., 99.5, 100.5, 30.)])
        new = self.run_trigger(plan, bars)
        self.assertTrue(new['ready'])
        self.assertNotEqual(original['confirmation_id'], new['confirmation_id'])

    def test_equal_box_does_not_extend_an_existing_event(self):
        plan, bars = self.plan('BREAKOUT'), self.breakout()
        first = self.run_trigger(plan, bars)
        bars.extend([self.bar(1, 101., 99.8, 100.), self.bar(2, 101., 100., 100.5, 30.)])
        self.assertEqual(first['confirmation_id'], self.run_trigger(plan, bars)['confirmation_id'])

    def test_pullback_progress_requires_touch_confirmed_pivot_break_and_retest(self):
        plan, bars = self.plan(), self.pullback()
        stages = ['waiting_pivot', 'waiting_pivot', 'waiting_breakout', 'waiting_retest', 'confirmed']
        for index, stage in enumerate(stages):
            result = self.run_trigger(plan, bars[:21+index])
            self.assertEqual(result['progress_stage'], stage)
            self.assertEqual(result['ready'], index == 4)
        self.assertEqual(result['confirmed_pivot'], 103.)
        self.assertEqual(result['pivot_confirmed_at_ms'], bars[-3][6])
        self.assertEqual(result['breakout_bar_close_ms'], bars[-2][6])

    def test_pullback_preserves_initial_retest_and_locked_zone(self):
        plan, bars = self.plan(), self.pullback()
        initial = self.run_trigger(plan, bars)
        initial_zone = timing.retest_zone(plan, initial)
        bars.append(self.bar(5, 105., 104., 104.5))
        later = self.run_trigger(plan, bars)
        self.assertTrue(later['ready'])
        self.assertEqual(later['retest_bar_close_ms'], initial['retest_bar_close_ms'])
        self.assertEqual(timing.retest_zone(plan, later), initial_zone)
        self.assertEqual((initial_zone['entry_zone_low'], initial_zone['entry_zone_high']), (103., 103.6))
        timing.validate_timing_entry(self.row(plan, later), bars[-1][6]+20_001, candles=bars)

    def test_repeated_retests_do_not_renew_expired_event_but_distinct_retest_can(self):
        plan, bars = self.plan(), self.pullback()
        first = self.run_trigger(plan, bars)
        for i in range(5, 9):
            bars.append(self.bar(i, 104., 103., 103.3))
        expired = self.run_trigger(plan, bars)
        self.assertFalse(expired['ready'])
        self.assertEqual(expired['confirmation_id'], first['confirmation_id'])
        bars.extend([self.bar(9, 105., 104., 104.5), self.bar(10, 104., 103., 103.3)])
        new = self.run_trigger(plan, bars)
        self.assertTrue(new['ready'])
        self.assertNotEqual(new['confirmation_id'], first['confirmation_id'])
        self.assertEqual(timing.retest_zone(plan, new), timing.retest_zone(plan, first))

    def test_pullback_below_pivot_resets_and_new_retest_is_distinct(self):
        plan, bars = self.plan(), self.pullback()
        first = self.run_trigger(plan, bars)
        bars.append(self.bar(5, 104., 102., 102.5))
        self.assertEqual(self.run_trigger(plan, bars)['reason'], 'TIMING_CONFIRMATION_RESET')
        bars.append(self.bar(6, 104., 103., 103.2))
        new = self.run_trigger(plan, bars)
        self.assertTrue(new['ready']); self.assertNotEqual(first['confirmation_id'], new['confirmation_id'])

    def test_original_stop_invalidates_even_when_latest_bar_recovers(self):
        plan, bars = self.plan(), self.pullback()
        bars.extend([self.bar(5, 104., 89., 103.), self.bar(6, 104., 103., 103.3)])
        result = self.run_trigger(plan, bars)
        self.assertFalse(result['ready'])
        self.assertEqual(result['reason'], 'STRUCTURE_INVALIDATED')

    def test_midbar_arming_checks_containing_bar_stop_even_after_recovery(self):
        plan, bars = self.plan(), self.pullback()
        plan['timing_start_ms'] = self.origin + 2 * 60_000
        bars[20] = self.bar(0, 101., 89., 100.)
        # Invalidation is already known when the containing bar closes, before
        # the first full post-arm trigger bar; later recovery cannot undo it.
        for snapshot in (bars[:21], bars):
            result = self.run_trigger(plan, snapshot)
            self.assertFalse(result['ready'])
            self.assertEqual(result['reason'], 'STRUCTURE_INVALIDATED')
        self.assertEqual(bars[20][0], self.origin)

    def test_midbar_arming_requires_containing_bar_without_using_it_for_trigger(self):
        plan, bars = self.plan(), self.pullback()
        plan['timing_start_ms'] = self.origin + 2 * 60_000
        result = self.run_trigger(plan, bars[21:])
        self.assertFalse(result['ready'])
        self.assertEqual(result['reason'], 'INCOMPLETE_TIMING_HISTORY')
        # With an intact first bar, its touch still cannot create the pattern.
        plan['entry_zone_low'], plan['entry_zone_high'] = 99., 99.5
        self.assertEqual(self.run_trigger(plan, bars)['progress_stage'], 'waiting_touch')

    def test_stale_gap_future_and_missing_original_history_fail_closed(self):
        plan, bars = self.plan(), self.pullback()
        original = self.run_trigger(plan, bars)
        self.assertFalse(self.run_trigger(plan, bars, bars[-1][6]+timing.BAR_MS+1)['ready'])
        self.assertEqual(self.run_trigger(plan, bars[:22]+bars[23:])['reason'], 'MISSING_15M_BAR')
        self.assertEqual(self.run_trigger(plan, bars[21:])['reason'], 'INCOMPLETE_TIMING_HISTORY')
        future = self.bar(5, 200., 1., 190., 1_000_000.)
        self.assertEqual(original, self.run_trigger(plan, bars+[future], bars[-1][6]+20_001))

    def test_validator_rejects_anchor_clock_price_and_replay_tampering(self):
        plan, bars = self.plan(), self.pullback()
        result = self.run_trigger(plan, bars)
        row = self.row(plan, result)
        now = bars[-1][6]+20_001
        timing.validate_timing_entry(row, now, candles=bars)
        variants = []
        bad = copy.deepcopy(row); bad['timing_trigger']['confirmation_event']['event_close_ms'] += timing.BAR_MS; variants.append(bad)
        bad = copy.deepcopy(row); bad['timing_trigger']['validation_bar_close_ms'] += timing.BAR_MS; variants.append(bad)
        bad = copy.deepcopy(row); bad['timing_trigger']['latest_validation_close'] = 99.; variants.append(bad)
        bad = copy.deepcopy(row); bad['timing_trigger']['latest_validation_close'] = 105.; variants.append(bad)
        bad = copy.deepcopy(row); bad['entry_zone_high'] = 110.; variants.append(bad)
        bad = copy.deepcopy(row); bad['timing_plan']['atr14'] = 10.; variants.append(bad)
        for index, bad in enumerate(variants):
            with self.subTest(index=index), self.assertRaises(ValueError):
                timing.validate_timing_entry(bad, now, candles=bars)
        with self.assertRaises(ValueError):
            timing.validate_timing_entry(row, result['confirmation_expires_ms'], candles=bars)

    def test_child_identity_does_not_reset_event_and_needs_new_signal_validation(self):
        plan, bars = self.plan(), self.pullback()
        result = self.run_trigger(plan, bars)
        parent, child = self.row(plan, result), self.row(plan, result, plan_id='child-plan')
        self.assertEqual(parent['timing_trigger']['confirmation_id'], child['timing_trigger']['confirmation_id'])
        timing.validate_timing_entry(child, bars[-1][6]+20_001, candles=bars)
        child['signal_bar_close_utc'] = child['confirmation_bar_close_utc']
        with self.assertRaisesRegex(ValueError, 'TIMING_VALIDATION_BEFORE_SIGNAL'):
            timing.validate_timing_entry(child, bars[-1][6]+20_001, candles=bars)

    def test_rollover_pivot_freezes_confirmed_price_and_requires_original_evidence(self):
        plan, bars = self.plan(), self.pullback()[:23]
        progress = self.run_trigger(plan, bars)
        plan['rollover_pivot'] = {'price': progress['confirmed_pivot'],
            'confirmed_at_ms': progress['pivot_confirmed_at_ms'], 'pivot_bar_close_ms': progress['pivot_bar_close_ms']}
        # Another higher pivot would otherwise replace the confirmed one.
        bars.extend([self.bar(3, 104., 101., 102.), self.bar(4, 103.5, 101., 102.), self.bar(5, 105., 102., 103.5)])
        result = self.run_trigger(plan, bars)
        self.assertEqual(result['confirmed_pivot'], 103.)
        self.assertEqual(result['progress_stage'], 'waiting_retest')
        plan['rollover_pivot']['price'] = 999.
        self.assertEqual(self.run_trigger(plan, bars)['reason'], 'ROLLOVER_PIVOT_UNVERIFIED')

    def test_v1_v2_keep_original_latest_bar_confirmation_semantics(self):
        for version in (timing.TIMING_VERSION, timing.ENTRY_PLAN_VERSION):
            plan = self.plan('BREAKOUT', version)
            plan['entry_mode'] = 'BREAKOUT'
            bars = self.breakout()
            self.assertTrue(self.run_trigger(plan, bars)['ready'])
            bars.append(self.bar(1, 102., 100.1, 100.5, 1.))
            result = self.run_trigger(plan, bars)
            self.assertFalse(result['ready'])
            self.assertNotIn('confirmation_event', result)
        self.assertEqual(timing.ENTRY_PLAN_VERSION, 'timing-v2')


if __name__ == '__main__':
    unittest.main()
