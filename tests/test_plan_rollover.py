from copy import deepcopy
from datetime import timedelta
import unittest

from entry_timing import retest_zone, trigger, zone_revision
from pending_execution import arm_candidates
from pipeline_utils import parse_utc
from plan_rollover import roll_forward_pending, validate_rollover_candidate


class PlanRolloverTests(unittest.TestCase):
    def setUp(self):
        self.old_bar = '2026-10-25T23:59:59.999Z'
        self.new_bar = '2026-10-26T03:59:59.999Z'
        self.now = parse_utc('2026-10-26T04:02:00Z')
        versions = {'strategy_version': '2.11.0', 'strategy_config_hash': 'config', 'code_version': 'code'}
        self.row = dict(symbol='AAAUSDT', signal_bar_close_utc=self.old_bar,
                        strength_rank=10, long_candidate=True, daily_uptrend=True, four_hour_uptrend=True,
                        quality_contract_risk_pass=True, execution_state='normal', execution_ready=False,
                        entry_status='waiting_pullback', recommended_notional_usdt=2000.,
                        risk_budget_usdt=100., close=100., signal_low_4h=95., atr14=4.,
                        ema20=98., ema20_slope_atr=.2, entry_zone_low=97., entry_zone_high=99.,
                        initial_stop=94., futures_tick_size=.1, futures_step_size=.01,
                        trade_setup='healthy_pullback', prior_high_20=105.)
        self.previous = arm_candidates(dict(execution_id='old-run', signal_bar_close_utc=self.old_bar,
                                           versions=versions), [self.row], armed_at=parse_utc('2026-10-26T00:02:00Z'))
        self.parent = self.previous['candidates'][0]
        self.parent['timing_trigger'] = dict(version='timing-v3', mode='PULLBACK', ready=False,
            reason='WAIT_PULLBACK_PIVOT_BREAK', progress_stage='waiting_breakout', confirmed_pivot=100.5,
            trigger_price=100.5, pivot_bar_close_ms=self.ms('2026-10-26T00:44:59.999Z'),
            pivot_confirmed_at_ms=self.ms('2026-10-26T00:59:59.999Z'),
            touch_bar_close_ms=self.ms('2026-10-26T00:29:59.999Z'), breakout_bar_close_ms=None)
        self.fresh_row = dict(self.row, signal_bar_close_utc=self.new_bar, close=104.,
                              atr14=5., entry_zone_low=101., entry_zone_high=103., initial_stop=98.,
                              risk_budget_usdt=40., recommended_notional_usdt=800.)
        self.current = arm_candidates(dict(execution_id='new-run', signal_bar_close_utc=self.new_bar,
                                          versions=versions), [self.fresh_row], armed_at=self.now)

    @staticmethod
    def ms(value):
        return int(parse_utc(value).timestamp() * 1000)

    def run_rollover(self):
        return roll_forward_pending(self.previous, self.current, rows=[self.fresh_row], now=self.now)

    def assertRejected(self, expected=None):
        result = self.run_rollover()
        self.assertEqual(result['rollover_diagnostics']['carried_count'], 0)
        self.assertEqual(result['candidates'], self.current['candidates'])
        if expected:
            diagnostics = result['rollover_diagnostics']
            reason = diagnostics.get('reason') or diagnostics['receipts'][0]['reason']
            self.assertEqual(reason, expected)

    def lock_zone(self, confirmed=False):
        timing = self.parent['timing_trigger']
        timing.update(progress_stage='waiting_retest', breakout_bar_close_ms=self.ms('2026-10-26T02:59:59.999Z'))
        if confirmed:
            event = self.ms('2026-10-26T03:29:59.999Z')
            timing.update(progress_stage='confirmed', ready=True, confirmation_event_close_ms=event,
                          confirmation_expires_ms=event+3_600_000, retest_bar_close_ms=event,
                          confirmation_id='original-confirmation')
        zone = retest_zone(self.parent['timing_plan'], timing)
        self.parent['entry_zone_revision'] = dict(zone_revision(self.parent['plan_id'], zone),
                                                 first_observed_utc='2026-10-26T03:00:30Z')
        self.parent.update(entry_zone_low=zone['entry_zone_low'], entry_zone_high=zone['entry_zone_high'])
        self.parent['lifecycle'].update(entry_zone_low=zone['entry_zone_low'], entry_zone_high=zone['entry_zone_high'])

    def test_fresh_child_keeps_fixed_parent_geometry_and_new_risk_without_mutating_inputs(self):
        before = deepcopy((self.previous, self.current, self.fresh_row))
        result = self.run_rollover()
        self.assertEqual(result['rollover_diagnostics']['carried_count'], 1)
        child = result['candidates'][0]
        self.assertTrue(validate_rollover_candidate(child))
        self.assertEqual((self.previous, self.current, self.fresh_row), before)
        self.assertEqual(child['candidate_id'], self.current['candidates'][0]['candidate_id'])
        self.assertNotEqual(child['plan_id'], self.parent['plan_id'])
        self.assertNotEqual(child['plan_id'], self.current['candidates'][0]['plan_id'])
        self.assertEqual(child['rollover']['parent_execution_id'], 'old-run')
        self.assertEqual(child['rollover']['child_execution_id'], 'new-run')
        for key in ('initial_stop', 'atr14', 'support_zone', 'entry_zone_low', 'entry_zone_high'):
            self.assertEqual(child[key], self.parent[key])
        self.assertEqual(child['timing_plan']['timing_start_ms'], self.parent['timing_plan']['timing_start_ms'])
        self.assertEqual(child['timing_plan']['required_history_start_ms'], self.parent['timing_plan']['timing_start_ms'])
        self.assertEqual(child['risk_budget_usdt'], 40.)
        self.assertEqual(child['base_notional_cap_usdt'], 800.)
        self.assertFalse(child['execution_ready'])
        self.assertFalse(child['entry_15m_confirmed'])
        self.assertEqual(parse_utc(child['expires_utc']), parse_utc('2026-10-26T07:59:59.999Z'))

    def test_confirmed_pending_can_carry_but_never_renews_confirmation(self):
        self.lock_zone(confirmed=True)
        child = self.run_rollover()['candidates'][0]
        self.assertTrue(validate_rollover_candidate(child))
        self.assertIn('rollover', child)
        for key in ('confirmation_event_close_ms', 'confirmation_expires_ms', 'confirmation_id', 'retest_bar_close_ms'):
            self.assertEqual(child['timing_trigger'][key], self.parent['timing_trigger'][key])
        self.assertFalse(child['timing_trigger']['ready'])
        self.assertEqual(child['entry_zone_revision']['first_observed_utc'], '2026-10-26T03:00:30Z')
        self.assertEqual(child['entry_zone_revision']['parent_plan_id'], child['plan_id'])
        self.assertNotEqual(child['entry_zone_revision']['revision_id'], self.parent['entry_zone_revision']['revision_id'])

    def test_real_arm_timestamp_microseconds_are_truncated_like_make_plan(self):
        original_id = self.parent['plan_id']
        progress = deepcopy(self.parent['timing_trigger'])
        self.previous = arm_candidates(dict(execution_id='old-run', signal_bar_close_utc=self.old_bar,
                                           versions=self.previous['strategy_versions']), [self.row],
                                       armed_at=parse_utc('2026-10-26T00:02:24.827366Z'))
        self.parent = self.previous['candidates'][0]
        self.parent['timing_trigger'] = progress
        self.assertEqual(self.parent['plan_id'], original_id)
        result = self.run_rollover()
        self.assertEqual(result['rollover_diagnostics']['carried_count'], 1)
        self.assertEqual(result['candidates'][0]['timing_plan']['timing_start_ms'],
                         self.ms('2026-10-26T00:02:24.827Z'))

    def test_validation_survives_missing_market_data_and_normal_lifecycle_progress(self):
        self.lock_zone()
        child = self.run_rollover()['candidates'][0]
        child['timing_trigger'] = {'version': 'timing-v3', 'ready': False, 'reason': 'WAIT_FRESH_15M'}
        child['lifecycle'].update(signal_state='EXPIRED', entry_state='MISSED', decision_reason='TTL_EXPIRED')
        self.assertTrue(validate_rollover_candidate(child))

    def test_unlocked_zone_may_later_lock_only_at_retained_pivot(self):
        child = self.run_rollover()['candidates'][0]
        child['timing_trigger'].update(breakout_bar_close_ms=self.ms('2026-10-26T04:29:59.999Z'))
        zone = retest_zone(child['timing_plan'], child['timing_trigger'])
        child['entry_zone_revision'] = dict(zone_revision(child['plan_id'], zone), first_observed_utc='2026-10-26T04:30:30Z')
        child.update(entry_zone_low=zone['entry_zone_low'], entry_zone_high=zone['entry_zone_high'])
        child['lifecycle'].update(entry_zone_low=zone['entry_zone_low'], entry_zone_high=zone['entry_zone_high'])
        self.assertTrue(validate_rollover_candidate(child))
        child['entry_zone_high'] += .1
        self.assertFalse(validate_rollover_candidate(child))

    def test_missing_previous_and_non_adjacent_cycle_do_not_resurrect(self):
        self.previous = None
        self.assertRejected('PREVIOUS_PUBLICATION_MISSING')
        self.setUp()
        self.current['signal_bar_close_utc'] = '2026-10-26T07:59:59.999Z'
        self.assertRejected('NOT_IMMEDIATE_NEXT_4H')

    def test_carried_plan_requires_full_futures_history_and_checks_original_stop(self):
        child = self.run_rollover()['candidates'][0]
        start = self.ms('2026-10-26T00:15:00Z')
        # The 00:00 candle overlaps the 00:02 arming time: stop protection
        # includes it conservatively; pattern pivots still start at 00:15.
        bars = [[start - 900_000, 98.5, 99., 98., 98.5, 10., start - 1]]
        for index in range(15):
            high, low, close = (99., 98., 98.5) if index == 0 else (100., 99., 99.5)
            if index == 1:
                high, low = 100.5, 98.5
            opened = start + index * 900_000
            bars.append([opened, close, high, low, close, 10., opened + 899_999])
        observed = int(self.now.timestamp() * 1000)
        plan = child['timing_plan']
        full = trigger(plan, bars, observed, 'PULLBACK')
        self.assertEqual(full['progress_stage'], 'waiting_breakout')
        self.assertEqual(full['confirmed_pivot'], 100.5)
        self.assertEqual(full['pivot_bar_close_ms'], self.ms('2026-10-26T00:44:59.999Z'))
        self.assertEqual(full['pivot_confirmed_at_ms'], self.ms('2026-10-26T00:59:59.999Z'))
        self.assertEqual(trigger(plan, bars[1:], observed, 'PULLBACK')['reason'], 'INCOMPLETE_TIMING_HISTORY')
        self.assertEqual(trigger(plan, bars[:5] + bars[6:], observed, 'PULLBACK')['reason'], 'MISSING_15M_BAR')
        crossing_breach = deepcopy(bars)
        crossing_breach[0][3] = 93.9
        self.assertEqual(trigger(plan, crossing_breach, observed, 'PULLBACK')['reason'], 'STRUCTURE_INVALIDATED')
        bars[4][3] = 93.9  # Spot 4H low passed; futures replay independently invalidates.
        result = trigger(plan, bars, observed, 'PULLBACK')
        self.assertFalse(result['ready'])
        self.assertEqual(result['reason'], 'STRUCTURE_INVALIDATED')

    def test_original_eight_hour_boundary_is_exclusive(self):
        self.now = parse_utc('2026-10-26T07:59:59.999Z')
        self.assertRejected('ROLLOVER_WINDOW_CLOSED')
        self.now -= timedelta(milliseconds=1)
        self.assertEqual(self.run_rollover()['rollover_diagnostics']['carried_count'], 1)

    def test_previous_timing_versions_and_changed_config_or_code_never_upgrade(self):
        for version in ('timing-v1', 'timing-v2'):
            with self.subTest(version=version):
                self.setUp()
                self.parent['timing_plan']['timing_version'] = version
                self.assertRejected('PARENT_PULLBACK_REQUIRED')
        for key, value in [('strategy_version', '2.10.0'), ('strategy_config_hash', 'changed'), ('code_version', 'changed')]:
            with self.subTest(key=key):
                self.setUp()
                self.previous['strategy_versions'] = dict(self.previous['strategy_versions'], **{key: value})
                self.assertRejected('VERSION_OR_CONFIG_MISMATCH')

    def test_rejects_second_rollover_and_prior_ready_or_entered(self):
        for key, value, reason in [('rollover_count', 1, 'ROLLOVER_LIMIT_REACHED'),
                                   ('first_ready_utc', '2026-10-26T02:00:00Z', 'PARENT_ALREADY_READY'),
                                   ('status', 'READY', 'PARENT_NOT_WAITING'),
                                   ('status', 'ENTERED', 'PARENT_NOT_WAITING'),
                                   ('execution_ready', True, 'PARENT_NOT_WAITING')]:
            with self.subTest(key=key, value=value):
                self.setUp()
                self.parent[key] = value
                self.assertRejected(reason)

    def test_clock_expiry_only_at_immediate_previous_boundary(self):
        self.parent.update(status='EXPIRED')
        self.parent['lifecycle'].update(signal_state='EXPIRED', entry_state='MISSED', decision_reason='TTL_EXPIRED',
                                        as_of_timestamp='2026-10-26T04:00:00Z')
        self.assertEqual(self.run_rollover()['rollover_diagnostics']['carried_count'], 1)
        self.parent['lifecycle']['decision_reason'] = 'INVALIDATION_PRICE_BREACHED'
        self.assertRejected('NON_CLOCK_TERMINAL')
        self.parent['lifecycle'].update(decision_reason='TTL_EXPIRED', as_of_timestamp='2026-10-26T03:59:00Z')
        self.assertRejected('NON_CLOCK_TERMINAL')

    def test_terminal_lifecycle_or_unconfirmed_pivot_never_carries(self):
        for state in ('INVALIDATED', 'CLOSED'):
            self.setUp()
            self.parent['lifecycle']['signal_state'] = state
            self.assertRejected('PARENT_NOT_WAITING')
        for stage in ('waiting_touch', 'waiting_pivot', 'confirmation_reset', 'confirmation_expired', 'invalidated'):
            self.setUp()
            self.parent['timing_trigger']['progress_stage'] = stage
            self.assertRejected('CONFIRMED_PIVOT_REQUIRED')

    def test_all_fresh_gates_are_required(self):
        for key, value in [('long_candidate', False), ('daily_uptrend', False), ('four_hour_uptrend', False),
                           ('quality_contract_risk_pass', False), ('execution_state', 'blocked'), ('strength_rank', 51)]:
            with self.subTest(key=key):
                self.setUp()
                self.fresh_row[key] = value
                self.assertRejected('FRESH_REAPPROVAL_REQUIRED')
        for key in ('risk_budget_usdt', 'base_notional_cap_usdt', 'recommended_notional_usdt'):
            self.setUp()
            self.current['candidates'][0][key] = 0
            self.assertRejected('FRESH_BUDGET_REQUIRED')
        self.setUp()
        self.current['candidates'][0]['timing_plan']['entry_mode'] = 'BREAKOUT'
        self.assertRejected('FRESH_PULLBACK_REQUIRED')

    def test_closed_four_hour_low_and_matching_source_bar_are_required(self):
        for value in (None, 0, float('nan'), 94., 93.9, 105.):
            with self.subTest(value=value):
                self.setUp()
                self.fresh_row['signal_low_4h'] = value
                self.assertRejected('NEW_4H_STOP_CHECK_FAILED')
        self.setUp()
        self.fresh_row.pop('close')
        self.assertRejected('NEW_4H_STOP_CHECK_FAILED')
        self.setUp()
        self.fresh_row['signal_bar_close_utc'] = self.old_bar
        self.assertRejected('FRESH_ROW_SOURCE_MISMATCH')

    def test_missing_or_corrupt_parent_evidence_fails_closed(self):
        for key in ('pivot_bar_close_ms', 'confirmed_pivot', 'pivot_confirmed_at_ms'):
            self.setUp()
            self.parent['timing_trigger'].pop(key)
            self.assertRejected('PIVOT_EVIDENCE_MISSING')
        self.setUp()
        self.parent['plan_id'] = 'corrupted'
        self.assertRejected('PARENT_PLAN_ID_MISMATCH')
        self.setUp()
        self.parent['timing_trigger']['pivot_confirmed_at_ms'] += 1
        self.assertRejected('PIVOT_TIME_INVALID')

    def test_child_lineage_hash_detects_changed_anchors_and_ids(self):
        original = self.run_rollover()['candidates'][0]
        for key, value in [('initial_stop', 90.), ('atr14', 10.), ('entry_zone_low', 96.),
                           ('plan_id', 'corrupt'), ('candidate_id', 'other'), ('expires_utc', '2026-10-26T12:00:00Z')]:
            with self.subTest(key=key):
                child = deepcopy(original)
                child[key] = value
                self.assertFalse(validate_rollover_candidate(child))
        for key, value in [('timing_start_ms', self.ms('2026-10-26T04:02:00Z')),
                           ('rollover_pivot', {'price': 110., 'confirmed_at_ms': 1, 'pivot_bar_close_ms': 0})]:
            child = deepcopy(original)
            child['timing_plan'][key] = value
            self.assertFalse(validate_rollover_candidate(child))
        child = deepcopy(original)
        child['rollover']['anchor']['initial_stop'] = 90.
        self.assertFalse(validate_rollover_candidate(child))
        child = deepcopy(original)
        child.pop('rollover')
        self.assertFalse(validate_rollover_candidate(child))
        self.assertTrue(validate_rollover_candidate(self.current['candidates'][0]))


if __name__ == '__main__':
    unittest.main()
