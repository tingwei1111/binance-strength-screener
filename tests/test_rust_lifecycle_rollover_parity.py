"""Native lifecycle and rollover checks retain the Python reference contract."""
from copy import deepcopy
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
import itertools
import os
import unittest
from unittest.mock import patch

import plan_rollover
import signal_lifecycle
import strategy_core
from pipeline_utils import canonical_sha256, parse_utc
from tests import test_plan_rollover


def epoch_us(value):
    delta = value.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


class RustLifecycleParityTests(unittest.TestCase):
    def setUp(self):
        self.origin = parse_utc('2026-10-26T00:02:24.827366Z')
        self.signal = signal_lifecycle.Signal(
            signal_id='AAA:config', strategy_version='2.11.0', symbol='AAA',
            created_at=self.origin.isoformat(), as_of_timestamp=self.origin.isoformat(),
            expires_at=(self.origin + timedelta(hours=4)).isoformat(),
            reference_price=100., breakout_level=102., atr_at_signal=4.,
            entry_zone_low=99., entry_zone_high=105., invalidation_price=94.)

    def compare(self, operation, signal=None, at=None, **kwargs):
        signal = signal or self.signal
        at = at or self.origin + timedelta(minutes=15)
        with patch.dict(os.environ, STRATEGY_CORE_BACKEND='python'):
            reference = getattr(signal_lifecycle, f'_{operation}_python', getattr(signal_lifecycle, operation))
            try:
                expected = asdict(reference(signal, at=at, **kwargs))
            except ValueError as error:
                expected_error = str(error)
            else:
                expected_error = None
        name = 'receipt' if operation == 'execution_receipt' else operation
        payload = dict(signal=asdict(signal), at=at.isoformat(), at_us=epoch_us(at), **kwargs)
        if expected_error is not None:
            with self.assertRaises(ValueError) as actual:
                strategy_core.call('lifecycle_' + name, **payload)
            self.assertEqual(str(actual.exception), expected_error)
        else:
            actual = strategy_core.call('lifecycle_' + name, **payload)
            self.assertEqual(actual, expected)
        return expected_error

    def test_decision_matrix_preserves_modes_precedence_and_terminal_states(self):
        for mode, state, entry, confirmed, checks, price in itertools.product(
                list(signal_lifecycle.EntryMode), list(signal_lifecycle.SignalState),
                list(signal_lifecycle.EntryState), (False, True), (False, True),
                (93.9, 94., 98.9, 99., 100., 101.9, 102., 105., 105.000001, 106.)):
            with self.subTest(mode=mode, state=state, entry=entry, price=price, confirmed=confirmed, checks=checks):
                self.compare('decide', replace(self.signal, entry_mode=mode, signal_state=state, entry_state=entry),
                             price=price, confirmed=confirmed, execution_checks_pass=checks)

    def test_microsecond_clock_boundaries_and_offset_strings(self):
        expiry = parse_utc(self.signal.expires_at)
        for delta in (-1, 0, 1):
            for event in (self.origin, expiry):
                at = event + timedelta(microseconds=delta)
                self.compare('expire', at=at)
                self.compare('decide', at=at, price=94., confirmed=True, execution_checks_pass=True)
                self.compare('decide', at=at, price=103., confirmed=True, execution_checks_pass=True)
        local = (self.origin + timedelta(minutes=1)).astimezone(timezone(timedelta(hours=8)))
        self.compare('decide', at=local, price=103., confirmed=True, execution_checks_pass=True)

    def test_entered_and_terminal_expiry_never_reactivates(self):
        for state, entry in itertools.product(list(signal_lifecycle.SignalState), list(signal_lifecycle.EntryState)):
            self.compare('expire', replace(self.signal, signal_state=state, entry_state=entry),
                         at=self.origin + timedelta(days=1))

    def test_receipt_transition_matrix_including_equal_and_earlier_time(self):
        states = ('NOT_SUBMITTED', 'SUBMITTED', 'PARTIALLY_FILLED', 'FILLED',
                  'CANCELLED_REMAINDER', 'MISSED', 'CLOSED', 'UNKNOWN')
        for old, new, entry, simulated in itertools.product(states, states, ('WAIT', 'READY', 'ENTERED'), (False, True)):
            signal = replace(self.signal, order_state=old, entry_state=signal_lifecycle.EntryState(entry))
            with self.subTest(old=old, new=new, entry=entry, simulated=simulated):
                self.compare('execution_receipt', signal, at=self.origin, order_state=new, simulated=simulated)
        self.compare('execution_receipt', at=self.origin-timedelta(microseconds=1), order_state='INVALID')

    def test_invalid_prices_keep_reference_error_even_for_terminal_or_old_observation(self):
        for price in (0., -1., float('nan'), float('inf'), -float('inf')):
            self.compare('decide', replace(self.signal, signal_state=signal_lifecycle.SignalState.CLOSED),
                         at=self.origin, price=price, confirmed=True, execution_checks_pass=True)

    def test_malformed_native_signals_fail_without_panicking(self):
        payload = dict(signal=asdict(self.signal), at=self.origin.isoformat(), at_us=epoch_us(self.origin), price=100.)
        for key in ('signal_id', 'reference_price', 'expires_at'):
            changed = deepcopy(payload)
            changed['signal'].pop(key)
            with self.assertRaises(ValueError):
                strategy_core.call('lifecycle_decide', **changed)
        for key, value in [('entry_mode', 'UNKNOWN'), ('atr_at_signal', 0.), ('entry_zone_low', 90.)]:
            changed = deepcopy(payload)
            changed['signal'][key] = value
            with self.assertRaises(ValueError):
                strategy_core.call('lifecycle_decide', **changed)

    def test_finite_inputs_that_overflow_extension_fail_closed_instead_of_null(self):
        signal = replace(self.signal, atr_at_signal=1e-308)
        at = self.origin + timedelta(minutes=1)
        with self.assertRaisesRegex(ValueError, '^NONFINITE_LIFECYCLE_RESULT$'):
            strategy_core.call('lifecycle_decide', signal=asdict(signal), at=at.isoformat(),
                               at_us=epoch_us(at), price=1e308, confirmed=True, execution_checks_pass=True)


class RustRolloverParityTests(unittest.TestCase):
    def setUp(self):
        # Reuse audited production-shape fixtures; keep all expected decisions
        # in the existing Python implementation rather than duplicating rules.
        self.fixture = test_plan_rollover.PlanRolloverTests()
        with patch.dict(os.environ, STRATEGY_CORE_BACKEND='python'):
            self.fixture.setUp()

    def payload(self):
        fixture = self.fixture
        parent = fixture.parent
        support = parent.get('support_zone') or {}
        expected_id = canonical_sha256(dict(candidate_id=parent.get('candidate_id'),
            version=fixture.previous.get('strategy_versions'), zone=[support.get('low'), support.get('high')],
            stop=parent.get('initial_stop'), expires=parent.get('expires_utc')))
        with patch.dict(os.environ, STRATEGY_CORE_BACKEND='python'):
            try:
                valid_revision = plan_rollover._revision_valid(parent)
            except (ValueError, KeyError, TypeError):
                valid_revision = False
        return dict(parent=parent, child=fixture.current['candidates'][0], row=fixture.fresh_row,
                    previous=fixture.previous, current=fixture.current, now=fixture.now.isoformat(),
                    expected_parent_plan_id=expected_id, parent_zone_revision_valid=valid_revision)

    def compare_parent(self, *, exact_reason=True):
        fixture = self.fixture
        with patch.dict(os.environ, STRATEGY_CORE_BACKEND='python'):
            reference = getattr(plan_rollover, '_check_parent_python',
                                getattr(plan_rollover, '_carry_python', plan_rollover._carry))
            try:
                reference(fixture.parent, fixture.current['candidates'][0], fixture.fresh_row,
                          fixture.previous, fixture.current, fixture.now)
            except (ValueError, KeyError, TypeError, AttributeError) as error:
                allowed, reason = False, str(error)
            else:
                allowed, reason = True, None
        result = strategy_core.call('rollover_check_parent', **self.payload())
        self.assertEqual(result['allowed'], allowed)
        if exact_reason:
            self.assertEqual(result['reason'], reason)

    def test_real_candidate_confirmed_and_clock_expired_paths(self):
        self.compare_parent()
        with patch.dict(os.environ, STRATEGY_CORE_BACKEND='python'):
            self.fixture.lock_zone(confirmed=True)
        self.compare_parent()
        self.fixture.parent.update(status='EXPIRED')
        self.fixture.parent['lifecycle'].update(signal_state='EXPIRED', entry_state='MISSED',
            decision_reason='TTL_EXPIRED', as_of_timestamp='2026-10-26T04:00:00Z')
        self.compare_parent()

    def test_required_guards_and_missing_fields_keep_first_failure_reason(self):
        changes = [
            ('parent', 'symbol', 'OTHER'), ('parent', 'candidate_id', 'wrong'),
            ('parent', 'rollover_count', 1), ('parent', 'first_ready_utc', 'already'),
            ('parent', 'status', 'READY'), ('parent', 'execution_ready', True),
            ('parent', 'expires_utc', '2026-10-26T08:00:00Z'),
            ('parent', 'armed_utc', '2026-10-26T00:02:00.001Z'),
            ('parent', 'atr14', 0.), ('parent', 'initial_stop', 95.),
            ('parent', 'plan_id', 'bad'), ('parent', 'futures_tick_size', .01),
            ('fresh_row', 'signal_bar_close_utc', 'old'), ('fresh_row', 'long_candidate', False),
            ('fresh_row', 'daily_uptrend', False), ('fresh_row', 'four_hour_uptrend', False),
            ('fresh_row', 'quality_contract_risk_pass', False), ('fresh_row', 'strength_rank', 51),
            ('fresh_row', 'execution_state', 'blocked'), ('fresh_row', 'signal_low_4h', 94.),
            ('fresh_row', 'signal_low_4h', float('nan')), ('fresh_row', 'close', None),
        ]
        for target, key, value in changes:
            with self.subTest(target=target, key=key, value=value):
                self.setUp()
                getattr(self.fixture, target)[key] = value
                self.compare_parent()
        for key in ('symbol', 'candidate_id', 'expires_utc', 'armed_utc', 'initial_stop', 'atr14', 'lifecycle', 'timing_plan'):
            with self.subTest(missing=key):
                self.setUp()
                self.fixture.parent.pop(key)
                self.compare_parent()

    def test_nested_progress_budget_and_lifecycle_guards(self):
        changes = [
            ('timing_plan', 'timing_version', 'timing-v2'), ('timing_plan', 'entry_mode', 'BREAKOUT'),
            ('timing_plan', 'timing_start_ms', 0), ('timing_plan', 'rollover_pivot', {'price': 1}),
            ('timing_trigger', 'progress_stage', 'waiting_pivot'),
            ('timing_trigger', 'confirmed_pivot', None), ('timing_trigger', 'pivot_confirmed_at_ms', 10),
            ('lifecycle', 'entry_state', 'ENTERED'), ('lifecycle', 'signal_state', 'INVALIDATED'),
            ('lifecycle', 'order_state', 'SUBMITTED'), ('lifecycle', 'signal_id', 'bad'),
            ('support_zone', 'low', 90),
        ]
        for target, key, value in changes:
            with self.subTest(target=target, key=key):
                self.setUp()
                self.fixture.parent[target][key] = value
                self.compare_parent()
        for key, value in [('risk_budget_usdt', 0), ('base_notional_cap_usdt', float('inf')),
                           ('status', 'READY'), ('execution_ready', True)]:
            self.setUp()
            self.fixture.current['candidates'][0][key] = value
            self.compare_parent()

    def test_numeric_representation_and_microsecond_start_alignment(self):
        for microseconds in (0, 1, 999, 1000, 827366, 999999):
            self.setUp()
            time = parse_utc('2026-10-26T00:02:00Z').replace(microsecond=microseconds)
            self.fixture.parent['armed_utc'] = time.isoformat()
            self.fixture.parent['timing_plan']['timing_start_ms'] = int(time.timestamp()*1000)
            self.compare_parent()
        for low in (95, 95.0, '95.0'):
            self.fixture.fresh_row['signal_low_4h'] = low
            self.compare_parent()
        self.fixture.parent['atr14'] = 4
        self.compare_parent()

    def test_envelope_version_cycle_expiry_and_duplicate_guards(self):
        mutations = (lambda f: None,
            lambda f: f.previous.update(execution_id=f.current['execution_id']),
            lambda f: f.previous['strategy_versions'].update(strategy_version='2.10.0'),
            lambda f: f.current.update(signal_bar_close_utc='2026-10-26T08:00:00Z'),
            lambda f: setattr(f, 'now', parse_utc('2026-10-26T07:59:59.999Z')),
            lambda f: f.previous['candidates'].append(deepcopy(f.parent)))
        for index, mutate in enumerate(mutations):
            with self.subTest(case=index):
                self.setUp()
                mutate(self.fixture)
                fixture = self.fixture
                with patch.dict(os.environ, STRATEGY_CORE_BACKEND='python'):
                    result = plan_rollover.roll_forward_pending(fixture.previous, fixture.current,
                                                               rows=[fixture.fresh_row], now=fixture.now)
                expected = result['rollover_diagnostics'].get('reason')
                actual = strategy_core.call('rollover_check_envelope', previous=fixture.previous,
                    current=fixture.current, rows=[fixture.fresh_row], now=fixture.now.isoformat())
                self.assertEqual(actual, {'allowed': expected is None, 'reason': expected})

    def test_extreme_date_and_integer_spans_deny_without_overflowing(self):
        fixture = self.fixture
        previous, current = deepcopy(fixture.previous), deepcopy(fixture.current)
        previous['signal_bar_close_utc'] = '-262000-01-01T00:00:00Z'
        current['signal_bar_close_utc'] = '+262000-01-01T00:00:00Z'
        result = strategy_core.call('rollover_check_envelope', previous=previous, current=current,
                                    rows=[fixture.fresh_row], now=fixture.now.isoformat())
        self.assertFalse(result['allowed'])
        for start in (-(2**63), 2**63-1):
            fixture.parent['timing_plan']['timing_start_ms'] = start
            self.compare_parent()


if __name__ == '__main__':
    unittest.main()
