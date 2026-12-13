from copy import deepcopy
import unittest
from unittest.mock import patch

from entry_timing import format_timing_notification
from strategy_policy import (CURRENT_STRATEGY_VERSION, apply_exit_plan,
                             exit_policy_for_version, policy_notification_lines,
                             target_r_for, validate_plan_policy)


class StrategyPolicyTests(unittest.TestCase):
    def row(self):
        return dict(symbol='TESTUSDT', strategy_version=CURRENT_STRATEGY_VERSION,
                    exit_policy=exit_policy_for_version(CURRENT_STRATEGY_VERSION),
                    signal_bar_close_utc='2026-10-26T11:59:59.999Z',
                    expires_utc='2026-10-26T15:59:59.999Z',
                    quote_observed_utc='2026-10-26T13:15:20Z',
                    initial_stop=90., simulated_entry_price=100.,
                    risk_budget_usdt=50.,
                    entry_zone_low=98., entry_zone_high=101., execution_ready=True,
                    status='READY', timing_trigger={'ready': True})

    def test_target_uses_executable_quote_and_original_stop(self):
        row = self.row()
        apply_exit_plan(row)
        plan = row['trade_exit_plan']
        self.assertEqual(plan['target_price'], 110.)
        self.assertEqual(plan['initial_stop'], 90.)
        self.assertEqual(plan['time_exit_reference_utc'], '2026-10-27T13:15:20Z')
        self.assertTrue(plan['target_is_before_costs'])
        row['simulated_entry_price'] = 101.
        apply_exit_plan(row)
        self.assertEqual(row['trade_exit_plan']['target_price'], 112.)

    def test_legacy_rows_are_not_relabeled_or_mutated(self):
        row = self.row()
        row.update(strategy_version='2.11.0')
        row.pop('exit_policy')
        before = deepcopy(row)
        apply_exit_plan(row)
        self.assertEqual(row, before)
        self.assertEqual(target_r_for(row), 2.)
        self.assertEqual(policy_notification_lines(row, ready=True), [])

    def test_changed_policy_rollover_and_extended_expiry_rejected(self):
        for updates in ({'rollover_count': 1}, {'rollover': {'count': 1}},
                        {'risk_budget_usdt': 100.}, {'risk_budget_usdt': float('nan')},
                        {'expires_utc': '2026-10-26T16:00:00Z'},
                        {'exit_policy': {'target_r': 2}},
                        {'lifecycle': {'strategy_version': '2.11.0'}}):
            with self.subTest(updates=updates), self.assertRaises(ValueError):
                validate_plan_policy(dict(self.row(), **updates))

    def test_pending_never_displays_an_executable_target(self):
        row = self.row()
        apply_exit_plan(row)
        row['execution_ready'] = False
        apply_exit_plan(row)
        self.assertNotIn('trade_exit_plan', row)
        text = '\n'.join(policy_notification_lines(row))
        self.assertIn('不展延＋1R', text)
        self.assertNotIn('1R 目標 <code>', text)

    def test_stale_target_is_not_displayed(self):
        row = self.row()
        apply_exit_plan(row)
        row['simulated_entry_price'] = 101.
        self.assertNotIn('1R 目標 <code>', '\n'.join(policy_notification_lines(row, ready=True)))

    def test_ready_notification_includes_1r_and_scope(self):
        row = self.row()
        apply_exit_plan(row)
        with patch('entry_timing._notification_decision', return_value=('READY', '✅ 通過', '測試')):
            text = format_timing_notification(row)
        self.assertIn('1R 目標 <code>110</code>', text)
        self.assertIn('未扣成本', text)
        self.assertIn('滿 24 小時', text)
        self.assertIn('不是持倉出場通知', text)
        self.assertLessEqual(len(text), 4096)

    def test_summary_blocks_candidate_downgraded_inside_new_publication(self):
        from strategy_diagnostics import build_entry_screening
        row = self.row()
        row.update(strategy_version='2.11.0', risk_budget_usdt=100.)
        row.pop('exit_policy')
        metadata = {'execution_id': 'new', 'signal_bar_close_utc': row['signal_bar_close_utc'],
                    'versions': {'strategy_version': CURRENT_STRATEGY_VERSION}}
        pending = dict(metadata, strategy_versions=metadata['versions'], candidates=[row])
        result = build_entry_screening(metadata, pending)
        self.assertEqual(result['candidates'][0]['status'], 'blocked')
        self.assertEqual(result['candidates'][0]['reason_code'], 'STRATEGY_POLICY_MISMATCH')

    def test_full_watcher_receipt_reaches_ready_notification_with_one_r(self):
        from datetime import timedelta
        import json
        from pathlib import Path
        import tempfile
        from pending_execution import watch_pending
        from tests.test_strategy_v212_integration import StrategyV212IntegrationTests
        fixture = StrategyV212IntegrationTests()
        now = fixture.origin + timedelta(minutes=105, seconds=20)
        def fetch(url):
            if '/klines' in url:
                return fixture.bars()
            if '/depth' in url:
                return {'asks': [[103.4, 10000]], 'bids': [[103.39, 10000]],
                        'T': int(now.timestamp() * 1000)}
            raise AssertionError('Unexpected market request')
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / 'pending_execution.json'
            state.write_text(json.dumps(fixture.arm()))
            result = watch_pending(state, Path(folder) / 'ready.json',
                                   observed_at=now, fetcher=fetch)
            row = result['candidates'][0]
            text = format_timing_notification(row, observed_at=now, source_matches=True)
            self.assertTrue(row['execution_quote_valid'])
            self.assertTrue(row['execution_ready'])
            self.assertIn('✅', text)
            self.assertIn('1R 目標 <code>116.8</code>', text)


if __name__ == '__main__':
    unittest.main()
