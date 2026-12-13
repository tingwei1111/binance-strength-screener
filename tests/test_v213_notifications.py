"""Offline V2.13 regression checks for the 15m watcher and Telegram receipts."""
import json
import sqlite3
import tempfile
import unittest
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import entry_timing
import pending_execution as watcher
from pipeline_utils import exclusive_lock
from strategy_policy import CURRENT_STRATEGY_VERSION
from tests import test_strategy_v212_integration as fixtures


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.receipt = self.directory / 'timing_notification_state.json'
        self.fixture = fixtures.StrategyV212IntegrationTests()
        self.payload = self.fixture.arm(version=CURRENT_STRATEGY_VERSION)
        self.enterContext(patch('telegram_delivery.read_config', return_value={'bot_token': 'mock', 'chat_id': 0}))
        self.send = self.enterContext(patch('telegram_delivery.TelegramClient')).return_value.send_html

    def observe(self, minute, lag):
        event = self.fixture.origin + timedelta(minutes=minute, seconds=20)
        now = event + timedelta(seconds=lag)
        row = self.fixture.evaluate(self.payload['candidates'][0], minutes=minute)
        self.assertEqual(row['status'], 'READY')
        row.update(execution_quote_valid=True, market_event_time=event.isoformat(),
                   received_at=event.isoformat(), decision_at=event.isoformat(),
                   confirmation_bar_close_utc=(event - timedelta(seconds=20, milliseconds=1)).isoformat())
        self.payload.update(candidates=[row], checked_utc=event.isoformat())

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return now.astimezone(tz)

        with patch('datetime.datetime', Clock):
            entry_timing.notify_changes(self.directory, self.payload)

    def test_stale_fresh_fresh_sends_wait_then_ready_only(self):
        self.observe(105, 16)
        self.assertIn('結論：等待', self.send.call_args.args[1])
        self.assertNotIn('1R 目標', self.send.call_args.args[1])
        self.observe(120, 1)
        self.assertIn('✅ 結論', self.send.call_args.args[1])
        self.observe(135, 1)
        self.assertEqual(self.send.call_count, 2)

    def test_delivery_failure_does_not_commit_the_changed_verdict(self):
        self.observe(105, 16)
        before = self.receipt.read_bytes()
        self.send.side_effect = [RuntimeError('offline'), None]
        with self.assertRaises(RuntimeError):
            self.observe(120, 1)
        self.assertEqual(before, self.receipt.read_bytes())
        self.observe(135, 1)
        self.assertEqual(self.send.call_count, 3)
        self.assertIn('✅ 結論', self.send.call_args.args[1])

    def test_legacy_ready_without_verdict_is_reconfirmed_once(self):
        self.observe(105, 16)
        state = json.loads(self.receipt.read_text())
        for value in state.values():
            value.pop('verdict_code')
        self.receipt.write_text(json.dumps(state))
        self.observe(120, 1)
        self.observe(135, 1)
        self.assertEqual(self.send.call_count, 2)
        self.assertIn('✅ 結論', self.send.call_args.args[1])

    def test_legacy_ready_expiring_while_loading_config_waits_for_a_fresh_quote(self):
        self.observe(105, 16)
        state = json.loads(self.receipt.read_text())
        for value in state.values():
            value.pop('verdict_code')
        self.receipt.write_text(json.dumps(state))
        decide = entry_timing._notification_decision

        def delayed(row, *, observed_at, source_matches):
            # The second check is performed just before sending.
            if recheck.call_count == 2:
                observed_at += timedelta(seconds=16)
            return decide(row, observed_at=observed_at, source_matches=source_matches)

        with patch.object(entry_timing, '_notification_decision', side_effect=delayed) as recheck:
            self.observe(120, 1)
        self.assertEqual(recheck.call_count, 2)
        self.assertEqual(json.loads(self.receipt.read_text()), state)
        self.send.assert_called_once()
        self.observe(135, 1)
        self.assertEqual(self.send.call_count, 2)
        self.assertIn('✅ 結論', self.send.call_args.args[1])

    def test_newer_scan_can_supersede_slow_notification(self):
        (self.directory / 'pending_execution.json').write_text(json.dumps({'execution_id': 'another-run'}))
        self.observe(105, 1)
        self.send.assert_not_called()
        self.assertFalse(self.receipt.exists())

    def test_one_failure_does_not_skip_other_plans_or_repeat_successes(self):
        row = self.payload['candidates'][0]
        row.update(last_checked_utc=self.fixture.origin.isoformat())
        other = dict(deepcopy(row), plan_id='other-plan')
        self.payload['candidates'].append(other)
        self.send.side_effect = [RuntimeError('offline'), None, None]
        with self.assertRaises(RuntimeError):
            entry_timing.notify_changes(self.directory, self.payload)
        self.assertEqual(list(json.loads(self.receipt.read_text())), ['other-plan'])
        entry_timing.notify_changes(self.directory, self.payload)
        self.assertEqual(self.send.call_count, 3)


class WatcherTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.args = SimpleNamespace(state=self.root/'pending_execution.json', output=self.root/'ready.json',
                                    commit=self.root/'commit.json', lock=self.root/'scan.lock',
                                    monitor_execution_id='probe', monitor_result=self.root/'result.json')
        result = {'candidates': [], 'checked_utc': datetime.now(timezone.utc).isoformat(),
                  'monitoring': {'failed_count': 0}}
        self.enterContext(patch.object(watcher, 'parse_args', return_value=self.args))
        self.enterContext(patch.object(watcher, 'watch_pending', return_value=result))
        self.enterContext(patch.object(watcher, 'refresh_commit_marker'))
        self.enterContext(patch('builtins.print'))

    def test_report_runs_after_delivery_and_failure_does_not_undo_coverage(self):
        events = []

        def delivered(*args):
            with exclusive_lock(self.args.lock):
                self.assertTrue(self.args.monitor_result.exists())
                events.append('sent')

        def fail_report(*args):
            with exclusive_lock(self.args.lock):
                events.append('report')
                raise RuntimeError('simulated research failure')

        with patch('entry_timing.notify_changes', side_effect=delivered), \
                patch('entry_research.build_report', side_effect=fail_report), \
                self.assertLogs(level='ERROR'):
            self.assertEqual(watcher.main(), 0)
        self.assertEqual(events, ['sent', 'report'])

    def test_ready_feed_and_leverage_capture_precede_alert_and_noncritical_reports(self):
        events = []
        row = {'candidate_id': 'test', 'symbol': 'TESTUSDT', 'status': 'READY'}
        result = {'candidates': [row], 'checked_utc': datetime.now(timezone.utc).isoformat(),
                  'monitoring': {'failed_count': 0}}

        def publish(state, ready, commit):
            self.assertEqual((state, ready, commit), (self.args.state, self.args.output, self.args.commit))
            self.assertEqual(json.loads(ready.read_text())['candidates'], [row])
            self.assertFalse(self.args.monitor_result.exists())
            events.append('feed')

        def record(name):
            def run(*args, **kwargs):
                with exclusive_lock(self.args.lock):
                    self.assertTrue(self.args.monitor_result.exists())
                    events.append(name)
            return run

        self.enterContext(patch.object(watcher, 'watch_pending', return_value=result))
        self.enterContext(patch('execution_signals.publish_trade_signals', side_effect=publish))
        capture = self.enterContext(patch('top50_leverage_study.refresh_leverage_study', side_effect=record('capture')))
        self.enterContext(patch('entry_timing.notify_changes', side_effect=record('alert')))
        self.enterContext(patch('top50_observability.write_observation_reports', side_effect=record('diagnostics')))
        self.enterContext(patch('entry_research.build_report', side_effect=record('report')))
        self.assertEqual(watcher.main(), 0)
        capture.assert_called_once_with(self.root, capture_only=True)
        self.assertEqual(events, ['feed', 'capture', 'alert', 'diagnostics', 'report'])

    def test_busy_delivery_triggers_recovery(self):
        with exclusive_lock(self.root/'.timing_notifications.lock'):
            self.assertEqual(watcher.main(), 2)

    def test_expiry_does_not_evaluate_terminal_or_entered_snapshots(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE lifecycle_signals(payload TEXT)')
        rows = [{'signal_state': state} for state in ('EXPIRED', 'INVALIDATED', 'CLOSED', 'WATCH', 'ACTIVE')]
        rows.extend([{'entry_state': 'ENTERED'}, {}])
        db.executemany('INSERT INTO lifecycle_signals VALUES (?)', [(json.dumps(row),) for row in rows])
        try:
            db.execute("SELECT json_valid('{}')")
        except sqlite3.OperationalError:
            self.skipTest('Legacy SQLite uses the original Python expiration checks')
        self.assertEqual([json.loads(row[0]) for row in watcher._expirable_snapshots(db)],
                         [rows[3], rows[4], rows[6]])
