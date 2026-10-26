"""Offline watcher contention and invocation-specific coverage recovery."""
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import Mock, patch

import scheduler
from monitor_recovery import run_latest


class MonitorBusyRecoveryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.project = Path(temporary.name)
        self.directory = self.project / 'data'
        self.directory.mkdir()
        self.now = 9020.0
        for replacement in (
            patch.object(scheduler, 'PROJECT_DIR', self.project),
            patch.object(scheduler.time, 'time', side_effect=lambda: self.now),
        ):
            replacement.start()
            self.addCleanup(replacement.stop)

    def reply(self, status='complete', *, checked=None, invocation=None):
        counts = {'complete': (1, 1, 0), 'idle': (0, 0, 0),
                  'partial': (2, 1, 1), 'unavailable': (1, 0, 1)}[status]

        def run(command, **kwargs):
            identifier = command[command.index('--monitor-execution-id') + 1]
            result_path = Path(command[command.index('--monitor-result') + 1])
            result_path.write_text(json.dumps({
                'invocation_id': invocation or identifier,
                'checked_utc': datetime.fromtimestamp(
                    self.now if checked is None else checked, timezone.utc).isoformat(),
                'monitoring': {
                    'status': status, 'attempted_count': counts[0],
                    'succeeded_count': counts[1], 'failed_count': counts[2],
                    'retry_at': self.now + 120 if counts[2] else None,
                },
            }))
            return SimpleNamespace(returncode=3 if counts[2] else 0)
        return run

    def test_busy_launches_once_and_does_not_sleep_or_claim_success(self):
        with patch.object(scheduler.subprocess, 'run', return_value=SimpleNamespace(returncode=2)) as child, \
                patch.object(scheduler.time, 'sleep') as sleep:
            result = scheduler._run_execution_watcher()
        self.assertEqual(result, {'status': 'busy', 'retry_at': 9080.0})
        child.assert_called_once()
        sleep.assert_not_called()
        self.assertFalse((self.directory / 'execution_monitor_result.json').exists())

    def test_busy_is_retryable_without_advancing_last_success_or_coverage(self):
        health_path = self.directory / 'execution_monitor_health.json'
        health_path.write_text(json.dumps({'last_success_slot': 8100,
                                           'last_success_epoch': 8120}))
        with patch.object(scheduler.subprocess, 'run', return_value=SimpleNamespace(returncode=2)):
            run_latest(self.directory, 'execution_monitor', 900,
                       scheduler._run_execution_watcher, clock=lambda: self.now)
        state = json.loads(health_path.read_text())
        self.assertEqual(state['last_success_slot'], 8100)
        self.assertEqual(state['last_success_epoch'], 8120)
        self.assertFalse((self.directory / 'execution_monitor_coverage.jsonl').exists())
        self.now = 9050
        callback = Mock()
        run_latest(self.directory, 'execution_monitor', 900, callback, clock=lambda: self.now)
        callback.assert_not_called()
        self.now = 9080
        with patch.object(scheduler.subprocess, 'run', side_effect=self.reply()):
            self.assertEqual(run_latest(self.directory, 'execution_monitor', 900,
                             scheduler._run_execution_watcher, clock=lambda: self.now), 'success')
        self.assertEqual(json.loads(health_path.read_text())['last_success_slot'], 9000)

    def test_current_invocation_returns_complete_idle_or_partial_coverage(self):
        for status in ('complete', 'idle', 'partial', 'unavailable'):
            with self.subTest(status=status), \
                    patch.object(scheduler.subprocess, 'run', side_effect=self.reply(status)):
                self.assertEqual(scheduler._run_execution_watcher()['status'], status)

    def test_missing_old_or_other_invocation_result_is_an_error(self):
        with patch.object(scheduler.subprocess, 'run', return_value=SimpleNamespace(returncode=0)):
            with self.assertRaisesRegex(RuntimeError, 'valid result'):
                scheduler._run_execution_watcher()
        for reply in (self.reply(checked=8000), self.reply(invocation='prior-invocation')):
            with patch.object(scheduler.subprocess, 'run', side_effect=reply):
                with self.assertRaisesRegex(RuntimeError, 'valid result'):
                    scheduler._run_execution_watcher()

    def test_false_success_or_invalid_counts_fail_closed(self):
        for status, counts in (('partial', (2, 1, 1)), ('complete', (1, 1, 1)),
                               ('idle', (1, 1, 0)), ('complete', (True, 1, 0))):
            with self.subTest(status=status, counts=counts):
                def run(command, **kwargs):
                    self.reply()(command, **kwargs)
                    path = self.directory / 'execution_monitor_result.json'
                    report = json.loads(path.read_text())
                    report['monitoring'].update(status=status, attempted_count=counts[0],
                                                succeeded_count=counts[1], failed_count=counts[2])
                    path.write_text(json.dumps(report))
                    return SimpleNamespace(returncode=0)
                with patch.object(scheduler.subprocess, 'run', side_effect=run):
                    with self.assertRaisesRegex(RuntimeError, 'valid result'):
                        scheduler._run_execution_watcher()

    def test_unexpected_failure_still_raises_once(self):
        with patch.object(scheduler.subprocess, 'run', return_value=SimpleNamespace(returncode=1)) as child:
            with self.assertRaisesRegex(RuntimeError, 'status 1'):
                scheduler._run_execution_watcher()
        child.assert_called_once()

    def test_successful_scan_still_attempts_watcher_when_monitor_is_busy(self):
        with patch.object(scheduler, 'reconcile_current_commit'), \
                patch.object(scheduler, 'recover_latest', return_value='success'), \
                patch.object(scheduler, 'flush_alerts'), \
                patch.object(scheduler, 'run_execution_watcher', return_value='busy') as watcher:
            scheduler.recovery_tick()
        watcher.assert_called_once_with()

    def test_recovery_error_message_identifies_monitor_not_four_hour_scan(self):
        scheduled = datetime(2026, 10, 26, 4, 1, tzinfo=timezone.utc)
        message = scheduler.job_problem_message(
            SimpleNamespace(job_id='execution-monitor-recovery', scheduled_run_time=scheduled),
            scheduled, failed=True)
        self.assertIn('15m 進場監控恢復失敗', message)
        self.assertNotIn('4H 報告由補跑', message)

    def test_notification_retry_uses_bounded_delivery_only_mode(self):
        for code in (0, 2):
            with self.subTest(returncode=code), \
                    patch.object(scheduler.subprocess, 'run', return_value=SimpleNamespace(returncode=code)) as child:
                scheduler.recover_early_warning_notifications()
            command = child.call_args.args[0]
            self.assertIn('--retry-notifications', command)
            self.assertNotIn('--notify', command)
            self.assertEqual(child.call_args.kwargs['timeout'], 45)

    def test_notification_streams_retry_independently_and_report_real_errors(self):
        for primary_fails in (True, False):
            with self.subTest(primary_fails=primary_fails), \
                    patch.object(scheduler, 'recover_postprocess',
                                 side_effect=RuntimeError('primary') if primary_fails else None) as primary, \
                    patch.object(scheduler, 'recover_early_warning_notifications',
                                 side_effect=None if primary_fails else RuntimeError('early')) as early:
                with self.assertRaises(RuntimeError):
                    scheduler.recover_notifications()
            primary.assert_called_once_with('telegram')
            early.assert_called_once_with()
