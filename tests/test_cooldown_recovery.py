"""Offline regression checks for deferred scans and subprocess error lineage."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

import run_daily_pipeline as pipeline
from scheduler_recovery import (
    MAX_RATE_LIMIT_ATTEMPTS, PipelineRateLimited, grant_legacy_cooldown_recovery,
    latest_slot, recover_latest,
)


class CooldownRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.now = datetime(2026, 9, 23, 6, 0, tzinfo=ZoneInfo('Asia/Taipei'))
        self.cooldown = self.directory / 'binance_api_cooldown.json'
        environment = patch.dict(os.environ, {'BINANCE_RATE_LIMIT_STATE': str(self.cooldown)})
        environment.start()
        self.addCleanup(environment.stop)
        errors = patch('scheduler_recovery.logging.exception')
        errors.start()
        self.addCleanup(errors.stop)

    def write_cooldown(self, *, retry_at=None, observed_at=None, status=418):
        row = {'status': status,
               'retry_at': retry_at or self.now.timestamp() + 3600,
               'observed_at': observed_at or self.now.timestamp()}
        self.cooldown.write_text(json.dumps({'version': 1, 'hosts': {'fapi.binance.com': row}}))
        return row

    def record(self, when=None):
        return json.loads((self.directory / 'scheduler_runs.json').read_text())[latest_slot(when or self.now).isoformat()]

    def test_preflight_waits_across_restart_without_consuming_attempts(self):
        self.write_cooldown()
        operation = Mock()
        for offset in (0, 300, 900, 1800):
            self.assertEqual(recover_latest(self.directory, self.now + timedelta(seconds=offset), operation), 'waiting_rate_limit')
        operation.assert_not_called()
        row = self.record()
        self.assertEqual((row['attempts'], row['rate_limit_attempts']), (0, 0))
        self.assertEqual(row['next_retry_at'], self.now.timestamp() + 3615)
        alerts = json.loads((self.directory / 'scheduler_alerts.json').read_text())
        self.assertEqual(len(alerts), 1)
        self.assertIn('最後資料收盤', next(iter(alerts.values()))['message'])

    def test_retry_after_safety_grace_and_no_premature_delivery_success(self):
        self.write_cooldown()
        operation = Mock()
        recover_latest(self.directory, self.now, operation)
        self.assertEqual(recover_latest(self.directory, self.now + timedelta(seconds=3601), operation), 'waiting_rate_limit')
        self.assertEqual(recover_latest(self.directory, self.now + timedelta(seconds=3615), operation), 'success')
        operation.assert_called_once()
        self.assertNotIn('next_retry_at', self.record())
        self.assertEqual(self.record()['completion_scope'], 'data_committed')
        alerts = json.loads((self.directory / 'scheduler_alerts.json').read_text())
        self.assertFalse(any(key.startswith('recovered:') for key in alerts))

    def test_cooldown_extension_does_not_reuse_earlier_deadline(self):
        self.write_cooldown(retry_at=self.now.timestamp() + 60, status=429)
        operation = Mock()
        recover_latest(self.directory, self.now, operation)
        self.write_cooldown(retry_at=self.now.timestamp() + 3600)
        self.assertEqual(recover_latest(self.directory, self.now + timedelta(minutes=5), operation), 'waiting_rate_limit')
        self.assertEqual(self.record()['next_retry_at'], self.now.timestamp() + 3615)
        operation.assert_not_called()

    def test_explicit_runtime_deferral_preserves_general_error_budget(self):
        error = PipelineRateLimited('fapi.binance.com', 429, self.now.timestamp() + 600,
                                    execution_id='scan-deferred')
        self.assertEqual(recover_latest(self.directory, self.now, Mock(side_effect=error)), 'waiting_rate_limit')
        row = self.record()
        self.assertEqual((row['attempts'], row['rate_limit_attempts']), (0, 1))
        self.assertEqual(row['deferred_execution_id'], 'scan-deferred')
        operation = Mock()
        self.assertEqual(recover_latest(self.directory, self.now + timedelta(seconds=600), operation), 'waiting_rate_limit')
        operation.assert_not_called()
        self.assertEqual(recover_latest(self.directory, self.now + timedelta(seconds=615), operation), 'success')

    def test_short_deferral_does_not_inherit_ordinary_five_minute_backoff(self):
        error = PipelineRateLimited('fapi.binance.com', 429, self.now.timestamp() + 60)
        recover_latest(self.directory, self.now, Mock(side_effect=error))
        operation = Mock()
        self.assertEqual(recover_latest(self.directory, self.now + timedelta(seconds=75), operation), 'success')
        operation.assert_called_once()

    def test_local_budget_deferrals_are_bounded_per_slot(self):
        for attempt in range(MAX_RATE_LIMIT_ATTEMPTS):
            moment = self.now + timedelta(minutes=5 * attempt)
            error = PipelineRateLimited('fapi.binance.com', 0, moment.timestamp() + 10, reason='local_budget')
            expected = 'rate_limit_exhausted' if attempt + 1 == MAX_RATE_LIMIT_ATTEMPTS else 'waiting_rate_limit'
            self.assertEqual(recover_latest(self.directory, moment, Mock(side_effect=error)), expected)
        row = self.record()
        self.assertEqual(row['attempts'], 0)
        self.assertNotIn('next_retry_at', row)
        operation = Mock()
        self.assertEqual(recover_latest(self.directory, self.now + timedelta(minutes=40), operation), 'rate_limit_exhausted')
        operation.assert_not_called()

    def test_ordinary_error_is_not_reclassified_by_simultaneous_external_cooldown(self):
        def operation(slot):
            self.write_cooldown()
            raise ValueError('unrelated validation error')
        self.assertEqual(recover_latest(self.directory, self.now, operation), 'failed')
        row = self.record()
        self.assertEqual(row['attempts'], 1)
        self.assertEqual(row['error'], 'ValueError')
        self.assertEqual(row['rate_limit_attempts'], 0)
        self.assertNotIn('last_retry_error', row)

    def test_old_waiting_slot_is_superseded_and_only_new_slot_runs(self):
        self.write_cooldown()
        operation = Mock()
        recover_latest(self.directory, self.now, operation)
        later = self.now.replace(hour=8, minute=1)
        self.assertEqual(recover_latest(self.directory, later, operation), 'success')
        self.assertEqual(operation.call_args.args[0], latest_slot(later))
        old = self.record()
        self.assertEqual(old['status'], 'superseded')
        self.assertNotIn('next_retry_at', old)

    def test_unreadable_cooldown_is_fail_closed_without_launch(self):
        self.cooldown.write_text('{bad json')
        operation = Mock()
        self.assertEqual(recover_latest(self.directory, self.now, operation), 'blocked_rate_limit_state')
        operation.assert_not_called()
        self.assertEqual(self.record().get('attempts', 0), 0)

    def legacy_record(self, *, last_attempt=None):
        (self.directory / 'scheduler_runs.json').write_text(json.dumps({latest_slot(self.now).isoformat(): {
            'status': 'failed', 'attempts': 3, 'error': 'RuntimeError',
            'last_attempt': (last_attempt or self.now - timedelta(minutes=10)).isoformat()}}))

    def test_legacy_grant_requires_deadline_evidence_and_is_once_only(self):
        entry = self.write_cooldown(observed_at=self.now.timestamp() - 900,
                                    retry_at=self.now.timestamp() - 60)
        self.legacy_record()
        evidence = dict(entry, host='fapi.binance.com', source='reviewed log:42')
        self.assertTrue(grant_legacy_cooldown_recovery(self.directory, latest_slot(self.now), evidence=evidence, now=self.now))
        self.assertFalse(grant_legacy_cooldown_recovery(self.directory, latest_slot(self.now), evidence=evidence, now=self.now))
        self.assertEqual(self.record()['attempts'], 3)
        self.assertEqual(recover_latest(self.directory, self.now, Mock(side_effect=RuntimeError())), 'failed')
        self.assertEqual(self.record()['attempts'], 4)
        operation = Mock()
        self.assertEqual(recover_latest(self.directory, self.now + timedelta(minutes=5), operation), 'exhausted')
        operation.assert_not_called()

    def test_legacy_grant_rejects_unrelated_cooldown_and_prior_slot(self):
        entry = self.write_cooldown()
        self.legacy_record()
        evidence = dict(entry, host='fapi.binance.com', source='reviewed log:42')
        self.assertFalse(grant_legacy_cooldown_recovery(self.directory, latest_slot(self.now), evidence=evidence, now=self.now))
        self.assertFalse(grant_legacy_cooldown_recovery(self.directory, latest_slot(self.now), evidence=evidence, now=self.now.replace(hour=8)))
        self.assertNotIn('legacy_cooldown_recovery', self.record())

    def test_committed_scan_still_wins_over_unreadable_cooldown(self):
        self.cooldown.write_text('{bad json')
        operation = Mock()
        with patch('scheduler_recovery.committed_scan_for_slot', return_value=True):
            self.assertEqual(recover_latest(self.directory, self.now, operation), 'already_complete')
        operation.assert_not_called()

    def marker(self, *, retry_at=None):
        stamp = retry_at or self.now.timestamp() + 60
        return ('binance_rate_limit.BinanceRateLimitError: '
                f'BINANCE_COOLDOWN_HTTP_429 host=fapi.binance.com retry_after=60.000s retry_at={stamp:.3f}')

    def test_subprocess_explicit_terminal_http_marker_maps_to_structured_error(self):
        entry = self.write_cooldown(retry_at=self.now.timestamp() + 60, status=429)
        reply = subprocess.CompletedProcess(['python', 'collector.py'], 1, '', 'Traceback...\n' + self.marker() + '\n')
        with patch.object(pipeline.subprocess, 'run', return_value=reply), patch('builtins.print'):
            with self.assertRaises(PipelineRateLimited) as caught:
                pipeline.run_command(['python', 'collector.py'])
        self.assertEqual(caught.exception.retry_error(), {
            'kind': 'binance_rate_limit', 'host': 'fapi.binance.com',
            'http_status': 429, 'retry_at': entry['retry_at']})

    def test_prior_warning_marker_does_not_relabel_terminal_validation_error(self):
        self.write_cooldown(retry_at=self.now.timestamp() + 60, status=429)
        self.assertIsNone(pipeline.request_deferral_from_stderr(self.marker() + '\nValueError: missing columns'))
        self.assertIsNone(pipeline.request_deferral_from_stderr('ValueError: unrelated'))

    def test_http_marker_without_matching_persisted_deadline_is_not_trusted(self):
        self.assertIsNone(pipeline.request_deferral_from_stderr(self.marker()))
        self.write_cooldown(retry_at=self.now.timestamp() + 20, status=429)
        self.assertIsNone(pipeline.request_deferral_from_stderr(self.marker()))

    def test_budget_terminal_marker_maps_without_confusing_http_zero(self):
        message = ('binance_rate_limit.BinanceBudgetError: BINANCE_BUDGET_WAIT '
                   'host=fapi.binance.com reason=weight_1m retry_after=12.000s '
                   f'retry_at={self.now.timestamp()+12:.3f}')
        error = pipeline.request_deferral_from_stderr(message)
        self.assertEqual(error.retry_error()['kind'], 'local_budget')
        self.assertEqual(error.status, 0)
        self.assertNotIn('HTTP_0', str(error))

    def test_pipeline_persists_fresh_execution_id_and_explicit_retry_detail(self):
        expected_id = '5c5d2a6c-e38d-4072-af09-81d1d3f30f23'
        args = ['run_daily_pipeline.py', '--output-dir', str(self.directory),
                '--disable-healthcheck', '--skip-telegram', '--execution-id', expected_id,
                '--expected-local-time', '04:00:05']
        error = PipelineRateLimited('fapi.binance.com', 418, self.now.timestamp()+3600)
        with patch.object(pipeline.sys, 'argv', args), \
             patch.object(pipeline, 'run_command', side_effect=error), patch('builtins.print'):
            self.assertEqual(pipeline.main(), 1)
        status = json.loads((self.directory / 'daily_pipeline_status.json').read_text())
        self.assertEqual(status['execution_id'], expected_id)
        self.assertEqual(status['data_commit_status'], 'not_committed')
        self.assertEqual(status['retry_error'], error.retry_error())
        self.assertEqual(status['expected_local_time'], '04:00:05')
        self.assertIn('started_utc', status)

    def test_pipeline_generic_error_keeps_retry_detail_empty(self):
        self.write_cooldown()
        args = ['run_daily_pipeline.py', '--output-dir', str(self.directory), '--disable-healthcheck']
        with patch.object(pipeline.sys, 'argv', args), \
             patch.object(pipeline, 'run_command', side_effect=ValueError('validation')), patch('builtins.print'):
            self.assertEqual(pipeline.main(), 1)
        status = json.loads((self.directory / 'daily_pipeline_status.json').read_text())
        self.assertIsNone(status['retry_error'])


if __name__ == '__main__':
    unittest.main()
