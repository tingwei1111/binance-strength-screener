"""Sleep/restart, contention and notification regression cases."""
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

import scheduler
from pipeline_utils import exclusive_lock
from scheduler_recovery import (recover_latest, latest_slot, flush_alerts, queue_alert,
                                committed_scan_for_slot)


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.now = datetime(2026, 9, 8, 6, 0, tzinfo=ZoneInfo('Asia/Taipei'))
        reconcile = patch.object(scheduler, 'reconcile_current_commit', return_value=None)
        self.reconcile = reconcile.start()
        self.addCleanup(reconcile.stop)

    def test_wake_runs_only_latest_slot_and_restart_deduplicates(self):
        operation = Mock()
        self.assertEqual(recover_latest(self.directory, self.now, operation), 'success')
        self.assertEqual(operation.call_args.args[0].hour, 4)
        self.assertEqual(recover_latest(self.directory, self.now + timedelta(minutes=1), operation), 'already_complete')
        self.assertEqual(operation.call_count, 1)
        self.assertEqual(latest_slot(self.now.replace(hour=0, minute=0, second=4)).day, 7)

    def test_concurrent_cron_and_wake_do_not_duplicate(self):
        operation = Mock()
        with exclusive_lock(self.directory / '.scheduled_report.lock'):
            self.assertEqual(recover_latest(self.directory, self.now, operation), 'busy')
        operation.assert_not_called()

    def test_failed_run_cooldown_exhaustion_and_next_slot(self):
        operation = Mock(side_effect=RuntimeError('failure'))
        with patch('scheduler_recovery.logging.exception'):
            for minute in (0, 5, 10):
                self.assertEqual(recover_latest(self.directory, self.now + timedelta(minutes=minute), operation), 'failed')
            self.assertEqual(recover_latest(self.directory, self.now + timedelta(minutes=11), operation), 'exhausted')
            self.assertEqual(recover_latest(self.directory, self.now.replace(hour=8, minute=1), operation), 'failed')
        self.assertEqual(operation.call_count, 4)
        self.assertEqual(recover_latest(self.directory, self.now.replace(hour=8, minute=2), operation), 'cooldown')
        self.assertTrue(any(k.startswith('exhausted:') for k in json.loads((self.directory/'scheduler_alerts.json').read_text())))

    def test_crash_running_record_can_be_retried(self):
        key = latest_slot(self.now).isoformat()
        (self.directory/'scheduler_runs.json').write_text(json.dumps({key: {
            'status':'running', 'attempts':1, 'last_attempt':(self.now-timedelta(minutes=10)).isoformat()}}))
        self.assertEqual(recover_latest(self.directory, self.now, Mock()), 'success')

    def test_busy_lock_retries_then_succeeds(self):
        with patch.object(scheduler, 'run_process_tree', side_effect=[SimpleNamespace(returncode=2), SimpleNamespace(returncode=2), SimpleNamespace(returncode=0)]) as run, patch.object(scheduler.time, 'sleep') as sleep:
            scheduler.execute_pipeline()
        self.assertEqual(run.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    def test_busy_lock_exhaustion_is_failure(self):
        with patch.object(scheduler, 'run_process_tree', return_value=SimpleNamespace(returncode=2)) as run, patch.object(scheduler.time, 'sleep'):
            with self.assertRaises(RuntimeError):
                scheduler.execute_pipeline()
        self.assertEqual(run.call_count, 13)

    def test_non_lock_error_does_not_enter_busy_retry_loop(self):
        with patch.object(scheduler, 'run_process_tree', return_value=SimpleNamespace(returncode=1)) as run, patch.object(scheduler.time, 'sleep') as sleep:
            with self.assertRaises(RuntimeError):
                scheduler.execute_pipeline()
        self.assertEqual(run.call_count, 1)
        sleep.assert_not_called()

    def test_scheduled_success_requires_matching_data_commit(self):
        with patch.object(scheduler, 'run_process_tree', return_value=SimpleNamespace(returncode=0)), patch.object(scheduler, 'committed_scan_for_slot', return_value=False):
            with self.assertRaisesRegex(RuntimeError, 'data commit'):
                scheduler.execute_pipeline(latest_slot(self.now))

    def publish_commit(self, *, telegram='failed', execution_id='scan-1'):
        slot = latest_slot(self.now)
        bar = (slot.replace(second=0) - timedelta(milliseconds=1)).isoformat()
        (self.directory/'daily_pipeline_status.json').write_text(json.dumps({
            'status':'degraded', 'execution_id':execution_id,
            'data_commit_status':'committed', 'telegram':telegram,
            'signal_bar_close_utc':bar, 'schedule':{'expected_taipei':slot.isoformat()}}))
        (self.directory/'data_commit.json').write_text(json.dumps({
            'status':'committed', 'execution_id':execution_id, 'signal_bar_close_utc':bar}))
        return slot

    def test_failed_telegram_does_not_repeat_committed_scan_even_after_exhaustion(self):
        slot = self.publish_commit()
        (self.directory/'scheduler_runs.json').write_text(json.dumps({slot.isoformat():{
            'status':'failed', 'attempts':3}}))
        operation = Mock()
        self.assertEqual(recover_latest(self.directory,self.now,operation),'already_complete')
        operation.assert_not_called()
        row=json.loads((self.directory/'scheduler_runs.json').read_text())[slot.isoformat()]
        self.assertEqual(row['completion_scope'],'data_committed')

    def test_status_cannot_claim_a_different_or_uncommitted_live_run(self):
        slot=self.publish_commit()
        self.assertTrue(committed_scan_for_slot(self.directory,slot))
        commit=json.loads((self.directory/'data_commit.json').read_text())
        for patch_values in ({'execution_id':'other'}, {'status':'publishing'},
                             {'signal_bar_close_utc':self.now.isoformat()}):
            (self.directory/'data_commit.json').write_text(json.dumps(dict(commit,**patch_values)))
            self.assertFalse(committed_scan_for_slot(self.directory,slot))

    def test_committed_delivery_failure_exit_is_not_a_scan_failure(self):
        with patch.object(scheduler,'committed_scan_for_slot',side_effect=[False,True]), \
             patch.object(scheduler,'run_process_tree',return_value=SimpleNamespace(returncode=1)) as run:
            scheduler.execute_pipeline(latest_slot(self.now))
        self.assertEqual(run.call_count,1)

    def test_commit_recovered_before_spawning_another_scan(self):
        with patch.object(scheduler,'committed_scan_for_slot',return_value=True), \
             patch.object(scheduler,'run_process_tree') as run:
            scheduler.execute_pipeline(latest_slot(self.now))
        run.assert_not_called()

    def test_network_failure_alert_survives_retry_and_is_deduplicated(self):
        queue_alert(self.directory, 'failure:1', '測試失敗通知')
        sender = Mock(side_effect=[OSError('offline'), {'message_id':123}])
        flush_alerts(self.directory, self.now, sender)
        flush_alerts(self.directory, self.now + timedelta(seconds=60), sender)
        self.assertEqual(sender.call_count, 1)
        flush_alerts(self.directory, self.now + timedelta(minutes=5), sender)
        queue_alert(self.directory, 'failure:1', 'duplicate')
        flush_alerts(self.directory, self.now + timedelta(minutes=10), sender)
        self.assertEqual(sender.call_count, 2)
        self.assertEqual(json.loads((self.directory/'scheduler_alerts.json').read_text())['failure:1']['message_id'], 123)

    def test_failure_then_recovery_is_audited(self):
        with patch('scheduler_recovery.logging.exception'):
            recover_latest(self.directory, self.now, Mock(side_effect=RuntimeError()))
        self.assertEqual(recover_latest(self.directory, self.now + timedelta(minutes=5), Mock()), 'success')
        alerts = json.loads((self.directory/'scheduler_alerts.json').read_text())
        self.assertTrue(any(k.startswith('failed:') for k in alerts))
        self.assertFalse(any(k.startswith('recovered:') for k in alerts))
        record = json.loads((self.directory/'scheduler_runs.json').read_text())[latest_slot(self.now).isoformat()]
        self.assertEqual(record['completion_scope'], 'data_committed')
