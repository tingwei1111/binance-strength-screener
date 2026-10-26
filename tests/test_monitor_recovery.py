import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from datetime import datetime, timedelta, timezone

from monitor_recovery import run_latest, coverage_summary
from pipeline_utils import exclusive_lock
from scheduler import LATEST_MONITOR_JOB_OPTIONS


class MonitorRecoveryTests(unittest.TestCase):
    def test_coverage_deduplicates_and_excludes_current_grace_and_future(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            rows=[{'checked_slot':s,'completed_epoch':s+d}
                  for s,d in [(900,30),(900,40),(2700,50),(3600,20),(4500,20)]]
            (root/'test_coverage.jsonl').write_text('\n'.join(json.dumps(r) for r in rows))
            result=coverage_summary(root,'test',900,now=3650)
            self.assertEqual(result['expected_slots'],3)
            self.assertEqual(result['successful_slots'],2)
            self.assertEqual(result['missing_slots'],1)
            self.assertAlmostEqual(result['coverage_ratio'],2/3)
            self.assertEqual(result['completion_lag_p50_seconds'],30)

    def test_missing_coverage_is_unknown_and_bad_lines_are_counted(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            self.assertIsNone(coverage_summary(root,'test',900,now=9000)['coverage_ratio'])
            (root/'test_coverage.jsonl').write_text('{bad\n{}\n')
            result=coverage_summary(root,'test',900,now=9000)
            self.assertEqual(result['invalid_records'],2)
            self.assertIsNone(result['missing_slots'])

    def test_completed_callback_exposes_latency_without_backdating(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            run_latest(root,'test',900,Mock(),clock=Mock(side_effect=[9030,9110,9110]))
            state=json.loads((root/'test_health.json').read_text())
            self.assertEqual(state['last_started_lag_seconds'],30)
            self.assertEqual(state['last_completed_lag_seconds'],110)
            self.assertEqual(state['last_callback_duration_seconds'],80)

    def test_wake_runs_once_at_current_time_and_records_missing_slots(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            callback = Mock()
            run_latest(root, 'test', 900, callback, clock=lambda: 9020)
            run_latest(root, 'test', 900, callback, clock=lambda: 14420)
            self.assertEqual(callback.call_count, 2)
            self.assertEqual(run_latest(root, 'test', 900, callback, clock=lambda: 14430), 'current')
            state = json.loads((root/'test_health.json').read_text())
            self.assertEqual(state['last_gap_slots'], 5)
            self.assertEqual(state['last_success_slot'], 14400)

    def test_failed_attempt_retries_after_cooldown_without_claiming_success(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with self.assertRaises(RuntimeError):
                run_latest(root, 'test', 900, Mock(side_effect=RuntimeError('private')), clock=lambda: 9020)
            state = json.loads((root/'test_health.json').read_text())
            self.assertNotIn('last_success_slot', state)
            self.assertNotIn('private', json.dumps(state))
            callback = Mock()
            self.assertEqual(run_latest(root, 'test', 900, callback, clock=lambda: 9050), 'cooldown')
            self.assertEqual(run_latest(root, 'test', 900, callback, clock=lambda: 9080), 'success')

    def test_cross_process_lock_and_long_running_callback_crossing_slot(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); callback=Mock()
            with exclusive_lock(root/'.test_recovery.lock'):
                self.assertEqual(run_latest(root,'test',900,callback,clock=lambda:9020),'busy')
            callback.assert_not_called()
            clock=Mock(side_effect=[9020,10000,10000])
            run_latest(root,'test',900,callback,clock=clock)
            # Completing after the next boundary cannot mark that next bar checked.
            self.assertEqual(run_latest(root,'test',900,callback,clock=lambda:10020),'success')

    def test_scheduler_executes_latest_coalesced_monitor_after_sleep(self):
        from apscheduler.executors.base import run_job
        from apscheduler.events import EVENT_JOB_EXECUTED
        callback=Mock()
        job=SimpleNamespace(id='monitor',func=callback,args=(),kwargs={},**LATEST_MONITOR_JOB_OPTIONS)
        events=run_job(job,'default',[datetime.now(timezone.utc)-timedelta(hours=8)],'test')
        callback.assert_called_once_with()
        self.assertEqual(events[0].code,EVENT_JOB_EXECUTED)
