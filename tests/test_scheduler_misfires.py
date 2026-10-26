"""Sleep delays and simultaneous scheduler alerts must remain recoverable."""
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import scheduler
from pipeline_utils import exclusive_lock
from scheduler_recovery import queue_alert, flush_alerts


class MisfireTests(unittest.TestCase):
    def test_late_label_refresh_executes_instead_of_being_discarded(self):
        from apscheduler.executors.base import run_job
        from apscheduler.events import EVENT_JOB_EXECUTED
        callback = Mock()
        job = SimpleNamespace(id='waiting-labels-hourly', func=callback, args=(), kwargs={},
                              **scheduler.WAITING_LABEL_JOB_OPTIONS)
        scheduled = datetime.now(timezone.utc) - timedelta(hours=8)
        events = run_job(job, 'default', [scheduled], 'test.scheduler')
        callback.assert_called_once_with()
        self.assertEqual(events[0].code, EVENT_JOB_EXECUTED)
        self.assertTrue(job.coalesce)
        self.assertEqual(job.max_instances, 1)

    def test_alert_distinguishes_schedule_discovery_and_impact(self):
        tz = ZoneInfo('Asia/Taipei')
        event = SimpleNamespace(job_id='waiting-labels-hourly',
                                scheduled_run_time=datetime(2026, 9, 10, 4, 7, 5, tzinfo=tz))
        message = scheduler.job_problem_message(event, datetime(2026, 9, 10, 4, 18, 32, tzinfo=tz), failed=False)
        for expected in ('原定：09/10 04:07:05', '發現：09/10 04:18:32', '11.4 分鐘', '研究結果標籤', '不產生進場確認'):
            self.assertIn(expected, message)
        self.assertNotIn('4H 報告由補跑', message)

    def test_busy_alert_lock_spools_and_deduplicates_after_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with exclusive_lock(directory / '.scheduler_alerts.lock'):
                queue_alert(directory, 'job:a', 'first')
                queue_alert(directory, 'job:a', 'first')
                queue_alert(directory, 'job:b', 'second')
            self.assertEqual(len(list((directory/'scheduler_alert_spool').glob('*.json'))), 3)
            sender = Mock(return_value={'message_id': 1})
            now = datetime.now(timezone.utc)
            for _ in range(3):
                flush_alerts(directory, now, sender)
            self.assertEqual(sender.call_count, 2)
            self.assertFalse(list((directory/'scheduler_alert_spool').glob('*.json')))
            state = json.loads((directory/'scheduler_alerts.json').read_text())
            self.assertTrue(all(item['sent_at'] for item in state.values()))

    def test_alert_arriving_during_network_send_is_not_lost(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            queue_alert(directory, 'job:a', 'first')
            def send(message):
                if message == 'first':
                    queue_alert(directory, 'job:b', 'second')
                return {'message_id': 1}
            sender = Mock(side_effect=send)
            now = datetime.now(timezone.utc)
            flush_alerts(directory, now, sender)
            flush_alerts(directory, now, sender)
            self.assertEqual([call.args[0] for call in sender.call_args_list], ['first', 'second'])
