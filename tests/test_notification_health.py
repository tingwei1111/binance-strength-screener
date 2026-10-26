import json
import tempfile
import unittest
from pathlib import Path
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from notification_health import report_health, update_notification_health
from scheduler_recovery import latest_slot
from scheduler import pipeline_retry_error, request_environment
from pipeline_utils import exclusive_lock


class NotificationHealthTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)
        self.now = datetime(2026, 9, 23, 17, 6, tzinfo=ZoneInfo('Asia/Taipei'))

    def put(self, name, value):
        p = self.directory / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(value))

    def source(self, *, current=True, delivery='success'):
        slot = latest_slot(self.now)
        if not current:
            slot -= timedelta(hours=4)
        close = slot.replace(second=0) - timedelta(milliseconds=1)
        self.put('data_commit.json', {'status': 'committed', 'execution_id': 'run-1',
                                     'signal_bar_close_utc': close.isoformat()})
        self.put('binance_universe.json', {'metadata': {'execution_id': 'run-1',
                                                      'snapshot_utc': slot.isoformat()}})
        self.put('pipeline_postprocess/run-1/telegram.json', {'status': delivery})

    def test_process_success_does_not_hide_stale_source(self):
        self.source(current=False)
        self.put('scheduler_runs.json', {latest_slot(self.now).isoformat(): {'status': 'success'}})
        result = report_health(self.directory, self.now)
        self.assertEqual(result['status'], 'data_stale')
        self.assertFalse(result['data_fresh'])

    def test_recovery_requires_new_data_and_delivery_and_is_deduplicated(self):
        self.source(current=False)
        update_notification_health(self.directory, self.now)
        self.source(delivery='retry_pending')
        self.assertEqual(update_notification_health(self.directory, self.now)['status'], 'delivery_pending')
        alerts = json.loads((self.directory / 'scheduler_alerts.json').read_text())
        self.assertFalse(any('delivered:' in key for key in alerts))
        self.source()
        update_notification_health(self.directory, self.now)
        update_notification_health(self.directory, self.now + timedelta(seconds=30))
        alerts = json.loads((self.directory / 'scheduler_alerts.json').read_text())
        self.assertEqual(sum('delivered:' in key for key in alerts), 1)
        self.assertEqual(sum('stale:' in key for key in alerts), 1)

    def test_initial_healthy_is_quiet_and_next_slot_has_grace(self):
        self.source()
        update_notification_health(self.directory, self.now)
        self.assertFalse((self.directory / 'scheduler_alerts.json').exists())
        later = self.now.replace(hour=20, minute=0, second=30)
        self.assertEqual(report_health(self.directory, later)['status'], 'pending')

    def test_lineage_mismatch_cannot_claim_healthy(self):
        self.source()
        self.put('binance_universe.json', {'metadata': {'execution_id': 'other',
                                  'snapshot_utc': self.now.isoformat()}})
        self.assertEqual(report_health(self.directory, self.now)['status'], 'data_stale')

    def test_retry_error_requires_this_invocation_and_valid_kind(self):
        state = {'execution_id': 'fresh', 'status': 'failed',
                 'data_commit_status': 'not_committed', 'started_utc': self.now.isoformat(),
                 'retry_error': {'kind': 'binance_rate_limit', 'host': 'fapi.binance.com',
                                 'http_status': 418, 'retry_at': self.now.timestamp()+3600}}
        self.put('daily_pipeline_status.json', state)
        self.assertIsNotNone(pipeline_retry_error(self.directory, 'fresh', self.now.timestamp()))
        self.assertIsNone(pipeline_retry_error(self.directory, 'old', self.now.timestamp()))
        self.assertIsNone(pipeline_retry_error(self.directory, 'fresh', self.now.timestamp()+10))
        for error in ({'kind': 'other'}, {'retry_at': float('nan')}, {'http_status': 200}):
            changed = dict(state, retry_error=dict(state['retry_error'], **error))
            self.put('daily_pipeline_status.json', changed)
            self.assertIsNone(pipeline_retry_error(self.directory, 'fresh', self.now.timestamp()))

    def test_priority_is_per_child_environment(self):
        import os
        before = os.environ.get('BINANCE_REQUEST_PRIORITY')
        self.assertEqual(request_environment('research', 'nav')['BINANCE_REQUEST_PRIORITY'], 'research')
        self.assertEqual(os.environ.get('BINANCE_REQUEST_PRIORITY'), before)

    def test_publication_busy_does_not_emit_false_stale_alert(self):
        self.source(current=False)
        with exclusive_lock(self.directory / '.daily_pipeline.lock'):
            result = update_notification_health(self.directory, self.now)
        self.assertTrue(result['assessment_deferred'])
        self.assertFalse((self.directory / 'scheduler_alerts.json').exists())

    def test_invalid_status_cannot_become_request_deferral(self):
        for payload in ('{broken', '[]', '{"retry_error": []}'):
            (self.directory / 'daily_pipeline_status.json').write_text(payload)
            self.assertIsNone(pipeline_retry_error(self.directory, 'fresh', self.now.timestamp()))


if __name__ == '__main__':
    unittest.main()
