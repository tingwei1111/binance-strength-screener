import copy
import json
import sqlite3
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import early_warning as ew
from tests import test_early_warning as fixtures


class EarlyGuidanceTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.EarlyWarningTests()
        self.fixture.setUp()
        self.plan = self.fixture.plan
        self.now = self.fixture.now
        self.raw = copy.deepcopy(self.fixture.raw_five)

    def guidance(self, raw=None):
        return ew.check_activation(self.plan, raw or self.raw, self.now)

    def test_large_extension_is_explicit_without_changing_activation(self):
        self.raw[-1][2] = self.raw[-1][4] = 110
        r = self.guidance()
        self.assertEqual(r['status'], 'watching')
        self.assertEqual(r['guidance']['state'], 'extended')
        self.assertFalse(r['execution_ready'])

    def test_retest_needs_prior_complete_post_preparation_breakout(self):
        box = self.plan['box_top']
        self.raw[-1][1:5] = [box, box+.1, box-.05, box+.03]
        self.assertFalse(self.guidance()['guidance']['retest_held'])
        self.raw[-2][1:5] = [box, box+.2, box-.01, box+.15]
        r = self.guidance()
        self.assertEqual(r['guidance']['state'], 'retest_held')
        self.assertFalse(r['execution_ready'])
        future = copy.deepcopy(self.raw[-1]); future[0] += ew.FIVE; future[6] += ew.FIVE
        future[1:5] = [100, 1000, 1, 999]
        self.assertEqual(self.guidance(self.raw+[future]), r)
        self.plan['prepared_at_utc'] = (self.now-timedelta(minutes=6)).isoformat()
        self.assertFalse(self.guidance()['guidance']['retest_held'])

    def test_stale_and_invalidated_rows_hide_actionable_location(self):
        payload = self.fixture.payload()
        result = ew.screening(payload, self.now+timedelta(minutes=6))
        self.assertIsNone(result['candidates'][0]['guidance'])
        self.raw[-2][3] = self.plan['structure_floor']
        self.assertIsNone(self.guidance()['guidance'])

    def test_selected_notification_keeps_global_counts(self):
        payload = self.fixture.payload()
        payload['candidates'] += [dict(self.fixture.row, symbol='WAITUSDT', plan_id='waiting', status='watching')]
        text = '\n'.join(ew.messages(payload, self.now, selected_plan_ids={self.plan['plan_id']}))
        self.assertIn('1H 蓄勢 1', text)
        self.assertIn('5m 啟動預警 1', text)
        self.assertIn('TESTUSDT', text)
        self.assertNotIn('WAITUSDT', text)

    def test_new_preparation_sends_before_activation_once_and_rejects_old(self):
        now = self.fixture.prepared
        row = ew.check_activation(self.plan, fixtures.bars(now, ew.FIVE, 25), now)
        payload = dict(version=ew.VERSION, generated_utc=now.isoformat(), status='complete', candidates=[row])
        with tempfile.TemporaryDirectory() as tmp, patch.object(ew, 'utc_now', return_value=now), \
             patch('telegram_delivery.read_config', return_value={'bot_token':'test','chat_id':'test'}), \
             patch('telegram_delivery.TelegramClient') as client:
            directory = Path(tmp)
            ew.notify_activations(directory, payload)
            ew.notify_activations(directory, payload)
            client.return_value.send_html.assert_called_once()
            self.assertIn('新增 1H 蓄勢', client.return_value.send_html.call_args.args[1])
            payload['candidates'][0]['plan_id'] = 'old-plan'
            payload['candidates'][0]['prepared_at_utc'] = (now-timedelta(minutes=6)).isoformat()
            ew.notify_activations(directory, payload)
            client.return_value.send_html.assert_called_once()

    def test_failed_delivery_not_marked_sent(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(ew, 'utc_now', return_value=self.now), \
             patch('telegram_delivery.read_config', return_value={'bot_token':'test','chat_id':'test'}), \
             patch('telegram_delivery.TelegramClient') as client:
            client.return_value.send_html.side_effect = RuntimeError('network failure')
            with self.assertRaises(RuntimeError): ew.notify_activations(Path(tmp), self.fixture.payload())
            self.assertFalse((Path(tmp)/'early_warning_notifications.json').exists())

    def test_activation_and_retest_on_same_bar_not_sent_twice(self):
        payload = self.fixture.payload()
        payload['candidates'][0]['guidance']['state'] = 'retest_held'
        with tempfile.TemporaryDirectory() as tmp, patch.object(ew, 'utc_now', return_value=self.now), \
             patch('telegram_delivery.read_config', return_value={'bot_token':'test','chat_id':'test'}), \
             patch('telegram_delivery.TelegramClient') as client:
            ew.notify_activations(Path(tmp), payload)
            ew.notify_activations(Path(tmp), payload)
            client.return_value.send_html.assert_called_once()

    def test_location_history_deduplicates_without_altering_v1_events(self):
        with tempfile.TemporaryDirectory() as tmp:
            for _ in range(2): ew.record_guidance(Path(tmp), self.guidance(), self.raw)
            with sqlite3.connect(Path(tmp)/'early_warning.sqlite3') as db:
                self.assertEqual(db.execute('SELECT count(*) FROM guidance_observations').fetchone()[0], 1)
                row = json.loads(db.execute('SELECT payload FROM guidance_observations').fetchone()[0])
                self.assertEqual(row['guidance_version'], ew.GUIDANCE_VERSION)
                self.assertNotIn('bars_1h', row)

    def test_formal_source_missing_never_implies_valid_plan(self):
        text = '\n'.join(ew.messages(self.fixture.payload(), self.now,
                                     formal_report={'source_matches':False, 'candidates':[]}))
        self.assertIn('4H 來源待核對', text)
        text = '\n'.join(ew.messages(self.fixture.payload(), self.now,
                                     formal_report={'source_matches':True, 'candidates':[]}))
        self.assertIn('無 4H 正式計畫', text)


if __name__ == '__main__': unittest.main()
