"""Frozen multipart delivery recovery without network or live credentials."""
import copy
import json
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import early_warning as warning
from tests import test_early_warning as fixtures


class EarlyWarningDeliveryRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.fixture = fixtures.EarlyWarningTests()
        self.fixture.setUp()
        self.now = self.fixture.prepared
        row = warning.check_activation(self.fixture.plan, fixtures.bars(self.now, warning.FIVE, 25), self.now)
        self.payload = dict(version=warning.VERSION, generated_utc=self.now.isoformat(),
                            status='complete', candidates=[dict(row, symbol=f'TEST{i}USDT', plan_id=f'plan{i}') for i in range(30)])
        self.sent = []
        self.calls = 0
        self.fail_call = 2
        clock = patch.object(warning, 'utc_now', side_effect=lambda: self.now)
        config = patch('telegram_delivery.read_config', return_value={'bot_token': 'synthetic', 'chat_id': 'synthetic'})
        client = patch('telegram_delivery.TelegramClient')
        clock.start(); config.start()
        self.client = client.start()
        self.client.return_value.send_html.side_effect = self.send
        self.addCleanup(clock.stop); self.addCleanup(config.stop); self.addCleanup(client.stop)

    def send(self, chat_id, message):
        self.calls += 1
        if self.calls == self.fail_call:
            raise RuntimeError('synthetic delivery failure')
        self.sent.append(message)
        return {'message_id': self.calls}

    def journal(self):
        return json.loads((self.root/'early_warning_delivery_journal.json').read_text())

    def fail_second_part(self):
        with self.assertRaises(RuntimeError):
            warning.notify_activations(self.root, self.payload)
        self.assertEqual(len(self.sent), 1)
        self.assertFalse((self.root/'early_warning_notifications.json').exists())
        delivery = next(iter(self.journal()['deliveries'].values()))
        self.assertEqual(delivery['status'], 'pending')
        self.assertEqual(len(delivery['parts']), 1)
        return copy.deepcopy(delivery)

    def test_restart_resumes_missing_parts_without_resending_prefix(self):
        frozen = self.fail_second_part()
        warning.notify_activations(self.root, self.payload)
        self.assertEqual(self.sent, frozen['messages'])
        self.assertEqual(self.sent.count(frozen['messages'][0]), 1)
        sent_keys = json.loads((self.root/'early_warning_notifications.json').read_text())
        self.assertEqual(set(sent_keys), set(frozen['keys']))
        delivery = next(iter(self.journal()['deliveries'].values()))
        self.assertEqual(delivery['status'], 'success')
        self.assertEqual(len(delivery['parts']), len(frozen['messages']))
        self.assertNotIn('messages', delivery)
        warning.notify_activations(self.root, self.payload)
        self.assertEqual(self.sent, frozen['messages'])

    def test_changed_rendering_and_growing_batch_preserve_original_parts(self):
        frozen = self.fail_second_part()
        self.now += timedelta(seconds=60)
        self.payload['generated_utc'] = self.now.isoformat()
        extra = dict(self.payload['candidates'][0], plan_id='new-plan', symbol='NEWUSDT')
        self.payload['candidates'].append(extra)
        with patch.object(warning, 'messages', return_value=['new snapshot only']) as renderer:
            warning.notify_activations(self.root, self.payload)
        self.assertEqual(self.sent[:len(frozen['messages'])], frozen['messages'])
        self.assertEqual(self.sent[-1], 'new snapshot only')
        self.assertEqual(renderer.call_count, 1)
        self.assertEqual(renderer.call_args.kwargs['selected_plan_ids'], {'new-plan'})

    def test_fresh_pending_delivery_resumes_even_if_new_scan_has_no_candidates(self):
        frozen = self.fail_second_part()
        empty = dict(self.payload, candidates=[])
        warning.notify_activations(self.root, empty)
        self.assertEqual(self.sent, frozen['messages'])

    def test_expired_partial_delivery_does_not_send_stale_parts_or_claim_success(self):
        self.fail_second_part()
        self.now += timedelta(seconds=301)
        warning.notify_activations(self.root, dict(self.payload, candidates=[]))
        self.assertEqual(len(self.sent), 1)
        delivery = next(iter(self.journal()['deliveries'].values()))
        self.assertEqual(delivery['status'], 'expired')
        self.assertFalse((self.root/'early_warning_notifications.json').exists())

    def test_bar_freshness_expires_before_render_timestamp_window(self):
        self.fail_second_part()
        # Source bar closed at 11:59:59.999; generated at 12:00:40. The source
        # freshness boundary must win even though generated+300s is later.
        self.now += timedelta(seconds=270)
        self.assertLess(self.now, self.fixture.prepared + timedelta(seconds=300))
        warning.retry_notifications(self.root)
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(next(iter(self.journal()['deliveries'].values()))['status'], 'expired')

    def test_minute_notification_only_cli_resumes_before_next_scan(self):
        frozen = self.fail_second_part()
        self.now += timedelta(seconds=60)
        with patch('sys.argv', ['early_warning.py', '--directory', str(self.root), '--retry-notifications']), \
             patch.object(warning, 'scan', side_effect=AssertionError('market scan forbidden')), \
             patch.object(warning, 'publish', side_effect=AssertionError('publication forbidden')):
            self.assertEqual(warning.main(), 0)
        self.assertEqual(self.sent, frozen['messages'])

    def test_dispatch_budget_leaves_pending_receipts_for_next_minute(self):
        frozen = self.fail_second_part()
        with patch.object(warning.time, 'monotonic', side_effect=[0, 11, 11]):
            warning.retry_notifications(self.root)
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(next(iter(self.journal()['deliveries'].values()))['status'], 'pending')
        warning.retry_notifications(self.root)
        self.assertEqual(self.sent, frozen['messages'])

    def test_receipts_recover_crash_before_plan_keys_are_committed(self):
        self.fail_call = -1
        real_write = warning.atomic_write_json
        def interrupted(path, value):
            if path.name == 'early_warning_notifications.json':
                raise OSError('synthetic interruption after receipt')
            return real_write(path, value)
        with patch.object(warning, 'atomic_write_json', side_effect=interrupted):
            with self.assertRaises(OSError):
                warning.notify_activations(self.root, self.payload)
        previous_sends = list(self.sent)
        warning.notify_activations(self.root, self.payload)
        self.assertEqual(self.sent, previous_sends)
        self.assertTrue((self.root/'early_warning_notifications.json').exists())

    def test_corrupt_delivery_journal_fails_closed(self):
        path = self.root/'early_warning_delivery_journal.json'
        path.write_text('{invalid')
        with self.assertRaises(ValueError):
            warning.notify_activations(self.root, self.payload)
        self.assertEqual(self.sent, [])
        self.assertEqual(path.read_text(), '{invalid')


if __name__ == '__main__':
    unittest.main()
