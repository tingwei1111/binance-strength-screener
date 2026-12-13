import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import testnet_fill_notifications as worker
from pipeline_utils import exclusive_lock


class TestnetFillDeliveryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.status = self.directory / "status.json"
        self.status.write_text(json.dumps({"as_of": "2026-12-12T02:03:00Z"}))
        self.receipts = self.directory / worker.RECEIPTS
        self.health = self.directory / worker.HEALTH
        self.events = self.enterContext(patch.object(worker, "build_fill_events"))
        self.events.return_value = [{"event_id": "e", "kind": "entry"}, {"event_id": "x", "kind": "close"}]
        self.enterContext(patch.object(worker, "format_fill_message", side_effect=lambda event: event["kind"]))
        self.config = self.enterContext(patch.object(
            worker, "read_config", return_value={"chat_id": "private_chat", "bot_token": "secret_token"}))
        client = self.enterContext(patch.object(worker, "TelegramClient"))
        self.send = client.return_value.send_html

    def poll(self):
        return worker.deliver_once(self.directory, self.directory / "config.json")

    def test_empty_snapshot_does_not_contact_telegram(self):
        self.events.return_value = []
        health = self.poll()
        self.assertEqual((health["status"], health["pending_count"], health["sent_count"]), ("ok", 0, 0))
        self.config.assert_not_called()
        self.assertEqual(json.loads(self.receipts.read_text())["delivered"], {})
        self.assertEqual(json.loads(self.health.read_text()), health)

    def test_partial_success_retries_only_unsent_event_in_order(self):
        self.send.side_effect = [{"message_id": 101}, ConnectionError("secret_token"), {"message_id": 102}]
        first = self.poll()
        self.assertEqual((first["status"], first["sent_count"], first["pending_count"]), ("retry_pending", 1, 1))
        self.assertEqual(list(json.loads(self.receipts.read_text())["delivered"]), ["e"])
        self.assertNotIn("secret_token", self.health.read_text())
        self.assertNotIn("private_chat", self.receipts.read_text())
        self.assertEqual(self.poll()["sent_count"], 1)
        self.assertEqual(self.poll()["sent_count"], 0)
        self.assertEqual([call.args[1] for call in self.send.call_args_list], ["entry", "close", "close"])
        receipts = json.loads(self.receipts.read_text())["delivered"]
        self.assertEqual([receipts[k]["message_id"] for k in ("e", "x")], [101, 102])

    def test_unconfirmed_send_never_checkpoints_or_skips_past_it(self):
        self.send.side_effect = [{}, {"message_id": 11}, {"message_id": 12}]
        self.assertEqual(self.poll()["error_stage"], "telegram_send")
        self.assertEqual(json.loads(self.receipts.read_text())["delivered"], {})
        self.assertEqual(self.poll()["sent_count"], 2)
        self.assertEqual([call.args[1] for call in self.send.call_args_list], ["entry", "entry", "close"])

    def test_corrupt_receipts_are_not_reset(self):
        original = '{"schema_version": 1, "delivered": {"e": {}}}'
        self.receipts.write_text(original)
        self.assertEqual(self.poll()["error_stage"], "receipts")
        self.config.assert_not_called()
        self.assertEqual(self.receipts.read_text(), original)

    def test_missing_snapshot_or_failed_config_preserves_receipts(self):
        self.config.side_effect = ValueError("secret_token")
        self.assertEqual(self.poll()["error_stage"], "telegram_config")
        self.status.unlink()
        self.assertEqual(self.poll()["error_stage"], "source")
        self.assertEqual(json.loads(self.receipts.read_text())["delivered"], {})
        self.send.assert_not_called()

    def test_overlapping_runs_never_send(self):
        with exclusive_lock(self.directory / ".fill_notifications.lock"):
            self.assertEqual(self.poll()["status"], "busy")
        self.send.assert_not_called()
        self.assertFalse(self.receipts.exists())


class TestnetSafetyDeliveryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.status = self.directory / 'status.json'
        self.receipts = self.directory / worker.RECEIPTS
        self.health = self.directory / worker.HEALTH
        self.enterContext(patch.object(worker, 'read_config', return_value={
            'bot_token': 'private-token', 'chat_id': 'private-chat'}))
        client = self.enterContext(patch.object(worker, 'TelegramClient'))
        self.send = client.return_value.send_html
        self.send.side_effect = [{'message_id': i} for i in range(1, 20)]
        self.row = dict(mode='testnet', signal_id='private-id', status='OPEN',
                        signal={'symbol': 'BTCUSDT'}, quantity='1', stop_confirmed=False)
        self.snapshot = dict(mode='testnet', state='ok', config={'mode': 'testnet'},
                             as_of='2026-12-12T02:03:00Z', halted=False,
                             ledger=dict(mode='testnet', entries=[self.row], events=[], orders=[]))

    def poll(self):
        self.status.write_text(json.dumps(self.snapshot))
        return worker.deliver_once(self.directory)

    def alert(self, reason):
        self.snapshot['ledger']['events'].append(dict(
            event_type='PROTECTION_ALERT', mode='testnet', signal_id=self.row['signal_id'],
            created_at=self.snapshot['as_of'], details={'reason': reason}))

    def test_missing_stop_precedes_entry_and_is_not_repeated_per_poll(self):
        with patch.object(worker, 'build_fill_events', return_value=[dict(kind='entry', event_id='e')]), \
                patch.object(worker, 'format_fill_message', return_value='ordinary fill'):
            self.assertEqual(self.poll()['sent_count'], 2)
            self.snapshot['as_of'] = '2026-12-12T02:03:05Z'
            self.alert('STOP_UNCONFIRMED')
            self.assertEqual(self.poll()['sent_count'], 0)
        emergency, ordinary = [call.args[1] for call in self.send.call_args_list]
        for text in ('緊急', 'BTCUSDT', '停損', '2026-12-12 10:03:00'):
            self.assertIn(text, emergency)
        self.assertNotIn('private-id', emergency)
        self.assertEqual(ordinary, 'ordinary fill')

    def test_confirmed_stop_during_partial_entry_and_successful_retry_do_not_alarm(self):
        self.row.update(stop_confirmed=True, protection_confirmed=False, entry_cancel_pending=True)
        self.snapshot['ledger']['events'].append(dict(
            event_type='PROTECTION_LOOKUP_RETRY', mode='testnet', signal_id='private-id',
            created_at=self.snapshot['as_of'], details={'code': -2013}))
        self.assertEqual(self.poll()['sent_count'], 0)
        self.row.update(status='CLOSE_UNKNOWN', position_confirmed_zero=True, stop_confirmed=False)
        self.assertEqual(self.poll()['sent_count'], 0)
        self.send.assert_not_called()

    def test_transient_alert_remains_visible_after_close_and_new_reason_is_distinct(self):
        self.row.update(status='CLOSED', position_confirmed_zero=True)
        self.alert('POSITION_UNCONFIRMED')
        self.alert('POSITION_UNCONFIRMED')
        self.assertEqual(self.poll()['sent_count'], 1)
        self.alert('CLOSE_PROOF_PENDING')
        self.assertEqual(self.poll()['sent_count'], 1)
        self.assertEqual(self.poll()['sent_count'], 0)
        messages = [call.args[1] for call in self.send.call_args_list]
        self.assertIn('持倉', messages[0])
        self.assertIn('平倉', messages[1])

    def test_api_incident_persisted_before_send_retried_once_even_after_recovery(self):
        self.row.update(stop_confirmed=True)
        self.snapshot.update(api_error_since=self.snapshot['as_of'], reason='private-error')
        self.send.side_effect = [TimeoutError('private-token'), {'message_id': 21}, {'message_id': 22}]
        health = self.poll()
        self.assertEqual((health['status'], health['pending_count']), ('retry_pending', 1))
        self.assertEqual(len(json.loads(self.receipts.read_text())['pending_safety']), 1)
        self.snapshot.update(api_error_since=None, as_of='2026-12-12T02:03:45Z')
        self.assertEqual(self.poll()['sent_count'], 1)
        self.assertEqual(self.poll()['sent_count'], 0)
        self.assertFalse(json.loads(self.receipts.read_text()).get('pending_safety'))
        self.snapshot.update(api_error_since=self.snapshot['as_of'])
        self.assertEqual(self.poll()['sent_count'], 1)
        self.assertEqual(self.poll()['sent_count'], 0)
        messages = [call.args[1] for call in self.send.call_args_list]
        self.assertEqual(messages[0], messages[1])
        self.assertIn('API', messages[0])
        self.assertNotIn('private-', self.health.read_text() + self.receipts.read_text() + str(messages))

    def test_halt_is_one_alert_per_incident_and_non_demo_modes_are_ignored(self):
        self.snapshot['ledger']['entries'] = []
        self.snapshot.update(halted=True, halt_at=self.snapshot['as_of'])
        for mode in ('mainnet', 'paper'):
            self.snapshot.update(mode=mode)
            self.assertEqual(self.poll()['sent_count'], 0)
        self.snapshot.update(mode='testnet')
        self.assertEqual(self.poll()['sent_count'], 1)
        self.assertIn('暫停', self.send.call_args.args[1])
        self.assertEqual(self.poll()['sent_count'], 0)
        self.snapshot.update(halt_at='2026-12-12T02:05:00Z', as_of='2026-12-12T02:05:00Z')
        self.assertEqual(self.poll()['sent_count'], 1)

    def test_combined_incident_is_one_message_with_per_cause_receipts(self):
        when = self.snapshot['as_of']
        self.snapshot.update(api_error_since=when, halted=True, halt_at=when)
        self.alert('STOP_UNCONFIRMED')
        result = self.poll()
        self.assertEqual((result['sent_count'], result['pending_safety_count']), (1, 0))
        message = self.send.call_args.args[1]
        for text in ('停損', '暫停', 'API'):
            self.assertIn(text, message)
        self.assertEqual(len(json.loads(self.receipts.read_text())['delivered']), 3)
        self.snapshot.update(api_error_since=None)
        self.assertEqual(self.poll()['sent_count'], 0)

    def test_alert_survives_sender_failure_then_source_restart(self):
        self.send.side_effect = [ConnectionError('private-error'), {'message_id': 77}]
        self.assertEqual(self.poll()['status'], 'retry_pending')
        self.status.unlink()
        health = worker.deliver_once(self.directory)
        self.assertEqual(health['sent_count'], 1)
        self.assertEqual(health['error_stage'], 'source')
        self.assertEqual(self.poll()['sent_count'], 0)

    def test_unknown_reason_never_discloses_data_and_bad_fills_do_not_block_alarm(self):
        self.row.update(status='CLOSED', signal={'symbol': '<private-symbol>'})
        self.alert('https://private-host?key=private-key')
        with patch.object(worker, 'build_fill_events', side_effect=ValueError('private-data')):
            health = self.poll()
        self.assertEqual(health['status'], 'retry_pending')
        self.assertEqual(health['sent_count'], 1)
        self.assertNotIn('private-', self.send.call_args.args[1] + self.receipts.read_text() + self.health.read_text())
        self.assertEqual(self.poll()['sent_count'], 0)
