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
