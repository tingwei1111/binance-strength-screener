from datetime import timedelta
from decimal import Decimal
import json
import unittest
from unittest.mock import patch

from execution_service import stamp
from testnet_fill_notifications import deliver_once
from tests import test_execution_service as executor


class TestFillNotificationFlow(unittest.TestCase):
    def test_stop_failure_is_announced_even_when_service_has_already_flattened(self):
        fixture = executor.TestExecutionService()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.start_demo_session()
        fixture.exchange.algo_reject = True
        with patch('testnet_fill_notifications.TelegramClient') as client, \
                patch('testnet_fill_notifications.read_config', return_value={
                    'bot_token': 'fixture', 'chat_id': 'fixture'}), \
                patch('execution_ledger._now', side_effect=lambda: stamp(fixture.now)):
            send = client.return_value.send_html
            send.side_effect = [{'message_id': i} for i in range(1, 9)]
            fixture.service.process(fixture.signal)
            report = fixture.service.report()
            self.assertTrue(report['halted'])
            self.assertEqual(fixture.exchange.position, 0)
            self.assertEqual(deliver_once(fixture.directory)['sent_count'], 3)
            alerts, entry, close = [call.args[1] for call in send.call_args_list]
            self.assertIn('停損', alerts)
            self.assertIn('緊急', alerts)
            self.assertNotIn(fixture.signal['signal_id'], alerts)
            self.assertIn('進場', entry)
            self.assertIn('平倉', close)
            fixture.reopen()
            fixture.service.report()
            self.assertEqual(deliver_once(fixture.directory)['sent_count'], 0)

    def test_worker_notifies_once_per_fill_and_reconciles_the_balance(self):
        fixture = executor.TestExecutionService()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.start_demo_session()
        config = fixture.directory / 'destination.json'
        config.write_text(json.dumps({'bot_token': 'fixture', 'chat_id': 'fixture'}))

        with patch('testnet_fill_notifications.TelegramClient') as client, \
                patch('execution_ledger._now', side_effect=lambda: stamp(fixture.now)):
            send = client.return_value.send_html
            send.side_effect = [{'message_id': 301}, {'message_id': 302}]
            fixture.service.report()
            self.assertEqual(deliver_once(fixture.directory, config)['sent_count'], 0)
            fixture.exchange.entry_price = Decimal('100.02')
            self.assertEqual(fixture.service.process(fixture.signal), 'OPEN')
            fixture.service.report()
            self.assertEqual(deliver_once(fixture.directory, config)['sent_count'], 1)
            self.assertIn('進場', send.call_args.args[1])
            self.assertEqual(deliver_once(fixture.directory, config)['sent_count'], 0)

            fixture.now += timedelta(minutes=10)
            fixture.exchange.trigger_protection('t', '101')
            fixture.service.reconcile()
            report = fixture.service.report()
            self.assertEqual(deliver_once(fixture.directory, config)['sent_count'], 1)
            close = send.call_args.args[1]
            net = Decimal(report['session_pnl']['settled_net_pnl_usdt'])
            self.assertGreater(net, 0)
            for value in ('平倉', format(net.normalize(), 'f'), format((100 + net).normalize(), 'f')):
                self.assertIn(value, close)
            self.assertEqual(deliver_once(fixture.directory, config)['pending_count'], 0)
            self.assertEqual(send.call_count, 2)
