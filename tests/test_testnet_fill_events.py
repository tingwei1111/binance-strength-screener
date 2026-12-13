"""No network calls. Exercise real execution snapshots against the exchange double."""
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal
import unittest

from execution_service import stamp
from testnet_fill_events import build_fill_events
from tests import test_execution_service as fixtures


class FillEventTests(unittest.TestCase):
    def setUp(self):
        self.demo = fixtures.TestExecutionService()
        self.demo.setUp()
        self.addCleanup(self.demo.doCleanups)
        self.demo.start_demo_session()

    def snapshot(self):
        return self.demo.service.report(persist=False)

    def open(self):
        self.assertEqual(self.demo.service.process(self.demo.signal), 'OPEN')
        return self.snapshot()

    def close(self, price='101'):
        self.demo.now += timedelta(seconds=30)
        self.demo.exchange.trigger_protection('t', price)
        self.demo.service.reconcile()
        self.assertEqual(self.demo.row()['status'], 'CLOSED')
        return self.snapshot()

    def test_no_signal_or_unfilled_ack(self):
        self.assertEqual(build_fill_events(self.snapshot()), [])
        self.demo.exchange.entry_status = 'EXPIRED'
        self.demo.exchange.entry_fill = '0'
        self.assertEqual(self.demo.service.process(self.demo.signal), 'NO_FILL')
        self.assertEqual(build_fill_events(self.snapshot()), [])

    def test_round_trip_is_recoverable_after_both_fills(self):
        self.demo.exchange.entry_price = Decimal('100.02')
        active = build_fill_events(self.open())
        self.assertEqual([e['kind'] for e in active], ['entry'])
        self.assertEqual(Decimal(active[0]['entry_fill_vwap']), Decimal('100.02'))
        self.assertEqual(active[0]['time_basis'], 'receipt')
        settled = self.close()
        after = build_fill_events(settled)
        self.assertEqual(after, build_fill_events(settled))
        self.assertEqual([e['kind'] for e in after], ['entry', 'close'])
        self.assertEqual(after[0]['event_id'], active[0]['event_id'])
        self.assertNotEqual(after[0]['event_id'], after[1]['event_id'])
        self.assertEqual(after[1]['balance_usdt'], settled['session_pnl']['settled_balance_usdt'])
        self.assertEqual(Decimal(after[1]['net_pnl_usdt']),
                         Decimal(after[1]['gross_pnl_usdt']) - Decimal(after[1]['fees_usdt'])
                         + Decimal(after[1]['funding_usdt']))
        self.assertGreater(Decimal(after[1]['entry_slippage_usdt']), 0)

    def test_no_close_until_reconciled_and_attributed(self):
        self.open()
        original = self.close()
        for key, value in [('accounting_complete', False), ('net_pnl_usdt', None), ('position_confirmed_zero', False)]:
            with self.subTest(key=key):
                snapshot = deepcopy(original)
                snapshot['ledger']['entries'][0][key] = value
                self.assertEqual([e['kind'] for e in build_fill_events(snapshot)], ['entry'])
        for key, value in [('orderId', 99999999), ('qty', '100'), ('symbol', 'ETHUSDT')]:
            with self.subTest(fill=key):
                snapshot = deepcopy(original)
                sell = next(f for f in snapshot['ledger']['entries'][0]['fills'] if f['side'] == 'SELL')
                sell[key] = value
                self.assertEqual([e['kind'] for e in build_fill_events(snapshot)], ['entry'])

    def test_real_partial_receipt_survives_sparse_cancel_ack(self):
        self.demo.exchange.entry_status = 'PARTIALLY_FILLED'
        self.demo.exchange.entry_fill = '.1'
        snapshot = self.open()
        initial = build_fill_events(snapshot)
        self.assertEqual(len(initial), 1)
        self.assertTrue(initial[0]['partial_fill'])
        self.assertEqual(Decimal(initial[0]['quantity']), Decimal('.1'))
        order = next(o for o in snapshot['ledger']['orders'] if o['kind'] == 'entry')
        del order['response']['executedQty']
        self.assertEqual(build_fill_events(snapshot), initial)
        snapshot['ledger']['events'] = []
        self.assertEqual(build_fill_events(snapshot), [])

    def test_missing_receipt_price_can_use_same_quantity_of_reconciled_buy_fills(self):
        self.open()
        snapshot = self.close()
        order = next(o for o in snapshot['ledger']['orders'] if o['kind'] == 'entry')
        receipts = [order['response']] + [e['details']['response'] for e in snapshot['ledger']['events']
                                         if e['details'].get('kind') == 'entry' and e['details'].get('response')]
        for response in receipts:
            response.pop('avgPrice', None)
            response.pop('cumQuote', None)
        self.assertEqual(Decimal(build_fill_events(snapshot)[0]['entry_fill_vwap']), 100)

    def test_wrong_account_and_no_attributable_entry_receipt(self):
        original = self.open()
        for mode, source, test_only in [('paper', 'screener', False), ('testnet', 'smoke', False),
                                        ('testnet', 'screener', True)]:
            snapshot = deepcopy(original)
            row = snapshot['ledger']['entries'][0]
            row['mode'] = mode
            row['signal'].update(source=source, test_only=test_only)
            self.assertEqual(build_fill_events(snapshot), [])
        different_session = deepcopy(original)
        different_session['config']['session_started_at'] = '2100-01-01T00:00:00Z'
        self.assertEqual(build_fill_events(different_session), [])
        original['ledger']['events'] = []
        order = next(o for o in original['ledger']['orders'] if o['kind'] == 'entry')
        order['response']['clientOrderId'] = 'other'
        self.assertEqual(build_fill_events(original), [])

    def test_late_backfill_records_balance_after_each_close(self):
        self.open()
        first = build_fill_events(self.close())[1]
        self.demo.now += timedelta(seconds=30)
        self.demo.signal.update(signal_id='later-plan', observed_at=stamp(self.demo.now))
        self.open()
        self.demo.now += timedelta(seconds=15)
        self.demo.exchange.exit_price = Decimal('98.9')
        self.demo.service.close('later-plan', 'max_hold_24h')
        self.demo.service.reconcile()
        snapshot = self.snapshot()
        snapshot['ledger']['entries'].reverse()
        events = build_fill_events(snapshot)
        self.assertEqual([e['kind'] for e in events], ['entry', 'close', 'entry', 'close'])
        self.assertEqual(events[1]['balance_usdt'], first['balance_usdt'])
        self.assertEqual(Decimal(events[3]['balance_usdt']),
                         Decimal(first['balance_usdt']) + Decimal(events[3]['net_pnl_usdt']))
        self.assertEqual(events[3]['balance_usdt'], snapshot['session_pnl']['settled_balance_usdt'])
        self.assertNotEqual(events[1]['balance_usdt'], events[1]['latest_settled_balance_usdt'])
        self.assertEqual(events[1]['latest_settled_balance_usdt'], events[3]['balance_usdt'])
        self.assertEqual(events[3]['balance_usdt'], events[3]['latest_settled_balance_usdt'])
