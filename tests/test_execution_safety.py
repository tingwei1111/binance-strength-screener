"""Offline recovery drills for the single-writer demo executor."""
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
import unittest
import test_execution_service as fixtures
from binance_testnet import ExchangeError


class SafetyDrills(unittest.TestCase):
    setUp = fixtures.TestExecutionService.setUp
    row = fixtures.TestExecutionService.row
    reopen = fixtures.TestExecutionService.reopen

    def test_missing_executed_qty_is_not_no_fill(self):
        submit = self.exchange.new_order

        def incomplete(**params):
            receipt = submit(**params)
            receipt.pop('executedQty')
            return receipt

        self.exchange.new_order = incomplete
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()), 1)

    def test_persistent_price_gap_protects_before_26h_and_recovers_vwap(self):
        self.exchange.entry_result_omits_price = self.exchange.query_result_omits_price = True
        self.exchange.entry_price = Decimal('100.02')
        self.service.process(self.signal)
        self.assertTrue(self.row().get('stop_confirmed'))
        self.assertEqual(Decimal(self.row()['entry_price']), self.exchange.entry_price)
        self.reopen()
        self.now += timedelta(hours=26)
        self.service.reconcile()
        self.assertEqual(self.exchange.position, 0)
        self.assertEqual(len(self.exchange.entries()), 1)

    def test_halt_set_after_leverage_before_send(self):
        self.exchange.on_call['set_leverage'] = lambda: self.service.halt('OPERATOR')
        self.service.process(self.signal)
        self.assertEqual(len(self.exchange.entries()), 0)
        self.assertEqual(self.row()['status'], 'REJECTED')

    def test_delayed_position_must_not_skip_stop_or_assume_flat(self):
        actual = self.exchange.positions
        calls = []
        def delayed(symbol=None):
            if symbol and not calls:
                calls.append(symbol)
                return []
            return actual(symbol)
        self.exchange.positions = delayed
        self.service.process(self.signal)
        self.assertTrue(self.row().get('stop_confirmed'))
        self.assertFalse(self.service.halt_path.exists())
        self.assertEqual(self.row()['status'], 'OPEN')
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()), 1)

    def test_all_quantity_fields_missing_pins_exact_order_trades(self):
        for method in ('new_order','query_order'):
            original=getattr(self.exchange,method)
            def partial(*a, _op=original, **kw):
                result=_op(*a,**kw)
                if result['side']=='BUY':
                    result.pop('executedQty')
                return result
            setattr(self.exchange,method,partial)
        self.assertEqual(self.service.process(self.signal),'OPEN')
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()),1)

    def test_no_confirmed_price_and_unrelated_fills_only_stop_then_expire(self):
        self.exchange.entry_result_omits_price=self.exchange.query_result_omits_price=True
        self.exchange.trade_override=[dict(id=77, orderId=999, symbol='BTCUSDT',side='BUY',qty='1',price='110')]
        self.service.process(self.signal)
        self.assertEqual(self.row()['status'],'ENTRY_UNKNOWN')
        self.assertTrue(self.row()['stop_confirmed'])
        self.assertFalse(self.row().get('entry_price'))
        self.assertEqual(len(self.exchange.writes('new_algo_order')),1)
        self.reopen()
        self.now+=timedelta(hours=26)
        self.service.reconcile()
        self.assertEqual(len(self.exchange.exits()),1)
        self.assertEqual(self.exchange.position,0)
        self.assertEqual(len(self.exchange.entries()),1)
        self.exchange.trade_override=None
        self.service.reconcile()
        self.assertEqual(self.row()['status'],'CLOSED')

    def test_persistent_empty_snapshot_does_not_cancel_live_protection(self):
        self.service.process(self.signal)
        with patch.object(self.exchange,'positions',return_value=[]):
            self.reopen()
            self.service.reconcile()
            self.assertFalse(self.row().get('position_confirmed_zero'))
            self.assertFalse(self.exchange.writes('cancel_algo_order'))
            self.assertTrue(self.service.halt_path.exists())
        self.service.reconcile()
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()),1)

    def test_flat_snapshot_after_fill_without_exit_receipt_cannot_clear_position(self):
        with patch.object(self.exchange,'positions',return_value=[]):
            self.service.process(self.signal)
            self.assertFalse(self.row().get('position_confirmed_zero'))
            self.assertTrue(self.row().get('stop_confirmed'))
            self.assertTrue(self.service.halt_path.exists())
            self.assertFalse(self.exchange.writes('cancel_algo_order'))
        self.reopen()
        self.service.reconcile()
        self.assertEqual(self.row()['status'],'OPEN')
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()),1)

    def test_halt_between_intent_and_network_write(self):
        update=self.service.ledger.update
        def stop_after_intent(*a,**kw):
            result=update(*a,**kw)
            if 'entry_intent_at' in kw:
                self.service.halt('OPERATOR')
            return result
        with patch.object(self.service.ledger,'update',side_effect=stop_after_intent):
            self.service.process(self.signal)
        self.assertEqual(self.row()['status'],'REJECTED')
        self.reopen()
        self.service.reconcile()
        self.assertFalse(self.exchange.entries())

    def test_api_failure_blocks_second_signal_until_successful_reconcile(self):
        self.exchange.on_call['positions']=lambda: (_ for _ in ()).throw(ExchangeError('outage',status=503))
        other={**self.signal,'signal_id':'another-signal'}
        with patch('execution_signals.load_verified_signals',return_value=[self.signal,other]):
            report=self.service.tick(self.directory/'feed')
        self.assertFalse(self.exchange.entries())
        self.assertIsNotNone(report.get('api_error_since'))
        with patch('execution_signals.load_verified_signals',return_value=[self.signal]):
            report=self.service.tick(self.directory/'feed')
        self.assertIsNone(report.get('api_error_since'))
        self.assertEqual(len(self.exchange.entries()),1)

    def test_startup_orphan_position_never_closed_or_claimed(self):
        self.exchange.position=Decimal('1')
        self.reopen()
        with patch('execution_signals.load_verified_signals',return_value=[]):
            report=self.service.tick(self.directory/'feed')
        self.assertTrue(report['halted'])
        self.assertTrue(report['halt_at'])
        self.assertFalse(self.exchange.writes())

    def test_lost_ack_does_not_wait_for_next_poll(self):
        self.exchange.entry_raises_after_accept = True
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.assertTrue(self.row()['stop_confirmed'])
        self.assertEqual(len(self.exchange.entries()), 1)

    def test_wrong_receipt_never_adopted_after_restart(self):
        submit=self.exchange.new_order
        def wrong(**params):
            return {**submit(**params), 'clientOrderId':'external'}
        self.exchange.new_order = wrong
        with patch.object(self.exchange, 'query_order', return_value={'orderId':123, 'symbol':'OTHER'}):
            self.assertEqual(self.service.process(self.signal),'ENTRY_UNKNOWN')
            self.assertTrue(self.service.halt_path.exists())
            self.assertFalse(self.exchange.writes('new_algo_order'))
        self.reopen()
        self.service.reconcile()
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()),1)

    def test_recovery_without_price_after_original_stop_hit(self):
        self.exchange.entry_result_omits_price=self.exchange.query_result_omits_price=True
        self.exchange.trade_override=[]
        self.service.process(self.signal)
        self.exchange.trigger_protection('s','99')
        self.exchange.trade_override=None
        self.service.reconcile()
        self.assertEqual(self.row()['status'],'CLOSED')
        self.assertEqual(self.exchange.exits(),[])
        self.assertTrue(self.row()['accounting_complete'])

    def test_reconcile_after_timeout_measures_hold_from_original_intent(self):
        self.exchange.entry_raises_after_accept = True
        with patch.object(self.exchange, 'query_order', side_effect=ExchangeError('outage',status=503)):
            self.service.process(self.signal)
        self.reopen()
        self.now += timedelta(hours=26)
        self.service.reconcile()
        self.assertEqual(self.row()['status'],'CLOSED')
        self.assertEqual(len(self.exchange.entries()),1)
        self.assertEqual(len(self.exchange.exits()),1)

    def test_duplicate_trade_id_cannot_establish_mean_price(self):
        self.exchange.entry_result_omits_price=self.exchange.query_result_omits_price=True
        fill=dict(id=22,orderId=1,qty='0.5',price='100',symbol='BTCUSDT',side='BUY',
                  time=int(self.now.timestamp()*1000))
        self.exchange.trade_override=[fill,fill]
        self.assertEqual(self.service.process(self.signal),'ENTRY_UNKNOWN')
        self.assertTrue(self.row()['stop_confirmed'])
        self.assertFalse(self.row().get('entry_price'))

    def test_first_snapshot_can_undercount_the_fill(self):
        original=self.exchange.positions
        def stale(symbol=None):
            positions=original(symbol)
            if symbol:
                self.exchange.positions=original
                positions[0]['positionAmt']='0.5'
            return positions
        self.exchange.positions=stale
        self.assertEqual(self.service.process(self.signal),'OPEN')
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertFalse(self.service.halt_path.exists())

    def test_partial_expiry_without_quantity_stays_protected(self):
        self.exchange.entry_status='EXPIRED'
        self.exchange.entry_fill='0.5'
        self.exchange.trade_override=[]
        for method in ('new_order','query_order'):
            def missing(*a,_op=getattr(self.exchange,method),**kw):
                receipt=_op(*a,**kw)
                if receipt['side']=='BUY':
                    receipt.pop('executedQty')
                return receipt
            setattr(self.exchange,method,missing)
        self.service.process(self.signal)
        self.assertTrue(self.row().get('stop_confirmed'))
        self.assertEqual(Decimal(self.row()['quantity']),Decimal('.5'))
        self.reopen()
        self.now+=timedelta(hours=26)
        self.service.reconcile()
        self.assertEqual(self.exchange.position,0)
        self.assertEqual(len(self.exchange.exits()),1)

    def test_position_api_down_stop_confirmation_still_works(self):
        original=self.exchange.positions
        def outage(symbol=None):
            if symbol:
                raise ExchangeError('unavailable',status=503)
            return original(symbol)
        with patch.object(self.exchange,'positions',side_effect=outage):
            self.service.process(self.signal)
            self.assertTrue(self.row().get('stop_confirmed'))
            self.assertTrue(self.service.halt_path.exists())
            self.assertFalse(self.row()['protection_confirmed'])
            self.reopen()
            self.service.reconcile()
            self.assertEqual(len(self.exchange.writes('new_algo_order')),1)
        self.service.reconcile()
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()),1)
        self.assertEqual(len(self.exchange.writes('new_algo_order')),2)

    def test_crash_after_persisted_fill_then_query_outage(self):
        with patch.object(self.service, '_settle_entry', side_effect=SystemExit):
            with self.assertRaises(SystemExit):
                self.service.process(self.signal)
        self.reopen()
        with patch.object(self.exchange, 'query_order', side_effect=ExchangeError('down', status=503)):
            self.service.reconcile()
            self.assertTrue(self.row().get('protection_confirmed'))
            self.assertIsNotNone(self.service.api_error_since)
            self.now += timedelta(hours=26)
            self.service.reconcile()
        self.assertEqual(self.exchange.position, 0)
        self.assertEqual(len(self.exchange.entries()), 1)
        self.assertEqual(len(self.exchange.exits()), 1)

    def strip_details(self, method):
        op = getattr(self.exchange, method)
        def stripped(*args, **kwargs):
            receipt = op(*args, **kwargs)
            if receipt['side'] == 'BUY':
                for key in ('executedQty', 'avgPrice', 'cumQuote'):
                    receipt.pop(key, None)
            return receipt
        setattr(self.exchange, method, stripped)

    def test_later_sparse_query_cannot_erase_partial_terminal_quantity(self):
        self.exchange.entry_status = 'EXPIRED'
        self.exchange.entry_fill = '0.5'
        self.exchange.entry_result_omits_price = True
        self.exchange.trade_override = []
        self.strip_details('query_order')
        self.service.process(self.signal)
        self.assertTrue(self.row().get('stop_confirmed'))
        self.assertEqual(Decimal(self.row()['quantity']), Decimal('0.5'))
        self.reopen()
        self.now += timedelta(hours=26)
        self.service.reconcile()
        self.assertEqual(self.exchange.position, 0)
        self.assertEqual(len(self.exchange.entries()), 1)

    def test_delayed_subset_of_fills_must_not_reclassify_position_as_external(self):
        self.strip_details('new_order')
        self.strip_details('query_order')
        self.exchange.trade_override = [dict(id=22, orderId=1, qty='0.5', price='100',
                                             symbol='BTCUSDT', side='BUY', time=int(self.now.timestamp()*1000))]
        self.service.process(self.signal)
        self.assertTrue(self.row().get('stop_confirmed'))
        self.assertFalse(self.row().get('entry_price'))
        self.exchange.trade_override = None
        self.reopen()
        self.service.reconcile()
        self.assertTrue(self.row()['protection_confirmed'])
        self.now += timedelta(hours=26)
        self.service.reconcile()
        self.assertEqual(self.exchange.position, 0)
        self.assertEqual(len(self.exchange.entries()), 1)
