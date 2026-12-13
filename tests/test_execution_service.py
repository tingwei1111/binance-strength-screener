"""End-to-end executor tests using a stateful exchange double and local SQLite.

No Binance client is created, credentials read, or network calls made here.
"""

from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from binance_testnet import ExchangeError
from execution_service import Config, ExecutionService, GuardError, client_id, stamp
from pipeline_utils import canonical_sha256
from strategy_policy import exit_policy_for_version


class FakeExchange:
    """Implements the public adapter contract, with durable remote order state."""

    credentials_configured = True

    def __init__(self, clock):
        self.clock = clock
        self.calls = []
        self.on_call = {}
        self.position = Decimal('0')
        self.entry_price = Decimal('100')
        self.exit_price = Decimal('101')
        self.entry_status = 'FILLED'
        self.entry_fill = None
        self.entry_result_omits_price = False
        self.query_result_omits_price = False
        self.entry_raises_after_accept = False
        self.entry_raises_before_accept = False
        self.algo_raises_after_accept = False
        self.algo_reject = False
        self.algo_overrides = {}
        self.exit_raises_after_accept = False
        self.pending_cancel_responses = 0
        self.cancel_algo_race_status = None
        self.orders = {}
        self.algos = {}
        self.fills = []
        self.funding = []
        self.trade_override = None
        self.funding_override = None
        self.omit_zero_position = False
        self.available_balance = '1000'
        self.can_trade = True
        self.hedge_mode = False
        self.existing_orders = []
        self.existing_algos = []
        self.depth_time = None
        self.asks = [['100.00', '100']]
        self.bids = [['99.99', '100']]
        self.leverage_response = None
        self.margin_error = None
        self.position_overrides = {}
        self.metadata = {'symbols': [{
            'symbol': 'BTCUSDT', 'status': 'TRADING', 'contractType': 'PERPETUAL',
            'quoteAsset': 'USDT', 'marginAsset': 'USDT', 'filters': [
                {'filterType': 'PRICE_FILTER', 'tickSize': '.01'},
                {'filterType': 'LOT_SIZE', 'stepSize': '.001', 'minQty': '.001', 'maxQty': '1000'},
                {'filterType': 'MARKET_LOT_SIZE', 'stepSize': '.001', 'minQty': '.001', 'maxQty': '1000'},
                {'filterType': 'MIN_NOTIONAL', 'notional': '5'},
            ],
        }]}

    def record(self, method, **params):
        self.calls.append((method, deepcopy(params)))
        callback = self.on_call.pop(method, None)
        if callback:
            callback()

    def writes(self, method=None):
        kinds = {'new_order', 'new_algo_order', 'set_margin_type', 'set_leverage',
                 'cancel_order', 'cancel_algo_order'}
        return [p for m, p in self.calls if m in kinds and (method is None or m == method)]

    def entries(self):
        return [p for p in self.writes('new_order') if p['side'] == 'BUY']

    def exits(self):
        return [p for p in self.writes('new_order') if p['side'] == 'SELL']

    def exchange_info(self):
        self.record('exchange_info')
        return deepcopy(self.metadata)

    def depth(self, symbol, limit=20):
        self.record('depth', symbol=symbol, limit=limit)
        event = self.depth_time if self.depth_time is not None else int(self.clock().timestamp()*1000)
        return {'T': event, 'E': event, 'asks': deepcopy(self.asks), 'bids': deepcopy(self.bids)}

    def position_mode(self):
        self.record('position_mode')
        return {'dualSidePosition': self.hedge_mode}

    def account(self):
        self.record('account')
        return {'canTrade': self.can_trade, 'availableBalance': self.available_balance}

    def account_config(self):
        self.record('account_config')
        return {'canTrade': self.can_trade, 'multiAssetsMargin': False}

    def positions(self, symbol=None):
        self.record('positions', symbol=symbol)
        if self.position == 0 and self.omit_zero_position:
            return []
        return [{'symbol': symbol or 'BTCUSDT', 'positionSide': 'BOTH',
                 'positionAmt': str(self.position), 'entryPrice': str(self.entry_price),
                 'markPrice': '100', 'liquidationPrice': '90', 'marginType': 'isolated',
                 'isolatedWallet': '10', 'isolatedMargin': '10', **self.position_overrides}]

    def open_orders(self, symbol=None):
        self.record('open_orders', symbol=symbol)
        return deepcopy(self.existing_orders)

    def open_algo_orders(self, symbol=None):
        self.record('open_algo_orders', symbol=symbol)
        return deepcopy(self.existing_algos)

    def set_margin_type(self, symbol, margin_type='ISOLATED'):
        self.record('set_margin_type', symbol=symbol, margin_type=margin_type)
        if self.margin_error:
            raise self.margin_error
        return {'code': 200, 'msg': 'success'}

    def set_leverage(self, symbol, leverage):
        self.record('set_leverage', symbol=symbol, leverage=leverage)
        return {'symbol': symbol, 'leverage': self.leverage_response or leverage,
                'maxNotionalValue': '1000000'}

    def new_order(self, **params):
        self.record('new_order', **params)
        buying = params['side'] == 'BUY'
        if buying and self.entry_raises_before_accept:
            raise ExchangeError('fixture unknown outcome', ambiguous=True)
        requested = Decimal(params['quantity'])
        qty = (requested if self.entry_fill is None else Decimal(self.entry_fill)) if buying else min(requested, self.position)
        price = self.entry_price if buying else self.exit_price
        identifier = len(self.orders) + 1
        response = {'symbol': params['symbol'], 'clientOrderId': params['newClientOrderId'],
                    'orderId': identifier, 'status': self.entry_status if buying else 'FILLED',
                    'side': params['side'], 'positionSide': 'BOTH', 'type': params['type'],
                    'origQty': str(requested), 'executedQty': str(qty), 'avgPrice': str(price if qty else 0),
                    'cumQuote': str(qty*price), 'updateTime': int(self.clock().timestamp()*1000)}
        self.orders[params['newClientOrderId']] = response
        if qty:
            self.position += qty if buying else -qty
            self.fills.append({'id': len(self.fills)+1, 'orderId': identifier,
                               'symbol': params['symbol'], 'side': params['side'], 'qty': str(qty),
                               'price': str(price), 'commission': str(price*qty*Decimal('.0005')),
                               'commissionAsset': 'USDT', 'realizedPnl': str(0 if buying else (price-self.entry_price)*qty),
                               'time': int(self.clock().timestamp()*1000)})
        if (buying and self.entry_raises_after_accept) or (not buying and self.exit_raises_after_accept):
            raise ExchangeError('fixture unknown outcome', ambiguous=True)
        result = deepcopy(response)
        if buying and self.entry_result_omits_price:
            result.pop('avgPrice')
            result.pop('cumQuote')
        return result

    def query_order(self, symbol, client_id=None, order_id=None):
        self.record('query_order', symbol=symbol, client_id=client_id, order_id=order_id)
        if client_id is not None and client_id in self.orders:
            result = deepcopy(self.orders[client_id])
            if self.query_result_omits_price and result['side'] == 'BUY':
                result.pop('avgPrice', None)
                result.pop('cumQuote', None)
            return result
        found = next((o for o in self.orders.values() if str(o['orderId']) == str(order_id)), None)
        if found:
            return deepcopy(found)
        raise ExchangeError('fixture order absent', code=-2013, status=400)

    def cancel_order(self, symbol, client_id):
        self.record('cancel_order', symbol=symbol, client_id=client_id)
        if self.pending_cancel_responses:
            self.pending_cancel_responses -= 1
        else:
            self.orders[client_id]['status'] = 'CANCELED'
        return deepcopy(self.orders[client_id])

    def new_algo_order(self, **params):
        self.record('new_algo_order', **params)
        if self.algo_reject:
            raise ExchangeError('fixture algo rejected', code=-2021, status=400)
        response = {**deepcopy(params), 'algoId': len(self.algos)+1,
                    'algoStatus': 'NEW', 'orderType': params['type'],
                    'actualOrderId': '', 'actualPrice': '0', 'actualQty': '0',
                    **self.algo_overrides}
        self.algos[params['clientAlgoId']] = response
        if self.algo_raises_after_accept:
            raise ExchangeError('fixture unknown algo outcome', ambiguous=True)
        return deepcopy(response)

    def query_algo_order(self, client_algo_id, *, timeout=None):
        self.record('query_algo_order', client_algo_id=client_algo_id)
        if client_algo_id not in self.algos:
            raise ExchangeError('fixture algo absent', code=-2013, status=400)
        return deepcopy(self.algos[client_algo_id])

    def cancel_algo_order(self, client_algo_id):
        self.record('cancel_algo_order', client_algo_id=client_algo_id)
        if self.cancel_algo_race_status is not None:
            self.algos[client_algo_id]['algoStatus'] = self.cancel_algo_race_status
            raise ExchangeError('fixture cancel race', code=-2011, status=400)
        self.algos[client_algo_id]['algoStatus'] = 'CANCELED'
        return deepcopy(self.algos[client_algo_id])

    def trigger_protection(self, kind, price):
        """Simulate a server-side conditional fill, without any client write."""
        algo = next(a for cid, a in self.algos.items() if cid.endswith('-'+kind))
        qty, price = self.position, Decimal(price)
        order_id = 900
        time_ms = int(self.clock().timestamp()*1000)
        algo.update(algoStatus='FINISHED', actualOrderId=str(order_id),
                    actualQty=str(qty), actualPrice=str(price), triggerTime=time_ms)
        self.orders['exchange-triggered'] = {'symbol': 'BTCUSDT', 'orderId': order_id,
            'clientOrderId': 'exchange-triggered', 'status': 'FILLED', 'side': 'SELL',
            'positionSide': 'BOTH', 'executedQty': str(qty), 'avgPrice': str(price),
            'cumQuote': str(qty*price), 'updateTime': time_ms}
        self.fills.append({'id': len(self.fills)+1, 'orderId': order_id, 'symbol': 'BTCUSDT',
                           'side': 'SELL', 'qty': str(qty), 'price': str(price),
                           'commission': str(price*qty*Decimal('.0005')), 'commissionAsset': 'USDT',
                           'realizedPnl': str((price-self.entry_price)*qty), 'time': time_ms})
        self.position = Decimal('0')

    def user_trades(self, symbol, start_time=None, from_id=None, limit=1000):
        self.record('user_trades', symbol=symbol, start_time=start_time, from_id=from_id, limit=limit)
        return deepcopy(self.fills if self.trade_override is None else self.trade_override)

    def income(self, symbol, start_time=None, income_type='FUNDING_FEE', limit=1000):
        self.record('income', symbol=symbol, start_time=start_time, income_type=income_type, limit=limit)
        return deepcopy(self.funding if self.funding_override is None else self.funding_override)


class TestExecutionService(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.now = datetime(2026, 10, 27, 4, 0, 30, tzinfo=timezone.utc)
        self.clock = lambda: self.now
        self.exchange = FakeExchange(self.clock)
        self.config = Config(mode='testnet', enabled=True, submit_orders=True)
        self.service = ExecutionService(self.directory, self.exchange, self.config, self.clock)
        # This is the normalized execution_signals output contract, including
        # stable identity across quote/publication refreshes of the same plan.
        identity = {'plan_id': 'BTCUSDT-2026-10-27T00:00Z', 'strategy_version': '2.12.0',
                    'symbol': 'BTCUSDT', 'side': 'BUY'}
        self.signal = {
            'signal_id': canonical_sha256(identity), **identity,
            'source_execution_id': 'fixture-generation', 'source_bar_close_utc': '2026-10-27T00:00:00Z',
            'observed_at': stamp(self.now), 'expires_at': stamp(self.now+timedelta(minutes=2)),
            'confirmation_at': stamp(self.now-timedelta(seconds=30)),
            'entry_low': '99.5', 'entry_high': '100.2', 'reference_price': '100',
            'stop_price': '99', 'target_price': '101', 'quantity': '1',
            'max_risk_usdt': '5', 'max_notional_usdt': '1000', 'max_entry_slippage_bps': '20',
            'exit_policy': exit_policy_for_version('2.12.0'), 'max_hold_hours': 24,
            'source': 'screener', 'test_only': False, 'market_regime_state': 'risk_on',
            'source_quote_market': 'binance_usdm_mainnet',
        }

    def row(self):
        return self.service.ledger.get('testnet', self.signal['signal_id'])

    def reopen(self):
        self.service = ExecutionService(self.directory, self.exchange, self.config, self.clock)

    def start_demo_session(self):
        self.config = replace(self.config, simulated_capital_usdt='100',
                              session_started_at=stamp(self.now), leverage=4, max_risk_usdt='1')
        self.reopen()

    def test_session_plan_uses_net_capital_and_stop_slippage(self):
        self.start_demo_session()
        self.signal.update(stop_price='99.99', entry_high='100.00', quantity='100')
        self.assertEqual(self.exchange.available_balance, '1000')
        plan = self.service.plan(self.signal)
        self.assertEqual(Decimal(plan['session_balance_usdt']), 100)
        self.assertLessEqual(Decimal(plan['margin_usdt']) * Decimal('1.1'), 100)
        # Allow for both fees and a 15 bps fill below the stop trigger.
        stop_fill = Decimal('99.99') * Decimal('.9985')
        expected_risk_unit = 100 - stop_fill + (100 + stop_fill) * Decimal('.0005')
        self.assertEqual(Decimal(plan['estimated_risk_usdt']),
                         Decimal(plan['quantity']) * expected_risk_unit)
        self.assertLessEqual(Decimal(plan['estimated_risk_usdt']), 1)
        self.assertLessEqual(Decimal(plan['quantity']), 100 * 4 / Decimal('1.1') / 100)

        old = {**self.signal, 'signal_id': 'prior-session-trade'}
        self.service.ledger.claim('testnet', old)
        self.service.ledger.update('testnet', old['signal_id'], status='CLOSED', accounting_complete=True,
                                   closed_at=stamp(self.now-timedelta(days=1)), gross_pnl_usdt='-19',
                                   fees_usdt='1', funding_usdt='0', net_pnl_usdt='-20')
        self.reopen()
        after_loss = self.service.plan(self.signal)
        self.assertEqual(Decimal(after_loss['session_balance_usdt']), 80)
        self.assertLess(Decimal(after_loss['quantity']), Decimal(plan['quantity']))
        self.assertLessEqual(Decimal(after_loss['margin_usdt']) * Decimal('1.1'), 80)
        self.assertEqual(self.exchange.writes(), [])

    def test_session_records_final_demo_ask_and_reserves_one_slot(self):
        self.start_demo_session()
        self.exchange.on_call['set_leverage'] = lambda: setattr(self.exchange, 'asks', [['100.01', '100']])
        self.exchange.entry_price = Decimal('100.02')
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.assertEqual(self.row()['entry_reference_ask'], '100.01')
        with self.assertRaisesRegex(GuardError, 'POSITION_OR_UNCERTAINTY_LIMIT'):
            self.service.process({**self.signal, 'signal_id': 'second'})
        report = self.service.report()
        import json
        saved = json.loads((self.directory/'session_pnl.json').read_text())
        self.assertEqual(saved['as_of'], report['as_of'])
        self.assertEqual(saved['open_trade_count'], 1)
        self.assertEqual(len(self.exchange.entries()), 1)
        self.assertEqual(Decimal(saved['trades'][0]['entry_slippage_usdt']),
                         Decimal(self.row()['quantity']) * Decimal('.01'))

    def test_session_rejects_old_signal_and_unreconciled_accounting(self):
        self.start_demo_session()
        self.assert_guard('SIGNAL_BEFORE_TESTNET_SESSION',
                          {**self.signal, 'observed_at': stamp(self.now - timedelta(seconds=1))})
        self.service.ledger.claim('testnet', {**self.signal, 'signal_id': 'unknown-cost'})
        self.service.ledger.update('testnet', 'unknown-cost', status='CLOSED',
                                   closed_at=stamp(self.now-timedelta(days=1)))
        self.assert_guard('TESTNET_SESSION_PNL_NOT_RECONCILED')

    def test_session_parameters_require_a_positive_budget_and_aware_boundary(self):
        config = replace(self.config, simulated_capital_usdt='100', session_started_at=stamp(self.now))
        config.validate()
        for changes in ({'simulated_capital_usdt': None}, {'simulated_capital_usdt': '0'},
                        {'session_started_at': None}, {'session_started_at': '2026-12-12T01:00:00'},
                        {'mode': 'paper', 'submit_orders': False}, {'max_open_positions': True}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                replace(config, **changes).validate()

    def assert_guard(self, message, signal=None):
        with self.assertRaisesRegex(GuardError, message):
            self.service.process(signal or self.signal)
        self.assertEqual(self.exchange.writes(), [])
        self.assertIsNone(self.row())

    def test_full_entry_is_durable_protected_and_submitted_only_once(self):
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.assertEqual(self.service.process(self.signal), 'DUPLICATE')
        self.reopen()
        refreshed = {**self.signal, 'observed_at': stamp(self.now+timedelta(seconds=1)),
                     'source_execution_id': 'next-generation'}
        self.assertEqual(self.service.process(refreshed), 'DUPLICATE')
        self.service.reconcile()
        self.assertEqual(len(self.exchange.entries()), 1)
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 2)
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(self.row()['entry_price'], '100')
        self.assertEqual(self.row()['target_price'], '101')
        entry = self.exchange.entries()[0]
        self.assertEqual((entry['type'], entry['timeInForce'], entry['positionSide']), ('LIMIT', 'IOC', 'BOTH'))
        self.assertEqual(entry['newClientOrderId'], client_id('testnet', self.signal['signal_id'], 'e'))
        self.assertEqual({p['type'] for p in self.exchange.writes('new_algo_order')},
                         {'STOP_MARKET', 'TAKE_PROFIT_MARKET'})
        for protection in self.exchange.writes('new_algo_order'):
            self.assertEqual(protection['workingType'], 'MARK_PRICE')
            self.assertEqual(protection['closePosition'], 'true')
            self.assertNotIn('quantity', protection)

    def test_entry_timeout_restart_queries_and_never_resubmits(self):
        self.exchange.entry_raises_after_accept = True
        with patch.object(self.exchange, 'query_order', side_effect=ExchangeError('delayed', status=503)):
            self.assertEqual(self.service.process(self.signal), 'ENTRY_UNKNOWN')
        self.assertEqual(len(self.exchange.entries()), 1)
        self.reopen()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'OPEN')
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()), 1)
        self.assertTrue(any(m == 'query_order' for m, _ in self.exchange.calls))

    def test_result_omitting_price_queries_actual_fill_before_protecting(self):
        self.exchange.entry_price = Decimal('100.01')
        self.exchange.entry_result_omits_price = True
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.assertEqual(Decimal(self.row()['entry_price']), Decimal('100.01'))
        self.assertEqual(Decimal(self.row()['target_price']), Decimal('101.02'))
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertFalse(self.service.halt_path.exists())
        self.assertEqual(len(self.exchange.entries()), 1)
        queries = [p for m, p in self.exchange.calls if m == 'query_order']
        self.assertEqual(len(queries), 1)
        self.assertEqual(queries[0]['client_id'], self.exchange.entries()[0]['newClientOrderId'])
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 2)

    def test_missing_query_price_stays_unknown_until_confirmed_without_resubmission(self):
        self.exchange.entry_result_omits_price = True
        self.exchange.query_result_omits_price = True
        self.exchange.trade_override = []
        self.assertEqual(self.service.process(self.signal), 'ENTRY_UNKNOWN')
        self.assertNotIn('entry_price', self.row())
        self.assertTrue(self.row()['stop_confirmed'])
        self.assertEqual([x['type'] for x in self.exchange.writes('new_algo_order')], ['STOP_MARKET'])
        self.assertEqual(len(self.exchange.entries()), 1)
        self.exchange.query_result_omits_price = False
        self.reopen()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'OPEN')
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()), 1)

    def test_unknown_entry_not_found_remains_blocked_without_resubmission(self):
        self.exchange.entry_raises_before_accept = True
        self.assertEqual(self.service.process(self.signal), 'ENTRY_UNKNOWN')
        self.reopen()
        self.service.reconcile()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'ENTRY_UNKNOWN')
        self.assertEqual(len(self.exchange.entries()), 1)
        with self.assertRaisesRegex(GuardError, 'POSITION_OR_UNCERTAINTY_LIMIT'):
            self.service.process({**self.signal, 'signal_id': 'other-plan'})

    def test_zero_fill_is_terminal_without_protection_and_cannot_reenter(self):
        self.exchange.entry_status = 'EXPIRED'
        self.exchange.entry_fill = '0'
        self.assertEqual(self.service.process(self.signal), 'NO_FILL')
        self.assertEqual(self.service.process(self.signal), 'DUPLICATE')
        self.assertEqual(len(self.exchange.entries()), 1)
        self.assertEqual(self.exchange.writes('new_algo_order'), [])
        self.assertEqual(self.exchange.exits(), [])

    def test_partial_ioc_fill_protects_actual_quantity(self):
        self.exchange.entry_status = 'EXPIRED'
        self.exchange.entry_fill = '.4'
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.assertEqual(Decimal(self.row()['quantity']), Decimal('.4'))
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()), 1)
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 2)

    def test_nonterminal_ioc_cancelled_once_then_reconciled(self):
        self.exchange.entry_status = 'NEW'
        self.exchange.entry_fill = '0'
        self.assertIn(self.service.process(self.signal), ('ENTRY_UNKNOWN', 'NO_FILL'))
        self.assertEqual(len(self.exchange.writes('cancel_order')), 1)
        self.reopen()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'NO_FILL')
        self.assertEqual(len(self.exchange.entries()), 1)
        self.assertEqual(len(self.exchange.writes('cancel_order')), 1)

    def test_partial_fill_is_protected_while_entry_cancel_is_pending(self):
        self.exchange.entry_status = 'PARTIALLY_FILLED'
        self.exchange.entry_fill = '.4'
        self.exchange.pending_cancel_responses = 1
        self.service.process(self.signal)
        self.assertEqual(self.row()['status'], 'OPEN')
        self.assertEqual(Decimal(self.row()['quantity']), Decimal('.4'))
        self.assertTrue(self.row()['stop_confirmed'])
        self.assertFalse(self.row()['protection_confirmed'])
        self.assertTrue(self.row()['entry_cancel_pending'])
        self.assertEqual([p['type'] for p in self.exchange.writes('new_algo_order')], ['STOP_MARKET'])
        self.assertEqual(len(self.exchange.writes('cancel_order')), 1)
        self.now += timedelta(seconds=5)
        self.reopen()
        self.service.reconcile()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'OPEN')
        self.assertFalse(self.row()['entry_cancel_pending'])
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.entries()), 1)
        self.assertEqual(len(self.exchange.writes('cancel_order')), 2)
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 2)

    def test_partial_entry_is_cancelled_even_when_protection_and_exit_are_unknown(self):
        self.exchange.entry_status = 'PARTIALLY_FILLED'
        self.exchange.entry_fill = '.5'
        self.exchange.pending_cancel_responses = 1
        self.exchange.algo_reject = True
        original_new_order = self.exchange.new_order

        def fail_exit_before_response(**params):
            if params['side'] == 'SELL':
                self.exchange.record('new_order', **params)
                raise ExchangeError('fixture ambiguous exit', ambiguous=True)
            return original_new_order(**params)

        self.exchange.new_order = fail_exit_before_response
        self.service.process(self.signal)
        self.assertTrue(self.row()['entry_cancel_pending'])
        self.assertEqual(len(self.exchange.writes('cancel_order')), 1)
        self.assertEqual(len(self.exchange.exits()), 1)
        self.reopen()
        self.service.reconcile()
        self.service.reconcile()
        self.assertFalse(self.row()['entry_cancel_pending'])
        self.assertEqual(len(self.exchange.writes('cancel_order')), 2)
        self.assertEqual(len(self.exchange.entries()), 1)
        self.assertEqual(len(self.exchange.exits()), 1)
        self.assertEqual(self.exchange.position, Decimal('.5'))
        self.assertIn(self.row()['status'], ('PROTECTION_FAILED', 'CLOSE_UNKNOWN'))
        self.assertTrue(self.service.halt_path.exists())

    def test_algo_timeout_after_accept_is_resolved_by_query_without_resubmit(self):
        self.exchange.algo_raises_after_accept = True
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.assertTrue(self.row()['protection_confirmed'])
        self.reopen()
        self.service.reconcile()
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 2)
        self.assertEqual(self.exchange.exits(), [])

    def delayed_algo(self, kind, misses, *, code=-2013, status=400):
        original = self.exchange.query_algo_order
        seen = []

        def query(identifier, **kwargs):
            receipt = original(identifier, **kwargs)
            if receipt['orderType'] == kind:
                seen.append((identifier, kwargs.get('timeout')))
                if len(seen) <= misses:
                    raise ExchangeError('test lookup', code=code, status=status)
            return receipt

        self.exchange.query_algo_order = query
        return seen

    @patch('execution_service.time.sleep')
    def test_first_target_lookup_missing_does_not_close_or_resubmit(self, sleep):
        seen = self.delayed_algo('TAKE_PROFIT_MARKET', 1)
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertFalse(self.service.halt_path.exists())
        self.assertEqual(len(seen), 2)
        self.assertEqual(seen[0][0], seen[1][0])
        self.assertTrue(0 < seen[1][1] <= 1.5)
        sleep.assert_called_once()
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 2)
        self.assertEqual(self.exchange.exits(), [])
        self.reopen()
        self.service.reconcile()
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 2)
        events = self.service.report(persist=False)['ledger']['events']
        self.assertEqual([e['details']['kind'] for e in events
                          if e['event_type'] == 'PROTECTION_LOOKUP_RETRY'], ['t'])

    def test_demo_heartbeat_discloses_confirmation_limits(self):
        limits = self.service.report(persist=False)['new_protection_lookup']
        self.assertEqual(limits['max_same_id_gets'], 3)
        self.assertEqual(limits['budget_seconds'], 1.5)

    @patch('execution_service.time.sleep')
    def test_late_first_query_never_confirms_and_never_extends_the_deadline(self, sleep):
        original = self.exchange.query_algo_order
        now = [0.0]

        def delayed(identifier, **kwargs):
            result = original(identifier, **kwargs)
            now[0] += 2
            return result

        self.exchange.query_algo_order = delayed
        with patch('execution_service.time.monotonic', side_effect=lambda: now[0]):
            self.service.process(self.signal)
        self.assertTrue(self.service.halt_path.exists())
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 1)
        self.assertEqual(len(self.exchange.exits()), 1)
        sleep.assert_not_called()

    @patch('execution_service.time.sleep')
    def test_incorrect_ack_trigger_does_not_authorize_retry(self, sleep):
        original = self.exchange.new_algo_order
        self.exchange.new_algo_order = lambda **p: {**original(**p), 'triggerPrice': '0.001'}
        self.service.process(self.signal)
        self.assertTrue(self.service.halt_path.exists())
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 1)
        self.assertEqual(len(self.exchange.exits()), 1)
        sleep.assert_not_called()

    @patch('execution_service.time.sleep')
    def test_uncertain_submission_then_delayed_stop_uses_same_id(self, sleep):
        self.exchange.algo_raises_after_accept = True
        seen = self.delayed_algo('STOP_MARKET', 2)
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.assertEqual(len(seen), 3)
        self.assertEqual(len(set(i for i, _ in seen)), 1)
        self.assertEqual(sleep.call_count, 2)
        self.assertTrue(self.row()['protection_confirmed'])
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 2)
        self.assertEqual(self.exchange.exits(), [])

    @patch('execution_service.time.sleep')
    def test_persistently_missing_stop_remains_unsettled_until_cleanup(self, sleep):
        seen = self.delayed_algo('STOP_MARKET', 4)
        self.assertEqual(self.service.process(self.signal), 'CLOSE_UNKNOWN')
        self.assertEqual(len(seen), 4)  # three confirmation reads and one cleanup
        self.assertEqual(sleep.call_count, 2)
        self.assertTrue(self.service.halt_path.exists())
        self.assertFalse(self.row().get('accounting_complete'))
        self.assertEqual(len(self.exchange.writes('new_algo_order')), 1)
        self.assertEqual(len(self.exchange.exits()), 1)
        self.assertEqual(self.exchange.exits()[0]['reduceOnly'], 'true')
        self.reopen()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'CLOSED')
        self.assertEqual(len(self.exchange.exits()), 1)
        self.assertEqual(len(self.exchange.writes('cancel_algo_order')), 1)
        self.assertTrue(self.service.halt_path.exists())

    @patch('execution_service.time.sleep')
    def test_missing_stop_during_cleanup_does_not_skip_target(self, sleep):
        self.service.process(self.signal)
        self.delayed_algo('STOP_MARKET', 1)
        with self.assertRaises(GuardError):
            self.service.close(self.signal['signal_id'])
        self.assertEqual(self.row()['status'], 'CLOSE_UNKNOWN')
        self.assertEqual(self.exchange.algos[client_id('testnet', self.signal['signal_id'], 't')]['algoStatus'],
                         'CANCELED')
        self.reopen()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'CLOSED')
        self.assertEqual(len(self.exchange.exits()), 1)
        sleep.assert_not_called()

    @patch('execution_service.time.sleep')
    def test_rate_limit_does_not_retry_confirmation(self, sleep):
        self.delayed_algo('STOP_MARKET', 1, code=-1003, status=429)
        self.service.process(self.signal)
        sleep.assert_not_called()
        self.assertTrue(self.service.halt_path.exists())
        self.assertEqual(len(self.exchange.exits()), 1)

    def test_new_algo_query_with_changed_exchange_id_never_confirms(self):
        original = self.exchange.query_algo_order
        def mismatch(identifier, **kwargs):
            return {**original(identifier, **kwargs), 'algoId': 999}
        self.exchange.query_algo_order = mismatch
        self.service.process(self.signal)
        self.assertTrue(self.service.halt_path.exists())
        self.assertFalse(self.row().get('protection_confirmed'))
        self.assertEqual(len(self.exchange.exits()), 1)
        self.assertEqual(self.exchange.writes('cancel_algo_order'), [])

    @patch('execution_service.time.sleep')
    def test_previously_confirmed_stop_missing_is_not_a_fresh_submission(self, sleep):
        self.service.process(self.signal)
        self.delayed_algo('STOP_MARKET', 1)
        self.service.reconcile()
        sleep.assert_not_called()
        self.assertTrue(self.service.halt_path.exists())
        self.assertEqual(len(self.exchange.exits()), 1)
        self.assertFalse(self.row()['protection_confirmed'])

    @patch('execution_service.time.sleep')
    def test_protection_rejection_halts_and_emergency_close_is_reduce_only(self, sleep):
        self.exchange.algo_reject = True
        self.service.process(self.signal)
        sleep.assert_not_called()
        self.assertEqual(self.row()['status'], 'CLOSED')
        self.assertTrue(self.service.halt_path.exists())
        self.assertEqual(len(self.exchange.exits()), 1)
        close = self.exchange.exits()[0]
        self.assertEqual(close['type'], 'MARKET')
        self.assertEqual(close['reduceOnly'], 'true')
        self.assertEqual(close['positionSide'], 'BOTH')
        self.assertEqual(self.exchange.position, 0)
        self.reopen()
        self.service.reconcile()
        self.assertEqual(len(self.exchange.exits()), 1)

    def test_wrong_protection_trigger_source_is_not_confirmed(self):
        self.exchange.algo_overrides['workingType'] = 'CONTRACT_PRICE'
        self.service.process(self.signal)
        self.assertTrue(self.service.halt_path.exists())
        self.assertEqual(len(self.exchange.exits()), 1)
        self.assertFalse(self.row()['protection_confirmed'])

    def test_existing_account_exposure_blocks_before_any_write(self):
        for field, value, reason in (
            ('position', Decimal('1'), 'EXISTING_ACCOUNT_POSITION'),
            ('existing_orders', [{'orderId': 900}], 'EXISTING_ACCOUNT_ORDERS'),
            ('existing_algos', [{'algoId': 900}], 'EXISTING_ACCOUNT_ORDERS'),
            ('hedge_mode', True, 'ONE_WAY_POSITION_MODE_REQUIRED'),
            ('can_trade', False, 'TESTNET_TRADING_NOT_ENABLED'),
            ('available_balance', '0', 'INSUFFICIENT_TESTNET_MARGIN'),
        ):
            with self.subTest(field=field):
                previous = getattr(self.exchange, field)
                setattr(self.exchange, field, value)
                self.assert_guard(reason)
                setattr(self.exchange, field, previous)

    def test_v216_demo_keeps_halt_and_one_r_policy(self):
        self.start_demo_session()
        self.signal['strategy_version'] = '2.16.0'
        self.signal['signal_id'] = canonical_sha256({key: self.signal[key] for key in
                                                   ('plan_id','strategy_version','symbol','side')})
        plan = self.service.plan(self.signal)
        self.assertEqual(Decimal(plan['target_price']), Decimal('101'))
        self.assertLessEqual(Decimal(plan['estimated_risk_usdt']), 1)
        self.service.halt('PROTECTION_FAILURE:fixture')
        self.assert_guard('SERVICE_HALTED')
        self.assertTrue(self.service.report(persist=False)['halted'])
        self.assertEqual(self.exchange.entries(), [])

    def test_signal_freshness_source_and_policy_guards(self):
        variants = (
            ({'observed_at': stamp(self.now-timedelta(seconds=91))}, 'SIGNAL_STALE_OR_FUTURE'),
            ({'observed_at': stamp(self.now+timedelta(seconds=3))}, 'SIGNAL_STALE_OR_FUTURE'),
            ({'expires_at': stamp(self.now)}, 'SIGNAL_EXPIRED'),
            ({'confirmation_at': stamp(self.now-timedelta(seconds=901))}, 'CONFIRMATION_STALE_OR_FUTURE'),
            ({'source': 'grok'}, 'UNSUPPORTED_SIGNAL_SOURCE_OR_POLICY'),
            ({'test_only': True}, 'TEST_SIGNAL_NOT_ALLOWED'),
            ({'strategy_version': '2.11.0'}, 'UNSUPPORTED_SIGNAL_SOURCE_OR_POLICY'),
            ({'strategy_version': '2.15.0'}, 'UNSUPPORTED_SIGNAL_SOURCE_OR_POLICY'),
            ({'strategy_version': '2.17.0'}, 'UNSUPPORTED_SIGNAL_SOURCE_OR_POLICY'),
            ({'market_regime_state': 'crash'}, 'MARKET_CRASH'),
            ({'side': 'SELL'}, 'ONLY_LONG_SIGNALS_SUPPORTED'),
            ({'max_hold_hours': 48}, 'UNSUPPORTED_HOLD_POLICY'),
        )
        for change, reason in variants:
            with self.subTest(change=change):
                self.assert_guard(reason, {**self.signal, **change})

    def test_stale_depth_and_price_outside_entry_zone_do_not_claim(self):
        self.exchange.depth_time = int((self.now-timedelta(seconds=11)).timestamp()*1000)
        self.assert_guard('DEPTH_STALE_OR_FUTURE')
        self.exchange.depth_time = None
        self.assert_guard('TESTNET_PRICE_OUTSIDE_ENTRY_ZONE', {**self.signal, 'entry_high': '99.9'})

    def test_signal_expiring_during_account_or_leverage_requests_never_submits(self):
        baseline = self.now
        for stage in ('account', 'set_leverage'):
            with self.subTest(stage=stage):
                self.now = baseline
                self.exchange = FakeExchange(self.clock)
                self.service = ExecutionService(self.directory/stage, self.exchange, self.config, self.clock)
                self.exchange.on_call[stage] = lambda: setattr(
                    self, 'now', self.now+timedelta(seconds=121))
                try:
                    result = self.service.process(self.signal)
                except GuardError as exc:
                    self.assertRegex(str(exc), 'STALE|EXPIRED')
                else:
                    self.assertEqual(result, 'REJECTED')
                self.assertEqual(self.exchange.entries(), [])
                self.assertEqual(self.exchange.writes('new_algo_order'), [])

    def test_paper_rechecks_signal_after_public_depth_before_claiming(self):
        baseline = self.now
        for delay, expiry, reason in ((91, 120, 'SIGNAL_STALE_OR_FUTURE'),
                                      (31, 30, 'SIGNAL_EXPIRED')):
            with self.subTest(delay=delay, expiry=expiry):
                self.now = baseline
                self.exchange = FakeExchange(self.clock)
                self.service = ExecutionService(self.directory/str(delay), self.exchange,
                                                Config(mode='paper', enabled=True), self.clock)
                signal = {**self.signal, 'expires_at': stamp(baseline+timedelta(seconds=expiry))}
                self.exchange.on_call['depth'] = lambda: setattr(
                    self, 'now', self.now+timedelta(seconds=delay))
                with self.assertRaisesRegex(GuardError, reason):
                    self.service.process(signal)
                self.assertIsNone(self.service.ledger.get('paper', signal['signal_id']))
                self.assertEqual(self.exchange.writes(), [])

    def test_quote_leaving_entry_zone_during_account_check_never_submits(self):
        def move_quote():
            self.now += timedelta(seconds=15)
            self.exchange.asks = [['110', '100']]
            self.exchange.bids = [['109.99', '100']]
        self.exchange.on_call['account'] = move_quote
        try:
            result = self.service.process(self.signal)
        except GuardError as exc:
            self.assertRegex(str(exc), 'STALE|ENTRY_ZONE')
        else:
            self.assertEqual(result, 'REJECTED')
        self.assertEqual(self.exchange.entries(), [])

    def test_depth_spread_and_quantity_filters(self):
        self.exchange.bids = [['99', '100']]
        self.assert_guard('SPREAD_LIMIT')
        self.exchange.bids = [['99.99', '100']]
        self.exchange.asks = [['100.00', '.01']]
        self.assert_guard('INSUFFICIENT_DEPTH_AT_LIMIT')
        self.exchange.asks = [['100.00', '100']]
        self.assert_guard('QUANTITY_FILTER', {**self.signal, 'quantity': '.0001'})
        self.assert_guard('MIN_NOTIONAL', {**self.signal, 'quantity': '.01'})
        self.assert_guard('INVALID_STOP_OR_ENTRY', {**self.signal, 'stop_price': '100'})
        self.assert_guard('STOP_TOO_FAR_FOR_LEVERAGE', {**self.signal, 'stop_price': '90'})

    def test_spread_rejection_retains_the_measured_quote_and_limit(self):
        self.exchange.bids = [['99.79', '100']]
        with patch('execution_signals.load_verified_signals', return_value=[self.signal]):
            decision, = self.service.tick(self.directory / 'synthetic-feed.json')['decisions']
        self.assertEqual(decision['result'], 'SPREAD_LIMIT')
        diagnostic = decision['execution_compatibility']
        self.assertEqual(Decimal(diagnostic['spread_bps']), Decimal('21'))
        self.assertEqual(diagnostic['max_spread_bps'], self.config.max_spread_bps)
        self.assertEqual(self.exchange.writes(), [])
        self.assertIsNone(self.row())

        # The second depth check runs after claim. The original rejection and
        # captured quote still survive in the ledger without an entry intent.
        self.exchange.bids = [['99.80', '100']]
        self.exchange.on_call['set_leverage'] = lambda: setattr(self.exchange, 'bids', [['99.50', '100']])
        self.assertEqual(self.service.process(self.signal), 'REJECTED')
        row = self.row()
        self.assertEqual(row['reason'], 'SPREAD_LIMIT')
        self.assertEqual(Decimal(row['execution_compatibility']['spread_bps']), Decimal('50'))
        self.assertEqual(row['execution_compatibility']['max_spread_bps'], self.config.max_spread_bps)
        self.assertEqual(self.service.ledger.orders('testnet', self.signal['signal_id']), [])

    def test_mainnet_mode_and_disabled_submission_cannot_trade(self):
        for mode in ('live', 'mainnet', 'production'):
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                ExecutionService(self.directory, self.exchange, replace(self.config, mode=mode), self.clock)
        disabled = ExecutionService(self.directory, self.exchange, replace(self.config, enabled=False), self.clock)
        self.assertEqual(disabled.process(self.signal), 'DISABLED')
        no_submission = ExecutionService(self.directory, self.exchange, replace(self.config, submit_orders=False), self.clock)
        self.assertEqual(no_submission.process(self.signal), 'SUBMISSION_DISABLED')
        self.assertEqual(self.exchange.writes(), [])

    def test_no_margin_change_needed_is_accepted_but_other_config_error_is_not(self):
        self.exchange.margin_error = ExchangeError('already isolated', code=-4046, status=400)
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.assertEqual(len(self.exchange.entries()), 1)

    def test_margin_configuration_failure_does_not_submit_entry(self):
        self.exchange.margin_error = ExchangeError('fixture margin rejected', code=-4047, status=400)
        self.assertEqual(self.service.process(self.signal), 'REJECTED')
        self.assertEqual(self.exchange.entries(), [])

    def test_leverage_must_be_confirmed_before_order(self):
        self.exchange.leverage_response = 5
        self.assertEqual(self.service.process(self.signal), 'REJECTED')
        self.assertEqual(self.exchange.entries(), [])

    def test_maximum_hold_closes_and_accounts_for_fees_and_funding(self):
        self.service.process(self.signal)
        self.exchange.funding = [{'symbol': 'BTCUSDT', 'incomeType': 'FUNDING_FEE',
                                  'income': '-.02', 'asset': 'USDT', 'tranId': 10,
                                  'time': int((self.now+timedelta(hours=8)).timestamp()*1000)}]
        self.now += timedelta(hours=24)
        self.service.reconcile()
        row = self.row()
        self.assertEqual(row['status'], 'CLOSED')
        self.assertEqual(row['exit_reason'], 'max_hold_24h')
        self.assertTrue(row['accounting_complete'])
        self.assertEqual(Decimal(row['gross_pnl_usdt']), Decimal('1'))
        self.assertEqual(Decimal(row['fees_usdt']), Decimal('.1005'))
        self.assertEqual(Decimal(row['funding_usdt']), Decimal('-.02'))
        self.assertEqual(Decimal(row['net_pnl_usdt']), Decimal('.8795'))
        self.assertTrue(row['position_confirmed_zero'])
        self.assertEqual(len(self.exchange.writes('cancel_algo_order')), 2)
        self.assertEqual(self.exchange.exits()[0]['reduceOnly'], 'true')
        self.assertFalse(self.service.halt_path.exists())

    def test_empty_positionrisk_after_close_confirms_zero_position(self):
        self.exchange.omit_zero_position = True
        self.assertEqual(self.service.process(self.signal), 'OPEN')
        self.service.close(self.signal['signal_id'], 'fixture_close')
        self.assertEqual(self.row()['status'], 'CLOSED')
        self.assertTrue(self.row()['position_confirmed_zero'])
        self.assertTrue(self.row()['accounting_complete'])

    def test_exchange_stop_and_target_fills_are_matched_by_actual_order_id(self):
        for kind, price, gross in (('s', '99', '-1'), ('t', '101', '1')):
            with self.subTest(kind=kind):
                self.exchange = FakeExchange(self.clock)
                self.service = ExecutionService(self.directory/kind, self.exchange, self.config, self.clock)
                self.assertEqual(self.service.process(self.signal), 'OPEN')
                self.exchange.trigger_protection(kind, price)
                self.service.reconcile()
                row = self.row()
                self.assertEqual(row['status'], 'CLOSED')
                self.assertTrue(row['accounting_complete'])
                self.assertEqual(Decimal(row['gross_pnl_usdt']), Decimal(gross))
                self.assertEqual({str(f['orderId']) for f in row['fills']}, {'1', '900'})
                self.assertEqual(self.exchange.exits(), [])
                self.assertEqual(len(self.exchange.writes('cancel_algo_order')), 1)

    def test_unknown_exit_restart_queries_same_id_without_resending(self):
        self.service.process(self.signal)
        self.exchange.exit_raises_after_accept = True
        with self.assertRaises(ExchangeError):
            self.service.close(self.signal['signal_id'], 'fixture_close')
        self.assertEqual(self.row()['status'], 'CLOSE_UNKNOWN')
        self.reopen()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'CLOSED')
        self.assertEqual(len(self.exchange.exits()), 1)

    def test_cancel_minus_2011_after_auto_expiry_requires_terminal_requery(self):
        self.service.process(self.signal)
        self.exchange.cancel_algo_race_status = 'EXPIRED'
        call_count = len(self.exchange.calls)
        self.service.close(self.signal['signal_id'])
        self.assertEqual(self.row()['status'], 'CLOSED')
        self.assertTrue(self.row()['accounting_complete'])
        self.assertFalse(self.service.halt_path.exists())
        closing_calls = self.exchange.calls[call_count:]
        for index, (method, params) in enumerate(closing_calls):
            if method == 'cancel_algo_order':
                self.assertEqual(closing_calls[index+1], ('query_algo_order', params))
        protection = [o for o in self.service.ledger.orders('testnet', self.signal['signal_id'])
                      if o['kind'] in ('s', 't')]
        self.assertEqual(len(protection), 2)
        self.assertTrue(all(o['status'] == 'EXPIRED' for o in protection))
        self.assertEqual(len(self.exchange.exits()), 1)

    def test_cancel_minus_2011_with_active_algo_cannot_complete_close(self):
        self.service.process(self.signal)
        self.exchange.cancel_algo_race_status = 'NEW'
        with self.assertRaisesRegex(GuardError, 'ORPHAN_PROTECTION_NOT_CANCELED'):
            self.service.close(self.signal['signal_id'])
        self.assertEqual(self.row()['status'], 'CLOSE_UNKNOWN')
        self.assertFalse(self.row().get('accounting_complete', False))
        self.assertTrue(any(a['algoStatus'] == 'NEW' for a in self.exchange.algos.values()))
        self.assertEqual(len(self.exchange.exits()), 1)

    def test_incomplete_fills_are_unknown_and_halt_further_entries(self):
        self.service.process(self.signal)
        self.exchange.trade_override = []
        self.service.close(self.signal['signal_id'])
        row = self.row()
        self.assertEqual(row['status'], 'CLOSE_UNKNOWN')
        self.assertFalse(row['accounting_complete'])
        self.assertIsNone(row['net_pnl_usdt'])
        self.assertIsNone(row['fees_usdt'])
        with self.assertRaisesRegex(GuardError, 'POSITION_OR_UNCERTAINTY_LIMIT'):
            self.service.process({**self.signal, 'signal_id': 'another-plan'})

    def test_delayed_fills_recover_accounting_without_another_exit(self):
        self.service.process(self.signal)
        self.exchange.trade_override = []
        self.service.close(self.signal['signal_id'])
        self.assertEqual(self.row()['status'], 'CLOSE_UNKNOWN')
        first_closed_at = self.row()['closed_at']
        self.assertIsNone(self.row()['net_pnl_usdt'])
        self.now += timedelta(minutes=1)
        self.exchange.trade_override = None
        self.reopen()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'CLOSED')
        self.assertTrue(self.row()['accounting_complete'])
        self.assertEqual(self.row()['closed_at'], first_closed_at)
        self.assertEqual(Decimal(self.row()['net_pnl_usdt']), Decimal('.8995'))
        self.assertEqual(len(self.exchange.exits()), 1)
        self.assertFalse(self.service.halt_path.exists())

    def test_confirmed_flat_accounting_retry_does_not_close_external_new_position(self):
        self.service.process(self.signal)
        self.exchange.trade_override = []
        self.service.close(self.signal['signal_id'])
        self.assertEqual(self.row()['status'], 'CLOSE_UNKNOWN')
        self.assertTrue(self.row()['position_confirmed_zero'])
        self.assertEqual(self.exchange.position, 0)
        self.exchange.position = Decimal('.5')
        self.exchange.algos['external-algo'] = {'clientAlgoId': 'external-algo', 'algoStatus': 'NEW'}
        self.reopen()
        self.service.reconcile()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'HALTED')
        self.assertEqual(self.row()['reason'], 'EXTERNAL_POSITION_CHANGE')
        self.assertEqual(self.exchange.position, Decimal('.5'))
        self.assertEqual(len(self.exchange.exits()), 1)
        self.assertEqual(self.exchange.algos['external-algo']['algoStatus'], 'NEW')
        self.assertTrue(self.service.halt_path.exists())

    def test_confirmed_exit_quantity_prevents_claiming_external_residual_on_restart(self):
        self.service.process(self.signal)
        self.exchange.exit_raises_after_accept = True
        with self.assertRaises(ExchangeError):
            self.service.close(self.signal['signal_id'])
        self.assertEqual(self.exchange.position, 0)
        self.assertFalse(self.row().get('position_confirmed_zero', False))
        # The response was lost, so the ledger has not yet confirmed flat. The
        # queried order's executed quantity must still identify the new exposure.
        self.exchange.position = Decimal('.5')
        self.reopen()
        self.service.reconcile()
        self.assertEqual(self.row()['status'], 'HALTED')
        self.assertEqual(self.row()['reason'], 'EXTERNAL_POSITION_CHANGE')
        self.assertEqual(self.exchange.position, Decimal('.5'))
        self.assertEqual(len(self.exchange.exits()), 1)

    def test_funding_is_bounded_by_actual_fills_when_accounting_recovers_later(self):
        self.service.process(self.signal)
        start = self.now
        first_buy = start+timedelta(seconds=15)
        self.exchange.fills[0]['time'] = int(first_buy.timestamp()*1000)
        self.now = start+timedelta(minutes=1)
        last_sell = self.now
        self.exchange.trade_override = []
        self.exchange.funding = [
            {'symbol': 'BTCUSDT', 'incomeType': 'FUNDING_FEE', 'income': income,
             'asset': 'USDT', 'tranId': identifier, 'time': int(when.timestamp()*1000)}
            for identifier, income, when in (
                (1, '-100', first_buy-timedelta(milliseconds=1)),
                (2, '-.02', first_buy+timedelta(seconds=5)),
                (3, '200', last_sell+timedelta(milliseconds=1)),
            )
        ]
        self.service.close(self.signal['signal_id'])
        self.assertEqual(self.row()['status'], 'CLOSE_UNKNOWN')
        self.assertIsNone(self.row()['net_pnl_usdt'])
        self.now += timedelta(hours=1)
        self.exchange.trade_override = None
        self.reopen()
        self.service.reconcile()
        row = self.row()
        self.assertEqual(row['status'], 'CLOSED')
        self.assertEqual(row['opened_at'], stamp(first_buy))
        self.assertEqual(Decimal(row['funding_usdt']), Decimal('-.02'))
        self.assertEqual(Decimal(row['net_pnl_usdt']), Decimal('.8795'))
        self.assertEqual([record['tranId'] for record in row['funding_records']], [2])
        self.assertEqual(len(self.exchange.exits()), 1)

    def test_missing_fill_time_cannot_report_zero_funding_as_complete_accounting(self):
        self.service.process(self.signal)
        self.exchange.fills[0].pop('time')
        self.exchange.funding = [{'symbol': 'BTCUSDT', 'incomeType': 'FUNDING_FEE',
                                  'income': '-.02', 'asset': 'USDT', 'tranId': 10,
                                  'time': int(self.now.timestamp()*1000)}]
        self.service.close(self.signal['signal_id'])
        row = self.row()
        self.assertEqual(row['status'], 'CLOSE_UNKNOWN')
        self.assertFalse(row['accounting_complete'])
        self.assertIsNone(row['funding_usdt'])
        self.assertIsNone(row['net_pnl_usdt'])

    def test_external_position_increase_cancels_only_owned_algos_and_does_not_close_it(self):
        self.service.process(self.signal)
        owned = set(self.exchange.algos)
        self.exchange.algos['external-algo'] = {'clientAlgoId': 'external-algo', 'algoStatus': 'NEW'}
        self.exchange.position = Decimal('2')
        self.service.reconcile()
        row = self.row()
        self.assertEqual(row['status'], 'HALTED')
        self.assertEqual(row['reason'], 'EXTERNAL_POSITION_CHANGE')
        self.assertTrue(row['own_protection_canceled'])
        self.assertFalse(row['protection_confirmed'])
        self.assertTrue(self.service.halt_path.exists())
        self.assertEqual(self.exchange.position, Decimal('2'))
        self.assertEqual(self.exchange.exits(), [])
        self.assertEqual({p['client_algo_id'] for p in self.exchange.writes('cancel_algo_order')}, owned)
        self.assertEqual(self.exchange.algos['external-algo']['algoStatus'], 'NEW')
        self.reopen()
        self.service.reconcile()
        self.assertEqual(len(self.exchange.writes('cancel_algo_order')), 2)
        self.assertEqual(self.exchange.exits(), [])

    def test_non_usdt_commission_is_not_reported_as_usdt_pnl(self):
        self.service.process(self.signal)
        self.exchange.fills[0]['commissionAsset'] = 'BNB'
        self.service.close(self.signal['signal_id'])
        self.assertFalse(self.row()['accounting_complete'])
        self.assertIsNone(self.row()['net_pnl_usdt'])

    def test_truncated_history_marks_accounting_unknown_instead_of_zero(self):
        self.service.process(self.signal)
        self.exchange.trade_override = [{
            'id': 10000+i, 'orderId': 700, 'side': 'BUY', 'qty': '1', 'symbol': 'BTCUSDT',
            'commission': '.1', 'commissionAsset': 'USDT', 'realizedPnl': '0',
        } for i in range(1000)]
        self.service.close(self.signal['signal_id'])
        self.assertEqual(self.row()['status'], 'CLOSE_UNKNOWN')
        self.assertFalse(self.row()['accounting_complete'])
        self.assertIsNone(self.row()['net_pnl_usdt'])
        with self.assertRaisesRegex(GuardError, 'POSITION_OR_UNCERTAINTY_LIMIT'):
            self.service.process({**self.signal, 'signal_id': 'another-plan'})

    def test_unrelated_orders_do_not_contaminate_pnl(self):
        self.service.process(self.signal)
        self.exchange.fills.append({'id': 900, 'orderId': 700, 'symbol': 'BTCUSDT',
                                    'side': 'SELL', 'qty': '20', 'commission': '10',
                                    'commissionAsset': 'USDT', 'realizedPnl': '9999'})
        self.service.close(self.signal['signal_id'])
        self.assertTrue(self.row()['accounting_complete'])
        self.assertEqual(Decimal(self.row()['net_pnl_usdt']), Decimal('.8995'))
        self.assertEqual(len(self.row()['fills']), 2)

    def test_daily_loss_limit_and_unreconciled_pnl_block_new_entry(self):
        old = {**self.signal, 'signal_id': 'previous-trade'}
        self.service.ledger.claim('testnet', old)
        self.service.ledger.update('testnet', old['signal_id'], status='CLOSED',
                                   closed_at=stamp(self.now), net_pnl_usdt='-20')
        self.assert_guard('DAILY_LOSS_LIMIT')
        self.service.ledger.update('testnet', old['signal_id'], net_pnl_usdt=None)
        self.assert_guard('PNL_NOT_RECONCILED')

    def test_invalid_feed_still_reconciles_existing_exposure(self):
        self.service.process(self.signal)
        self.now += timedelta(hours=24)
        report = self.service.tick(self.directory/'nonexistent-feed.json')
        self.assertEqual(self.row()['status'], 'CLOSED')
        self.assertEqual(report['state'], 'waiting_for_valid_signals')
        self.assertFalse(report['live_trading_supported'])
        self.assertTrue((self.directory/'status.json').is_file())


if __name__ == '__main__':
    unittest.main()
