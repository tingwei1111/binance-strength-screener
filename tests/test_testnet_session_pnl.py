from decimal import Decimal
import unittest

from testnet_session_pnl import build_session_pnl


class SessionPnlTests(unittest.TestCase):
    start = '2026-12-12T02:00:00Z'

    def row(self, status, **fields):
        return dict(mode='testnet', signal_id='plan-a', status=status, created_at=self.start,
                    signal={'source': 'screener', 'symbol': 'BTCUSDT'}, **fields)

    def report(self, *rows):
        return build_session_pnl(rows, started_at=self.start, initial_capital_usdt='100')

    def settled(self):
        return self.row('CLOSED', accounting_complete=True, quantity='2',
                        entry_price='100.05', entry_reference_ask='100',
                        gross_pnl_usdt='1.9', fees_usdt='.20105', funding_usdt='-.01',
                        net_pnl_usdt='1.68895', fills=[
                            dict(side='BUY', price='100', qty='1'),
                            dict(side='BUY', price='100.1', qty='1'),
                            dict(side='SELL', price='101', qty='2')])

    def test_only_session_testnet_screener_claims_included(self):
        # The old plan's closure is in the session, but its claim is earlier.
        old = dict(self.settled(), created_at='2026-12-12T09:59:59+08:00', closed_at=self.start)
        smoke = dict(self.settled(), signal={'source': 'smoke', 'symbol': 'BTCUSDT'})
        flagged = dict(self.settled(), signal={'source': 'screener', 'symbol': 'BTCUSDT', 'test_only': True})
        report = self.report(old, smoke, flagged, dict(self.settled(), mode='paper'))
        self.assertEqual(report['trades'], [])
        self.assertEqual(report['realized_balance_usdt'], '100')
        self.assertEqual(report['net_pnl_usdt'], '0')
        self.assertIsNone(report['settled_entry_slippage_usdt'])

    def test_partial_fills_slippage_already_in_realized_pnl(self):
        row = self.settled()
        report = self.report(row)
        self.assertEqual(self.report(row), report)
        self.assertEqual(report['reconciled_trade_count'], 1)
        self.assertEqual(report['realized_balance_usdt'], '101.68895')
        self.assertEqual(report['settled_fees_usdt'], '0.20105')
        trade = report['trades'][0]
        self.assertEqual(Decimal(trade['entry_slippage_usdt']), Decimal('0.1'))
        self.assertEqual(report['settled_entry_slippage_usdt'], trade['entry_slippage_usdt'])
        self.assertEqual(Decimal(trade['entry_fill_vwap']), Decimal('100.05'))
        self.assertEqual(Decimal(trade['exit_fill_vwap']), Decimal('101'))
        self.assertIsNone(trade['exit_slippage_usdt'])

    def test_missing_benchmark_leaves_valid_net_and_signed_improvement(self):
        row = self.settled()
        del row['entry_reference_ask']
        report = self.report(row)
        self.assertEqual(report['net_pnl_usdt'], '1.68895')
        self.assertIsNone(report['trades'][0]['entry_slippage_usdt'])
        self.assertIsNone(report['settled_entry_slippage_usdt'])
        better = self.report(dict(row, entry_reference_ask='100.15'))
        self.assertEqual(Decimal(better['settled_entry_slippage_usdt']), Decimal('-.20'))

    def test_unsettled_accounting_never_becomes_zero_or_changes_closed_total(self):
        for second in (self.row('OPEN', quantity='1', entry_price='100'),
                       self.row('CLOSE_UNKNOWN', position_confirmed_zero=True),
                       dict(self.settled(), accounting_complete=False),
                       dict(self.settled(), net_pnl_usdt=None),
                       dict(self.settled(), gross_pnl_usdt='1.8')):
            report = self.report(self.settled(), dict(second, signal_id='plan-b'))
            self.assertIsNone(report['realized_balance_usdt'])
            self.assertIsNone(report['net_pnl_usdt'])
            self.assertEqual(report['settled_balance_usdt'], '101.68895')
            self.assertEqual(report['unsettled_count'], 1)

    def test_rejected_and_unfilled_orders_are_not_trades(self):
        report = self.report(self.row('REJECTED'), dict(self.row('NO_FILL'), signal_id='plan-b'))
        self.assertEqual(report['no_trade_count'], 2)
        self.assertEqual(report['unsettled_count'], 0)
        self.assertEqual(report['reconciled_trade_count'], 0)
        self.assertIsNone(report['trades'][0]['net_pnl_usdt'])
        self.assertEqual(report['realized_balance_usdt'], '100')
