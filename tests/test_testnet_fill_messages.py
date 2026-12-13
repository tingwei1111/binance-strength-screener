import unittest

from testnet_fill_messages import format_fill_message


class TestnetFillMessagesTests(unittest.TestCase):
    def setUp(self):
        self.entry = {
            'kind': 'entry', 'symbol': 'BTCUSDT', 'quantity': '0.00500',
            'entry_fill_vwap': '100.1', 'occurred_at': '2026-12-12T02:09:32Z',
            'time_basis': 'receipt', 'partial_fill': False,
        }
        self.close = {
            **self.entry, 'kind': 'close', 'time_basis': 'fill', 'exit_fill_vwap': '102.1',
            'gross_pnl_usdt': '0.010', 'fees_usdt': '0.002', 'funding_usdt': '-0.001',
            'entry_slippage_usdt': '0.0030', 'net_pnl_usdt': '0.00700',
            'initial_capital_usdt': '100.00', 'balance_usdt': '100.00700',
        }

    def test_actual_entry_receipt_in_local_time_and_partial_qty(self):
        result = format_fill_message(dict(self.entry, partial_fill=True, symbol='<BTC&>USDT'))
        self.assertIn('進場部分成交', result)
        self.assertIn('<code>&lt;BTC&amp;&gt;USDT</code>', result)
        self.assertIn('已成交數量 0.005', result)
        self.assertIn('進場成交均價 100.1 USDT', result)
        self.assertIn('成交回報時間（台北） 2026-12-12 10:09:32', result)
        self.assertNotIn('淨損益', result)

    def test_close_displays_actual_fills_net_fees_funding_and_balance(self):
        result = format_fill_message(self.close)
        for expected in ('平倉已結算', '淨損益 +0.007 USDT', '餘額 100.007 USDT',
                         '起始本金 100 USDT', '毛損益 +0.01 USDT', '手續費 0.002 USDT',
                         '資金費收支 -0.001 USDT', '滑價成本 +0.003 USDT', '已反映進出場滑價',
                         '平倉成交均價 102.1 USDT', '成交時間（台北） 2026-12-12 10:09:32'):
            self.assertIn(expected, result)

    def test_delayed_close_preserves_both_historical_and_latest_balance(self):
        result = format_fill_message(dict(self.close, latest_settled_balance_usdt='99.1250'))
        self.assertIn('平倉後餘額 100.007 USDT', result)
        self.assertIn('最新帳本已結算餘額 99.125 USDT', result)
        self.assertLess(result.index('平倉後餘額'), result.index('最新帳本已結算餘額'))

    def test_equivalent_or_unavailable_latest_balance_shows_only_close_balance(self):
        for latest in ('100.00700000', None):
            with self.subTest(latest=latest):
                result = format_fill_message(dict(self.close, latest_settled_balance_usdt=latest))
                self.assertIn('平倉後餘額 100.007 USDT', result)
                self.assertNotIn('最新帳本已結算餘額', result)

    def test_loss_and_unknown_benchmarks_do_not_become_zero(self):
        result = format_fill_message(dict(
            self.close, gross_pnl_usdt='-0.070', net_pnl_usdt='-0.073',
            balance_usdt='99.927', entry_slippage_usdt=None, exit_fill_vwap=None,
            occurred_at='invalid <b>date</b>',
        ))
        for expected in ('淨損益 -0.073 USDT', '平倉後餘額 99.927 USDT', '平倉成交均價 待核對', '時間待核對'):
            self.assertIn(expected, result)
        self.assertNotIn('滑價成本', result)
        self.assertNotIn('<b>date</b>', result)

    def test_missing_close_amounts_and_unfilled_entries_are_rejected(self):
        for key in ('net_pnl_usdt', 'balance_usdt', 'fees_usdt', 'funding_usdt'):
            with self.subTest(key=key), self.assertRaises(ValueError):
                format_fill_message(dict(self.close, **{key: None}))
        with self.assertRaises(ValueError):
            format_fill_message(dict(self.entry, quantity='0'))
        with self.assertRaises(ValueError):
            format_fill_message(dict(self.entry, kind='submitted'))
