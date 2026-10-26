import unittest

from scripts.backtest_early_warning import BAR, HOUR, anchor, convert, evaluate


def bars(count=12):
    return [[i*BAR, '100', '103', '98', '101', '1', (i+1)*BAR-1, '100', 1, '.5', '50']
            for i in range(count)]


class EarlyWarningBacktestTests(unittest.TestCase):
    def test_anchor_does_not_backdate_to_signal_candle(self):
        self.assertEqual(anchor('1970-01-01T00:00:40+00:00'), BAR)

    def test_pending_never_becomes_zero(self):
        self.assertEqual(evaluate(0, HOUR, 1, HOUR-1, [], [])['status'], 'pending_horizon')
        self.assertEqual(evaluate(BAR, HOUR, 1, 0, [], [])['status'], 'pending_reference')

    def test_expiry_before_reference(self):
        self.assertEqual(evaluate(HOUR, HOUR, 1, 3*HOUR, bars(), bars())['status'], 'expired_before_reference')

    def test_gap_and_duplicate_rejected(self):
        self.assertEqual(evaluate(0, HOUR, 1, HOUR, bars()[1:], bars())['status'], 'missing_data')
        with self.assertRaises(ValueError): convert(bars()+bars()[:1], HOUR)

    def test_no_future_or_unclosed_bar_in_outcome(self):
        raw = bars(13)
        raw[-1][2] = '9999999'
        result = evaluate(0, HOUR, 1, HOUR, raw, bars())
        self.assertAlmostEqual(result['mfe_pct'], 3.)
        self.assertAlmostEqual(result['mae_pct'], -2.)

    def test_fee_slippage_and_funding(self):
        events = [dict(fundingTime=HOUR, markPrice='100', fundingRate='.001')]
        result = evaluate(0, HOUR, 1, HOUR, bars(), bars(), events)
        entry, exit_fill = 100*1.0015, 101*.9985
        expected = (exit_fill-entry-(entry+exit_fill)*.0005-.1)/entry*100
        self.assertAlmostEqual(result['net_pct'], expected)
        self.assertAlmostEqual(result['excess_btc_pp'], 0.)

    def test_missing_funding_keeps_price_but_excludes_net(self):
        result = evaluate(0, HOUR, 1, HOUR, bars(), bars(), [])
        self.assertEqual(result['status'], 'complete')
        self.assertEqual(result['net_status'], 'missing_funding')
        self.assertIsNone(result['net_pct'])


if __name__ == '__main__':
    unittest.main()
