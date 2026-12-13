"""Pure 5m V2.18 cash-flow tests. No downloader or account access."""
import unittest
from decimal import Decimal

from research_accounting import BAR_MS as BAR, DAY_MS as DAY, evaluate_exit, settle_exit, horizon_ms
from top50_paired_exits import _funding


def bar(at, o=100, h=101, l=99, c=100):
    return dict(open_time=at, close_time=at+BAR-1, open=o, high=h, low=l, close=c)


def event(at, rate='0.001', kind='REGULAR'):
    return dict(symbol='TESTUSDT', fundingTime=at, fundingRate=rate,
                markPrice='110', rateType=kind)


class AccountingTests(unittest.TestCase):
    def setUp(self):
        self.bars = [bar(t) for t in range(0, DAY + BAR, BAR)]
        self.args = dict(entry_ms=0, entry_price=100, initial_stop=90, bars=self.bars, funding=[])

    def score(self, **more):
        return evaluate_exit(**{**self.args, **more})

    def test_target_funding_interval_and_cost_stress(self):
        self.bars[1] = bar(BAR, h=111)
        self.args['funding'] = [event(0), event(BAR), event(2*BAR), event(3*BAR)]
        one = self.score()
        self.assertEqual(one['exit_reason'], 'TARGET_1R')
        self.assertEqual(one['exit_ms'], 2*BAR)
        self.assertAlmostEqual(one['funding_r'], .011)
        self.assertAlmostEqual(one['net_r'], .962)
        stress = self.score(fee_rate=.001, slippage=.003)
        self.assertEqual(one['funding_r'], stress['funding_r'])
        self.assertAlmostEqual(stress['net_r'], one['net_r'] - one['fees_r'] - one['exit_slippage_r'])

    def test_horizon_includes_funding_unless_touched(self):
        self.args['funding'] = [event(DAY)]
        timed = self.score()
        self.assertEqual(timed['exit_reason'], 'TIME_24H')
        self.assertAlmostEqual(timed['funding_r'], .011)
        self.bars[-2] = bar(DAY-BAR, h=111)
        touched = self.score()
        self.assertEqual(touched['exit_reason'], 'TARGET_1R')
        self.assertEqual(touched['funding_r'], 0)

    def test_short_receives_funding_and_prices_stop_gap(self):
        self.bars[1] = bar(BAR, o=112, h=115, l=108, c=109)
        result = self.score(initial_stop=110, side=-1, funding=[event(BAR)])
        self.assertEqual(result['exit_price'], 112)
        self.assertEqual(result['exit_reason'], 'STOP')
        self.assertAlmostEqual(result['funding_r'], -.011)
        self.assertAlmostEqual(result['gross_r'], -1.2)

    def test_ambiguous_funding_and_bar_order_withhold_returns(self):
        self.bars[0] = bar(0, h=111)
        result = self.score(funding=[event(BAR-1)])
        self.assertEqual(result['ambiguity_reason'], 'exit_and_funding_order_unknown')
        self.assertIsNone(result['net_r'])
        self.assertFalse(self.score(funding=[event(BAR-1, '0')])['ambiguous'])
        self.assertTrue(self.score(entry_ms=1)['ambiguous'])
        self.bars[0] = bar(0, h=111, l=89)
        self.assertTrue(self.score()['ambiguous'])
        self.assertIsNone(self.score()['net_r'])

    def test_special_and_regular_same_time_but_never_duplicate_rate_type(self):
        payments = [event(BAR), event(BAR, '-.0003', 'SPECIAL')]
        checked = _funding(payments, 'TESTUSDT', 0, DAY)
        self.assertAlmostEqual(self.score(funding=checked)['funding_r'], .0077)
        with self.assertRaisesRegex(ValueError, 'DUPLICATE'):
            self.score(funding=payments+payments)
        with self.assertRaisesRegex(ValueError, 'DUPLICATE'):
            _funding(payments+payments, 'TESTUSDT', 0, DAY)

    def test_complete_24h_coverage_is_required_even_after_an_early_exit(self):
        self.bars[1] = bar(BAR, h=111)
        self.assertEqual(horizon_ms(1), DAY+BAR)
        self.assertEqual(self.score(entry_ms=1)['net_r'], .973)
        with self.assertRaisesRegex(ValueError, 'INCOMPLETE'):
            self.score(entry_ms=1, bars=self.bars[:-1])
        with self.assertRaisesRegex(ValueError, 'INCOMPLETE'):
            self.score(bars=self.bars[:2])
        # Early settlement is still needed for slot reservations in prospective studies.
        result = settle_exit(entry_ms=0, entry_price=100, initial_stop=90, target_price=110,
                             quantity=1, bars=self.bars[:2], funding=[], through_ms=2*BAR)
        self.assertEqual(result.net, Decimal('9.73'))


if __name__ == '__main__':
    unittest.main()
