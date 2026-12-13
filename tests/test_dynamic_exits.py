"""Worked V2.20 examples. All bars, receipts and funding events are synthetic."""
from copy import deepcopy
import json
import unittest

from dynamic_exits import replay_exits
from research_accounting import BAR_MS as BAR, DAY_MS as DAY, evaluate_exit


def bar(i, op=100, high=101, low=99, close=100):
    at = DAY + i * BAR
    return dict(open_time=at, close_time=at + BAR - 1, open=op, high=high, low=low, close=close)


def funding(i, rate='.01'):
    return dict(fundingTime=DAY+i*BAR, symbol='TESTUSDT', fundingRate=rate, markPrice='100')


class DynamicExits(unittest.TestCase):
    def setUp(self):
        self.row = dict(simulated_entry_price='100', initial_stop='90', reference_ask='99.9',
                        symbol='TESTUSDT')
        self.warmup = [bar(i) for i in range(-15, 0)]
        self.bars = [bar(i) for i in range(DAY//BAR + 1)]
        self.sample = dict(bars=self.bars, funding=[], funding_checked=True)

    def replay(self, offset=0):
        result = replay_exits(self.row, self.sample, DAY+offset, self.warmup)
        json.dumps(result, allow_nan=False)
        return result

    def test_control_matches_reference_and_preserves_all_inputs(self):
        self.bars[1] = bar(1, high=112)
        self.sample['funding'] = [funding(1, '.001')]
        original = deepcopy((self.row, self.sample, self.warmup))
        reference = evaluate_exit(entry_ms=DAY, entry_price=100, initial_stop=90,
                                  symbol='TESTUSDT', bars=self.bars, funding=self.sample['funding'])
        actual = self.replay()['fixed_1r']
        self.assertEqual({k: actual[k] for k in reference}, reference)
        self.assertAlmostEqual(actual['net_r'], .963)
        self.assertAlmostEqual(actual['stress_r'], .926)
        self.assertEqual((self.row, self.sample, self.warmup), original)

    def test_half_remaining_pays_boundary_funding_only_on_its_own_quantity(self):
        self.bars[1] = bar(1, high=111)
        self.bars[2] = bar(2, high=121)
        self.sample['funding'] = [funding(0), funding(1), funding(2, '.005'), funding(3)]
        result = self.replay()
        self.assertAlmostEqual(result['fixed_1r']['funding_r'], .1)
        split = result['scale_out']
        self.assertEqual(split['exit_reason'], 'SCALE_1R_2R')
        self.assertEqual([leg['exit_price'] for leg in split['legs']], [110, 120])
        self.assertEqual([leg['fraction'] for leg in split['legs']], [.5, .5])
        # Entry 100, mean sale 115. Funding 1 on the full unit and 0.25 on the remainder.
        for key, expected in dict(gross_r=1.5, fees_r=.01075, exit_slippage_r=.01725,
                                  funding_r=.125, net_r=1.347, stress_r=1.309).items():
            self.assertAlmostEqual(split[key], expected)

    def test_split_retains_original_stop_after_first_target(self):
        self.bars[1] = bar(1, high=112)
        self.bars[2] = bar(2, low=94)
        self.bars[3] = bar(3, low=89)
        split = self.replay()['scale_out']
        self.assertEqual(split['exit_reason'], 'SCALE_1R_STOP')
        self.assertEqual(split['exit_ms'], DAY+4*BAR)
        self.assertEqual(split['gross_r'], 0)
        self.assertAlmostEqual(split['net_r'], -.025)

    def test_trail_valid_only_next_bar_and_uses_wilder_update(self):
        # 14 TRs of 2 followed by TR of 12. The new stop is 110 - 2 * 38/14.
        # The low of 98 is before this stop can become effective.
        self.bars[0] = bar(0, 100, 110, 98, 109)
        self.bars[1] = bar(1, 109, 109, 104, 106)
        atr = self.replay()['atr_trail']
        self.assertEqual(atr['initial_atr'], 2)
        self.assertEqual(atr['activation_ms'], DAY + BAR)
        self.assertEqual(atr['stop_updates'][0]['effective_ms'], DAY + BAR)
        self.assertEqual(atr['exit_ms'], DAY + 2*BAR)
        self.assertEqual(atr['exit_reason'], 'TRAILING_STOP')
        self.assertAlmostEqual(atr['exit_price'], 104.57142857142857)
        self.assertAlmostEqual(atr['net_r'], .4312285714285714)
        self.bars[2] = bar(2, 111, 170, 91, 130)
        self.assertEqual(self.replay()['atr_trail'], atr)

    def test_gap_through_trail_and_no_profit_cap(self):
        self.bars[0] = bar(0, 100, 130, 99, 130)
        self.bars[1] = bar(1, 130, 131, 129, 130)
        self.bars[2] = bar(2, 121, 125, 120, 123)
        atr = self.replay()['atr_trail']
        self.assertEqual(atr['exit_ms'], DAY + 3*BAR)
        self.assertEqual(atr['exit_price'], 121)
        self.assertGreater(atr['gross_r'], 2)
        levels = [change['stop'] for change in atr['stop_updates']]
        self.assertGreater(len(levels), 1)
        self.assertEqual(levels, sorted(set(levels)))

    def test_partial_entry_only_uses_close_for_next_true_range(self):
        self.bars[0] = bar(0, 100, 109, 91, 105)
        self.bars[1] = bar(1, 109, 111, 108, 110)
        atr = self.replay(1)['atr_trail']
        # Entry candle range 18 is excluded. Next TR is 111 - 105 = 6.
        self.assertAlmostEqual(atr['stop_updates'][0]['atr'], 32/14)
        self.assertEqual(atr['stop_updates'][0]['peak'], 111)
        self.assertEqual(atr['activation_ms'], DAY + 2*BAR)
        self.bars[0] = bar(0, 100, 110, 91, 105)
        for result in self.replay(1).values():
            self.assertTrue(result['ambiguous'])
            self.assertIsNone(result['net_r'])
            self.assertIsNone(result['stress_r'])

    def test_hold_end_owns_boundary_funding_and_no_path_extrapolation(self):
        self.sample['funding'] = [funding(DAY//BAR), funding(DAY//BAR+1)]
        self.bars[-1] = bar(DAY//BAR, high=124)
        for result in self.replay().values():
            self.assertEqual(result['exit_reason'], 'TIME_24H')
            self.assertEqual(result['exit_ms'], 2*DAY)
            self.assertAlmostEqual(result['funding_r'], .1)
            self.assertAlmostEqual(result['net_r'], -.125)
        self.bars[1] = bar(1, low=89)
        self.bars.pop(280)
        with self.assertRaisesRegex(ValueError, 'INCOMPLETE'):
            self.replay()

    def test_stops_before_activation_share_the_same_gap_loss(self):
        self.bars[1] = bar(1, 88, 90, 87, 88)
        for result in self.replay().values():
            self.assertEqual(result['exit_reason'], 'STOP')
            self.assertEqual(result['exit_price'], 88)
            self.assertEqual(result['gross_r'], -1.2)

    def test_unclear_funding_in_trailing_stop_bar_and_second_leg(self):
        self.bars[0] = bar(0, 100, 110, 98, 109)
        self.bars[1] = bar(1, 109, 109, 89, 100)
        self.sample['funding'] = [dict(funding(2), fundingTime=DAY+2*BAR-1)]
        result = self.replay()
        self.assertFalse(result['fixed_1r']['ambiguous'])
        for name in ('atr_trail', 'scale_out'):
            self.assertEqual(result[name]['ambiguity_reason'], 'exit_and_funding_order_unknown')
            self.assertIsNone(result[name]['net_r'])
            self.assertIsNone(result[name]['stress_r'])

    def test_same_bar_stop_and_target_have_no_performance_value(self):
        self.bars[0] = bar(0, high=123, low=89)
        for result in self.replay().values():
            self.assertTrue(result['ambiguous'])
            self.assertIsNone(result['gross_r'])
            self.assertIsNone(result['net_r'])
            self.assertIsNone(result['stress_r'])

    def test_missing_funding_verification_or_premature_cutoff_rejects_all_arms(self):
        without_proof = dict(self.sample)
        del without_proof['funding_checked']
        with self.assertRaisesRegex(ValueError, 'UNVERIFIED'):
            replay_exits(self.row, without_proof, DAY, self.warmup)
        for changes, code in ((dict(funding_checked=False), 'UNVERIFIED'),
                              (dict(funding=[funding(1)] * 1000), 'TRUNCATED'),
                              (dict(through_ms=2*DAY-1), 'HORIZON_PENDING')):
            with self.subTest(code=code), self.assertRaisesRegex(ValueError, code):
                replay_exits(self.row, dict(self.sample, **changes), DAY, self.warmup)

    def test_missing_warmup_never_substitutes_entry_bars(self):
        self.warmup = self.warmup[1:]
        for warmup in (None, self.warmup):
            r = replay_exits(self.row, self.sample, DAY, warmup)
            self.assertIsNone(r['atr_trail']['net_r'])
            self.assertEqual(r['atr_trail']['ambiguity_reason'], 'atr_warmup_missing')
            self.assertIsNotNone(r['fixed_1r']['net_r'])
            self.assertIsNotNone(r['scale_out']['net_r'])
        self.warmup.append(self.bars[0])
        with self.assertRaisesRegex(ValueError, 'INCOMPLETE'):
            self.replay()
