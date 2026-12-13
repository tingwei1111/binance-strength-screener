"""Deterministic, offline matched exits and conservative ambiguity checks."""
from copy import deepcopy
from datetime import datetime, timezone
import json
import unittest

from exit_comparison import BANDS, POLICIES, compare_exits
from research_experiment import attach_experiment
from strategy_research import BAR_MS, HORIZON_MS, replay


class MatchedExitTests(unittest.TestCase):
    start = 1788912000000 // BAR_MS * BAR_MS

    def sample(self, name='A', *, offset=0, stop=90.):
        at = datetime.fromtimestamp((self.start + offset) / 1000, timezone.utc)
        row = dict(candidate_id=name, symbol=name + 'USDT',
                   quote_observed_utc=at.isoformat(), simulated_entry_price=100.,
                   initial_stop=stop, strategy_version='2.12.0')
        bars = [dict(open_time=t, close_time=t + BAR_MS - 1, open=100.,
                     high=100.5, low=99.5, close=100.)
                for t in range(self.start, self.start + HORIZON_MS + offset, BAR_MS)]
        return dict(row=row, bars=bars, funding=[])

    def event(self, bar_number, rate=.01):
        return dict(fundingTime=self.start + BAR_MS * bar_number, markPrice=100., fundingRate=rate)

    def test_regular_and_special_funding_can_settle_at_the_same_instant(self):
        sample = self.sample()
        sample['funding'] = [dict(self.event(1), rateType='REGULAR'),
                             dict(self.event(1, -.002), rateType='SPECIAL')]
        result = compare_exits([sample])['trades'][0]['policies']['1R']
        self.assertAlmostEqual(result['funding_r'], .08)
        sample['funding'].append(sample['funding'][1])
        with self.assertRaisesRegex(ValueError, 'DUPLICATE_FUNDING'):
            compare_exits([sample])

    def test_legacy_one_r_parity_and_no_input_mutation(self):
        for high, low, opening in [(110., 99., 100.), (103., 90., 100.),
                                   (100., 86., 87.), (111., 89., 100.), (101., 99., 100.)]:
            with self.subTest(high=high, low=low):
                s = self.sample(offset=1000)
                s['row'].update(strategy_config_hash='a'*64,
                                execution_model_version='perpetual-quantity-depth-v2',
                                timing_plan={'timing_version': 'timing-v3'})
                s['row'] = attach_experiment(s['row'])
                s['bars'][1].update(high=high, low=low, open=opening)
                s['funding'] = [self.event(0), self.event(1, -.001), self.event(2), self.event(3)]
                original = deepcopy(s)
                before = replay(**s, now_ms=self.start + HORIZON_MS + BAR_MS)
                report = compare_exits([s])
                after = report['trades'][0]['policies']['1R']
                for key in ('exit_ms', 'exit_reason', 'execution_ambiguous'):
                    self.assertEqual(before[key], after[key])
                for key in ('gross_r', 'fees_r', 'exit_slippage_r', 'funding_r', 'net_r'):
                    self.assertAlmostEqual(before[key], after[key])
                self.assertEqual(s, original)
                self.assertEqual(report['experiment_id'], s['row']['experiment_id'])
                self.assertFalse(report['promotion_allowed'])
                json.dumps(report, allow_nan=False)

    def test_split_activates_next_bar_and_prorates_all_costs(self):
        s = self.sample()
        s['bars'][0].update(high=111., low=91., close=110.)
        # Both lows are below the new stop, yet neither can trigger it
        # retroactively. The third bar gaps through the trailing stop at 115.
        s['bars'][1].update(open=110., high=125., low=102., close=120.)
        s['bars'][2].update(open=112., high=113., low=99., close=101.)
        s['funding'] = [self.event(0), self.event(1), self.event(2),
                        self.event(3, -.005), self.event(4)]
        report = compare_exits([s])
        policies = report['trades'][0]['policies']
        self.assertEqual([policies[k]['gross_r'] for k in ('1R', '1.5R', '2R')], [1., 1.5, 2.])
        tail = policies['half_trail']
        self.assertEqual(tail['exit_reason'], 'TRAIL_STOP')
        self.assertEqual([leg['price'] for leg in tail['legs']], [110., 112.])
        self.assertEqual(tail['exit_ms'], self.start + 3 * BAR_MS)
        self.assertAlmostEqual(tail['gross_r'], 1.1)
        self.assertAlmostEqual(tail['fees_r'], 211 * .0005 / 10)
        self.assertAlmostEqual(tail['exit_slippage_r'], 111 * .0015 / 10)
        self.assertAlmostEqual(tail['funding_r'], .1 + .05 - .025)
        self.assertAlmostEqual(tail['net_r'], tail['gross_r'] - tail['cost_r'])
        self.assertEqual(report['common_n'], 1)
        self.assertIsNone(report['common']['half_trail']['profit_factor'])

    def test_partial_on_last_bar_and_24h_ceil(self):
        s = self.sample(offset=1000)
        s['bars'][-1].update(high=112., close=106.)
        result = compare_exits([s])['trades'][0]['policies']['half_trail']
        self.assertEqual(result['exit_ms'], self.start + HORIZON_MS + BAR_MS)
        self.assertEqual([leg['reason'] for leg in result['legs']], ['HALF_1R', 'TIME_24H'])
        self.assertAlmostEqual(result['gross_r'], .8)

    def test_ambiguity_for_one_policy_excludes_same_signal_for_all(self):
        one, two, three = self.sample(), self.sample('B'), self.sample('C', offset=1)
        one['bars'][0].update(high=111.)
        one['bars'][1].update(high=116., low=89.)
        three['bars'][0].update(high=111.)
        result = compare_exits([three, two, one])
        self.assertEqual((result['n'], result['common_n'], result['ambiguous_n']), (3, 1, 2))
        for key in POLICIES:
            self.assertEqual(result['common'][key]['n'], 1)
            self.assertEqual(result['all_stop_first'][key]['n'], 3)
        self.assertEqual(result['all_stop_first']['1R']['ambiguous_n'], 1)
        self.assertEqual(result['all_stop_first']['1.5R']['ambiguous_n'], 1)
        self.assertEqual(result['trades'][0]['policies']['1.5R']['exit_reason'], 'STOP')
        self.assertEqual(result, compare_exits([one, two, three]))

    def test_cost_bands_are_frozen_before_outcomes_and_funding(self):
        samples = [self.sample(str(i), stop=stop) for i, stop in enumerate((97.5, 98.75, 99.))]
        samples[0]['funding'] = [self.event(1, .5)]
        samples[1]['bars'][1].update(high=103.)
        samples[2]['bars'][1].update(low=98.)
        result = compare_exits(samples)
        self.assertEqual(tuple(t['cost_band'] for t in result['trades']), BANDS)
        for band in BANDS:
            self.assertEqual(result['cost_bands'][band]['1R']['n'], 1)
        stats = result['common']['1R']
        values = [t['policies']['1R']['net_r'] for t in result['trades']]
        self.assertEqual(stats['wins'], 1)
        self.assertAlmostEqual(stats['mean_net_r'], sum(values)/3)
        self.assertAlmostEqual(stats['profit_factor'], values[1] / -(values[0] + values[2]))
        self.assertEqual(stats['mean_delta_vs_1r'], 0)
        self.assertAlmostEqual(values[2], -1.248)

    def test_paired_weeks_do_not_count_symbols_as_independent_weeks(self):
        from exit_comparison import weekly_deltas
        def point(day, delta):
            outcomes = {key: {'net_r': delta if key != '1R' else 0.} for key in POLICIES}
            return dict(ambiguous=False, entry_ms=day*86400000, policies=outcomes)
        data = [point(4, 1.), point(5, 1.), point(11, -1.), dict(point(18, 5.), ambiguous=True)]
        result = weekly_deltas(data)
        self.assertEqual(result['nonempty_utc_weeks'], 2)
        self.assertEqual(result['percentile_95']['2R'], [-1., 1.])
        self.assertEqual(weekly_deltas(data[:2])['percentile_95'], {})

    def test_duplicate_signal_and_mixed_inputs_rejected(self):
        a, b = self.sample(), self.sample('B')
        with self.assertRaisesRegex(ValueError, 'DUPLICATE_SIGNAL'):
            compare_exits([a, a])
        b['row']['strategy_version'] = '2.13.0'
        with self.assertRaisesRegex(ValueError, 'MIXED_EXPERIMENTS'):
            compare_exits([a, b])
        b['row'].pop('strategy_version')
        b['row']['experiment_id'] = 'unverified'
        with self.assertRaisesRegex(ValueError, 'INVALID_REPLAY_EXPERIMENT'):
            compare_exits([b])

    def test_incomplete_and_invalid_market_data_fail_even_after_early_exit(self):
        cases = [
            lambda s: s['bars'].pop(),
            lambda s: s['bars'].append(s['bars'][0]),
            lambda s: s['bars'][-1].update(close_time=1),
            lambda s: s['bars'][-1].update(high=float('nan')),
            lambda s: s['bars'][-1].update(high=99.),
            lambda s: s['row'].update(initial_stop=100.),
            lambda s: s['row'].update(simulated_entry_price=float('inf')),
            lambda s: s.update(funding=[self.event(7, float('nan'))]),
            lambda s: s.update(funding=[self.event(1)]*2),
            lambda s: s.update(funding_checked=False),
            lambda s: s.update(through_ms=self.start + HORIZON_MS - 1),
            lambda s: s.pop('funding'),
        ]
        for i, mutate in enumerate(cases):
            with self.subTest(case=i):
                s = self.sample()
                s['bars'][0].update(high=125.)
                mutate(s)
                with self.assertRaisesRegex(ValueError, r'sample\[0\]'):
                    compare_exits([s])

    def test_no_data_does_not_imply_zero_return(self):
        result = compare_exits([])
        self.assertEqual(result['common_n'], 0)
        for stats in result['common'].values():
            self.assertIsNone(stats['mean_net_r'])
            self.assertIsNone(stats['sum_net_r'])
            self.assertIsNone(stats['profit_factor'])


if __name__ == '__main__':
    unittest.main()
