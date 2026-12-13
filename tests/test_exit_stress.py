"""V2.15 tests use generated OHLC paths and independently calculated costs."""
from datetime import datetime
import json
import unittest

from exit_comparison import POLICIES, compare_exits
from strategy_research import BAR_MS, HORIZON_MS


def sample(name='a', symbol='BTCUSDT', start='2026-02-01T00:00:00+00:00', stop=90.):
    first = int(datetime.fromisoformat(start).timestamp() * 1000)
    bars = [
        dict(open_time=t, close_time=t + BAR_MS - 1, open=100., high=100.1,
             low=99.9, close=100.)
        for t in range(first, first + HORIZON_MS, BAR_MS)
    ]
    return {
        'row': dict(candidate_id=name, symbol=symbol, quote_observed_utc=start,
                    simulated_entry_price=100., initial_stop=stop, strategy_version='2.12.0'),
        'bars': bars, 'funding': [],
    }


class ExitStressTests(unittest.TestCase):
    def test_fee_and_slippage_shock_preserves_historical_funding_and_fill(self):
        data = sample()
        data['bars'][0].update(high=110., close=110.)
        data['bars'][1].update(open=110., high=120., low=109., close=120.)
        data['bars'][2].update(open=108., high=110., low=100., close=101.)
        data['funding'] = [
            dict(fundingTime=data['bars'][i]['open_time'], fundingRate=rate, markPrice=100.)
            for i, rate in ((1, .01), (2, -.005))
        ]
        report = compare_exits([data])
        shock = report['stress']
        self.assertFalse(shock['promotion_allowed'])
        self.assertEqual(tuple(report['trades'][0]['policies']), tuple(POLICIES))
        for policy in POLICIES:
            self.assertEqual(shock['costs']['1x'][policy]['mean_net_r'],
                             report['common'][policy]['mean_net_r'])
        for factor in (1, 1.5, 2):
            costs = shock['costs'][f'{factor}x']
            expected = 1 - .1 - factor * (.0005 * 210 + .0015 * 110) / 10
            self.assertAlmostEqual(costs['1R']['mean_net_r'], expected)
            half = .9 - .075 - factor * (.0005 * 209 + .0015 * 109) / 10
            self.assertAlmostEqual(costs['half_trail']['mean_net_r'], half)
            self.assertAlmostEqual(costs['half_trail']['mean_delta_vs_1r'], half - expected)

    def test_month_is_utc_entry_and_leave_one_out_groups_are_disjoint(self):
        jan = sample(start='2026-02-01T07:55:00+08:00')
        jan['bars'][1].update(high=120.)
        feb = sample('b', 'ETHUSDT')
        feb['bars'][0].update(low=85.)
        extra = sample('c')
        report = compare_exits([extra, feb, jan])
        stress = report['stress']
        months, coins = stress['by_month'], stress['by_symbol']
        self.assertEqual(list(months), ['2026-01', '2026-02'])
        self.assertEqual(months['2026-01']['only'], months['2026-02']['without'])
        self.assertEqual(months['2026-01']['only']['1R']['n'], 1)
        self.assertEqual(coins['BTCUSDT']['only']['1R']['n'], 2)
        self.assertEqual(coins['BTCUSDT']['without'], coins['ETHUSDT']['only'])
        self.assertEqual(coins['ETHUSDT']['only']['1R']['win_rate'], 0.)
        self.assertEqual(coins['BTCUSDT']['only']['1R']['win_rate'], .5)
        self.assertEqual(stress, compare_exits([feb, jan, extra])['stress'])

    def test_removing_dominant_group_keeps_small_returns_and_wins(self):
        loss = sample()
        loss['funding'] = [dict(fundingTime=loss['bars'][1]['open_time'],
                                fundingRate=1e16, markPrice=100.)]
        win = sample('b', 'ETHUSDT')
        win['bars'][0].update(high=110.)
        report = compare_exits([loss, win])
        coins = report['stress']['by_symbol']
        self.assertEqual(coins['BTCUSDT']['without'], coins['ETHUSDT']['only'])
        self.assertEqual(coins['BTCUSDT']['without']['1R']['win_rate'], 1.)
        month = report['stress']['by_month']['2026-02']
        self.assertIsNone(month['without']['1R']['mean_net_r'])
        self.assertIsNone(month['without']['1R']['win_rate'])

    def test_skip_is_zero_per_opportunity_and_selection_precedes_cost_shock(self):
        keep = sample(stop=98.75)  # 0.25 / 1.25 = 0.20R
        keep['funding'] = [dict(fundingTime=keep['bars'][1]['open_time'],
                                fundingRate=.05, markPrice=100.)]
        skip = sample('b', stop=99.)
        skip['bars'][0].update(high=104.)
        report = compare_exits([keep, skip])
        stress = report['stress']
        self.assertEqual(list(stress['cost_caps']), ['0.10', '0.15', '0.20', '0.25', '0.30'])
        capped = stress['cost_caps']['0.20']
        self.assertEqual((capped['retained_n'], capped['retention_pct']), (1, 50.))
        for factor in (1, 1.5, 2):
            kept = capped['costs'][f'{factor}x']['1R']
            self.assertAlmostEqual(kept['mean_net_r'], -4 - .2 * factor)
            self.assertAlmostEqual(kept['net_r_per_opportunity'], (-4 - .2 * factor) / 2)
            self.assertAlmostEqual(kept['delta_vs_all_1r_per_opportunity'],
                                   kept['net_r_per_opportunity']
                                   - stress['costs'][f'{factor}x']['1R']['mean_net_r'])
        skipped = stress['cost_caps']['0.10']['costs']['1x']['1R']
        self.assertIsNone(skipped['mean_net_r'])
        self.assertEqual(skipped['net_r_per_opportunity'], 0.)
        self.assertEqual(stress['cost_caps']['0.25']['retained_n'], 2)

    def test_neighbors_use_actual_trigger_prices(self):
        entry = sample()
        entry['bars'][0].update(high=124.)
        targets = compare_exits([entry])['stress']['targets']
        self.assertEqual(targets['common_n'], 1)
        self.assertEqual(list(targets['costs']['1x']),
                         ['0.75R', '1R', '1.25R', '1.5R', '1.75R', '2R', '2.25R'])
        for label, stats in targets['costs']['2x'].items():
            multiple = float(label[:-1])
            price = 100 + 10 * multiple
            self.assertAlmostEqual(stats['mean_net_r'],
                                   multiple - 2 * (.0005 * (price + 100) + .0015 * price) / 10)

    def test_ambiguous_neighbor_cannot_shrink_the_original_population(self):
        data = sample()
        # Only 0.75R has a possible same-bar target and stop.
        data['bars'][0].update(high=108., low=89.)
        report = compare_exits([data, sample('b')])
        self.assertEqual(report['common_n'], 2)
        self.assertEqual(report['stress']['common_n'], 2)
        self.assertEqual(report['stress']['costs']['1x']['1R']['n'], 2)
        targets = report['stress']['targets']
        self.assertEqual((targets['common_n'], targets['ambiguous_n']), (1, 1))
        for policy in targets['costs']['1x'].values():
            self.assertEqual(policy['n'], 1)

    def test_empty_data_and_unknown_order_never_estimate_zero_return(self):
        data = sample()
        data['bars'][0].update(high=115., low=89.)
        for inputs in ([], [data]):
            stress = compare_exits(inputs)['stress']
            self.assertEqual(stress['common_n'], 0)
            self.assertEqual(stress['by_month'], {})
            self.assertIsNone(stress['costs']['2x']['1R']['mean_net_r'])
            cap = stress['cost_caps']['0.20']
            self.assertIsNone(cap['retention_pct'])
            self.assertIsNone(cap['costs']['1x']['1R']['net_r_per_opportunity'])
            self.assertIsNone(stress['targets']['costs']['1x']['2.25R']['win_rate'])
            json.dumps(stress, allow_nan=False)

    def test_never_report_stress_on_partial_input_or_mixed_cohorts(self):
        invalid = sample('incomplete')
        invalid['bars'][0]['high'] = 150.
        invalid['bars'].pop()
        with self.assertRaisesRegex(ValueError, r'sample\[1\]'):
            compare_exits([sample(), invalid])
        other = sample('other')
        other['row']['strategy_version'] = '2.13.0'
        with self.assertRaisesRegex(ValueError, 'MIXED_EXPERIMENTS'):
            compare_exits([sample(), other])


if __name__ == '__main__':
    unittest.main()
