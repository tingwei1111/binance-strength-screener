"""Synthetic checks for paired, chronological validation. No trading or market access."""
import json
import math
import statistics
import unittest

from research_validation import validate_pairs


DAY = 86_400_000


def pair(day, one=1.0, two=0.5, *, offset=0, identifier=None, regime='bull'):
    return {'entry_ms': day * DAY + offset, 'signal_id': identifier or f'{day}-{offset}',
            'symbol': 'TSTUSDT', 'regime': regime, 'net_1r': one, 'net_2r': two,
            'stress_1r': one - 0.2, 'stress_2r': two - 0.4}


class TestResearchValidation(unittest.TestCase):
    def test_empty_and_insufficient_are_not_promoted(self):
        for rows in ([], [pair(0)], [pair(0), pair(7)]):
            report = validate_pairs(rows)
            self.assertFalse(report['passed'])
            self.assertFalse(report['can_authorize_execution'])
            self.assertEqual(report['oos_n'], 0)
            self.assertIsNone(report['oos']['selected']['max_drawdown_pct'])
            self.assertIsNone(report['oos']['selected']['sharpe'])
            self.assertIsNone(report['monte_carlo']['selected']['p95_mdd_pct'])
            json.dumps(report, allow_nan=False)

    def test_ranked_input_is_stable_on_ties_and_blocks_less_than_24h(self):
        rows = [pair(0), pair(8, 3, 2, identifier='zz', regime='unknown'),
                pair(8, -5, 0, identifier='aa'), pair(8, -5, 0, offset=DAY - 1),
                pair(9, -1, 0, regime='bear')]
        report = validate_pairs(rows)
        self.assertEqual((report['input_n'], report['eligible_n'], report['oos_n']), (5, 3, 2))
        self.assertEqual(report['oos']['selected']['mean_net_r'], 1)
        self.assertEqual(report['oos']['selected']['profit_factor'], 3)
        self.assertEqual(report['regimes']['unknown']['1R']['mean_net_r'], 3)
        self.assertEqual(report['regimes']['bear']['selected']['mean_net_r'], -1)
        self.assertEqual(report['regimes']['bull']['selected']['n'], 0)
        self.assertAlmostEqual(report['oos']['selected']['stress']['mean_net_r'], .8)

    def test_purges_boundary_and_never_selects_from_future_or_stress_costs(self):
        rows = [pair(0, .5, 1), pair(7, 20, 0), pair(8, 6, -2), pair(9, 6, -2), pair(15, 4, 0)]
        rows[0]['stress_1r'] = 50
        report = validate_pairs(rows)
        first, second = report['folds']
        self.assertEqual(first['train_n'], 1)
        self.assertEqual(first['test_start_ms'] - first['train_end_ms'], DAY)
        self.assertEqual(first['selected'], '2R')
        self.assertEqual(first['mean_net_r'], -2)
        self.assertEqual(second['selected'], '1R')
        self.assertEqual(report['oos']['selected']['mean_net_r'], 0)
        self.assertAlmostEqual(report['oos']['selected']['mean_stress_r'], (-2.4 - 2.4 + 3.8) / 3)
        self.assertFalse(report['gates']['positive_stress_mean'])

    def test_no_training_window_means_no_selection_and_fixed_horizons(self):
        report = validate_pairs([pair(0), pair(60)])
        self.assertEqual(report['oos_n'], 0)
        self.assertIsNone(report['folds'][-1]['selected'])
        self.assertTrue(all(f['train_end_ms'] - f['train_start_ms'] <= 28 * DAY for f in report['folds']))

    def test_prior_fold_exposure_carries_across_fold_boundary(self):
        report = validate_pairs([pair(0), pair(14, offset=10), pair(15), pair(16)])
        self.assertEqual(report['oos_n'], 2)
        self.assertEqual([f['oos_n'] for f in report['folds']], [1, 1])

    def test_next_slot_opens_only_after_final_five_minute_bar(self):
        rows = [pair(0), pair(8, offset=30_000), pair(9, 9, offset=60_000), pair(9, 2, offset=300_000)]
        report = validate_pairs(rows)
        self.assertEqual(report['oos_n'], 2)
        self.assertEqual(report['oos']['1R']['mean_net_r'], 1.5)

    def test_final_rejected_entry_still_counts_as_idle_day(self):
        report = validate_pairs([pair(0), pair(8, offset=30_000), pair(9)])
        self.assertEqual(report['oos_n'], 1)
        self.assertEqual(report['oos']['1R']['calendar_days'], 2)

    def test_calendar_days_zero_returns_costs_equity_and_drawdown(self):
        report = validate_pairs([pair(0), pair(8, 2), pair(10, -1), pair(11, -1)])
        s = report['oos']['1R']
        self.assertAlmostEqual(s['sharpe'], 0)
        self.assertAlmostEqual(s['max_drawdown_pct'], 1.99)
        self.assertAlmostEqual(s['return_pct'], (1.02 * .99 * .99 - 1) * 100)
        self.assertAlmostEqual(s['win_rate'], 1/3)
        daily = [2, 0, -1, 1]
        s = validate_pairs([pair(0), pair(8, 2), pair(10, -1), pair(11, 1)])['oos']['1R']
        self.assertAlmostEqual(s['sharpe'], math.sqrt(365) * statistics.mean(daily) / statistics.stdev(daily))

    def test_reordering_is_reproducible_and_affects_drawdown_only(self):
        rows = [pair(0)] + [pair(i, 3 if i % 2 else -2) for i in range(8, 20)]
        a = validate_pairs(rows, simulations=200, seed=7)
        b = validate_pairs(rows[::-1], simulations=200, seed=7)
        self.assertEqual(a, b)
        m = a['monte_carlo']['1R']
        self.assertLess(m['p05_mdd_pct'], m['p95_mdd_pct'])
        self.assertEqual(a['oos'], validate_pairs(rows, seed=8, simulations=1)['oos'])
        self.assertFalse(a['passed'])

    def test_oos_count_threshold_and_doubled_cost_gate(self):
        rows = [pair(i, 1 if i % 3 else -.5, .1) for i in range(308)]
        self.assertFalse(validate_pairs(rows[:-1], simulations=2)['passed'])
        passed = validate_pairs(rows, simulations=2)
        self.assertEqual(passed['oos_n'], 300)
        self.assertTrue(passed['passed'])
        self.assertFalse(passed['can_authorize_execution'])
        for row in rows:
            row['stress_1r'] = -.1
        self.assertFalse(validate_pairs(rows, simulations=2)['passed'])

    def test_no_losses_or_ruin_does_not_manufacture_infinite_ratios(self):
        report = validate_pairs([pair(0), pair(8), pair(9)])
        self.assertIsNone(report['oos']['1R']['profit_factor'])
        self.assertIsNone(report['oos']['1R']['sharpe'])
        s = validate_pairs([pair(0), pair(8, -120), pair(9, 4)])['oos']['1R']
        self.assertEqual(s['max_drawdown_pct'], 100)
        self.assertEqual(s['return_pct'], -100)
        self.assertIsNone(s['sharpe'])

    def test_rejects_nonfinite_duplicate_or_malformed_rows_and_invalid_config(self):
        for data in ([pair(0), pair(0)], [pair(0, float('nan'))],
                     [dict(pair(0), entry_ms=True)], [dict(pair(0), stress_2r=float('inf'))]):
            with self.assertRaises(ValueError):
                validate_pairs(data)
        for kw in ({'risk_fraction': 0}, {'risk_fraction': 1.01},
                   {'simulations': False}, {'simulations': -1}, {'seed': None}):
            with self.assertRaises(ValueError):
                validate_pairs([], **kw)
