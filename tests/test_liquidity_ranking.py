import copy
import json
import math
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import unittest

from liquidity_ranking import compare_liquidity_ranking, INDEPENDENT_GATES


class LiquidityRankingTests(unittest.TestCase):
    def row(self, symbol, factor, *, liquid=True):
        return {'symbol': symbol, 'ranking_raw_factors': {
            'alpha_raw': factor, 'trend_raw': factor, 'volume_confirmation_raw': factor},
            'spot_quote_volume_24h_usdt': 1_000_000 if liquid else 999_999,
            'futures_quote_volume_24h_usdt': 5_000_000,
            **dict.fromkeys(INDEPENDENT_GATES, True)}

    def test_thresholds_are_inclusive_and_missing_liquidity_fails_closed(self):
        rows = [self.row('BOUNDARY', 1), self.row('LOW', 2, liquid=False),
                self.row('MISSING', 3), self.row('NONFINITE', 4)]
        rows[2].pop('futures_quote_volume_24h_usdt')
        rows[3]['spot_quote_volume_24h_usdt'] = float('nan')
        result = compare_liquidity_ranking(rows)
        self.assertEqual(result['metadata']['liquidity_eligible_count'], 1)
        by_symbol = {row['symbol']: row for row in result['rows']}
        self.assertEqual(by_symbol['BOUNDARY']['liquid_rank'], 1)
        self.assertEqual(by_symbol['BOUNDARY']['liquid_percentile'], 100)
        self.assertEqual(by_symbol['MISSING']['liquidity_failure_reasons'], ['futures_volume_missing_or_invalid'])
        self.assertIsNone(by_symbol['LOW']['liquid_score'])
        self.assertFalse(by_symbol['NONFINITE']['liquidity_pass'])

    def test_median_mad_and_std_fallback_keep_median_center(self):
        rows = [self.row(str(i), value) for i, value in enumerate((0, 1, 2))]
        result = compare_liquidity_ranking(rows)
        stats = result['metadata']['full_population_factor_stats']['alpha_raw']
        self.assertEqual(stats, {'median': 1., 'mad': 1., 'scale': 1.4826,
                                 'fallback': None, 'clipped_count': 0})
        self.assertAlmostEqual(result['rows'][0]['full_score'], 1 / 1.4826)
        rows = [self.row(str(i), value) for i, value in enumerate((1, 1, 1, 9))]
        result = compare_liquidity_ranking(rows)
        stats = result['metadata']['full_population_factor_stats']['alpha_raw']
        self.assertEqual(stats['median'], 1)
        self.assertEqual(stats['mad'], 0)
        self.assertEqual(stats['fallback'], 'population_std_with_median_center')
        self.assertAlmostEqual(stats['scale'], statistics.pstdev([1, 1, 1, 9]))
        self.assertTrue(all(row['full_score'] == 0 for row in result['rows'] if row['symbol'] != '3'))

    def test_clipped_ties_use_unbounded_score_before_symbol(self):
        rows = [self.row(str(i), i / 10) for i in range(-10, 11)]
        rows += [self.row('A-small-tail', 100), self.row('Z-large-tail', 200)]
        result = compare_liquidity_ranking(rows)
        self.assertEqual([row['symbol'] for row in result['rows'][:2]], ['Z-large-tail', 'A-small-tail'])
        self.assertEqual(result['rows'][0]['full_score'], 4)
        self.assertEqual(result['rows'][1]['full_score'], 4)
        self.assertGreater(result['rows'][0]['full_tiebreak_score'], result['rows'][1]['full_tiebreak_score'])

    def test_each_population_uses_its_own_inclusive_decile_without_backfill(self):
        rows = []
        for index in range(351):
            row = self.row(f'S{index:03d}', 351 - index, liquid=index < 22 or 36 <= index < 127)
            row.update(strength_rank=index + 1, long_candidate=False,
                       execution_state='not_eligible', execution_ready=False)
            rows.append(row)
        result = compare_liquidity_ranking(rows)
        meta = result['metadata']
        self.assertEqual(meta['liquidity_eligible_count'], 113)
        self.assertEqual(meta['original_top10_count'], 36)
        self.assertEqual(meta['original_top10_illiquid_count'], 14)
        self.assertEqual(meta['liquid_top10_count'], 12)
        self.assertEqual(meta['liquid_top10_passing_recorded_gates_count'], 12)
        self.assertEqual(meta['full_recompute_rank_mismatch_count'], 0)
        self.assertNotEqual(meta['full_population_factor_stats']['alpha_raw']['median'],
                            meta['liquid_population_factor_stats']['alpha_raw']['median'])

    def test_input_and_active_fields_are_unchanged_and_order_is_deterministic(self):
        rows = [self.row('C', 2, liquid=False), self.row('B', 1), self.row('A', 1)]
        original = copy.deepcopy(rows)
        result = compare_liquidity_ranking(rows)
        self.assertEqual(rows, original)
        self.assertEqual(result, compare_liquidity_ranking(list(reversed(rows))))
        self.assertTrue(result['metadata']['research_only'])
        self.assertTrue(result['metadata']['active_ranking_unchanged'])
        self.assertEqual([row['symbol'] for row in result['rows']], ['C', 'A', 'B'])

    def test_exact_embedded_and_explicit_factors_override_formatted_values(self):
        row = self.row('A', 2)
        row.update(alpha_raw_pct=100, trend_raw_pct=100, volume_confirmation_raw=100)
        embedded = compare_liquidity_ranking([row])
        self.assertEqual(embedded['rows'][0]['factor_precision'], 'exact_embedded')
        self.assertEqual(embedded['metadata']['full_population_factor_stats']['alpha_raw']['median'], 2)
        explicit = compare_liquidity_ranking([row], raw_factors={'A': {
            'alpha_raw': 3, 'trend_raw': 4, 'volume_confirmation_raw': 5}})
        self.assertEqual(explicit['rows'][0]['factor_precision'], 'exact_explicit')
        self.assertEqual(explicit['metadata']['full_population_factor_stats']['alpha_raw']['median'], 3)
        with self.assertRaisesRegex(ValueError, 'MISSING_EXACT'):
            compare_liquidity_ranking([row], raw_factors={})

    def test_older_formatted_factors_are_log_reconstructed_and_labelled(self):
        row = self.row('A', 2)
        row.pop('ranking_raw_factors')
        row.update(alpha_raw_pct=100, trend_raw_pct=0, volume_confirmation_raw=.123456)
        result = compare_liquidity_ranking([row])
        self.assertEqual(result['metadata']['factor_precision'], 'reconstructed_formatted')
        self.assertTrue(result['metadata']['formatted_factor_limitations'])
        self.assertAlmostEqual(result['metadata']['full_population_factor_stats']['alpha_raw']['median'], math.log(2))
        self.assertEqual(result['metadata']['full_population_factor_stats']['volume_confirmation_raw']['median'], .123456)

    def test_missing_or_failed_independent_gates_do_not_claim_candidates(self):
        row = self.row('A', 2)
        row.pop('daily_uptrend')
        row['four_hour_uptrend'] = False
        result = compare_liquidity_ranking([row])
        compared = result['rows'][0]
        self.assertTrue(compared['liquid_top10'])
        self.assertFalse(compared['potential_candidate_after_rerank'])
        self.assertEqual(compared['missing_independent_gates'], ['daily_uptrend'])
        self.assertIn('four_hour_uptrend', compared['failed_independent_gates'])
        self.assertEqual(result['metadata']['liquid_top10_passing_recorded_gates_count'], 0)

    def test_empty_and_no_eligible_universe_are_explicit_not_normalization_errors(self):
        empty = compare_liquidity_ranking([])
        self.assertEqual(empty['metadata']['status'], 'empty_universe')
        self.assertEqual(empty['rows'], [])
        result = compare_liquidity_ranking([self.row('A', 2, liquid=False)])
        self.assertEqual(result['metadata']['status'], 'no_liquid_symbols')
        self.assertEqual(result['metadata']['liquid_population_factor_stats'], {})
        self.assertIsNone(result['rows'][0]['liquid_percentile'])
        self.assertEqual(result['metadata']['full_population_factor_stats']['alpha_raw']['fallback'],
                         'unit_scale_with_median_center')
        json.dumps(result, allow_nan=False)

    def test_nonfinite_factors_duplicates_and_incomplete_original_ranks_are_rejected(self):
        row = self.row('A', 2)
        row['ranking_raw_factors']['alpha_raw'] = float('inf')
        with self.assertRaisesRegex(ValueError, 'INVALID_EXACT'):
            compare_liquidity_ranking([row])
        with self.assertRaisesRegex(ValueError, 'DUPLICATE_RANKING_SYMBOL'):
            compare_liquidity_ranking([self.row('A', 1), self.row('A', 2)])
        with self.assertRaisesRegex(ValueError, 'ORIGINAL_RANKS'):
            compare_liquidity_ranking([dict(self.row('A', 1), strength_rank=1), self.row('B', 2)])
        with self.assertRaisesRegex(ValueError, 'LIQUIDITY_THRESHOLDS'):
            compare_liquidity_ranking([], min_spot_volume=float('nan'))

    def test_offline_cli_preserves_input_and_rejects_output_aliases(self):
        script = Path(__file__).resolve().parents[1] / 'scripts' / 'compare_liquidity_ranking.py'
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source, output = root / 'input.json', root / 'comparison.json'
            payload = {'metadata': {'signal_bar_close_utc': 'fixed-cutoff'}, 'ranking': [self.row('A', 1)]}
            raw = json.dumps(payload).encode()
            source.write_bytes(raw)
            command = [sys.executable, str(script), '--input', str(source), '--output']
            result = subprocess.run(command + [str(output)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(source.read_bytes(), raw)
            saved = json.loads(output.read_text())
            self.assertEqual(saved['metadata']['source']['signal_bar_close_utc'], 'fixed-cutoff')
            same = subprocess.run(command + [str(source)], capture_output=True, text=True)
            self.assertNotEqual(same.returncode, 0)
            alias = root / 'alias.json'
            alias.hardlink_to(source)
            same_inode = subprocess.run(command + [str(alias)], capture_output=True, text=True)
            self.assertNotEqual(same_inode.returncode, 0)
            self.assertEqual(source.read_bytes(), raw)


if __name__ == '__main__':
    unittest.main()
