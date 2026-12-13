import copy
import unittest

from top50_gate_diagnostics import build_gate_diagnostics


CLOSE = '2026-12-04T23:59:59.999000Z'


def ranked(symbol, rank, **values):
    return {'symbol': symbol, 'strength_rank': rank, 'signal_bar_close_utc': CLOSE,
            'long_candidate': True, 'four_hour_uptrend': True, 'daily_uptrend': True,
            'quality_contract_risk_pass': True, 'quality_long_pick': False, **values}


def derivative(symbol, **values):
    return {'symbol': symbol, 'signal_bar_close_utc': CLOSE, 'crowding_state': 'normal',
            'crowding_multiplier': 1, 'crowding_reasons': [], 'data_complete': True,
            'target_depth_sufficient': True, 'oi_trade_allowed': True, **values}


def payloads(rows, contracts, candidates=()):
    return (
        {'metadata': {'execution_id': 'r1', 'signal_bar_close_utc': CLOSE}, 'ranking': rows},
        {'metadata': {'execution_id': 'r1', 'source_signal_bar_close_utc': CLOSE}, 'symbols': contracts},
        {'execution_id': 'r1', 'signal_bar_close_utc': CLOSE, 'candidates': candidates},
    )


class Top50GateDiagnosticsTest(unittest.TestCase):
    def test_overlaps_once_per_symbol_and_stages_are_distinct(self):
        oi = 'OI_D_UNCONFIRMED_PULLBACK_BLOCK'
        slippage = 'TARGET_SLIPPAGE_GT_10BPS'
        healthy = 'OI_A_HEALTHY_LONG_BUILDUP'
        records = payloads([
            ranked('A', 1, long_candidate=False, market_regime_not_crash=False, daily_uptrend=False,
                   quality_contract_risk_pass=False, contract_risk_reasons='ADL高風險；spread過寬'),
            ranked('B', 2), ranked('C', 3), ranked('Z', 51)], [
            derivative('A', crowding_state='blocked', crowding_multiplier=0, oi_trade_allowed=False,
                       crowding_reasons=[oi, oi, 'ADL_HIGH', healthy, slippage]),
            derivative('B', crowding_state='blocked', crowding_multiplier=0, oi_trade_allowed=False,
                       crowding_reasons=[oi, healthy, 'NEW_UNCLASSIFIED_REASON']),
            derivative('C', crowding_state='caution', crowding_multiplier=.5, crowding_reasons=[slippage])])
        originals = copy.deepcopy(records)
        result = build_gate_diagnostics(*records)
        self.assertEqual(records, originals)
        summary = result['summary']
        self.assertEqual(summary['top50_count'], 3)
        self.assertEqual(summary['base_pass_count'], 2)
        self.assertEqual(summary['derivative_blocked_count'], 2)
        self.assertEqual(summary['derivative_blocked_after_base_count'], 1)
        self.assertEqual(summary['multiple_derivative_blockers_count'], 1)
        self.assertEqual(summary['derived_blocker_counts'], {'ADL_HIGH': 1, oi: 2})
        self.assertEqual(summary['derived_blocker_counts_after_base'], {oi: 1})
        self.assertEqual(summary['derived_positive_counts'], {healthy: 2})
        self.assertEqual(summary['derived_caution_counts'], {slippage: 2})
        a, b, c = result['rows']
        self.assertEqual(set(a['base']['blockers']),
                         {'CRASH_REGIME', 'DAILY_TREND_FAILED', 'ADL_HIGH', 'SPREAD_GT_20BPS'})
        self.assertIs(a['derivatives']['reached_after_base'], False)
        self.assertIs(b['derivatives']['reached_after_base'], True)
        self.assertEqual(b['derivatives']['unclassified_reasons'], ['NEW_UNCLASSIFIED_REASON'])
        self.assertEqual(c['derivatives']['hard_blockers'], [])
        self.assertEqual(c['derivatives']['effective_multiplier'], 0.5)

    def test_incomplete_enrichment_overrides_caution_and_missing_symbol_is_distinct(self):
        rows = [ranked('A', 1), ranked('B', 2), ranked('C', 3)]
        report = build_gate_diagnostics(*payloads(rows, [
            derivative('A', data_complete=False, crowding_state='caution', crowding_multiplier=.5),
            derivative('B', target_depth_sufficient=False, crowding_state='blocked', crowding_multiplier=0,
                       crowding_reasons=['TARGET_DEPTH_INSUFFICIENT'])]))
        a, b, c = report['rows']
        self.assertEqual(a['derivatives']['hard_blockers'], ['PARTIAL_ENRICHMENT'])
        self.assertEqual(a['derivatives']['status'], 'blocked')
        self.assertEqual(b['derivatives']['hard_blockers'], ['TARGET_DEPTH_INSUFFICIENT'])
        self.assertEqual(c['derivatives']['hard_blockers'], ['SECOND_STAGE_MISSING'])
        counts = report['summary']
        self.assertEqual(counts['depth_fail_count'], 1)
        self.assertEqual(counts['depth_unknown_count'], 1)
        self.assertEqual(counts['oi_block_count'], 0)
        self.assertEqual(counts['oi_unknown_count'], 1)

    def test_unknown_legacy_evidence_does_not_become_observed_block(self):
        ranking, _, _ = payloads([ranked('A', 1, long_candidate=None)], [])
        row = build_gate_diagnostics(ranking, None)['rows'][0]
        self.assertEqual(row['base']['status'], 'unknown')
        self.assertIn('long_candidate', row['base']['missing_fields'])
        self.assertEqual(row['derivatives']['status'], 'unknown')
        self.assertIsNone(row['derivatives']['reached_after_base'])
        self.assertEqual(row['derivatives']['hard_blockers'], [])
        self.assertIsNone(row['pending'])

    def test_strength_pending_only_with_recorded_timing_reason(self):
        pending = {'symbol': 'A', 'signal_bar_close_utc': CLOSE, 'status': 'PENDING',
                   'entry_status': 'waiting_timing_trigger', 'timing_trigger': {'reason': 'WAIT_BOX_BREAKOUT'}}
        ranking, contracts, monitor = payloads([ranked('A', 1), ranked('B', 2)], [], [
            pending, dict(pending, signal_origin='pre_breakout'), dict(pending, symbol='B', signal_origin='pre_breakout')])
        report = build_gate_diagnostics(ranking, contracts, monitor)
        self.assertEqual(report['summary']['strength_symbols_with_pending_record'], 1)
        self.assertEqual(len(report['rows'][0]['pending']), 1)
        self.assertEqual(report['rows'][0]['pending'][0]['timing_reason'], 'WAIT_BOX_BREAKOUT')
        self.assertEqual(report['rows'][1]['pending'], [])

    def test_reject_cross_run_rows_and_duplicate_symbols(self):
        ranking, contracts, monitor = payloads([ranked('A', 1)], [derivative('A')])
        for key, bad, arg in [('execution_id', 'other', contracts['metadata']),
                              ('source_signal_bar_close_utc', 'old', contracts['metadata']),
                              ('signal_bar_close_utc', 'old', contracts['symbols'][0]),
                              ('execution_id', 'old', monitor)]:
            prior = arg[key]
            with self.subTest(key=key):
                arg[key] = bad
                with self.assertRaises(ValueError):
                    build_gate_diagnostics(ranking, contracts, monitor)
                arg[key] = prior
        for bucket in (ranking['ranking'], contracts['symbols']):
            bucket.append(bucket[0])
            with self.assertRaises(ValueError):
                build_gate_diagnostics(ranking, contracts, monitor)
            bucket.pop()
