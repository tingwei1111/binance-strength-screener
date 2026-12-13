"""Offline versioned exits: retain immutable 2R history, publish isolated 1R."""
from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from entry_timing import CURRENT_ENTRY_PLAN_VERSION
from pipeline_utils import canonical_sha256, STRATEGY_VERSION
from research_experiment import (attach_experiment, bind_legacy_outcome, capture_experiment,
    current_experiment, make_experiment, observation_experiment, replay_contract,
    replay_model_for_version, select_experiment, validated_experiment)
from research_nav import (Populations, connect, identity, portfolio_nav, run as run_nav)
from strategy_policy import exit_policy_for_version
from strategy_research import (BAR_MS, HORIZON_MS, MODEL_VERSION, init_db, replay,
    run_research)


class VersionedResearchExitsTests(unittest.TestCase):
    start = 1788912000000 // BAR_MS * BAR_MS
    old_version = '2.11.0'

    def row(self, version=STRATEGY_VERSION, family='quality'):
        row = {'candidate_id':'A', 'symbol':'AAAUSDT', 'simulated_entry_price':100.,
               'initial_stop':90., 'entry_quality_score':80,
               'entry_quality_version':'diagnostic-v1', 'strategy_config_hash':'a'*64,
               'quote_observed_utc':datetime.fromtimestamp(self.start/1000, timezone.utc).isoformat(),
               'signal_bar_close_utc':'2026-09-09T00:00:00Z',
               'lifecycle':{'strategy_version':version, 'signal_id':'A:'+'a'*64},
               'timing_plan':{'timing_version':CURRENT_ENTRY_PLAN_VERSION},
               'execution_model_version':'perpetual-quantity-depth-v2'}
        if family == 'timing':
            row.update(signal_origin='waiting_comparison', mode='IMMEDIATE',
                       entry_slippage_assumption_bps=15,
                       timing_plan={'timing_version':'timing-v1'})
        policy = exit_policy_for_version(version)
        if policy:
            row['exit_policy'] = policy
        return attach_experiment(row, family)

    def bars(self):
        return [{'open_time':at, 'close_time':at+BAR_MS-1,
                 'open':100., 'high':105., 'low':99., 'close':103.}
                for at in range(self.start, self.start+HORIZON_MS+BAR_MS, BAR_MS)]

    def data(self, bars):
        return {'bars':bars, 'marks':deepcopy(bars), 'funding':[],
                'funding_checked':True, 'through_ms':self.start+HORIZON_MS+BAR_MS}

    def test_same_price_path_new_one_r_legacy_time_exit_and_costs(self):
        bars = self.bars()
        bars[1]['high'] = 111.
        old = replay(self.row(self.old_version), bars, [], self.start+HORIZON_MS)
        new = replay(self.row(), bars, [], self.start+HORIZON_MS)
        self.assertEqual((old['model_version'], old['target_r'], old['target_price'], old['exit_reason']),
                         ('forward-replay-2', 2., 120., 'TIME_24H'))
        self.assertEqual((new['model_version'], new['target_r'], new['target_price'], new['exit_reason']),
                         ('forward-replay-4-ranked-1r', 1., 110., 'TARGET_1R'))
        self.assertEqual(old['exit_ms'], self.start+HORIZON_MS)
        self.assertEqual(new['exit_ms'], self.start+2*BAR_MS)
        self.assertAlmostEqual(new['net_r'], 1-(100+110)*.0005/10-110*.0015/10)

    def test_legacy_two_r_target_still_replays_unchanged(self):
        bars = self.bars()
        bars[1]['high'] = 111.
        bars[3]['high'] = 121.
        old = replay(self.row(self.old_version), bars, [], self.start+HORIZON_MS)
        self.assertEqual((old['exit_reason'], old['exit_price'], old['gross_r']), ('TARGET_2R', 120., 2.))
        self.assertEqual(old['exit_ms'], self.start+4*BAR_MS)

    def test_historical_contract_survives_current_version_change(self):
        row = self.row('2.12.0')
        old_row = self.row(self.old_version)
        bars = self.bars()
        bars[1]['high'] = 111.
        with patch('strategy_policy.CURRENT_STRATEGY_VERSION', '2.13.0'), \
                patch('research_experiment.STRATEGY_VERSION', '2.13.0'):
            self.assertEqual(replay_model_for_version('2.12.0'), 'forward-replay-3-1r')
            self.assertEqual(replay_model_for_version(self.old_version), 'forward-replay-2')
            self.assertEqual(observation_experiment(row), row['experiment'])
            self.assertEqual(replay_contract(row)['target_r'], 1.)
            self.assertEqual(replay_contract(old_row)['target_r'], 2.)
            result = replay(row, bars, [], self.start+HORIZON_MS)
            self.assertEqual((result['model_version'], result['exit_reason'], result['exit_price']),
                             ('forward-replay-3-1r', 'TARGET_1R', 110.))

    def test_stop_first_partial_entry_and_full_horizon_are_preserved(self):
        bars = self.bars()
        bars[1].update(high=121., low=89.)
        for version in (self.old_version, STRATEGY_VERSION):
            row = self.row(version)
            result = replay(row, bars, [], self.start+HORIZON_MS)
            self.assertEqual((result['exit_reason'], result['exit_price']), ('STOP', 90.))
            self.assertTrue(result['execution_ambiguous'])
            with self.assertRaisesRegex(ValueError, 'HORIZON_PENDING'):
                replay(row, bars, [], self.start+HORIZON_MS-1)
        row = self.row()
        row['quote_observed_utc'] = datetime.fromtimestamp((self.start+1000)/1000, timezone.utc).isoformat()
        bars[0]['high'] = 111.
        result = replay(row, bars, [], self.start+HORIZON_MS+BAR_MS)
        self.assertEqual(result['exit_reason'], 'TARGET_1R')
        self.assertTrue(result['execution_ambiguous'])

    def test_nav_and_replay_match_net_economics_for_each_version(self):
        bars = self.bars()
        bars[1]['high'] = 111.
        for family in ('quality', 'timing'):
            for version in (self.old_version, STRATEGY_VERSION):
                row = self.row(version, family)
                original = deepcopy(row)
                result = replay(row, bars, [], self.start+HORIZON_MS)
                nav = portfolio_nav([row], {identity(row):self.data(bars)}, self.start+HORIZON_MS)
                trade = nav['hypotheses'][0]
                self.assertEqual((trade['target_r'], trade['exit_reason'], trade['model_version']),
                                 (result['target_r'], result['exit_reason'], result['model_version']))
                self.assertAlmostEqual(nav['nav_usdt']-10000., result['net_r']*50.)
                self.assertEqual(row, original)

    def test_old_envelope_hash_roundtrips_and_new_families_are_isolated(self):
        old = self.row(self.old_version)['experiment']
        legacy_body = {'family':'quality', 'strategy_version':'2.11.0', 'config_hash':'a'*64,
            'timing_version':CURRENT_ENTRY_PLAN_VERSION,
            'execution_model':'perpetual-quantity-depth-v2+forward-replay-2',
            'sizing_model':'fixed-risk50-cash10000-max3-no-leverage-v1',
            'cost_model':{'version':'replay-cost-v1', 'fee_bps_per_side':5,
                          'exit_impact_bps':15, 'entry_impact':'captured-fill', 'funding':'published-events'}}
        self.assertEqual(old['experiment_id'], canonical_sha256(['research-experiment-v1', legacy_body]))
        self.assertEqual(validated_experiment(json.loads(json.dumps(old))), old)
        new = current_experiment(config_hash='a'*64)
        timing = current_experiment(family='timing', config_hash='a'*64)
        self.assertEqual(len({old['experiment_id'], new['experiment_id'], timing['experiment_id']}), 3)
        selected, audit = select_experiment([self.row(self.old_version), self.row()], new)
        self.assertEqual(len(selected), 1)
        self.assertEqual(audit['quarantined'], {'different_experiment':1})
        for family in ('quality', 'timing'):
            self.assertEqual(replay_contract(self.row(STRATEGY_VERSION, family))['target_r'], 1.)
            self.assertEqual(replay_contract(self.row(self.old_version, family))['target_r'], 2.)

    def test_capture_new_identity_and_reject_mixed_model_or_policy(self):
        raw = {k:v for k,v in self.row().items() if not k.startswith('experiment')}
        self.assertEqual(capture_experiment(raw)['experiment_id'], current_experiment(config_hash='a'*64)['experiment_id'])
        for version, wrong_model in ((STRATEGY_VERSION, 'forward-replay-2'),
                                     (self.old_version, 'forward-replay-3-1r')):
            row = self.row(version)
            body = {k:v for k,v in row['experiment'].items() if k not in ('schema_version', 'experiment_id')}
            bad = make_experiment(**dict(body, execution_model='perpetual-quantity-depth-v2+'+wrong_model))
            row.update(experiment=bad, experiment_id=bad['experiment_id'])
            self.assertIsNone(observation_experiment(row))
            with self.assertRaisesRegex(ValueError, 'MODEL_MISMATCH'):
                replay(row, self.bars(), [], self.start+HORIZON_MS)
            nav = portfolio_nav([row], {identity(row):self.data(self.bars())}, self.start+HORIZON_MS)
            self.assertEqual(nav['status'], 'incomplete_data')
            self.assertIsNone(nav['nav_usdt'])
        row = self.row()
        row['exit_policy']['target_r'] = 2.
        self.assertIsNone(observation_experiment(row))
        with self.assertRaisesRegex(ValueError, 'EXIT_POLICY_MISMATCH'):
            replay(row, self.bars(), [], self.start+HORIZON_MS)

    def test_legacy_binding_never_relabels_two_r_as_one_r(self):
        old_row = self.row(self.old_version)
        old = replay(old_row, self.bars(), [], self.start+HORIZON_MS)
        legacy = {k:v for k,v in old.items() if not k.startswith('experiment')}
        original = deepcopy(legacy)
        bound = bind_legacy_outcome(legacy, old_row)
        self.assertEqual(bound['experiment_id'], old_row['experiment_id'])
        self.assertEqual(bound['model_version'], 'forward-replay-2')
        self.assertNotIn('experiment_id', bind_legacy_outcome(legacy, self.row()))
        self.assertEqual(legacy, original)

    def test_new_research_appends_one_r_without_rewriting_old_outcome(self):
        old_row, row = self.row(self.old_version), self.row()
        bars = self.bars()
        bars[1]['high'] = 111.
        old = replay(old_row, bars, [], self.start+HORIZON_MS)
        old_payload = json.dumps(old)
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            (directory/'binance_strength_ranking.json').write_text(json.dumps({'metadata':{'versions':{
                'strategy_version':STRATEGY_VERSION, 'strategy_config_hash':'a'*64}}}))
            db = sqlite3.connect(':memory:')
            self.addCleanup(db.close)
            init_db(db)
            db.execute('INSERT INTO replay_outcomes VALUES(?,?,?,?,?,?)',
                       ('legacy', 'forward-replay-2', old['signal_id'], self.start, old['exit_ms'], old_payload))
            db.commit()
            now = datetime.fromtimestamp((self.start+HORIZON_MS)/1000, timezone.utc)
            with patch('strategy_research.fetch_futures_klines', return_value=bars), \
                    patch('strategy_research.fetch_funding_history', return_value=[]):
                report = run_research(db, directory, [old_row, row], fetch_market=True, now=now)
            self.assertEqual(report['completed_outcomes'], 1)
            self.assertEqual(report['observation_isolation']['quarantined'], {'different_experiment':1})
            self.assertEqual(db.execute('SELECT payload FROM replay_outcomes WHERE id=?', ('legacy',)).fetchone()[0], old_payload)
            new = json.loads(db.execute('SELECT payload FROM replay_outcomes WHERE model_version=?', (MODEL_VERSION,)).fetchone()[0])
            self.assertEqual((new['exit_reason'], new['target_r']), ('TARGET_1R', 1.))
            with patch('strategy_research.fetch_futures_klines', side_effect=AssertionError('unexpected network')):
                again = run_research(db, directory, [old_row, row], fetch_market=False, now=now)
            self.assertEqual((again['completed_outcomes'], again['market_items_attempted'], again['pending_work_items']), (1, 0, 0))
            self.assertEqual(db.execute('SELECT COUNT(*) FROM replay_outcomes').fetchone()[0], 2)
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("UPDATE replay_outcomes SET payload='{}' WHERE id='legacy'")
            calibration = json.loads((directory/'entry_quality_calibration.json').read_text())
            self.assertIn('fixed 1R target', calibration['matching_rule'])
            self.assertEqual(calibration['exit_contract']['model_version'], 'forward-replay-4-ranked-1r')

    def test_nav_publishes_one_r_contract_and_preserves_old_report(self):
        row = self.row()
        bars = self.bars()
        bars[1]['high'] = 111.
        populations = Populations({'quality_baseline':[row]})
        populations.experiments = {'quality':row['experiment']}
        populations.selection = {}
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            db = connect(directory/'research_nav.sqlite3')
            old_payload = json.dumps({'strategy_version':self.old_version, 'legacy_target_r':2})
            db.execute('INSERT INTO reports VALUES(?,?)', ('legacy', old_payload))
            db.commit()
            db.close()
            old_timing = {'strategy_version':self.old_version,
                          'experiment':self.row(self.old_version, 'timing')['experiment']}
            old_timing['experiment_id'] = old_timing['experiment']['experiment_id']
            old_timing_text = json.dumps(old_timing)
            (directory/'research_nav_timing_report.json').write_text(old_timing_text)
            now = datetime.fromtimestamp((self.start+HORIZON_MS+5001)/1000, timezone.utc)
            with patch('research_nav.load_populations', return_value=populations), \
                    patch('research_nav.fetch_inputs', return_value=self.data(bars)):
                run_nav(directory, family='quality', now=now)
            latest = json.loads((directory/'research_nav_quality_report.json').read_text())
            self.assertEqual(latest['method']['exit_contract']['target_r'], 1.)
            self.assertIn('contract 1R', latest['method']['exit_policy'])
            merged = json.loads((directory/'research_nav_report.json').read_text())
            self.assertEqual(set(merged['families']), {'quality'})
            self.assertEqual(set(merged['excluded_family_reports']), {'timing'})
            self.assertEqual(set(merged['portfolios']), {'quality_baseline'})
            self.assertEqual((directory/'research_nav_timing_report.json').read_text(), old_timing_text)
            trade = latest['portfolios']['quality_baseline']['hypotheses'][0]
            self.assertEqual((trade['exit_reason'], trade['target_price']), ('TARGET_1R', 110.))
            with sqlite3.connect(directory/'research_nav.sqlite3') as check:
                self.assertEqual(check.execute('SELECT payload FROM reports WHERE id=?', ('legacy',)).fetchone()[0], old_payload)


if __name__ == '__main__':
    unittest.main()
