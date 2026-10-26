"""Regression: research versions are complete identities, not version labels."""
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime, timezone

from entry_quality import apply_promoted_policy
from entry_timing import CURRENT_ENTRY_PLAN_VERSION
from pipeline_utils import STRATEGY_VERSION
from research_evidence import evidence
from research_experiment import (attach_experiment, bind_legacy_outcome, current_experiment,
    load_config_provenance, make_experiment, observation_experiment, select_experiment)
from research_experiment import capture_experiment
from strategy_research import calibrate, init_db, promote, run_research, replay, BAR_MS, HORIZON_MS
from tests.test_strategy_research import ResearchTests


class ExperimentTests(unittest.TestCase):
    def setUp(self):
        self.experiment=current_experiment(config_hash='a'*64)
        self.fixture=ResearchTests()

    def envelope(self, experiment=None):
        value=experiment or self.experiment
        return {'experiment':value,'experiment_id':value['experiment_id']}

    def test_each_dimension_changes_identity_and_filter(self):
        body={k:v for k,v in self.experiment.items() if k not in {'experiment_id','schema_version'}}
        variants=[make_experiment(**dict(body,**change)) for change in (
            {'config_hash':'b'*64},{'timing_version':'timing-v9'},
            {'execution_model':'different'},{'sizing_model':'different'},
            {'cost_model':{'fee_bps_per_side':20}})]
        rows=[self.envelope()]+[self.envelope(v) for v in variants]+[{'strategy_version':STRATEGY_VERSION}]
        selected,stats=select_experiment(rows,self.experiment)
        self.assertEqual(len(selected),1)
        self.assertEqual(stats['quarantined'],{'different_experiment':5,'unknown_or_invalid_identity':1})

    def test_changed_runtime_cost_captures_new_identity_and_quarantines_old_labels(self):
        row=self.fixture.observation()
        row['lifecycle']['signal_id']='A:'+('a'*64)
        row.update(timing_plan={'timing_version':CURRENT_ENTRY_PLAN_VERSION},execution_model_version='perpetual-quantity-depth-v2')
        old=attach_experiment(row)
        with patch('strategy_research.FEE_RATE',.001):
            current=current_experiment(config_hash='a'*64)
            new=capture_experiment(row)
            self.assertNotEqual(current['experiment_id'],old['experiment_id'])
            self.assertEqual(new['experiment_id'],current['experiment_id'])
            self.assertEqual(select_experiment([old],current)[0],[])

    def test_conflicting_recorded_config_cannot_be_hidden_by_envelope(self):
        row=dict(self.envelope(),strategy_config_hash='b'*64,
                 lifecycle={'strategy_version':STRATEGY_VERSION,'signal_id':'A:'+('a'*64)})
        self.assertIsNone(observation_experiment(row))
        self.assertEqual(select_experiment([row],self.experiment)[0],[])

    def test_unknown_or_altered_identity_cannot_calibrate_or_promote(self):
        rows=[dict(r,**self.envelope()) for r in self.fixture.outcomes()]
        self.assertTrue(calibrate(rows,self.experiment)['promotion_allowed'])
        changed=current_experiment(config_hash='b'*64)
        self.assertFalse(calibrate(rows,changed)['promotion_allowed'])
        unknown=[{k:v for k,v in r.items() if not k.startswith('experiment')} for r in rows]
        self.assertFalse(calibrate(unknown,self.experiment)['promotion_allowed'])
        with tempfile.TemporaryDirectory() as root:
            db=sqlite3.connect(':memory:');init_db(db)
            policy=promote(db,{'promotion_allowed':True,'minimum_score':70},Path(root)/'policy.json',datetime.now(timezone.utc))
            self.assertEqual(policy['status'],'baseline')

    def test_old_policy_and_calibration_cannot_cross_config(self):
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)/'active_entry_policy.json'
            wrong=current_experiment(config_hash='b'*64)
            path.write_text(json.dumps(dict(status='active',strategy_version=STRATEGY_VERSION,
                scope='simulation_entry_quality_only',minimum_score=80,id='old',**self.envelope(wrong))))
            path.with_name('entry_quality_calibration.json').write_text(json.dumps(dict(
                strategy_version=STRATEGY_VERSION,bins=[dict(calibrated=True,score_low=0,score_high=100,
                win_rate=1,expected_net_r=2,n=100)],**self.envelope(wrong))))
            row=dict(status='READY',execution_ready=True,entry_quality_score=10,**self.envelope())
            apply_promoted_policy(row,path)
            self.assertTrue(row['execution_ready'])
            self.assertEqual(row['active_entry_policy'],'baseline')
            self.assertIsNone(row['calibrated_win_rate'])

    def test_legacy_source_proves_config_and_model_without_mutation(self):
        row=self.fixture.observation()
        row['lifecycle']['signal_id']='A:'+('a'*64)
        row.update(timing_plan={'timing_version':CURRENT_ENTRY_PLAN_VERSION},execution_model_version='perpetual-quantity-depth-v2')
        original=json.dumps(row,sort_keys=True)
        attached=attach_experiment(row)
        self.assertEqual(attached['experiment_id'],self.experiment['experiment_id'])
        outcome=replay(row,self.fixture.bars(),[],self.fixture.start+HORIZON_MS)
        legacy={k:v for k,v in outcome.items() if not k.startswith('experiment')}
        bound=bind_legacy_outcome(legacy,attached)
        self.assertEqual(bound['experiment_id'],self.experiment['experiment_id'])
        self.assertNotIn('experiment_id',bind_legacy_outcome(dict(legacy,fees_r=123),attached))
        self.assertEqual(json.dumps(row,sort_keys=True),original)
        self.assertNotIn('experiment_id',legacy)

    def test_ambiguous_bar_provenance_is_quarantined(self):
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)
            db=sqlite3.connect(path/'binance_research.sqlite3')
            db.execute('CREATE TABLE signal_runs(run_id,strategy_version,signal_bar_close_utc,strategy_config_hash)')
            at='2026-09-12T00:00:00Z'
            db.execute('INSERT INTO signal_runs VALUES(?,?,?,?)',('a',STRATEGY_VERSION,at,'a'*64));db.commit()
            row={'strategy_version':STRATEGY_VERSION,'signal_bar_close_utc':at,'timing_plan':{'timing_version':'timing-v1'},
                 'mode':'IMMEDIATE','entry_slippage_assumption_bps':15}
            self.assertIsNotNone(observation_experiment(row,'timing',provenance=load_config_provenance(path)))
            db.execute('INSERT INTO signal_runs VALUES(?,?,?,?)',('b',STRATEGY_VERSION,at,'b'*64));db.commit();db.close()
            self.assertIsNone(observation_experiment(row,'timing',provenance=load_config_provenance(path)))

    def test_matching_legacy_outcome_reused_offline_without_refetch_or_rewrite(self):
        from pipeline_utils import canonical_sha256
        row=self.fixture.observation()
        row['lifecycle']['signal_id']='A:'+('a'*64)
        row.update(timing_plan={'timing_version':CURRENT_ENTRY_PLAN_VERSION},execution_model_version='perpetual-quantity-depth-v2')
        legacy={k:v for k,v in replay(row,self.fixture.bars(),[],self.fixture.start+HORIZON_MS).items()
                if not k.startswith('experiment')}
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)
            (path/'binance_strength_ranking.json').write_text(json.dumps({'metadata':{'versions':{
                'strategy_version':STRATEGY_VERSION,'strategy_config_hash':'a'*64}}}))
            db=sqlite3.connect(':memory:');init_db(db)
            identity=canonical_sha256([legacy['model_version'],row['candidate_id'],self.fixture.start])
            payload=json.dumps(legacy)
            db.execute('INSERT INTO replay_outcomes VALUES(?,?,?,?,?,?)',
                (identity,legacy['model_version'],legacy['signal_id'],legacy['entry_ms'],legacy['exit_ms'],payload));db.commit()
            result=run_research(db,path,[row],fetch_market=False,
                               now=datetime.fromtimestamp((self.fixture.start+HORIZON_MS)/1000,timezone.utc))
            self.assertEqual(result['completed_outcomes'],1)
            self.assertEqual(result['pending_work_items'],0)
            self.assertEqual(result['market_items_attempted'],0)
            self.assertEqual(db.execute('SELECT payload FROM replay_outcomes').fetchone()[0],payload)

    def test_nav_same_version_different_config_cannot_supply_evidence(self):
        wrong=current_experiment(config_hash='b'*64)
        result=evidence(dict(promotion_allowed=True,**self.envelope()),
                        dict(strategy_version=STRATEGY_VERSION,nav_version='mark-nav-1',**self.envelope(wrong)),
                        datetime.now(timezone.utc))
        self.assertFalse(result['promotion_ready'])
        self.assertIn('NAV_EXPERIMENT_MISSING_OR_MISMATCH',result['blockers'])


if __name__=='__main__':
    unittest.main()
