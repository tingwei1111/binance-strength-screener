"""Public entry adapters must preserve evidence, risk gates and legacy behavior."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import hashlib
from pathlib import Path
import tempfile
import unittest

from finalize_quality_picks import load_rollover_source
from pending_execution import arm_candidates, evaluate_pending_candidate
from pipeline_utils import canonical_sha256
from research_experiment import capture_experiment, current_experiment, select_experiment
from run_daily_pipeline import valid_initial_pending_candidate


class StrategyV211IntegrationTests(unittest.TestCase):
    origin = datetime(2026, 9, 11, tzinfo=timezone.utc)

    def arm(self, version='2.11.0'):
        self.metadata = dict(execution_id='integration',
            signal_bar_close_utc=(self.origin-timedelta(milliseconds=1)).isoformat(),
            market_regime={'state':'risk_on'},
            versions={'strategy_version':version, 'strategy_config_hash':canonical_sha256('config'),
                      'code_version':'fixed-code'})
        source = dict(symbol='TESTUSDT',strength_rank=1,long_candidate=True,
            quality_contract_risk_pass=True,execution_state='normal',execution_ready=False,
            entry_status='waiting_15m_confirmation',recommended_notional_usdt=1000.,
            entry_zone_low=99.,entry_zone_high=101.,initial_stop=90.,close=100.,ema20=98.,
            atr14=4.,ema20_slope_atr=.1,four_hour_uptrend=True,daily_uptrend=True,
            trade_setup='volume_breakout',prior_high_20=99.,vcp_contraction_ratio=2.,
            volume_dryup_ratio=3.,futures_tick_size=.01,futures_step_size=.1,risk_budget_usdt=50.)
        self.source=deepcopy(source)
        return arm_candidates(self.metadata,[source],armed_at=self.origin+timedelta(seconds=1))['candidates'][0]

    def bars(self):
        def bar(i,high=101.,low=99.,close=100.):
            start=int(self.origin.timestamp()*1000)+i*900000
            return [start,close,high,low,close,10.,start+899999]
        return ([bar(i) for i in range(-20,2)]+[bar(2,103.),bar(3,102.),
            bar(4,105.,102.,104.),bar(5,104.,103.,103.8)] +
            [bar(i,104.,103.7,103.8) for i in range(6,11)])

    def evaluate(self,row,minutes,price,bars=None,depth=None):
        now=self.origin+timedelta(minutes=minutes,seconds=20)
        return evaluate_pending_candidate(row,quote={'askPrice':price,'bidPrice':price-.01},
            depth=depth or {'asks':[[price,10000]],'bids':[[price-.01,10000]]},
            candles=self.bars() if bars is None else bars,observed_at=now)

    def test_confirmation_can_wait_for_executable_price_without_moving_zone(self):
        row=self.arm()
        self.assertTrue(valid_initial_pending_candidate(row))
        confirmed=self.evaluate(row,90,104.)
        self.assertTrue(confirmed['timing_trigger']['ready'])
        self.assertFalse(confirmed['execution_ready'])
        self.assertNotIn('first_ready_utc',confirmed)
        ready=self.evaluate(confirmed,105,103.4)
        self.assertTrue(ready['execution_ready'])
        self.assertEqual(ready['entry_zone_revision'],confirmed['entry_zone_revision'])
        self.assertEqual(ready['initial_stop'],90.)
        self.assertLessEqual(ready['estimated_loss_at_stop_usdt'],50.)
        self.assertEqual(ready['timing_trigger']['confirmation_id'],confirmed['timing_trigger']['confirmation_id'])
        later=self.evaluate(ready,120,104.)
        self.assertFalse(later['execution_ready'])
        self.assertEqual(later['first_ready_utc'],ready['first_ready_utc'])

    def test_expired_confirmations_missing_history_and_depth_do_not_grant_ready(self):
        row=self.arm()
        self.assertFalse(self.evaluate(row,150,103.4)['execution_ready'])
        short=[b for b in self.bars() if b[0]>=int(self.origin.timestamp()*1000)+2*900000]
        missing=self.evaluate(row,105,103.4,bars=short)
        self.assertFalse(missing['execution_ready'])
        self.assertEqual(missing['timing_trigger']['reason'],'INCOMPLETE_TIMING_HISTORY')
        depth={'asks':[[103.4,.01],[103.8,10000]],'bids':[[103.39,10000]]}
        self.assertFalse(self.evaluate(row,105,103.4,depth=depth)['execution_ready'])

    def test_v210_keeps_latest_bar_confirmation_rule(self):
        row=self.arm('2.10.0')
        self.assertEqual(row['timing_plan']['timing_version'],'timing-v2')
        result=self.evaluate(row,105,103.4)
        self.assertFalse(result['execution_ready'])
        self.assertFalse(result['timing_trigger']['ready'])

    def test_rollover_markers_without_receipt_cannot_bypass_publication_or_watcher(self):
        row=self.arm()
        for marker in ('rollover_count','rollover_pivot'):
            bad=deepcopy(row)
            if marker=='rollover_count':
                bad[marker]=1
            else:
                bad['timing_plan'][marker]={'price':103.,'confirmed_at_ms':1,'pivot_bar_close_ms':0}
            self.assertFalse(valid_initial_pending_candidate(bad))
            with self.assertRaisesRegex(ValueError,'ROLLOVER_EVIDENCE_INVALID'):
                self.evaluate(bad,105,103.4)

    def test_new_experiment_does_not_pool_legacy_timing(self):
        row=self.evaluate(self.arm(),105,103.4)
        stamped=capture_experiment(row)
        expected=stamped['experiment']
        current=current_experiment(config_hash=self.metadata['versions']['strategy_config_hash'])
        self.assertEqual(expected['strategy_version'],'2.11.0')
        self.assertNotEqual(stamped['experiment_id'],current['experiment_id'])
        legacy=self.evaluate(self.arm('2.10.0'),90,103.4)
        legacy=capture_experiment(legacy)
        accepted,stats=select_experiment([legacy,stamped],expected)
        self.assertEqual(len(accepted),1)
        self.assertEqual(stats['quarantined'],{'different_experiment':1})

    def test_late_breakout_continues_with_fresh_budget_then_finishes_after_four_hours(self):
        from plan_rollover import roll_forward_pending, validate_rollover_candidate
        parent=self.arm()
        metadata=deepcopy(self.metadata)
        candles=[]
        values={12:(103.,100.,102.),13:(102.5,100.5,101.),
                14:(105.,102.5,104.),15:(105.,104.,104.5),16:(104.,103.,103.2)}
        for i in range(-20,17):
            high,low,close=values.get(i,(101.,99.,100.))
            start=int(self.origin.timestamp()*1000)+i*900000
            candles.append([start,close,high,low,close,10.,start+899999])
        parent=self.evaluate(parent,225,104.,bars=candles)
        self.assertEqual(parent['timing_trigger']['progress_stage'],'waiting_retest')
        previous=arm_candidates(metadata,[self.source],armed_at=self.origin+timedelta(seconds=1))
        previous['candidates']=[parent]
        fresh_meta=deepcopy(metadata)
        fresh_meta.update(execution_id='next-run',signal_bar_close_utc=(self.origin+timedelta(hours=4,milliseconds=-1)).isoformat())
        fresh_row=dict(self.source,signal_bar_close_utc=fresh_meta['signal_bar_close_utc'],
                       signal_low_4h=99.,close=104.5,atr14=6.,entry_zone_low=102.,entry_zone_high=104.,
                       initial_stop=97.,risk_budget_usdt=30.,recommended_notional_usdt=600.)
        fresh=arm_candidates(fresh_meta,[fresh_row],armed_at=self.origin+timedelta(minutes=242))
        carried=roll_forward_pending(previous,fresh,rows=[fresh_row],now=self.origin+timedelta(minutes=242))
        self.assertEqual(carried['rollover_diagnostics']['carried_count'],1)
        child=carried['candidates'][0]
        from pending_execution import size_rollover_reference
        size_rollover_reference(child)
        self.assertLessEqual(child['estimated_loss_at_stop_usdt'],30.)
        self.assertLessEqual(child['recommended_notional_usdt'],600.)
        self.assertNotIn('simulated_entry_price',child)
        self.assertTrue(valid_initial_pending_candidate(child))
        self.assertFalse(child['execution_ready'])
        self.assertEqual(child['atr14'],4.)
        self.assertEqual(child['initial_stop'],90.)
        ready=self.evaluate(child,255,103.2,bars=candles)
        self.assertTrue(ready['execution_ready'])
        self.assertTrue(validate_rollover_candidate(ready))
        self.assertLessEqual(ready['estimated_loss_at_stop_usdt'],30.)
        self.assertLessEqual(ready['recommended_notional_usdt'],600.)
        self.assertEqual(ready['entry_zone_low'],103.)
        self.assertEqual(ready['entry_zone_high'],103.6)
        self.assertFalse(self.evaluate(parent,255,103.2,bars=candles)['execution_ready'])

    def test_previous_state_requires_matching_publication_receipt(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder);pending=path/'pending.json';commit=path/'commit.json'
            payload={'execution_id':'a','candidates':[], 'signal_bar_close_utc':self.origin.isoformat(),
                     'strategy_versions':{'strategy_version':'2.11.0'}}
            pending.write_text(json.dumps(payload))
            commit.write_text(json.dumps({'execution_id':'b'}))
            self.assertIsNone(load_rollover_source(pending,commit)[0])
            receipt={'execution_id':'a','status':'committed',
                     'signal_bar_close_utc':payload['signal_bar_close_utc'],
                     'versions':payload['strategy_versions'],
                     'artifacts':{'pending_execution.json':{'bytes':len(pending.read_bytes()),
                         'sha256':hashlib.sha256(pending.read_bytes()).hexdigest()}}}
            commit.write_text(json.dumps(receipt))
            self.assertEqual(load_rollover_source(pending,commit)[0]['execution_id'],'a')
            for field,value in [('status','failed'),('signal_bar_close_utc','wrong'),('versions',{})]:
                changed=deepcopy(receipt);changed[field]=value;commit.write_text(json.dumps(changed))
                self.assertIsNone(load_rollover_source(pending,commit)[0])
            commit.write_text(json.dumps(receipt))
            pending.write_text(json.dumps(dict(payload,candidates=[{'symbol':'ALTERED'}])))
            self.assertIsNone(load_rollover_source(pending,commit)[0])
            self.assertIsNone(load_rollover_source(pending,None)[0])
            pending.write_text('invalid')
            self.assertIsNone(load_rollover_source(pending,commit)[0])


if __name__=='__main__':
    unittest.main()
