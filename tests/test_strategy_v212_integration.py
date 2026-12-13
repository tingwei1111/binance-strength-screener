"""Versioned no-rollover/1R wiring without changing the v3 entry conditions."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
import json
import sqlite3
import tempfile
import unittest

from finalize_quality_picks import apply_pending_rollover_policy
from pending_execution import arm_candidates, evaluate_pending_candidate, watch_pending
from pipeline_utils import canonical_sha256, parse_utc
from run_daily_pipeline import valid_initial_pending_candidate
from strategy_policy import CURRENT_STRATEGY_VERSION, exit_policy_for_version
from signal_lifecycle import from_mapping, record


class StrategyV212IntegrationTests(unittest.TestCase):
    origin = datetime(2026, 9, 11, tzinfo=timezone.utc)

    def arm(self, version=CURRENT_STRATEGY_VERSION, *, budget=100., ttl=4., minutes=0):
        metadata = dict(execution_id='integration',
            signal_bar_close_utc=(self.origin-timedelta(milliseconds=1)).isoformat(),
            market_regime={'state':'risk_on'},
            versions={'strategy_version':version, 'strategy_config_hash':canonical_sha256(version),
                      'code_version':'fixed-code'})
        source = dict(symbol='TESTUSDT',strength_rank=1,long_candidate=True,
            quality_contract_risk_pass=True,execution_state='normal',execution_ready=False,
            entry_status='waiting_15m_confirmation',recommended_notional_usdt=1000.,
            entry_zone_low=99.,entry_zone_high=101.,initial_stop=90.,close=100.,ema20=98.,
            atr14=4.,ema20_slope_atr=.1,four_hour_uptrend=True,daily_uptrend=True,
            trade_setup='volume_breakout',prior_high_20=99.,vcp_contraction_ratio=2.,
            volume_dryup_ratio=3.,futures_tick_size=.01,futures_step_size=.1,risk_budget_usdt=budget)
        before=deepcopy(source)
        payload=arm_candidates(metadata,[source],armed_at=self.origin+timedelta(minutes=minutes,seconds=1),ttl_hours=ttl)
        self.assertEqual(source,before)
        return payload

    def bars(self):
        def bar(i,high=101.,low=99.,close=100.):
            start=int(self.origin.timestamp()*1000)+i*900000
            return [start,close,high,low,close,10.,start+899999]
        return ([bar(i) for i in range(-20,2)]+[bar(2,103.),bar(3,102.),
            bar(4,105.,102.,104.),bar(5,104.,103.,103.8)] +
            [bar(i,104.,103.7,103.8) for i in range(6,17)])

    def evaluate(self,row,minutes=105,price=103.4):
        return evaluate_pending_candidate(row,quote={'askPrice':price,'bidPrice':price-.01},
            depth={'asks':[[price,10000]],'bids':[[price-.01,10000]]},
            candles=self.bars(),observed_at=self.origin+timedelta(minutes=minutes,seconds=20))

    def test_newer_policy_keeps_historical_v212_timing_and_identity(self):
        row = self.arm('2.12.0')['candidates'][0]
        self.assertEqual(row['strategy_version'], '2.12.0')
        self.assertEqual(row['timing_plan']['timing_version'], 'timing-v3')
        self.assertTrue(valid_initial_pending_candidate(row, expected_strategy_version='2.12.0'))
        self.assertEqual(self.evaluate(row)['trade_exit_plan']['target_r'], 1.)

    def test_new_plan_keeps_v3_original_signal_ttl_and_caps_only_pending_budget(self):
        payload=self.arm(ttl=8.,minutes=120)
        row=payload['candidates'][0]
        self.assertEqual(row['timing_plan']['timing_version'],'timing-v3')
        self.assertEqual(row['strategy_version'],CURRENT_STRATEGY_VERSION)
        self.assertEqual(row['exit_policy'],exit_policy_for_version('2.12.0'))
        self.assertEqual(row['risk_budget_usdt'],50.)
        self.assertEqual(parse_utc(row['expires_utc']),self.origin+timedelta(hours=4,milliseconds=-1))
        self.assertEqual(row['lifecycle']['expires_at'],row['expires_utc'])
        self.assertEqual(row['base_notional_cap_usdt'],1000.)
        self.assertEqual(row['initial_stop'],90.)
        self.assertTrue(valid_initial_pending_candidate(row))
        self.assertNotIn('trade_exit_plan',row)
        self.assertEqual(self.arm(budget=30.)['candidates'][0]['risk_budget_usdt'],30.)

    def test_ready_one_r_uses_quantity_vwap_and_original_stop(self):
        row=self.arm()['candidates'][0]
        before=deepcopy(row)
        result=self.evaluate(row)
        self.assertEqual(row,before)
        self.assertTrue(result['execution_ready'])
        self.assertLessEqual(result['estimated_loss_at_stop_usdt'],50.)
        exit_plan=result['trade_exit_plan']
        self.assertEqual(exit_plan['entry_reference_price'],result['simulated_entry_price'])
        self.assertEqual(exit_plan['initial_stop'],row['initial_stop'])
        self.assertEqual(exit_plan['target_price'],result['simulated_entry_price']*2-row['initial_stop'])
        self.assertEqual(exit_plan['entry_reference_utc'],result['quote_observed_utc'])
        self.assertTrue(exit_plan['target_is_before_costs'])
        self.assertEqual(parse_utc(exit_plan['time_exit_reference_utc']),
                         parse_utc(result['quote_observed_utc'])+timedelta(hours=24))

    def test_waiting_quote_cannot_keep_prior_ready_exit_reference(self):
        ready=self.evaluate(self.arm()['candidates'][0])
        waiting=self.evaluate(ready,minutes=120,price=104.)
        self.assertFalse(waiting['execution_ready'])
        self.assertNotIn('trade_exit_plan',waiting)
        self.assertEqual(waiting['entry_zone_revision'],ready['entry_zone_revision'])
        self.assertEqual(waiting['initial_stop'],ready['initial_stop'])

    def test_policy_tampering_fails_publication_and_evaluation(self):
        original=self.arm()['candidates'][0]
        variants=[]
        for marker,value in [('rollover',{'count':1}),('rollover_count',1)]:
            row=deepcopy(original);row[marker]=value;variants.append(row)
        row=deepcopy(original);row['timing_plan']['rollover_pivot']={'price':103.};variants.append(row)
        row=deepcopy(original);row['expires_utc']=(self.origin+timedelta(hours=8)).isoformat();variants.append(row)
        row=deepcopy(original);row['lifecycle']['expires_at']=(self.origin+timedelta(hours=8)).isoformat();variants.append(row)
        row=deepcopy(original);row['exit_policy']['target_r']=2.;variants.append(row)
        row=deepcopy(original);row['risk_budget_usdt']=100.;variants.append(row)
        for row in variants:
            with self.subTest(row=row):
                self.assertFalse(valid_initial_pending_candidate(row))
                with self.assertRaises(ValueError):
                    self.evaluate(row)

    def test_downgraded_candidate_cannot_escape_new_publication_or_watcher(self):
        payload=self.arm()
        row=payload['candidates'][0]
        row['strategy_version']=row['lifecycle']['strategy_version']='2.11.0'
        row.pop('exit_policy')
        row['expires_utc']=(self.origin+timedelta(hours=8)).isoformat()
        row['lifecycle']['expires_at']=row['expires_utc']
        self.assertFalse(valid_initial_pending_candidate(row,expected_strategy_version='2.12.0'))
        with self.assertRaises(ValueError):
            apply_pending_rollover_policy(payload,rows=[],previous_pending=None,previous_commit=None)
        with tempfile.TemporaryDirectory() as directory:
            state=Path(directory)/'pending_execution.json';output=Path(directory)/'ready.json'
            state.write_text(json.dumps(payload))
            with self.assertRaises(ValueError):
                watch_pending(state,output,observed_at=self.origin+timedelta(minutes=105),
                              fetcher=lambda _:self.fail('downgraded candidate requested market data'))
            self.assertFalse(output.exists())
            self.assertFalse((Path(directory)/'signal_lifecycle.sqlite3').exists())

    def test_ledger_restore_cannot_change_publication_strategy(self):
        payload=self.arm();row=payload['candidates'][0]
        prior=deepcopy(row['lifecycle'])
        prior.update(strategy_version='2.11.0',as_of_timestamp=(self.origin+timedelta(minutes=1)).isoformat())
        with tempfile.TemporaryDirectory() as directory:
            state=Path(directory)/'pending_execution.json';output=Path(directory)/'ready.json'
            state.write_text(json.dumps(payload))
            with sqlite3.connect(Path(directory)/'signal_lifecycle.sqlite3') as db:
                record(db,from_mapping(prior))
            with self.assertRaises(ValueError):
                watch_pending(state,output,observed_at=self.origin+timedelta(minutes=105),
                              fetcher=lambda _:self.fail('mismatched ledger requested market data'))
            self.assertFalse(output.exists())

    def test_unknown_future_envelope_without_row_version_is_not_legacy(self):
        payload=self.arm()
        payload['strategy_versions']['strategy_version']='2.99.0'
        row=payload['candidates'][0]
        row.pop('strategy_version');row.pop('lifecycle');row.pop('exit_policy')
        self.assertFalse(valid_initial_pending_candidate(row,expected_strategy_version='2.99.0'))
        with self.assertRaises(ValueError):
            apply_pending_rollover_policy(payload,rows=[],previous_pending=None,previous_commit=None)
        with tempfile.TemporaryDirectory() as directory:
            state=Path(directory)/'pending_execution.json';output=Path(directory)/'ready.json'
            state.write_text(json.dumps(payload))
            with self.assertRaises(ValueError):
                watch_pending(state,output,observed_at=self.origin+timedelta(minutes=105),
                              fetcher=lambda _:self.fail('unknown strategy requested market data'))
            self.assertFalse(output.exists())
            self.assertFalse((Path(directory)/'signal_lifecycle.sqlite3').exists())

    def test_original_four_hour_expiry_cannot_become_ready(self):
        result=self.evaluate(self.arm()['candidates'][0],minutes=240)
        self.assertEqual(result['status'],'EXPIRED')
        self.assertFalse(result['execution_ready'])
        self.assertNotIn('trade_exit_plan',result)

    def test_new_finalizer_does_not_even_read_previous_publication(self):
        payload=self.arm()
        before=deepcopy(payload['candidates'])
        with patch('finalize_quality_picks.load_rollover_source',side_effect=AssertionError('legacy state read')):
            result=apply_pending_rollover_policy(payload,rows=[],previous_pending=Path('/unused'),previous_commit=Path('/unused'))
        self.assertEqual(result['candidates'],before)
        self.assertEqual(result['rollover_source_status'],'disabled_by_strategy_policy')
        self.assertEqual(result['rollover_diagnostics']['carried_count'],0)

    def test_legacy_plans_retain_budget_target_and_rollover_path(self):
        payload=self.arm('2.11.0',ttl=8.)
        row=payload['candidates'][0]
        self.assertEqual(row['risk_budget_usdt'],100.)
        self.assertEqual(row['timing_plan']['timing_version'],'timing-v3')
        self.assertNotIn('exit_policy',row)
        self.assertTrue(valid_initial_pending_candidate(row,expected_strategy_version='2.11.0'))
        self.assertEqual(parse_utc(row['expires_utc']),self.origin+timedelta(hours=8,milliseconds=-1))
        result=self.evaluate(row)
        self.assertTrue(result['execution_ready'])
        self.assertNotIn('trade_exit_plan',result)
        with patch('finalize_quality_picks.load_rollover_source',return_value=(None,'NO_PREVIOUS_PUBLICATION')) as load:
            result=apply_pending_rollover_policy(payload,rows=[],previous_pending=None,previous_commit=None)
        load.assert_called_once_with(None,None)
        self.assertEqual(result['rollover_source_status'],'NO_PREVIOUS_PUBLICATION')
        self.assertEqual(self.arm('2.10.0')['candidates'][0]['timing_plan']['timing_version'],'timing-v2')


if __name__ == '__main__':
    unittest.main()
