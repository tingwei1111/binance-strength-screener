import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pipeline_utils import STRATEGY_VERSION
from strategy_research import (BAR_MS, HORIZON_MS, replay, excursions, validate_path, funding_cost,
                               independently_select, calibrate, init_db, promote, rollback, attribute_position, run)
from entry_quality import apply_promoted_policy
from pending_execution import arm_candidates, merge_pre_breakout
from tests.test_pre_breakout import row as pre_row
from pre_breakout import build_watchlist


class ResearchTests(unittest.TestCase):
    start=1788739200000

    def bars(self):
        return [{'open_time':t,'close_time':t+BAR_MS-1,'open':100.,'high':101.,'low':99.,'close':100.}
                for t in range(self.start,self.start+HORIZON_MS+BAR_MS,BAR_MS)]

    def observation(self):
        return {'candidate_id':'A','symbol':'AAAUSDT','quote_observed_utc':datetime.fromtimestamp(self.start/1000,timezone.utc).isoformat(),
                'initial_stop':90,'simulated_entry_price':100,'entry_quality_score':80,'entry_quality_version':'diagnostic-v1',
                'lifecycle':{'signal_id':'A','strategy_version':STRATEGY_VERSION},'signal_bar_close_utc':'a'}

    def test_no_next_open_and_cost_attribution(self):
        bars=self.bars(); bars[-2].update(open=102,high=104,low=101,close=103)
        result=replay(self.observation(),bars,[{'fundingTime':self.start+3600000,'fundingRate':.001,'markPrice':100}],self.start+HORIZON_MS)
        self.assertEqual(result['entry_price'],100)
        self.assertAlmostEqual(result['gross_r'],.3)
        self.assertAlmostEqual(result['funding_r'],.01)
        self.assertAlmostEqual(result['net_r'],result['gross_r']-result['fees_r']-result['exit_slippage_r']-result['funding_r'])

    def test_same_bar_stop_precedence_and_gap(self):
        bars=self.bars(); bars[1].update(open=100,high=125,low=89,close=100)
        result=replay(self.observation(),bars,[],self.start+HORIZON_MS)
        self.assertEqual(result['exit_reason'],'STOP'); self.assertTrue(result['execution_ambiguous'])
        bars[1].update(open=85,high=125,low=80,close=100)
        self.assertEqual(replay(self.observation(),bars,[],self.start+HORIZON_MS)['exit_price'],85)

    def test_partial_candle_excursions_are_bounds(self):
        bars=self.bars();bars[0]['high']=150
        result=excursions(bars,self.start+20000,self.start+2*BAR_MS,100,100,10)
        self.assertLess(result['mfe_r_lower'],result['mfe_r_upper'])
        self.assertFalse(result['excursions_exact'])

    def test_missing_bars_and_immature_labels_fail(self):
        with self.assertRaisesRegex(ValueError,'INCOMPLETE'):
            replay(self.observation(),self.bars()[1:],[],self.start+HORIZON_MS)
        with self.assertRaisesRegex(ValueError,'HORIZON_PENDING'):
            replay(self.observation(),self.bars(),[],self.start+1000)
        with self.assertRaisesRegex(ValueError,'FUNDING_MARK'):
            funding_cost([{'fundingTime':self.start+1000,'fundingRate':.01}],self.start,self.start+2000,1)

    def test_partial_exit_funding_and_r(self):
        position={'position_id':'p','status':'CLOSED','entry_time_utc':datetime.fromtimestamp(self.start/1000,timezone.utc).isoformat(),
                  'entry_price':100,'initial_stop':90,'original_size_notional':1000,'size_notional':0,'exit_price':120}
        def at(delta):return datetime.fromtimestamp((self.start+delta)/1000,timezone.utc).isoformat()
        events=[{'event_type':'REDUCE','event_time_utc':at(BAR_MS),'size_before_notional':1000,'size_after_notional':500,'reference_price':110},
                {'event_type':'CLOSE','event_time_utc':at(3*BAR_MS),'size_before_notional':500,'size_after_notional':0,'reference_price':120}]
        result=attribute_position(position,events,self.bars(),[{'fundingTime':self.start+2*BAR_MS,'fundingRate':.001,'markPrice':100}],self.start+3*BAR_MS)
        self.assertEqual(result['gross_realized_usdt'],150)
        self.assertAlmostEqual(result['funding_usdt'],.5)
        self.assertEqual(result['initial_risk_usdt'],100)

    def outcomes(self):
        rows=[]
        for day in range(92):
            for i in range(8):
                t=self.start+(day*24+i*3)*3600000
                rows.append({'signal_id':f'{day}:{i}','symbol':'A','entry_ms':t,'exit_ms':t+3600000,
                             'score':85 if i%2 else 55,'score_version':'diagnostic-v1','strategy_version':STRATEGY_VERSION,
                             'signal_bar':f'{day}:{i}','net_r':1 if i%2 else -1,'entry_price':100,'initial_stop':90,
                             'execution_ambiguous':False})
        return rows

    def test_independent_portfolio_selects_later_candidate(self):
        rows=self.outcomes()[:2]
        rows[1]['signal_id']=rows[0]['signal_id']
        self.assertEqual(independently_select(rows,0)[0]['score'],55)
        self.assertEqual(independently_select(rows,70)[0]['score'],85)

    def test_purged_validation_and_positive_promotion(self):
        report=calibrate(self.outcomes())
        self.assertTrue(report['promotion_allowed'])
        self.assertFalse(calibrate(self.outcomes()[:10])['promotion_allowed'])
        with tempfile.TemporaryDirectory() as folder:
            db=sqlite3.connect(':memory:');init_db(db);path=Path(folder)/'active.json'
            report['data_end_ms']=self.outcomes()[-1]['exit_ms']
            result=promote(db,report,path,datetime.now(timezone.utc))
            self.assertEqual(result['scope'],'simulation_entry_quality_only')
            row={'execution_ready':True,'entry_quality_score':60,'status':'READY'}
            apply_promoted_policy(row,path)
            self.assertFalse(row['execution_ready']); self.assertTrue(row['research_execution_eligible'])
            self.assertEqual(promote(db,report,path,datetime.now(timezone.utc))['id'],result['id'])
            with self.assertRaises(sqlite3.IntegrityError):db.execute('DELETE FROM promotion_events')

    def test_holdout_losses_prevent_promotion(self):
        rows=self.outcomes()
        for r in rows:
            if r['entry_ms']>=self.start+60*86400000:r['net_r']=-1
        self.assertFalse(calibrate(rows)['promotion_allowed'])

    def test_auto_rollback_does_not_repromote_same_version(self):
        with tempfile.TemporaryDirectory() as folder:
            db=sqlite3.connect(':memory:');init_db(db);path=Path(folder)/'active.json'
            report=calibrate(self.outcomes());report['data_end_ms']=self.outcomes()[-1]['exit_ms']
            activated=datetime.fromtimestamp((self.start-1)/1000,timezone.utc)
            policy=promote(db,report,path,activated)
            bad=[dict(r,net_r=-1) for r in self.outcomes()]
            result=rollback(db,policy,bad,path,datetime.now(timezone.utc))
            self.assertEqual(result['status'],'rolled_back')
            self.assertEqual(result['minimum_score'],0)
            self.assertEqual(promote(db,report,path,datetime.now(timezone.utc))['status'],'rolled_back')

    def test_portfolio_never_exceeds_three_slots(self):
        rows=[]
        for i,r in enumerate(self.outcomes()[:8]):
            rows.append(dict(r,signal_id=str(i),symbol=str(i),entry_ms=self.start,exit_ms=self.start+HORIZON_MS))
        self.assertEqual(len(independently_select(rows,0)),3)

    def test_score_calibration_does_not_fill_missing_evidence(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'active_entry_policy.json'
            path.with_name('entry_quality_calibration.json').write_text(json.dumps({
                'strategy_version':STRATEGY_VERSION,'bins':[{'score_low':70,'score_high':80,
                 'win_rate':.6,'expected_net_r':.2,'n':10,'calibrated':False}]}))
            row={'execution_ready':True,'entry_quality_score':75,'status':'READY'}
            apply_promoted_policy(row,path)
            self.assertIsNone(row['calibrated_win_rate'])
            self.assertIsNone(row['calibrated_expected_net_r'])

    def test_empty_database_reports_collecting(self):
        with tempfile.TemporaryDirectory() as folder:
            report=run(Path(folder),fetch_market=False)
            self.assertFalse(report['promotion_allowed'])
            self.assertEqual(report['completed_outcomes'],0)

    def test_prebreakout_arms_above_trigger_and_deduplicates(self):
        meta={'signal_bar_close_utc':'2026-09-07T00:00:00Z','generated_utc':'2026-09-07T00:00:05Z',
              'market_regime':{'state':'risk_on','multiplier':1},'versions':{'strategy_version':STRATEGY_VERSION}}
        row=pre_row('A');row['futures_tick_size']=.01
        _,watch=build_watchlist({'metadata':meta,'ranking':[row]})
        pending=arm_candidates(meta,[],armed_at=datetime(2026,9,7,0,0,5,tzinfo=timezone.utc))
        result=merge_pre_breakout(meta,[row],watch,pending)
        c=result['candidates'][0]
        self.assertEqual(c['signal_origin'],'pre_breakout')
        self.assertGreaterEqual(c['entry_zone_low'],watch[0]['entry_trigger'])
        self.assertEqual(c['lifecycle']['entry_mode'],'BREAKOUT')
        self.assertEqual(merge_pre_breakout(meta,[row],watch,result)['candidate_count'],1)


if __name__=='__main__': unittest.main()
