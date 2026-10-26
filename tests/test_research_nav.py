import json
import math
from pathlib import Path
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

from pipeline_utils import STRATEGY_VERSION, canonical_sha256, exclusive_lock, PipelineBusyError
from research_nav import (BAR_MS, DAY_MS, HORIZON_MS, NAV_VERSION, identity, portfolio_nav,
                          nav_statistics, connect, run, persist_report, Populations)
from research_evidence import evidence, wilson_interval, window_drawdown
from waiting_comparison import connect as waiting_db, maturity_ms, progress, queued_jobs
from research_experiment import current_experiment
import research_nav_cache as market_cache


class NavTests(unittest.TestCase):
    start = 1788912000000 // DAY_MS * DAY_MS

    def populations(self, values):
        result=Populations(values)
        result.experiments={family:current_experiment(family=family,config_hash='a'*64)
                            for family in ('quality','timing')}
        result.selection={}
        return result

    def row(self, symbol='A', offset=1):
        return {'candidate_id':symbol,'symbol':symbol,'entry_quality_score':80,
                'simulated_entry_price':100.,'initial_stop':90.,
                'quote_observed_utc':datetime.fromtimestamp((self.start+offset)/1000,timezone.utc).isoformat()}

    def data(self, n=3, mark=95., funding=None):
        bars=[{'open_time':self.start+i*BAR_MS,'close_time':self.start+(i+1)*BAR_MS-1,
               'open':100.,'high':101.,'low':94.,'close':100.} for i in range(n)]
        marks=[dict(b,open=mark,high=max(101.,mark),low=min(94.,mark),close=mark) for b in bars]
        return {'bars':bars,'marks':marks,'funding':funding or [],'funding_checked':True,
                'through_ms':self.start+n*BAR_MS}

    def test_unrealized_loss_is_in_nav_before_any_exit(self):
        row=self.row(); end=self.start+3*BAR_MS
        result=portfolio_nav([row],{identity(row):self.data()},end)
        self.assertEqual(result['accepted_hypotheses'],1)
        self.assertEqual(result['closed_hypotheses'],0)
        self.assertAlmostEqual(result['unrealized_pnl_usdt'],-25)
        self.assertAlmostEqual(result['fees_usdt'],.25)
        self.assertAlmostEqual(result['nav_usdt'],9974.75)
        self.assertAlmostEqual(result['mark_nav_max_drawdown_usdt'],25.25)
        self.assertIsNone(result['sharpe_annualized'])

    def test_funding_credit_and_fee_reconciliation(self):
        row=self.row()
        funding=[{'fundingTime':self.start+BAR_MS,'markPrice':100.,'fundingRate':-.001}]
        result=portfolio_nav([row],{identity(row):self.data(mark=100.,funding=funding)},self.start+3*BAR_MS)
        self.assertAlmostEqual(result['funding_usdt'],-.5)
        self.assertAlmostEqual(result['nav_usdt'],10000.25)
        self.assertAlmostEqual(result['nav_usdt'],10000+result['realized_gross_pnl_usdt']+
                               result['unrealized_pnl_usdt']-result['fees_usdt']-result['funding_usdt']-result['exit_slippage_usdt'])
        duplicate=portfolio_nav([row,row],{identity(row):self.data(mark=100.,funding=funding)},self.start+3*BAR_MS)
        self.assertEqual(duplicate['nav_usdt'],result['nav_usdt'])

    def test_contract_exit_is_not_triggered_by_mark_price(self):
        row=self.row(); d=self.data(mark=85.)
        result=portfolio_nav([row],{identity(row):d},self.start+3*BAR_MS)
        self.assertEqual(result['closed_hypotheses'],0)
        self.assertAlmostEqual(result['unrealized_pnl_usdt'],-75)
        d['bars'][1].update(high=125.,low=85.)
        result=portfolio_nav([row],{identity(row):d},self.start+3*BAR_MS)
        self.assertEqual(result['closed_hypotheses'],1)
        self.assertEqual(result['ambiguous_hypotheses'],1)
        self.assertEqual(result['hypotheses'][0]['exit_price'],90)
        self.assertAlmostEqual(result['nav_usdt'],9948.85)

    def test_missing_mark_and_funding_are_not_zero_returns(self):
        row=self.row(); d=self.data(); d['marks'].pop(1)
        result=portfolio_nav([row],{identity(row):d},self.start+3*BAR_MS)
        self.assertEqual(result['status'],'incomplete_data')
        self.assertIsNone(result['nav_usdt'])
        d=self.data();d['funding_checked']=False
        self.assertIsNone(portfolio_nav([row],{identity(row):d},self.start+3*BAR_MS)['nav_usdt'])

    def test_capacity_filter_and_exact_boundary_entry(self):
        rows=[self.row(c,offset=0) for c in 'ABCDE']
        result=portfolio_nav(rows,{identity(r):self.data() for r in rows},self.start+3*BAR_MS)
        self.assertEqual(result['accepted_hypotheses'],3)
        self.assertEqual(result['rejected']['capacity_or_symbol_overlap'],2)
        self.assertEqual(result['curve'][0]['unrealized_pnl_usdt'],0)

    def test_future_entry_and_future_bars_cannot_change_nav(self):
        row=self.row(); d=self.data(); end=self.start+2*BAR_MS
        first=portfolio_nav([row],{identity(row):d},end)
        d['bars'][2].update(high=300.,low=1.)
        second=portfolio_nav([row,self.row('B',3*BAR_MS)],{identity(row):d},end)
        self.assertEqual(first['nav_usdt'],second['nav_usdt'])
        self.assertEqual(first['closed_hypotheses'],second['closed_hypotheses'])

    def test_closed_trade_reconciles_with_existing_forward_replay(self):
        from strategy_research import replay
        row=self.row(offset=0)
        row.update(lifecycle={'strategy_version':STRATEGY_VERSION},entry_quality_version='diagnostic-v1')
        d=self.data(n=288,mark=100.)
        d['bars'][12].update(high=125.)
        nav=portfolio_nav([row],{identity(row):d},self.start+HORIZON_MS)
        replayed=replay(row,d['bars'],d['funding'],self.start+HORIZON_MS)
        self.assertAlmostEqual(nav['nav_usdt']-10000,replayed['net_r']*50)

    def test_daily_sharpe_includes_flat_days_and_minimum(self):
        curve=[];value=10000.
        for day in range(32):
            if day: value*=1+(0.001 if day%2 else 0.)
            curve.append({'at_ms':self.start+day*DAY_MS,'nav_usdt':value})
        result=nav_statistics(curve)
        self.assertEqual(result['daily_returns_n'],31)
        self.assertGreater(result['sharpe_annualized'],0)
        self.assertIsNone(nav_statistics(curve[:30])['sharpe_annualized'])
        self.assertIsNone(nav_statistics([dict(r,nav_usdt=10000.) for r in curve])['sharpe_annualized'])
        # A missing day is not bridged by a two-day return labelled as daily.
        self.assertEqual(nav_statistics(curve[:10]+curve[11:])['daily_returns_n'],29)

    def test_nav_inputs_and_reports_are_immutable(self):
        with tempfile.TemporaryDirectory() as folder:
            db=connect(Path(folder)/'nav.db')
            db.execute('INSERT INTO inputs VALUES(?,?)',('a','{}'));db.commit()
            with self.assertRaises(sqlite3.IntegrityError): db.execute("UPDATE inputs SET payload='[]'")
            with self.assertRaises(sqlite3.IntegrityError): db.execute('DELETE FROM inputs')
            db.close()
            result=run(Path(folder),offline=True,now=datetime.fromtimestamp(self.start/1000,timezone.utc))
            self.assertEqual(result['market_items_attempted'],0)
            self.assertEqual(result['portfolios']['timing_IMMEDIATE']['status'],'incomplete_data')
            self.assertIsNone(result['portfolios']['timing_IMMEDIATE']['nav_usdt'])

    def test_wilson_and_missing_evidence_cannot_promote(self):
        self.assertIsNone(wilson_interval(0,0))
        lo,hi=wilson_interval(4,4)
        self.assertLess(lo,.6);self.assertAlmostEqual(hi,1)
        r=evidence({'promotion_allowed':True,'chosen_variant':'quality_70'}, {}, datetime.now(timezone.utc))
        self.assertFalse(r['promotion_ready'])
        self.assertIn('NAV_VERSION_MISSING_OR_MISMATCH',r['blockers'])

    def test_existing_gates_cannot_bypass_stale_or_worse_mark_nav(self):
        from research_experiment import current_experiment
        experiment=current_experiment(config_hash='fixture-config')
        envelope={'experiment':experiment,'experiment_id':experiment['experiment_id']}
        start=self.start; end=start+4*BAR_MS
        curve=[{'at_ms':start+i*BAR_MS,'nav_usdt':10000.} for i in range(5)]
        good={'status':'complete_through_as_of','daily_returns_n':30,'curve':curve,'ambiguous_hypotheses':0,**envelope}
        now=datetime.fromtimestamp(end/1000,timezone.utc)
        nav={'strategy_version':STRATEGY_VERSION,'nav_version':NAV_VERSION,'as_of_ms':end,
             'generated_at':now.isoformat(),'portfolios':{'quality_baseline':good,'quality_quality_70':good},**envelope}
        report={'promotion_allowed':True,'chosen_variant':'quality_70','validation_start_ms':start,
                'holdout_start_ms':start+2*BAR_MS,'holdout_end_ms':end,**envelope}
        self.assertTrue(evidence(report,nav,now)['promotion_ready'])
        bad=dict(good,curve=[dict(p,nav_usdt=9990. if i==1 else 10000.) for i,p in enumerate(curve)])
        nav['portfolios']['quality_quality_70']=bad
        self.assertIn('VALIDATION_MARK_DRAWDOWN_WORSE_THAN_BASELINE',evidence(report,nav,now)['blockers'])
        nav['generated_at']=datetime.fromtimestamp((end-3600000)/1000,timezone.utc).isoformat()
        self.assertIn('NAV_STALE',evidence(report,nav,now)['blockers'])

    def test_history_manifest_deduplicates_without_overwriting_revisions(self):
        with tempfile.TemporaryDirectory() as folder:
            db=connect(Path(folder)/'nav.db')
            payload={'portfolios':{'A':{'curve':[{'at_ms':1,'nav_usdt':10000.}],
                                      'event_ledger':[],'hypotheses':[]}}}
            persist_report(db,payload);persist_report(db,payload)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM nav_records').fetchone()[0],1)
            payload['portfolios']['A']['curve'][0]['nav_usdt']=9999.
            persist_report(db,payload)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM nav_records').fetchone()[0],2)
            old=json.loads(db.execute('SELECT payload FROM nav_records WHERE id=1').fetchone()[0])
            self.assertEqual(old['value']['nav_usdt'],10000.)
            with self.assertRaises(sqlite3.IntegrityError):db.execute('DELETE FROM nav_records')
            db.close()

    def test_telegram_summary_cannot_present_missing_nav_as_performance(self):
        from telegram_delivery import build_research_summary
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)
            (path/'research_nav_report.json').write_text(json.dumps({'portfolios':{
                'timing_IMMEDIATE':{'status':'incomplete_data','nav_usdt':None},
                'timing_PULLBACK':{'status':'no_entries','nav_usdt':10000}}}))
            message=build_research_summary(path)
            self.assertIn('NAV 資料未齊',message)
            self.assertIn('不代表績效為零',message)
            self.assertNotIn('NAV 10000',message)

    def test_window_drawdown_uses_window_opening_equity(self):
        curve=[{'at_ms':i*BAR_MS,'nav_usdt':v} for i,v in enumerate([9000.,8900.,9200.])]
        self.assertEqual(window_drawdown(curve,0,2*BAR_MS),100)
        self.assertIsNone(window_drawdown(curve,0,3*BAR_MS))

    def test_maturity_and_fair_queue_do_not_starve_later_jobs(self):
        a,b=self.row('A'),self.row('B')
        entries={'A':a,'B':b}; now=self.start+HORIZON_MS+BAR_MS
        self.assertEqual(maturity_ms(a),now)
        self.assertEqual(progress(entries,{},now-1)['pending_horizon'],2)
        self.assertEqual(progress(entries,{},now)['mature_awaiting_data'],2)
        with tempfile.TemporaryDirectory() as folder:
            db=waiting_db(Path(folder)/'waiting.db')
            db.execute('INSERT INTO work_queue VALUES(?,?)',('A',1));db.commit()
            self.assertEqual(queued_jobs(db,entries,{},now),['B','A'])
            self.assertEqual(queued_jobs(db,entries,{'A':{}},now),['B'])
            db.close()

    def clock(self, bars):
        # Five seconds publication allowance in run().
        return datetime.fromtimestamp((self.start+bars*BAR_MS+5001)/1000,timezone.utc)

    def fetched_range(self, proxy, end):
        start=int(datetime.fromisoformat(proxy['quote_observed_utc']).timestamp()*1000)
        result=self.data(n=(end-self.start)//BAR_MS,mark=100.)
        for kind in ('bars','marks'):
            result[kind]=[bar for bar in result[kind] if bar['open_time']>=start]
        return result

    def test_shared_symbol_fetch_and_incremental_tail_preserve_nav(self):
        a=self.row('A',0); b=dict(self.row('A',BAR_MS+1),candidate_id='second')
        pops=self.populations({'timing_IMMEDIATE':[a,b],'quality_baseline':[a]})
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',return_value=pops), \
                patch('research_nav.fetch_inputs',side_effect=self.fetched_range) as fetch:
            path=Path(folder)
            first=run(path,now=self.clock(3))
            self.assertEqual(fetch.call_count,1)
            self.assertEqual(first['batch']['status'],'complete')
            self.assertEqual(first['deferred_inputs'],0)
            expected=portfolio_nav([a,b],{identity(a):self.data(mark=100.),identity(b):self.data(mark=100.)},self.start+3*BAR_MS)
            self.assertEqual(first['portfolios']['timing_IMMEDIATE']['nav_usdt'],expected['nav_usdt'])
            second=run(path,now=self.clock(5))
            self.assertEqual(fetch.call_count,2)
            proxy,end=fetch.call_args.args
            self.assertEqual(int(datetime.fromisoformat(proxy['quote_observed_utc']).timestamp()*1000),self.start+3*BAR_MS)
            self.assertEqual(end,self.start+5*BAR_MS)
            self.assertEqual(second['batch']['status'],'complete')
            with sqlite3.connect(path/'research_nav.sqlite3') as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM market_bars').fetchone()[0],10)
                payloads=[json.loads(r[0]) for r in db.execute('SELECT payload FROM inputs')]
                self.assertTrue(all(r['input_schema']==market_cache.CACHE_SCHEMA for r in payloads))
                self.assertTrue(all('bars' not in r for r in payloads))

    def test_batch_cutoff_and_membership_are_frozen_until_complete(self):
        a,b,c=self.row('A',0),self.row('B',0),self.row('C',0)
        pops=self.populations({'timing_IMMEDIATE':[a,b]})
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',side_effect=lambda _:pops), \
                patch('research_nav.fetch_inputs',side_effect=self.fetched_range) as fetch:
            path=Path(folder)
            first=run(path,now=self.clock(3),max_fetch=1)
            self.assertEqual(first['batch']['status'],'collecting')
            pops['timing_IMMEDIATE'].append(c)  # backfilled older receipt joins next batch
            second=run(path,now=self.clock(5),max_fetch=1)
            self.assertEqual(second['batch']['status'],'complete')
            self.assertEqual(second['as_of_ms'],first['as_of_ms'])
            self.assertEqual(second['batch']['id'],first['batch']['id'])
            self.assertEqual(second['batch']['observations'],2)
            self.assertEqual(second['batch']['valuation_lag_seconds'],2*BAR_MS/1000)
            third=run(path,now=self.clock(6),max_fetch=3)
            self.assertEqual(third['as_of_ms'],self.start+6*BAR_MS)
            self.assertNotEqual(third['batch']['id'],first['batch']['id'])
            self.assertEqual(third['batch']['observations'],3)
            self.assertEqual(third['batch']['status'],'complete')

    def test_offline_has_no_fetch_and_never_advances_incomplete_batch(self):
        row=self.row('A',0)
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',return_value=self.populations({'quality_baseline':[row]})), \
                patch('research_nav.fetch_inputs') as fetch:
            path=Path(folder)
            first=run(path,offline=True,now=self.clock(3))
            later=run(path,offline=True,now=self.clock(9))
            fetch.assert_not_called()
            self.assertEqual(first['as_of_ms'],later['as_of_ms'])
            self.assertEqual(later['deferred_inputs'],1)
            self.assertIsNone(later['portfolios']['quality_baseline']['nav_usdt'])

    def test_legacy_input_migrates_without_network_replay_or_mutation(self):
        row=self.row('A',0); old=self.data(mark=100.)
        digest=canonical_sha256([NAV_VERSION,identity(row),self.start+3*BAR_MS])
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',return_value=self.populations({'quality_baseline':[row]})), \
                patch('research_nav.fetch_inputs',side_effect=self.fetched_range) as fetch:
            path=Path(folder)
            db=connect(path/'research_nav.sqlite3')
            original=json.dumps(old)
            db.execute('INSERT INTO inputs VALUES(?,?)',(digest,original));db.commit();db.close()
            result=run(path,now=self.clock(5))
            self.assertEqual(result['batch']['legacy_ranges_seeded'],1)
            self.assertEqual(result['batch']['status'],'complete')
            self.assertEqual(fetch.call_count,1)
            self.assertEqual(fetch.call_args.args[0]['quote_observed_utc'],
                             datetime.fromtimestamp((self.start+3*BAR_MS)/1000,timezone.utc).isoformat())
            with sqlite3.connect(path/'research_nav.sqlite3') as db:
                self.assertEqual(db.execute('SELECT payload FROM inputs WHERE id=?',(digest,)).fetchone()[0],original)
            fetch.reset_mock()
            # Same cutoff uses immutable manifest and does not repeat I/O.
            same=run(path,offline=True,now=self.clock(5))
            fetch.assert_not_called()
            self.assertEqual(same['portfolios']['quality_baseline']['nav_usdt'],result['portfolios']['quality_baseline']['nav_usdt'])

    def test_partial_legacy_funding_coverage_and_manifest_event_freeze(self):
        with tempfile.TemporaryDirectory() as folder:
            db=connect(Path(folder)/'nav.db')
            data=self.data(mark=100.)
            market_cache.store_range(db,'A',self.start+1,self.start+3*BAR_MS,data)
            cached=market_cache.load_range(db,'A',self.start,self.start+3*BAR_MS)
            self.assertEqual(market_cache.missing_cells(cached,self.start,self.start+3*BAR_MS),[self.start])
            market_cache.store_range(db,'A',self.start,self.start+BAR_MS,self.data(n=1,mark=100.))
            cached=market_cache.load_range(db,'A',self.start,self.start+3*BAR_MS)
            assembled=market_cache.assemble(cached,self.start,self.start+3*BAR_MS)
            manifest=market_cache.input_manifest('A',self.start,assembled)
            self.assertEqual(manifest['funding'],[])
            later=self.data(mark=100.,funding=[{'fundingTime':self.start+BAR_MS,'markPrice':100.,'fundingRate':.001}])
            market_cache.store_range(db,'A',self.start,self.start+3*BAR_MS,later)
            self.assertEqual(market_cache.resolve_input(db,manifest)['funding'],[])
            db.close()

    def test_partial_market_response_is_not_cached_as_complete(self):
        row=self.row('A',0); bad=self.data(mark=100.);bad['marks'].pop(1)
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',return_value=self.populations({'quality_baseline':[row]})), \
                patch('research_nav.fetch_inputs',return_value=bad):
            path=Path(folder)
            result=run(path,now=self.clock(3))
            self.assertEqual(result['deferred_inputs'],1)
            self.assertIsNone(result['portfolios']['quality_baseline']['nav_usdt'])
            with sqlite3.connect(path/'research_nav.sqlite3') as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM market_funding_coverage').fetchone()[0],0)
                self.assertEqual(db.execute('SELECT COUNT(*) FROM market_bars').fetchone()[0],0)

    def test_shared_data_conflicts_fail_closed_and_tables_are_immutable(self):
        with tempfile.TemporaryDirectory() as folder:
            db=connect(Path(folder)/'nav.db')
            market_cache.store_range(db,'A',self.start,self.start+3*BAR_MS,self.data(mark=100.))
            changed=self.data(mark=100.); changed['bars'][1]['close']=99.
            with self.assertRaisesRegex(ValueError,'CONFLICTING_CLOSED_BAR'):
                market_cache.store_range(db,'A',self.start,self.start+3*BAR_MS,changed)
            for table in ('market_bars','market_funding_coverage'):
                with self.assertRaises(sqlite3.IntegrityError):db.execute(f'DELETE FROM {table}')
            db.close()

    def test_quality_reserved_share_and_failed_jobs_yield_other_slots(self):
        rows=[self.row(c,0) for c in 'ABCD']
        pops=self.populations({'quality_baseline':[rows[0]],'timing_IMMEDIATE':rows[1:]})
        def fetch(proxy,end):
            if proxy['symbol']=='A':raise OSError('offline')
            return self.fetched_range(proxy,end)
        with tempfile.TemporaryDirectory() as folder, \
                patch('research_nav.load_populations',return_value=pops), \
                patch('research_nav.fetch_inputs',side_effect=fetch) as mocked:
            path=Path(folder)
            run(path,now=self.clock(3),max_fetch=2)
            run(path,now=self.clock(5),max_fetch=2)
            run(path,now=self.clock(6),max_fetch=2)
            symbols=[call.args[0]['symbol'] for call in mocked.call_args_list]
            self.assertEqual(symbols.count('A'),3)
            self.assertEqual(set(symbols),set('ABCD'))
            self.assertTrue(all(symbols.count(c)==1 for c in 'BCD'))
        jobs=market_cache.range_jobs({'A':{0},'B':{0}},{'A':{0}})
        first=market_cache.select_jobs(jobs,{},1)[0]
        self.assertEqual(first['symbol'],'A')
        self.assertEqual(market_cache.select_jobs(jobs,{first['id']:1},1)[0]['symbol'],'B')

    def test_python_entrypoint_obeys_lock_and_missing_frozen_source_fails_closed(self):
        row=self.row('A',0)
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)
            with exclusive_lock(path/'.research_nav.lock'):
                with self.assertRaises(PipelineBusyError):run(path,offline=True,now=self.clock(3))
            with patch('research_nav.load_populations',return_value=self.populations({'quality_baseline':[row]})):
                run(path,offline=True,now=self.clock(3))
            with patch('research_nav.load_populations',return_value=self.populations({'quality_baseline':[]})):
                with self.assertRaisesRegex(ValueError,'BATCH_SOURCE_OBSERVATION_MISSING'):
                    run(path,offline=True,now=self.clock(5))


if __name__=='__main__':
    unittest.main()
