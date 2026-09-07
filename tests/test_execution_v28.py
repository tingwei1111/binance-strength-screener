"""Failure injection and replay coverage for credible simulation execution."""
import copy
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone

from execution_audit import (MODEL_VERSION, QuoteError, entry_costs, quantity_fill,
                             validate_depth, decision_trace)
from pending_execution import (watch_pending, reconcile_ready_positions,
                               recover_fill_receipts, evaluate_pending_candidate)
from position_guard import run_guard
from position_manager import PositionManager
from strategy_research import attribute_position
from entry_research import record_observations, build_report
from tests import test_execution_watcher as fixtures


class ExecutionV28Tests(unittest.TestCase):
    now = datetime(2026, 9, 7, 12, 15, 20, tzinfo=timezone.utc)

    def depth(self, bid=99.9, ask=100, quantity=100):
        return {'T': int(self.now.timestamp()*1000), 'E': int(self.now.timestamp()*1000),
                'lastUpdateId': 1, 'bids': [[bid, quantity]], 'asks': [[ask, quantity]]}

    def candidate(self, symbol='A', **changes):
        row = fixtures.ExecutionWatcherTests.candidate(symbol=symbol, candidate_id=symbol, plan_id='plan-'+symbol,
            expires_utc=(self.now+timedelta(hours=3)).isoformat(), status='READY', execution_ready=True,
            initial_stop=90, simulated_entry_price=100, recommended_notional_usdt=1000,
            execution_model_version=MODEL_VERSION, execution_depth=self.depth(),
            market_event_time=self.now.isoformat(), received_at=self.now.isoformat(),
            decision_at=self.now.isoformat(), confirmation_bar_close_utc=(self.now-timedelta(seconds=21)).isoformat(),
            quote_observed_utc=self.now.isoformat(), beta_to_btc=1, correlation_cluster='all')
        row.update(changes)
        return row

    def files(self, root, symbols=('A', 'B', 'C')):
        meta = {'execution_id':'run', 'signal_bar_close_utc':'2026-09-07T11:59:59Z',
                'market_regime':{'state':'risk_on'}, 'portfolio_risk':{
                    'portfolio_notional_cap_usdt':1500, 'btc_beta_notional_cap_usdt':1500,
                    'single_symbol_weight_cap':1, 'correlation_cluster_weight_cap':1}}
        ranking=root/'ranking.json'; ranking.write_text(json.dumps({'metadata':meta,'ranking':[
            {'symbol':s,'strength_rank':i+1,'beta_to_btc':1,'correlation_cluster':'all'} for i,s in enumerate(symbols)]}))
        derivatives=root/'derivatives.json'; derivatives.write_text(json.dumps({'metadata':{'execution_id':'run'},'symbols':[]}))
        (root/'position_guard_status.json').write_text(json.dumps({'status':'healthy','observed_at':self.now.isoformat()}))
        return {'ranking_path':ranking,'derivatives_path':derivatives,'database_path':root/'binance_research.sqlite3',
                'output_path':root/'position_state.json','observed_at':self.now}

    def payload(self, rows):
        return {'execution_id':'run','signal_bar_close_utc':'2026-09-07T11:59:59Z',
                'checked_utc':self.now.isoformat(),'candidates':rows}

    def test_depth_rejects_old_missing_time_crossed_unsorted_and_thin(self):
        variants=[dict(self.depth(), T=0), {k:v for k,v in self.depth().items() if k not in ('E','T')},
                  self.depth(bid=101), dict(self.depth(), asks=[[101,10],[100,10]])]
        for depth in variants:
            with self.assertRaises(QuoteError):
                validate_depth(depth,self.now)
        with self.assertRaisesRegex(QuoteError,'INSUFFICIENT'):
            quantity_fill(self.depth(quantity=.01),10,'BUY')

    def test_actual_quantity_crosses_levels(self):
        depth=dict(self.depth(),asks=[[100,1],[110,2]])
        self.assertEqual(quantity_fill(depth,2,'BUY')['price'],105)
        self.assertEqual(quantity_fill(depth,.5,'BUY')['price'],100)

    def test_confirmation_is_requested_before_depth_and_evidence_saved(self):
        calls=[]
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); state=root/'pending.json'
            row=self.candidate(status='PENDING',execution_ready=False)
            state.write_text(json.dumps(self.payload([row])))
            last=int(self.now.timestamp()*1000)-20001
            bars=[[0,99,100,98,99,10,last-900000,100], [0,100,102,99,101,10,last,200]]
            def fetch(url):
                calls.append(url)
                return bars if '/klines' in url else self.depth()
            result=watch_pending(state,root/'ready.json',observed_at=self.now,fetcher=fetch)
            candidate=result['candidates'][0]
            self.assertTrue(candidate['execution_ready'])
            self.assertIn('/klines',calls[0]);self.assertIn('/depth',calls[1])
            self.assertTrue(candidate['execution_quote_valid'])
            self.assertIn('execution_depth',candidate)
            self.assertIn('received_at',candidate)

    def test_replay_ten_times_and_recover_after_closed_position(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); paths=self.files(root)
            stale=self.payload([self.candidate()])
            for _ in range(10):
                reconcile_ready_positions(copy.deepcopy(stale),**paths)
            with sqlite3.connect(paths['database_path']) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM positions').fetchone()[0],1)
                self.assertEqual(db.execute("SELECT count(*) FROM position_events WHERE event_type='OPEN'").fetchone()[0],1)
                db.execute("UPDATE positions SET status='CLOSED', size_notional=0")
            recovered=copy.deepcopy(stale)
            recover_fill_receipts(recovered,paths['database_path'],at=self.now)
            self.assertEqual(recovered['candidates'][0]['status'],'ENTERED')
            self.assertIsNotNone(recovered['candidates'][0]['position_id'])
            reconcile_ready_positions(copy.deepcopy(stale),**paths)
            with sqlite3.connect(paths['database_path']) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM positions').fetchone()[0],1)

    def test_competing_allocators_cannot_overuse_portfolio(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); paths=self.files(root)
            with sqlite3.connect(paths['database_path']) as db:
                PositionManager(db)
            errors=[]
            def allocate(symbol):
                try:
                    reconcile_ready_positions(self.payload([self.candidate(symbol)]),**paths)
                except Exception as exc:
                    errors.append(exc)
            threads=[threading.Thread(target=allocate,args=(symbol,)) for symbol in ('A','B','C')]
            for t in threads:t.start()
            for t in threads:t.join()
            self.assertEqual(errors,[])
            with sqlite3.connect(paths['database_path']) as db:
                self.assertLessEqual(db.execute('SELECT sum(size_notional) FROM positions').fetchone()[0],1500)

    def test_interrupted_position_write_rolls_back_and_retry_opens_once(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);paths=self.files(root)
            original=self.payload([self.candidate()])
            with patch.object(PositionManager,'_event',side_effect=ValueError('injected interruption')):
                reconcile_ready_positions(copy.deepcopy(original),**paths)
            with sqlite3.connect(paths['database_path']) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM positions').fetchone()[0],0)
            reconcile_ready_positions(copy.deepcopy(original),**paths)
            with sqlite3.connect(paths['database_path']) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM positions').fetchone()[0],1)

    def test_notification_failure_retries_committed_event_without_opening_again(self):
        from unittest.mock import patch
        from pending_execution import notify_entries
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);paths=self.files(root)
            payload=self.payload([self.candidate()]);reconcile_ready_positions(payload,**paths)
            with patch('telegram_delivery.read_config',return_value={'bot_token':'test','chat_id':'test'}), \
                 patch('telegram_delivery.TelegramClient'), \
                 patch('telegram_delivery.send_messages_idempotently',side_effect=[RuntimeError('delivery failed'),None]) as send:
                with self.assertRaises(RuntimeError):notify_entries(payload,root)
                notify_entries(payload,root)
                notify_entries(payload,root)
                self.assertEqual(send.call_count,2)
            with sqlite3.connect(paths['database_path']) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM positions').fetchone()[0],1)

    def test_stale_quote_or_protection_failure_cannot_open(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); paths=self.files(root)
            row=self.candidate(market_event_time=(self.now-timedelta(minutes=1)).isoformat(),
                               confirmation_bar_close_utc=(self.now-timedelta(minutes=2)).isoformat())
            payload=self.payload([row]);reconcile_ready_positions(payload,**paths)
            self.assertFalse(row['execution_ready'])
            self.assertIn('ENTRY_QUOTE_EXPIRED',row['last_error'])
            reconcile_ready_positions(self.payload([self.candidate('A')]),**paths)
            (root/'position_guard_status.json').write_text(json.dumps({'status':'degraded','observed_at':self.now.isoformat()}))
            row=self.candidate('B');reconcile_ready_positions(self.payload([row]),**paths)
            self.assertIn('POSITION_PROTECTION',row['last_error'])

    def seed_position(self, root, *, entered=None):
        db=sqlite3.connect(root/'binance_research.sqlite3')
        manager=PositionManager(db)
        row=self.candidate()
        row.update(quality_long_pick=True,entry_status='ready',execution_quote_time_utc=(entered or self.now).isoformat())
        manager.reconcile(run_id='seed',event_time_utc=(entered or self.now).isoformat(),ranking_rows=[row],
                          derivative_rows=[],market_regime='risk_on',evaluate_existing=False)
        db.close()

    def test_mark_triggers_but_bid_depth_sets_exit_and_is_idempotent(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);self.seed_position(root)
            def fetch(url):
                return {'markPrice':89,'time':int(self.now.timestamp()*1000)} if '/premiumIndex' in url else self.depth(bid=87,ask=88)
            result=run_guard(root,fetcher=fetch,clock=lambda:self.now)
            self.assertEqual(result['closed_positions'],1)
            self.assertEqual(run_guard(root,fetcher=fetch,clock=lambda:self.now)['closed_positions'],0)
            with sqlite3.connect(root/'binance_research.sqlite3') as db:
                price,raw=db.execute("SELECT reference_price,details_json FROM position_events WHERE event_type='CLOSE'").fetchone()
                self.assertEqual(price,87)
                details=json.loads(raw)
                self.assertEqual(details['stop_trigger_price'],89)
                self.assertEqual(details['stop_trigger_source'],'MARK_PRICE')
                self.assertTrue(details['exit_slippage_included'])

    def test_trigger_survives_failed_depth_and_price_rebound(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);self.seed_position(root)
            def bad(url):
                return {'markPrice':89,'time':int(self.now.timestamp()*1000)} if '/premiumIndex' in url else self.depth(bid=87,ask=88,quantity=.001)
            self.assertEqual(run_guard(root,fetcher=bad,clock=lambda:self.now)['status'],'degraded')
            def recovered(url):
                return {'markPrice':99,'time':int(self.now.timestamp()*1000)} if '/premiumIndex' in url else self.depth(bid=98,ask=99)
            self.assertEqual(run_guard(root,fetcher=recovered,clock=lambda:self.now)['closed_positions'],1)

    def test_recovered_minute_crossing_has_ambiguous_trigger_and_current_fill(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);self.seed_position(root,entered=self.now-timedelta(minutes=2))
            start=int(self.now.timestamp()*1000)//60000*60000-60000
            def fetch(url):
                if '/premiumIndex' in url:return {'markPrice':100,'time':int(self.now.timestamp()*1000)}
                if '/markPriceKlines' in url:return [[start,100,101,89,100,0,start+59999]]
                return self.depth(bid=99,ask=100)
            result=run_guard(root,fetcher=fetch,clock=lambda:self.now)
            self.assertEqual(result['closed_positions'],1)
            with sqlite3.connect(root/'binance_research.sqlite3') as db:
                raw=db.execute("SELECT details_json FROM position_events WHERE event_type='CLOSE'").fetchone()[0]
                detail=json.loads(raw)
                self.assertTrue(detail['path_ambiguous'])
                self.assertIsNone(detail['stop_trigger_time'])
                self.assertEqual(detail['exit_fill_price'],99)

    def test_stale_mark_keeps_position_open_and_marks_health_degraded(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);self.seed_position(root)
            result=run_guard(root,fetcher=lambda url:{'markPrice':80,'time':0},clock=lambda:self.now)
            self.assertEqual(result['status'],'degraded')
            with sqlite3.connect(root/'binance_research.sqlite3') as db:
                self.assertEqual(db.execute('SELECT status FROM positions').fetchone()[0],'OPEN')

    def test_four_hour_stop_with_failed_exit_is_latched_for_guard(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);self.seed_position(root)
            with sqlite3.connect(root/'binance_research.sqlite3') as db:
                manager=PositionManager(db)
                summary=manager.reconcile(run_id='4h-stop',event_time_utc=self.now.isoformat(),
                    ranking_rows=[],derivative_rows=[{'symbol':'A','mark_price':89,'mark_price_fresh':True,
                                                     'market_event_time':self.now.isoformat()}],market_regime='risk_on')
                self.assertEqual(summary['counts']['open'],1)
                self.assertEqual(db.execute('SELECT count(*) FROM protective_triggers').fetchone()[0],1)
            result=run_guard(root,fetcher=lambda url:self.depth(bid=88,ask=89),clock=lambda:self.now)
            self.assertEqual(result['closed_positions'],1)

    def test_cost_r_and_allocation_phase_survive_same_timestamp(self):
        row=self.candidate(recommended_quantity=1,initial_stop=99.2,funding_24h_cost_bps=0,reference_bid=100,reference_ask=100)
        costs=entry_costs(row)
        self.assertAlmostEqual(costs['cost_in_r'],.25/.8)
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);db=root/'observations.sqlite3'
            payload=self.payload([dict(row,last_checked_utc=self.now.isoformat(),observation_phase='decision')])
            record_observations(db,payload)
            payload['candidates'][0].update(observation_phase='allocation',status='PENDING',entry_status='waiting_portfolio',
                                            why_not=['PORTFOLIO_CAPACITY'])
            record_observations(db,payload);build_report(db,root/'report.json')
            report=json.loads((root/'report.json').read_text())
            self.assertEqual(report['observation_count'],2)
            self.assertEqual(report['decision_categories'],{'unallocated':1})

    def test_depth_exit_slippage_is_not_charged_twice(self):
        start=int(self.now.timestamp()*1000)
        position={'position_id':'A','entry_price':100,'initial_stop':90,'entry_time_utc':self.now.isoformat(),
                  'original_size_notional':1000,'size_notional':0,'status':'CLOSED','exit_price':110}
        event={'event_type':'CLOSE','event_time_utc':(self.now+timedelta(minutes=5)).isoformat(),
               'size_before_notional':1000,'size_after_notional':0,'reference_price':110,
               'details_json':json.dumps({'exit_slippage_included':True})}
        bars=[{'open_time_ms':start,'close_time_ms':start+300000-1,'open':100,'high':110,'low':99,'close':110}]
        # Excursion calculation is independent of the realized ledger costs.
        from unittest.mock import patch
        with patch('strategy_research.excursions',return_value={}):
            result=attribute_position(position,[event],bars,[],start+300000)
        self.assertEqual(result['exit_slippage_usdt'],0)
        self.assertAlmostEqual(result['net_realized_usdt'],100-1.05)


if __name__=='__main__':unittest.main()
