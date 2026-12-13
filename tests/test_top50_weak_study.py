import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import binance_rate_limit as limit
import top50_weak_study as study
from pipeline_utils import atomic_write_json
from top50_direction import BAR_MS, build_direction_report


class WeakStudyTests(unittest.TestCase):
    start = datetime(2026,12,5,0,17,3,tzinfo=timezone.utc)
    signal = '2026-12-04T23:59:59.999Z'

    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.now = self.start
        self.clock = patch.object(study, '_now', side_effect=lambda: self.now).start()
        self.addCleanup(patch.stopall)
        self.meta = dict(execution_id='run',signal_bar_close_utc=self.signal,
                         generated_utc='2026-12-05T00:02:10Z',market_regime={'state':'crash','btc_return_24h_pct':-3})
        self.rows = [dict(symbol=f'T{i}USDT',strength_rank=50+i,liquidity_pass=True,short_squeeze_risk=False,
                          above_ema20=False,four_hour_uptrend=False,return_24h_pct=-5-i,signal_bar_close_utc=self.signal)
                     for i in range(1,30)]
        self.root_data(self.rows)
        self.fetch = patch.object(study,'enrich_symbol',side_effect=self.good).start()
        self.bars = patch.object(study,'fetch_json').start()

    def root_data(self, rows):
        files = {study.RANK:dict(metadata=self.meta,ranking=rows),
                 study.UNIVERSE:dict(metadata=self.meta,symbols=[{'symbol':r['symbol'],'adl_updated_utc':self.signal}
                                                                 for r in rows]),
                 study.BOOK:dict(metadata=dict(self.meta, captured_utc=self.signal),symbols=[]),
                 study.DERIV:dict(metadata=dict(self.meta, source_signal_bar_close_utc=self.signal,
                                               target_notional_usdt=10000))}
        artifacts = {}
        for name, obj in files.items():
            atomic_write_json(self.root/name,obj)
            artifacts[name] = {'sha256':hashlib.sha256((self.root/name).read_bytes()).hexdigest()}
        self.commit = dict(execution_id='run',signal_bar_close_utc=self.signal,artifacts=artifacts,status='committed')
        atomic_write_json(self.root/'data_commit.json',self.commit)

    def good(self, row, universe, book, **opts):
        self.assertEqual(limit._priority('critical'),'research')
        return {'symbol':row['symbol'],'observed_utc':self.now.isoformat(),'signal_bar_close_utc':self.signal,
                'data_complete':True, 'direction_inputs':dict(as_of_bar_close_utc=self.signal, low_4h=10, high_4h=20,
                    price_change_4h_pct=-1,price_change_24h_pct=-5, oi_contract_change_4h_pct=1,
                    oi_contract_change_24h_pct=4), 'spread_bps':2,'funding_24h_bps':1,'basis_rate_bps':2,
                'last_funding_rate_bps':1,'adl_risk':'LOW','target_depth_sufficient':True,
                'depth_observed_utc':self.now.isoformat()}

    def test_selection_rank_order_limit_scope_and_original_control(self):
        rows=[*self.rows,dict(self.rows[-1],symbol='ILLQ',liquidity_pass=False),
              dict(self.rows[-1],symbol='SQUEEZE',short_squeeze_risk=True),
              dict(self.rows[-1],symbol='POS',return_24h_pct=2),dict(self.rows[-1],symbol='EQBTC',return_24h_pct=-3)]
        eligible = study.select_members(rows,-3)
        self.assertEqual([r['symbol'] for r in eligible[:2]],['T29USDT','T28USDT'])
        self.assertEqual(len(eligible),29)
        self.assertEqual(build_direction_report(self.meta,self.rows,[])['plans'],[])
        result=study.refresh_weak_study(self.root)
        self.assertEqual((result['eligible_count'],result['complete_symbols'],result['outside_top50_count']), (29,25,25))
        self.assertEqual([p['rank'] for p in result['plans']], list(range(79,54,-1)))
        self.assertEqual(result['status_counts'],{'WAIT_BREAKOUT':25})
        self.assertEqual(result['input_coverage']['oi_contract_change_24h_pct'],25)
        self.bars.assert_not_called()
        self.assertEqual(limit._priority('critical'),'critical')
        self.assertFalse(result['can_authorize_execution'])

    def test_causal_releases_and_immutable_inputs(self):
        self.root_data(self.rows[:1])
        self.fetch.side_effect=lambda *a, **kw:dict(self.good(*a,**kw),data_complete=False)
        first=study.refresh_weak_study(self.root)
        self.assertEqual(first['counts']['NEUTRAL'],1)
        self.assertIn('enrichment_complete',first['plans'][0]['missing_fields'])
        self.now+=timedelta(minutes=5)
        study.refresh_weak_study(self.root)
        self.fetch.assert_called_once()
        self.now+=timedelta(minutes=11)
        self.fetch.side_effect=self.good
        second=study.refresh_weak_study(self.root)
        late=second['plans'][0]['available_utc']
        self.assertEqual(late,self.now.isoformat())
        self.bars.assert_not_called()
        first_open=datetime(2026,12,5,0,45,tzinfo=timezone.utc)
        ms=int(first_open.timestamp()*1000)
        self.bars.return_value=[[ms-BAR_MS,11,15,8,9,0,ms-1],[ms,11,12,8,9,0,ms+BAR_MS-1],
                                [ms+BAR_MS,9,10.5,8.5,9.5,0,ms+2*BAR_MS-1]]
        self.now=first_open+timedelta(minutes=30,seconds=1)
        third=study.refresh_weak_study(self.root)
        p=third['plans'][0]
        self.assertEqual(p['available_utc'],late)
        self.assertEqual((p['status'],p['reference_levels']['entry_price']),('SHORT_CONFIRMED',9.5))
        self.assertEqual(p['breakout_close_ms'],ms+BAR_MS-1)
        self.assertEqual(self.fetch.call_count,2)
        with sqlite3.connect(self.root/study.DATABASE) as db:
            self.assertEqual(db.execute('select count(*) from cohorts').fetchone()[0],1)
            self.assertEqual(db.execute('select count(*) from captures').fetchone()[0],2)
            self.assertEqual(db.execute('select count(*) from releases').fetchone()[0],1)

    def test_throttle_preserves_membership_and_never_invents_data(self):
        self.root_data(self.rows[:2])
        self.fetch.side_effect=limit.BinanceBudgetError('host','quota',33,30)
        first=study.refresh_weak_study(self.root)
        self.assertEqual((first['selected_count'],first['symbols_captured'],first['complete_symbols']), (2,0,0))
        self.assertEqual((first['status'],first['deferred_reason']),('collecting','BinanceBudgetError'))
        self.assertTrue(all(p['reference_levels'] is None for p in first['plans']))
        self.fetch.assert_called_once()
        self.fetch.side_effect=self.good
        second=study.refresh_weak_study(self.root)
        self.assertEqual(second['complete_symbols'],2)
        self.assertEqual(first['membership_frozen_utc'],second['membership_frozen_utc'])
        self.now+=timedelta(hours=4)
        third=study.refresh_weak_study(self.root)
        self.assertEqual(third['status_counts'],{'EXPIRED':2})
        self.bars.assert_not_called()

    def test_rollover_while_fetching_cannot_publish_old_plan(self):
        self.root_data(self.rows[:1])
        def rollover(*args,**kwargs):
            atomic_write_json(self.root/'data_commit.json',dict(self.commit,execution_id='new'))
            return self.good(*args,**kwargs)
        self.fetch.side_effect=rollover
        self.assertEqual(study.refresh_weak_study(self.root),{'status':'publication_changed'})
        self.assertFalse((self.root/study.REPORT).exists())
        with sqlite3.connect(self.root/study.DATABASE) as db:
            self.assertEqual(db.execute('select count(*) from releases').fetchone()[0],0)
