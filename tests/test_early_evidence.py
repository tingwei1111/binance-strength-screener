import copy
import sqlite3
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path

import early_warning as ew
import early_evidence as ev
from tests import test_early_warning as fixtures


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.f = fixtures.EarlyWarningTests(); self.f.setUp()
        self.now = self.f.now
        self.hour = ew.closed_bars(self.f.raw_hour, ew.HOUR, int(self.now.timestamp()*1000), 61)
        self.five = ew.closed_bars(self.f.raw_five, ew.FIVE, int(self.now.timestamp()*1000), 25)
        self.ranking = {'metadata': {'execution_id':'test','generated_utc':self.f.prepared.isoformat(),
                                    'signal_bar_close_utc':self.f.plan['hour_close_utc']},
                        'ranking':[{'symbol':'TESTUSDT','resistance_levels_4h':[110,105]}]}

    def test_obv_equal_close_does_not_add_volume(self):
        bars = copy.deepcopy(self.hour)
        for b in bars: b['close'] = 100
        x = ev.obv_evidence(bars)
        self.assertEqual(x['delta_3h_base'], 0)
        self.assertFalse(x['supported'])
        for b in bars[-3:]: b['volume'] = 0
        self.assertIsNone(ev.obv_evidence(bars)['supported'])

    def test_obv_direction_and_leading_high(self):
        bars = copy.deepcopy(self.hour)
        for i,b in enumerate(bars): b.update(close=90+i*.1, high=110, volume=10)
        x = ev.obv_evidence(bars)
        self.assertEqual(x['status'],'leading')
        self.assertEqual(x['balance_3h'],1.)

    def test_continuous_flow_requires_three_post_preparation_bars(self):
        prepared = int(self.f.prepared.timestamp()*1000)
        self.assertEqual(ev.flow_evidence(self.five,prepared)['status'],'pending')
        # Move availability back one full bar for three complete bars; no future inputs.
        sample=copy.deepcopy(self.five)
        for i,b in enumerate(sample[-3:]):
            b.update(low=100+i, close=101+i, volume=100, buy_volume=60)
        result = ev.flow_evidence(sample,prepared-ew.FIVE)
        self.assertTrue(result['supported'])
        sample[-2]['buy_volume']=49
        self.assertFalse(ev.flow_evidence(sample,prepared-ew.FIVE)['supported'])
        sample[-2]['buy_volume']=60; sample[-1]['low']=sample[-2]['low']
        self.assertFalse(ev.flow_evidence(sample,prepared-ew.FIVE)['supported'])

    def test_weighted_buy_ratio_is_volume_weighted(self):
        sample=copy.deepcopy(self.five)
        for b in sample[-3:]: b.update(volume=10, buy_volume=9)
        sample[-1].update(volume=1000,buy_volume=100)
        x=ev.flow_evidence(sample,0)
        self.assertAlmostEqual(x['weighted_buy_ratio'],118/1020)
        self.assertEqual(x['net_taker_base_15m'],2*118-1020)

    def test_future_old_and_malformed_resistance_sources_unknown(self):
        self.assertEqual(ev.resistance_context(self.ranking,'TESTUSDT',self.now)['status'],'complete')
        for mode in ('future','old','nan','partial_clock'):
            r=copy.deepcopy(self.ranking)
            if mode=='future':r['metadata']['generated_utc']=(self.now+timedelta(seconds=1)).isoformat()
            elif mode=='old':r['metadata']['signal_bar_close_utc']=(self.now-timedelta(hours=5)).isoformat()
            elif mode=='partial_clock':r['metadata']['signal_bar_close_utc']=(self.now-timedelta(hours=1)).isoformat()
            else:r['ranking'][0]['resistance_levels_4h']=[float('nan')]
            self.assertEqual(ev.resistance_context(r,'TESTUSDT',self.now)['status'],'unknown')

    def test_cost_can_make_positive_gross_room_negative(self):
        context={'status':'complete','levels':[100.1,105]}
        r=ev.room_evidence(100,99,context)
        self.assertGreater(r['gross_upside_pct'],0)
        self.assertLess(r['net_upside_before_funding_pct'],0)
        self.assertFalse(r['supported'])
        self.assertFalse(r['funding_included'])
        r=ev.room_evidence(100,99,{'status':'complete','levels':[110,105]})
        entry,target=100*1.0015,105*.9985
        reward=target-entry-(entry+target)*.0005
        self.assertEqual(r['resistance'],105)
        self.assertAlmostEqual(r['net_upside_before_funding_pct'],reward/entry*100)

    def test_missing_resistance_is_not_unlimited_and_caution_overrides(self):
        room=ev.room_evidence(100,99,{'status':'complete','levels':[90]})
        self.assertIsNone(room['supported'])
        yes={'supported':True,'status':'supporting'}
        self.assertEqual(ev.summarize(yes,yes,room)[0],'incomplete')
        self.assertEqual(ev.summarize(yes,yes,yes,location='extended')[0],'caution')

    def test_future_candle_never_improves_evidence_or_entry_status(self):
        row=ew.add_evidence(self.f.row,self.f.plan,self.f.raw_five,self.ranking)
        raw=copy.deepcopy(self.f.raw_five)
        future=copy.deepcopy(raw[-1]);future[0]+=ew.FIVE;future[6]+=ew.FIVE
        future[1:6]=[100,10000,1,9999,1000000]
        result=ew.add_evidence(self.f.row,self.f.plan,raw+[future],self.ranking)
        self.assertEqual(row,result)
        self.assertEqual(row['status'],self.f.row['status'])
        self.assertFalse(row['execution_ready'])

    def test_stale_evidence_hidden_and_records_separate(self):
        row=ew.add_evidence(self.f.row,self.f.plan,self.f.raw_five,self.ranking)
        p=self.f.payload();p['candidates']=[row]
        self.assertIsNone(ew.screening(p,self.now+timedelta(minutes=6))['candidates'][0]['evidence'])
        with tempfile.TemporaryDirectory() as tmp:
            for _ in range(2):ew.record_evidence(Path(tmp),row,self.f.raw_five)
            with sqlite3.connect(Path(tmp)/'early_warning.sqlite3') as db:
                self.assertEqual(db.execute('SELECT count(*) FROM evidence_observations').fetchone()[0],1)

    def test_rendered_evidence_preserves_telegram_limits(self):
        row=ew.add_evidence(self.f.row,self.f.plan,self.f.raw_five,self.ranking)
        p=self.f.payload();p['candidates']=[dict(row,symbol=f'X<{i}>',plan_id=str(i)) for i in range(50)]
        messages=ew.messages(p,self.now)
        self.assertTrue(all(len(x)<=3500 for x in messages))
        self.assertIn('OBV', '\n'.join(messages))
        self.assertIn('未含資金費', '\n'.join(messages))

    def test_positive_room_and_cost_consumed_have_different_explanations(self):
        yes={'status':'supporting','supported':True}
        e={'label':'空間受限，暫不提高優先度','obv':yes,'flow':yes,
           'room':ev.room_evidence(100,90,{'status':'complete','levels':[102]})}
        before=copy.deepcopy(e)
        details=ev.explain_evidence(e)
        self.assertEqual(details['room_kind'],'structure_ratio_low')
        self.assertIn('有成本後空間',details['label'])
        self.assertEqual(e,before)
        e['room']=ev.room_evidence(100,99,{'status':'complete','levels':[100.1]})
        self.assertEqual(ev.explain_evidence(e)['room_kind'],'cost_consumed')
        self.assertIn('不足以覆蓋',ev.explain_evidence(e)['label'])

    def test_explanation_lists_research_gaps_without_relabeling_price_warning(self):
        e={'label':'價格位置需等待，暫不提高優先度',
           'obv':{'supported':False},'flow':{'status':'pending','available_bars':1,'supported':None},
           'room':{'status':'unknown','supported':None}}
        d=ev.explain_evidence(e)
        self.assertEqual(d['label'],e['label'])
        self.assertTrue(any('還需 2 根' in x for x in d['gaps']))
        self.assertTrue(any('未知' in x for x in d['gaps']))

    def test_formal_next_step_uses_formal_state_not_research_support(self):
        self.assertIn('來源核對',ew.formal_next_step('X',None))
        self.assertIn('新的有效 4H',ew.formal_next_step('X',{'source_matches':True,'candidates':[]}))
        report={'source_matches':True,'candidates':[{'symbol':'X','status':'waiting','reason_code':'WAIT_RETEST_AFTER_PIVOT_BREAK'}]}
        self.assertIn('後續 15m 回測',ew.formal_next_step('X',report))
        report['candidates'][0]['status']='blocked'
        self.assertIn('解除上述阻擋',ew.formal_next_step('X',report))


if __name__=='__main__': unittest.main()
