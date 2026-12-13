import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from top50_paired_exits import BAR, CONFIRM_INTERVAL, DAY, DB, REPORT, _iso, refresh_paired_exits

ANCHOR = 1_728_000_000_000 - 1
CONFIRM = ANCHOR + 2*CONFIRM_INTERVAL


class PairedExitTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.directory = Path(folder.name)
        self.clock = ANCHOR + 1
        self.calls = []
        self.funding = []
        self.special_bars = {}
        self.reports = {}
        self.age = 100
        self.depth = 10
        self.feed_failed = False
        self.directory.joinpath('binance_universe.json').write_text(json.dumps({
            'metadata':{'execution_id':'test'},'symbols':[dict(symbol='TESTUSDT', futures_tick_size='0.01',
            futures_step_size='0.001',futures_min_notional_usdt=5,futures_status='TRADING')]}))
        self.run_study()
        self.clock = CONFIRM + 40_001

    def source(self, direction='LONG_WATCH'):
        side = 1 if direction == 'LONG_WATCH' else -1
        plan = dict(symbol='TESTUSDT',execution_id='test',direction=direction,
            signal_bar_close_utc=_iso(ANCHOR), available_utc=_iso(ANCHOR+1),
            expires_utc=_iso(ANCHOR+16*CONFIRM_INTERVAL),confirmation_close_ms=CONFIRM,
            can_authorize_execution=False, trigger_price=100, confirmation_allowed=True,
            reference_levels={'basis':'15m_retest','stop_price':100-2*side},
            status='LONG_CONFIRMED' if side==1 else 'SHORT_CONFIRMED')
        return dict(can_authorize_execution=False, execution_id='test',observed_utc=_iso(self.clock),
                    signal_bar_close_utc=_iso(ANCHOR),plans=[plan])

    def feed(self, name, **p):
        self.calls.append(name)
        if self.feed_failed:
            raise RuntimeError('no coverage')
        if name=='ticker/bookTicker':
            return [dict(symbol='TESTUSDT',bidPrice='99.99',askPrice='100',bidQty=self.depth,
                         askQty=self.depth,time=self.clock-self.age)]
        if name=='klines':
            first = p['startTime']
            response = []
            for t in range(first,p['endTime']+1,BAR):
                o,h,l,c = self.special_bars.get((t-first)//BAR, (100,100.2,99.8,100))
                response.append([t,o,h,l,c,0,t+BAR-1])
            return response
        if name=='fundingRate':
            return self.funding
        self.fail('unexpected endpoint')

    def run_study(self, **kwargs):
        return refresh_paired_exits(self.directory,self.reports,clock=lambda:self.clock,get=self.feed,**kwargs)

    def rows(self, table):
        with sqlite3.connect(self.directory/DB) as db:
            db.row_factory = sqlite3.Row
            return list(db.execute('SELECT * FROM '+table))

    def test_paired_exits_share_actual_entry_and_quantity_dedupe_and_independent_paths(self):
        self.reports = {'top50':self.source()}
        self.run_study(capture_only=True)
        self.reports['weak25'] = self.source()
        result = self.run_study()
        self.assertEqual(self.calls, ['ticker/bookTicker'])
        self.assertEqual(result['by_cohort']['both']['quoted_entries'],1)
        self.assertEqual(result['by_cohort']['weak25_only']['quoted_entries'],0)
        self.assertEqual(result['unique_events'],1)
        self.assertEqual([float(r['target']) for r in self.rows('exits')],[102,104])
        self.assertFalse(result['can_authorize_execution'])

        self.reports.clear()  # Four-hour publication can now be gone entirely.
        self.special_bars = {1:(100,102.1,99,101),2:(101,101,97,98)}
        self.clock += 5*3_600_000
        result = self.run_study()
        self.assertEqual([r['reason'] for r in self.rows('exits')],['take_profit','stop'])
        self.assertEqual(result['by_cohort']['top50']['paired_complete'],0)
        self.assertIsNone(result['by_cohort']['top50']['mean_net_r_1r'])
        self.assertEqual(result['all_events']['two_r_branch_after_one_r_hit'],{})
        self.assertEqual(result['all_events']['pending_24h'],1)
        self.clock = self.rows('events')[0]['entry_ms'] + DAY
        result = self.run_study()
        self.assertEqual(result['by_cohort']['top50']['paired_complete'],1)
        self.assertEqual(result['by_cohort']['top50']['two_r_branch_after_one_r_hit'],{'stop':1})
        self.assertGreater(result['by_cohort']['both']['last_7d']['mean_net_r_1r'],0)
        self.assertLess(result['by_cohort']['both']['mean_net_r_2r'],-1)
        self.assertEqual(self.calls,['ticker/bookTicker','klines','fundingRate'])
        self.run_study()
        self.assertEqual(len(self.calls),3)
        self.assertTrue((self.directory/REPORT).is_file())

    def test_short_bid_fill_funding_credit_and_direction_adjusted_targets(self):
        self.reports = {'weak25':self.source('SHORT_WATCH')}
        self.run_study()
        event = self.rows('events')[0]
        self.assertEqual(float(event['entry']),99.99)
        self.assertEqual([float(r['target']) for r in self.rows('exits')],[97.98,95.97])
        self.reports.clear()
        self.special_bars={2:(99,99.5,94,95)}
        ts=event['entry_ms']//BAR*BAR + BAR
        self.funding=[dict(symbol='TESTUSDT',fundingTime=ts,fundingRate='0.001',markPrice='100')]
        self.clock += 3*BAR
        result=self.run_study()
        qty=float(event['quantity'])
        first=self.rows('exits')[0]
        self.assertAlmostEqual(first['net_usdt'],qty*(99.99-97.98-(99.99+97.98)*.0005-97.98*.0015+.1))
        self.assertEqual(result['by_cohort']['weak25_only']['last_7d']['quoted_entries'],1)
        self.assertEqual(result['all_events']['two_r_branch_after_one_r_hit'],{})
        self.clock = event['entry_ms'] + DAY
        result=self.run_study()
        self.assertEqual(result['by_cohort']['weak25_only']['two_r_branch_after_one_r_hit'],{'take_profit':1})

    def test_unknown_partial_entry_bar_excluded_2r_sibling_continues(self):
        self.reports={'top50':self.source()}
        self.run_study()
        self.reports.clear()
        self.special_bars={0:(100,102.1,99,101)}
        self.clock+=BAR
        result=self.run_study()
        self.assertEqual([r['status'] for r in self.rows('exits')],['ambiguous','open'])
        self.assertEqual(result['all_events']['paired_complete'],0)
        self.clock+=DAY+BAR
        result=self.run_study()
        self.assertEqual([r['reason'] for r in self.rows('exits')],
                         ['partial_entry_bar_or_both_levels_touched','24h'])
        self.assertEqual(result['all_events']['status_counts'],{'ambiguous':1})

    def test_quote_missing_retries_in_window_but_no_late_fill_or_membership_credit(self):
        self.reports={'top50':self.source()}
        self.age=20000
        self.run_study()
        self.assertEqual(self.rows('events')[0]['status'],'awaiting_quote')
        self.clock+=301_000
        self.reports['weak25']=self.source()
        self.age=0
        out=self.run_study()
        self.assertEqual(self.calls,['ticker/bookTicker'])
        self.assertEqual(out['all_events']['status_counts'],{'missed':1})
        self.assertEqual(out['by_cohort']['weak25']['confirmed_events'],0)
        self.assertEqual(out['all_detected_memberships']['weak25'],1)

    def test_no_historical_fill_on_install(self):
        self.directory.joinpath(DB).unlink()
        self.reports={'weak25':self.source()}
        self.assertEqual(self.run_study()['all_events']['status_counts'],{'missed':1})
        self.assertEqual(self.calls,[])

    def test_insufficient_depth_terminal_and_data_gap_retry_after_entry(self):
        self.reports={'top50':self.source()}
        self.depth=.001
        self.assertEqual(self.run_study()['all_events']['status_counts'],{'rejected':1})
        self.depth=50
        self.assertEqual(self.run_study()['all_events']['status_counts'],{'rejected':1})
        self.assertEqual(self.calls,['ticker/bookTicker'])

    def test_missing_price_data_retry_and_ambiguous_stop_and_target(self):
        self.reports={'top50':self.source()}
        self.run_study()
        self.reports.clear()
        self.clock+=2*BAR
        self.feed_failed=True
        self.assertEqual(self.run_study()['all_events']['pending_market_data'],1)
        self.feed_failed=False
        self.special_bars={1:(100,105,97,101)}
        self.assertEqual(self.run_study()['all_events']['status_counts'],{'ambiguous':1})
        self.assertTrue(all(v['net_usdt'] is None for v in self.rows('exits')))


if __name__=='__main__':
    unittest.main()
