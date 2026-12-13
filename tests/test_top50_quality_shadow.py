"""Synthetic 4h publications and real timing-v3 evidence, no network or trading adapter."""
import json
from contextlib import closing
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from research_accounting import BAR_MS, DAY_MS
from research_experiment import capture_experiment
from tests import test_strategy_v212_integration as fixture
import top50_quality_shadow as shadow


def iso(ms):
    return datetime.fromtimestamp(ms/1000, timezone.utc).isoformat()


class QualityTests(unittest.TestCase):
    def setUp(self):
        fx = fixture.StrategyV212IntegrationTests()
        self.now = fx.origin + timedelta(minutes=105, seconds=20)
        row = fx.evaluate(fx.arm(version='2.16.0')['candidates'][0])
        row.update(execution_quote_valid=True, decision_at=row['quote_observed_utc'], observation_phase='decision',
                   breakout_quality=dict(status='available', quote_volume_ratio_20=1.2,
                                         bar_close_utc=row['confirmation_bar_close_utc']))
        self.row = row = capture_experiment(row)
        self.bar = end = shadow._ms(row['signal_bar_close_utc'])
        self.start = shadow._ms(row['quote_observed_utc'])
        self.config = row['experiment']['config_hash']
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.dest = self.tmp/'output'
        self.db = db = self.enterContext(closing(sqlite3.connect(self.tmp/'binance_research.sqlite3')))
        db.executescript("""
            CREATE TABLE signals(run_id,symbol,strength_rank,signal_close);
            CREATE TABLE signal_runs(run_id,signal_bar_close_utc,generated_utc,recorded_utc,
                strategy_version,strategy_config_hash,regime,ranked_symbols,run_type);
            CREATE TABLE oi_history(symbol,timestamp_utc,sum_open_interest,first_observed_utc);
            CREATE TABLE funding_history(symbol,funding_time_utc,funding_rate,first_observed_utc,rate_type);
        """)
        names = ['TESTUSDT', 'BTCUSDT'] + [f'TOKEN{i}' for i in range(21)]
        for i in range(7):
            bar = end - shadow.STEP * i
            db.execute("INSERT INTO signal_runs VALUES(?,?,?,?,?,?,?,?,?)",
                       (i,iso(bar),iso(bar+2000),iso(bar+60000),'2.16.0',self.config,'risk_on',len(names),'scheduled'))
            db.executemany("INSERT INTO signals VALUES(?,?,?,?)",
                           [(i, symbol, rank, 100-i*.2) for rank, symbol in enumerate(names, 1)])
            db.execute("INSERT INTO oi_history VALUES(?,?,?,?)",('TESTUSDT',iso(bar+1),100-i,iso(bar+1000)))
        for i in range(21):
            when = end + 1 - i * shadow.STEP
            db.execute("INSERT INTO funding_history VALUES(?,?,?,?,?)",
                       ('TESTUSDT',iso(when),0.0001,iso(when+1000),'REGULAR'))
        db.commit()

    def evaluate(self):
        series = shadow._scans(self.db, self.start).get(('2.16.0',self.config), {})
        return shadow.evaluate(self.db,series,self.row,self.start)

    def test_complete_evidence_passes_and_funding_ties_use_midrank(self):
        result = self.evaluate()
        self.assertEqual(result['status'], 'pass')
        self.assertEqual(result['funding_percentile'], .5)
        self.assertEqual(result['rank_path'], [1,1,1])
        self.assertTrue(all(result['gates'].values()))

    def test_no_stitching_across_missing_scans_versions_config_or_retries(self):
        for key, value in [('strategy_version','2.12.0'),('strategy_config_hash','other'),
                           ('run_type','manual'),('recorded_utc',iso(self.start+1))]:
            with self.subTest(key=key):
                self.db.execute(f'UPDATE signal_runs SET {key}=? WHERE run_id=1',(value,))
                self.assertIn('persistent',self.evaluate()['missing'])
                self.db.rollback()
        self.db.execute('UPDATE signal_runs SET recorded_utc=? WHERE run_id=0',(iso(self.start+1),))
        self.assertEqual(self.evaluate()['missing'], ['rank_source_or_time'])

    def test_no_late_oi_or_funding_backfill(self):
        for table in ('oi_history','funding_history'):
            self.db.execute(f'UPDATE {table} SET first_observed_utc=? WHERE rowid=1',(iso(self.start+1),))
        result = self.evaluate()
        self.assertEqual(result['status'],'unknown')
        self.assertEqual(set(result['missing']),{'funding','price_oi'})

    def test_each_market_gate_can_reject(self):
        for sql, gate in [
            ("UPDATE signals SET strength_rank=CASE strength_rank WHEN 1 THEN 11 WHEN 11 THEN 1 ELSE strength_rank END WHERE run_id=2", 'persistent'),
            ("UPDATE signal_runs SET regime='crash' WHERE run_id=0", 'market'),
            ("UPDATE signals SET signal_close=130 WHERE run_id=1 AND symbol='BTCUSDT'", 'market'),
            ("UPDATE signals SET signal_close=98 WHERE run_id=0 AND symbol LIKE 'TOKEN%'", 'market'),
            ("UPDATE oi_history SET sum_open_interest=1 WHERE rowid=1", 'price_oi'),
            ("UPDATE funding_history SET funding_rate=.0002 WHERE rowid=1", 'funding'),
        ]:
            with self.subTest(sql=sql):
                self.db.execute(sql)
                self.row['market_regime_state']='crash' if 'crash' in sql else 'risk_on'
                self.assertIn(gate,self.evaluate()['rejected'])
                self.db.rollback()
        self.row['breakout_quality']['quote_volume_ratio_20']=.999
        self.assertIn('volume',self.evaluate()['rejected'])

    def test_retest_hash_and_volume_timestamps_must_match(self):
        original = deepcopy(self.row)
        self.row['timing_trigger']['confirmation_event']['event_close_ms'] += 1
        self.assertIn('retest',self.evaluate()['missing'])
        self.row = original
        self.row['breakout_quality']['bar_close_utc'] = iso(self.start+1000)
        self.assertIn('volume',self.evaluate()['missing'])

    def test_mature_at_last_closed_five_minute_boundary_only(self):
        end = ((self.start + DAY_MS + BAR_MS - 1)//BAR_MS)*BAR_MS
        data = {'quote_ms': self.start}
        self.assertEqual(shadow._settle(None,data,self.row,end-1)['state'],'pending')
        self.assertEqual(shadow._settle(None,data,self.row,end)['state'],'missing')
        start = self.start//BAR_MS*BAR_MS
        bars = [dict(open_time=i,close_time=i+BAR_MS-1,open=103,high=104,low=100,close=103)
                for i in range(start, end, BAR_MS)]
        bars[1]['high'] = 120
        sample = dict(bars=bars, funding=[], input_digest='checked')
        with patch('top50_quality_shadow.captured_sample', return_value=sample):
            full = shadow._settle(self.db,data,self.row,end)
            self.assertEqual(full['state'], 'complete')
            self.assertGreater(full['net_r'], full['double_cost_r'])
            changed = dict(self.row, reference_ask=float(self.row['reference_ask']) - 0.01)
            deeper = shadow._settle(self.db, data, changed, end)
            risk = float(self.row['simulated_entry_price']) - float(self.row['initial_stop'])
            self.assertAlmostEqual(full['double_cost_r'] - deeper['double_cost_r'], 0.01 / risk)
            self.assertIsNotNone(full['two_r_net'])
            self.assertFalse(full['early_stop'])
            bars[1]['low'] = 85
            self.assertEqual(shadow._settle(self.db,data,self.row,end)['state'],'ambiguous')

    def test_real_reader_frozen_first_signal_outputs_and_restart(self):
        path = self.tmp/'signal_lifecycle.sqlite3'
        with closing(sqlite3.connect(path)) as con:
            con.execute('CREATE TABLE entry_observations(at,payload)')
            for seconds in (0, 60):
                time = iso(self.start+seconds*1000)
                row = dict(self.row, quote_observed_utc=time)
                con.execute('INSERT INTO entry_observations VALUES(?,?)', (time,json.dumps(row)))
            con.commit()
        before = {p:p.read_bytes() for p in self.tmp.glob('*.sqlite3')}
        with patch('socket.socket.connect',side_effect=AssertionError('network')):
            r = shadow.refresh_quality_shadow(self.tmp,output_dir=self.dest,now=self.now)
            self.assertFalse(r['can_authorize_execution'])
            self.assertFalse(r['promotion_allowed'])
            self.assertEqual(r['cohorts'][0]['phase'],'forward')
            self.assertEqual(r['cohorts'][0]['shadow']['signals'],1)
            self.assertEqual(r['cohorts'][0]['states'],{'pending':1})
            self.assertIsNone(r['cohorts'][0]['shadow']['mean_net_r'])
            self.assertEqual(before,{p:p.read_bytes() for p in before})
            self.db.execute("UPDATE funding_history SET funding_rate=1 WHERE rowid=1")
            self.db.commit()
            r = shadow.refresh_quality_shadow(self.tmp,output_dir=self.dest,now=self.now+timedelta(hours=25))
        self.assertEqual(r['cohorts'][0]['shadow']['signals'],1)
        self.assertEqual(r['cohorts'][0]['phase'],'forward')
        self.assertEqual(r['status'],'incomplete_data')
        self.assertIn('TESTUSDT',(self.dest/'top50_quality_shadow.md').read_text())
        with closing(sqlite3.connect(self.dest/'top50_quality_shadow.sqlite3')) as con:
            self.assertEqual(con.execute('SELECT COUNT(*) FROM scans').fetchone()[0],7)
            self.assertEqual(con.execute('SELECT COUNT(*) FROM decisions').fetchone()[0],1)
        self.assertFalse((self.tmp/'trade_signals.json').exists())

    def test_no_ready_still_records_scan_without_creating_source(self):
        r = shadow.refresh_quality_shadow(self.tmp,output_dir=self.dest,now=self.now)
        self.assertEqual(r['scans'][0]['count'],7)
        self.assertEqual(r['cohorts'],[])
        self.assertFalse((self.tmp/'signal_lifecycle.sqlite3').exists())
