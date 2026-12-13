"""Offline fixtures exercise ranking diagnostics, migrations, real label writer and CLI."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from factor_research import build_factor_report, OPTIONAL
from pipeline_utils import STRATEGY_VERSION, DATA_SCHEMA_VERSION
from rank_binance_strength import closed_bar_diagnostics, CSV_FIELDS
import research_store as rs

ROOT = Path(__file__).resolve().parents[1]
START = 1735689600000


class FactorPipelineTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db = self.folder / 'snapshot #1.sqlite3'
        self.gross = self.folder / 'gross.json'

    def evaluate(self, *extra):
        return subprocess.run([sys.executable, str(ROOT / 'evaluate_shadow_cvd.py'),
                               '--database', str(self.db), '--output', str(self.gross), *extra],
                              capture_output=True, text=True, timeout=30)

    def test_no_database_creation_or_input_overwrite(self):
        self.assertNotEqual(self.evaluate().returncode, 0)
        self.assertFalse(self.db.exists())
        with closing(rs.connect_database(self.db)):
            pass
        before = self.db.read_bytes()
        for output in (self.db, self.gross):
            self.assertNotEqual(self.evaluate('--net-output', str(output)).returncode, 0)
        self.assertEqual(self.db.read_bytes(), before)
        self.assertFalse(self.gross.exists())

    def test_closed_windows_and_half_spread(self):
        prices = [100.] * 28 + [101.]
        features = closed_bar_diagnostics([102.] * 15 + [101.] * 14,
                                          [98.] * 15 + [99.] * 14, prices,
                                          [2.] * 23 + [3.] * 6, 2.)
        self.assertEqual(features, dict(volume_acceleration=.5, atr_compression=.5, breakout_quality=.5))
        self.assertTrue(set(features).issubset(CSV_FIELDS))
        self.assertAlmostEqual(rs.cost_efficiency(dict(atr14_pct=1, open_futures_ask=100.1,
                                                       open_futures_bid=99.9)), 100/35)
        self.assertIsNone(rs.cost_efficiency(dict(atr14_pct=1, open_futures_ask=90, open_futures_bid=91)))
        flat = closed_bar_diagnostics([1.] * 29, [1.] * 29, [1.] * 29, [0.] * 29, 0.)
        self.assertTrue(all(v is None for v in flat.values()))

    def signals(self):
        return dict(metadata=dict(execution_id='trial', signal_bar_close_utc=rs.utc_from_ms(START-1),
                                  generated_utc=rs.utc_from_ms(START+3000),
                                  market_regime=dict(state='risk_on', multiplier=1),
                                  versions=dict(strategy_version=STRATEGY_VERSION, strategy_config_hash='frozen'),
                                  schedule=dict(mode='scheduled')),
                    ranking=[dict(symbol=f'XXX{i}', strength_rank=i, strength_score=-.01*i,
                                  volume_confirmation_z=-i, shadow_cvd_score=i, atr14_pct=i,
                                  open_quote_time_utc=rs.utc_from_ms(START+1000),
                                  open_futures_ask=100., open_futures_bid=99.9,
                                  simulated_entry_price=100., entry_slippage_bps=0., exit_slippage_bps=15.,
                                  execution_model_version='book-v1', volume_acceleration=i,
                                  atr_compression=i/100., breakout_quality=i/10.) for i in range(1, 51)])

    def test_v4_database_support_and_idempotent_additive_upgrade(self):
        with closing(rs.connect_database(self.db)) as db:
            rs.record_daily_research(db, self.signals(), {}, ranking_source='fixture')
            for name in OPTIONAL:
                db.execute(f'ALTER TABLE signals DROP COLUMN {name}')
            db.execute('PRAGMA user_version=4')
            self.assertEqual(build_factor_report(db)['coverage']['quoted'], 50)
        for _ in range(2):
            with closing(rs.connect_database(self.db)) as db:
                self.assertEqual(db.execute('PRAGMA user_version').fetchone()[0], DATA_SCHEMA_VERSION)
                self.assertEqual(tuple(db.execute('SELECT count(*), count(cost_efficiency), '
                                                 'count(volume_acceleration) FROM signals').fetchone()), (50, 0, 0))

    def test_first_scheduled_top50_to_separate_gross_and_net_reports(self):
        with closing(rs.connect_database(self.db)) as db:
            rs.record_daily_research(db, self.signals(), {}, ranking_source='fixture')
            jobs = rs._missing_forward_horizons(db)
            self.assertEqual(len(jobs), 200)
            for job in jobs:
                i = int(job['symbol'][3:])
                bar = dict(high=102, low=99, close=100 - i * .001, close_time=job['mature_at_ms']-1)
                # Deliberately reverse the gross ordering through known funding credits.
                event = dict(funding_time_utc=rs.utc_from_ms(START+60000), funding_rate=-i*.00002)
                outcome = rs.calculate_outcome([bar]*job['horizon_bars'], [event], fee_bps=10,
                                               horizon_bars=job['horizon_bars'], entry_price=100,
                                               entry_time_ms=job['entry_ms'], entry_slippage_bps=0,
                                               exit_slippage_bps=15)
                rs._insert_forward_outcome(db, job, outcome)
            rs.sync_shadow_forward_returns(db)
        before = self.db.read_bytes()
        completed = self.evaluate()
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertEqual(self.db.read_bytes(), before)
        gross = json.loads(self.gross.read_text())
        self.assertAlmostEqual(gross['summary']['mean_shadow_cvd_ic_4h'], -1)
        net = json.loads((self.folder/'net_factor_report.json').read_text())
        self.assertEqual(net['status'], 'ok')
        self.assertFalse(net['promotion_allowed'])
        self.assertEqual(net['coverage']['complete_runs'], dict.fromkeys(rs.HORIZONS, 1))
        self.assertEqual(len(net['cohorts']), 4)
        for group in net['cohorts']:
            for name in (*OPTIONAL, 'shadow_cvd', 'strength_cvd'):
                self.assertAlmostEqual(group['factors'][name]['mean_ic'], 1.)
            self.assertAlmostEqual(group['paired']['mean_ic_delta'], 2.)
