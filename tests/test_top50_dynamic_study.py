"""Synthetic watcher -> immutable inputs -> V2.20 paired research, entirely offline."""
from contextlib import closing
from datetime import timedelta
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from research_accounting import BAR_MS
from strategy_research import timestamp
from tests import test_exit_archive as archive
from top50_dynamic_study import refresh_dynamic_study


class DynamicStudy(unittest.TestCase):
    def setUp(self):
        fx = self.fx = archive.ExitArchiveTests()
        self.addCleanup(fx.doCleanups)
        fx.setUp()
        self.root = fx.root
        self.dest = self.root / 'isolated'
        self.fetch = self.enterContext(patch('socket.socket.connect', side_effect=AssertionError('network')))

    def history(self):
        end = timestamp(self.fx.row['quote_observed_utc']) // BAR_MS * BAR_MS
        with closing(sqlite3.connect(self.root/'binance_history_cache.sqlite3')) as db, db:
            db.execute('CREATE TABLE history_rows(kind,symbol,at_ms,variant,payload)')
            for t in range(end - 15*BAR_MS, end, BAR_MS):
                raw = json.dumps([t, 103, 105, 102, 103, 100, t+BAR_MS-1])
                db.execute('INSERT INTO history_rows VALUES (?,?,?,?,?)',
                           ('usd-m-klines:5m', self.fx.row['symbol'], t, '', raw))

    def report(self, now=None):
        brief = refresh_dynamic_study(self.root, output_dir=self.dest, now=now or self.fx.now)
        self.assertFalse(brief['promotion_allowed'])
        self.assertFalse(brief['can_authorize_execution'])
        self.assertTrue(brief['shadow_only'])
        self.assertEqual(brief['requests'], 0)
        report = json.loads((self.dest/'top50_dynamic_study.json').read_text())
        self.assertEqual(report['status'], brief['status'])
        self.assertEqual(report['rules']['control'], '2.16.0')
        self.assertEqual(len(report['cohorts']), 1)
        return report, report['cohorts'][0]

    def test_live_registration_survives_restart_and_never_reads_outcome_early(self):
        self.history()
        files = [self.fx.signals, self.fx.db, self.root/'binance_history_cache.sqlite3',
                 self.root/'active_entry_policy.json']
        before = [p.read_bytes() for p in files]
        with patch('top50_dynamic_study.captured_sample', side_effect=AssertionError('premature')):
            report, group = self.report(self.fx.at + timedelta(minutes=15))
            self.assertEqual(group['phase'], 'forward')
            self.assertEqual(group['counts'], {'pending': 1})
            self.assertEqual(group['metrics'], {})
            self.assertEqual(report['forward_n'], 0)
        report, group = self.report()
        self.assertEqual(report['forward_n'], 1)
        self.assertEqual(group['phase'], 'forward')
        self.assertEqual(group['counts'], {'matched': 1})
        self.assertEqual(set(group['metrics']['paired']), {'fixed_1r', 'atr_trail', 'scale_out'})
        self.assertEqual(group['metrics']['single_slot'], group['metrics']['paired'])
        self.assertEqual(group['trades'][0]['policies']['fixed_1r']['exit_reason'], 'TARGET_1R')
        self.assertEqual([p.read_bytes() for p in files], before)
        self.assertFalse((self.root/'execution').exists())
        self.assertEqual(self.report()[0], report)
        self.fetch.assert_not_called()

    def test_late_discovery_is_historical_even_in_control_version(self):
        self.history()
        self.report(self.fx.at + timedelta(minutes=21))
        self.fx.add(quote_observed_utc=(self.fx.at + timedelta(minutes=1)).isoformat())
        report, group = self.report()
        self.assertEqual(group['phase'], 'historical')
        self.assertEqual(report['forward_n'], 0)
        self.assertEqual(group['total'], 1)
        self.assertEqual(group['trades'][0]['entry_ms'], timestamp(self.fx.row['quote_observed_utc']))

    def test_missing_warmup_suppresses_all_three_until_complete(self):
        report, group = self.report()
        self.assertEqual(report['status'], 'incomplete_data')
        self.assertEqual(group['counts'], {'missing': 1})
        self.assertEqual(group['metrics'], {})
        self.history()
        self.assertEqual(self.report()[1]['counts'], {'matched': 1})

    def test_missing_mature_path_does_not_rank_the_control(self):
        self.history()
        self.fx.db.unlink()
        report, group = self.report()
        self.assertEqual(group['counts'], {'missing': 1})
        self.assertEqual(group['trades'][0]['reason'], 'MARKET_PATH_MISSING')
        self.assertFalse(group['metrics'])
        self.assertFalse(self.fx.db.exists())

    def test_ambiguous_second_leg_removes_the_entire_pair(self):
        self.history()
        from scripts.compare_exits import captured_sample
        def ambiguous(*args):
            sample = captured_sample(*args)
            level = float(self.fx.row['simulated_entry_price'])
            risk = level - float(self.fx.row['initial_stop'])
            sample['bars'][1].update(high=level+1.5*risk)
            sample['bars'][2].update(high=level+3*risk, low=level-2*risk)
            return sample
        with patch('top50_dynamic_study.captured_sample', side_effect=ambiguous):
            report, group = self.report()
        self.assertEqual(group['counts'], {'ambiguous': 1})
        self.assertFalse(group['metrics'])
        self.assertFalse(group['trades'][0]['policies']['fixed_1r']['ambiguous'])
        self.assertTrue(group['trades'][0]['policies']['scale_out']['ambiguous'])

    def test_changed_frozen_entry_refuses_replacement(self):
        self.history()
        self.report()
        with closing(sqlite3.connect(self.fx.signals)) as db, db:
            # A source restored to an older version cannot silently change the frozen selection.
            db.execute('ALTER TABLE entry_observations RENAME TO archived')
            db.execute('CREATE TABLE entry_observations AS SELECT * FROM archived WHERE 0')
        with self.assertRaisesRegex(ValueError, 'REGISTERED_READY_MISSING'):
            self.report()

    def test_fresh_empty_directory_gets_reports_and_no_fictitious_return(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            summary = refresh_dynamic_study(root)
            self.assertEqual(summary['status'], 'collecting')
            self.assertEqual(summary['matched_n'], 0)
            self.assertEqual(json.loads((root/'top50_dynamic_study.json').read_bytes())['cohorts'], [])
            self.assertIn('沒有 V2.16 前向樣本', (root/'top50_dynamic_study.md').read_text())
            self.assertFalse(list(root.glob('*.sqlite3')))
        with self.assertRaisesRegex(ValueError, 'TIMEZONE_REQUIRED'):
            self.report(self.fx.now.replace(tzinfo=None))

    def test_earlier_cutoff_cannot_turn_historical_signals_into_forward_samples(self):
        self.history()
        self.report()
        with self.assertRaisesRegex(ValueError, 'STUDY_CLOCK_REGRESSION'):
            self.report(self.fx.at + timedelta(minutes=1))

    def test_rank_membership_and_top_contributor_are_paired(self):
        self.history()
        from scripts.compare_exits import first_ready, readonly
        with closing(readonly(self.fx.signals)) as db:
            first, _ = first_ready(db, timestamp(self.fx.now.isoformat()))
        (experiment, _), (start, row) = next(iter(first.items()))
        rows = {(experiment, signal): (start, dict(row, strength_rank=rank))
                for signal, rank in [('aaa', 3), ('zzz', 1), ('bbb', 2)]}
        def simulated(row, *args):
            def path(pnl):
                return dict(net_r=pnl, stress_r=pnl-.05, exit_reason='STOP', ambiguous=False)
            return dict(fixed_1r=path(-1.), atr_trail=path({1: 1., 2: -1., 3: -1.5}[row['strength_rank']]),
                        scale_out=path(-1.))
        with patch('top50_dynamic_study.first_ready', return_value=(rows, {})), \
             patch('top50_dynamic_study.replay_exits', side_effect=simulated):
            _, group = self.report()
        self.assertEqual([t['signal_id'] for t in group['trades'] if t['single_slot']], ['zzz'])
        self.assertEqual(group['metrics']['single_slot']['atr_trail']['mean_delta_r'], 2)
        stats = group['metrics']['paired']['atr_trail']
        self.assertAlmostEqual(stats['mean_delta_r'], .5)
        self.assertEqual((stats['better'], stats['tied'], stats['worse']), (1,1,1))
        self.assertEqual(stats['largest_improvement']['mean_delta_without_r'], -.25)
        self.assertNotIn('hit_1r', group['metrics'])
