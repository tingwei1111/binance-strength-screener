import json
import sqlite3
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from pathlib import Path

from entry_timing import price_context, trigger, add_rank_history
from waiting_comparison import report, connect


def bar(i, high=101, low=99, close=100, volume=10):
    return [i*900000,100,high,low,close,volume,(i+1)*900000-1]


class TimingTests(unittest.TestCase):
    def test_scheduler_watcher_arguments_match_current_parser(self):
        import scheduler
        import pending_execution
        with tempfile.TemporaryDirectory() as folder, patch.object(scheduler, 'PROJECT_DIR', Path(folder)), \
                patch.object(scheduler.subprocess, 'run', return_value=SimpleNamespace(returncode=2)) as run:
            scheduler.run_execution_watcher()
        command = run.call_args_list[0].args[0]
        with patch('sys.argv', command[1:]):
            parsed = pending_execution.parse_args()
        self.assertEqual(parsed.state.name,'pending_execution.json')
        self.assertTrue(parsed.monitor_execution_id)
        self.assertEqual(parsed.monitor_result.name, 'execution_monitor_result.json')

    def plan(self):
        return {'initial_stop':90,'atr14':2,'timing_start_ms':0,
                'prepared_pullback':True,'prepared_breakout':True,
                'entry_zone_low':98,'entry_zone_high':101,'box_top':102}

    def test_ema_extension_is_not_signal_reference_extension(self):
        context = price_context({'close':110,'ema20':100,'atr14':2,
                                 'initial_stop':95,'resistance_levels_4h':[105,114,120]})
        self.assertEqual(context['ema_extension_atr'],5)
        self.assertEqual(context['resistance_price'],114)
        self.assertLess(context['net_rr_to_resistance'],4/15)
        self.assertIsNone(price_context({'close':125,'resistance_levels_4h':[120]})['resistance_price'])

    def test_pullback_requires_confirmed_pivot_and_later_retest(self):
        bars = [bar(0),bar(1,high=103),bar(2,high=102),bar(3,high=105,low=102,close=104)]
        self.assertFalse(trigger(self.plan(),bars,4*900000,'PULLBACK')['ready'])
        bars.append(bar(4,high=104,low=103,close=103.5))
        self.assertTrue(trigger(self.plan(),bars,5*900000,'PULLBACK')['ready'])
        # A still-forming retest cannot confirm the setup.
        self.assertFalse(trigger(self.plan(),bars,4*900000+100,'PULLBACK')['ready'])

    def test_breakout_volume_and_gap_and_stop(self):
        bars = [bar(i) for i in range(20)] + [bar(20,high=104,close=103,volume=20)]
        self.assertTrue(trigger(self.plan(),bars,21*900000,'BREAKOUT')['ready'])
        bars[-1][5] = 10
        self.assertFalse(trigger(self.plan(),bars,21*900000,'BREAKOUT')['ready'])
        bars[4][3] = 89
        self.assertEqual(trigger(self.plan(),bars,21*900000,'BREAKOUT')['reason'],'STRUCTURE_INVALIDATED')
        bars.pop(3)
        self.assertEqual(trigger(self.plan(),bars,21*900000,'BREAKOUT')['reason'],'MISSING_15M_BAR')

    def test_pullback_reports_wait_zone_before_pivot(self):
        bars = [bar(i,high=110,low=105,close=108) for i in range(3)]
        self.assertEqual(trigger(self.plan(),bars,3*900000,'PULLBACK')['reason'],'WAIT_PULLBACK_ZONE')

    def test_rank_history_no_manual_or_future_or_duplicate_bars(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'history.db'
            db = sqlite3.connect(path)
            db.executescript('CREATE TABLE signal_runs(run_id,signal_bar_close_utc,recorded_utc,run_type,strategy_version); CREATE TABLE signals(run_id,symbol,strength_rank,signal_close,alpha_raw_pct);')
            for key,ts,recorded,kind,rank in [('a','01','02','scheduled',20),('b','01','03','scheduled',1),('c','02','03','manual',1),('d','04','05','scheduled',1)]:
                db.execute('INSERT INTO signal_runs VALUES(?,?,?,?,?)',(key,ts,recorded,kind,'v'))
                db.execute('INSERT INTO signals VALUES(?,?,?,?,?)',(key,'AAA',rank,100,10))
            db.commit(); db.close()
            rows = [{'symbol':'AAA','strength_rank':10,'close':110,'alpha_raw_pct':11}]
            add_rank_history(rows,{'signal_bar_close_utc':'03','generated_utc':'04','versions':{'strategy_version':'v'}},path)
            self.assertEqual(rows[0]['rank_tracking']['history_bars'],1)
            self.assertEqual(rows[0]['rank_tracking']['rank_improvement'],10)
            self.assertTrue(rows[0]['rank_tracking']['price_and_alpha_improving'])

    def test_empty_comparison_is_not_zero_win_rate_and_is_immutable(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            result = report(root,offline=True)
            self.assertIsNone(result['variants']['IMMEDIATE']['win_rate'])
            self.assertEqual(result['cohorts'],0)
            db = connect(root/'waiting_comparison.sqlite3')
            db.execute('INSERT INTO cohorts VALUES(?,?)',('a','{}'))
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("UPDATE cohorts SET payload='{}'")
            db.close()
