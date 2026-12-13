import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from pipeline_utils import atomic_write_json
from execution_risk import RiskPolicy
from top50_direction_monitor import QUALITY, REPORT, refresh_direction_monitor


class DirectionMonitorTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.run = 'test-run'
        self.bar = '2026-12-04T23:59:59.999Z'
        self.available = '2026-12-05T00:03:00+00:00'
        plan = dict(symbol='EXAMPLEUSDT', rank=1, direction='SHORT_WATCH', reasons=['ADL_HIGH'],
                    confirmation_allowed=True, trigger_price=10, invalidation_price=15,
                    signal_bar_close_utc=self.bar, expires_utc='2026-12-05T03:59:59.999Z',
                    regime='crash', can_authorize_execution=False, available_utc=self.available,
                    execution_id=self.run)
        self.report = dict(schema_version=1, plans=[plan], execution_id=self.run, signal_bar_close_utc=self.bar,
                           regime='crash', expires_utc=plan['expires_utc'], available_utc=self.available,
                           counts={'LONG_WATCH':0,'SHORT_WATCH':1,'NEUTRAL':0}, can_authorize_execution=False)
        self.metadata = dict(execution_id=self.run, signal_bar_close_utc=self.bar)
        self.start = datetime(2026, 12, 5, 0, 15, tzinfo=timezone.utc)
        self.set_source(self.report)

    def set_source(self, report):
        payload = dict(self.metadata)
        if report is not None:
            payload['direction_report'] = report
        atomic_write_json(self.directory / QUALITY, {'metadata':payload})
        digest = hashlib.sha256((self.directory/QUALITY).read_bytes()).hexdigest()
        commit = dict(execution_id=self.run, status='committed', signal_bar_close_utc=self.bar,
                      committed_utc=self.available, artifacts={QUALITY:{'sha256':digest}})
        atomic_write_json(self.directory/'data_commit.json', commit)
        folder = self.directory/'pipeline_postprocess'/self.run
        folder.mkdir(parents=True, exist_ok=True)
        atomic_write_json(folder/'job.json', {'commit_status':'committed','data_commit':commit})

    def refresh(self, minutes, bars):
        return refresh_direction_monitor(self.directory, bars_by_symbol={'EXAMPLEUSDT':bars},
                                         observed_at=self.start+timedelta(minutes=minutes), expected_id=self.run)

    def test_publication_timing_retest_and_atomic_replay(self):
        t = int(self.start.timestamp()*1000)
        before = [t-900000, 11,12,8,9,0,t-1]
        first = [t,11,11.3,9.4,9.5,0,t+899999]
        second = [t+900000,9.5,10.3,9.4,9.8,0,t+1799999]
        # A pre-publication breakout and a still-open bar cannot confirm the watch.
        self.assertEqual(self.refresh(20,[before,first,second])['plans'][0]['status'], 'WAIT_RETEST')
        result = self.refresh(30,[before,first,second])
        self.assertEqual(result['plans'][0]['status'], 'SHORT_CONFIRMED')
        self.assertFalse(result['can_authorize_execution'])
        self.assertEqual(self.refresh(15,[])['observed_utc'], result['observed_utc'])
        human = (self.directory/'top50_direction_monitor.md').read_text()
        self.assertIn('空方形態確認', human)
        self.assertFalse((self.directory/'trade_signals.json').exists())

    def test_missing_watched_bars_and_rollover_do_not_emit_confirmations(self):
        self.assertEqual(self.refresh(30,[])['plans'][0]['status'], 'DATA_GAP')
        old = (self.directory/REPORT).read_bytes()
        path = self.directory/'data_commit.json'
        commit = json.loads(path.read_bytes())
        commit['execution_id'] = 'new-run'
        atomic_write_json(path,commit)
        self.assertEqual(self.refresh(45,[])['status'], 'publication_changed')
        self.assertEqual((self.directory/REPORT).read_bytes(), old)

    def test_report_replaces_short_scenario_and_compares_exact_stop_limit(self):
        t = int(self.start.timestamp()*1000)
        first = [t, 11, 11, 9.5, 9.8, 0, t+899999]
        # At 20x the distance from 10 to 10.25 is exactly the allowed 2.5%.
        second = [t+900000, 9.8, 10.25, 9.7, 10, 0, t+1799999]
        with patch('top50_direction_monitor.load_active_risk_policy',
                   return_value=(RiskPolicy(leverage=20), {'as_of': self.available})):
            scenario = self.refresh(15, [first])['plans'][0]
            self.assertEqual(scenario['reference_levels']['basis'], '4h_scenario')
            self.assertFalse(scenario['within_stop_distance_limit'])
            human = (self.directory/'top50_direction_monitor.md').read_text()
            self.assertIn('50.00%，超過上限', human)
            confirmed = self.refresh(30, [first, second])
        p = confirmed['plans'][0]
        self.assertTrue(p['within_stop_distance_limit'])
        self.assertEqual(confirmed['stop_distance_policy']['max_pct'], 2.5)
        self.assertEqual(p['reference_levels']['basis'], '15m_retest')
        human = (self.directory/'top50_direction_monitor.md').read_text()
        self.assertIn('15 分鐘確認（08:45） | 10 | 10.25 | 9.75 | 9.5 | 2.50%', human)
        self.assertNotIn('超過上限', human)

    def test_report_clears_levels_when_market_data_missing(self):
        scenario = self.refresh(0, [])['plans'][0]
        self.assertIsNone(scenario['within_stop_distance_limit'])
        self.assertIn('暫無法比對', (self.directory/'top50_direction_monitor.md').read_text())
        gap = self.refresh(30, [])['plans'][0]
        self.assertIsNone(gap['reference_levels'])
        human = (self.directory/'top50_direction_monitor.md').read_text()
        self.assertIn('缺少完整行情', human)
        self.assertIn('目前沒有可列出的參考點位', human)

    def test_old_publication_starts_at_install_and_keeps_its_start_on_retry(self):
        self.set_source(None)
        wall_time = datetime.now(timezone.utc)
        with patch('top50_direction_archive.rebuild_archived_direction', return_value=self.report) as rebuild:
            first = refresh_direction_monitor(self.directory, bars_by_symbol={})
            again = refresh_direction_monitor(self.directory, bars_by_symbol={})
            rebuild.assert_called_once()
        self.assertGreaterEqual(datetime.fromisoformat(first['available_utc']), wall_time)
        self.assertEqual(first['available_utc'], again['available_utc'])
        self.assertEqual(first['source'], 'archive_reconstruction')

    def test_old_monitor_schema_can_be_replaced_in_same_run(self):
        self.set_source(None)
        with patch('top50_direction_archive.rebuild_archived_direction', return_value=self.report):
            old = refresh_direction_monitor(self.directory, bars_by_symbol={})
            old['direction_schema_version'] = 0
            atomic_write_json(self.directory / REPORT, old)
            new = refresh_direction_monitor(self.directory, bars_by_symbol={})
        self.assertEqual(new['direction_schema_version'], 1)

    def test_research_failure_still_refreshes_direction_coverage(self):
        import waiting_comparison
        with patch.object(waiting_comparison, '_observe_timing', side_effect=RuntimeError('busy timing database')), \
             patch('top50_direction_monitor.refresh_direction_monitor') as monitor:
            with self.assertRaisesRegex(RuntimeError, 'busy timing database'):
                waiting_comparison.observe(self.directory)
            monitor.assert_called_once_with(self.directory, bars_by_symbol={})

    def test_modified_quality_source_is_rejected(self):
        with (self.directory / QUALITY).open('a') as stream:
            stream.write(' ')
        self.assertEqual(self.refresh(15,[])['status'], 'publication_changed')
        self.assertFalse((self.directory/REPORT).exists())
