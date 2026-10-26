"""Regression coverage for report aggregation and malformed optional inputs."""
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from entry_quality import apply_promoted_policy
from entry_research import build_report, record_observations
from pipeline_utils import STRATEGY_VERSION
from strategy_research import run
from research_experiment import current_experiment


class OptimizationTests(unittest.TestCase):
    def test_report_uses_latest_time_not_insertion_order_and_keeps_total(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            database = root / 'observations.sqlite3'
            for at, status, signal in [('2026-09-07T12:00:00Z', 'READY', 'A'),
                                       ('2026-09-07T08:00:00Z', 'PENDING', 'A'),
                                       ('2026-09-07T09:00:00Z', 'EXPIRED', 'B')]:
                record_observations(database, {'checked_utc': at, 'candidates': [
                    {'candidate_id': signal, 'status': status, 'entry_quality_score': 70}
                ]})
            output = root / 'report.json'
            build_report(database, output)
            report = json.loads(output.read_text())
            self.assertEqual(report['observation_count'], 3)
            self.assertEqual(report['unique_signals'], 2)
            self.assertEqual(report['state_counts'], {'EXPIRED': 1, 'READY': 1})

    def test_non_object_policy_blocks_execution(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'active_entry_policy.json'
            for payload in ([], None, 1, 'invalid'):
                with self.subTest(payload=payload):
                    path.write_text(json.dumps(payload))
                    row = {'status': 'READY', 'execution_ready': True}
                    apply_promoted_policy(row, path)
                    self.assertFalse(row['execution_ready'])
                    self.assertIn('INVALID_PROMOTION_FILE', row['why_not'])

    def test_invalid_calibration_does_not_skip_active_policy(self):
        experiment=current_experiment(config_hash='fixture-config')
        envelope={'experiment':experiment,'experiment_id':experiment['experiment_id']}
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'active_entry_policy.json'
            path.write_text(json.dumps({'strategy_version': STRATEGY_VERSION,
                'status': 'active', 'scope': 'simulation_entry_quality_only',
                'minimum_score': 80, 'id': 'quality80', **envelope}))
            for payload in ([], {'strategy_version': STRATEGY_VERSION, 'bins': [None]}):
                with self.subTest(payload=payload):
                    path.with_name('entry_quality_calibration.json').write_text(json.dumps(payload))
                    row = {'status': 'READY', 'execution_ready': True, 'entry_quality_score': 70, **envelope}
                    apply_promoted_policy(row, path)
                    self.assertIsNone(row['calibrated_win_rate'])
                    self.assertIn('PROMOTED_ENTRY_QUALITY_GATE', row['why_not'])

    def test_research_handles_existing_database_without_positions_table(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            sqlite3.connect(root / 'binance_research.sqlite3').close()
            report = run(root, fetch_market=False)
            self.assertFalse(report['promotion_allowed'])
