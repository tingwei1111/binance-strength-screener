"""Real watcher -> research queue -> read-only matched exits, using synthetic prices."""
from contextlib import closing
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from entry_research import record_observations
from pending_execution import watch_pending
from pipeline_utils import STRATEGY_VERSION, canonical_sha256
from scripts.compare_exits import run
from strategy_research import BAR_MS, run as run_research, timestamp, replay
from tests import test_strategy_v212_integration as fixtures


class ExitArchiveTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.signals = self.root/'signal_lifecycle.sqlite3'
        self.db = self.root/'strategy_research.sqlite3'
        fixture = fixtures.StrategyV212IntegrationTests()
        self.at = fixture.origin + timedelta(minutes=105, seconds=20)
        self.now = self.at + timedelta(hours=25)
        plan = fixture.arm()
        state = self.root/'pending_execution.json'
        state.write_text(json.dumps(plan))
        (self.root/'binance_strength_ranking.json').write_text(json.dumps(
            {'metadata': {'versions': plan['strategy_versions']}}))

        def fetch(url):
            if '/klines' in url:
                return fixture.bars()
            self.assertIn('/depth', url)
            return dict(asks=[[103.4, 10000]], bids=[[103.39, 10000]], T=int(self.at.timestamp()*1000))

        result = watch_pending(state, self.root/'ready.json', observed_at=self.at, fetcher=fetch)
        self.row = result['candidates'][0]
        self.assertEqual(self.row['status'], 'READY')
        record_observations(self.signals, result)
        start = timestamp(self.row['quote_observed_utc']) // BAR_MS * BAR_MS
        self.bars = [dict(open_time=t, close_time=t+BAR_MS-1, open=103., high=105., low=102., close=103.)
                     for t in range(start, start+290*BAR_MS, BAR_MS)]
        self.bars[1]['high'] = 120.
        with patch('strategy_research.fetch_futures_klines', return_value=self.bars), \
             patch('strategy_research.fetch_funding_history', return_value=[]):
            existing = run_research(self.root, now=self.now)
        self.assertEqual(existing['completed_outcomes'], 1)

    def add(self, **changes):
        row = dict(deepcopy(self.row), **changes)
        record_observations(self.signals, {'candidates': [row]})

    def test_roundtrip_first_quote_only_no_db_writes(self):
        later = (self.at+timedelta(minutes=15)).isoformat()
        self.add(quote_observed_utc=later, last_checked_utc=later)
        before = [p.read_bytes() for p in (self.signals, self.db)]
        report = run(self.root, now=self.now)
        self.assertEqual([p.read_bytes() for p in (self.signals, self.db)], before)
        self.assertEqual(report['status'], 'complete')
        self.assertFalse(report['promotion_allowed'])
        self.assertEqual(report['audit']['ready_snapshots'], 2)
        result = report['experiments'][self.row['experiment_id']]['comparison']
        self.assertEqual(result['strategy_version'], STRATEGY_VERSION)
        self.assertEqual(result['n'], 1)
        self.assertEqual(result['common']['1R']['exit_reasons'], {'TARGET_1R': 1})
        self.assertEqual(result['common']['2R']['exit_reasons'], {'TIME_24H': 1})
        stress = result['stress']
        self.assertEqual(stress['common_n'], 1)
        self.assertLess(stress['costs']['2x']['1R']['mean_net_r'],
                        result['common']['1R']['mean_net_r'])
        self.assertFalse(stress['promotion_allowed'])
        json.dumps(report, allow_nan=False)

    def test_missing_earlier_quote_does_not_fall_forward_to_labelled_quote(self):
        earlier = (self.at-timedelta(minutes=15)).isoformat()
        self.add(quote_observed_utc=earlier, last_checked_utc=earlier)
        report = run(self.root, now=self.now)
        self.assertEqual(report['status'], 'incomplete_data')
        group = report['experiments'][self.row['experiment_id']]
        self.assertEqual(len(group['missing_mature_signals']), 1)
        self.assertIsNone(group['comparison'])

    def test_scheduled_stress_has_same_numbers_and_no_raw_trades(self):
        from scheduler import refresh_exit_stress
        refresh_exit_stress(self.root)
        scheduled = json.loads((self.root / 'exit_stress_report.json').read_text())
        self.assertEqual(scheduled['status'], 'complete')
        self.assertTrue(scheduled['compact'])
        key = self.row['experiment_id']
        actual = scheduled['experiments'][key]['comparison']
        expected = run(self.root, now=self.now)['experiments'][key]['comparison']
        self.assertEqual(actual['stress'], expected['stress'])
        self.assertNotIn('trades', actual)
        self.assertNotIn('input_digests', actual)
        self.assertEqual(len(actual['input_manifest_sha256']), 64)

    def test_scheduled_stress_publishes_gap_then_invalidates_stale_success(self):
        from scheduler import refresh_exit_stress
        earlier = (self.at-timedelta(minutes=15)).isoformat()
        self.add(quote_observed_utc=earlier, last_checked_utc=earlier)
        path = self.root / 'exit_stress_report.json'
        refresh_exit_stress(self.root)
        self.assertEqual(json.loads(path.read_text())['status'], 'incomplete_data')
        self.db.unlink()
        refresh_exit_stress(self.root)
        report = json.loads(path.read_text())
        self.assertEqual(report['status'], 'error')
        self.assertFalse(report['promotion_allowed'])
        self.assertFalse(self.db.exists())

    def test_empty_ledger_has_no_ready_or_returns(self):
        with tempfile.TemporaryDirectory() as folder:
            for path in (self.signals, self.db):
                with closing(sqlite3.connect(Path(folder) / path.name)):
                    pass
            empty = run(Path(folder), compact=True)
        self.assertEqual(empty['status'], 'no_ready')
        self.assertEqual(empty['experiments'], {})

    def test_unmatured_does_not_leak_archived_prices(self):
        report = run(self.root, now=self.at+timedelta(hours=24))
        self.assertEqual(report['status'], 'pending')
        self.assertEqual(report['experiments'][self.row['experiment_id']]['pending_24h'], 1)

    def test_bad_digest_cannot_supply_prices(self):
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute('DROP TRIGGER research_inputs_no_update')
            db.execute("UPDATE research_inputs SET payload='{}'")
        with self.assertRaisesRegex(ValueError, 'DIGEST_MISMATCH'):
            run(self.root, now=self.now)

    def test_different_experiments_are_separate_even_for_same_quote(self):
        from research_experiment import attach_experiment
        with closing(sqlite3.connect(self.db)) as db, db:
            digest = db.execute('SELECT id FROM research_inputs').fetchone()[0]
            for v in ('2.12.0', '2.13.0', '2.14.0', '2.15.0'):
                row = deepcopy(self.row)
                for field in ('experiment', 'experiment_id', 'experiment_provenance'):
                    row.pop(field, None)
                row['strategy_version'] = row['lifecycle']['strategy_version'] = v
                row['lifecycle']['signal_id'] = v + ':' + canonical_sha256(v)
                row['candidate_id'] = v + ':original'
                row = attach_experiment(row)
                record_observations(self.signals, {'candidates':[row]})
                out = replay(row, self.bars, [], int(self.now.timestamp()*1000))
                key = canonical_sha256([out['model_version'], row['experiment_id'],
                                        row['candidate_id'], out['entry_ms']])
                db.execute('INSERT INTO replay_outcomes VALUES(?,?,?,?,?,?)',
                           (key, out['model_version'], out['signal_id'], out['entry_ms'],
                            out['exit_ms'], json.dumps(dict(out, input_digest=digest))))
        report = run(self.root, now=self.now)
        groups = list(report['experiments'].values())
        self.assertEqual(sorted(g['comparison']['strategy_version'] for g in groups),
                         ['2.12.0', '2.13.0', '2.14.0', '2.15.0', STRATEGY_VERSION])
        self.assertTrue(all(g['comparison']['n'] == 1 for g in groups))

    def _prior_observation(self):
        from research_experiment import attach_experiment
        row = deepcopy(self.row)
        for field in ('experiment', 'experiment_id', 'experiment_provenance'):
            row.pop(field, None)
        row['strategy_version'] = row['lifecycle']['strategy_version'] = '2.12.0'
        row['lifecycle']['signal_id'] = 'prior:' + canonical_sha256('2.12.0')
        row['candidate_id'] = 'prior'
        row = attach_experiment(row)
        record_observations(self.signals, {'candidates': [row]})
        return row

    def test_prior_ready_settles_once_and_never_enters_current_calibration(self):
        prior = self._prior_observation()
        later = (self.at+timedelta(minutes=15)).isoformat()
        record_observations(self.signals, {'candidates': [
            dict(prior, quote_observed_utc=later, last_checked_utc=later)]})
        with patch('strategy_research.fetch_futures_klines', return_value=self.bars) as fetch, \
             patch('strategy_research.fetch_funding_history', return_value=[]):
            early = run_research(self.root, now=self.at+timedelta(hours=24))
            self.assertEqual(early['prior_ready_settlement']['pending_24h'], 1)
            fetch.assert_not_called()
            with patch('strategy_research.MAX_FETCH_ITEMS', 0):
                deferred = run_research(self.root, now=self.now)
                self.assertEqual(deferred['prior_ready_settlement']['errors'], {'FETCH_DEFERRED':1})
                self.assertEqual(deferred['failures_or_pending'], {})
                fetch.assert_not_called()
            settled = run_research(self.root, now=self.now)
            repeat = run_research(self.root, now=self.now)
            self.assertEqual(fetch.call_count, 1)
            self.assertEqual(fetch.call_args.kwargs['start_ms'], timestamp(prior['quote_observed_utc']))
        self.assertEqual(settled['prior_ready_settlement']['completed'], 1)
        self.assertEqual(repeat['prior_ready_settlement']['due'], 0)
        for result in (settled, repeat):
            self.assertEqual(result['current_version_completed_outcomes'], 1)
            self.assertEqual(result['completed_outcomes'], 1)
            self.assertFalse(result['promotion_allowed'])
        matched = run(self.root, now=self.now)
        self.assertEqual(matched['status'], 'complete')
        self.assertEqual(len(matched['experiments']), 2)
        self.assertEqual(matched['experiments'][prior['experiment_id']]['comparison']['strategy_version'], '2.12.0')

    def test_verified_legacy_key_remains_read_only(self):
        row = self._prior_observation()
        out = replay(row, self.bars, [], int(self.now.timestamp()*1000))
        legacy = {k:v for k,v in out.items() if not k.startswith('experiment')}
        key = canonical_sha256([out['model_version'],row['candidate_id'],out['entry_ms']])
        with closing(sqlite3.connect(self.db)) as db, db:
            legacy['input_digest'] = db.execute('SELECT id FROM research_inputs').fetchone()[0]
            db.execute('INSERT INTO replay_outcomes VALUES(?,?,?,?,?,?)',
                       (key, out['model_version'], out['signal_id'], out['entry_ms'],
                        out['exit_ms'], json.dumps(legacy)))
        before = self.db.read_bytes()
        matched = run(self.root, now=self.now)
        self.assertEqual(matched['status'], 'complete')
        self.assertEqual(len(matched['experiments']), 2)
        self.assertEqual(self.db.read_bytes(), before)

    def test_missing_inputs_are_never_created(self):
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(sqlite3.OperationalError):
                run(Path(folder))
            self.assertFalse(list(Path(folder).iterdir()))
