"""Historical report snapshots must not masquerade as executable signals."""
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from entry_research import build_report, record_observations


class EntryResearchStatusTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.database = Path(self.folder.name) / 'lifecycle.sqlite3'
        self.output = Path(self.folder.name) / 'report.json'
        self.now = datetime(2026, 9, 22, 14, 30, tzinfo=timezone.utc)

    def observe(self, key, status, *, at=None, lifecycle=None, **extra):
        at = at or self.now - timedelta(minutes=15)
        row = {'candidate_id': key, 'symbol': key, 'status': status, **extra}
        if lifecycle is not None:
            row['lifecycle'] = {'signal_id': key, **lifecycle}
        record_observations(self.database, {'checked_utc': at.isoformat(), 'candidates': [row]})

    def save_lifecycle(self, key, **state):
        with sqlite3.connect(self.database) as db:
            db.execute('CREATE TABLE IF NOT EXISTS lifecycle_signals(signal_id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
            db.execute('INSERT OR REPLACE INTO lifecycle_signals VALUES (?,?)', (key, json.dumps({'signal_id': key, **state})))

    def report(self):
        before = hashlib.sha256(self.database.read_bytes()).hexdigest()
        build_report(self.database, self.output, observed_at=self.now)
        self.assertEqual(hashlib.sha256(self.database.read_bytes()).hexdigest(), before)
        return json.loads(self.output.read_text())

    def test_historical_pending_and_ready_are_separate_from_terminal_ledger(self):
        for key, historical in [('WAIT', 'PENDING'), ('PAST_READY', 'READY')]:
            self.observe(key, historical)
            self.save_lifecycle(key, signal_state='EXPIRED', entry_state='MISSED',
                                expires_at=(self.now - timedelta(minutes=1)).isoformat())
        self.observe('CURRENT_WAIT', 'READY')
        self.save_lifecycle('CURRENT_WAIT', signal_state='WATCH', entry_state='WAIT',
                            expires_at=(self.now + timedelta(hours=1)).isoformat())
        report = self.report()
        self.assertEqual(report['state_counts'], {'PENDING': 1, 'READY': 2})
        self.assertIn('not current', report['state_counts_scope'])
        current = report['current_lifecycle']
        self.assertEqual(current['state_counts'], {'EXPIRED': 2, 'PENDING': 1})
        self.assertEqual(current['historical_pending_now_expired'], 1)
        self.assertEqual(current['historical_ready_now_expired'], 1)
        self.assertEqual(current['expiry_projected_count'], 0)
        self.assertFalse(current['can_authorize_execution'])

    def test_clock_expiry_projection_leaves_ledger_untouched_and_entered_alive(self):
        expired = (self.now - timedelta(hours=1)).isoformat()
        for key, entry in [('WAIT', 'WAIT'), ('READY', 'READY'), ('POSITION', 'ENTERED')]:
            self.observe(key, 'ENTERED' if entry == 'ENTERED' else 'PENDING')
            self.save_lifecycle(key, signal_state='ACTIVE', entry_state=entry, expires_at=expired)
        report = self.report()
        current = report['current_lifecycle']
        self.assertEqual(current['state_counts'], {'EXPIRED': 2, 'ENTERED': 1})
        self.assertEqual(current['expiry_projected_count'], 2)
        self.assertEqual(current['entry_state_counts'], {'MISSED': 2, 'ENTERED': 1})
        with sqlite3.connect(self.database) as db:
            self.assertEqual(json.loads(db.execute("SELECT payload FROM lifecycle_signals WHERE signal_id='READY'").fetchone()[0])['entry_state'], 'READY')

    def test_ready_quote_audit_never_grants_execution_even_when_recent(self):
        cases = [('RECENT', 5, True, 'RECENT_HISTORICAL_QUOTE'),
                 ('BOUNDARY', 15, True, 'RECENT_HISTORICAL_QUOTE'),
                 ('STALE', 16, True, 'STALE_HISTORICAL_QUOTE'),
                 ('FUTURE', -1, True, 'FUTURE_TIMESTAMP'),
                 ('UNVERIFIED', 5, False, 'UNVERIFIED_HISTORICAL_QUOTE'),
                 ('MISSING', None, True, 'MISSING_TIMESTAMP')]
        expected = {}
        for key, seconds, valid, status in cases:
            self.observe(key, 'READY', quote_observed_utc=(self.now - timedelta(seconds=seconds)).isoformat() if seconds is not None else None,
                         execution_quote_valid=valid)
            self.save_lifecycle(key, signal_state='ACTIVE', entry_state='READY',
                                expires_at=(self.now + timedelta(minutes=30)).isoformat())
            expected[key] = status
        report = self.report()
        self.assertEqual(report['current_lifecycle']['state_counts'], {'REQUIRES_RECHECK': 6})
        for row in report['candidate_paths']:
            with self.subTest(signal=row['signal_id']):
                self.assertEqual(row['current_status'], 'REQUIRES_RECHECK')
                self.assertTrue(row['current_lifecycle']['execution_recheck_required'])
                self.assertEqual(row['historical_quote_audit']['status'], expected[row['signal_id']])
                self.assertFalse(row['historical_quote_audit']['can_authorize_execution'])

    def test_ever_ready_deduplicates_signals_and_keeps_first_time_after_later_wait(self):
        early = self.now - timedelta(hours=2)
        self.observe('A', 'READY', at=early + timedelta(minutes=15))
        self.observe('A', 'READY', at=early)  # Earlier observation inserted later.
        self.observe('A', 'PENDING', at=early + timedelta(minutes=30))
        self.observe('B', 'PENDING', at=early)
        report = self.report()
        self.assertEqual(report['observation_count'], 4)
        self.assertEqual(report['state_counts'], {'PENDING': 2})
        self.assertEqual(report['ever_ready']['signal_count'], 1)
        self.assertEqual(report['ever_ready']['observation_count'], 2)
        self.assertEqual(report['ever_ready']['signals'][0]['first_observed_at'], early.isoformat())
        self.assertEqual(report['ever_ready']['signals'][0]['last_observed_at'], (early + timedelta(minutes=15)).isoformat())

    def test_legacy_report_without_ledger_retains_history_without_inventing_current_state(self):
        self.observe('UNKNOWN', 'PENDING')
        self.observe('EXPIRED', 'PENDING', expires_utc=(self.now - timedelta(seconds=1)).isoformat())
        self.observe('POSITION', 'ENTERED', expires_utc=(self.now - timedelta(hours=1)).isoformat())
        self.observe('REJECTED', 'REJECTED', expires_utc=(self.now - timedelta(hours=1)).isoformat())
        self.observe('INLINE', 'PENDING', lifecycle={'signal_state': 'WATCH', 'entry_state': 'WAIT',
                     'expires_at': (self.now + timedelta(hours=1)).isoformat()})
        report = self.report()
        self.assertEqual(report['current_lifecycle']['state_counts'],
                         {'UNKNOWN': 1, 'EXPIRED': 1, 'ENTERED': 1, 'REJECTED': 1, 'PENDING': 1})
        paths = {row['signal_id']: row for row in report['candidate_paths']}
        self.assertEqual(paths['INLINE']['current_lifecycle']['source'], 'observation_lifecycle')
        self.assertEqual(paths['UNKNOWN']['current_lifecycle']['source'], 'historical_observation_only')


if __name__ == '__main__':
    unittest.main()
