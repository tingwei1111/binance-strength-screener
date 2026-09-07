import sqlite3
import unittest
from datetime import datetime, timezone
from dataclasses import replace
from signal_lifecycle import Signal, SignalState, EntryState, decide, record, execution_receipt


class LifecycleTests(unittest.TestCase):
    def signal(self):
        return Signal('a', 'v2', 'AAAUSDT', '2026-09-06T00:00:00Z',
                      '2026-09-06T00:00:00Z', '2026-09-06T04:00:00Z',
                      100, 101, 2, 99, 103, 95)

    def at(self, hour=1):
        return datetime(2026, 9, 6, hour, tzinfo=timezone.utc)

    def test_zone_touch_is_not_ready_or_filled(self):
        s = decide(self.signal(), at=self.at(), price=100, confirmed=False, execution_checks_pass=True)
        self.assertEqual(s.entry_state, EntryState.WAIT)
        self.assertEqual(s.order_state, 'NOT_SUBMITTED')

    def test_extension_wait_and_reentry(self):
        s = decide(self.signal(), at=self.at(), price=105, confirmed=True, execution_checks_pass=True)
        self.assertEqual(s.price_condition, 'EXTENDED')
        self.assertEqual(s.entry_state, EntryState.WAIT)
        s = decide(s, at=self.at(2), price=101, confirmed=True, execution_checks_pass=True)
        self.assertEqual(s.entry_state, EntryState.READY)
        self.assertEqual(s.order_state, 'NOT_SUBMITTED')
        s = execution_receipt(s, at=self.at(2), order_state='SUBMITTED')
        s = execution_receipt(s, at=self.at(2), order_state='PARTIALLY_FILLED')
        self.assertEqual(s.entry_state, EntryState.ENTERED)

    def test_terminal_and_stale_observation(self):
        s = decide(self.signal(), at=self.at(), price=94, confirmed=True, execution_checks_pass=True)
        self.assertEqual(s.signal_state, SignalState.INVALIDATED)
        self.assertEqual(decide(s, at=self.at(2), price=101, confirmed=True, execution_checks_pass=True), s)
        e = decide(self.signal(), at=self.at(4), price=100, confirmed=True, execution_checks_pass=True)
        self.assertEqual(e.signal_state, SignalState.EXPIRED)

    def test_ledger_deduplicates_and_rejects_mutation(self):
        db = sqlite3.connect(':memory:')
        record(db, self.signal())
        record(db, self.signal())
        self.assertEqual(db.execute('SELECT count(*) FROM lifecycle_events').fetchone()[0], 1)
        with self.assertRaises(sqlite3.IntegrityError):
            db.execute('DELETE FROM lifecycle_events')
        db.close()
