"""Synthetic pre-entry 5m candles. Public market calls are always simulated."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from dynamic_warmup import CACHE, WarmupStore

STEP = 300_000
AT = 20 * STEP
SYM = 'TESTUSDT'


def candles():
    return [[t, '100', '102', '98', '101', '0', t + STEP - 1] for t in range(5 * STEP, AT, STEP)]


class WarmupTests(unittest.TestCase):
    def setUp(self):
        self.base = Path(self.enterContext(TemporaryDirectory()))
        self.source = self.base / 'binance_history_cache.sqlite3'
        self.dest = self.base / 'study'
        self.fetch = self.enterContext(patch('dynamic_warmup.fetch_json', side_effect=AssertionError('network')))

    def history(self, rows, *, symbol=SYM, kind='usd-m-klines:5m', variant=''):
        with closing(sqlite3.connect(self.source)) as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS history_rows(kind,symbol,at_ms,variant,payload)')
            db.executemany('INSERT INTO history_rows VALUES(?,?,?,?,?)',
                           [(kind, symbol, row[0], variant, json.dumps(row)) for row in rows])

    def test_local_uses_exactly_fifteen_closed_bars_at_and_between_boundaries(self):
        self.history(candles()[::-1] + [[AT, 1, 1_000_000, 1, 1, 0, AT + STEP - 1]])
        original = self.source.read_bytes()
        with WarmupStore(self.base, self.dest) as cache:
            bars = cache.get(SYM, AT)
            self.assertEqual([b['open_time'] for b in bars], list(range(5 * STEP, AT, STEP)))
            self.assertEqual(bars[-1], dict(open_time=AT-STEP, close_time=AT-1,
                                            open=100., high=102., low=98., close=101.))
            self.assertEqual(cache.get(SYM, AT + STEP - 1), bars)
            self.assertIsNone(cache.get(SYM, AT - 1))
        self.assertEqual(original, self.source.read_bytes())
        self.source.unlink()
        with WarmupStore(self.base, self.dest, fetch_market=True) as cache:
            self.assertEqual(cache.get(SYM, AT), bars)
            self.assertEqual(cache.requests, 0)
        self.fetch.assert_not_called()

    def test_gap_cannot_be_patched_from_unrelated_symbol_interval_or_variant(self):
        rows = candles()
        gap = [rows.pop(6)]
        self.history(rows)
        self.history(gap, symbol='OTHERUSDT')
        self.history(gap, kind='usd-m-klines:4h')
        self.history(gap, variant='mark')
        with WarmupStore(self.base, self.dest) as cache:
            self.assertIsNone(cache.get(SYM, AT))
        self.history(gap)
        with WarmupStore(self.base, self.dest) as cache:
            self.assertEqual(len(cache.get(SYM, AT)), 15)

    def test_corrupt_pinned_data_fails_closed_even_when_source_available(self):
        self.history(candles())
        with WarmupStore(self.base, self.dest) as cache:
            cache.get(SYM, AT)
        with closing(sqlite3.connect(self.dest / CACHE)) as db, db:
            db.execute("UPDATE atr_windows SET payload='[]'")
        with WarmupStore(self.base, self.dest, fetch_market=True) as cache:
            with self.assertRaisesRegex(ValueError, 'DIGEST_MISMATCH'):
                cache.get(SYM, AT)

    def test_opt_in_fetch_is_bounded_to_exact_pre_entry_range_and_does_not_write_source(self):
        self.fetch.side_effect = [candles()]
        with WarmupStore(self.base, self.dest, fetch_market=True, max_requests=1) as cache:
            bars = cache.get(SYM, AT + 10_000)
            self.assertEqual(len(bars), 15)
            self.assertIsNone(cache.get('OTHERUSDT', AT))
            self.assertEqual(cache.requests, 1)
        self.assertFalse(self.source.exists())
        self.fetch.assert_called_once()
        url = urlsplit(self.fetch.call_args.args[0])
        self.assertEqual((url.netloc, url.path), ('fapi.binance.com', '/fapi/v1/klines'))
        self.assertEqual(parse_qs(url.query), dict(symbol=[SYM], interval=['5m'], limit=['15'],
                                                  startTime=[str(AT - 15 * STEP)], endTime=[str(AT - 1)]))
        self.assertEqual(self.fetch.call_args.kwargs['attempts'], 1)

    def test_unavailable_or_partial_public_data_is_never_frozen(self):
        self.fetch.side_effect = [RuntimeError('quota'), candles()[:-1], candles()]
        with WarmupStore(self.base, self.dest, fetch_market=True) as cache:
            self.assertIsNone(cache.get(SYM, AT))
            self.assertEqual(cache.fetch_errors, 1)
            self.assertIsNone(cache.get(SYM, AT))
            self.assertEqual(len(cache.get(SYM, AT)), 15)

    def test_inconsistent_history_rejected(self):
        row = candles()[0]
        row[2] = '105'
        self.history([row])
        self.fetch.side_effect = [candles()]
        with WarmupStore(self.base, self.dest, fetch_market=True) as cache:
            with self.assertRaisesRegex(ValueError, 'HISTORY_CONFLICT'):
                cache.get(SYM, AT)

    def test_corrupt_prices_duplicate_and_future_bars_fail_validation(self):
        for index, value in ((1, 'NaN'), (2, 'inf'), (3, -1), (4, 999), (6, AT), (0, AT), (0, 6 * STEP)):
            with self.subTest(index=index, value=value):
                rows = candles()
                rows[0][index] = value
                self.fetch.side_effect = [rows]
                with WarmupStore(self.base, self.dest, fetch_market=True) as cache:
                    with self.assertRaises(ValueError):
                        cache.get(SYM, AT)

    def test_no_query_for_unclosed_history_or_zero_budget(self):
        with WarmupStore(self.base, self.dest, fetch_market=True) as cache:
            with patch('dynamic_warmup.time.time', return_value=AT / 1000 - 1):
                self.assertIsNone(cache.get(SYM, AT))
        with WarmupStore(self.base, self.dest, fetch_market=True, max_requests=0) as cache:
            self.assertIsNone(cache.get(SYM, AT))
        self.fetch.assert_not_called()
