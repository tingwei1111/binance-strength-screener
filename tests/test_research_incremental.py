"""Offline contracts for resumable exact-horizon research and shared 5m bars."""
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import binance_history_cache as history
from binance_rate_limit import BinanceBudgetError
import research_store as store

STEP = store.FIVE_MINUTE_MS
BASE = int(datetime(2026, 9, 1, tzinfo=timezone.utc).timestamp() * 1000)


def dt(at):
    return datetime.fromtimestamp(at / 1000, timezone.utc)


class Market:
    def __init__(self, end):
        self.server_ms = end
        self.calls = []
        self.missing = set()
        self.fail_symbol = None

    def __call__(self, url, *, validator=None):
        query = parse_qs(urlsplit(url).query)
        if urlsplit(url).path.endswith('/time'):
            self.calls.append(('time',))
            return {'serverTime': self.server_ms}
        symbol = query['symbol'][0]
        start, end = int(query['startTime'][0]), int(query['endTime'][0])
        self.calls.append((symbol, start, end))
        if self.fail_symbol == symbol:
            raise BinanceBudgetError('fapi.binance.com', 'weight', self.server_ms / 1000 + 30,
                                     self.server_ms / 1000)
        rows = [[at, '100', '110', '95', '105', '2', at + STEP - 1]
                for at in range(start, end + 1, STEP) if (symbol, at) not in self.missing]
        if validator:
            validator(rows)
        return rows


class IncrementalOutcomesTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / 'research.sqlite3'
        self.db = store.connect_database(self.path)
        self.addCleanup(lambda: self.db.close())
        self.context = ExitStack()
        self.addCleanup(self.context.close)
        self.context.enter_context(patch.dict(os.environ, {
            history.CACHE_ENV: str(Path(self.directory.name) / 'transport.sqlite3')}))
        self.context.enter_context(patch.object(store, 'HORIZONS', {'short': 2, 'long': 4}))
        self.market = Market(BASE + 10 * STEP)
        self.context.enter_context(patch.object(store, 'fetch_json', side_effect=self.market))
        self.funding = self.context.enter_context(patch.object(store, 'fetch_funding_history', return_value=[]))

    def signal(self, run='run-1', symbol='AAAUSDT', entry=BASE + 5_000, impact=5.0):
        with self.db:
            self.db.execute('''INSERT OR IGNORE INTO signal_runs VALUES
                (?, ?, ?, ?, 'normal', 1, 1, 1, 'fixture', 'scheduled', 4,
                 '2.10.0', 'code', 'config')''',
                (run, store.utc_from_ms(entry - 10_000), store.utc_from_ms(entry), store.utc_from_ms(entry)))
            self.db.execute('''INSERT INTO signals
                (run_id,symbol,strength_rank,long_candidate,quality_long_pick,
                 open_quote_time_utc,open_futures_ask,simulated_entry_price,
                 entry_slippage_bps,exit_slippage_bps,execution_model_version)
                VALUES(?,?,1,1,1,?,100,100.05,?,5,'captured-v1')''',
                (run, symbol, store.utc_from_ms(entry), impact))

    def run_outcomes(self, at=None, **kwargs):
        return store.update_forward_outcomes(self.db, now=dt(at or self.market.server_ms), **kwargs)

    def rows(self):
        return [dict(row) for row in self.db.execute('SELECT * FROM signal_outcomes ORDER BY symbol,horizon')]

    def test_second_complete_run_makes_zero_market_requests_and_preserves_costs(self):
        self.signal()
        first = self.run_outcomes()
        before = self.rows()
        self.assertEqual(first['outcomes_inserted'], 2)
        self.assertTrue(first['coverage_complete'])
        self.assertEqual(self.market.calls, [('time',), ('AAAUSDT', BASE, BASE + 4 * STEP - 1)])
        self.assertAlmostEqual(before[0]['entry_price'], 100.05)
        self.assertAlmostEqual(before[0]['exit_price'], 104.9475)
        self.assertAlmostEqual(before[0]['net_return_pct'], 4.795052473763119)
        self.market.calls.clear()
        self.funding.reset_mock()
        again = self.run_outcomes(fee_bps=999)
        self.assertEqual(again['outcomes_inserted'], 0)
        self.assertEqual(self.market.calls, [])
        self.funding.assert_not_called()
        self.assertEqual(self.rows(), before)

    def test_partial_budget_failure_persists_then_resumes_after_restart(self):
        self.signal(symbol='AAAUSDT')
        self.signal(symbol='BBBUSDT')
        self.market.fail_symbol = 'BBBUSDT'
        first = self.run_outcomes()
        self.assertFalse(first['coverage_complete'])
        self.assertEqual(first['outcomes_inserted'], 2)
        self.assertEqual(first['pending_mature_jobs'], 2)
        self.assertIsNotNone(first['deferred_next_retry_utc'])
        self.db.close()
        self.db = store.connect_database(self.path)
        self.market.calls.clear()
        self.market.fail_symbol = None
        before_retry = self.run_outcomes()
        self.assertFalse(before_retry['coverage_complete'])
        self.assertEqual(self.market.calls, [])
        self.market.server_ms += 6 * 60_000
        resumed = self.run_outcomes()
        self.assertTrue(resumed['coverage_complete'])
        self.assertEqual(resumed['outcomes_inserted'], 2)
        self.assertEqual([call[0] for call in self.market.calls], ['time', 'BBBUSDT'])
        self.assertEqual(len(self.rows()), 4)

    def test_old_unresolved_horizons_are_not_discarded_after_nine_days(self):
        self.signal()
        self.market.server_ms = BASE + 22 * 24 * 60 * 60_000
        result = self.run_outcomes()
        self.assertEqual(result['outcomes_inserted'], 2)
        self.assertTrue(result['coverage_complete'])
        # Still request only the required horizon, not 22 days of bars.
        self.assertEqual(self.market.calls[-1][2], BASE + 4 * STEP - 1)

    def test_missing_middle_bar_never_becomes_label_and_retry_fetches_only_gap(self):
        self.signal()
        self.market.missing.add(('AAAUSDT', BASE + STEP))
        first = self.run_outcomes()
        self.assertEqual(first['outcomes_inserted'], 0)
        self.assertEqual(first['pending_mature_jobs'], 2)
        self.assertEqual(self.rows(), [])
        self.market.missing.clear()
        self.market.calls.clear()
        self.market.server_ms += 6 * 60_000
        resumed = self.run_outcomes()
        self.assertTrue(resumed['coverage_complete'])
        self.assertEqual(self.market.calls, [('time',), ('AAAUSDT', BASE + STEP, BASE + 2 * STEP - 1)])

    def test_immature_horizon_is_neither_request_nor_failure(self):
        self.signal()
        self.market.server_ms = BASE + STEP
        result = self.run_outcomes()
        self.assertTrue(result['coverage_complete'])
        self.assertEqual(result['pending_unmatured_jobs'], 2)
        self.assertEqual(result['errors'], {})
        self.assertEqual(self.market.calls, [])
        self.market.server_ms = BASE + 2 * STEP
        first = self.run_outcomes()
        self.assertEqual(first['outcomes_inserted'], 1)
        self.assertEqual(first['pending_unmatured_jobs'], 1)
        self.market.calls.clear()
        self.assertTrue(self.run_outcomes()['coverage_complete'])
        self.assertEqual(self.market.calls, [])

    def test_fair_bounded_queue_does_not_retry_same_missing_symbol_first(self):
        self.signal(symbol='AAAUSDT')
        self.signal(symbol='BBBUSDT')
        self.market.missing.add(('AAAUSDT', BASE))
        first = self.run_outcomes(max_symbols=1)
        self.assertEqual(first['progress']['symbols_attempted'], 1)
        self.assertFalse(first['coverage_complete'])
        self.market.server_ms += 6 * 60_000
        self.market.calls.clear()
        second = self.run_outcomes(max_symbols=1)
        self.assertEqual(second['outcomes_inserted'], 2)
        self.assertEqual(self.market.calls[1][0], 'BBBUSDT')
        self.assertEqual(second['pending_mature_jobs'], 2)

    def test_missing_captured_impact_does_not_fabricate_return(self):
        self.signal(impact=None)
        result = self.run_outcomes()
        self.assertFalse(result['coverage_complete'])
        self.assertEqual(result['outcomes_inserted'], 0)
        self.assertEqual(self.rows(), [])
        self.assertTrue(any('execution model is incomplete' in text for text in result['errors'].values()))

    def test_frozen_cutoff_has_finite_coverage_but_retry_clock_can_advance(self):
        self.signal()
        cutoff = BASE + 2 * STEP
        self.market.fail_symbol = 'AAAUSDT'
        first = self.run_outcomes(as_of=dt(cutoff))
        self.assertEqual(first['pending_mature_jobs'], 1)
        self.market.fail_symbol = None
        self.market.server_ms += 6 * 60_000
        second = self.run_outcomes(as_of=dt(cutoff))
        self.assertTrue(second['coverage_complete'])
        self.assertEqual(second['outcomes_inserted'], 1)
        self.assertEqual(second['pending_unmatured_jobs'], 1)
        self.assertEqual(second['coverage_as_of_utc'], store.utc_from_ms(cutoff))

    def test_outcomes_only_cli_does_not_read_or_reingest_archives(self):
        self.signal()
        self.run_outcomes()
        status = Path(self.directory.name) / 'status.json'
        args = ['research_store.py', '--outcomes-only', '--source-run-id', 'run-1',
                '--database', str(self.path), '--status-file', str(status),
                '--ranking', '/missing/ranking.json', '--enrichment', '/missing/enrichment.json',
                '--history', '/missing/history.json']
        self.market.calls.clear()
        with patch('sys.argv', args), patch('builtins.print'):
            self.assertEqual(store.main(), 0)
        result = json.loads(status.read_text())
        self.assertEqual(result['record'], {'run_id': 'run-1', 'ingestion': 'already_recorded'})
        self.assertEqual(result['status'], 'success')
        self.assertEqual(self.market.calls, [])
        self.assertEqual(result['counts']['signal_runs'], 1)

    def test_shared_5m_cache_preserves_inclusive_end_and_closed_bar_boundary(self):
        self.market.server_ms = BASE + 4 * STEP + 1234
        first = store.fetch_futures_klines('AAAUSDT', start_ms=BASE + 5000,
                    end_ms=BASE + 2 * STEP, server_ms=self.market.server_ms)
        self.assertEqual([bar['open_time'] for bar in first], [BASE, BASE + STEP, BASE + 2 * STEP])
        again = store.fetch_futures_klines('AAAUSDT', start_ms=BASE + STEP,
                    end_ms=BASE + 2 * STEP + 4000, server_ms=self.market.server_ms)
        self.assertEqual([bar['open_time'] for bar in again], [BASE + STEP, BASE + 2 * STEP])
        self.assertEqual(len(self.market.calls), 1)
        tail = store.fetch_futures_klines('AAAUSDT', start_ms=BASE + 3 * STEP,
                    end_ms=BASE + 10 * STEP, server_ms=self.market.server_ms)
        self.assertEqual([bar['open_time'] for bar in tail], [BASE + 3 * STEP])
        self.assertEqual(self.market.calls[-1], ('AAAUSDT', BASE + 3 * STEP, BASE + 4 * STEP - 1))

    def test_failed_funding_keeps_labels_pending_instead_of_assuming_zero_cost(self):
        self.signal()
        self.funding.side_effect = RuntimeError('funding response unavailable')
        result = self.run_outcomes()
        self.assertFalse(result['coverage_complete'])
        self.assertEqual(result['outcomes_inserted'], 0)
        self.assertEqual(self.rows(), [])

    def test_range_bound_preserves_separate_old_ranges_for_next_run(self):
        self.signal(run='old')
        later = BASE + 10 * 24 * 60 * 60_000
        self.signal(run='later', entry=later + 5000)
        self.market.server_ms = later + 10 * STEP
        first = self.run_outcomes(max_ranges=1)
        self.assertEqual(first['progress']['ranges_attempted'], 1)
        self.assertEqual(first['outcomes_inserted'], 2)
        self.assertEqual(first['pending_mature_jobs'], 2)
        self.market.calls.clear()
        second = self.run_outcomes(max_ranges=1)
        self.assertTrue(second['coverage_complete'])
        self.assertEqual(self.market.calls[-1], ('AAAUSDT', later, later + 4 * STEP - 1))

    def test_server_time_failure_reports_retryable_coverage(self):
        self.signal()
        with patch.object(store, 'fetch_json', side_effect=RuntimeError('no clock response')):
            result = self.run_outcomes()
        self.assertFalse(result['coverage_complete'])
        self.assertEqual(result['pending_mature_jobs'], 2)
        self.assertIn('server_time', result['errors'])
        self.assertIsNotNone(result['deferred_next_retry_ms'])
        self.funding.assert_not_called()

    def test_shared_5m_cache_retains_successful_pages_on_budget_interruption(self):
        self.market.server_ms = BASE + 600 * STEP
        attempts = 0
        def interrupt_second(url, *, validator=None):
            nonlocal attempts
            attempts += 1
            if attempts == 2:
                raise BinanceBudgetError('fapi.binance.com', 'weight', 1, 0)
            return self.market(url, validator=validator)
        with patch.object(store, 'fetch_json', side_effect=interrupt_second):
            with self.assertRaises(BinanceBudgetError):
                store.fetch_futures_klines('AAAUSDT', start_ms=BASE,
                    end_ms=self.market.server_ms - 1, server_ms=self.market.server_ms)
        self.market.calls.clear()
        result = store.fetch_futures_klines('AAAUSDT', start_ms=BASE,
            end_ms=self.market.server_ms - 1, server_ms=self.market.server_ms)
        self.assertEqual(len(result), 600)
        self.assertEqual(self.market.calls, [('AAAUSDT', BASE + 499 * STEP, BASE + 600 * STEP - 1)])


if __name__ == '__main__':
    unittest.main()
