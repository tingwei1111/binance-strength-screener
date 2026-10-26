"""Offline market-data recovery checks; only temporary paths are written."""
import json
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import monitor_recovery as recovery
import pending_execution as watcher
from binance_rate_limit import BinanceRateLimitError
from tests import test_execution_watcher as fixtures


class MonitorDataRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.state = self.root / 'pending_execution.json'
        self.output = self.root / 'execution_ready.json'
        self.fixture = fixtures.ExecutionWatcherTests()
        self.now = self.fixture.observed

    def write_candidates(self, rows):
        self.state.write_text(json.dumps({'candidates': rows}))

    def good_fetch(self, url):
        if '/klines?' in url:
            return self.fixture.candles()
        return dict(self.fixture.depth(), T=int(self.now.timestamp() * 1000))

    def observe(self, fetcher):
        return watcher.watch_pending(self.state, self.output, observed_at=self.now, fetcher=fetcher)

    def test_outage_remains_fail_closed_and_retryable_in_same_slot(self):
        self.write_candidates([self.fixture.candidate()])
        callback = Mock(side_effect=lambda: self.observe(Mock(side_effect=RuntimeError('temporary outage')))['monitoring'])
        epoch = self.now.timestamp()
        self.assertEqual(recovery.run_latest(self.root, 'test', 900, callback, clock=lambda: epoch), 'retry_pending')
        snapshot = json.loads(self.state.read_text())
        self.assertEqual(snapshot['monitoring']['status'], 'unavailable')
        self.assertEqual(snapshot['monitoring']['failed_count'], 1)
        self.assertFalse(snapshot['candidates'][0]['execution_ready'])
        self.assertEqual(snapshot['candidates'][0]['entry_status'], 'waiting_data')
        health = json.loads((self.root / 'test_health.json').read_text())
        self.assertNotIn('last_success_slot', health)
        self.assertFalse((self.root / 'test_coverage.jsonl').exists())
        self.assertEqual(recovery.run_latest(self.root, 'test', 900, callback, clock=lambda: epoch + 30), 'cooldown')
        self.assertEqual(recovery.run_latest(self.root, 'test', 900, callback, clock=lambda: epoch + 90), 'retry_pending')
        self.assertEqual(callback.call_count, 2)

    def test_partial_coverage_counts_and_successful_retry(self):
        self.write_candidates([self.fixture.candidate(), self.fixture.candidate(symbol='BBBUSDT')])
        def partial(url):
            if 'BBBUSDT' in url:
                raise RuntimeError('temporary outage')
            return self.good_fetch(url)
        result = self.observe(partial)
        self.assertEqual(result['monitoring'], {'status': 'partial', 'attempted_count': 2,
                         'succeeded_count': 1, 'failed_count': 1, 'retry_at': None,
                         'error_types': ['RuntimeError']})
        epoch = self.now.timestamp()
        recovery.run_latest(self.root, 'test', 900, lambda: result['monitoring'], clock=lambda: epoch)
        retry = self.observe(self.good_fetch)
        self.assertEqual(retry['monitoring']['status'], 'complete')
        self.assertEqual(recovery.run_latest(self.root, 'test', 900, lambda: retry['monitoring'], clock=lambda: epoch + 90), 'success')
        self.assertEqual(recovery.run_latest(self.root, 'test', 900, Mock(), clock=lambda: epoch + 100), 'current')

    def test_exchange_deadline_survives_restart_and_force(self):
        self.write_candidates([self.fixture.candidate()])
        epoch = self.now.timestamp()
        error = BinanceRateLimitError('fapi.binance.com', 429, epoch + 500, epoch)
        result = self.observe(Mock(side_effect=error))
        self.assertEqual(result['monitoring']['retry_at'], epoch + 500)
        recovery.run_latest(self.root, 'test', 900, lambda: result['monitoring'], clock=lambda: epoch)
        callback = Mock(return_value={'status': 'complete'})
        self.assertEqual(recovery.run_latest(self.root, 'test', 900, callback, force=True, clock=lambda: epoch + 120), 'cooldown')
        callback.assert_not_called()
        self.assertEqual(recovery.run_latest(self.root, 'test', 900, callback, clock=lambda: epoch + 500), 'success')

    def test_no_active_candidates_is_successful_idle_without_network(self):
        for exists in (False, True):
            with self.subTest(state_exists=exists):
                if exists:
                    self.write_candidates([self.fixture.candidate(expires_utc=(self.now-timedelta(seconds=1)).isoformat())])
                fetch = Mock(side_effect=AssertionError('network forbidden'))
                result = self.observe(fetch)
                self.assertEqual(result['monitoring']['status'], 'idle')
                self.assertEqual(result['monitoring']['attempted_count'], 0)
                fetch.assert_not_called()

    def test_forced_incomplete_check_after_success_reopens_recovery(self):
        epoch = self.now.timestamp()
        recovery.run_latest(self.root, 'test', 900, Mock(), clock=lambda: epoch)
        incomplete = Mock(return_value={'status': 'unavailable', 'failed_count': 1})
        self.assertEqual(recovery.run_latest(self.root, 'test', 900, incomplete, force=True, clock=lambda: epoch + 10), 'retry_pending')
        self.assertEqual(recovery.run_latest(self.root, 'test', 900, Mock(), clock=lambda: epoch + 80), 'success')

    def test_cli_persists_invocation_receipt_and_returns_incomplete_code(self):
        self.write_candidates([self.fixture.candidate()])
        result = self.observe(Mock(side_effect=RuntimeError('temporary outage')))
        args = SimpleNamespace(state=self.state, output=self.output, commit=self.root/'commit.json',
                               lock=self.root/'watch.lock', monitor_execution_id='invocation-test',
                               monitor_result=self.root/'receipt.json')
        with patch.object(watcher, 'parse_args', return_value=args), \
             patch.object(watcher, 'watch_pending', return_value=result), \
             patch('entry_research.record_observations'), patch('entry_research.build_report'), \
             patch('entry_timing.notify_changes'), patch('builtins.print'):
            self.assertEqual(watcher.main(), 3)
        receipt = json.loads(args.monitor_result.read_text())
        self.assertEqual(receipt['invocation_id'], 'invocation-test')
        self.assertEqual(receipt['monitoring']['status'], 'unavailable')
        self.assertIn('started_utc', receipt)
        self.assertIn('completed_utc', receipt)


if __name__ == '__main__':
    unittest.main()
