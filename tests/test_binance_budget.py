"""Offline cross-process admission, priority, and recovery invariants."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import binance_rate_limit as limits


FUTURES = 'https://fapi.binance.com/fapi/v1/time'
SPOT = 'https://api.binance.com/api/v3/time'


class FakeClock:
    def __init__(self, now=1000):
        self.now = now
        self.elapsed = 0.0
        self.sleeps = []

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds
        self.elapsed += seconds


class BinanceBudgetTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.state = Path(folder.name) / 'cooldown.json'
        self.clock = FakeClock()
        self.environment = patch.dict(os.environ, {limits.STATE_ENV: str(self.state),
                                                    'BINANCE_REQUEST_PRIORITY': 'critical'})
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def request(self, url=FUTURES, **kwargs):
        defaults = dict(state_path=self.state, clock=lambda: self.clock.now,
                        monotonic=lambda: self.clock.elapsed, sleeper=self.clock.sleep, max_wait=0)
        defaults.update(kwargs)
        return limits.public_request(url, **defaults)

    def snapshot(self):
        return limits.budget_snapshot(state_path=self.state, clock=lambda: self.clock.now)

    def test_usdm_private_costs_match_official_ip_weights(self):
        # Official USD-M Account/Trade request-weight tables checked 2026-10-29.
        # order/algoOrder use max(GET, POST, DELETE) since this API is URL-only.
        documented = {
            '/fapi/v3/account': 5, '/fapi/v1/accountConfig': 5,
            '/fapi/v3/positionRisk': 5, '/fapi/v1/positionSide/dual': 30,
            '/fapi/v1/openOrders': 40, '/fapi/v1/openAlgoOrders': 40,
            '/fapi/v1/symbolConfig': 5, '/fapi/v1/leverageBracket': 1,
            '/fapi/v1/userTrades': 5, '/fapi/v1/income': 30,
            '/fapi/v1/leverage': 1, '/fapi/v1/marginType': 1,
            '/fapi/v1/order': 1, '/fapi/v1/algoOrder': 1,
        }
        for path, weight in documented.items():
            with self.subTest(path=path):
                self.assertEqual(limits.request_cost('https://fapi.binance.com' + path),
                                 (weight, '', path))
        for path in ('/fapi/v1/openOrders', '/fapi/v1/openAlgoOrders'):
            self.assertEqual(limits.request_cost('https://fapi.binance.com' + path + '?symbol=BTCUSDT')[0], 1)
            self.assertEqual(limits.request_cost('https://fapi.binance.com' + path + '?symbol=')[0], 40)

    def test_private_cost_catalog_preserves_public_and_unknown_conservatism(self):
        checks = (
            ('https://fapi.binance.com/fapi/v1/depth?limit=1000', 20, ''),
            ('https://fapi.binance.com/fapi/v1/klines?limit=1500', 10, ''),
            ('https://fapi.binance.com/fapi/v1/ticker/24hr', 40, ''),
            ('https://fapi.binance.com/fapi/v1/premiumIndex', 10, ''),
            ('https://fapi.binance.com/fapi/v1/fundingRate', 1, 'funding'),
            ('https://api.binance.com/api/v3/ticker/24hr', 80, ''),
            ('https://fapi.binance.com/fapi/v99/unknown', 50, ''),
        )
        for url, weight, family in checks:
            self.assertEqual(limits.request_cost(url)[:2], (weight, family))

    def test_normal_and_research_leave_critical_reserved_capacity(self):
        policy = limits.BudgetPolicy(futures_weight=10)
        for _ in range(5):
            with self.request(priority='research', policy=policy):
                pass
        with self.assertRaises(limits.BinanceBudgetError) as blocked:
            with self.request(priority='research', policy=policy):
                self.fail('research exceeded its share')
        self.assertEqual(blocked.exception.reason, 'weight_1m')
        for _ in range(3):
            with self.request(priority='normal', policy=policy):
                pass
        with self.assertRaises(limits.BinanceBudgetError):
            with self.request(priority='normal', policy=policy):
                self.fail('normal exhausted critical reserve')
        for _ in range(2):
            with self.request(priority='critical', policy=policy):
                pass
        with self.assertRaises(limits.BinanceBudgetError):
            with self.request(policy=policy):
                self.fail('global budget exceeded')
        self.assertEqual(self.snapshot()['fapi.binance.com']['weight_1m'], 10)

    def test_raw_limit_and_rolling_window_expiry(self):
        policy = limits.BudgetPolicy(raw_requests=1)
        with self.request(policy=policy):
            pass
        with self.assertRaises(limits.BinanceBudgetError) as blocked:
            with self.request(policy=policy, max_wait=2):
                self.fail('window has not expired')
        self.assertEqual(blocked.exception.reason, 'raw_1m')
        self.assertEqual(blocked.exception.retry_at, 1060)
        self.assertEqual(self.clock.elapsed, 2)
        self.clock.now = 1059
        with self.request(policy=policy, max_wait=2):
            self.assertEqual(self.clock.now, 1060)
        self.assertEqual(self.snapshot()['fapi.binance.com']['raw_1m'], 1)

    def test_shared_funding_and_statistics_families(self):
        policy = limits.BudgetPolicy(funding_requests=2, statistics_requests=2)
        for path in ('/fapi/v1/fundingRate', '/fapi/v1/fundingInfo'):
            with self.request('https://fapi.binance.com' + path, policy=policy):
                pass
        with self.assertRaises(limits.BinanceBudgetError) as blocked:
            with self.request('https://fapi.binance.com/fapi/v1/fundingInfo', policy=policy):
                self.fail('fundingInfo bypassed shared funding budget')
        self.assertEqual((blocked.exception.reason, blocked.exception.retry_at), ('funding_5m', 1300))
        for path in ('openInterestHist', 'basis'):
            with self.request('https://fapi.binance.com/futures/data/' + path, policy=policy):
                pass
        with self.assertRaises(limits.BinanceBudgetError) as blocked:
            with self.request('https://fapi.binance.com/futures/data/topLongShortAccountRatio', policy=policy):
                self.fail('statistics bypassed family budget')
        self.assertEqual(blocked.exception.reason, 'statistics_5m')
        with self.request(SPOT, policy=policy):
            pass
        self.clock.now = 1300
        with self.request('https://fapi.binance.com/fapi/v1/fundingInfo', policy=policy):
            pass

    def test_cooldown_blocks_before_admission_and_snapshot_keeps_expired_deadlines(self):
        with self.assertRaises(limits.BinanceRateLimitError):
            limits.record_rate_limit(FUTURES, 429, {'Retry-After': '60'},
                                     state_path=self.state, clock=lambda: 1000)
        with self.assertRaises(limits.BinanceRateLimitError):
            with self.request():
                self.fail('cooldown admitted request')
        self.assertFalse(limits._budget_path(self.state).exists())
        self.clock.now = 1060
        with self.request():
            pass
        self.assertEqual(limits.cooldown_snapshot(state_path=self.state)['fapi.binance.com']['retry_at'], 1060)

    def test_cooldown_is_rechecked_while_waiting(self):
        policy = limits.BudgetPolicy(raw_requests=1)
        with self.request(policy=policy):
            pass
        def enter_cooldown(seconds):
            self.clock.sleep(seconds)
            with self.assertRaises(limits.BinanceRateLimitError):
                limits.record_rate_limit(FUTURES, 418, {'Retry-After': '90'},
                                         state_path=self.state, clock=lambda: self.clock.now)
        with self.assertRaises(limits.BinanceRateLimitError):
            with self.request(policy=policy, max_wait=2, sleeper=enter_cooldown):
                self.fail('wait ignored newly recorded cooldown')
        self.assertEqual(self.snapshot()['fapi.binance.com']['raw_1m'], 1)

    def test_concurrency_released_on_network_exception_but_weight_not_refunded(self):
        with self.assertRaisesRegex(RuntimeError, 'simulated'):
            with self.request():
                self.assertEqual(self.snapshot()['fapi.binance.com']['inflight'], 1)
                raise RuntimeError('simulated network failure')
        self.assertEqual(self.snapshot()['fapi.binance.com']['inflight'], 0)
        self.assertEqual(self.snapshot()['fapi.binance.com']['raw_1m'], 1)

    def test_curl_budget_denial_never_invokes_runner(self):
        def reply(command, **kwargs):
            Path(command[command.index('--dump-header') + 1]).write_text('HTTP/2 200\r\n\r\n')
            return subprocess.CompletedProcess(command, 0, '[]', '')
        with patch.dict(os.environ, {'BINANCE_RAW_REQUESTS_PER_MINUTE': '1',
                                     'BINANCE_BUDGET_MAX_WAIT_SECONDS': '0'}):
            with patch.object(limits.subprocess, 'run', side_effect=reply) as runner:
                command = ['curl', '--fail', '--max-time', '20', FUTURES]
                limits.run_public_curl(command, FUTURES, state_path=self.state, clock=lambda: self.clock.now)
                with self.assertRaises(limits.BinanceBudgetError):
                    limits.run_public_curl(command, FUTURES, state_path=self.state, clock=lambda: self.clock.now)
                self.assertEqual(runner.call_count, 1)
                self.assertEqual(command, ['curl', '--fail', '--max-time', '20', FUTURES])

    def test_research_cannot_consume_normal_or_critical_concurrency_reserve(self):
        with self.request(priority='research'):
            with self.assertRaises(limits.BinanceBudgetError):
                with self.request(priority='research'):
                    self.fail('research exceeded one concurrent request')
            with self.request(priority='normal'):
                with self.request(priority='normal'):
                    with self.assertRaises(limits.BinanceBudgetError):
                        with self.request(priority='normal'):
                            self.fail('normal used critical concurrency reserve')
                    with self.request(priority='critical'):
                        self.assertEqual(self.snapshot()['fapi.binance.com']['inflight'], 4)

    def test_multiple_processes_cannot_overrun_atomic_raw_cap(self):
        code = '''import sys
from binance_rate_limit import public_request, BudgetPolicy, BinanceBudgetError
try:
    with public_request(sys.argv[2], state_path=sys.argv[1], clock=lambda:1000,
                        priority='critical', max_wait=0, policy=BudgetPolicy(raw_requests=4, concurrent=8)):
        print('admitted')
except BinanceBudgetError:
    print('blocked')
'''
        def invoke(_):
            return subprocess.run([sys.executable, '-c', code, str(self.state), FUTURES],
                                  cwd=Path(limits.__file__).parent, capture_output=True, text=True, timeout=10)
        with ThreadPoolExecutor(max_workers=10) as pool:
            results = list(pool.map(invoke, range(10)))
        self.assertTrue(all(result.returncode == 0 for result in results), [r.stderr for r in results])
        self.assertEqual(sum(r.stdout.strip() == 'admitted' for r in results), 4)
        self.assertEqual(self.snapshot()['fapi.binance.com']['raw_1m'], 4)
        self.assertEqual(self.snapshot()['fapi.binance.com']['inflight'], 0)

    def test_cross_process_concurrency_and_dead_process_lease_recovery(self):
        code = '''import sys
from binance_rate_limit import public_request, BudgetPolicy
with public_request(sys.argv[2], state_path=sys.argv[1], clock=lambda:1000,
                    priority='critical', max_wait=0, policy=BudgetPolicy(concurrent=2)):
    print('holding', flush=True)
    sys.stdin.read(1)
'''
        children = []
        try:
            for _ in range(2):
                child = subprocess.Popen([sys.executable, '-c', code, str(self.state), FUTURES],
                                         cwd=Path(limits.__file__).parent, stdin=subprocess.PIPE,
                                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                children.append(child)
                self.assertEqual(child.stdout.readline().strip(), 'holding')
            with self.assertRaises(limits.BinanceBudgetError) as blocked:
                with self.request(policy=limits.BudgetPolicy(concurrent=2)):
                    self.fail('cross-process concurrency exceeded')
            self.assertEqual(blocked.exception.reason, 'concurrency')
            children[0].kill()
            children[0].wait(timeout=5)
            with self.request(policy=limits.BudgetPolicy(concurrent=2)):
                self.assertEqual(self.snapshot()['fapi.binance.com']['inflight'], 2)
            children[1].communicate('x', timeout=5)
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill()
                child.communicate(timeout=5)
        self.assertEqual(self.snapshot()['fapi.binance.com']['inflight'], 0)

    def test_expired_lease_recovery(self):
        with self.request(policy=limits.BudgetPolicy(concurrent=1, lease_seconds=2)):
            self.clock.now += 2
            with self.request(policy=limits.BudgetPolicy(concurrent=1, lease_seconds=2)):
                self.assertEqual(self.snapshot()['fapi.binance.com']['inflight'], 1)

    def test_server_headers_are_stricter_only_and_ticker_headers_ignored(self):
        policy = limits.BudgetPolicy(futures_weight=10)
        limits.record_response_usage('https://fapi.binance.com/fapi/v1/ticker/24hr',
                                     {'X-MBX-USED-WEIGHT-1M': '99999'}, state_path=self.state,
                                     clock=lambda: self.clock.now)
        with self.request(policy=policy):
            pass
        limits.record_response_usage(FUTURES, {'X-MBX-USED-WEIGHT-1M': '10'},
                                     state_path=self.state, clock=lambda: self.clock.now)
        limits.record_response_usage(FUTURES, {'X-MBX-USED-WEIGHT-1M': '0'},
                                     state_path=self.state, clock=lambda: self.clock.now)
        with self.assertRaises(limits.BinanceBudgetError) as blocked:
            with self.request(policy=policy):
                self.fail('header budget reduced or ignored')
        self.assertEqual(blocked.exception.retry_at, 1020)
        self.clock.now = 1020
        with self.request(policy=policy):
            pass
        self.assertEqual(self.snapshot()['fapi.binance.com']['weight_1m'], 2)

    def test_costs_respect_kline_depth_boundaries_and_unknown_fallback(self):
        for limit, expected in ((99, 1), (100, 2), (499, 2), (500, 5), (1000, 5), (1500, 10)):
            self.assertEqual(limits.request_cost('https://fapi.binance.com/fapi/v1/klines?limit=' + str(limit))[0], expected)
        self.assertEqual(limits.request_cost('https://fapi.binance.com/unknown?symbol=BTCUSDT')[0], 50)
        self.assertEqual(limits.request_cost('https://api.binance.com/api/v3/depth?limit=5000')[0], 250)

    def test_bounded_diagnostics_do_not_store_query_or_unsanitized_caller(self):
        with self.request(FUTURES + '?secret=do-not-record', caller='hello world/worker'):
            pass
        text = limits._budget_path(self.state).read_text()
        self.assertNotIn('secret', text)
        self.assertNotIn('do-not-record', text)
        self.assertIn('hello_world_worker', text)
        self.clock.now += 301
        with self.request():
            pass
        self.assertEqual(len(json.loads(limits._budget_path(self.state).read_text())['hosts']['fapi.binance.com']['events']), 1)

    def test_corruption_and_invalid_config_fail_closed(self):
        budget = limits._budget_path(self.state)
        for bad in ('{broken', '{"version":1,"hosts":[]}',
                    '{"version":1,"hosts":{"fapi.binance.com":{"events":[]}}}'):
            budget.write_text(bad)
            with self.assertRaises(limits.RateLimitStateError):
                with self.request():
                    self.fail('corrupt budget granted admission')
        budget.unlink()
        with patch.dict(os.environ, {'BINANCE_MAX_CONCURRENT_REQUESTS': '0'}):
            with self.assertRaises(limits.RateLimitStateError):
                with self.request():
                    self.fail('invalid settings disabled governor')

    def test_non_binance_request_does_not_create_state(self):
        with self.request('https://api.binance.com.example.org/time'):
            pass
        self.assertFalse(limits._budget_path(self.state).exists())

    def test_wait_environment_can_allow_full_minute_recovery(self):
        policy = limits.BudgetPolicy(raw_requests=1)
        with self.request(policy=policy):
            pass
        with patch.dict(os.environ, {'BINANCE_BUDGET_MAX_WAIT_SECONDS': '75'}):
            with self.request(policy=policy, max_wait=None):
                self.assertEqual(self.clock.now, 1060)
        for value in ('nan', 'inf', '-1', '301', 'invalid'):
            with self.subTest(value=value), patch.dict(os.environ, {'BINANCE_BUDGET_MAX_WAIT_SECONDS': value}):
                with self.assertRaises(limits.RateLimitStateError):
                    with self.request(max_wait=None):
                        self.fail('invalid wait settings accepted')


if __name__ == '__main__':
    unittest.main()
