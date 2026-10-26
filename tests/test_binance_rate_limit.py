"""Offline checks for shared public-API cooldown and existing client behavior."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from email.utils import format_datetime
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import binance_rate_limit as limits
import build_binance_universe as universe
import derivatives_enrichment as derivatives
import early_warning as early
import market_snapshot as snapshot
import rank_binance_strength as ranking


SPOT = 'https://api.binance.com/api/v3/time'
FUTURES = 'https://fapi.binance.com/fapi/v1/time'


class BinanceRateLimitTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.state = Path(self.folder.name) / 'cooldown.json'
        environment = patch.dict(os.environ, {limits.STATE_ENV: str(self.state)})
        environment.start()
        self.addCleanup(environment.stop)

    @staticmethod
    def curl_reply(*, headers='HTTP/2 200\r\n\r\n', body='[]', code=0):
        def run(command, **kwargs):
            assert '--insecure' not in command and '-k' not in command
            assert '--fail' in command
            Path(command[command.index('--dump-header') + 1]).write_text(headers)
            return subprocess.CompletedProcess(command, code, body, '' if code == 0 else 'HTTP failure')
        return run

    def test_final_headers_ignore_connect_and_redirect_status(self):
        raw = ('HTTP/1.1 200 Connection established\r\n\r\n'
               'HTTP/1.1 302 Found\r\nRetry-After: 9999\r\n\r\n'
               'HTTP/2 429\r\nrEtRy-AfTeR: 120\r\nContent-Type: application/json\r\n\r\n')
        self.assertEqual(limits.parse_curl_headers(raw),
                         (429, {'retry-after': '120', 'content-type': 'application/json'}))
        self.assertEqual(limits.parse_curl_headers('not HTTP\nno header'), (None, {}))

    def test_retry_after_seconds_dates_and_malformed_defaults(self):
        now = datetime(2026, 9, 22, tzinfo=timezone.utc).timestamp()
        future = format_datetime(datetime.fromtimestamp(now + 180, timezone.utc), usegmt=True)
        self.assertEqual(limits.retry_after_seconds('12', status=429, now=now), 12)
        self.assertEqual(limits.retry_after_seconds(future, status=429, now=now), 180)
        self.assertEqual(limits.retry_after_seconds('0', status=429, now=now), 1)
        for value in (None, '', 'not-a-date', '-1', 'NaN', 'Infinity'):
            with self.subTest(value=value):
                self.assertEqual(limits.retry_after_seconds(value, status=429, now=now), 60)
                self.assertEqual(limits.retry_after_seconds(value, status=418, now=now), 3600)

    def test_shared_path_expiry_and_host_scope(self):
        with self.assertRaises(limits.BinanceRateLimitError) as result:
            limits.record_rate_limit(SPOT, 429, {'Retry-After': '120'}, state_path=self.state, clock=lambda: 1000)
        self.assertEqual(result.exception.retry_at, 1120)
        # A separate invocation discovers state through the environment.
        with self.assertRaises(limits.BinanceRateLimitError) as blocked:
            limits.check_cooldown(SPOT, clock=lambda: 1100)
        self.assertEqual(blocked.exception.retry_after, 20)
        limits.check_cooldown(SPOT, clock=lambda: 1120)
        limits.check_cooldown(FUTURES, clock=lambda: 1000)
        limits.check_cooldown('https://api.binance.com.example.org/time', clock=lambda: 1000)

    def test_new_shorter_deadline_never_clears_existing_ban(self):
        with self.assertRaises(limits.BinanceRateLimitError):
            limits.record_rate_limit(SPOT, 418, {'Retry-After': '3600'}, clock=lambda: 1000)
        with self.assertRaises(limits.BinanceRateLimitError) as result:
            limits.record_rate_limit(SPOT, 429, {'Retry-After': '60'}, clock=lambda: 1010)
        self.assertEqual((result.exception.status, result.exception.retry_at), (418, 4600))

    def test_multiple_processes_preserve_hosts_and_maximum_deadline(self):
        code = '''import sys
from pathlib import Path
from binance_rate_limit import record_rate_limit, BinanceRateLimitError
try:
    record_rate_limit(sys.argv[2], 429, {'Retry-After':sys.argv[3]}, state_path=Path(sys.argv[1]), clock=lambda:1000)
except BinanceRateLimitError:
    pass
'''
        def invoke(parameters):
            url, delay = parameters
            return subprocess.run([sys.executable, '-c', code, str(self.state), url, str(delay)],
                                  cwd=Path(limits.__file__).parent, capture_output=True, text=True, timeout=10)
        with ThreadPoolExecutor(max_workers=3) as pool:
            responses = list(pool.map(invoke, [(SPOT, 200), (FUTURES, 300), (SPOT, 100)]))
        self.assertTrue(all(item.returncode == 0 for item in responses), [item.stderr for item in responses])
        hosts = json.loads(self.state.read_text())['hosts']
        self.assertEqual(hosts['api.binance.com']['retry_at'], 1200)
        self.assertEqual(hosts['fapi.binance.com']['retry_at'], 1300)

    def test_each_curl_client_stops_on_first_429_and_other_clients_observe_it(self):
        clients = [universe, ranking, derivatives, snapshot]
        for client in clients:
            with self.subTest(client=client.__name__):
                self.state.unlink(missing_ok=True)
                reply = self.curl_reply(headers='HTTP/2 429\r\nRetry-After: 120\r\n\r\n', code=22)
                with patch.object(client.subprocess, 'run', side_effect=reply) as run, patch.object(client.time, 'sleep') as sleep:
                    with self.assertRaises(limits.BinanceRateLimitError):
                        client.fetch_json(SPOT, attempts=4)
                    self.assertEqual(run.call_count, 1)
                    sleep.assert_not_called()
                    for other in clients:
                        with self.assertRaises(limits.BinanceRateLimitError):
                            other.fetch_json(SPOT)
                    self.assertEqual(run.call_count, 1)

    def test_418_without_retry_header_uses_ban_default_and_cleans_temp_headers(self):
        paths = []
        reply = self.curl_reply(headers='HTTP/1.1 418 Banned\r\nRetry-After: malformed\r\n\r\n', code=22)
        def run(command, **kwargs):
            paths.append(Path(command[command.index('--dump-header') + 1]))
            return reply(command, **kwargs)
        with self.assertRaises(limits.BinanceRateLimitError) as result:
            limits.run_public_curl(['curl', '--fail', SPOT], SPOT, runner=run, clock=lambda: 1000)
        self.assertEqual(result.exception.retry_after, 3600)
        self.assertTrue(paths and all(not path.exists() for path in paths))

    def test_derivative_validator_and_bounded_normal_retries_are_preserved(self):
        replies = [self.curl_reply(body='{"code":-1}'), self.curl_reply(body='[{"symbol":"BTCUSDT"}]')]
        def run(command, **kwargs):
            return replies.pop(0)(command, **kwargs)
        with patch.object(derivatives.subprocess, 'run', side_effect=run) as runner, patch.object(derivatives.time, 'sleep') as sleep:
            result = derivatives.fetch_json(FUTURES, attempts=2,
                         validator=lambda payload: derivatives.require_object_rows(payload, endpoint='test'))
        self.assertEqual(result, [{'symbol': 'BTCUSDT'}])
        self.assertEqual(runner.call_count, 2)
        self.assertEqual(sleep.call_count, 1)
        with patch.object(snapshot.subprocess, 'run', side_effect=self.curl_reply(headers='HTTP/2 503\r\n\r\n', code=22)) as runner, patch.object(snapshot.time, 'sleep') as sleep:
            with self.assertRaisesRegex(RuntimeError, 'after 2 attempts'):
                snapshot.fetch_json(SPOT, attempts=2)
        self.assertEqual(runner.call_count, 2)
        self.assertEqual(sleep.call_count, 1)
        self.assertFalse(self.state.exists())

    def test_early_warning_writes_same_cooldown_as_curl(self):
        error = HTTPError(FUTURES, 429, 'limited', {'Retry-After': '180'}, None)
        with patch.object(early, 'urlopen', side_effect=error) as request:
            with self.assertRaises(early.MarketUnavailable) as result:
                early.fetch_public(FUTURES)
        self.assertEqual(request.call_count, 1)
        self.assertIn('HTTP_429', str(result.exception))
        self.assertGreater(result.exception.retry_after, 179)
        with patch.object(snapshot.subprocess, 'run') as run:
            with self.assertRaises(limits.BinanceRateLimitError):
                snapshot.fetch_json(FUTURES)
        run.assert_not_called()

    def test_early_warning_honors_existing_cooldown_and_preserves_tls_validation(self):
        with self.assertRaises(limits.BinanceRateLimitError):
            limits.record_rate_limit(SPOT, 418, {})
        with patch.object(early, 'urlopen') as request:
            with self.assertRaises(early.MarketUnavailable) as result:
                early.fetch_public(SPOT)
        request.assert_not_called()
        self.assertIn('HTTP_418', str(result.exception))
        with patch.object(early, 'urlopen', return_value=io.StringIO('[]')) as request, patch.object(early.time, 'sleep'):
            self.assertEqual(early.fetch_public(FUTURES), [])
        self.assertIs(request.call_args.kwargs['context'], early.TLS_CONTEXT)
        with patch.object(early, 'urlopen', return_value=io.StringIO('{}')), patch.object(early.time, 'sleep'):
            with self.assertRaisesRegex(early.MarketUnavailable, 'INVALID_MARKET_RESPONSE'):
                early.fetch_public(FUTURES)

    def test_corrupted_state_does_not_silently_send_another_request(self):
        self.state.write_text('{broken')
        with patch.object(snapshot.subprocess, 'run') as run:
            with self.assertRaises(limits.RateLimitStateError):
                snapshot.fetch_json(SPOT)
        run.assert_not_called()
        with patch.object(early, 'urlopen') as request:
            with self.assertRaisesRegex(early.MarketUnavailable, 'BINANCE_COOLDOWN_STATE_UNAVAILABLE'):
                early.fetch_public(SPOT)
        request.assert_not_called()


if __name__ == '__main__':
    unittest.main()
