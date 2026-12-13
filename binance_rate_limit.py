"""Cross-process Binance API cooldown, request budgets, and concurrency leases.

Only api.binance.com and fapi.binance.com participate. The default state is
project-local but independent of the caller's working directory. All local
processes using that state path respect the same per-host retry deadline.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime
import fcntl
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Mapping
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4


HOSTS = frozenset({'api.binance.com', 'fapi.binance.com'})
STATE_ENV = 'BINANCE_RATE_LIMIT_STATE'
DEFAULT_STATE_PATH = Path(__file__).resolve().parent / 'data' / 'binance_api_cooldown.json'


class BinanceRateLimitError(RuntimeError):
    def __init__(self, host: str, status: int, retry_at: float, now: float):
        self.host = host
        self.status = status
        self.retry_at = retry_at
        self.retry_after = max(0.0, retry_at - now)
        super().__init__(f'BINANCE_COOLDOWN_HTTP_{status} host={host} '
                         f'retry_after={self.retry_after:.3f}s retry_at={retry_at:.3f}')


class RateLimitStateError(RuntimeError):
    """An unreadable shared gate must not silently permit more requests."""


class BinanceBudgetError(RuntimeError):
    """Local capacity is temporarily unavailable; defer rather than retry-loop."""
    def __init__(self, host: str, reason: str, retry_at: float, now: float):
        self.host, self.reason, self.retry_at = host, reason, retry_at
        self.retry_after = max(0.0, retry_at - now)
        super().__init__(f'BINANCE_BUDGET_WAIT host={host} reason={reason} '
                         f'retry_after={self.retry_after:.3f}s retry_at={retry_at:.3f}')


@dataclass(frozen=True)
class BudgetPolicy:
    # Headroom below exchange limits also covers clients outside this project.
    futures_weight: int = 1200
    spot_weight: int = 3000
    raw_requests: int = 240
    funding_requests: int = 400
    statistics_requests: int = 800
    concurrent: int = 4
    lease_seconds: float = 120.0

    def __post_init__(self):
        for name, upper in (('futures_weight', 2400), ('spot_weight', 6000),
                            ('raw_requests', 1200), ('funding_requests', 500),
                            ('statistics_requests', 1000), ('concurrent', 8)):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= upper:
                raise ValueError(f'invalid Binance budget {name}')
        if not math.isfinite(self.lease_seconds) or not 1 <= self.lease_seconds <= 600:
            raise ValueError('invalid Binance lease duration')


def _policy_from_environment() -> BudgetPolicy:
    defaults = BudgetPolicy()
    fields = {'futures_weight': 'BINANCE_FUTURES_WEIGHT_PER_MINUTE',
              'spot_weight': 'BINANCE_SPOT_WEIGHT_PER_MINUTE',
              'raw_requests': 'BINANCE_RAW_REQUESTS_PER_MINUTE',
              'funding_requests': 'BINANCE_FUNDING_REQUESTS_PER_5MIN',
              'statistics_requests': 'BINANCE_STATISTICS_REQUESTS_PER_5MIN',
              'concurrent': 'BINANCE_MAX_CONCURRENT_REQUESTS'}
    try:
        return BudgetPolicy(**{field: int(os.environ.get(key, getattr(defaults, field)))
                               for field, key in fields.items()})
    except (TypeError, ValueError) as exc:
        raise RateLimitStateError('BINANCE_BUDGET_CONFIGURATION_INVALID') from exc


def retry_after_seconds(value: Any, *, status: int, now: float) -> float:
    """Accept seconds or HTTP-date; malformed/missing headers use a safe delay."""
    fallback = 3600.0 if status == 418 else 60.0
    if value is None:
        return fallback
    try:
        delay = float(value)
        if math.isfinite(delay) and delay >= 0:
            return max(1.0, delay)
    except (ValueError, TypeError, OverflowError):
        pass
    try:
        stamp = parsedate_to_datetime(str(value))
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return max(1.0, stamp.timestamp() - now)
    except (ValueError, TypeError, OverflowError):
        return fallback


def _host(url: str) -> str | None:
    host = urlsplit(url).hostname
    return host if host in HOSTS else None


def _path(state_path: Path | str | None) -> Path:
    return Path(state_path or os.environ.get(STATE_ENV) or DEFAULT_STATE_PATH).expanduser()


@contextmanager
def _locked_state(path: Path):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.with_name(path.name + '.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                if path.exists():
                    state = json.loads(path.read_text(encoding='utf-8'))
                    if not isinstance(state, dict) or state.get('version') != 1 or not isinstance(state.get('hosts'), dict):
                        raise ValueError('invalid state schema')
                    for host, entry in state['hosts'].items():
                        if (host not in HOSTS or not isinstance(entry, dict)
                                or entry.get('status') not in (418, 429)
                                or not isinstance(entry.get('retry_at'), (int, float))
                                or not math.isfinite(entry['retry_at'])):
                            raise ValueError('invalid host cooldown')
                else:
                    state = {'version': 1, 'hosts': {}}
                yield state
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
    except (OSError, ValueError, TypeError) as exc:
        raise RateLimitStateError(f'BINANCE_COOLDOWN_STATE_UNAVAILABLE: {type(exc).__name__}') from exc


def check_cooldown(url: str, *, state_path: Path | str | None = None,
                   clock: Callable[[], float] | None = None) -> None:
    host = _host(url)
    if host is None:
        return
    now = (clock or time.time)()
    with _locked_state(_path(state_path)) as state:
        entry = state['hosts'].get(host)
        if entry and now < entry['retry_at']:
            raise BinanceRateLimitError(host, entry['status'], entry['retry_at'], now)


def record_rate_limit(url: str, status: int | None, headers: Mapping[str, Any] | None,
                      *, state_path: Path | str | None = None,
                      clock: Callable[[], float] | None = None) -> None:
    """Atomically extend the host deadline, then stop the current request loop."""
    host = _host(url)
    if host is None or status not in (418, 429):
        return
    now = (clock or time.time)()
    retry_after = next((value for key, value in (headers or {}).items()
                        if key.lower() == 'retry-after'), None)
    entry = {'status': status, 'retry_at': now + retry_after_seconds(retry_after, status=status, now=now),
             'observed_at': now}
    path = _path(state_path)
    with _locked_state(path) as state:
        previous = state['hosts'].get(host)
        if previous and previous['retry_at'] > entry['retry_at']:
            entry = previous
        state['hosts'][host] = entry
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                                             prefix=path.name + '.', delete=False) as stream:
                temporary = Path(stream.name)
                json.dump(state, stream, sort_keys=True, allow_nan=False)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
    raise BinanceRateLimitError(host, entry['status'], entry['retry_at'], now)


def cooldown_snapshot(*, state_path: Path | str | None = None) -> dict[str, dict]:
    """Include expired deadlines so a scheduler can identify recovery episodes."""
    with _locked_state(_path(state_path)) as state:
        return {host: dict(entry) for host, entry in state['hosts'].items()}


def _budget_path(state_path: Path | str | None) -> Path:
    path = _path(state_path)
    return path.with_name(path.stem + '.budget.json')


def _atomic_write(path: Path, state: dict) -> None:
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                                         prefix=path.name + '.', delete=False) as stream:
            temporary = Path(stream.name)
            json.dump(state, stream, sort_keys=True, allow_nan=False, separators=(',', ':'))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _finite_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _validate_budget(state: dict) -> None:
    if not isinstance(state, dict) or state.get('version') != 1 or not isinstance(state.get('hosts'), dict):
        raise ValueError('invalid budget schema')
    for host, entry in state['hosts'].items():
        if host not in HOSTS or not isinstance(entry, dict):
            raise ValueError('invalid budget host')
        events, leases = entry.get('events'), entry.get('leases')
        if (not isinstance(events, list) or len(events) > 10000
                or not isinstance(leases, dict) or len(leases) > 64
                or not _finite_number(entry.get('total_weight')) or entry['total_weight'] < 0):
            raise ValueError('invalid budget counters')
        for event in events:
            if (not isinstance(event, list) or len(event) != 5
                    or not _finite_number(event[0]) or not _finite_number(event[1]) or event[1] <= 0
                    or event[2] not in ('', 'funding', 'statistics')
                    or not isinstance(event[3], str) or len(event[3]) > 48
                    or not isinstance(event[4], str) or len(event[4]) > 96):
                raise ValueError('invalid budget event')
        for key, lease in leases.items():
            if (not isinstance(key, str) or not isinstance(lease, dict)
                    or not isinstance(lease.get('pid'), int) or lease['pid'] <= 0
                    or not _finite_number(lease.get('expires_at'))
                    or not _finite_number(lease.get('weight')) or lease['weight'] <= 0):
                raise ValueError('invalid budget lease')
        sample = entry.get('server')
        if sample is not None and (not isinstance(sample, dict) or any(
                not _finite_number(sample.get(key)) or sample[key] < 0
                for key in ('minute', 'used', 'total_weight', 'inflight_weight'))):
            raise ValueError('invalid server weight observation')


@contextmanager
def _locked_budget(path: Path):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.with_name(path.name + '.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                state = json.loads(path.read_text(encoding='utf-8')) if path.exists() else {'version': 1, 'hosts': {}}
                _validate_budget(state)
                yield state
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
    except (OSError, ValueError, TypeError) as exc:
        raise RateLimitStateError(f'BINANCE_BUDGET_STATE_UNAVAILABLE: {type(exc).__name__}') from exc


def _new_host_budget() -> dict:
    return {'events': [], 'leases': {}, 'total_weight': 0, 'server': None}


def _process_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _prune_budget(entry: dict, now: float) -> None:
    entry['events'] = [event for event in entry['events'] if event[0] > now - 300]
    entry['leases'] = {key: lease for key, lease in entry['leases'].items()
                       if lease['expires_at'] > now and _process_alive(lease['pid'])}
    if entry['server'] and entry['server']['minute'] != int(now // 60):
        entry['server'] = None


def request_cost(url: str) -> tuple[int, str, str]:
    """Conservative endpoint IP weights; unknown endpoints still cost 50.

    Futures funding endpoints share a 500/5m IP cap. Statistics/OI endpoints
    share the stricter local family cap, even when upstream counts separately.
    https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info
    USD-M private endpoint weights checked 2026-10-29 against:
    https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/account
    https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade

    This interface deliberately does not receive authentication or HTTP method.
    For /order and /algoOrder, charge the GET/DELETE maximum of 1 even though
    POST has zero IP weight (its separate order-count limit still applies).
    Missing symbol filters use the all-symbol maximum, including when a signed
    client supplies only an unsigned path to keep secrets out of local state.
    """
    parsed = urlsplit(url)
    path = re.sub(r'[^A-Za-z0-9/_-]', '_', parsed.path)[:96]
    query = parse_qs(parsed.query)
    try:
        limit = max(1, int(query.get('limit', ['500'])[0]))
    except (TypeError, ValueError):
        limit = 1500
    symbol = bool(query.get('symbol'))
    if parsed.hostname == 'fapi.binance.com':
        if path.startswith('/futures/data/'):
            return 1, 'statistics', path
        if path in ('/fapi/v1/fundingRate', '/fapi/v1/fundingInfo'):
            return 1, 'funding', path
        if path.endswith(('klines', 'Klines')):
            return (1 if limit < 100 else 2 if limit < 500 else 5 if limit <= 1000 else 10), '', path
        if path == '/fapi/v1/depth':
            return (2 if limit <= 50 else 5 if limit <= 100 else 10 if limit <= 500 else 20), '', path
        weights = {'/fapi/v1/time': 1, '/fapi/v1/ping': 1, '/fapi/v1/exchangeInfo': 1,
                   '/fapi/v1/openInterest': 1, '/fapi/v1/ticker/24hr': 1 if symbol else 40,
                   '/fapi/v1/ticker/bookTicker': 2 if symbol else 5,
                   '/fapi/v1/ticker/price': 1 if symbol else 2,
                   '/fapi/v2/ticker/price': 1 if symbol else 2,
                   '/fapi/v1/premiumIndex': 1 if symbol else 10,
                   '/fapi/v3/account': 5, '/fapi/v1/accountConfig': 5,
                   '/fapi/v3/positionRisk': 5, '/fapi/v1/positionSide/dual': 30,
                   '/fapi/v1/openOrders': 1 if symbol else 40,
                   '/fapi/v1/openAlgoOrders': 1 if symbol else 40,
                   '/fapi/v1/symbolConfig': 5, '/fapi/v1/leverageBracket': 1,
                   '/fapi/v1/userTrades': 5, '/fapi/v1/income': 30,
                   '/fapi/v1/leverage': 1, '/fapi/v1/marginType': 1,
                   '/fapi/v1/order': 1, '/fapi/v1/algoOrder': 1}
        return weights.get(path, 50), '', path
    # Spot weights deliberately use all-symbol ceilings for array query forms.
    weights = {'/api/v3/time': 1, '/api/v3/ping': 1, '/api/v3/exchangeInfo': 20,
               '/api/v3/klines': 2, '/api/v3/uiKlines': 2,
               '/api/v3/ticker/24hr': 2 if symbol else 80,
               '/api/v3/ticker/bookTicker': 2 if symbol else 4,
               '/api/v3/ticker/price': 2 if symbol else 4,
               '/api/v3/avgPrice': 2}
    if path == '/api/v3/depth':
        return (5 if limit <= 100 else 25 if limit <= 500 else 50 if limit <= 1000 else 250), '', path
    return weights.get(path, 50), '', path


_RESEARCH_CALLER = ContextVar('binance_research_caller', default=None)


@contextmanager
def research_request_scope(caller: str):
    """Run nested same-thread market readers at research priority without changing the host process."""
    token = _RESEARCH_CALLER.set(caller)
    try:
        yield
    finally:
        _RESEARCH_CALLER.reset(token)


def _priority(value: str | None) -> str:
    value = 'research' if _RESEARCH_CALLER.get() else (value or os.environ.get('BINANCE_REQUEST_PRIORITY', 'normal'))
    if value not in ('critical', 'normal', 'research'):
        raise RateLimitStateError('BINANCE_BUDGET_PRIORITY_INVALID')
    return value


def _capacity(limit: int, priority: str) -> int:
    return max(1, int(limit * {'critical': 1, 'normal': .8, 'research': .5}[priority]))


def _wait_for_capacity(entry: dict, *, now: float, host: str, weight: int,
                       family: str, policy: BudgetPolicy, priority: str) -> tuple[str, float] | None:
    checks = [('weight_1m', 60, policy.futures_weight if host == 'fapi.binance.com' else policy.spot_weight, weight),
              ('raw_1m', 60, policy.raw_requests, 1)]
    if family:
        checks.append((family + '_5m', 300,
                       policy.funding_requests if family == 'funding' else policy.statistics_requests, 1))
    blocked = []
    for reason, window, limit, cost in checks:
        cap = _capacity(limit, priority)
        events = [(event[0], event[1] if reason == 'weight_1m' else 1)
                  for event in entry['events'] if event[0] > now - window
                  and (window == 60 or event[2] == family)]
        usage = sum(value for _, value in events)
        if usage + cost > cap:
            remaining = usage
            retry_at = now + window
            for stamp, value in sorted(events):
                remaining -= value
                if remaining + cost <= cap:
                    retry_at = stamp + window
                    break
            blocked.append((reason, retry_at))
        if reason == 'weight_1m' and entry['server']:
            sample = entry['server']
            observed = sample['used'] + sample['inflight_weight'] + entry['total_weight'] - sample['total_weight']
            if observed + cost > cap:
                blocked.append((reason, (sample['minute'] + 1) * 60))
    leases = entry['leases']
    concurrency = (policy.concurrent if priority == 'critical' else
                   max(1, policy.concurrent - 1) if priority == 'normal' else 1)
    if len(leases) >= concurrency:
        blocked.append(('concurrency', min(lease['expires_at'] for lease in leases.values())))
    return max(blocked, key=lambda item: item[1]) if blocked else None


@contextmanager
def public_request(url: str, *, state_path: Path | str | None = None,
                   clock: Callable[[], float] | None = None, priority: str | None = None,
                   caller: str | None = None, max_wait: float | None = None,
                   policy: BudgetPolicy | None = None, sleeper=None, monotonic=None):
    """Reserve capacity atomically and release concurrency in all exit paths.

    The caller must use a network timeout shorter than the 120s default lease.
    Request weight is consumed on admission even if the network attempt fails.
    Sleep and network activity never hold either state lock.
    """
    host = _host(url)
    if host is None:
        yield
        return
    clock, sleeper, monotonic = clock or time.time, sleeper or time.sleep, monotonic or time.monotonic
    priority, policy = _priority(priority), policy or _policy_from_environment()
    if max_wait is None:
        try:
            max_wait = float(os.environ.get('BINANCE_BUDGET_MAX_WAIT_SECONDS',
                                            10.0 if priority == 'research' else 30.0))
        except (TypeError, ValueError, OverflowError) as exc:
            raise RateLimitStateError('BINANCE_BUDGET_WAIT_CONFIGURATION_INVALID') from exc
    if not _finite_number(max_wait) or not 0 <= max_wait <= 300:
        raise RateLimitStateError('BINANCE_BUDGET_WAIT_CONFIGURATION_INVALID')
    name = _RESEARCH_CALLER.get() or caller or os.environ.get('BINANCE_REQUEST_CALLER') or Path(sys.argv[0]).stem
    name = re.sub(r'[^A-Za-z0-9_.-]', '_', name)[:48] or 'unknown'
    weight, family, endpoint = request_cost(url)
    path, token, deadline = _budget_path(state_path), uuid4().hex, monotonic() + max_wait
    while True:
        check_cooldown(url, state_path=state_path, clock=clock)
        now = clock()
        with _locked_budget(path) as state:
            entry = state['hosts'].setdefault(host, _new_host_budget())
            _prune_budget(entry, now)
            blocked = _wait_for_capacity(entry, now=now, host=host, weight=weight,
                                         family=family, policy=policy, priority=priority)
            if blocked is None:
                entry['events'].append([now, weight, family, name, endpoint])
                entry['total_weight'] += weight
                entry['leases'][token] = {'pid': os.getpid(), 'expires_at': now + policy.lease_seconds,
                                           'weight': weight}
            _atomic_write(path, state)
        if blocked is None:
            break
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise BinanceBudgetError(host, blocked[0], blocked[1], now)
        sleeper(min(1.0, max(.01, blocked[1] - now), remaining))
    try:
        # Another worker may have recorded a cooldown while we were reserving.
        check_cooldown(url, state_path=state_path, clock=clock)
        yield
    finally:
        with _locked_budget(path) as state:
            state['hosts'][host]['leases'].pop(token, None)
            _atomic_write(path, state)


def record_response_usage(url: str, headers: Mapping[str, Any] | None, *,
                          state_path: Path | str | None = None,
                          clock: Callable[[], float] | None = None) -> None:
    """Use reliable 1m IP totals only as a stricter guard, never to grant budget."""
    host = _host(url)
    # Binance explicitly warns that some ticker totals are inaccurate. Ignore
    # all ticker-family headers; local weights still account for every request.
    if host is None or '/ticker/' in urlsplit(url).path:
        return
    header = next((value for key, value in (headers or {}).items()
                   if key.lower() == 'x-mbx-used-weight-1m'), None)
    try:
        used = int(header)
    except (TypeError, ValueError, OverflowError):
        return
    if used < 0:
        return
    now, path = (clock or time.time)(), _budget_path(state_path)
    with _locked_budget(path) as state:
        entry = state['hosts'].setdefault(host, _new_host_budget())
        _prune_budget(entry, now)
        old = entry['server']
        if old:
            used = max(used, old['used'] + entry['total_weight'] - old['total_weight'])
        entry['server'] = {'minute': int(now // 60), 'used': used,
                           'total_weight': entry['total_weight'],
                           'inflight_weight': sum(lease['weight'] for lease in entry['leases'].values())}
        _atomic_write(path, state)


def budget_snapshot(*, state_path: Path | str | None = None,
                    clock: Callable[[], float] | None = None) -> dict:
    """Bounded, query-free diagnostics for the last five minutes by caller/path."""
    now, result = (clock or time.time)(), {}
    with _locked_budget(_budget_path(state_path)) as state:
        for host, entry in state['hosts'].items():
            _prune_budget(entry, now)
            callers, endpoints = {}, {}
            for stamp, weight, family, caller, endpoint in entry['events']:
                for mapping, key in ((callers, caller), (endpoints, endpoint)):
                    record = mapping.setdefault(key, {'requests': 0, 'weight': 0})
                    record['requests'] += 1
                    record['weight'] += weight
            result[host] = {'weight_1m': sum(e[1] for e in entry['events'] if e[0] > now - 60),
                            'raw_1m': sum(e[0] > now - 60 for e in entry['events']),
                            'funding_5m': sum(e[2] == 'funding' for e in entry['events']),
                            'statistics_5m': sum(e[2] == 'statistics' for e in entry['events']),
                            'inflight': len(entry['leases']), 'by_caller_5m': callers,
                            'by_endpoint_5m': endpoints, 'server': entry['server']}
    return result


def parse_curl_headers(raw: str) -> tuple[int | None, dict[str, str]]:
    """Use the final response block, after proxy CONNECT and any redirects."""
    status, headers = None, {}
    for line in raw.splitlines():
        match = re.match(r'^HTTP/\S+\s+(\d{3})(?:\s|$)', line)
        if match:
            status, headers = int(match.group(1)), {}
        elif status is not None and ':' in line:
            name, value = line.split(':', 1)
            headers[name.strip().lower()] = value.strip()
    return status, headers


def run_public_curl(command: list[str], url: str, *, runner=None,
                    state_path: Path | str | None = None,
                    clock: Callable[[], float] | None = None):
    """Keep curl's trusted CA/body/exit semantics while sharing all API limits."""
    if _host(url) is None:
        return (runner or subprocess.run)(command, capture_output=True, text=True)
    with public_request(url, state_path=state_path, clock=clock):
        with tempfile.NamedTemporaryFile(prefix='binance-public-headers-') as header_file:
            # Existing commands end with their single URL. No insecure TLS flags.
            with_headers = command[:-1] + ['--dump-header', header_file.name, command[-1]]
            result = (runner or subprocess.run)(with_headers, capture_output=True, text=True)
            status, headers = parse_curl_headers(Path(header_file.name).read_text(encoding='utf-8', errors='replace'))
        record_rate_limit(url, status, headers, state_path=state_path, clock=clock)
        record_response_usage(url, headers, state_path=state_path, clock=clock)
    return result
