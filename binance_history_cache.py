"""Shared transport cache for closed USD-M bars and published funding events.

This is independent of research_nav_cache's immutable research manifests. Missing
bars are never cached as present. Funding coverage is inclusive and is only
reused outside a 24-hour publication window; the recent tail is queried afresh.
All fetches use the caller's public client, including its shared request budget.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Callable, Iterator


CACHE_ENV = "BINANCE_HISTORY_CACHE_PATH"
DEFAULT_CACHE_PATH = Path(__file__).resolve().parent / "data" / "binance_history_cache.sqlite3"
FOUR_HOURS_MS = 4 * 60 * 60 * 1000
FIVE_MINUTES_MS = 5 * 60 * 1000
FUNDING_REFRESH_MS = 24 * 60 * 60 * 1000
KLINE_PAGE_LIMIT = 499  # weight 2, versus weight 5 at LIMIT=500
FUNDING_PAGE_LIMIT = 1000
MAX_FUNDING_PAGES = 64


def cache_path(path: Path | str | None = None) -> Path:
    return Path(path or os.environ.get(CACHE_ENV) or DEFAULT_CACHE_PATH).expanduser()


@contextmanager
def _connection(path: Path | str | None, key: str) -> Iterator[sqlite3.Connection]:
    target = cache_path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    locks = target.with_name(target.name + ".locks")
    locks.mkdir(exist_ok=True)
    digest = hashlib.sha256(key.encode()).hexdigest()
    # Holding one symbol/kind lock over the fetch coalesces identical work in
    # separate threads/processes, without serializing different symbols' I/O.
    with (locks / (digest + ".lock")).open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            with closing(sqlite3.connect(target, timeout=30)) as db:
                db.execute("PRAGMA journal_mode=WAL")
                db.executescript("""
                    CREATE TABLE IF NOT EXISTS history_rows(
                        kind TEXT NOT NULL, symbol TEXT NOT NULL,
                        at_ms INTEGER NOT NULL, variant TEXT NOT NULL,
                        payload TEXT NOT NULL,
                        PRIMARY KEY(kind,symbol,at_ms,variant));
                    CREATE TABLE IF NOT EXISTS funding_coverage(
                        symbol TEXT NOT NULL, start_ms INTEGER NOT NULL,
                        end_ms INTEGER NOT NULL,
                        PRIMARY KEY(symbol,start_ms,end_ms));
                """)
                yield db
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def _rows(db: sqlite3.Connection, kind: str, symbol: str,
          start_ms: int, end_ms: int) -> dict[tuple[int, str], Any]:
    return {(at, variant): json.loads(payload) for at, variant, payload in db.execute(
        "SELECT at_ms,variant,payload FROM history_rows "
        "WHERE kind=? AND symbol=? AND at_ms>=? AND at_ms<=? ORDER BY at_ms,variant",
        (kind, symbol, start_ms, end_ms))}


def _store(db: sqlite3.Connection, kind: str, symbol: str,
           rows: dict[tuple[int, str], Any]) -> None:
    for (at, variant), row in rows.items():
        old = db.execute("SELECT payload FROM history_rows "
                         "WHERE kind=? AND symbol=? AND at_ms=? AND variant=?",
                         (kind, symbol, at, variant)).fetchone()
        if old and json.loads(old[0]) != row:
            raise ValueError(f"CONFLICTING_HISTORY_ROW {kind} {symbol} {at} {variant}")
        db.execute("INSERT OR IGNORE INTO history_rows VALUES(?,?,?,?,?)",
                   (kind, symbol, at, variant, json.dumps(row, allow_nan=False)))


def _finite(value: Any, *, positive: bool = False) -> float:
    number = float(value)
    if not math.isfinite(number) or (positive and number <= 0):
        raise ValueError("INVALID_HISTORY_NUMBER")
    return number


def _kline_rows(payload: Any, start_ms: int, end_ms: int,
                interval_ms: int) -> dict[tuple[int, str], list[Any]]:
    if not isinstance(payload, list):
        raise ValueError("futures klines expected an array")
    result = {}
    for row in payload:
        if not isinstance(row, list) or len(row) < 7:
            raise ValueError("INVALID_HISTORY_KLINE")
        at, close = int(row[0]), int(row[6])
        if not start_ms <= at < end_ms or at % interval_ms or close != at + interval_ms - 1:
            raise ValueError("INVALID_HISTORY_KLINE_TIME")
        for index in (1, 2, 3, 4):
            _finite(row[index], positive=True)
        if (at, "") in result:
            raise ValueError("DUPLICATE_HISTORY_KLINE")
        result[(at, "")] = row
    return result


def _bar_ranges(missing: list[int], interval_ms: int) -> Iterator[tuple[int, int]]:
    start = previous = None
    for at in missing:
        if start is not None and (at != previous + interval_ms
                                  or at - start >= KLINE_PAGE_LIMIT * interval_ms):
            yield start, previous + interval_ms
            start = None
        if start is None:
            start = at
        previous = at
    if start is not None:
        yield start, previous + interval_ms


def fetch_closed_klines(symbol: str, *, interval: str, start_ms: int, end_ms: int,
                        fetch: Callable[..., Any], make_url: Callable[..., str],
                        path: Path | str | None = None,
                        now_ms: int | None = None) -> list[list[Any]]:
    """Return available closed bars in [start,end); absent cells stay missing."""
    intervals = {"4h": FOUR_HOURS_MS, "5m": FIVE_MINUTES_MS}
    if interval not in intervals:
        raise ValueError("UNSUPPORTED_HISTORY_INTERVAL")
    step = intervals[interval]
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    if start_ms < 0 or start_ms % step or end_ms % step or end_ms < start_ms or end_ms > now_ms:
        raise ValueError("INVALID_CLOSED_HISTORY_RANGE")
    if start_ms == end_ms:
        return []
    kind = f"usd-m-klines:{interval}"
    with _connection(path, f"{kind}:{symbol}") as db:
        rows = _rows(db, kind, symbol, start_ms, end_ms - 1)
        missing = [at for at in range(start_ms, end_ms, step) if (at, "") not in rows]
        for start, end in _bar_ranges(missing, step):
            payload = fetch(make_url("/fapi/v1/klines", symbol=symbol, interval=interval,
                                    startTime=start, endTime=end - 1, limit=(end - start) // step),
                            validator=lambda value: _kline_rows(value, start, end, step))
            checked = _kline_rows(payload, start, end, step)
            with db:
                _store(db, kind, symbol, checked)
            rows.update(checked)
        return [rows[key] for key in sorted(rows)]


def _missing_ranges(coverage: list[tuple[int, int]], start: int, end: int) -> list[tuple[int, int]]:
    """Inclusive gaps; an empty successful funding response is valid coverage."""
    result = []
    cursor = start
    for left, right in sorted(coverage):
        if right < cursor:
            continue
        if left > end:
            break
        if left > cursor:
            result.append((cursor, min(end, left - 1)))
        cursor = max(cursor, right + 1)
    if cursor <= end:
        result.append((cursor, end))
    return result


def _funding_rows(payload: Any, symbol: str, start_ms: int,
                  end_ms: int) -> dict[tuple[int, str], dict[str, Any]]:
    if not isinstance(payload, list):
        raise ValueError("fundingRate expected an array")
    result = {}
    for row in payload:
        if not isinstance(row, dict) or row.get("symbol", symbol) != symbol:
            raise ValueError("INVALID_HISTORY_FUNDING_SYMBOL")
        at = int(row["fundingTime"])
        variant = str(row.get("rateType") or "REGULAR").upper()
        if not start_ms <= at <= end_ms or variant not in ("REGULAR", "SPECIAL"):
            raise ValueError("INVALID_HISTORY_FUNDING_TIME_OR_TYPE")
        checked = {"symbol": symbol, "fundingTime": at, "rateType": variant,
                   "fundingRate": _finite(row["fundingRate"]),
                   "markPrice": _finite(row["markPrice"], positive=True)}
        key = (at, variant)
        if key in result:
            raise ValueError("DUPLICATE_HISTORY_FUNDING")
        result[key] = checked
    return result


def _fetch_funding_range(symbol: str, start: int, end: int,
                         fetch: Callable[..., Any], make_url: Callable[..., str]) -> dict:
    result = {}
    cursor = start
    for _ in range(MAX_FUNDING_PAGES):
        payload = fetch(make_url("/fapi/v1/fundingRate", symbol=symbol,
                                 startTime=cursor, endTime=end, limit=FUNDING_PAGE_LIMIT),
                        validator=lambda value: _funding_rows(value, symbol, cursor, end))
        checked = _funding_rows(payload, symbol, cursor, end)
        for key, row in checked.items():
            if key in result and result[key] != row:
                raise ValueError("CONFLICTING_FUNDING_PAGE")
        result.update(checked)
        if len(payload) < FUNDING_PAGE_LIMIT:
            return result
        # Re-query the final timestamp, rather than adding 1ms: Regular and
        # Special events can share a timestamp and straddle a page boundary.
        next_cursor = max(key[0] for key in checked)
        if next_cursor <= cursor:
            raise ValueError("FUNDING_PAGINATION_NO_PROGRESS")
        cursor = next_cursor
    raise ValueError("FUNDING_HISTORY_PAGE_BUDGET_EXCEEDED")


def fetch_published_funding(symbol: str, *, start_ms: int, end_ms: int,
                            fetch: Callable[..., Any], make_url: Callable[..., str],
                            path: Path | str | None = None,
                            now_ms: int | None = None) -> list[dict[str, Any]]:
    """Fetch inclusive funding ranges, retaining fresh checks around publication."""
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    if start_ms < 0 or end_ms < start_ms:
        raise ValueError("INVALID_FUNDING_HISTORY_RANGE")
    # Never assert coverage for events that have not yet been published.
    end_ms = min(end_ms, now_ms)
    if start_ms > end_ms:
        return []
    stable_end = min(end_ms, now_ms - FUNDING_REFRESH_MS)
    with _connection(path, f"usd-m-funding:{symbol}") as db:
        coverage = list(db.execute("SELECT start_ms,end_ms FROM funding_coverage "
                                   "WHERE symbol=? AND end_ms>=? AND start_ms<=?",
                                   (symbol, start_ms, end_ms)))
        # Even if the local clock was corrected backwards, recent publication
        # coverage is never reused as an immutable absence of events.
        coverage = [(left, min(right, stable_end)) for left, right in coverage
                    if left <= stable_end]
        rows = _rows(db, "usd-m-funding", symbol, start_ms, end_ms)
        for start, end in _missing_ranges(coverage, start_ms, end_ms):
            checked = _fetch_funding_range(symbol, start, end, fetch, make_url)
            # A known published event disappearing from a complete response is
            # an inconsistent refresh, never a silently successful empty range.
            if any(start <= key[0] <= end and key not in checked for key in rows):
                raise ValueError("INCOMPLETE_FUNDING_REFRESH")
            with db:
                _store(db, "usd-m-funding", symbol, checked)
                if start <= stable_end:
                    db.execute("INSERT OR IGNORE INTO funding_coverage VALUES(?,?,?)",
                               (symbol, start, min(end, stable_end)))
            rows.update(checked)
        return [rows[key] for key in sorted(rows)]
