"""Frozen USD-M 5-minute history preceding an entry, for V2.20 shadow ATR only."""
from __future__ import annotations

from contextlib import ExitStack, closing
import json
import math
from pathlib import Path
import sqlite3
import time

from binance_rate_limit import research_request_scope
from derivatives_enrichment import fetch_json, futures_url
from pipeline_utils import canonical_sha256
from research_accounting import BAR_MS

KIND = 'usd-m-klines:5m'
WINDOW = 15  # Previous close plus 14 full true ranges.
CACHE = 'top50_dynamic_warmup.sqlite3'


def _validated(rows, end):
    """Accept gaps as missing; reject duplicates, misaligned bars and corrupt prices."""
    if not isinstance(rows, list):
        raise ValueError('INVALID_WARMUP_RESPONSE')
    start = end - WINDOW * BAR_MS
    bars = {}
    for row in rows:
        if not isinstance(row, list) or len(row) < 7:
            raise ValueError('INVALID_WARMUP_BAR')
        at, close = row[0], row[6]
        if (type(at) is not int or type(close) is not int or at % BAR_MS or at in bars
                or not start <= at < end or close != at + BAR_MS - 1):
            raise ValueError('INVALID_WARMUP_INTERVAL')
        try:
            o, h, low, c = map(float, row[1:5])
        except (ValueError, TypeError, OverflowError) as exc:
            raise ValueError('INVALID_WARMUP_OHLC') from exc
        if (any(isinstance(p, bool) for p in row[1:5])
                or not 0 < low <= min(o, c) <= max(o, c) <= h
                or not all(map(math.isfinite, (o, h, low, c)))):
            raise ValueError('INVALID_WARMUP_OHLC')
        bars[at] = dict(open_time=at, close_time=close, open=o, high=h, low=low, close=c)
    return bars


class WarmupStore:
    """Read local history without writing to it; pin complete windows in a separate ledger."""

    def __init__(self, directory, output_dir, *, fetch_market=False, max_requests=4):
        if type(fetch_market) is not bool or type(max_requests) is not int or max_requests < 0:
            raise ValueError('INVALID_WARMUP_BUDGET')
        self.source = Path(directory) / 'binance_history_cache.sqlite3'
        self.path = Path(output_dir) / CACHE
        self.limit = max_requests if fetch_market else 0
        self.requests = self.fetch_errors = 0

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with ExitStack() as stack:
            self.history = None
            if self.source.is_file():
                uri = self.source.resolve().as_uri() + '?mode=ro'
                self.history = stack.enter_context(closing(sqlite3.connect(uri, uri=True, timeout=5)))
            self.db = stack.enter_context(closing(sqlite3.connect(self.path, timeout=5)))
            self.db.execute("""CREATE TABLE IF NOT EXISTS atr_windows(
                symbol TEXT NOT NULL, end_ms INTEGER NOT NULL, source TEXT NOT NULL,
                payload TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(symbol,end_ms))""")
            self.stack = stack.pop_all()
        return self

    def __exit__(self, *args):
        self.stack.close()

    def _pinned(self, symbol, end):
        row = self.db.execute('SELECT source,payload,digest FROM atr_windows WHERE symbol=? AND end_ms=?',
                              (symbol, end)).fetchone()
        if not row:
            return None
        source, payload, digest = row
        if canonical_sha256([KIND, symbol, end, source, payload]) != digest:
            raise ValueError('WARMUP_DIGEST_MISMATCH')
        bars = _validated(json.loads(payload), end)
        if len(bars) != WINDOW:
            raise ValueError('INCOMPLETE_PINNED_WARMUP')
        return [bars[t] for t in sorted(bars)]

    def get(self, symbol, entry_ms):
        if not isinstance(symbol, str) or not symbol.isalnum() or type(entry_ms) is not int:
            raise ValueError('INVALID_WARMUP_KEY')
        end = entry_ms // BAR_MS * BAR_MS
        start = end - WINDOW * BAR_MS
        if start < 0 or end > int(time.time() * 1000):
            return None
        frozen = self._pinned(symbol, end)
        if frozen is not None:
            return frozen

        source = 'history'
        rows = []
        if self.history is not None:
            for at, payload in self.history.execute("""
                SELECT at_ms,payload FROM history_rows WHERE kind=? AND symbol=? AND variant=''
                AND at_ms>=? AND at_ms<? ORDER BY at_ms""", (KIND, symbol, start, end)):
                raw = json.loads(payload)
                if not isinstance(raw, list) or not raw or raw[0] != at:
                    raise ValueError('WARMUP_HISTORY_KEY_MISMATCH')
                rows.append(raw)
        bars = _validated(rows, end)
        if len(bars) < WINDOW:
            if self.requests >= self.limit:
                return None
            source = 'public'
            url = futures_url('/fapi/v1/klines', symbol=symbol, interval='5m',
                              startTime=start, endTime=end-1, limit=WINDOW)
            self.requests += 1
            try:
                with research_request_scope('dynamic-warmup'):
                    rows = fetch_json(url, attempts=1, timeout_seconds=12)
            except (RuntimeError, OSError):
                self.fetch_errors += 1
                return None
            fetched = _validated(rows, end)
            if len(fetched) < WINDOW:
                return None
            if any(fetched[t] != bar for t, bar in bars.items()):
                raise ValueError('WARMUP_HISTORY_CONFLICT')

        payload = json.dumps(rows, separators=(',', ':'), allow_nan=False)
        digest = canonical_sha256([KIND, symbol, end, source, payload])
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO atr_windows VALUES(?,?,?,?,?)',
                            (symbol, end, source, payload, digest))
        return self._pinned(symbol, end)
