"""Bounded public-data settlement of mature timing-shadow entries.

Reads the immutable shadow DB, never exchange credentials or trading clients.
Only GET klines/fundingRate is used through the shared Binance cooldown gate.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
from urllib.parse import urlencode

from entry_timing_shadow import shadow_report
from pipeline_utils import atomic_write_json, canonical_sha256, exclusive_lock

VERSION = "timing-shadow-market-inputs-v1"
BAR_MS = 300000


def _ms(value):
    at = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if at.tzinfo is None:
        raise ValueError("NAIVE_ENTRY_TIME")
    return int(at.timestamp() * 1000)


def _read_entries(path):
    if not path.is_file():
        raise ValueError("SHADOW_DATABASE_UNAVAILABLE")
    with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2) as conn:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        rows = [(sid, json.loads(payload)) for sid, payload in conn.execute("SELECT id,payload FROM entries ORDER BY at,id")]
        conn.rollback()
    entries = {}
    for sid, row in rows:
        symbol = row.get('symbol') if isinstance(row, dict) else None
        base = symbol[:-4] if isinstance(symbol, str) else ''
        # Match the formal signal contract, including valid Unicode symbols.
        valid_symbol = (isinstance(symbol, str) and symbol.endswith('USDT')
                        and 1 <= len(base) <= 48 and base.isalnum() and base.upper() == base)
        if (not isinstance(row, dict) or row.get("shadow_id") != sid or row.get("shadow_only") is not True
                or row.get("can_authorize_execution") is not False
                or not valid_symbol):
            raise ValueError("INVALID_SHADOW_ENTRY")
        _ms(row["quote_observed_utc"])
        entries[sid] = row
    return entries


def _read_cache(path, entries):
    if not path.exists():
        return {"schema_version": VERSION, "entries": {}}
    value = json.loads(path.read_text())
    if not isinstance(value, dict) or value.get("schema_version") != VERSION or not isinstance(value.get("entries"), dict):
        raise ValueError("INVALID_MARKET_INPUT_CACHE")
    for sid, record in value["entries"].items():
        if not isinstance(record, dict) or not isinstance(record.get("market"), dict):
            raise ValueError("INVALID_MARKET_INPUT_RECORD")
        if (record.get("market_input_sha256") != canonical_sha256(record["market"])
                or (sid in entries and record.get("entry_sha256") != canonical_sha256(entries[sid]))):
            raise ValueError("MARKET_INPUT_HASH_MISMATCH")
    return value


def load_shadow_market_inputs(data_dir):
    """Return verified cached inputs only; missing cache means no settled inputs."""
    data_dir = Path(data_dir)
    path = data_dir / "entry_timing_shadow_market_inputs.json"
    if not path.exists():
        return {}
    entries = _read_entries(data_dir / "entry_timing_shadow.sqlite3")
    cache = _read_cache(path, entries)
    return {sid: record["market"] for sid, record in cache["entries"].items() if sid in entries}


def _bars(payload, start, end):
    if not isinstance(payload, list) or len(payload) >= 1500:
        raise ValueError("PRICE_RESPONSE_INVALID_OR_TRUNCATED")
    result = []
    for raw in payload:
        if not isinstance(raw, list) or len(raw) < 7:
            raise ValueError("INVALID_PRICE_BAR")
        row = {"open_time": int(raw[0]), "close_time": int(raw[6]),
               **{key: float(raw[index]) for key, index in (("open", 1), ("high", 2), ("low", 3), ("close", 4))}}
        if (row["close_time"] != row["open_time"] + BAR_MS - 1
                or not all(math.isfinite(row[k]) and row[k] > 0 for k in ("open", "high", "low", "close"))
                or not row["low"] <= min(row["open"], row["close"]) <= max(row["open"], row["close"]) <= row["high"]):
            raise ValueError("INVALID_PRICE_BAR")
        result.append(row)
    expected = list(range(start // BAR_MS * BAR_MS, end, BAR_MS))
    if [row["open_time"] for row in result] != expected:
        raise ValueError("INCOMPLETE_PRICE_COVERAGE")
    return result


def _funding(payload, symbol, start, end):
    if not isinstance(payload, list) or len(payload) >= 1000:
        raise ValueError("FUNDING_RESPONSE_INVALID_OR_TRUNCATED")
    result, seen = [], set()
    for row in payload:
        if not isinstance(row, dict):
            raise ValueError("INVALID_FUNDING_ROW")
        at, rate, mark = int(row["fundingTime"]), float(row["fundingRate"]), float(row.get("markPrice") or 0)
        if (row.get("symbol") != symbol or not start <= at <= end or at in seen
                or not math.isfinite(rate) or not math.isfinite(mark) or mark <= 0):
            raise ValueError("INVALID_FUNDING_ROW")
        seen.add(at)
        result.append({"symbol": symbol, "fundingTime": at, "fundingRate": str(row["fundingRate"]), "markPrice": str(row["markPrice"])})
    return sorted(result, key=lambda row: row["fundingTime"])


def _complete(market, symbol, start, end):
    try:
        if (market.get("funding_checked") is not True or market.get("funding_start_ms") != start
                or market.get("through_ms") != end):
            return False
        _bars([[row["open_time"], row["open"], row["high"], row["low"], row["close"], 0, row["close_time"]]
               for row in market["bars"]], start, end)
        _funding(market["funding"], symbol, start, end)
        return True
    except (ValueError, KeyError, TypeError, OverflowError):
        return False


class PublicCache:
    def __init__(self, folder, now, maximum, allow_fetch, fetcher):
        self.folder, self.now, self.maximum = folder, now, maximum
        self.allow_fetch, self.fetcher, self.requests = allow_fetch, fetcher, 0
        self.network_failed = False

    def get(self, endpoint, params, validator):
        url = "https://fapi.binance.com" + endpoint + "?" + urlencode(params)
        path = self.folder / (hashlib.sha256(url.encode()).hexdigest() + ".json")
        envelope = None
        if path.exists():
            try:
                cached = json.loads(path.read_text())
                if cached.get("url") == url and cached.get("payload_sha256") == canonical_sha256(cached["payload"]):
                    validator(cached["payload"])
                    envelope = cached
            except (OSError, ValueError, KeyError, TypeError, OverflowError):
                # Keep the partial cache; a later successful response may repair it.
                pass
        if envelope is None:
            if not self.allow_fetch:
                raise ValueError("PUBLIC_CACHE_MISSING_OR_INCOMPLETE")
            if self.requests >= self.maximum:
                raise ValueError("PUBLIC_REQUEST_BUDGET_EXHAUSTED")
            if self.network_failed:
                raise ValueError("PUBLIC_FETCH_STOPPED_AFTER_ERROR")
            self.requests += 1
            try:
                payload = self.fetcher(url, attempts=1)
                validator(payload)
            except Exception as exc:
                self.network_failed = True
                code = "PUBLIC_HTTP_451" if re.search(r"\b451\b", str(exc)) else "PUBLIC_FETCH_OR_VALIDATION_FAILED"
                raise ValueError(code) from None
            envelope = {"url": url, "fetched_at": self.now.isoformat(), "payload": payload,
                        "payload_sha256": canonical_sha256(payload)}
            atomic_write_json(path, envelope)
        return validator(envelope["payload"]), {"url": url, "fetched_at": envelope["fetched_at"],
            "payload_sha256": envelope["payload_sha256"], "cache_path": str(path)}


def settle_shadow_entries(data_dir, now=None, max_requests=8, *, fetch_market=True, fetcher=None):
    """Settle mature entries with <=8 requests; any fetch failure ends the run.

    In offline mode only cached public inputs are used. Existing partial records
    remain available for retry; invalid whole-cache hashes are never overwritten.
    """
    data_dir = Path(data_dir).resolve()
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None or type(max_requests) is not int or not 0 <= max_requests <= 8:
        raise ValueError("AWARE_TIME_AND_REQUEST_BUDGET_0_TO_8_REQUIRED")
    now_ms = int(now.timestamp() * 1000)
    result = {"schema_version": "timing-shadow-settlement-v1", "as_of": now.isoformat(),
              "can_authorize_execution": False, "status": "unavailable", "requests_this_run": 0,
              "mature_entries": 0, "settled_entries": 0, "skipped_complete": 0,
              "pending_horizon": 0, "errors": []}
    db_path, cache_path = data_dir / "entry_timing_shadow.sqlite3", data_dir / "entry_timing_shadow_market_inputs.json"
    if not db_path.is_file():
        return {**result, "reason": "SHADOW_DATABASE_UNAVAILABLE"}
    if fetcher is None:
        from market_snapshot import fetch_json
        fetcher = fetch_json
    with exclusive_lock(data_dir / ".entry_timing_shadow_settlement.lock"):
        try:
            entries = _read_entries(db_path)
            cache = _read_cache(cache_path, entries)
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
            return {**result, "reason": "SHADOW_OR_MARKET_CACHE_INVALID"}
        public = PublicCache(data_dir / "entry_timing_shadow_public_inputs", now, max_requests, fetch_market, fetcher)
        changed = False
        for sid, entry in entries.items():
            start = _ms(entry["quote_observed_utc"])
            end = math.ceil((start + 86400000) / BAR_MS) * BAR_MS
            if now_ms < end:
                result["pending_horizon"] += 1
                continue
            result["mature_entries"] += 1
            old = cache["entries"].get(sid, {})
            market = dict(old.get("market", {}))
            if _complete(market, entry["symbol"], start, end):
                result["skipped_complete"] += 1
                continue
            sources = list(old.get("sources", []))
            error = None
            try:
                bars, source = public.get("/fapi/v1/klines", {"symbol": entry["symbol"], "interval": "5m",
                    "startTime": start // BAR_MS * BAR_MS, "endTime": end - 1, "limit": 1500},
                    lambda payload: _bars(payload, start, end))
                sources = [source]
                market.update(bars=bars, funding_start_ms=start, through_ms=end, funding_checked=False)
                funding, source = public.get("/fapi/v1/fundingRate", {"symbol": entry["symbol"],
                    "startTime": start, "endTime": end, "limit": 1000},
                    lambda payload: _funding(payload, entry["symbol"], start, end))
                sources.append(source)
                market.update(funding=funding, funding_checked=True)
                result["settled_entries"] += 1
            except (ValueError, KeyError, TypeError, OverflowError) as exc:
                code = str(exc)
                error = code if re.fullmatch(r"[A-Z_0-9]+", code) else "INVALID_PUBLIC_INPUT"
                result["errors"].append({"shadow_id": sid, "reason": error})
            cache["entries"][sid] = {"entry_sha256": canonical_sha256(entry), "market": market,
                "market_input_sha256": canonical_sha256(market), "sources": sources,
                "updated_at": now.isoformat(), "last_error": error}
            changed = True
            if public.network_failed or error == "PUBLIC_REQUEST_BUDGET_EXHAUSTED":
                break
        result.update(status="complete" if not result["errors"] else "partial", requests_this_run=public.requests)
        if changed:
            cache["generated_at"] = now.isoformat()
            atomic_write_json(cache_path, cache)
        inputs = {sid: record["market"] for sid, record in cache["entries"].items() if sid in entries}
        report = shadow_report(db_path, now_ms=now_ms, market_inputs=inputs)
        report["settlement"] = result
        atomic_write_json(data_dir / "entry_timing_shadow_report.json", report)
        return result
