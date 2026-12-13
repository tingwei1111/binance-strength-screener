"""Replay the frozen diagnostic cohort with archived depth and closed Binance bars.

Defaults to cached public data only. --fetch-public permits bounded GET requests
through the shared cooldown/budget gate. Any request error stops further fetching.
The output database is isolated from the production watcher and execution ledger.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import sys
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from entry_timing_shadow import (observe_timing_shadow, record_shadow_observation, shadow_report)
from pipeline_utils import parse_utc


def ms(value):
    return int(parse_utc(value).timestamp() * 1000)


class PublicInputs:
    def __init__(self, folder, allow_fetch, max_requests):
        self.folder, self.allow_fetch, self.maximum = folder, allow_fetch, max_requests
        self.requests, self.error, self.sources = 0, None, []
        folder.mkdir(parents=True, exist_ok=True)

    def get(self, endpoint, **params):
        url = "https://fapi.binance.com" + endpoint + "?" + urlencode(params)
        key = hashlib.sha256(url.encode()).hexdigest()
        path = self.folder / (key + ".json")
        if path.exists():
            envelope = json.loads(path.read_text())
            if envelope.get("url") != url:
                raise ValueError("PUBLIC_CACHE_URL_MISMATCH")
        else:
            if self.error:
                raise ValueError("PUBLIC_FETCH_STOPPED_AFTER_ERROR")
            if not self.allow_fetch:
                raise ValueError("PUBLIC_CACHE_MISSING")
            if self.requests >= self.maximum:
                raise ValueError("PUBLIC_REQUEST_BUDGET_EXHAUSTED")
            from market_snapshot import fetch_json
            self.requests += 1
            try:
                payload = fetch_json(url, attempts=1)
            except Exception as exc:
                # Includes HTTP 451; never try another hostname or route.
                self.error = str(exc)
                raise
            if not isinstance(payload, list):
                self.error = "PUBLIC_RESPONSE_NOT_ARRAY"
                raise ValueError(self.error)
            envelope = {"url": url, "fetched_at": datetime.now(timezone.utc).isoformat(), "payload": payload}
            path.write_text(json.dumps(envelope, ensure_ascii=False, allow_nan=False) + "\n")
        raw = path.read_bytes()
        self.sources.append({"path": str(path), "url": url, "sha256": hashlib.sha256(raw).hexdigest()})
        return envelope["payload"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cohort", type=Path, default=ROOT / "output/top50-entry-diagnostic-20261028/entry_funnel.json")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--fetch-public", action="store_true")
    parser.add_argument("--max-requests", type=int, default=50)
    parser.add_argument("--as-of", help="Evaluation UTC instant; defaults to the frozen cohort cutoff")
    args = parser.parse_args()
    output = args.output_dir.resolve()
    if ROOT / "data" in output.parents or output == ROOT / "data":
        raise ValueError("OFFLINE_OUTPUT_MUST_NOT_BE_LIVE_DATA")
    if not 1 <= args.max_requests <= 60:
        raise ValueError("PUBLIC_REQUEST_CAP_MUST_BE_1_TO_60")
    output.mkdir(parents=True, exist_ok=True)
    raw_cohort = args.cohort.read_bytes()
    cohort = json.loads(raw_cohort)
    cutoff = cohort["cutoff_utc"]
    now_ms = ms(args.as_of or cutoff)
    source_ids = {o["observation_id"] for o in cohort["observations"]}
    db_path = ROOT / "data/signal_lifecycle.sqlite3"
    with sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True) as db:
        db.execute("BEGIN")
        records = [dict(observation_id=oid, at=at, row=json.loads(payload))
                   for oid, at, payload in db.execute(
                       "SELECT observation_id,at,payload FROM entry_observations WHERE observation_id IN (" +
                       ",".join("?" for _ in source_ids) + ") ORDER BY julianday(at),observation_id", sorted(source_ids))]
        db.rollback()
    if len(records) != len(source_ids):
        raise ValueError("ARCHIVED_OBSERVATION_SET_INCOMPLETE")
    public = PublicInputs(output / "public-inputs", args.fetch_public, args.max_requests)
    grouped = {}
    for rec in records:
        grouped.setdefault(rec["row"]["symbol"], []).append(rec)
    candles, errors = {}, []
    for symbol, group in grouped.items():
        start = min(int(r["row"]["timing_plan"].get("required_history_start_ms",
                          r["row"]["timing_plan"]["timing_start_ms"])) for r in group)
        # The production watcher retains pre-arm bars, including the bars
        # needed to validate structure while its first active bar is forming.
        start = start // 900000 * 900000 - 20 * 900000
        end = max(ms(r["at"]) for r in group)
        try:
            data = public.get("/fapi/v1/klines", symbol=symbol, interval="15m", startTime=start, endTime=end, limit=1500)
            if len(data) >= 1500:
                raise ValueError("TRIGGER_HISTORY_TRUNCATED")
            candles[symbol] = data
        except Exception as exc:
            errors.append({"symbol": symbol, "phase": "trigger_history", "reason": str(exc)})
            if public.error:
                break
    output_db = output / "entry_timing_shadow.sqlite3"
    recorded, skipped, parity_conflicts = 0, Counter(), []
    conflict_source_plans, shadow_plan_ids = set(), {}
    from entry_timing import _trigger_v3_python
    for rec in records:
        row = rec["row"]
        symbol = row["symbol"]
        if symbol not in candles:
            skipped["TRIGGER_HISTORY_MISSING"] += 1
            continue
        at_ms = ms(rec["at"])
        original = row.get("timing_trigger") or {}
        # A provider may not yet have included the newest just-closed bar in
        # the original response. Do not give the replay that extra knowledge.
        known_close = (ms(row["confirmation_bar_close_utc"]) if row.get("confirmation_bar_close_utc")
                       else original.get("validation_bar_close_ms"))
        if known_close is None:
            skipped["ARCHIVED_BAR_AVAILABILITY_UNKNOWN"] += 1
            continue
        closed = [b for b in candles[symbol] if int(b[6]) < at_ms and int(b[6]) <= known_close]
        rebuilt = _trigger_v3_python(row["timing_plan"], closed, at_ms, "PULLBACK")
        if original and any(original.get(k) != rebuilt.get(k) for k in (
                "ready", "breakout_bar_close_ms", "confirmed_pivot", "validation_bar_close_ms")):
            parity_conflicts.append(rec["observation_id"])
            conflict_source_plans.add(row["plan_id"])
            skipped["ARCHIVED_TIMING_PARITY_CONFLICT"] += 1
            continue
        depth = row.get("execution_depth") or {}
        quote = {"askPrice": row.get("reference_ask"), "bidPrice": row.get("reference_bid")}
        # Some failed observations retain an old quote; validation must reject it.
        if depth.get("asks") and depth.get("bids"):
            quote = {"askPrice": depth["asks"][0][0], "bidPrice": depth["bids"][0][0]}
        observation = observe_timing_shadow(row, quote=quote, depth=depth, candles=closed,
            observed_at=parse_utc(rec["at"]), baseline_result=row)
        shadow_plan_ids[row["plan_id"]] = observation["shadow_plan_id"]
        recorded += int(record_shadow_observation(output_db, observation)["recorded"])
    entries = []
    if output_db.exists():
        with sqlite3.connect(output_db.resolve().as_uri() + "?mode=ro", uri=True) as db:
            entries = [json.loads(r[0]) for r in db.execute("SELECT payload FROM entries")]
    input_map = {}
    by_symbol = {}
    for entry in entries:
        by_symbol.setdefault(entry["symbol"], []).append(entry)
    for symbol, group in by_symbol.items():
        start = min(ms(e["quote_observed_utc"]) for e in group)
        end = min(now_ms // 300000 * 300000,
                  max(math.ceil((ms(e["quote_observed_utc"]) + 86400000) / 300000) * 300000 for e in group))
        try:
            data = public.get("/fapi/v1/klines", symbol=symbol, interval="5m", startTime=start // 300000 * 300000,
                              endTime=end - 1, limit=1500)
            if len(data) >= 1500:
                raise ValueError("EXIT_HISTORY_TRUNCATED")
            funding = public.get("/fapi/v1/fundingRate", symbol=symbol, startTime=start, endTime=end, limit=1000)
            if len(funding) >= 1000:
                raise ValueError("FUNDING_HISTORY_TRUNCATED")
            bars = [{"open_time": int(b[0]), "close_time": int(b[6]),
                     **{key: float(b[i]) for key, i in (("open", 1), ("high", 2), ("low", 3), ("close", 4))}}
                    for b in data if int(b[6]) < end]
            market = {"bars": bars, "funding": funding, "funding_checked": True,
                      "funding_start_ms": start, "through_ms": end}
            for entry in group:
                input_map[entry["shadow_id"]] = market
        except Exception as exc:
            errors.append({"symbol": symbol, "phase": "exit_and_funding", "reason": str(exc)})
            if public.error:
                break
    excluded = [shadow_plan_ids[pid] for pid in conflict_source_plans if pid in shadow_plan_ids]
    report = shadow_report(output_db, now_ms=now_ms, market_inputs=input_map, excluded_plan_ids=excluded,
                           mark_database_path=db_path.with_name("research_nav.sqlite3"))
    report["offline_replay"] = {"cohort_path": str(args.cohort.resolve()),
        "cohort_sha256": hashlib.sha256(raw_cohort).hexdigest(), "cutoff_utc": cutoff,
        "source_observations": len(records), "new_observations_recorded": recorded,
        "skipped": dict(skipped), "timing_parity_conflicts": parity_conflicts,
        "source_conflict_plan_count": len(conflict_source_plans),
        "requests_this_run": public.requests, "fetch_stopped_reason": public.error,
        "errors": errors, "sources": public.sources,
        "scope": "Archived mainnet depth at each original observation plus reconstructed closed historical bars. Research timing only, not executor compatibility or fills. Funding/price gaps or immature windows remain incomplete."}
    (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    (output / "market-inputs.json").write_text(json.dumps(input_map, ensure_ascii=False, allow_nan=False) + "\n")
    print(json.dumps({k: report.get(k) for k in ("observations", "plans", "complete_paired_plans", "variants", "net_performance_status")}, ensure_ascii=False, indent=2))
    print(json.dumps(report["offline_replay"] | {"sources": len(public.sources)}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
