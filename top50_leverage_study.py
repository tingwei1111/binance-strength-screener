"""Prospective research ledger for three single-position long portfolios on formal READY quotes."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal, ROUND_CEILING
from functools import partial
import hashlib
from itertools import product
import json
from pathlib import Path
import sqlite3

from binance_history_cache import FIVE_MINUTES_MS as STEP, fetch_closed_klines, fetch_published_funding
from derivatives_enrichment import fetch_json, futures_url
from execution_audit import validate_depth
from execution_risk import RiskPolicy, number, rounded, size_limits, stop_compatibility
from execution_service import spread_bps
from execution_signals import SUPPORTED_STRATEGY_VERSIONS, load_verified_signals
from pipeline_utils import atomic_write_json, canonical_sha256, exclusive_lock, parse_utc, PipelineBusyError
from strategy_policy import CURRENT_STRATEGY_VERSION
from research_accounting import (ACCOUNTING_VERSION, DAY_MS as DAY, FEE_RATE, EXIT_SLIPPAGE,
                                 horizon_ms, settle_exit)
from strategy_research import frozen_strength_rank, funding_cost, portfolio_order_key

BRANCHES = {"original_4x": 4, "original_20x": 20, "retest_wick_20x": 20}
STUDY = "prospective-leverage-v2.18"
DATABASE = "top50_leverage_study_v218.sqlite3"
LEGACY_DATABASE = "top50_leverage_study.sqlite3"
REPORT = "top50_leverage_study.json"


def _ms(stamp):
    return int(parse_utc(stamp).timestamp() * 1000)


def _init(db, now):
    db.executescript(
        """
      CREATE TABLE IF NOT EXISTS launch(id INTEGER PRIMARY KEY CHECK(id=1), started_utc TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS samples(id TEXT PRIMARY KEY, at_ms INTEGER NOT NULL, plan_id TEXT NOT NULL,
                                         payload TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS samples_clock ON samples(at_ms,id);
      CREATE TABLE IF NOT EXISTS decisions(branch TEXT, sample TEXT, reason TEXT NOT NULL, PRIMARY KEY(branch,sample));
      CREATE TABLE IF NOT EXISTS positions(branch TEXT, plan_id TEXT, symbol TEXT NOT NULL, entry_ms INTEGER,
                                           plan TEXT NOT NULL, exit_ms INTEGER, outcome TEXT, net REAL,
                                           settlement TEXT, PRIMARY KEY(branch,plan_id));
      CREATE UNIQUE INDEX IF NOT EXISTS one_slot ON positions(branch) WHERE exit_ms IS NULL;
      CREATE TABLE IF NOT EXISTS capture(id INTEGER PRIMARY KEY CHECK(id=1), at_ms INTEGER, state TEXT,
                                         checked_utc TEXT, signals INTEGER);
      CREATE TABLE IF NOT EXISTS coverage(checked_utc TEXT PRIMARY KEY, captured_ready INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS coverage_versions(checked_utc TEXT PRIMARY KEY, version TEXT NOT NULL);
    """
    )
    db.execute("INSERT OR IGNORE INTO launch VALUES(1,?)", (now.isoformat(),))
    return parse_utc(db.execute("SELECT started_utc FROM launch").fetchone()[0])


def _matched_json(directory, name, manifest):
    raw = (directory / name).read_bytes()
    if len(raw) != manifest["bytes"] or hashlib.sha256(raw).hexdigest() != manifest["sha256"]:
        raise ValueError("RESEARCH_SOURCE_CHANGED")
    return json.loads(raw)


def _wick(directory, row):
    timing = row.get("timing_trigger") or {}
    end = timing.get("retest_bar_close_ms")
    if type(end) is not int or end >= _ms(row["quote_observed_utc"]) or (end + 1) % 900000:
        return None
    shadow = row.get("timing_shadow") or {}
    if not shadow.get("observation_id"):
        return None
    path = directory / "entry_timing_shadow.sqlite3"
    if not path.is_file():
        return None
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        found = db.execute(
            "SELECT payload FROM observations WHERE id=?", (shadow["observation_id"],)
        ).fetchone()
    if not found:
        return None
    obs = json.loads(found[0])
    if (
        obs["source_plan_id"] != row["plan_id"]
        or obs["symbol"] != row["symbol"]
        or parse_utc(obs["observed_at"]) != parse_utc(row["quote_observed_utc"])
        or obs["inputs"]["depth"] != row["execution_depth"]
    ):
        return None
    bars = [b for b in obs["inputs"]["candles"] if b[6] == end and b[0] == end + 1 - 900000]
    if len(bars) != 1:
        return None
    bar = bars[0]
    op, hi, low, close = map(number, bar[1:5])
    return str(low) if 0 < low <= min(op, close) <= max(op, close) <= hi else None


def _capture(directory, db, now, start):
    feed_path = directory / "trade_signals.json"
    feed = json.loads(feed_path.read_bytes())
    signals = load_verified_signals(feed_path, now)
    if canonical_sha256(feed.get("signals")) != canonical_sha256(signals):
        raise ValueError("RESEARCH_SOURCE_CHANGED")
    ready = _matched_json(directory, "execution_ready.json", feed["sources"]["ready"])
    commit = _matched_json(directory, "data_commit.json", feed["sources"]["commit"])
    version = commit["versions"]["strategy_version"]
    if version not in SUPPORTED_STRATEGY_VERSIONS or any(s["strategy_version"] != version for s in signals):
        raise ValueError("INCOMPATIBLE_LEVERAGE_STUDY_VERSION")
    checked = feed["checked_utc"]
    rows = {(r["plan_id"], r["symbol"]): r for r in ready["candidates"]}
    if len(rows) != len(ready["candidates"]):
        raise ValueError("DUPLICATE_READY_ORDER_EVIDENCE")
    active = [s for s in signals if parse_utc(s["observed_at"]) >= start and not s["test_only"]]
    if active:
        universe = _matched_json(
            directory, "binance_universe.json", commit["artifacts"]["binance_universe.json"]
        )
        if universe["metadata"]["execution_id"] != feed["source_execution_id"]:
            raise ValueError("UNIVERSE_GENERATION_MISMATCH")
        symbols = {r["symbol"]: r for r in universe["symbols"]}
    for signal in active:
        row = rows[signal["plan_id"], signal["symbol"]]
        symbol = symbols.get(signal["symbol"], {})
        try:
            wick = _wick(directory, row)
        except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, IndexError):
            wick = None
        evidence = {
            # Freeze the same-time ordering evidence from the verified READY
            # snapshot. Never infer historical ranks from the latest scan.
            "signal": dict(signal, strength_rank=frozen_strength_rank(row),
                           candidate_id=row.get("candidate_id")),
            "selection_id": (row.get("lifecycle") or {}).get("signal_id") or signal["signal_id"],
            "depth": row.get("execution_depth"),
            "universe": symbol,
            "wick": wick,
            "publication": feed["publication_id"],
        }
        key = canonical_sha256([signal["signal_id"], signal["observed_at"]])
        db.execute(
            "INSERT OR IGNORE INTO samples VALUES(?,?,?,?)",
            (key, _ms(signal["observed_at"]), signal["plan_id"], json.dumps(evidence, allow_nan=False)),
        )
    return checked, len(active), version


def _plan(sample, branch):
    sig, book, info = sample["signal"], sample["depth"], sample["universe"]
    if (
        info.get("futures_status"),
        info.get("contract_type"),
        info.get("quote_asset"),
        info.get("margin_asset"),
    ) != ("TRADING", "PERPETUAL", "USDT", "USDT"):
        raise ValueError("INSTRUMENT_UNAVAILABLE")
    validate_depth(book, parse_utc(sig["observed_at"]), after_ms=_ms(sig["confirmation_at"]))
    if _ms(sig["observed_at"]) - int(book.get("T", book.get("E"))) > 10000:
        raise ValueError("DEPTH_TOO_OLD")
    ask, bid = number(book["asks"][0][0]), number(book["bids"][0][0])
    if spread_bps(ask, bid) > 20:
        raise ValueError("SPREAD_LIMIT")
    tick = number(info["futures_tick_size"])
    limit = rounded(
        min(
            number(sig["entry_high"]),
            ask * (1 + min(Decimal(20), number(sig["max_entry_slippage_bps"])) / 10000),
        ),
        tick,
    )
    if not number(sig["entry_low"]) <= ask <= limit:
        raise ValueError("ENTRY_ZONE")
    if branch == "retest_wick_20x" and sample["wick"] is None:
        raise ValueError("RETEST_WICK_UNAVAILABLE")
    stop = rounded(sample["wick"] if branch == "retest_wick_20x" else sig["stop_price"], tick)
    if not 0 < stop < ask:
        raise ValueError("INVALID_STOP")
    policy = RiskPolicy(leverage=BRANCHES[branch], max_notional_usdt="2000")
    check = stop_compatibility(limit, stop, policy.leverage)
    if not check["stop_rule_pass"]:
        raise ValueError(check["reason"])
    size = size_limits(
        limit,
        stop,
        policy=policy,
        signal_quantity=sig["quantity"],
        signal_risk_usdt=sig["max_risk_usdt"],
        signal_notional_usdt=sig["max_notional_usdt"],
    )
    qty = rounded(size["quantity_unrounded"], info["futures_step_size"])
    minimum = number(info["futures_min_notional_usdt"])
    if minimum <= 0 or qty <= 0 or qty * ask < minimum:
        raise ValueError("MIN_NOTIONAL")
    remaining, cost = qty, Decimal(0)
    for p, v in book["asks"]:
        price, volume = number(p), number(v)
        if price > limit:
            break
        take = min(remaining, volume)
        cost += take * price
        remaining -= take
        if not remaining:
            break
    if remaining:
        raise ValueError("INSUFFICIENT_CAPTURED_DEPTH")
    fill = cost / qty
    target = ((2 * fill - stop) / tick).to_integral_value(rounding=ROUND_CEILING) * tick
    return {
        k: str(v)
        for k, v in dict(
            fill=fill, stop=stop, target=target, qty=qty, limit=limit, estimated_risk=qty * size["risk_unit"]
        ).items()
    }


class _Public:
    def __init__(self, directory, as_of):
        self.args = dict(
            path=directory / "binance_history_cache.sqlite3",
            now_ms=as_of,
            fetch=partial(fetch_json, attempts=1, timeout_seconds=12),
            make_url=futures_url,
        )

    def bars(self, symbol, start, end):
        return fetch_closed_klines(symbol, interval="5m", start_ms=start, end_ms=end, **self.args)

    def funding(self, symbol, start, end):
        return fetch_published_funding(symbol, start_ms=start, end_ms=end, **self.args)


def _outcome(position, cutoff, market):
    symbol, start, blob = position
    plan = json.loads(blob)
    first = start // STEP * STEP
    end = min(horizon_ms(start), cutoff // STEP * STEP)
    if end <= first:
        return None
    result = settle_exit(entry_ms=start, entry_price=plan["fill"], initial_stop=plan["stop"],
                         target_price=plan["target"], quantity=plan["qty"], symbol=symbol,
                         bars=market.bars(symbol, first, end), through_ms=end, reserve_partial=True,
                         funding=lambda until: market.funding(symbol, start, until))
    if result is None:
        return None
    if result.ambiguity:
        return result.exit_ms, "AMBIGUOUS", None, {"reason": result.ambiguity}
    label = "TARGET_1R" if result.reason == "TARGET" else result.reason
    return result.exit_ms, label, float(result.net), dict(
        exit_price=str(result.price), fees=str(result.fees), exit_slippage=str(result.slip),
        funding=str(result.funding), accounting_version=ACCOUNTING_VERSION)


def _legacy_outcome(position, cutoff, market):
    """Finish only previously open v1 slots with the original inclusive funding boundary."""
    symbol, start, blob = position
    p = json.loads(blob)
    fill, qty, stop, target = (number(p[k]) for k in ("fill", "qty", "stop", "target"))
    first = start // STEP * STEP
    horizon = (start + DAY + STEP - 1) // STEP * STEP
    end = min(horizon, cutoff // STEP * STEP)
    if end <= first:
        return None
    bars = market.bars(symbol, first, end)
    expected = first
    partial_touch = False
    for bar in bars:
        op, high, low, close = map(number, bar[1:5])
        if (
            bar[0] != expected
            or bar[6] + 1 != expected + STEP
            or not 0 < low <= min(op, close) <= max(op, close) <= high
        ):
            raise ValueError("INCOMPLETE_OR_INVALID_5M_PATH")
        expected += STEP
        stopped, took = low <= stop, high >= target
        if bar[0] < start:
            partial_touch = stopped or took
            # A crossing before the observed quote cannot establish a later fill.
            continue
        if stopped or took or expected == horizon:
            if partial_touch or (stopped and took):
                return expected, "AMBIGUOUS", None, {"reason": "PARTIAL_ENTRY_BAR_OR_BOTH_LEVELS"}
            exit_price = min(op, stop) if stopped else target if took else close
            events = market.funding(symbol, start, expected)
            fees = qty * (fill + exit_price) * number(FEE_RATE)
            slip = qty * exit_price * number(EXIT_SLIPPAGE)
            funding = number(funding_cost(events, start, expected, float(qty)))
            net = qty * (exit_price - fill) - fees - slip - funding
            return (
                expected,
                "STOP" if stopped else "TARGET_1R" if took else "TIME_24H",
                float(net),
                dict(
                    exit_price=str(exit_price), fees=str(fees), exit_slippage=str(slip), funding=str(funding)
                ),
            )
    if expected != end:
        raise ValueError("INCOMPLETE_OR_INVALID_5M_PATH")
    return None


def _advance(db, branch, cutoff, market, *, legacy=False):
    row = db.execute(
        "SELECT plan_id,symbol,entry_ms,plan FROM positions WHERE branch=? AND exit_ms IS NULL", (branch,)
    ).fetchone()
    if not row:
        return
    outcome = (_legacy_outcome if legacy else _outcome)(row[1:], cutoff, market)
    if outcome:
        end, label, net, details = outcome
        with db:
            db.execute(
                "UPDATE positions SET exit_ms=?,outcome=?,net=?,settlement=? "
                "WHERE branch=? AND plan_id=? AND exit_ms IS NULL",
                (end, label, net, json.dumps(details), branch, row[0]),
            )


def _decide(db, scenario, plan_id, at, sample):
    branch = _portfolio_key(sample["signal"]["strategy_version"], scenario)
    active = db.execute(
        "SELECT 1 FROM positions WHERE branch=? AND (plan_id=? OR exit_ms IS NULL OR exit_ms>?)",
        (branch, plan_id, at),
    ).fetchone()
    if active:
        return "ALREADY_ENTERED_OR_SLOT_OCCUPIED"
    daily, uncertain = db.execute(
        "SELECT coalesce(sum(net),0),count(*)-count(net) FROM positions "
        "WHERE branch=? AND exit_ms BETWEEN ? AND ?",
        (branch, at // DAY * DAY, at),
    ).fetchone()
    if uncertain or daily <= -20:
        return "DAILY_PNL_UNKNOWN" if uncertain else "DAILY_LOSS_LIMIT"
    try:
        plan = _plan(sample, scenario)
    except (ValueError, TypeError, ArithmeticError, KeyError, IndexError) as exc:
        return str(exc) if isinstance(exc, ValueError) else "INVALID_EVIDENCE"
    db.execute(
        "INSERT INTO positions(branch,plan_id,symbol,entry_ms,plan) VALUES(?,?,?,?,?)",
        (branch, plan_id, sample["signal"]["symbol"], at, json.dumps(plan)),
    )
    return "SIMULATED_ENTRY"


def _portfolio_key(version, name):
    # Existing portfolios keep their original keys so pending 2.12 exits can settle.
    return name if version == "2.12.0" else f"{version}/{name}"


def _selection_key(record):
    plan_id, sample_id, at, payload = record
    signal = payload["signal"]
    legacy_id = payload.get("selection_id") or signal.get("signal_id") or plan_id
    return portfolio_order_key(signal, at, legacy_id), sample_id


def _process(db, now_ms, market):
    incomplete = {}
    for version, name in product(sorted(SUPPORTED_STRATEGY_VERSIONS), BRANCHES):
        branch = _portfolio_key(version, name)
        try:
            records = db.execute(
                "SELECT s.plan_id,s.id,s.at_ms,s.payload FROM samples s WHERE s.at_ms<=? AND "
                "json_extract(s.payload,'$.signal.strategy_version')=? AND "
                "NOT EXISTS(SELECT 1 FROM decisions d WHERE d.branch=? AND d.sample=s.id) "
                "ORDER BY s.at_ms",
                (now_ms, version, branch),
            ).fetchall()
            samples = [(plan, key, at, json.loads(raw)) for plan, key, at, raw in records]
            for plan_id, key, at, payload in sorted(samples, key=_selection_key):
                _advance(db, branch, at, market)
                with db:
                    reason = _decide(db, name, plan_id, at, payload)
                    db.execute("INSERT INTO decisions VALUES(?,?,?)", (branch, key, reason))
            _advance(db, branch, now_ms, market)
        except (ValueError, RuntimeError, OSError, ArithmeticError, KeyError, TypeError, IndexError) as exc:
            incomplete[branch] = type(exc).__name__ + ": " + str(exc)[:120]
    return incomplete


def _summary(db, started, now, incomplete):
    captured = db.execute("SELECT state,checked_utc,signals,version FROM capture "
                          "LEFT JOIN coverage_versions USING(checked_utc) WHERE id=1").fetchone()
    version = captured[3] or CURRENT_STRATEGY_VERSION
    n, s = db.execute("SELECT count(*),count(distinct plan_id) FROM samples "
                      "WHERE json_extract(payload,'$.signal.strategy_version')=?", (version,)).fetchone()
    publications = db.execute("SELECT count(*) FROM coverage LEFT JOIN coverage_versions USING(checked_utc) "
                              "WHERE coalesce(version,'2.12.0')=?", (version,)).fetchone()[0]
    groups = {}
    for name in BRANCHES:
        branch = _portfolio_key(version, name)
        entries, opens, uncertain, net, priced = db.execute(
            "SELECT count(*), count(*) FILTER(WHERE exit_ms IS NULL),count(*) FILTER(WHERE outcome='AMBIGUOUS'),"
            "sum(net),count(net) FROM positions WHERE branch=?",
            (branch,),
        ).fetchone()
        groups[name] = dict(
            entries=entries,
            open_positions=opens,
            ambiguous=uncertain,
            priced_exits=priced,
            net_usdt=net,
            decisions=dict(
                db.execute("SELECT reason,count(*) FROM decisions WHERE branch=? GROUP BY reason", (branch,))
            ),
            data_gap=incomplete.get(branch),
        )
    return dict(
        study=STUDY,
        accounting_version=ACCOUNTING_VERSION,
        strategy_version=version,
        started_utc=started.isoformat(),
        as_of=now.isoformat(),
        can_authorize_execution=False,
        source_status=captured[0],
        source_checked_utc=captured[1],
        snapshot_ready=captured[2],
        verified_publications=publications,
        unique_ready_plans=s,
        captured_quotes=n,
        scenarios=groups,
        assumptions={
            "position_slots_per_branch": 1,
            "risk_budget_usdt": 5,
            "max_margin_usdt": 100,
            "max_notional_usdt": 2000,
            "max_daily_loss_usdt": 20,
            "fee_bps_per_side": FEE_RATE*10000,
            "exit_slippage_bps": EXIT_SLIPPAGE*10000,
            "order": "formal portfolio_order_key, using rank frozen at publication for ranked strategies",
            "margin_reference": "CROSSED",
            "spread_limit_bps": 20,
            "target_r": 1,
            "max_holding_hours": 24,
            "entry": "archived public asks VWAP at quoted decision",
            "coverage": "captured formal READY after launch only; net sums priced exits only; "
            "risk budget includes estimated trading fees but not actual gap or exit impact; "
            "no exchange or account fills; "
            "entry-bar ambiguity withholds P&L and reserves slot until a later certain exit or timeout; "
            "exchange lot upper/lower bounds and actual liquidation are not measured",
        },
    )


def _finish_legacy(directory, now_ms, market):
    """No old samples are reallocated. Existing test ledgers keep all historical fills."""
    path = directory / LEGACY_DATABASE
    report = {"included_in_current_study": False, "pending": 0, "data_gaps": {}}
    if not path.is_file():
        return report
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True, timeout=4)) as db:
            open_slots = db.execute("SELECT branch FROM positions WHERE exit_ms IS NULL").fetchall()
            for branch, in open_slots:
                try:
                    _advance(db, branch, now_ms, market, legacy=True)
                except (ValueError, RuntimeError, OSError, ArithmeticError, KeyError, TypeError, IndexError) as exc:
                    report["data_gaps"][branch] = type(exc).__name__
            report["pending"] = db.execute("SELECT count(*) FROM positions WHERE exit_ms IS NULL").fetchone()[0]
    except sqlite3.Error as exc:
        report.update(pending=None, ledger_error=type(exc).__name__)
    return report


def refresh_leverage_study(directory, *, capture_only=False, now=None, market=None):
    directory = Path(directory)
    now = now or datetime.now(timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    with closing(sqlite3.connect(directory / DATABASE, timeout=4)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        with db:
            started = _init(db, now)
        with db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("SAVEPOINT candidate_batch")
            try:
                checked, count, version = _capture(directory, db, now, started)
                state = "verified"
                previous = db.execute("SELECT coalesce(version,'2.12.0') FROM coverage "
                                      "LEFT JOIN coverage_versions USING(checked_utc) WHERE checked_utc=?",
                                      (checked,)).fetchone()
                if previous and previous[0] != version:
                    raise ValueError("LEVERAGE_STUDY_PUBLICATION_VERSION_CONFLICT")
                db.execute("INSERT OR IGNORE INTO coverage VALUES(?,?)", (checked, count))
                db.execute("INSERT OR IGNORE INTO coverage_versions VALUES(?,?)", (checked, version))
            except (ValueError, OSError, KeyError, TypeError, IndexError) as exc:
                db.execute("ROLLBACK TO candidate_batch")
                checked, count, state = None, None, "SOURCE_UNAVAILABLE: " + str(exc)[:100]
            db.execute("RELEASE candidate_batch")
            db.execute(
                "INSERT INTO capture VALUES(1,?,?,?,?) ON CONFLICT(id) DO UPDATE SET "
                "at_ms=excluded.at_ms,state=excluded.state,checked_utc=excluded.checked_utc,signals=excluded.signals "
                "WHERE excluded.at_ms>=capture.at_ms",
                (now_ms, state, checked, count),
            )
        if capture_only:
            return {
                "study": STUDY,
                "source_status": state,
                "snapshot_ready": count,
                "can_authorize_execution": False,
            }
        try:
            with exclusive_lock(directory / ".leverage_study.lock"):
                prices = market or _Public(directory, now_ms)
                gaps = _process(db, now_ms, prices)
                report = _summary(db, started, now, gaps)
                report["legacy_settlement"] = _finish_legacy(directory, now_ms, prices)
                atomic_write_json(directory / REPORT, report)
                return report
        except PipelineBusyError:
            return {"study": STUDY, "status": "busy", "can_authorize_execution": False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, default=Path(__file__).resolve().parent / "data")
    print(json.dumps(refresh_leverage_study(parser.parse_args().directory), ensure_ascii=False))
