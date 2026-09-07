#!/usr/bin/env python3
"""Persistent research position lifecycle and rebalance state machine.

This module records simulated position decisions only.  It never authenticates to
Binance and never sends orders; exchange execution remains a separate boundary.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import Enum
import json
import math
from pathlib import Path
import sqlite3
from typing import Any, Callable, Mapping, Sequence
import uuid

from pipeline_utils import DATA_SCHEMA_VERSION, atomic_write_json, parse_utc


POSITION_SCHEMA = """
CREATE TABLE IF NOT EXISTS positions (
    position_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    entry_run_id TEXT NOT NULL,
    entry_time_utc TEXT NOT NULL,
    entry_price REAL NOT NULL,
    original_size_notional REAL NOT NULL,
    size_notional REAL NOT NULL,
    initial_stop REAL NOT NULL,
    trailing_stop REAL,
    bars_held INTEGER NOT NULL DEFAULT 0,
    peak_pnl_r REAL NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    last_price REAL,
    last_run_id TEXT NOT NULL,
    closed_time_utc TEXT,
    exit_price REAL,
    exit_reason TEXT,
    created_utc TEXT NOT NULL,
    updated_utc TEXT NOT NULL,
    schema_version INTEGER NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_positions_one_active_symbol
ON positions(symbol) WHERE status IN ('OPEN', 'REDUCE');

CREATE INDEX IF NOT EXISTS idx_positions_status
ON positions(status, updated_utc);

CREATE TABLE IF NOT EXISTS position_events (
    event_id TEXT PRIMARY KEY,
    position_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    event_time_utc TEXT NOT NULL,
    event_type TEXT NOT NULL,
    reason TEXT NOT NULL,
    status_before TEXT,
    status_after TEXT NOT NULL,
    reference_price REAL,
    size_before_notional REAL,
    size_after_notional REAL NOT NULL,
    details_json TEXT NOT NULL,
    FOREIGN KEY (position_id) REFERENCES positions(position_id)
);

CREATE TABLE IF NOT EXISTS processed_position_runs (
    run_id TEXT PRIMARY KEY,
    processed_utc TEXT NOT NULL,
    summary_json TEXT NOT NULL
);
"""


class PositionStatus(str, Enum):
    OPEN = "OPEN"
    REDUCE = "REDUCE"
    CLOSED = "CLOSED"


class PositionEventType(str, Enum):
    OPEN = "OPEN"
    REDUCE = "REDUCE"
    STOP_MOVED = "STOP_MOVED"
    CLOSE = "CLOSE"


@dataclass(frozen=True)
class LifecyclePolicy:
    break_even_trigger_r: float = 2.0
    trailing_atr_multiple: float = 1.5
    time_stop_bars: int = 12
    time_stop_min_pnl_r: float = 1.0
    alpha_close_condition_count: int = 2
    reduced_size_fraction: float = 0.5
    rotation_score_gap: float = 0.5
    max_positions: int = 5


def ensure_position_schema(connection: sqlite3.Connection) -> None:
    connection.executescript(POSITION_SCHEMA)


def _finite(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _row_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {key: row[key] for key in row.keys()}


class PositionManager:
    """Evaluate exits first, then allocate freed slots to stronger candidates."""

    def __init__(
        self,
        connection: sqlite3.Connection,
        *,
        policy: LifecyclePolicy | None = None,
        exit_executor: Callable | None = None,
        legacy_simulation: bool = False,
    ) -> None:
        self.connection = connection
        self.connection.row_factory = sqlite3.Row
        self.policy = policy or LifecyclePolicy()
        self.exit_executor = exit_executor
        self.legacy_simulation = legacy_simulation
        self.pending_exits: list[dict[str, Any]] = []
        ensure_position_schema(connection)

    def _active_positions(self) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            """
            SELECT * FROM positions
            WHERE status IN ('OPEN', 'REDUCE')
            ORDER BY created_utc, position_id
            """
        ).fetchall()
        output = [_row_dict(row) for row in rows]
        # Keep the requested public state contract while retaining an explicit
        # UTC suffix in SQLite for older/internal consumers.
        for item in output:
            item["entry_time"] = item["entry_time_utc"]
        return output

    def _event(
        self,
        *,
        position_id: str,
        run_id: str,
        event_time_utc: str,
        event_type: PositionEventType,
        reason: str,
        status_before: str | None,
        status_after: PositionStatus,
        reference_price: float | None,
        size_before: float | None,
        size_after: float,
        details: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        event = {
            "event_id": str(uuid.uuid4()),
            "position_id": position_id,
            "run_id": run_id,
            "event_time_utc": event_time_utc,
            "event_type": event_type.value,
            "reason": reason,
            "status_before": status_before,
            "status_after": status_after.value,
            "reference_price": reference_price,
            "size_before_notional": size_before,
            "size_after_notional": size_after,
            "details": dict(details or {}),
        }
        self.connection.execute(
            """
            INSERT INTO position_events (
                event_id, position_id, run_id, event_time_utc, event_type,
                reason, status_before, status_after, reference_price,
                size_before_notional, size_after_notional, details_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event["event_id"], position_id, run_id, event_time_utc,
                event_type.value, reason, status_before, status_after.value,
                reference_price, size_before, size_after,
                json.dumps(event["details"], ensure_ascii=False, sort_keys=True),
            ),
        )
        return event

    def _close(
        self,
        position: dict[str, Any],
        *,
        run_id: str,
        event_time_utc: str,
        price: float | None,
        reason: str,
        details: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        before = float(position["size_notional"])
        details = dict(details or {})
        if not self.legacy_simulation:
            try:
                if self.exit_executor is None:
                    raise ValueError('EXECUTABLE_EXIT_QUOTE_REQUIRED')
                receipt = self.exit_executor(position, before / float(position['entry_price']), reason)
                price = float(receipt['exit_fill_price'])
                event_time_utc = receipt['exit_fill_time']
                details.update(receipt)
            except (ValueError, OSError, RuntimeError) as exc:
                self.pending_exits.append({'position_id': position['position_id'], 'reason': reason, 'error': str(exc)})
                if reason in {'HARD_STOP', 'TRAILING_ATR_STOP'} and details.get('stop_trigger_source'):
                    self.connection.execute('CREATE TABLE IF NOT EXISTS protective_triggers('
                                            'position_id TEXT PRIMARY KEY, reason TEXT NOT NULL, payload TEXT NOT NULL)')
                    self.connection.execute('INSERT OR IGNORE INTO protective_triggers VALUES(?,?,?)',
                                            (position['position_id'], reason, json.dumps(details)))
                return None
        self.connection.execute(
            """
            UPDATE positions
            SET status = 'CLOSED', size_notional = 0, last_price = ?,
                last_run_id = ?, closed_time_utc = ?, exit_price = ?,
                exit_reason = ?, updated_utc = ?
            WHERE position_id = ?
            """,
            (
                price, run_id, event_time_utc, price, reason,
                event_time_utc, position["position_id"],
            ),
        )
        return self._event(
            position_id=str(position["position_id"]), run_id=run_id,
            event_time_utc=event_time_utc, event_type=PositionEventType.CLOSE,
            reason=reason, status_before=str(position["status"]),
            status_after=PositionStatus.CLOSED, reference_price=price,
            size_before=before, size_after=0.0, details=details,
        )

    def _evaluate_existing(
        self,
        position: dict[str, Any],
        *,
        ranking: Mapping[str, dict[str, Any]],
        derivatives: Mapping[str, dict[str, Any]],
        market_regime: str,
        run_id: str,
        event_time_utc: str,
    ) -> list[dict[str, Any]]:
        symbol = str(position["symbol"])
        rank = ranking.get(symbol, {})
        derivative = derivatives.get(symbol, {})
        price = _finite(derivative.get("mark_price"))
        if self.legacy_simulation:
            price = price or _finite(rank.get('close'))
        elif not derivative.get('mark_price_fresh') or price is None:
            self.pending_exits.append({'position_id': position['position_id'], 'error': 'FRESH_MARK_REQUIRED'})
            return []
        if not self.legacy_simulation:
            try:
                mark_age = (parse_utc(event_time_utc)-parse_utc(derivative['market_event_time'])).total_seconds()
                if not -2 <= mark_age <= 15:
                    raise ValueError('mark expired')
            except (KeyError, ValueError, TypeError):
                self.pending_exits.append({'position_id': position['position_id'], 'error': 'MARK_EXPIRED_BEFORE_DECISION'})
                return []
        atr = _finite(rank.get("atr14"))
        entry = float(position["entry_price"])
        initial_stop = float(position["initial_stop"])
        trailing = _finite(position.get("trailing_stop"))
        effective_stop = max(initial_stop, trailing or initial_stop)
        risk_per_price = entry - initial_stop
        pnl_r = (
            (price - entry) / risk_per_price
            if price is not None and risk_per_price > 0
            else 0.0
        )
        peak_pnl_r = max(float(position.get("peak_pnl_r") or 0.0), pnl_r)
        bars_held = max(
            0,
            int(
                (parse_utc(event_time_utc) - parse_utc(str(position["entry_time_utc"]))).total_seconds()
                // (4 * 60 * 60)
            ),
        )
        events: list[dict[str, Any]] = []

        # Exit precedence is deterministic: protective stops, market/contract
        # emergencies, time stop, then slower alpha-decay decisions.
        if price is not None and price <= effective_stop:
            reason = "HARD_STOP" if effective_stop <= initial_stop else "TRAILING_ATR_STOP"
            events.append(
                self._close(
                    position, run_id=run_id, event_time_utc=event_time_utc,
                    price=price, reason=reason,
                    details={"effective_stop": effective_stop, "pnl_r": pnl_r,
                             "stop_trigger_source": 'MARK_PRICE' if not self.legacy_simulation else 'LEGACY_REFERENCE',
                             "stop_trigger_time": derivative.get('market_event_time'),
                             "stop_trigger_price": price,
                             "stop_trigger_received_at": derivative.get('received_at')},
                )
            )
            return events
        if market_regime == "crash":
            events.append(self._close(
                position, run_id=run_id, event_time_utc=event_time_utc,
                price=price, reason="MARKET_CRASH",
            ))
            return events
        if str(derivative.get("crowding_state")) == "blocked":
            events.append(self._close(
                position, run_id=run_id, event_time_utc=event_time_utc,
                price=price, reason="CONTRACT_RISK_BLOCKED",
                details={"oi_quadrant_4h": derivative.get("oi_quadrant_4h")},
            ))
            return events
        if not rank and not self.legacy_simulation:
            self.pending_exits.append({'position_id': position['position_id'], 'error': 'RANKING_DATA_MISSING'})
            return []
        if bars_held > self.policy.time_stop_bars and pnl_r < self.policy.time_stop_min_pnl_r:
            events.append(self._close(
                position, run_id=run_id, event_time_utc=event_time_utc,
                price=price, reason="TIME_STOP",
                details={"bars_held": bars_held, "pnl_r": pnl_r},
            ))
            return events

        alpha_flags = {
            "RANK_OUTSIDE_TOP50": int(rank.get("strength_rank") or 999999) > 50,
            "ALPHA_NON_POSITIVE": (_finite(rank.get("alpha_raw_pct")) or 0.0) <= 0,
            "CLOSE_BELOW_EMA20": (
                _finite(rank.get("close")) is not None
                and _finite(rank.get("ema20")) is not None
                and float(rank["close"]) < float(rank["ema20"])
            ),
        }
        active_flags = [name for name, triggered in alpha_flags.items() if triggered]
        if len(active_flags) >= self.policy.alpha_close_condition_count:
            events.append(self._close(
                position, run_id=run_id, event_time_utc=event_time_utc,
                price=price, reason="ALPHA_EXHAUSTION",
                details={"conditions": active_flags},
            ))
            return events

        new_status = PositionStatus(str(position["status"]))
        size = float(position["size_notional"])
        if active_flags and new_status is PositionStatus.OPEN:
            reduced_size = float(position["original_size_notional"]) * self.policy.reduced_size_fraction
            reduced_size = min(size, reduced_size)
            reduction_details = {'conditions': active_flags}
            if not self.legacy_simulation:
                try:
                    if self.exit_executor is None:
                        raise ValueError('EXECUTABLE_EXIT_QUOTE_REQUIRED')
                    receipt = self.exit_executor(position, (size-reduced_size)/entry, 'ALPHA_DECAY')
                    price = float(receipt['exit_fill_price'])
                    event_time_utc = receipt['exit_fill_time']
                    reduction_details.update(receipt)
                except (ValueError, OSError, RuntimeError) as exc:
                    self.pending_exits.append({'position_id': position['position_id'], 'error': str(exc)})
                    return []
            new_status = PositionStatus.REDUCE
            self.connection.execute(
                """
                UPDATE positions SET status = 'REDUCE', size_notional = ?,
                    last_price = ?, last_run_id = ?, updated_utc = ?
                WHERE position_id = ?
                """,
                (reduced_size, price, run_id, event_time_utc, position["position_id"]),
            )
            events.append(self._event(
                position_id=str(position["position_id"]), run_id=run_id,
                event_time_utc=event_time_utc, event_type=PositionEventType.REDUCE,
                reason="ALPHA_DECAY", status_before=str(position["status"]),
                status_after=new_status, reference_price=price,
                size_before=size, size_after=reduced_size,
                details=reduction_details,
            ))
            size = reduced_size

        new_trailing = trailing
        if peak_pnl_r >= self.policy.break_even_trigger_r and price is not None and atr is not None:
            candidate_stop = max(entry, price - self.policy.trailing_atr_multiple * atr)
            new_trailing = max(trailing or initial_stop, candidate_stop)
            if trailing is None or new_trailing > trailing:
                events.append(self._event(
                    position_id=str(position["position_id"]), run_id=run_id,
                    event_time_utc=event_time_utc,
                    event_type=PositionEventType.STOP_MOVED,
                    reason="TRAILING_ATR_RAISED", status_before=new_status.value,
                    status_after=new_status, reference_price=price,
                    size_before=size, size_after=size,
                    details={"old_stop": trailing, "new_stop": new_trailing, "peak_pnl_r": peak_pnl_r},
                ))

        self.connection.execute(
            """
            UPDATE positions
            SET trailing_stop = ?, bars_held = ?, peak_pnl_r = ?, last_price = ?,
                last_run_id = ?, updated_utc = ?
            WHERE position_id = ? AND status IN ('OPEN', 'REDUCE')
            """,
            (
                new_trailing, bars_held, peak_pnl_r, price, run_id,
                event_time_utc, position["position_id"],
            ),
        )
        return events

    def _open(
        self,
        row: dict[str, Any],
        derivative: Mapping[str, Any],
        *,
        run_id: str,
        event_time_utc: str,
        reason: str,
    ) -> dict[str, Any] | None:
        if row.get("execution_ready") is not True or row.get("entry_status") != "ready":
            return None
        entry_price = _finite(row.get("simulated_entry_price")) or _finite(
            derivative.get("simulated_entry_price")
        )
        notional = _finite(row.get("recommended_notional_usdt"))
        initial_stop = _finite(row.get("initial_stop"))
        if entry_price is None or notional is None or initial_stop is None:
            return None
        if notional <= 0 or initial_stop <= 0 or initial_stop >= entry_price:
            return None
        position_id = str(uuid.uuid4())
        entry_time_utc = str(row.get("execution_quote_time_utc") or event_time_utc)
        self.connection.execute(
            """
            INSERT INTO positions (
                position_id, symbol, entry_run_id, entry_time_utc, entry_price,
                original_size_notional, size_notional, initial_stop,
                trailing_stop, bars_held, peak_pnl_r, status, last_price,
                last_run_id, created_utc, updated_utc, schema_version
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 0, 0, 'OPEN', ?, ?, ?, ?, ?)
            """,
            (
                position_id, row["symbol"], run_id, entry_time_utc, entry_price,
                notional, notional, initial_stop, entry_price, run_id,
                event_time_utc, event_time_utc, DATA_SCHEMA_VERSION,
            ),
        )
        return self._event(
            position_id=position_id, run_id=run_id, event_time_utc=event_time_utc,
            event_type=PositionEventType.OPEN, reason=reason, status_before=None,
            status_after=PositionStatus.OPEN, reference_price=entry_price,
            size_before=None, size_after=notional,
            details={
                "strength_rank": row.get("strength_rank"),
                "strength_score": row.get("strength_score"),
                "slippage_source": derivative.get("entry_slippage_source"),
                "signal_id": (row.get('lifecycle') or {}).get('signal_id'),
                "plan_id": row.get('plan_id'),
                "setup_category": row.get('setup_category'),
                "market_event_time": row.get('market_event_time'),
                "received_at": row.get('received_at'),
                "decision_at": row.get('decision_at'),
                "fill_at": row.get('fill_at', entry_time_utc),
                "execution_model_version": row.get('execution_model_version'),
                "entry_costs": row.get('entry_costs'),
            },
        )

    def reconcile(
        self,
        *,
        run_id: str,
        event_time_utc: str,
        ranking_rows: Sequence[dict[str, Any]],
        derivative_rows: Sequence[dict[str, Any]],
        market_regime: str,
        evaluate_existing: bool = True,
    ) -> dict[str, Any]:
        # Allocation and position writes share this write reservation. A crash
        # before commit releases it; there is no approved-but-unaccounted gap.
        if not self.connection.in_transaction:
            self.connection.execute('BEGIN IMMEDIATE')
        prior = self.connection.execute(
            "SELECT summary_json FROM processed_position_runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        if prior is not None:
            self.connection.commit()
            return json.loads(str(prior["summary_json"]))

        ranking = {str(row["symbol"]): row for row in ranking_rows}
        derivatives = {str(row["symbol"]): row for row in derivative_rows}
        events: list[dict[str, Any]] = []
        exited_symbols: set[str] = set()
        with self.connection:
            # Phase 1: settle risk exits/reductions first so capital and slots are
            # reclaimed before any candidate is opened.
            for position in self._active_positions() if evaluate_existing else []:
                position_events = self._evaluate_existing(
                    position, ranking=ranking, derivatives=derivatives,
                    market_regime=market_regime, run_id=run_id,
                    event_time_utc=event_time_utc,
                )
                position_events = [event for event in position_events if event is not None]
                events.extend(position_events)
                if any(
                    event["event_type"] == PositionEventType.CLOSE.value
                    for event in position_events
                ):
                    exited_symbols.add(str(position["symbol"]))

            candidates = sorted(
                (
                    row for row in ranking_rows
                    if row.get("quality_long_pick") is True
                    and row.get("execution_ready") is True
                ),
                key=lambda row: (
                    int(row.get("quality_long_rank") or 999999),
                    int(row.get("strength_rank") or 999999),
                ),
            )
            active = self._active_positions()
            active_symbols = {str(row["symbol"]) for row in active}
            for candidate in candidates:
                symbol = str(candidate["symbol"])
                # Never close and reopen the same symbol in one evaluation run.
                if symbol in active_symbols or symbol in exited_symbols:
                    continue
                active = self._active_positions()
                if len(active) >= self.policy.max_positions:
                    if not evaluate_existing:
                        continue  # An entry-only pass cannot price a rotation.
                    weakest = min(
                        active,
                        key=lambda position: _finite(
                            ranking.get(str(position["symbol"]), {}).get("strength_score")
                        ) or -math.inf,
                    )
                    candidate_score = _finite(candidate.get("strength_score"))
                    weakest_score = _finite(
                        ranking.get(str(weakest["symbol"]), {}).get("strength_score")
                    )
                    if (
                        candidate_score is None or weakest_score is None
                        or candidate_score - weakest_score < self.policy.rotation_score_gap
                    ):
                        continue
                    weakest_derivative = derivatives.get(str(weakest["symbol"]), {})
                    exit_price = _finite(weakest_derivative.get("mark_price")) or _finite(weakest.get("last_price"))
                    rotation = self._close(
                        weakest, run_id=run_id, event_time_utc=event_time_utc,
                        price=exit_price, reason="ROTATE_SCORE_GAP",
                        details={
                            "replacement": symbol,
                            "score_gap": candidate_score - weakest_score,
                        },
                    )
                    if rotation is None:
                        continue
                    events.append(rotation)
                event = self._open(
                    candidate, derivatives.get(symbol, {}), run_id=run_id,
                    event_time_utc=event_time_utc, reason="QUALITY_PICK_ENTRY",
                )
                if event is not None:
                    events.append(event)
                    active_symbols.add(symbol)

            active_after = self._active_positions()
            summary = {
                "schema_version": DATA_SCHEMA_VERSION,
                "run_id": run_id,
                "processed_utc": _utc_now(),
                "market_regime": market_regime,
                "policy": asdict(self.policy),
                "events": events,
                "active_positions": active_after,
                "pending_exits": self.pending_exits,
                "counts": {
                    "events": len(events),
                    "open": sum(row["status"] == PositionStatus.OPEN.value for row in active_after),
                    "reduced": sum(row["status"] == PositionStatus.REDUCE.value for row in active_after),
                    "closed_this_run": sum(event["event_type"] == PositionEventType.CLOSE.value for event in events),
                },
                "execution_boundary": "research simulation only; no exchange orders are sent",
            }
            self.connection.execute(
                """
                INSERT INTO processed_position_runs (run_id, processed_utc, summary_json)
                VALUES (?, ?, ?)
                """,
                (run_id, summary["processed_utc"], json.dumps(summary, ensure_ascii=False, sort_keys=True)),
            )
        return summary


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=Path("data/binance_research.sqlite3"))
    parser.add_argument("--ranking", type=Path, default=Path("data/binance_strength_ranking.json"))
    parser.add_argument("--derivatives", type=Path, default=Path("data/binance_derivatives_top50.json"))
    parser.add_argument("--output", type=Path, default=Path("data/position_state.json"))
    parser.add_argument("--rotation-score-gap", type=float, default=0.5)
    parser.add_argument("--max-positions", type=int, default=5)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    ranking_payload = json.loads(args.ranking.read_text(encoding="utf-8"))
    derivative_payload = json.loads(args.derivatives.read_text(encoding="utf-8"))
    metadata = ranking_payload["metadata"]
    run_id = str(metadata["execution_id"])
    policy = LifecyclePolicy(
        rotation_score_gap=args.rotation_score_gap,
        max_positions=args.max_positions,
    )
    connection = sqlite3.connect(args.database, timeout=30.0)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA busy_timeout = 30000")
    try:
        from position_guard import fresh_mark, exit_quote
        manager = PositionManager(connection, policy=policy, exit_executor=exit_quote)
        live = {row['symbol']: dict(row) for row in derivative_payload.get('symbols', [])}
        for position in manager._active_positions():
            symbol = position['symbol']
            try:
                live.setdefault(symbol, {'symbol': symbol}).update(fresh_mark(symbol))
            except (ValueError, OSError, RuntimeError):
                live.setdefault(symbol, {'symbol': symbol})['mark_price_fresh'] = False
        summary = manager.reconcile(
            run_id=run_id,
            event_time_utc=_utc_now(),
            ranking_rows=ranking_payload.get("ranking", []),
            derivative_rows=list(live.values()),
            market_regime=str(metadata.get("market_regime", {}).get("state") or "unknown"),
        )
    finally:
        connection.close()
    atomic_write_json(args.output, summary)
    print(json.dumps(summary["counts"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
