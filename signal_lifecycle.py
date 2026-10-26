"""Versioned signal decisions and append-only audit history (no exchange orders)."""
from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from enum import Enum
import json
import math
import sqlite3
from typing import Any, Mapping

from pipeline_utils import canonical_sha256, parse_utc


class SignalState(str, Enum):
    WATCH = 'WATCH'
    ACTIVE = 'ACTIVE'
    EXPIRED = 'EXPIRED'
    INVALIDATED = 'INVALIDATED'
    CLOSED = 'CLOSED'


class EntryState(str, Enum):
    WAIT = 'WAIT'
    READY = 'READY'
    ENTERED = 'ENTERED'
    MISSED = 'MISSED'


class EntryMode(str, Enum):
    BREAKOUT = 'BREAKOUT'
    PULLBACK = 'PULLBACK'
    RECLAIM = 'RECLAIM'


@dataclass(frozen=True)
class Signal:
    signal_id: str
    strategy_version: str
    symbol: str
    created_at: str
    as_of_timestamp: str
    expires_at: str
    reference_price: float
    breakout_level: float
    atr_at_signal: float
    entry_zone_low: float
    entry_zone_high: float
    invalidation_price: float
    entry_mode: EntryMode = EntryMode.PULLBACK
    signal_state: SignalState = SignalState.WATCH
    entry_state: EntryState = EntryState.WAIT
    price_condition: str = 'NORMAL'
    current_price: float | None = None
    extension_in_atr: float | None = None
    decision_reason: str = 'CREATED'
    order_state: str = 'NOT_SUBMITTED'
    schema_version: int = 2

    def __post_init__(self) -> None:
        prices = (self.reference_price, self.breakout_level, self.atr_at_signal,
                  self.entry_zone_low, self.entry_zone_high, self.invalidation_price)
        if not all(math.isfinite(x) and x > 0 for x in prices):
            raise ValueError('signal requires positive finite price/ATR inputs')
        if not self.invalidation_price < self.entry_zone_low <= self.entry_zone_high:
            raise ValueError('invalid signal zone/stop ordering')


def from_mapping(row: Mapping[str, Any]) -> Signal:
    names = Signal.__dataclass_fields__
    values = {k: v for k, v in row.items() if k in names}
    for key, kind in [('entry_mode', EntryMode), ('signal_state', SignalState), ('entry_state', EntryState)]:
        if key in values:
            values[key] = kind(values[key])
    return Signal(**values)


def _native_decision(operation: str, signal: Signal, at: datetime, **values) -> Signal:
    import strategy_core
    if at.tzinfo is None or at.utcoffset() is None:
        raise TypeError('lifecycle observation requires a timezone-aware datetime')
    delta = at.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    at_us = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    return from_mapping(strategy_core.call(operation, signal=asdict(signal), at=at.isoformat(), at_us=at_us, **values))


def expire(signal: Signal, *, at: datetime) -> Signal:
    import strategy_core
    if strategy_core.backend() == 'python':
        return _expire_python(signal, at=at)
    return _native_decision('lifecycle_expire', signal, at)


def _expire_python(signal: Signal, *, at: datetime) -> Signal:
    """Expiry is a clock decision and must work during a market-data outage."""
    if (signal.entry_state == EntryState.ENTERED or
            signal.signal_state in {SignalState.EXPIRED, SignalState.INVALIDATED, SignalState.CLOSED}):
        return signal
    if at >= parse_utc(signal.expires_at):
        return replace(signal, as_of_timestamp=at.isoformat(), signal_state=SignalState.EXPIRED,
                       entry_state=EntryState.MISSED, decision_reason='TTL_EXPIRED')
    return signal


def decide(signal: Signal, *, at: datetime, price: float, confirmed: bool,
           execution_checks_pass: bool, max_extension_atr: float = 1.5) -> Signal:
    import strategy_core
    values = dict(price=price, confirmed=confirmed, execution_checks_pass=execution_checks_pass,
                  max_extension_atr=max_extension_atr)
    if strategy_core.backend() == 'python':
        return _decide_python(signal, at=at, **values)
    return _native_decision('lifecycle_decide', signal, at, **values)


def _decide_python(signal: Signal, *, at: datetime, price: float, confirmed: bool,
           execution_checks_pass: bool, max_extension_atr: float = 1.5) -> Signal:
    """Pure decision: zone contact never asserts an order or fill.

    Invalidation takes precedence over expiry; terminal states never reactivate.
    Confirmation is supplied only by the closed-bar adapter. Missing or stale
    observations must not be passed as confirmation by the caller.
    """
    if not math.isfinite(price) or price <= 0:
        raise ValueError('invalid observation price')
    if at <= parse_utc(signal.as_of_timestamp):
        return signal
    if signal.signal_state in {SignalState.EXPIRED, SignalState.INVALIDATED, SignalState.CLOSED}:
        return signal
    result = replace(signal, as_of_timestamp=at.isoformat(), current_price=price,
                     extension_in_atr=(price - signal.reference_price) / signal.atr_at_signal)
    if signal.entry_state == EntryState.ENTERED:
        return result  # Position manager owns exits after an actual simulated fill.
    if price <= signal.invalidation_price:
        return replace(result, signal_state=SignalState.INVALIDATED, entry_state=EntryState.MISSED,
                       decision_reason='INVALIDATION_PRICE_BREACHED')
    if at >= parse_utc(signal.expires_at):
        return replace(result, signal_state=SignalState.EXPIRED, entry_state=EntryState.MISSED,
                       decision_reason='TTL_EXPIRED')
    extended = result.extension_in_atr > max_extension_atr
    in_zone = signal.entry_zone_low <= price <= signal.entry_zone_high
    activated = signal.signal_state == SignalState.ACTIVE or confirmed
    mode_ok = price >= signal.breakout_level if signal.entry_mode == EntryMode.BREAKOUT else in_zone
    ready = activated and in_zone and mode_ok and confirmed and execution_checks_pass and not extended
    return replace(result,
                   signal_state=SignalState.ACTIVE if activated else SignalState.WATCH,
                   entry_state=EntryState.READY if ready else EntryState.WAIT,
                   price_condition='EXTENDED' if extended else signal.entry_mode.value if in_zone else 'NORMAL',
                   decision_reason='CONFIRMED_AND_EXECUTABLE' if ready else
                   'PRICE_EXTENDED' if extended else
                   'WAIT_ENTRY_ZONE' if not in_zone else
                   'WAIT_BREAKOUT_LEVEL' if not mode_ok else
                   'WAIT_15M_CONFIRMATION' if not confirmed else 'EXECUTION_CHECK_FAILED')


def record(connection: sqlite3.Connection, signal: Signal) -> None:
    """Append distinct state transitions; repeated observations are idempotent.

    Database triggers prevent accidental edits/deletes of the event ledger.
    Latest snapshots and their transition event are committed together.
    """
    connection.executescript('''
    CREATE TABLE IF NOT EXISTS lifecycle_signals(signal_id TEXT PRIMARY KEY, payload TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS lifecycle_events(
      event_id TEXT PRIMARY KEY, signal_id TEXT NOT NULL, at TEXT NOT NULL, payload TEXT NOT NULL);
    CREATE TRIGGER IF NOT EXISTS lifecycle_no_update BEFORE UPDATE ON lifecycle_events
      BEGIN SELECT RAISE(ABORT, 'immutable event'); END;
    CREATE TRIGGER IF NOT EXISTS lifecycle_no_delete BEFORE DELETE ON lifecycle_events
      BEGIN SELECT RAISE(ABORT, 'immutable event'); END;
    ''')
    payload = asdict(signal)
    with connection:
        old = connection.execute('SELECT payload FROM lifecycle_signals WHERE signal_id=?', (signal.signal_id,)).fetchone()
        previous = json.loads(old[0]) if old else {}
        if previous and parse_utc(previous['as_of_timestamp']) > parse_utc(signal.as_of_timestamp):
            return
        fields = ('signal_state', 'entry_state', 'price_condition', 'order_state', 'decision_reason',
                  'entry_zone_low', 'entry_zone_high')
        if not previous or any(previous.get(k) != payload[k] for k in fields):
            connection.execute('INSERT OR IGNORE INTO lifecycle_events VALUES(?,?,?,?)',
                               (canonical_sha256(payload), signal.signal_id, signal.as_of_timestamp, json.dumps(payload)))
        connection.execute('INSERT INTO lifecycle_signals VALUES(?,?) ON CONFLICT(signal_id) DO UPDATE SET payload=excluded.payload',
                           (signal.signal_id, json.dumps(payload)))


def execution_receipt(signal: Signal, *, at: datetime, order_state: str,
                      simulated: bool = True) -> Signal:
    import strategy_core
    if strategy_core.backend() == 'python':
        return _execution_receipt_python(signal, at=at, order_state=order_state, simulated=simulated)
    return _native_decision('lifecycle_receipt', signal, at, order_state=order_state, simulated=simulated)


def _execution_receipt_python(signal: Signal, *, at: datetime, order_state: str,
                      simulated: bool = True) -> Signal:
    """Only the execution adapter may assert submission or fill, never a candle."""
    allowed = {
        'NOT_SUBMITTED': {'SUBMITTED', 'MISSED'},
        'SUBMITTED': {'PARTIALLY_FILLED', 'FILLED', 'MISSED'},
        'PARTIALLY_FILLED': {'PARTIALLY_FILLED', 'FILLED', 'CANCELLED_REMAINDER'},
        'FILLED': {'CLOSED'}, 'CANCELLED_REMAINDER': {'CLOSED'},
    }
    if at < parse_utc(signal.as_of_timestamp):
        raise ValueError('out-of-order execution receipt')
    if order_state not in allowed.get(signal.order_state, set()):
        raise ValueError('invalid execution transition')
    if signal.order_state == 'NOT_SUBMITTED' and order_state == 'SUBMITTED' and signal.entry_state != EntryState.READY:
        raise ValueError('submission requires READY')
    entered = order_state in {'PARTIALLY_FILLED', 'FILLED', 'CANCELLED_REMAINDER'}
    return replace(signal, as_of_timestamp=at.isoformat(), order_state=order_state,
                   entry_state=EntryState.ENTERED if entered else EntryState.MISSED if order_state == 'MISSED' else signal.entry_state,
                   signal_state=SignalState.CLOSED if order_state == 'CLOSED' else signal.signal_state,
                   decision_reason=('SIMULATED_' if simulated else 'EXCHANGE_') + order_state)
