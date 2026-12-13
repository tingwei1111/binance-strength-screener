"""Durable execution journal for paper trading and Binance Futures testnet.

The signal claim is the idempotency boundary.  A previously claimed signal is
never replaced, even after a restart or a terminal failure.  Order identities
and their original request are immutable; reconciliation may update only the
response and status.  Every mutation also appends an audit event.

This module does not send orders and deliberately has no live-trading mode.
Callers must not pass unlabelled secrets.  Known credential fields and signed
URL parameters are redacted before serialization, including in audit events.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator


MODES = frozenset({"paper", "testnet"})
_METADATA = frozenset({"mode", "signal_id", "status", "signal", "created_at", "updated_at"})
_SECRET_KEYS = frozenset({
    "apikey", "apisecret", "secret", "secretkey", "signature", "authorization",
    "proxyauthorization", "xmbxapikey", "password", "passwd", "token",
    "accesstoken", "refreshtoken", "credentials", "privatekey", "clientsecret",
})
_SECRET_QUERY = re.compile(
    r"([?&](?:api[_-]?key|api[_-]?secret|secret|signature|access[_-]?token|token|password)=)[^&#\s]*",
    re.IGNORECASE,
)
_AUTHORIZATION = re.compile(r"\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]+", re.IGNORECASE)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _mode(mode: str) -> str:
    if not isinstance(mode, str) or mode not in MODES:
        raise ValueError("execution mode must be paper or testnet")
    return mode


def _identifier(value: str, label: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 256:
        raise ValueError(f"{label} must be a non-empty string of at most 256 characters")
    return value


def _sanitize(value: Any) -> Any:
    """Normalize JSON values without floating-point conversion of Decimal."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("non-finite Decimal cannot be recorded")
        return str(value)
    if isinstance(value, dict):
        result = {}
        for key, child in value.items():
            if not isinstance(key, str):
                raise TypeError("JSON object keys must be strings")
            normalized = re.sub(r"[^a-z0-9]", "", key.lower())
            sensitive = normalized in _SECRET_KEYS or normalized.endswith("secret")
            result[key] = "[REDACTED]" if sensitive else _sanitize(child)
        return result
    if isinstance(value, (tuple, list)):
        return [_sanitize(child) for child in value]
    if isinstance(value, str):
        value = _SECRET_QUERY.sub(r"\1[REDACTED]", value)
        return _AUTHORIZATION.sub(r"\1 [REDACTED]", value)
    return value


def _json(value: Any) -> str:
    return json.dumps(_sanitize(value), ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False)


class ExecutionLedger:
    """SQLite-backed signal, order and audit-event store.

    Connections are scoped to individual operations, so the object can be used
    by multiple threads. SQLite transactions arbitrate simultaneous claims.
    A dedicated file path is required; the database and its new SQLite sidecar
    files inherit owner-only access. Existing unrelated file modes are untouched.
    """

    _MODES = MODES
    # Legacy paper/testnet databases deliberately remain unmarked. Other ledger
    # classes must reserve their own application_id instead of broadening MODES.
    _APPLICATION_ID = 0
    _EXTRA_SCHEMA: tuple[str, ...] = ()

    def __init__(self, path: str | Path):
        if str(path) == ":memory:":
            raise ValueError("a durable ledger file path is required")
        self.path = Path(path)
        self._validate_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            descriptor = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        except FileExistsError:
            descriptor = None
        if descriptor is not None:
            os.close(descriptor)
        if not stat.S_ISREG(self.path.lstat().st_mode):
            raise ValueError("ledger path must be a regular file, not a symlink")
        # Check before chmod, SQLite connection, journal-mode changes or DDL.
        # This also rejects a mismatched database without touching its bytes.
        self._check_file_namespace(allow_empty=True)
        with self._connection(write=True, initializing=True) as db:
            os.chmod(self.path, 0o600)
            for statement in self._schema_statements():
                db.execute(statement)
            for statement in self._EXTRA_SCHEMA:
                db.execute(statement)
            if self._APPLICATION_ID:
                db.execute(f"PRAGMA application_id={self._APPLICATION_ID}")
        with self._connection() as db:
            db.execute("PRAGMA journal_mode=WAL")

    def _validate_mode(self, mode: str) -> str:
        if not isinstance(mode, str) or mode not in self._MODES:
            raise ValueError("execution mode must be " + " or ".join(sorted(self._MODES)))
        return mode

    def _validate_path(self) -> None:
        """Subclass hook for stricter dedicated-ledger path requirements."""

    def _check_file_namespace(self, *, allow_empty: bool = False) -> None:
        self._validate_path()
        if not stat.S_ISREG(self.path.lstat().st_mode):
            raise ValueError("ledger path must be a regular file, not a symlink")
        with self.path.open("rb") as stream:
            header = stream.read(100)
        if not header and allow_empty:
            return
        if len(header) < 100 or header[:16] != b"SQLite format 3\x00":
            raise ValueError("ledger path is not an initialized SQLite database")
        if int.from_bytes(header[68:72], "big") != self._APPLICATION_ID:
            raise ValueError("ledger database namespace does not match this execution mode")

    def _check_connection_namespace(self, db: sqlite3.Connection, *, initializing: bool) -> None:
        marker = db.execute("PRAGMA application_id").fetchone()[0]
        if marker == self._APPLICATION_ID:
            return
        if initializing and marker == 0 and not db.execute(
                "SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
            return
        raise ValueError("ledger database namespace does not match this execution mode")

    def _schema_statements(self) -> Iterator[str]:
        modes_sql = ", ".join("'" + mode.replace("'", "''") + "'" for mode in sorted(self._MODES))
        schema = """
                CREATE TABLE IF NOT EXISTS execution_signals (
                    mode TEXT NOT NULL CHECK (mode IN (__LEDGER_MODES__)),
                    signal_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    signal_json TEXT NOT NULL,
                    runtime_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (mode, signal_id)
                );
                CREATE TABLE IF NOT EXISTS execution_orders (
                    client_id TEXT PRIMARY KEY,
                    mode TEXT NOT NULL,
                    signal_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    request_json TEXT NOT NULL,
                    response_json TEXT,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    FOREIGN KEY (mode, signal_id)
                        REFERENCES execution_signals(mode, signal_id)
                );
                CREATE TABLE IF NOT EXISTS execution_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    mode TEXT NOT NULL,
                    signal_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    details_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (mode, signal_id)
                        REFERENCES execution_signals(mode, signal_id)
                );
                CREATE INDEX IF NOT EXISTS execution_signals_status
                    ON execution_signals(mode, status);
                CREATE INDEX IF NOT EXISTS execution_orders_signal
                    ON execution_orders(mode, signal_id);
                CREATE INDEX IF NOT EXISTS execution_events_signal
                    ON execution_events(mode, signal_id, id);
                CREATE TRIGGER IF NOT EXISTS execution_events_no_update
                    BEFORE UPDATE ON execution_events BEGIN
                        SELECT RAISE(ABORT, 'execution events are append-only');
                    END;
                CREATE TRIGGER IF NOT EXISTS execution_events_no_delete
                    BEFORE DELETE ON execution_events BEGIN
                        SELECT RAISE(ABORT, 'execution events are append-only');
                    END;
                CREATE TRIGGER IF NOT EXISTS execution_signals_identity_immutable
                    BEFORE UPDATE OF mode, signal_id, signal_json, created_at
                    ON execution_signals BEGIN
                        SELECT RAISE(ABORT, 'signal identity is immutable');
                    END;
                CREATE TRIGGER IF NOT EXISTS execution_orders_identity_immutable
                    BEFORE UPDATE OF client_id, mode, signal_id, kind, request_json, created_at
                    ON execution_orders BEGIN
                        SELECT RAISE(ABORT, 'order identity is immutable');
                    END;
            """.replace("__LEDGER_MODES__", modes_sql)
        # execute(), rather than executescript(), preserves the constructor's
        # IMMEDIATE transaction and its namespace check across concurrent starts.
        statement = ""
        for line in schema.splitlines(keepends=True):
            statement += line
            if sqlite3.complete_statement(statement):
                yield statement
                statement = ""

    @contextmanager
    def _connection(self, *, write: bool = False,
                    initializing: bool = False) -> Iterator[sqlite3.Connection]:
        self._check_file_namespace(allow_empty=initializing)
        db = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA busy_timeout=30000")
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA synchronous=FULL")
            if write:
                db.execute("BEGIN IMMEDIATE")
            self._check_connection_namespace(db, initializing=initializing)
            yield db
            if write:
                db.commit()
        except BaseException:
            if db.in_transaction:
                db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _require_signal(db: sqlite3.Connection, mode: str, signal_id: str) -> sqlite3.Row:
        row = db.execute("SELECT * FROM execution_signals WHERE mode=? AND signal_id=?",
                         (mode, signal_id)).fetchone()
        if row is None:
            raise KeyError(f"unknown execution signal: {mode}/{signal_id}")
        return row

    @staticmethod
    def _append_event(db: sqlite3.Connection, mode: str, signal_id: str,
                      event_type: str, details: dict, at: str) -> None:
        db.execute("""INSERT INTO execution_events
            (mode, signal_id, event_type, details_json, created_at) VALUES (?, ?, ?, ?, ?)""",
                   (mode, signal_id, event_type, _json(details), at))

    @staticmethod
    def _signal_record(row: sqlite3.Row) -> dict:
        return {
            **json.loads(row["runtime_json"]),
            "mode": row["mode"], "signal_id": row["signal_id"], "status": row["status"],
            "signal": json.loads(row["signal_json"]),
            "created_at": row["created_at"], "updated_at": row["updated_at"],
        }

    @staticmethod
    def _order_record(row: sqlite3.Row) -> dict:
        result = dict(row)
        result["request"] = json.loads(result.pop("request_json"))
        response = result.pop("response_json")
        result["response"] = json.loads(response) if response is not None else None
        return result

    def claim(self, mode: str, signal: dict) -> bool:
        self._validate_mode(mode)
        if not isinstance(signal, dict):
            raise TypeError("signal must be a dict")
        signal_id = _identifier(signal.get("signal_id"), "signal_id")
        encoded = _json(signal)
        at = _now()
        with self._connection(write=True) as db:
            inserted = db.execute("""INSERT INTO execution_signals
                (mode, signal_id, status, signal_json, created_at, updated_at)
                VALUES (?, ?, 'CLAIMED', ?, ?, ?)
                ON CONFLICT(mode, signal_id) DO NOTHING""",
                                  (mode, signal_id, encoded, at, at)).rowcount == 1
            if inserted:
                self._append_event(db, mode, signal_id, "SIGNAL_CLAIMED", {}, at)
            return inserted

    def get(self, mode: str, signal_id: str) -> dict | None:
        self._validate_mode(mode)
        _identifier(signal_id, "signal_id")
        with self._connection() as db:
            row = db.execute("SELECT * FROM execution_signals WHERE mode=? AND signal_id=?",
                             (mode, signal_id)).fetchone()
            return self._signal_record(row) if row is not None else None

    def update(self, mode: str, signal_id: str, *, status: str | None = None,
               **fields: Any) -> None:
        self._validate_mode(mode)
        _identifier(signal_id, "signal_id")
        if status is not None:
            _identifier(status, "status")
        if _METADATA.intersection(fields):
            raise ValueError("signal metadata and original signal cannot be replaced")
        # Validate before taking the write lock, and never persist credentials.
        fields = json.loads(_json(fields))
        at = _now()
        with self._connection(write=True) as db:
            row = self._require_signal(db, mode, signal_id)
            runtime = json.loads(row["runtime_json"])
            runtime.update(fields)
            next_status = status if status is not None else row["status"]
            db.execute("""UPDATE execution_signals SET status=?, runtime_json=?, updated_at=?
                WHERE mode=? AND signal_id=?""", (next_status, _json(runtime), at, mode, signal_id))
            self._append_event(db, mode, signal_id, "STATE_UPDATED",
                               {"from_status": row["status"], "status": next_status, "fields": fields}, at)

    def list(self, mode: str, statuses: tuple | None = None) -> list[dict]:
        self._validate_mode(mode)
        params: list[Any] = [mode]
        query = "SELECT * FROM execution_signals WHERE mode=?"
        if statuses is not None:
            if not isinstance(statuses, tuple):
                raise TypeError("statuses must be a tuple or None")
            if not statuses:
                return []
            params.extend(_identifier(status, "status") for status in statuses)
            query += " AND status IN (" + ",".join("?" for _ in statuses) + ")"
        query += " ORDER BY created_at, signal_id"
        with self._connection() as db:
            return [self._signal_record(row) for row in db.execute(query, params)]

    def event(self, mode: str, signal_id: str, event_type: str, details: dict) -> None:
        self._validate_mode(mode)
        _identifier(signal_id, "signal_id")
        _identifier(event_type, "event_type")
        if not isinstance(details, dict):
            raise TypeError("event details must be a dict")
        with self._connection(write=True) as db:
            self._require_signal(db, mode, signal_id)
            self._append_event(db, mode, signal_id, event_type, details, _now())

    def record_order(self, mode: str, signal_id: str, client_id: str, kind: str,
                     request: dict, response: dict | None = None,
                     status: str = "PREPARED") -> None:
        self._validate_mode(mode)
        for value, label in ((signal_id, "signal_id"), (client_id, "client_id"),
                             (kind, "kind"), (status, "status")):
            _identifier(value, label)
        if not isinstance(request, dict) or (response is not None and not isinstance(response, dict)):
            raise TypeError("request and response must be dicts (response may be None)")
        request_json = _json(request)
        response_json = _json(response) if response is not None else None
        at = _now()
        with self._connection(write=True) as db:
            signal = self._require_signal(db, mode, signal_id)
            expected_symbol = json.loads(signal["signal_json"]).get("symbol")
            request_symbol = request.get("symbol")
            if expected_symbol is not None and request_symbol is not None and expected_symbol != request_symbol:
                raise ValueError("order symbol differs from claimed signal")
            existing = db.execute("SELECT * FROM execution_orders WHERE client_id=?",
                                  (client_id,)).fetchone()
            if existing is not None:
                identity = (existing["mode"], existing["signal_id"], existing["kind"], existing["request_json"])
                if identity != (mode, signal_id, kind, request_json):
                    raise ValueError("client_id already belongs to a different order identity or request")
                # A status-only reconciliation must not erase a known response.
                if response_json is None:
                    response_json = existing["response_json"]
                if status == existing["status"] and response_json == existing["response_json"]:
                    return
                db.execute("""UPDATE execution_orders SET response_json=?, status=?, updated_at=?
                    WHERE client_id=?""", (response_json, status, at, client_id))
                event_type = "ORDER_UPDATED"
            else:
                db.execute("""INSERT INTO execution_orders
                    (client_id, mode, signal_id, kind, request_json, response_json, status, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                           (client_id, mode, signal_id, kind, request_json, response_json, status, at, at))
                event_type = "ORDER_PREPARED"
            self._append_event(db, mode, signal_id, event_type,
                               {"client_id": client_id, "kind": kind, "status": status,
                                "response": json.loads(response_json) if response_json is not None else None}, at)

    def orders(self, mode: str, signal_id: str) -> list[dict]:
        self._validate_mode(mode)
        _identifier(signal_id, "signal_id")
        with self._connection() as db:
            rows = db.execute("""SELECT * FROM execution_orders WHERE mode=? AND signal_id=?
                ORDER BY created_at, client_id""", (mode, signal_id))
            return [self._order_record(row) for row in rows]

    def export(self, mode: str) -> dict:
        """Return one consistent snapshot suitable for a credential-free report."""
        self._validate_mode(mode)
        with self._connection() as db:
            db.execute("BEGIN")
            entries = [self._signal_record(row) for row in db.execute(
                "SELECT * FROM execution_signals WHERE mode=? ORDER BY created_at, signal_id", (mode,))]
            orders = [self._order_record(row) for row in db.execute(
                "SELECT * FROM execution_orders WHERE mode=? ORDER BY created_at, client_id", (mode,))]
            events = []
            for row in db.execute("SELECT * FROM execution_events WHERE mode=? ORDER BY id", (mode,)):
                event = dict(row)
                event["details"] = json.loads(event.pop("details_json"))
                events.append(event)
            db.commit()
        return _sanitize({"schema_version": 1, "mode": mode, "generated_at": _now(),
                          "entries": entries, "orders": orders, "events": events})
