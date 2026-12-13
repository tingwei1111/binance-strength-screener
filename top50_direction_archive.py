"""Rebuild a published Top50 direction report from its archive and closed USD-M bars."""
from contextlib import closing, contextmanager, nullcontext
from datetime import datetime
import hashlib
import json
from pathlib import Path
import sqlite3

from binance_history_cache import FOUR_HOURS_MS
from derivatives_enrichment import direction_inputs_from_history, finite_float
from pipeline_postprocess import SnapshotError, verify_snapshot
from top50_direction import build_direction_report


def verified_archive_json(archive, name, manifest):
    raw = (archive / name).read_bytes()
    if hashlib.sha256(raw).hexdigest() != manifest[name]["sha256"] or len(raw) != manifest[name]["bytes"]:
        raise SnapshotError(f"changed archive input: {name}")
    return json.loads(raw)


def cached_closed_klines(db, symbol, boundary):
    if db is None:
        return []
    try:
        cells = db.execute("""
            SELECT at_ms,payload FROM history_rows
            WHERE kind='usd-m-klines:4h' AND symbol=? AND variant=''
              AND at_ms>=? AND at_ms<? ORDER BY at_ms
        """, (symbol, boundary - 7 * FOUR_HOURS_MS, boundary))
        bars = []
        for at, payload in cells:
            try:
                row = json.loads(payload)
                if (isinstance(row, list) and len(row) >= 7
                        and type(row[0]) is int and row[0] == at
                        and type(row[6]) is int and row[6] == at + FOUR_HOURS_MS - 1
                        and all(not isinstance(v, bool) and finite_float(v) is not None for v in row[1:5])):
                    bars.append(row)
            except (ValueError, TypeError, OverflowError):
                continue
        return bars
    except sqlite3.Error:
        # An unavailable cache supplies no price evidence.
        return []


def committed_derivative_inputs(directory, job):
    """Verify the publication and return the common archive inputs for offline diagnostics."""
    directory = Path(directory)
    commit = job.get("data_commit") or {}
    if (job.get("commit_status") != "committed" or commit.get("status") != "committed"
            or not commit.get("committed_utc")
            or any(commit.get(k) != job.get(k) for k in ("execution_id", "signal_bar_close_utc"))):
        raise SnapshotError("direction replay requires a committed matching job")
    archive = verify_snapshot(directory, job)
    manifest = json.loads((archive / "manifest.json").read_bytes())["artifacts"]
    for name in ("binance_strength_ranking.json", "binance_derivatives_top50.json"):
        if commit.get("artifacts", {}).get(name) != manifest[name]:
            raise SnapshotError(f"archive does not match publication: {name}")
    ranking = verified_archive_json(archive, "binance_strength_ranking.json", manifest)
    derivatives = verified_archive_json(archive, "binance_derivatives_top50.json", manifest)
    history = verified_archive_json(archive, "binance_derivatives_history.json", manifest)
    by_symbol = {}
    for row in history["symbols"]:
        if row["symbol"] in by_symbol:
            raise SnapshotError("duplicate symbol in archived derivatives history")
        by_symbol[row["symbol"]] = row
    return archive, manifest, ranking, derivatives, by_symbol


def signal_boundary_ms(signal):
    timestamp = datetime.fromisoformat(signal.replace("Z", "+00:00"))
    if timestamp.tzinfo is None or timestamp.microsecond % 1000:
        raise SnapshotError("invalid direction signal-bar timestamp")
    boundary = round(timestamp.timestamp() * 1000) + 1
    if boundary % FOUR_HOURS_MS:
        raise SnapshotError("unaligned direction signal-bar timestamp")
    return boundary


@contextmanager
def closed_candle_cache(directory):
    cache = (directory / "binance_history_cache.sqlite3").resolve()
    source = nullcontext()
    if cache.is_file():
        try:
            uri = cache.as_uri() + "?mode=ro"
            # A closed WAL database can otherwise create sidecars just by opening.
            if not cache.with_name(cache.name + "-shm").exists():
                uri += "&immutable=1"
            source = closing(sqlite3.connect(uri, uri=True, timeout=1))
        except sqlite3.Error:
            pass
    with source as db:
        if db is not None:
            db.execute("BEGIN")
        yield db


def rebuild_archived_direction(directory: Path, job: dict) -> dict:
    """Verify a committed run, use only its contemporaneous OI and closed contract K-lines.

    This function performs no downloads, writes or recovery. For older snapshots
    without archived candles it consults the local cache by symbol, interval and
    exact timestamp. A missing cache or incomplete source leaves the affected
    plan neutral. Invalid archive/publication identity raises SnapshotError.
    """
    _, _, ranking, derivatives, by_symbol = committed_derivative_inputs(directory, job)
    signal = job["signal_bar_close_utc"]
    boundary = signal_boundary_ms(signal)
    with closed_candle_cache(Path(directory)) as db:
        rebuilt = []
        for row in derivatives["symbols"]:
            symbol = row["symbol"]
            archived = by_symbol.get(symbol, {"symbol": symbol})
            bars = cached_closed_klines(db, symbol, boundary)
            inputs = direction_inputs_from_history(archived, signal_bar_close_utc=signal, public_klines=bars)
            rebuilt.append({**row, "direction_inputs": inputs})
    metadata = dict(ranking["metadata"], direction_available_utc=job["data_commit"]["committed_utc"])
    return build_direction_report(metadata, ranking["ranking"], rebuilt)
