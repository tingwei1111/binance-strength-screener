#!/usr/bin/env python3
"""15-minute execution watcher for 4H strength candidates.

The 4H pipeline discovers and sizes candidates.  This module deliberately
keeps the execution decision separate: candidates are persisted as ``PENDING``
and only become ``READY`` after a fresh futures quote/depth snapshot and a
closed 15-minute confirmation candle.

This module never submits exchange orders.  It produces an auditable,
idempotent execution state that a future order adapter can consume.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from derivatives_enrichment import fetch_json, futures_url
from execution_model import model_long_entry, model_long_exit
from pipeline_utils import PipelineBusyError, atomic_write_json, exclusive_lock, parse_utc
from signal_lifecycle import Signal, EntryMode, from_mapping, decide, expire, record, execution_receipt
from dataclasses import asdict
from execution_audit import (MODEL_VERSION, QuoteError, validate_depth, quantity_fill,
                             validate_entry_clock, entry_costs, decision_trace, utc_ms)


PENDING_SCHEMA_VERSION = 1
PENDING_STATE_FILE = "pending_execution.json"
READY_OUTPUT_FILE = "execution_ready.json"
DEFAULT_TTL_HOURS = 4.0
MAX_ENTRY_SLIPPAGE_BPS = 20.0
MIN_STOP_EXECUTION_SLIPPAGE_BPS = 15.0
ROUND_TRIP_FEE_BPS = 10.0


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def refresh_commit_marker(commit_path: Path, artifact_path: Path) -> None:
    """Keep the commit manifest aligned when mutable pending state advances."""
    if not commit_path.exists() or not artifact_path.exists():
        return
    try:
        commit = json.loads(commit_path.read_text(encoding="utf-8"))
        payload = artifact_path.read_bytes()
        artifact = commit.setdefault("artifacts", {}).get(artifact_path.name)
        if artifact is None:
            return
        import hashlib

        artifact.update(
            {
                "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            }
        )
        commit["committed_utc"] = iso_utc(utc_now())
        atomic_write_json(commit_path, commit)
    except (OSError, json.JSONDecodeError, TypeError):
        # A watcher must not discard a valid execution state because an
        # optional commit-manifest refresh failed; the next 4H run repairs it.
        return


def finite(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and abs(number) != float("inf") else None


def round_quantity(value: float, step: Any) -> float:
    """Round a quantity down to the exchange step without float drift."""
    try:
        increment = Decimal(str(step))
        if not increment.is_finite() or increment <= 0:
            return round(value, 10)
        return float(
            (Decimal(str(value)) / increment).to_integral_value(rounding=ROUND_DOWN)
            * increment
        )
    except (InvalidOperation, TypeError, ValueError):
        return round(value, 10)


def closed_15m_confirmation(
    candles: Iterable[Any], *, observed_at: datetime
) -> bool:
    """Return true only for two fully closed, consecutively higher candles.

    Binance kline rows use ``[open_time, open, high, low, close, ..., close_time]``.
    The close-time check prevents the currently forming candle from being used.
    """
    now_ms = int(observed_at.timestamp() * 1000)
    closed: list[list[Any]] = []
    for candle in candles:
        if not isinstance(candle, (list, tuple)) or len(candle) < 7:
            continue
        try:
            if int(candle[6]) < now_ms:
                closed.append(list(candle))
        except (TypeError, ValueError):
            continue
    if len(closed) < 2:
        return False
    closed.sort(key=lambda row: int(row[6]))
    previous, latest = closed[-2:]
    try:
        return (
            now_ms - int(latest[6]) <= 15 * 60 * 1000
            and int(latest[6]) - int(previous[6]) == 15 * 60 * 1000
            and float(latest[3]) > float(previous[3])
            and float(latest[4]) > float(previous[2])
        )
    except (TypeError, ValueError):
        return False


def breakout_quality_diagnostics(candles: Iterable[Any], *, observed_at: datetime) -> dict[str, Any]:
    """Research-only 15m features. Never grant or block execution.

    Compare the latest closed candle's quote volume to the preceding 20
    candles. Missing, stale, gapped or malformed observations remain null.
    """
    result: dict[str, Any] = {
        'version': 'breakout-quality-v1', 'research_only': True,
        'status': 'insufficient_data', 'bar_close_utc': None,
        'quote_volume_ratio_20': None, 'close_location': None,
        'volume_expanded': None, 'close_near_high': None,
    }
    now_ms = int(observed_at.timestamp() * 1000)
    try:
        closed = sorted((bar for bar in candles if int(bar[6]) < now_ms), key=lambda bar: int(bar[6]))
        if len(closed) < 21:
            return result
        window = closed[-21:]
        times = [int(bar[6]) for bar in window]
        if now_ms - times[-1] > 900_000 or any(b - a != 900_000 for a, b in zip(times, times[1:])):
            result['status'] = 'stale_or_gapped'
            return result
        volumes = [finite(bar[7]) for bar in window]
        high, low, close = (finite(window[-1][i]) for i in (2, 3, 4))
        if (any(value is None or value < 0 for value in volumes)
                or any(value is None or value <= 0 for value in (high, low, close))
                or not low <= close <= high or high <= low):
            result['status'] = 'invalid_data'
            return result
        baseline = sum(volumes[:-1]) / 20
        if baseline <= 0:
            result['status'] = 'invalid_data'
            return result
        ratio = volumes[-1] / baseline
        location = (close - low) / (high - low)
        result.update(status='available', bar_close_utc=iso_utc(datetime.fromtimestamp(times[-1] / 1000, timezone.utc)),
                      quote_volume_ratio_20=ratio, close_location=location,
                      volume_expanded=ratio > 1.0, close_near_high=location >= 0.75)
    except (IndexError, TypeError, ValueError, OverflowError):
        result['status'] = 'invalid_data'
    return result


def arm_candidates(
    metadata: Mapping[str, Any],
    rows: Iterable[Mapping[str, Any]],
    *,
    armed_at: datetime | None = None,
    ttl_hours: float = DEFAULT_TTL_HOURS,
) -> dict[str, Any]:
    """Create a fresh pending state from the 4H finalized ranking.

    Only risk-approved candidates that are waiting for price/15m confirmation
    are armed.  Already-ready rows are intentionally omitted because they have
    already passed the execution gate in the 4H run.
    """
    if ttl_hours <= 0:
        raise ValueError("ttl_hours must be positive")
    armed_time = armed_at or utc_now()
    rows = list(rows)
    signal_text = str(metadata.get("signal_bar_close_utc") or "")
    if not signal_text:
        raise ValueError("metadata lacks signal_bar_close_utc")
    signal_time = parse_utc(signal_text)
    expires = signal_time + timedelta(hours=ttl_hours)
    candidates: list[dict[str, Any]] = []
    for source in rows:
        row = dict(source)
        if (
            int(row.get("strength_rank") or 999999) > 50
            or row.get("long_candidate") is not True
            or row.get("quality_contract_risk_pass") is not True
            or row.get("execution_state") not in {"normal", "caution"}
            or row.get("execution_ready") is True
            or row.get("entry_status") not in {
                "waiting_pullback",
                "waiting_15m_confirmation",
                "waiting_entry_zone",
            }
        ):
            continue
        if finite(row.get("recommended_notional_usdt")) in (None, 0.0):
            continue
        candidate_id = f"{row.get('symbol')}:{signal_text}:{row.get('signal_origin', 'strength')}"
        candidates.append(
            {
                "candidate_id": candidate_id,
                "signal_origin": row.get('signal_origin', 'strength'),
                "setup_category": row.get('setup_category'),
                "funding_24h_cost_bps": row.get('funding_24h_cost_bps'),
                "status": "PENDING",
                "entry_status": str(row.get("entry_status")),
                "armed_utc": iso_utc(armed_time),
                "expires_utc": iso_utc(expires),
                "last_checked_utc": None,
                "last_error": None,
                "execution_ready": False,
                "max_entry_slippage_bps": MAX_ENTRY_SLIPPAGE_BPS,
                "symbol": row.get("symbol"),
                "strength_rank": row.get("strength_rank"),
                "signal_bar_close_utc": signal_text,
                "entry_zone_low": row.get("entry_zone_low"),
                "entry_zone_high": row.get("entry_zone_high"),
                "initial_stop": row.get("initial_stop"),
                "futures_step_size": row.get("futures_step_size"),
                "recommended_notional_usdt": row.get("recommended_notional_usdt"),
                "base_notional_cap_usdt": row.get("recommended_notional_usdt"),
                "market_regime_state": metadata.get("market_regime", {}).get("state", "unknown"),
                "assumed_leverage": row.get("assumed_leverage", 1.0),
                "maintenance_margin_rate": row.get("maintenance_margin_rate", 0.005),
                "minimum_liquidation_buffer_pct": row.get("minimum_liquidation_buffer_pct", 0.5),
                "risk_budget_usdt": row.get("risk_budget_usdt"),
                "trade_setup": row.get("trade_setup"),
                "final_risk_multiplier": row.get("final_risk_multiplier"),
                "correlation_cluster": row.get("correlation_cluster"),
                "beta_to_btc": row.get("beta_to_btc"),
            }
        )
    candidates.sort(key=lambda item: (int(item.get("strength_rank") or 999999), str(item.get("symbol"))))
    source_by_symbol = {str(row['symbol']): row for row in rows} if isinstance(rows, list) else {}
    for candidate in candidates:
        source = source_by_symbol.get(str(candidate['symbol']), {})
        reference = finite(source.get('close'))
        atr = finite(source.get('atr14'))
        from pipeline_utils import canonical_sha256
        candidate['plan_id'] = canonical_sha256({
            'candidate_id': candidate['candidate_id'], 'version': metadata.get('versions'),
            'zone': [candidate['entry_zone_low'], candidate['entry_zone_high']],
            'stop': candidate['initial_stop'], 'expires': candidate['expires_utc'],
        })
        if reference and atr:
            candidate['lifecycle'] = asdict(Signal(
                signal_id=candidate['candidate_id'] + ':' + str(metadata.get('versions', {}).get('strategy_config_hash', 'legacy')),
                strategy_version=str(metadata.get('versions', {}).get('strategy_version', 'legacy')),
                symbol=str(candidate['symbol']), created_at=iso_utc(armed_time),
                as_of_timestamp=iso_utc(armed_time), expires_at=iso_utc(expires),
                reference_price=reference, atr_at_signal=atr,
                breakout_level=finite(source.get('prior_high_20')) or reference,
                entry_zone_low=float(candidate['entry_zone_low']),
                entry_zone_high=float(candidate['entry_zone_high']),
                invalidation_price=float(candidate['initial_stop']),
                entry_mode=EntryMode.BREAKOUT if source.get('trade_setup') == 'volume_breakout' else EntryMode.PULLBACK,
            ))
    return {
        "schema_version": PENDING_SCHEMA_VERSION,
        "status": "armed",
        "execution_id": metadata.get("execution_id"),
        "strategy_versions": metadata.get("versions", {}),
        "signal_bar_close_utc": signal_text,
        "armed_utc": iso_utc(armed_time),
        "expires_utc": iso_utc(expires),
        "candidate_count": len(candidates),
        "candidates": candidates,
    }


def merge_pre_breakout(metadata: Mapping[str, Any], rows: list[dict[str, Any]],
                       watchlist: list[dict[str, Any]], pending: dict[str, Any]) -> dict[str, Any]:
    """Arm executable breakout zones above the watchlist's buffered trigger.

    Watchlist pullback bands are below the trigger and cannot be used as a
    breakout fill zone. Derive a separate narrow trigger..trigger+0.25ATR zone.
    One symbol gets one active plan; existing strength setups take precedence.
    """
    from math import ceil, floor
    lookup = {row['symbol']: row for row in rows}
    existing = {row['symbol'] for row in pending['candidates']}
    plans = []
    for watch in watchlist:
        if watch['symbol'] in existing:
            for candidate in pending['candidates']:
                if candidate['symbol']==watch['symbol']:
                    candidate['linked_pre_breakout']={'entry_trigger':watch['entry_trigger'],
                                                      'initial_stop':watch['initial_stop'],
                                                      'setup_category':watch.get('setup_category'),
                                                      'reason':'EXISTING_SYMBOL_PLAN_TAKES_PRECEDENCE'}
            continue
        row = dict(lookup[watch['symbol']])
        tick = float(row.get('futures_tick_size') or 0.00000001)
        trigger = ceil(float(watch['entry_trigger']) / tick) * tick
        stop = floor(float(watch['initial_stop']) / tick) * tick
        high = floor((trigger + .25 * float(watch['atr14'])) / tick) * tick
        multiplier = min(1., float(row.get('crowding_multiplier') or 0)) * float(metadata.get('market_regime', {}).get('multiplier') or 0)
        budget = float(metadata.get('risk_plan', {}).get('reference_risk_budget_usdt', 100)) * multiplier
        if not high >= trigger > stop > 0 or budget <= 0:
            continue
        cap = float(metadata.get('risk_plan', {}).get('per_symbol_target_notional_cap_usdt', 10000)) * multiplier
        notional = min(cap, budget / ((high-stop)/high + .0025))
        row.update(signal_origin='pre_breakout', trade_setup='volume_breakout',
                   setup_category=watch.get('setup_category'),
                   prior_high_20=trigger, entry_zone_low=trigger, entry_zone_high=high,
                   initial_stop=stop, recommended_notional_usdt=notional, risk_budget_usdt=budget,
                   final_risk_multiplier=multiplier, execution_ready=False, entry_status='waiting_15m_confirmation')
        plans.append(row)
    armed = arm_candidates(metadata, plans, armed_at=parse_utc(pending['armed_utc']))
    pending['candidates'].extend(armed['candidates'])
    pending['candidates'].sort(key=lambda row: (row['strength_rank'], row['symbol']))
    pending['candidate_count'] = len(pending['candidates'])
    return pending


def _recalculate_size(candidate: dict[str, Any], fill_price: float, exit_slippage_bps: float) -> None:
    """Recompute notional/quantity using the current fill, not the 4H midpoint."""
    stop = finite(candidate.get("initial_stop")) or 0.0
    budget = finite(candidate.get("risk_budget_usdt")) or 0.0
    cap = finite(candidate.get("base_notional_cap_usdt", candidate.get("recommended_notional_usdt"))) or 0.0
    loss_per_unit = fill_price - stop + fill_price * (
        ROUND_TRIP_FEE_BPS + max(MIN_STOP_EXECUTION_SLIPPAGE_BPS, exit_slippage_bps)
    ) / 10_000.0
    if stop <= 0 or fill_price <= stop or loss_per_unit <= 0 or budget <= 0 or cap <= 0:
        candidate["recommended_quantity"] = 0.0
        candidate["recommended_notional_usdt"] = 0.0
        candidate["estimated_loss_at_stop_usdt"] = 0.0
        return
    quantity = min(cap / fill_price, budget / loss_per_unit)
    quantity = round_quantity(quantity, candidate.get("futures_step_size"))
    candidate["recommended_quantity"] = quantity
    candidate["recommended_notional_usdt"] = round(quantity * fill_price, 8)
    candidate["estimated_loss_at_stop_usdt"] = round(quantity * loss_per_unit, 8)


def _evaluate_pending_candidate(
    candidate: Mapping[str, Any],
    *,
    quote: Mapping[str, Any],
    depth: Mapping[str, Any],
    candles: Iterable[Any],
    observed_at: datetime,
) -> dict[str, Any]:
    """Evaluate one pending candidate without network or filesystem side effects."""
    result = dict(candidate)
    result.setdefault('base_notional_cap_usdt', result.get('recommended_notional_usdt'))
    result["last_checked_utc"] = iso_utc(observed_at)
    try:
        expires = parse_utc(str(result.get("expires_utc")))
    except (TypeError, ValueError):
        result.update(status="REJECTED", entry_status="invalid_expiry", last_error="invalid expiry")
        return result
    if observed_at >= expires:
        result.update(status="EXPIRED", entry_status="expired", execution_ready=False, last_error="candidate TTL expired")
        return result

    ask = finite(quote.get("askPrice", quote.get("ask")))
    bid = finite(quote.get("bidPrice", quote.get("bid")))
    low = finite(result.get("entry_zone_low"))
    high = finite(result.get("entry_zone_high"))
    stop = finite(result.get("initial_stop"))
    notional = finite(result.get("base_notional_cap_usdt"))
    if ask is None or bid is None or low is None or high is None or stop is None or notional is None:
        result.update(entry_status="waiting_data", execution_ready=False, last_error="quote, zone, stop or notional missing")
        return result
    _recalculate_size(result, ask, MIN_STOP_EXECUTION_SLIPPAGE_BPS)
    quantity = result['recommended_quantity']
    if quantity <= 0:
        result.update(status='PENDING', entry_status='rejected_risk', execution_ready=False,
                      last_error='ZERO_RISK_ADJUSTED_QUANTITY')
        return result
    # Reduce quantity monotonically until both actual VWAP and risk budget fit.
    for _ in range(10):
        entry_fill = quantity_fill(dict(depth), quantity, 'BUY')
        exit_fill = quantity_fill(dict(depth), quantity, 'SELL')
        fill = entry_fill['price']
        _recalculate_size(result, fill, exit_fill['slippage_bps'])
        revised = min(quantity, result['recommended_quantity'])
        if revised <= 0:
            raise QuoteError('ZERO_RISK_ADJUSTED_QUANTITY')
        if revised == quantity:
            break
        quantity = revised
    else:
        raise QuoteError('SIZE_FILL_NOT_CONVERGED')
    result.update(
        recommended_quantity=quantity, recommended_notional_usdt=quantity * fill,
        simulated_entry_price=fill, reference_ask=ask, reference_bid=bid,
        entry_slippage_bps=entry_fill['slippage_bps'],
        exit_slippage_bps=exit_fill['slippage_bps'],
        entry_slippage_source='actual_quantity_top5_vwap',
        execution_model_version=MODEL_VERSION,
        quote_observed_utc=iso_utc(observed_at),
        depth_observed_utc=iso_utc(observed_at),
        entry_15m_confirmed=closed_15m_confirmation(candles, observed_at=observed_at),
    )
    if result.get('signal_bar_close_utc'):
        signal_ms = parse_utc(result['signal_bar_close_utc']).timestamp() * 1000
        result['entry_15m_confirmed'] = bool(result['entry_15m_confirmed'] and any(
            signal_ms < int(bar[6]) < observed_at.timestamp() * 1000
            for bar in candles if isinstance(bar, (list, tuple)) and len(bar) >= 7))
    lifecycle = result.get('lifecycle') or {}
    if lifecycle.get('entry_mode') == 'BREAKOUT':
        closed = [bar for bar in candles if int(bar[6]) < observed_at.timestamp() * 1000]
        result['entry_15m_confirmed'] = bool(result['entry_15m_confirmed'] and closed and
            float(max(closed, key=lambda bar: int(bar[6]))[4]) >= float(lifecycle['breakout_level']))
    if fill <= stop:
        result.update(status="REJECTED", entry_status="invalid_stop", execution_ready=False, last_error="fill is not above stop")
    elif fill > high:
        result.update(status="PENDING", entry_status="waiting_pullback", execution_ready=False, last_error="fill above entry zone")
    elif fill < low:
        result.update(status="PENDING", entry_status="waiting_entry_zone", execution_ready=False, last_error="fill below entry zone")
    elif entry_fill['slippage_bps'] > float(result.get("max_entry_slippage_bps") or MAX_ENTRY_SLIPPAGE_BPS):
        result.update(status="PENDING", entry_status="waiting_liquidity", execution_ready=False, last_error="entry slippage exceeds limit")
    elif result["entry_15m_confirmed"] is not True:
        result.update(status="PENDING", entry_status="waiting_15m_confirmation", execution_ready=False, last_error="closed 15m confirmation not present")
    else:
        result.update(status="READY", entry_status="ready", execution_ready=True, last_error=None)
    if fill <= stop or stop <= 0:
        return result
    from margin_risk import margin_safety
    margin = margin_safety(fill, stop, leverage=float(result.get('assumed_leverage', 1)),
                          maintenance_margin_rate=float(result.get('maintenance_margin_rate', 0.005)),
                          minimum_buffer_pct=float(result.get('minimum_liquidation_buffer_pct', 0.5)))
    result.update(margin)
    if not margin['liquidation_safe'] or not result.get('recommended_quantity'):
        result.update(status='PENDING', entry_status='rejected_risk', execution_ready=False,
                      last_error='margin or rounded quantity failed')
    return result


Fetcher = Callable[[str], Any]


def evaluate_pending_candidate(candidate: Mapping[str, Any], *, quote: Mapping[str, Any],
                               depth: Mapping[str, Any], candles: Iterable[Any],
                               observed_at: datetime) -> dict[str, Any]:
    candles = list(candles)
    result = _evaluate_pending_candidate(candidate, quote=quote, depth=depth,
                                         candles=candles, observed_at=observed_at)
    result['breakout_quality'] = breakout_quality_diagnostics(candles, observed_at=observed_at)
    if candidate.get('lifecycle'):
        state = expire(from_mapping(candidate['lifecycle']), at=observed_at)
        price = finite(result.get('simulated_entry_price')) or finite(quote.get('askPrice'))
        if price:
            state = decide(state, at=observed_at, price=price,
                           confirmed=result.get('entry_15m_confirmed') is True,
                           execution_checks_pass=result.get('execution_ready') is True)
            result['lifecycle'] = asdict(state)
            result['execution_ready'] = state.entry_state.value == 'READY'
            result['status'] = ('READY' if result['execution_ready'] else
                                'ENTERED' if state.entry_state.value == 'ENTERED' else
                                'EXPIRED' if state.signal_state.value == 'EXPIRED' else
                                'REJECTED' if state.signal_state.value == 'INVALIDATED' else 'PENDING')
            if not result['execution_ready']:
                result['entry_status'] = ('waiting_pullback' if state.price_condition == 'EXTENDED'
                                          else state.decision_reason.lower())
        result['lifecycle'] = asdict(state)
    from entry_quality import assess_entry
    result.update(assess_entry(result, observed_at))
    if result['entry_policy_allowed'] is False and result.get('status') in {'PENDING', 'READY'}:
        result.update(status='PENDING', entry_status='waiting_regime', execution_ready=False)
    if result.get('lifecycle') and not result.get('execution_ready'):
        from dataclasses import replace
        from signal_lifecycle import EntryState
        state = from_mapping(result['lifecycle'])
        if state.entry_state == EntryState.READY:
            result['lifecycle'] = asdict(replace(state, entry_state=EntryState.WAIT,
                                               decision_reason=result['entry_status'].upper()))
    return result


def watch_pending(
    state_path: Path,
    output_path: Path,
    *,
    observed_at: datetime | None = None,
    fetcher: Fetcher = fetch_json,
    commit_path: Path | None = None,
) -> dict[str, Any]:
    """Refresh pending candidates and write an atomic READY output."""
    if not state_path.exists():
        payload = {
            "schema_version": PENDING_SCHEMA_VERSION,
            "status": "idle",
            "candidate_count": 0,
            "candidates": [],
            "checked_utc": iso_utc(observed_at or utc_now()),
        }
        atomic_write_json(output_path, payload)
        if commit_path:
            refresh_commit_marker(commit_path, state_path)
        return payload
    payload = json.loads(state_path.read_text(encoding="utf-8"))
    now = observed_at or utc_now()
    ledger = sqlite3.connect(state_path.parent / 'signal_lifecycle.sqlite3', timeout=30)
    exists = ledger.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='lifecycle_signals'").fetchone()
    if exists:
        # Also close the clock lifecycle of signals replaced by a newer scan.
        for saved in ledger.execute('SELECT payload FROM lifecycle_signals').fetchall():
            prior = from_mapping(json.loads(saved[0]))
            expired = expire(prior, at=now)
            if expired != prior:
                record(ledger, expired)
    for source in payload.get('candidates', []):
        if source.get('lifecycle'):
            # Restore execution receipts before processing a retry of READY.
            exists = ledger.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='lifecycle_signals'").fetchone()
            saved = ledger.execute('SELECT payload FROM lifecycle_signals WHERE signal_id=?',
                                   (source['lifecycle']['signal_id'],)).fetchone() if exists else None
            if saved:
                prior = json.loads(saved[0])
                if parse_utc(prior['as_of_timestamp']) >= parse_utc(source['lifecycle']['as_of_timestamp']):
                    source['lifecycle'] = prior
                    if prior.get('entry_state') == 'ENTERED':
                        source.update(status='ENTERED', execution_ready=False)
                    elif prior.get('signal_state') in {'EXPIRED', 'INVALIDATED', 'CLOSED'}:
                        source.update(status='EXPIRED' if prior['signal_state'] == 'EXPIRED' else 'REJECTED',
                                      execution_ready=False)
            record(ledger, from_mapping(source['lifecycle']))
    recover_fill_receipts(payload, state_path.parent/'binance_research.sqlite3', at=now)
    checked: list[dict[str, Any]] = []
    for source in payload.get("candidates", []):
        candidate = dict(source)
        if candidate.get("status") not in {"PENDING", "READY"}:
            checked.append(candidate)
            continue
        symbol = str(candidate.get("symbol") or "")
        if not symbol:
            candidate.update(status="REJECTED", last_error="symbol missing")
            checked.append(candidate)
            continue
        try:
            if now >= parse_utc(str(candidate['expires_utc'])):
                candidate.update(status='EXPIRED', entry_status='expired', execution_ready=False,
                                 last_checked_utc=iso_utc(now), last_error='candidate TTL expired')
                if candidate.get('lifecycle'):
                    candidate['lifecycle'] = asdict(expire(from_mapping(candidate['lifecycle']), at=now))
                    record(ledger, from_mapping(candidate['lifecycle']))
                checked.append(candidate)
                continue
            # Observe the closed-bar decision before requesting an executable quote.
            candles = fetcher(futures_url("/fapi/v1/klines", symbol=symbol, interval="15m", limit=22))
            confirmation_received = observed_at or utc_now()
            closed = [bar for bar in candles if int(bar[6]) < confirmation_received.timestamp() * 1000]
            if not closed:
                raise QuoteError('CONFIRMATION_DATA_MISSING')
            confirmation_ms = max(int(bar[6]) for bar in closed)
            depth = fetcher(futures_url("/fapi/v1/depth", symbol=symbol, limit=5))
            received = observed_at or utc_now()
            validate_depth(depth, received, after_ms=confirmation_ms)
            quote = {'askPrice': depth['asks'][0][0], 'bidPrice': depth['bids'][0][0]}
            checked_at = observed_at or utc_now()
            candidate['observation_phase'] = 'decision'
            candidate = evaluate_pending_candidate(
                candidate, quote=quote, depth=depth, candles=candles, observed_at=checked_at
            )
            candidate.update(market_event_time=utc_ms(depth.get('T', depth.get('E'))),
                             received_at=iso_utc(received), decision_at=iso_utc(checked_at),
                             confirmation_bar_close_utc=utc_ms(confirmation_ms),
                             confirmation_received_at=iso_utc(confirmation_received),
                             execution_quote_valid=True, execution_depth=depth,
                             quote_observed_utc=iso_utc(checked_at))
            from entry_quality import apply_promoted_policy
            apply_promoted_policy(candidate,state_path.parent/'active_entry_policy.json')
            if candidate.get('lifecycle') and not candidate['execution_ready']:
                from dataclasses import replace
                from signal_lifecycle import EntryState
                signal=from_mapping(candidate['lifecycle'])
                if signal.entry_state == EntryState.READY:
                    candidate['lifecycle']=asdict(replace(signal,entry_state=EntryState.WAIT,
                                                        decision_reason=candidate['entry_status'].upper()))
        except Exception as exc:  # Keep candidate pending; next 15m tick retries it.
            candidate.update(
                status="PENDING",
                execution_ready=False, execution_quote_valid=False,
                last_checked_utc=iso_utc(now),
                last_error=str(exc),
                entry_status='waiting_data',
                why_not=['DATA_UNAVAILABLE'],
            )
            if candidate.get('lifecycle'):
                from dataclasses import replace
                from signal_lifecycle import EntryState
                state = from_mapping(candidate['lifecycle'])
                candidate['lifecycle'] = asdict(replace(state, entry_state=EntryState.WAIT,
                                                       decision_reason='DATA_UNAVAILABLE', as_of_timestamp=iso_utc(now)))
        candidate['entry_costs'] = entry_costs(candidate)
        candidate['decision_trace'] = decision_trace(candidate)
        checked.append(candidate)
        if candidate.get('lifecycle'):
            record(ledger, from_mapping(candidate['lifecycle']))
    ledger.close()
    ready = [row for row in checked if row.get("status") == "READY"]
    updated = dict(payload)
    updated.update(
        {
            "status": "ready" if ready else "pending" if checked else "idle",
            "checked_utc": iso_utc(now),
            "candidate_count": len(checked),
            "ready_count": len(ready),
            "candidates": checked,
        }
    )
    atomic_write_json(state_path, updated)
    atomic_write_json(
        output_path,
        {
            "schema_version": PENDING_SCHEMA_VERSION,
            "status": updated.get("status"),
            "execution_id": updated.get("execution_id"),
            "signal_bar_close_utc": updated.get("signal_bar_close_utc"),
            "checked_utc": updated.get("checked_utc"),
            "ready_count": len(ready),
            "candidates": ready,
        },
    )
    if commit_path:
        refresh_commit_marker(commit_path, state_path)
    return updated


def recover_fill_receipts(payload, database_path: Path, *, at: datetime) -> None:
    """The durable position receipt wins over stale JSON, even after closing."""
    if not database_path.exists():
        return
    from contextlib import closing
    from dataclasses import replace
    from signal_lifecycle import EntryState, SignalState
    with closing(sqlite3.connect(database_path)) as db:
        db.row_factory = sqlite3.Row
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='positions'").fetchone():
            return
        for item in payload.get('candidates', []):
            run_id = 'pending:' + str(item.get('plan_id') or item['candidate_id'])
            receipt = db.execute('SELECT * FROM positions WHERE entry_run_id=? AND symbol=?',
                                 (run_id, item['symbol'])).fetchone()
            if not receipt:
                continue
            item.update(status='ENTERED', execution_ready=False, entry_status='simulated_entered',
                        position_id=receipt['position_id'], fill_at=receipt['entry_time_utc'],
                        simulated_entry_price=receipt['entry_price'],
                        recommended_notional_usdt=receipt['original_size_notional'])
            if item.get('lifecycle'):
                signal = from_mapping(item['lifecycle'])
                state = replace(signal, entry_state=EntryState.ENTERED,
                                order_state='CLOSED' if receipt['status']=='CLOSED' else 'FILLED',
                                signal_state=SignalState.CLOSED if receipt['status']=='CLOSED' else SignalState.ACTIVE,
                                as_of_timestamp=max(at, parse_utc(signal.as_of_timestamp)).isoformat(),
                                decision_reason='SIMULATED_FILL_RECEIPT_RECOVERED')
                item['lifecycle'] = asdict(state)
                with closing(sqlite3.connect(database_path.parent/'signal_lifecycle.sqlite3')) as ledger, ledger:
                    record(ledger, state)


def reconcile_ready_positions(
    state_payload: Mapping[str, Any], *, ranking_path: Path, derivatives_path: Path,
    database_path: Path, output_path: Path, strict: bool = True,
    observed_at: datetime | None = None,
) -> dict[str, Any] | None:
    """Reserve capacity and commit each simulated fill in one SQLite transaction."""
    from contextlib import closing
    from position_manager import PositionManager
    at = observed_at or utc_now()
    recover_fill_receipts(state_payload, database_path, at=at)
    ready = [row for row in state_payload.get('candidates', [])
             if row.get('status') == 'READY' and row.get('execution_ready') is True]
    if not ready or not ranking_path.exists() or not derivatives_path.exists():
        return None
    ranking = json.loads(ranking_path.read_text())
    derivatives = json.loads(derivatives_path.read_text())
    metadata = ranking.get('metadata', {})
    lookup = {row['symbol']: row for row in ranking.get('ranking', [])}
    summary = None
    with closing(sqlite3.connect(database_path, timeout=30)) as db:
        manager = PositionManager(db)
        for candidate in sorted(ready, key=lambda row: (int(row.get('strength_rank') or 999999), row['symbol'])):
            try:
                if strict:
                    if (state_payload.get('execution_id') != metadata.get('execution_id')
                            or state_payload.get('signal_bar_close_utc') != metadata.get('signal_bar_close_utc')
                            or derivatives.get('metadata', {}).get('execution_id') != metadata.get('execution_id')):
                        raise QuoteError('SCAN_LINEAGE_MISMATCH')
                    validate_entry_clock(candidate, observed_at or utc_now())
                    validate_depth(candidate['execution_depth'], observed_at or utc_now())
                db.execute('BEGIN IMMEDIATE')
                active = [dict(row) for row in db.execute("SELECT * FROM positions WHERE status IN ('OPEN','REDUCE')")]
                if strict:
                    guard_path = database_path.parent/'position_guard_status.json'
                    if not guard_path.exists():
                        raise QuoteError('POSITION_PROTECTION_UNAVAILABLE')
                    guard = json.loads(guard_path.read_text())
                    if guard.get('status') != 'healthy' or not 0 <= (at-parse_utc(guard['observed_at'])).total_seconds() <= 60:
                        raise QuoteError('POSITION_PROTECTION_DEGRADED')
                limits = metadata.get('portfolio_risk', {})
                gross_cap = float(limits.get('portfolio_notional_cap_usdt', 10000))
                beta_cap = float(limits.get('btc_beta_notional_cap_usdt', 10000))
                cluster = candidate.get('correlation_cluster')
                gross = sum(row['size_notional'] for row in active)
                beta_used = sum(row['size_notional'] * abs(float(lookup.get(row['symbol'], {}).get('beta_to_btc') or 1)) for row in active)
                cluster_used = sum(row['size_notional'] for row in active
                                   if lookup.get(row['symbol'], {}).get('correlation_cluster') == cluster)
                beta = abs(float(candidate.get('beta_to_btc') or 1))
                cap = min(float(candidate['recommended_notional_usdt']), max(0, gross_cap-gross),
                          max(0, beta_cap-beta_used)/beta,
                          gross_cap*float(limits.get('single_symbol_weight_cap', .3)),
                          max(0, gross_cap*float(limits.get('correlation_cluster_weight_cap', .5))-cluster_used))
                existing = any(row['symbol']==candidate['symbol'] for row in active)
                if existing or len(active) >= 3 or cap <= 0:
                    candidate.update(status='PENDING', execution_ready=False,
                                     entry_status='waiting_existing_position' if existing else 'waiting_portfolio')
                    candidate['why_not'] = list(dict.fromkeys(candidate.get('why_not', []) +
                                                              ['EXISTING_POSITION' if existing else 'PORTFOLIO_CAPACITY']))
                    db.rollback()
                    continue
                candidate['base_notional_cap_usdt'] = cap
                _recalculate_size(candidate, float(candidate['simulated_entry_price']), float(candidate.get('exit_slippage_bps') or 0))
                if not candidate['recommended_quantity']:
                    raise QuoteError('ZERO_ALLOCATED_QUANTITY')
                if strict:
                    # Allocation may reduce size: price precisely that quantity.
                    fill = quantity_fill(candidate['execution_depth'], candidate['recommended_quantity'], 'BUY')
                    candidate.update(simulated_entry_price=fill['price'], recommended_notional_usdt=fill['notional'],
                                     entry_slippage_bps=fill['slippage_bps'])
                    if not candidate['entry_zone_low'] <= fill['price'] <= candidate['entry_zone_high']:
                        raise QuoteError('ALLOCATED_FILL_OUTSIDE_ZONE')
                    if fill['price'] <= candidate['initial_stop']:
                        raise QuoteError('INVALID_ALLOCATED_STOP')
                    validate_entry_clock(candidate, observed_at or utc_now())
                candidate['fill_at'] = (observed_at or utc_now()).isoformat()
                candidate['entry_costs'] = entry_costs(candidate)
                row = dict(lookup[candidate['symbol']], **candidate)
                row.update(quality_long_pick=True, execution_ready=True, entry_status='ready',
                           execution_quote_time_utc=candidate['fill_at'])
                run_id = 'pending:' + str(candidate.get('plan_id') or candidate['candidate_id'])
                summary = manager.reconcile(run_id=run_id, event_time_utc=candidate['fill_at'],
                                            ranking_rows=[row], derivative_rows=[],
                                            market_regime=metadata.get('market_regime', {}).get('state', 'unknown'),
                                            evaluate_existing=False)
                # manager.reconcile commits the transaction including capacity.
            except (QuoteError, ValueError, KeyError, TypeError) as exc:
                db.rollback()
                candidate.update(status='PENDING', execution_ready=False, entry_status='waiting_data',
                                 last_error=str(exc))
                candidate['why_not'] = list(dict.fromkeys(candidate.get('why_not', [])+[str(exc)]))
            finally:
                candidate['decision_trace'] = decision_trace(candidate)
    recover_fill_receipts(state_payload, database_path, at=observed_at or utc_now())
    for candidate in state_payload.get('candidates', []):
        candidate['decision_trace'] = decision_trace(candidate)
    if summary:
        atomic_write_json(output_path, summary)
    return summary


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=Path("data/pending_execution.json"))
    parser.add_argument("--output", type=Path, default=Path("data/execution_ready.json"))
    parser.add_argument("--ranking", type=Path, default=Path("data/binance_strength_ranking.json"))
    parser.add_argument("--derivatives", type=Path, default=Path("data/binance_derivatives_top50.json"))
    parser.add_argument("--database", type=Path, default=Path("data/binance_research.sqlite3"))
    parser.add_argument("--position-output", type=Path, default=Path("data/position_state.json"))
    parser.add_argument("--commit", type=Path, default=Path("data/data_commit.json"))
    parser.add_argument("--lock", type=Path, default=Path("data/.daily_pipeline.lock"))
    parser.add_argument('--notify', action='store_true', help='Send changed READY/ENTERED observations to Telegram')
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        with exclusive_lock(args.lock):
            result = watch_pending(args.state, args.output, commit_path=args.commit)
            # Preserve the pre-portfolio/pre-fill decision for independent
            # variants, including entries blocked by the active score policy.
            from entry_research import record_observations, build_report
            research_db = args.state.parent / 'signal_lifecycle.sqlite3'
            record_observations(research_db, result)
            try:
                reconcile_ready_positions(
                    result,
                    ranking_path=args.ranking,
                    derivatives_path=args.derivatives,
                    database_path=args.database,
                    output_path=args.position_output,
                )
                result['ready_count'] = sum(row.get('status') == 'READY' for row in result.get('candidates', []))
                result['status'] = 'ready' if result['ready_count'] else 'pending' if any(
                    row.get('status') == 'PENDING' for row in result.get('candidates', [])) else 'idle'
                atomic_write_json(args.state, result)
                atomic_write_json(args.output, {
                    'schema_version': PENDING_SCHEMA_VERSION, 'checked_utc': result.get('checked_utc'),
                    'status': result['status'],
                    'execution_id': result.get('execution_id'), 'ready_count': result['ready_count'],
                    'candidates': [row for row in result.get('candidates', []) if row.get('status') == 'READY'],
                })
                refresh_commit_marker(args.commit, args.state)
            except Exception as exc:
                # Preserve READY state even if the research database is
                # temporarily locked; the next 15m tick can retry it.
                result["position_error"] = str(exc)
                atomic_write_json(args.state, result)
                refresh_commit_marker(args.commit, args.state)
            for candidate in result.get('candidates', []):
                candidate['observation_phase'] = 'allocation'
            record_observations(research_db, result)
            build_report(research_db, args.state.parent / 'entry_research_report.json')
            if args.notify:
                notify_entries(result, args.state.parent)
    except PipelineBusyError as exc:
        print(f"watcher skipped: {exc}")
        return 2
    print(json.dumps({"status": result.get("status"), "ready_count": result.get("ready_count", 0)}, ensure_ascii=False))
    return 1 if result.get('position_error') else 0


def notify_entries(payload: Mapping[str, Any], directory: Path) -> None:
    """Notify from committed OPEN events. Retry delivery never invokes execution."""
    from contextlib import closing
    from telegram_delivery import read_config, TelegramClient, send_messages_idempotently, display_price
    import html
    database = directory/'binance_research.sqlite3'
    if not database.exists():
        return
    config = None
    with closing(sqlite3.connect(database)) as db:
        db.row_factory = sqlite3.Row
        db.execute('CREATE TABLE IF NOT EXISTS position_event_notifications(event_id TEXT PRIMARY KEY, delivered_at TEXT NOT NULL)')
        events = db.execute("SELECT e.*, p.symbol, p.entry_price, p.initial_stop FROM position_events e "
                            "JOIN positions p USING(position_id) WHERE e.event_type='OPEN' "
                            "AND NOT EXISTS(SELECT 1 FROM position_event_notifications n WHERE n.event_id=e.event_id) "
                            "ORDER BY e.rowid").fetchall()
        for event in events:
            details = json.loads(event['details_json'])
            if details.get('execution_model_version') != MODEL_VERSION:
                continue  # Do not resend legacy history when enabling the new event outbox.
            # An event ID is stable even when the process dies after sending.
            # The delivery journal handles deduplication; no simulated fill is rerun.
            if config is None:
                config = read_config()
            message = (f"<b>模擬開倉｜{html.escape(event['symbol'])}</b>\n"
                       f"成交：{display_price(event['entry_price'])}｜停損：{display_price(event['initial_stop'])}\n"
                       f"名目：{display_price(event['size_after_notional'])} USDT\n"
                       f"時間：{html.escape(event['event_time_utc'])}\n"
                       "已記錄模擬成交，沒有向交易所送出訂單。")
            send_messages_idempotently(TelegramClient(config['bot_token']), config['chat_id'], [message],
                                      run_id='position-event:'+event['event_id'],
                                      state_path=directory/'telegram_entry_delivery_state.json')
            with db:
                db.execute('INSERT OR IGNORE INTO position_event_notifications VALUES(?,?)',
                           (event['event_id'], utc_now().isoformat()))


if __name__ == "__main__":
    raise SystemExit(main())
