#!/usr/bin/env python3
"""15-minute execution watcher for 4H strength candidates.

The 4H pipeline discovers and sizes candidates.  This module deliberately
keeps the execution decision separate: candidates are persisted as ``PENDING``
and only become ``READY`` after a fresh futures quote/depth snapshot and a
closed 15-minute confirmation candle.

This module never submits exchange orders or creates positions. It produces an
auditable, idempotent entry observation for research and manual review.
"""

from __future__ import annotations

import argparse
import json
import logging
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from derivatives_enrichment import fetch_json, futures_url
from execution_model import model_long_entry, model_long_exit
from pipeline_utils import PipelineBusyError, atomic_write_json, exclusive_lock, parse_utc
from signal_lifecycle import Signal, EntryMode, from_mapping, decide, expire, record
from dataclasses import asdict
from execution_audit import (MODEL_VERSION, QuoteError, validate_depth, quantity_fill,
                             entry_costs, decision_trace, utc_ms)
from strategy_diagnostics import build_entry_screening
from strategy_policy import (ONE_R_STRATEGY_VERSIONS, apply_exit_plan,
                             exit_policy_for_version, validate_plan_policy)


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
    import strategy_core
    if strategy_core.backend() == 'python' or not strategy_core.native_decimal_context():
        return _round_quantity_python(value, step)
    try:
        return strategy_core.call('round_quantity', value=str(value), step=str(step), fallback_value=round(value, 10))
    except ValueError as error:
        if str(error) != 'DECIMAL_RANGE_UNSUPPORTED':
            raise
        return _round_quantity_python(value, step)


def _round_quantity_python(value: float, step: Any) -> float:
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
    strategy = metadata.get('versions', {}).get('strategy_version')
    exit_policy = exit_policy_for_version(strategy)
    if exit_policy is not None:
        ttl_hours = min(ttl_hours, DEFAULT_TTL_HOURS)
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
                "futures_tick_size": row.get("futures_tick_size"),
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
        if exit_policy is not None:
            candidate['strategy_version'] = strategy
            candidate['exit_policy'] = dict(exit_policy)
            candidate['risk_budget_usdt'] = min(50.0, finite(candidate.get('risk_budget_usdt')) or 0.0)
        source = source_by_symbol.get(str(candidate['symbol']), {})
        reference = finite(source.get('close'))
        atr = finite(source.get('atr14'))
        from entry_timing import (make_plan, ENTRY_PLAN_VERSION, CURRENT_ENTRY_PLAN_VERSION,
                                  REVISED_PLAN_VERSIONS, TIMING_VERSION)
        if 'ema20_slope_atr' in source:
            version = (CURRENT_ENTRY_PLAN_VERSION if strategy == '2.11.0' or strategy in ONE_R_STRATEGY_VERSIONS else
                       ENTRY_PLAN_VERSION if strategy == '2.10.0' else TIMING_VERSION)
            candidate['timing_plan'] = make_plan(source, int(armed_time.timestamp()*1000), timing_version=version)
            if version in REVISED_PLAN_VERSIONS:
                mode = candidate['timing_plan']['entry_mode']
                candidate['support_zone'] = {'low': candidate['entry_zone_low'], 'high': candidate['entry_zone_high']}
                if mode == 'OBSERVE':
                    candidate.update(status='OBSERVING', entry_status='observation_only')
                else:
                    candidate['entry_status'] = 'waiting_timing_trigger'
                candidate['timing_trigger'] = dict(version=version, mode=mode, ready=False,
                    reason='WAIT_PREPARATION' if mode == 'OBSERVE' else
                    'WAIT_BOX_BREAKOUT' if mode == 'BREAKOUT' else 'WAIT_PULLBACK_ZONE', trigger_price=None)
        candidate['timing_context'] = source.get('timing_context', {})
        candidate['rank_tracking'] = source.get('rank_tracking', {})
        candidate['ema20'] = source.get('ema20')
        candidate['atr14'] = source.get('atr14')
        candidate['ema20_slope_atr'] = source.get('ema20_slope_atr')
        candidate['resistance_levels_4h'] = source.get('resistance_levels_4h', [])
        from pipeline_utils import canonical_sha256
        candidate['plan_id'] = canonical_sha256({
            'candidate_id': candidate['candidate_id'], 'version': metadata.get('versions'),
            'zone': [candidate['entry_zone_low'], candidate['entry_zone_high']],
            'stop': candidate['initial_stop'], 'expires': candidate['expires_utc'],
        })
        if reference and atr:
            mode = (candidate.get('timing_plan') or {}).get('entry_mode')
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
                entry_mode=(EntryMode(mode) if mode in {'BREAKOUT', 'PULLBACK'} else EntryMode.PULLBACK
                            if mode == 'OBSERVE' else EntryMode.BREAKOUT
                            if source.get('trade_setup') == 'volume_breakout' else EntryMode.PULLBACK),
            ))
        validate_plan_policy(candidate, expected_strategy_version=strategy)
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
    existing = {row['symbol'] for row in pending['candidates'] if row.get('status') != 'OBSERVING'}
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
        if watch.get('setup_category') == 'strong_pullback':
            # A pullback watch waits in its support zone, not above the box.
            row.update(trade_setup='healthy_pullback',
                       entry_zone_low=float(watch['entry_zone_low']),
                       entry_zone_high=float(watch['entry_zone_high']))
        plans.append(row)
    armed = arm_candidates(metadata, plans, armed_at=parse_utc(pending['armed_utc']))
    by_symbol = {row['symbol']: row for row in pending['candidates']}
    for row in armed['candidates']:
        prior = by_symbol.get(row['symbol'])
        if prior is None or (prior.get('status') == 'OBSERVING' and row.get('status') != 'OBSERVING'):
            by_symbol[row['symbol']] = row
    pending['candidates'] = list(by_symbol.values())
    pending['candidates'].sort(key=lambda row: (row['strength_rank'], row['symbol']))
    pending['candidate_count'] = len(pending['candidates'])
    return pending


def _recalculate_size(candidate: dict[str, Any], fill_price: float, exit_slippage_bps: float) -> None:
    import strategy_core
    if strategy_core.backend() == 'python':
        return _recalculate_size_python(candidate, fill_price, exit_slippage_bps)
    size = strategy_core.call('risk_size', candidate=candidate, fill_price=fill_price, exit_slippage_bps=exit_slippage_bps)
    quantity = round_quantity(size['base_quantity'], candidate.get('futures_step_size'))
    candidate['recommended_quantity'] = quantity
    candidate['recommended_notional_usdt'] = round(quantity * fill_price, 8)
    candidate['estimated_loss_at_stop_usdt'] = round(quantity * size['loss_per_unit'], 8)


def _recalculate_size_python(candidate: dict[str, Any], fill_price: float, exit_slippage_bps: float) -> None:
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


def size_rollover_reference(candidate: dict[str, Any]) -> None:
    """Size a carried plan at its fixed zone ceiling; this is not a fill quote."""
    from plan_rollover import validate_rollover_candidate
    if not candidate.get('rollover') or not validate_rollover_candidate(candidate):
        raise ValueError('ROLLOVER_EVIDENCE_INVALID')
    price = finite(candidate.get('entry_zone_high'))
    if price is None:
        raise ValueError('ROLLOVER_SIZE_REFERENCE_MISSING')
    _recalculate_size(candidate, price, MIN_STOP_EXECUTION_SLIPPAGE_BPS)
    candidate['sizing_reference'] = {
        'source': 'fixed_zone_upper_bound_not_executable_quote',
        'price': price, 'stop': candidate['initial_stop'],
        'requires_fresh_quantity_depth_check': True,
    }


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
    from entry_timing import (trigger, price_context, REVISED_PLAN_VERSIONS,
                              CURRENT_ENTRY_PLAN_VERSION, retest_zone, zone_revision)
    candidate = dict(candidate)
    plan = candidate.get('timing_plan') or {}
    validate_plan_policy(candidate)
    from plan_rollover import validate_rollover_candidate
    if not validate_rollover_candidate(candidate):
        raise QuoteError('ROLLOVER_EVIDENCE_INVALID')
    timing = None
    if plan.get('timing_version') in REVISED_PLAN_VERSIONS:
        if plan.get('entry_mode') == 'OBSERVE':
            expired = observed_at >= parse_utc(candidate['expires_utc'])
            candidate.update(status='EXPIRED' if expired else 'OBSERVING',
                             entry_status='expired' if expired else 'observation_only', execution_ready=False,
                             entry_15m_confirmed=False, last_checked_utc=iso_utc(observed_at))
            return candidate
        mode = (candidate.get('lifecycle') or {}).get('entry_mode', 'PULLBACK')
        timing = trigger(plan, candles, int(observed_at.timestamp()*1000), mode)
        zone = retest_zone(plan, timing)
        if zone:
            expected = zone_revision(str(candidate['plan_id']), zone)
            saved = candidate.get('entry_zone_revision')
            if saved and any(saved.get(k) != value for k, value in expected.items()):
                raise QuoteError('RETEST_ZONE_MISMATCH')
            candidate['entry_zone_revision'] = saved or dict(expected, first_observed_utc=iso_utc(observed_at))
            candidate.update(entry_zone_low=zone['entry_zone_low'], entry_zone_high=zone['entry_zone_high'])
            if candidate.get('initial_stop') != plan['initial_stop']:
                raise QuoteError('ORIGINAL_STOP_CHANGED')
            if candidate.get('lifecycle'):
                candidate['lifecycle'] = dict(candidate['lifecycle'], entry_zone_low=zone['entry_zone_low'],
                                              entry_zone_high=zone['entry_zone_high'])
    result = _evaluate_pending_candidate(candidate, quote=quote, depth=depth,
                                         candles=candles, observed_at=observed_at)
    result['breakout_quality'] = breakout_quality_diagnostics(candles, observed_at=observed_at)
    if candidate.get('timing_plan'):
        mode = (candidate.get('lifecycle') or {}).get('entry_mode', 'PULLBACK')
        timing = timing or trigger(candidate['timing_plan'], candles, int(observed_at.timestamp()*1000), mode)
        result['timing_trigger'] = timing
        result['timing_context'] = price_context(candidate, finite(result.get('simulated_entry_price')))
        if timing['ready']:
            result['entry_15m_confirmed'] = True
            if result.get('entry_status') == 'waiting_15m_confirmation':
                result.update(status='READY', execution_ready=True, entry_status='ready', last_error=None)
        # New versioned plans require their specific trigger in addition to the
        # original liquidity/risk checks. Old saved plans keep their old rules.
        if not timing['ready']:
            result.update(execution_ready=False, entry_15m_confirmed=False)
            result['timing_wait_only'] = result.get('entry_status') in {'ready','waiting_15m_confirmation'}
            if result['timing_wait_only']:
                result['entry_status'] = 'waiting_timing_trigger'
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
                if result.get('timing_wait_only') and result['status'] == 'PENDING':
                    result['entry_status'] = 'waiting_timing_trigger'
        result['lifecycle'] = asdict(state)
    if (result.get('timing_trigger') or {}).get('reason') == 'STRUCTURE_INVALIDATED':
        result.update(status='REJECTED', execution_ready=False, entry_status='structure_invalidated')
        if result.get('lifecycle'):
            result['lifecycle'].update(signal_state='INVALIDATED', entry_state='WAIT', decision_reason='STRUCTURE_INVALIDATED')
    if plan.get('timing_version') in REVISED_PLAN_VERSIONS and result.get('execution_ready'):
        from entry_timing import validate_timing_entry
        closed = [b for b in candles if int(b[6]) < observed_at.timestamp()*1000]
        result['confirmation_bar_close_utc'] = utc_ms(max(int(b[6]) for b in closed))
        validate_timing_entry(result, int(observed_at.timestamp()*1000), candles=candles)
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
    if plan.get('timing_version') == CURRENT_ENTRY_PLAN_VERSION and result.get('execution_ready'):
        # A once-executable research opportunity must not reappear next cycle
        # as a new child merely because its latest quote has left the zone.
        result.setdefault('first_ready_utc', iso_utc(observed_at))
    apply_exit_plan(result)
    return result


def _apply_entry_policy(candidate: dict[str, Any], directory: Path) -> None:
    from entry_quality import apply_promoted_policy
    apply_promoted_policy(candidate, directory / 'active_entry_policy.json')
    if candidate.get('lifecycle') and not candidate['execution_ready']:
        from dataclasses import replace
        from signal_lifecycle import EntryState
        signal = from_mapping(candidate['lifecycle'])
        if signal.entry_state == EntryState.READY:
            candidate['lifecycle'] = asdict(replace(signal, entry_state=EntryState.WAIT,
                decision_reason=candidate['entry_status'].upper()))


def watch_pending(
    state_path: Path,
    output_path: Path,
    *,
    observed_at: datetime | None = None,
    fetcher: Fetcher = fetch_json,
    commit_path: Path | None = None,
) -> dict[str, Any]:
    import strategy_core
    strategy_core.validate_runtime()
    payload = json.loads(state_path.read_text(encoding='utf-8')) if state_path.exists() else None
    versions = payload.get('strategy_versions', {}) if payload is not None else {
        'implementation': strategy_core.implementation_metadata()}
    with strategy_core.using_saved_implementation(versions) as implementation:
        return _watch_pending(state_path, output_path, observed_at=observed_at, fetcher=fetcher,
                              commit_path=commit_path, payload=payload, implementation=implementation)


def _expirable_snapshots(ledger):
    """Skip immutable terminal/entered states without decoding them or calling Rust."""
    try:
        return ledger.execute("""
            SELECT payload FROM lifecycle_signals
            WHERE CASE WHEN json_valid(payload) THEN
                COALESCE(json_extract(payload, '$.signal_state'), 'WATCH')
                    NOT IN ('EXPIRED', 'INVALIDATED', 'CLOSED')
                AND COALESCE(json_extract(payload, '$.entry_state'), 'WAIT') != 'ENTERED'
            ELSE 1 END
        """).fetchall()
    except sqlite3.OperationalError as exc:
        if 'no such function: json_' not in str(exc):
            raise
        return ledger.execute('SELECT payload FROM lifecycle_signals').fetchall()


def _watch_pending(state_path, output_path, *, observed_at, fetcher, commit_path, payload, implementation):
    """Refresh pending candidates and write an atomic READY output."""
    if payload is None:
        payload = {
            "implementation_used": implementation,
            "schema_version": PENDING_SCHEMA_VERSION,
            "status": "idle",
            "candidate_count": 0,
            "candidates": [],
            "checked_utc": iso_utc(observed_at or utc_now()),
            "monitoring": {"status": "idle", "attempted_count": 0,
                           "succeeded_count": 0, "failed_count": 0,
                           "retry_at": None, "error_types": []},
        }
        atomic_write_json(output_path, payload)
        if commit_path:
            refresh_commit_marker(commit_path, state_path)
        return payload
    now = observed_at or utc_now()
    try:
        from execution_risk import load_active_risk_policy
        risk_policy, policy_source = load_active_risk_policy(state_path.parent, now=now)
    except Exception:
        risk_policy, policy_source = None, {'status': 'unavailable',
                                           'reason': 'ACTIVE_EXECUTOR_POLICY_UNAVAILABLE'}
    expected_strategy_version = (payload.get('strategy_versions') or {}).get('strategy_version')
    for source in payload.get('candidates', []):
        validate_plan_policy(source, expected_strategy_version=expected_strategy_version)
    ledger = sqlite3.connect(state_path.parent / 'signal_lifecycle.sqlite3', timeout=30)
    exists = ledger.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='lifecycle_signals'").fetchone()
    if exists:
        # Also close the clock lifecycle of signals replaced by a newer scan.
        for saved in _expirable_snapshots(ledger):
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
            validate_plan_policy(source, expected_strategy_version=expected_strategy_version)
            record(ledger, from_mapping(source['lifecycle']))
    checked: list[dict[str, Any]] = []
    attempted = succeeded = failed = 0
    retry_at = None
    error_types: set[str] = set()
    for source in payload.get("candidates", []):
        candidate = dict(source)
        if candidate.get("status") not in {"PENDING", "READY"}:
            checked.append(candidate)
            continue
        symbol = str(candidate.get("symbol") or "")
        if not symbol:
            attempted += 1
            failed += 1
            error_types.add('MissingSymbol')
            candidate.update(status="REJECTED", last_error="symbol missing")
            checked.append(candidate)
            continue
        try:
            attempted += 1
            if now >= parse_utc(str(candidate['expires_utc'])):
                attempted -= 1
                candidate.update(status='EXPIRED', entry_status='expired', execution_ready=False,
                                 last_checked_utc=iso_utc(now), last_error='candidate TTL expired')
                if candidate.get('lifecycle'):
                    candidate['lifecycle'] = asdict(expire(from_mapping(candidate['lifecycle']), at=now))
                    record(ledger, from_mapping(candidate['lifecycle']))
                checked.append(candidate)
                continue
            # Observe the closed-bar decision before requesting an executable quote.
            # v3 replays the original plan through at most eight hours, including
            # the preceding 20 bars needed to validate an earlier volume cross.
            from entry_timing import CURRENT_ENTRY_PLAN_VERSION
            history_limit = (64 if (candidate.get('timing_plan') or {}).get('timing_version')
                             == CURRENT_ENTRY_PLAN_VERSION else 22)
            candles = fetcher(futures_url("/fapi/v1/klines", symbol=symbol, interval="15m", limit=history_limit))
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
            evidence = dict(market_event_time=utc_ms(depth.get('T', depth.get('E'))),
                             received_at=iso_utc(received), decision_at=iso_utc(checked_at),
                             confirmation_bar_close_utc=utc_ms(confirmation_ms),
                             confirmation_received_at=iso_utc(confirmation_received),
                             execution_quote_valid=True, execution_depth=depth,
                             quote_observed_utc=iso_utc(checked_at))
            candidate['observation_phase'] = 'decision'
            candidate = evaluate_pending_candidate(
                candidate, quote=quote, depth=depth, candles=candles, observed_at=checked_at)
            candidate.update(evidence)
            _apply_entry_policy(candidate, state_path.parent)
            try:
                from top50_observability import annotate_observation
                annotate_observation(candidate, source_candidate=source, quote=quote, depth=depth,
                                     candles=candles, observed_at=checked_at, data_directory=state_path.parent,
                                     risk_policy=risk_policy, policy_source=policy_source)
            except Exception as exc:
                candidate['observability_error'] = {'reason': 'DIAGNOSTIC_FAILED',
                                                     'error_type': type(exc).__name__,
                                                     'can_authorize_execution': False}
            succeeded += 1
        except Exception as exc:  # Keep candidate pending; next 15m tick retries it.
            failed += 1
            error_types.add(type(exc).__name__)
            deadline = finite(getattr(exc, 'retry_at', None))
            delay = finite(getattr(exc, 'retry_after', None))
            if deadline is None and delay is not None and delay > 0:
                deadline = (observed_at or utc_now()).timestamp() + delay
            if deadline is not None:
                retry_at = max(retry_at or 0, deadline)
            candidate.update(
                status="PENDING",
                execution_ready=False, execution_quote_valid=False,
                last_checked_utc=iso_utc(now),
                last_error=str(exc),
                entry_status='waiting_data',
                why_not=['DATA_UNAVAILABLE'],
                execution_compatibility={'status': 'unavailable', 'can_authorize_execution': False,
                                         'reason': 'EXECUTABLE_QUOTE_UNAVAILABLE'},
                timing_shadow={'status': 'unavailable', 'shadow_only': True,
                               'can_authorize_execution': False, 'reason': 'EXECUTABLE_QUOTE_UNAVAILABLE'},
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
            "implementation_used": implementation,
            "status": "ready" if ready else "pending" if checked else "idle",
            "checked_utc": iso_utc(now),
            "candidate_count": len(checked),
            "ready_count": len(ready),
            "candidates": checked,
            "monitoring": {
                "status": ('partial' if succeeded else 'unavailable') if failed else
                          'complete' if attempted else 'idle',
                "attempted_count": attempted, "succeeded_count": succeeded,
                "failed_count": failed, "retry_at": retry_at,
                "error_types": sorted(error_types),
            },
        }
    )
    from early_warning import read_json as read_early_warning
    updated['entry_screening'] = build_entry_screening(
        updated, updated, observed_at=observed_at or utc_now(),
        early_warning=read_early_warning(state_path.parent / 'early_warning.json'))
    atomic_write_json(state_path, updated)
    atomic_write_json(
        output_path,
        {
            "schema_version": PENDING_SCHEMA_VERSION,
            "status": updated.get("status"),
            "implementation_used": implementation,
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


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=Path("data/pending_execution.json"))
    parser.add_argument("--output", type=Path, default=Path("data/execution_ready.json"))
    parser.add_argument("--commit", type=Path, default=Path("data/data_commit.json"))
    parser.add_argument("--lock", type=Path, default=Path("data/.daily_pipeline.lock"))
    parser.add_argument("--monitor-execution-id", help="Scheduler invocation identity for its result receipt.")
    parser.add_argument("--monitor-result", type=Path, help="Structured monitor result receipt path.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    started = utc_now()
    try:
        with exclusive_lock(args.lock):
            result = watch_pending(args.state, args.output, commit_path=args.commit)
            # Preserve the pre-portfolio/pre-fill decision for independent
            # variants, including entries blocked by the active score policy.
            from entry_research import record_observations, build_report
            research_db = args.state.parent / 'signal_lifecycle.sqlite3'
            record_observations(research_db, result)
            result['ready_count'] = sum(row.get('status') == 'READY' for row in result.get('candidates', []))
            result['status'] = 'ready' if result['ready_count'] else 'pending' if any(
                row.get('status') == 'PENDING' for row in result.get('candidates', [])) else 'idle'
            from early_warning import read_json as read_early_warning
            result['entry_screening'] = build_entry_screening(
                result, result, early_warning=read_early_warning(args.state.parent / 'early_warning.json'))
            atomic_write_json(args.state, result)
            atomic_write_json(args.output, {
                'schema_version': PENDING_SCHEMA_VERSION, 'checked_utc': result.get('checked_utc'),
                'implementation_used': result.get('implementation_used'),
                'status': result['status'],
                'execution_id': result.get('execution_id'), 'ready_count': result['ready_count'],
                'candidates': [row for row in result.get('candidates', []) if row.get('status') == 'READY'],
            })
            refresh_commit_marker(args.commit, args.state)
            # Publish an independently verifiable execution handoff only after
            # the final research-adjusted READY and pending files agree.
            from execution_signals import publish_trade_signals
            publish_trade_signals(args.state, args.output, args.commit)
            atomic_write_json(args.monitor_result or args.state.parent / 'execution_monitor_result.json', {
                'invocation_id': args.monitor_execution_id,
                'started_utc': iso_utc(started), 'completed_utc': iso_utc(utc_now()),
                'checked_utc': result.get('checked_utc'), 'monitoring': result['monitoring'],
            })
    except PipelineBusyError as exc:
        print(f"watcher skipped: {exc}")
        return 2
    if result.get('ready_count', 0):
        # Snapshot the fresh, verified handoff locally before its quote expires.
        try:
            from top50_leverage_study import refresh_leverage_study
            refresh_leverage_study(args.state.parent, capture_only=True)
        except Exception as exc:
            print(json.dumps({'leverage_study_capture': 'unavailable', 'error_type': type(exc).__name__}))
    print(json.dumps({"status": result.get("status"), "ready_count": result.get("ready_count", 0)}, ensure_ascii=False))
    from entry_timing import notify_changes
    try:
        notify_changes(args.state.parent, result)
    except PipelineBusyError:
        return 2  # Let monitor recovery refresh evidence before the next attempt.
    # The report can be rebuilt from the immutable observations on the next
    # tick. Its failure must not repeat a successful market check or delivery.
    try:
        with exclusive_lock(args.state.parent / '.entry_research_report.lock'):
            try:
                from top50_observability import write_observation_reports
                write_observation_reports(args.state.parent)
            except Exception as exc:
                print(json.dumps({'diagnostics': 'unavailable', 'error_type': type(exc).__name__}))
            build_report(research_db, args.state.parent / 'entry_research_report.json')
    except PipelineBusyError:
        logging.info('Entry research report already in progress')
    except Exception:
        logging.exception('Entry research report deferred until next monitor tick')
    return 3 if result['monitoring']['failed_count'] else 0
if __name__ == "__main__":
    raise SystemExit(main())
