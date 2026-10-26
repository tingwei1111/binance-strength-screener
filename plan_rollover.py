"""One bounded, freshly approved continuation of a timing-v3 pullback.

This pure adapter does not fetch bars, grant readiness, or mutate its inputs.
The caller must verify the previous publication and replay *all* futures 15m
bars from the retained timing start before any child can become READY.
Hashes below detect corrupted lineage; they are not cryptographic signatures.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import math
from typing import Any, Iterable, Mapping

from pipeline_utils import canonical_sha256, parse_utc

ROLLOVER_VERSION = 'pullback-rollover-v1'
STRATEGY_VERSION = '2.11.0'
TIMING_VERSION = 'timing-v3'
FOUR_HOURS = timedelta(hours=4)
BAR_MS = 900_000
STAGES = {'waiting_breakout', 'waiting_retest', 'confirmed'}
LIFECYCLE_ANCHORS = ('reference_price', 'breakout_level', 'atr_at_signal', 'invalidation_price')


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')


def _positive(value: Any) -> bool:
    try:
        return not isinstance(value, bool) and math.isfinite(float(value)) and float(value) > 0
    except (ValueError, TypeError, OverflowError):
        return False


def _require(condition: bool, reason: str) -> None:
    if not condition:
        raise ValueError(reason)


def _plan_id(candidate: Mapping[str, Any], receipt: Mapping[str, Any]) -> str:
    return canonical_sha256({'version': ROLLOVER_VERSION,
                             'candidate_id': candidate['candidate_id'],
                             'receipt_hash': receipt['receipt_hash']})


def _revision_valid(candidate: Mapping[str, Any], *, frozen_pivot: Any = None) -> bool:
    from entry_timing import retest_zone, zone_revision
    saved = candidate.get('entry_zone_revision')
    if not saved:
        return False
    timing = candidate['timing_trigger'] if frozen_pivot is None else {
        'trigger_price': frozen_pivot, 'breakout_bar_close_ms': saved.get('breakout_bar_close_ms')}
    zone = retest_zone(candidate['timing_plan'], timing)
    if not zone:
        return False
    expected = zone_revision(candidate['plan_id'], zone)
    return (all(saved.get(key) == value for key, value in expected.items())
            and candidate['entry_zone_low'] == zone['entry_zone_low']
            and candidate['entry_zone_high'] == zone['entry_zone_high']
            and parse_utc(saved['first_observed_utc']).timestamp() * 1000 > zone['breakout_bar_close_ms'])


def _candidate_id(candidate: Mapping[str, Any], signal: str) -> str:
    return f"{candidate['symbol']}:{signal}:{candidate.get('signal_origin', 'strength')}"


def _fresh(row: Mapping[str, Any], child: Mapping[str, Any], signal: str) -> None:
    _require(row.get('signal_bar_close_utc') == signal, 'FRESH_ROW_SOURCE_MISMATCH')
    _require(row.get('long_candidate') is True
             and row.get('daily_uptrend') is True and row.get('four_hour_uptrend') is True
             and row.get('quality_contract_risk_pass') is True
             and row.get('execution_state') in {'normal', 'caution'}
             and 1 <= int(row.get('strength_rank') or 999999) <= 50
             and row.get('execution_ready') is not True, 'FRESH_REAPPROVAL_REQUIRED')
    _require(child.get('status') == 'PENDING' and child.get('execution_ready') is not True
             and not child.get('first_ready_utc') and not child.get('rollover'), 'CHILD_NOT_FRESH_PENDING')
    _require(all(_positive(child.get(key)) for key in ('risk_budget_usdt', 'base_notional_cap_usdt',
                                                       'recommended_notional_usdt')),
             'FRESH_BUDGET_REQUIRED')
    plan = child.get('timing_plan') or {}
    _require(plan.get('timing_version') == TIMING_VERSION and plan.get('entry_mode') == 'PULLBACK'
             and plan.get('prepared_pullback') is True, 'FRESH_PULLBACK_REQUIRED')
    life = child.get('lifecycle') or {}
    _require(life.get('entry_mode') == 'PULLBACK' and life.get('entry_state') == 'WAIT'
             and life.get('signal_state') == 'WATCH' and life.get('order_state') == 'NOT_SUBMITTED',
             'CHILD_LIFECYCLE_INVALID')


def _carry_python(parent, child, row, previous, current, now):
    _check_parent_python(parent, child, row, previous, current, now)
    return _build_carried(parent, child, row, previous, current, now)


def _carry(parent, child, row, previous, current, now):
    import strategy_core
    if strategy_core.backend() == 'python':
        return _carry_python(parent, child, row, previous, current, now)
    support = parent.get('support_zone') or {}
    expected = canonical_sha256({'candidate_id': parent.get('candidate_id'), 'version': previous.get('strategy_versions'),
        'zone': [support.get('low'), support.get('high')], 'stop': parent.get('initial_stop'), 'expires': parent.get('expires_utc')})
    try:
        revision_valid = _revision_valid(parent) if parent.get('entry_zone_revision') else False
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
        revision_valid = False
    verdict = strategy_core.call('rollover_check_parent', parent=parent, child=child, row=row, previous=previous,
        current=current, now=now.isoformat(), expected_parent_plan_id=expected, parent_zone_revision_valid=revision_valid)
    _require(verdict['allowed'], verdict['reason'])
    return _build_carried(parent, child, row, previous, current, now)


def _check_parent_python(parent, child, row, previous, current, now):
    old_signal, new_signal = previous['signal_bar_close_utc'], current['signal_bar_close_utc']
    old_time, new_time = parse_utc(old_signal), parse_utc(new_signal)
    _require(parent.get('symbol') == child.get('symbol'), 'SYMBOL_MISMATCH')
    _require(parent.get('signal_bar_close_utc') == old_signal
             and child.get('signal_bar_close_utc') == new_signal
             and parent.get('candidate_id') == _candidate_id(parent, old_signal)
             and child.get('candidate_id') == _candidate_id(child, new_signal), 'CANDIDATE_SOURCE_MISMATCH')
    _require(not parent.get('rollover') and not parent.get('rollover_count'), 'ROLLOVER_LIMIT_REACHED')
    _require(not parent.get('first_ready_utc'), 'PARENT_ALREADY_READY')
    _require(parent.get('status') in {'PENDING', 'EXPIRED'} and parent.get('execution_ready') is not True,
             'PARENT_NOT_WAITING')
    _require(parse_utc(parent['expires_utc']) == new_time
             and parse_utc(child['expires_utc']) == old_time + 2 * FOUR_HOURS,
             'EXPIRY_BOUNDARY_MISMATCH')
    _require(new_time <= parse_utc(child['armed_utc']) <= now, 'CHILD_ARM_TIME_INVALID')
    _fresh(row, child, new_signal)
    plan, progress, life = parent.get('timing_plan') or {}, parent.get('timing_trigger') or {}, parent.get('lifecycle') or {}
    _require(plan.get('timing_version') == TIMING_VERSION and plan.get('entry_mode') == 'PULLBACK'
             and plan.get('prepared_pullback') is True, 'PARENT_PULLBACK_REQUIRED')
    _require(progress.get('version') == TIMING_VERSION and progress.get('mode') == 'PULLBACK'
             and progress.get('progress_stage') in STAGES, 'CONFIRMED_PIVOT_REQUIRED')
    _require(life.get('entry_mode') == 'PULLBACK' and life.get('strategy_version') == STRATEGY_VERSION
             and life.get('symbol') == parent['symbol'] and life.get('order_state') == 'NOT_SUBMITTED'
             and life.get('signal_id') == parent['candidate_id'] + ':' + previous['strategy_versions']['strategy_config_hash']
             and parse_utc(life['expires_at']) == new_time
             and parse_utc(life['as_of_timestamp']) <= now
             and all(_positive(life.get(key)) for key in LIFECYCLE_ANCHORS), 'PARENT_LIFECYCLE_INVALID')
    if parent['status'] == 'EXPIRED' or life.get('signal_state') == 'EXPIRED':
        _require(life.get('signal_state') == 'EXPIRED' and life.get('entry_state') == 'MISSED'
                 and life.get('decision_reason') == 'TTL_EXPIRED'
                 and new_time <= parse_utc(life['as_of_timestamp']) <= now, 'NON_CLOCK_TERMINAL')
    else:
        _require(life.get('signal_state') in {'WATCH', 'ACTIVE'} and life.get('entry_state') == 'WAIT',
                 'PARENT_NOT_WAITING')
    start = int(plan['timing_start_ms'])
    _require(old_time.timestamp() * 1000 <= start < new_time.timestamp() * 1000,
             'ORIGINAL_START_INVALID')
    _require(int(parse_utc(parent['armed_utc']).timestamp() * 1000) == start, 'ORIGINAL_START_MISMATCH')
    _require(not plan.get('rollover_pivot'), 'ROLLOVER_LIMIT_REACHED')
    pivot = {'price': progress.get('confirmed_pivot'), 'confirmed_at_ms': progress.get('pivot_confirmed_at_ms'),
             'pivot_bar_close_ms': progress.get('pivot_bar_close_ms')}
    _require(_positive(pivot['price']) and _positive(pivot['confirmed_at_ms'])
             and _positive(pivot['pivot_bar_close_ms']), 'PIVOT_EVIDENCE_MISSING')
    _require(int(pivot['confirmed_at_ms']) == int(pivot['pivot_bar_close_ms']) + BAR_MS
             and start <= int(pivot['pivot_bar_close_ms']) < int(pivot['confirmed_at_ms']) <= new_time.timestamp()*1000,
             'PIVOT_TIME_INVALID')
    stop, atr = parent.get('initial_stop'), parent.get('atr14')
    support = parent.get('support_zone') or {}
    _require(all(_positive(value) for value in (stop, atr, support.get('low'), support.get('high'),
                                               parent.get('entry_zone_low'), parent.get('entry_zone_high'))),
             'PRICE_ANCHOR_MISSING')
    _require(stop == plan.get('initial_stop') == life.get('invalidation_price')
             and atr == plan.get('atr14') == life.get('atr_at_signal')
             and support.get('low') == plan.get('entry_zone_low')
             and support.get('high') == plan.get('entry_zone_high')
             and 0 < stop < support['low'] <= support['high']
             and stop < parent['entry_zone_low'] <= parent['entry_zone_high']
             and stop < pivot['price'], 'PRICE_ANCHOR_MISMATCH')
    _require(parent.get('futures_tick_size') == plan.get('futures_tick_size') == child.get('futures_tick_size')
             and _positive(plan.get('futures_tick_size')), 'TICK_SIZE_CHANGED')
    expected_parent = canonical_sha256({'candidate_id': parent['candidate_id'], 'version': previous['strategy_versions'],
        'zone': [support['low'], support['high']], 'stop': stop, 'expires': parent['expires_utc']})
    _require(parent.get('plan_id') == expected_parent, 'PARENT_PLAN_ID_MISMATCH')
    _require(_positive(row.get('signal_low_4h')) and _positive(row.get('close'))
             and stop < float(row['signal_low_4h']) <= float(row['close']), 'NEW_4H_STOP_CHECK_FAILED')
    locked = parent.get('entry_zone_revision')
    if locked:
        _require(_revision_valid(parent), 'PARENT_RETEST_ZONE_INVALID')
    else:
        _require(progress['progress_stage'] == 'waiting_breakout'
                 and parent['entry_zone_low'] == support['low'] and parent['entry_zone_high'] == support['high'],
                 'PARENT_RETEST_ZONE_MISSING')


def _build_carried(parent, child, row, previous, current, now):
    old_signal, new_signal = previous['signal_bar_close_utc'], current['signal_bar_close_utc']
    plan, progress, life = parent['timing_plan'], parent['timing_trigger'], parent['lifecycle']
    start = int(plan['timing_start_ms'])
    pivot = {'price': progress['confirmed_pivot'], 'confirmed_at_ms': progress['pivot_confirmed_at_ms'],
             'pivot_bar_close_ms': progress['pivot_bar_close_ms']}
    stop, atr, support = parent['initial_stop'], parent['atr14'], parent['support_zone']
    locked = parent.get('entry_zone_revision')
    result = deepcopy(child)
    anchored_plan = deepcopy(plan)
    anchored_plan.update(required_history_start_ms=start, rollover_pivot=deepcopy(pivot))
    anchor = {'timing_plan': anchored_plan, 'support_zone': deepcopy(support), 'initial_stop': stop, 'atr14': atr,
              'lifecycle_prices': {key: life[key] for key in LIFECYCLE_ANCHORS},
              'parent_entry_zone': [parent['entry_zone_low'], parent['entry_zone_high']],
              'parent_zone_revision': deepcopy(locked), 'parent_timing_trigger': deepcopy(progress)}
    receipt = {'version': ROLLOVER_VERSION, 'count': 1, 'parent_candidate_id': parent['candidate_id'],
               'parent_plan_id': parent['plan_id'], 'parent_execution_id': previous['execution_id'],
               'child_execution_id': current['execution_id'], 'strategy_versions': deepcopy(current['strategy_versions']),
               'original_signal_bar_close_utc': old_signal, 'signal_bar_close_utc': new_signal,
               'original_expires_utc': parent['expires_utc'], 'rolled_utc': _iso(now),
               'fresh_bar_check': {'signal_bar_close_utc': row['signal_bar_close_utc'],
                                   'low': row['signal_low_4h'], 'close': row['close']}, 'anchor': anchor}
    receipt['receipt_hash'] = canonical_sha256(receipt)
    result.update(rollover=receipt, rollover_count=1, initial_stop=stop, atr14=atr,
                  support_zone=deepcopy(support), timing_plan=anchored_plan,
                  entry_zone_low=parent['entry_zone_low'], entry_zone_high=parent['entry_zone_high'],
                  timing_trigger=dict(deepcopy(progress), ready=False, revalidation_required=True),
                  execution_ready=False, entry_15m_confirmed=False, status='PENDING',
                  entry_status='waiting_timing_trigger', last_checked_utc=None, last_error=None)
    result['plan_id'] = _plan_id(result, receipt)
    result['lifecycle'].update(anchor['lifecycle_prices'], entry_zone_low=result['entry_zone_low'],
                                entry_zone_high=result['entry_zone_high'])
    if locked:
        from entry_timing import retest_zone, zone_revision
        result['entry_zone_revision'] = dict(zone_revision(result['plan_id'], retest_zone(anchored_plan, progress)),
                                             first_observed_utc=locked['first_observed_utc'])
    _require(validate_rollover_candidate(result), 'CHILD_INTEGRITY_FAILED')
    return result


def validate_rollover_candidate(candidate: Mapping[str, Any]) -> bool:
    """Check immutable lineage while permitting normal timing/lifecycle progress.

    A saved revision may first appear after rollover, but can only use the frozen
    pivot and original ATR. Fresh budget/size and current timing are deliberately
    mutable; this function never approves those checks or readiness itself.
    """
    if not candidate.get('rollover'):
        return not bool(candidate.get('rollover_count') or (candidate.get('timing_plan') or {}).get('rollover_pivot'))
    try:
        receipt = candidate['rollover']
        _require(receipt['version'] == ROLLOVER_VERSION and receipt['count'] == candidate.get('rollover_count') == 1,
                 'ROLLOVER_COUNT_INVALID')
        _require(receipt['receipt_hash'] == canonical_sha256({key: value for key, value in receipt.items() if key != 'receipt_hash'})
                 and candidate['plan_id'] == _plan_id(candidate, receipt), 'LINEAGE_HASH_MISMATCH')
        versions = receipt['strategy_versions']
        _require(versions['strategy_version'] == STRATEGY_VERSION and bool(versions['strategy_config_hash'])
                 and bool(versions['code_version']), 'LINEAGE_VERSION_INVALID')
        original = parse_utc(receipt['original_signal_bar_close_utc'])
        current = parse_utc(receipt['signal_bar_close_utc'])
        _require(current == original + FOUR_HOURS and parse_utc(receipt['original_expires_utc']) == current
                 and candidate['signal_bar_close_utc'] == receipt['signal_bar_close_utc']
                 and candidate['candidate_id'] == _candidate_id(candidate, receipt['signal_bar_close_utc'])
                 and parse_utc(candidate['expires_utc']) == original + 2 * FOUR_HOURS
                 and current <= parse_utc(receipt['rolled_utc']) < original + 2 * FOUR_HOURS,
                 'LINEAGE_TIME_INVALID')
        _require(receipt['parent_execution_id'] != receipt['child_execution_id']
                 and bool(receipt['parent_execution_id']) and bool(receipt['child_execution_id'])
                 and receipt['parent_candidate_id'] != candidate['candidate_id'], 'LINEAGE_ID_INVALID')
        anchor, plan, life = receipt['anchor'], candidate['timing_plan'], candidate['lifecycle']
        _require(plan == anchor['timing_plan'] and plan['timing_version'] == TIMING_VERSION
                 and plan['entry_mode'] == 'PULLBACK' and plan['prepared_pullback'] is True
                 and plan['required_history_start_ms'] == plan['timing_start_ms']
                 and candidate['initial_stop'] == anchor['initial_stop'] == plan['initial_stop']
                 and candidate['atr14'] == anchor['atr14'] == plan['atr14']
                 and candidate['support_zone'] == anchor['support_zone']
                 and candidate['futures_tick_size'] == plan['futures_tick_size'], 'ANCHOR_MISMATCH')
        _require(all(life[key] == value for key, value in anchor['lifecycle_prices'].items())
                 and life['entry_mode'] == 'PULLBACK' and life['strategy_version'] == STRATEGY_VERSION
                 and life['symbol'] == candidate['symbol']
                 and life['signal_id'] == candidate['candidate_id'] + ':' + versions['strategy_config_hash']
                 and parse_utc(life['expires_at']) == parse_utc(candidate['expires_utc'])
                 and life['entry_zone_low'] == candidate['entry_zone_low']
                 and life['entry_zone_high'] == candidate['entry_zone_high'], 'LIFECYCLE_ANCHOR_MISMATCH')
        if candidate.get('entry_zone_revision'):
            # A failed market-data check can replace timing_trigger with an
            # incomplete result. The persisted zone must remain recoverable.
            _require(_revision_valid(candidate, frozen_pivot=plan['rollover_pivot']['price']), 'RETEST_ZONE_INVALID')
            prior = anchor.get('parent_zone_revision')
            if prior:
                _require(all(candidate['entry_zone_revision'].get(key) == value for key, value in prior.items()
                             if key not in {'parent_plan_id', 'revision_id'}), 'LOCKED_ZONE_CHANGED')
        else:
            _require(not anchor.get('parent_zone_revision')
                     and [candidate['entry_zone_low'], candidate['entry_zone_high']] == anchor['parent_entry_zone'],
                     'ENTRY_ZONE_CHANGED')
        return True
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
        return False


def _check_envelope_python(previous, current, rows, now):
    _require(isinstance(previous, Mapping), 'PREVIOUS_PUBLICATION_MISSING')
    old_versions, new_versions = previous['strategy_versions'], current['strategy_versions']
    _require(old_versions.get('strategy_version') == new_versions.get('strategy_version') == STRATEGY_VERSION
             and all(old_versions.get(key) and old_versions.get(key) == new_versions.get(key)
                     for key in ('strategy_config_hash', 'code_version')), 'VERSION_OR_CONFIG_MISMATCH')
    _require(previous.get('execution_id') and current.get('execution_id')
             and previous['execution_id'] != current['execution_id'], 'EXECUTION_LINEAGE_INVALID')
    old, fresh = parse_utc(previous['signal_bar_close_utc']), parse_utc(current['signal_bar_close_utc'])
    _require(fresh - old == FOUR_HOURS, 'NOT_IMMEDIATE_NEXT_4H')
    _require(fresh <= now < old + 2 * FOUR_HOURS, 'ROLLOVER_WINDOW_CLOSED')
    _require(parse_utc(previous['expires_utc']) == fresh
             and parse_utc(current['expires_utc']) == old + 2 * FOUR_HOURS, 'EXPIRY_BOUNDARY_MISMATCH')
    parent_list, row_list = previous['candidates'], list(rows)
    parents = {item['symbol']: item for item in parent_list}
    fresh_rows = {item['symbol']: item for item in row_list}
    _require(len(parents) == len(parent_list) and len(fresh_rows) == len(row_list)
             and len({item['symbol'] for item in current['candidates']}) == len(current['candidates']),
             'DUPLICATE_SYMBOL_LINEAGE')
    return parents, fresh_rows


def _check_envelope(previous, current, rows, now):
    import strategy_core
    if strategy_core.backend() == 'python':
        return _check_envelope_python(previous, current, rows, now)
    verdict = strategy_core.call('rollover_check_envelope', previous=previous, current=current, rows=rows, now=now.isoformat())
    _require(verdict['allowed'], verdict['reason'])
    return ({item['symbol']: item for item in previous['candidates']}, {item['symbol']: item for item in rows})


def roll_forward_pending(previous: Mapping[str, Any] | None, current: Mapping[str, Any], *,
                         rows: Iterable[Mapping[str, Any]], now: datetime) -> dict[str, Any]:
    """Copy ``current`` and selectively continue eligible prior pullback plans.

    Rejections leave the freshly armed candidate intact and add a reason receipt.
    No previous publication, duplicate symbols or incompatible lineage fail
    closed for rollover only. Final entry still requires the ordinary watcher.
    """
    result = deepcopy(current)
    diagnostics = {'version': ROLLOVER_VERSION, 'evaluated_utc': _iso(now), 'carried_count': 0, 'receipts': []}
    result['rollover_diagnostics'] = diagnostics
    try:
        parents, fresh_rows = _check_envelope(previous, current, list(rows), now)
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError) as error:
        diagnostics['reason'] = str(error)
        return result
    for index, child in enumerate(result['candidates']):
        symbol = child.get('symbol')
        receipt = {'symbol': symbol, 'candidate_id': child.get('candidate_id'), 'status': 'not_carried'}
        try:
            _require(symbol in parents, 'PREVIOUS_CANDIDATE_MISSING')
            _require(symbol in fresh_rows, 'FRESH_ROW_MISSING')
            carried = _carry(parents[symbol], child, fresh_rows[symbol], previous, current, now)
            result['candidates'][index] = carried
            receipt.update(status='carried', reason='FRESH_PULLBACK_CONTINUATION',
                           parent_plan_id=parents[symbol]['plan_id'], child_plan_id=carried['plan_id'])
            diagnostics['carried_count'] += 1
        except (KeyError, TypeError, ValueError, OverflowError, AttributeError) as error:
            receipt['reason'] = str(error)
        diagnostics['receipts'].append(receipt)
    return result
