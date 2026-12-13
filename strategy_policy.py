"""Versioned notification/research policy; never submits exchange orders."""
from __future__ import annotations

from datetime import timedelta
import math
from typing import Any, Mapping

CURRENT_STRATEGY_VERSION = '2.16.0'
POLICY_ID = 'no-rollover-1r-v1'
ONE_R_STRATEGY_VERSIONS = frozenset({'2.12.0', '2.13.0', '2.14.0', '2.15.0', '2.16.0'})


def exit_policy_for_version(version: str | None) -> dict[str, Any] | None:
    if version not in ONE_R_STRATEGY_VERSIONS:
        parts = str(version or '').split('.')
        if len(parts) == 3 and all(part.isdigit() for part in parts) and tuple(map(int, parts)) >= (2, 12, 0):
            raise ValueError('UNSUPPORTED_STRATEGY_POLICY_VERSION')
        return None
    return {'policy_id': POLICY_ID, 'rollover_allowed': False,
            'plan_ttl_hours': 4, 'target_r': 1.0, 'max_holding_hours': 24,
            'risk_budget_cap_usdt': 50.0, 'early_no_progress_exit': False,
            'target_basis': 'entry_fill_minus_original_stop',
            'target_is_before_costs': True}


def row_strategy_version(row: Mapping[str, Any]) -> str | None:
    life_version = (row.get('lifecycle') or {}).get('strategy_version')
    version = row.get('strategy_version')
    if version and life_version and version != life_version:
        raise ValueError('STRATEGY_POLICY_VERSION_MISMATCH')
    return life_version or version


def target_r_for(row: Mapping[str, Any]) -> float:
    """Legacy observations retain their original 2R research contract."""
    policy = exit_policy_for_version(row_strategy_version(row))
    if policy and row.get('exit_policy') is not None and row['exit_policy'] != policy:
        raise ValueError('EXIT_POLICY_MISMATCH')
    return policy['target_r'] if policy else 2.0


def validate_plan_policy(row: Mapping[str, Any], *, expected_strategy_version: str | None = None) -> None:
    """Reject modified policy/TTL/rollover evidence on newly versioned plans."""
    from pipeline_utils import parse_utc
    exit_policy_for_version(expected_strategy_version)  # Unknown future envelopes cannot use legacy defaults.
    version = row_strategy_version(row)
    if (expected_strategy_version is not None
            and (version is not None or expected_strategy_version in ONE_R_STRATEGY_VERSIONS)
            and version != expected_strategy_version):
        raise ValueError('PLAN_ENVELOPE_VERSION_MISMATCH')
    policy = exit_policy_for_version(version)
    if policy is None:
        return
    if row.get('exit_policy') != policy:
        raise ValueError('EXIT_POLICY_MISMATCH')
    try:
        budget = float(row['risk_budget_usdt'])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError('INVALID_POLICY_RISK_BUDGET') from exc
    if not math.isfinite(budget) or not 0 < budget <= policy['risk_budget_cap_usdt']:
        raise ValueError('POLICY_RISK_BUDGET_EXCEEDED')
    if (row.get('rollover') or row.get('rollover_count')
            or (row.get('timing_plan') or {}).get('rollover_pivot')):
        raise ValueError('ROLLOVER_DISABLED_BY_POLICY')
    expiry = parse_utc(str(row['expires_utc']))
    signal = parse_utc(str(row['signal_bar_close_utc']))
    if not signal < expiry <= signal + timedelta(hours=policy['plan_ttl_hours']):
        raise ValueError('PLAN_TTL_EXCEEDS_POLICY')
    life_expiry = (row.get('lifecycle') or {}).get('expires_at')
    if life_expiry and parse_utc(life_expiry) != expiry:
        raise ValueError('PLAN_POLICY_EXPIRY_MISMATCH')


def apply_exit_plan(row: dict[str, Any]) -> None:
    """Attach a quote-based 1R reference only after the entry checks pass."""
    from pipeline_utils import parse_utc
    policy = exit_policy_for_version(row_strategy_version(row))
    if policy is None:
        return
    validate_plan_policy(row)
    row.pop('trade_exit_plan', None)
    if row.get('execution_ready') is not True:
        return
    entry, stop = float(row['simulated_entry_price']), float(row['initial_stop'])
    if not math.isfinite(entry) or not math.isfinite(stop) or not entry > stop > 0:
        raise ValueError('INVALID_EXIT_PLAN_PRICES')
    observed = parse_utc(row['quote_observed_utc'])
    row['trade_exit_plan'] = {
        'policy_id': POLICY_ID, 'entry_reference_price': entry,
        'entry_reference_utc': row['quote_observed_utc'],
        'initial_stop': stop, 'risk_per_unit': entry - stop,
        'target_r': 1.0, 'target_price': entry + (entry - stop),
        'max_holding_hours': 24,
        'time_exit_reference_utc': (observed + timedelta(hours=24)).isoformat().replace('+00:00', 'Z'),
        'target_is_before_costs': True,
        'reference_only': True,
    }


def policy_notification_lines(row: Mapping[str, Any], *, ready: bool = False) -> list[str]:
    """Render only the policy recorded on this plan, never relabel old plans."""
    policy = exit_policy_for_version(row_strategy_version(row))
    if policy is None or row.get('exit_policy') != policy:
        return []
    lines = ['策略：不展延＋1R｜原 4H 到期失效',
             '出場規則：原停損／1R 停利／進場滿 24 小時，先到者為準。']
    plan = row.get('trade_exit_plan') or {}
    if ready and plan.get('policy_id') == POLICY_ID:
        from telegram_delivery import display_price
        entry, stop = plan.get('entry_reference_price'), row.get('initial_stop')
        try:
            valid = (math.isfinite(entry) and math.isfinite(stop) and entry > stop > 0
                     and entry == row.get('simulated_entry_price')
                     and plan.get('target_price') == entry + (entry - stop)
                     and plan.get('entry_reference_utc') == row.get('quote_observed_utc'))
        except TypeError:
            valid = False
        if valid:
            lines.append('成交估價 <code>' + display_price(entry) + '</code>｜1R 目標 <code>'
                         + display_price(plan['target_price']) + '</code>（未扣成本）')
    lines.append('1R＝進場價－原停損；實際成交不同須重算，通知不代表已成交或已掛單。')
    return lines
