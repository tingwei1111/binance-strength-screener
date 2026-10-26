"""Entry diagnostics, independent from strength ranking and uncalibrated returns."""
from __future__ import annotations

from datetime import datetime
import math
from typing import Any, Mapping
import json
from pathlib import Path

from pipeline_utils import parse_utc
from pipeline_utils import STRATEGY_VERSION
from research_experiment import capture_experiment, same_experiment


def apply_promoted_policy(row: dict[str, Any], path: Path) -> None:
    """Promotions can only tighten the score gate; all hard checks still apply."""
    row['research_execution_eligible'] = row.get('execution_ready') is True
    row['active_entry_policy'] = 'baseline'
    row['calibrated_win_rate']=None
    row['calibrated_expected_net_r']=None
    row['calibration_sample_count']=0
    row['calibrated_win_rate_wilson_95']=None
    row['calibrated_net_r_cluster_lower_95']=None
    row['calibration_independent_signal_bars']=0
    captured = capture_experiment(row)
    if 'experiment_quarantine' not in captured:
        row.pop('experiment_quarantine',None)
    row.update(captured)
    signal_version=(row.get('lifecycle') or {}).get('strategy_version')
    if signal_version is not None and signal_version != STRATEGY_VERSION:
        return  # Never transfer another version's calibration or promoted gate.
    calibration_path=path.with_name('entry_quality_calibration.json')
    if calibration_path.exists():
        try:
            calibration=json.loads(calibration_path.read_text())
            if not isinstance(calibration, dict):
                raise ValueError('calibration must be an object')
            if calibration.get('strategy_version')==STRATEGY_VERSION and same_experiment(row, calibration):
                score=float(row.get('entry_quality_score') or 0)
                for bucket in calibration.get('bins',[]):
                    if not isinstance(bucket, dict):
                        raise ValueError('calibration bucket must be an object')
                    if bucket.get('calibrated') and bucket['score_low']<=score and (score<bucket['score_high'] or score==100==bucket['score_high']):
                        row['calibrated_win_rate']=bucket['win_rate']
                        row['calibrated_expected_net_r']=bucket['expected_net_r']
                        row['calibration_sample_count']=bucket['n']
                        row['calibrated_win_rate_wilson_95']=bucket.get('win_rate_wilson_95')
                        row['calibrated_net_r_cluster_lower_95']=bucket.get('cluster_mean_net_r_lower_95')
                        row['calibration_independent_signal_bars']=bucket.get('independent_signal_bars',0)
        except (OSError,ValueError,TypeError,KeyError):
            pass  # Calibration is optional; it does not grant execution readiness.
    if not path.exists():
        return
    try:
        policy=json.loads(path.read_text())
        if not isinstance(policy, dict):
            raise ValueError('policy must be an object')
        if (policy.get('strategy_version') != STRATEGY_VERSION or policy.get('status') != 'active'
                or not same_experiment(row, policy)):
            return
        if policy.get('scope') != 'simulation_entry_quality_only' or policy.get('minimum_score') not in (70,80):
            raise ValueError('invalid promotion')
        row['active_entry_policy']=policy['id']
        row['entry_quality_is_shadow']=False
        if row['research_execution_eligible'] and float(row.get('entry_quality_score') or 0)<policy['minimum_score']:
            row.update(status='PENDING',entry_status='waiting_entry_quality',execution_ready=False)
            row.setdefault('why_not',[]).append('PROMOTED_ENTRY_QUALITY_GATE')
    except (OSError,ValueError,KeyError,TypeError):
        if row.get('status') in {'PENDING','READY'}:
            row.update(status='PENDING',entry_status='waiting_policy_data',execution_ready=False)
            row.setdefault('why_not',[]).append('INVALID_PROMOTION_FILE')


def assess_entry(row: Mapping[str, Any], at: datetime) -> dict[str, Any]:
    def number(key: str, default: float = 0.0) -> float:
        try:
            value = float(row.get(key, default))
            return value if math.isfinite(value) else default
        except (ValueError, TypeError):
            return default

    state = row.get('lifecycle') or {}
    try:
        age = max(0.0, (at - parse_utc(str(row['signal_bar_close_utc']))).total_seconds() / 60)
    except (ValueError, KeyError, TypeError):
        age = None
    regime = str(row.get('market_regime_state', 'unknown'))
    allowed = regime in {'risk_on', 'caution'}
    # Old snapshots lack this field. They may be observed, but cannot establish
    # a new executable entry until the next versioned 4H scan supplies policy.
    reasons: list[str] = []
    fill = number('simulated_entry_price')
    low, high = number('entry_zone_low'), number('entry_zone_high')
    in_zone = low > 0 and low <= fill <= high
    confirmed = row.get('entry_15m_confirmed') is True
    slip = number('entry_slippage_bps', 10000)
    extension = state.get('extension_in_atr')
    if not allowed:
        reasons.append('REGIME_BLOCKED_OR_UNKNOWN')
    if not in_zone:
        reasons.append('PRICE_OUTSIDE_ZONE')
    if not confirmed:
        reasons.append('WAIT_CLOSED_15M_CONFIRMATION')
    if slip > number('max_entry_slippage_bps', 20):
        reasons.append('EXCESSIVE_SLIPPAGE')
    if extension is not None and extension > 1.5:
        reasons.append('PRICE_EXTENDED')
    if row.get('last_error'):
        reasons.append(str(row['last_error']))
    # This score is diagnostic only. It is not a win probability or promotion
    # threshold; execution continues to rely on explicit hard gates.
    score = (30 if in_zone else 0) + (30 if confirmed else 0)
    score += 20 * max(0.0, 1 - slip / 20)
    score += 20 * max(0.0, 1 - (age if age is not None else 240) / 240)
    stop = number('initial_stop')
    risk = fill - stop
    from strategy_policy import target_r_for
    target_r = target_r_for(row)
    target = fill + target_r * risk if fill > stop > 0 else None
    costs = fill * (10 + max(15, number('exit_slippage_bps'))) / 10000
    return {
        'entry_quality_score': round(score, 2), 'entry_quality_version': 'diagnostic-v1',
        'entry_quality_is_shadow': True, 'entry_policy_allowed': allowed,
        'signal_age_minutes': round(age, 2) if age is not None else None,
        'why_not': list(dict.fromkeys(reasons)),
        'entry_plan': {'zone_low': low, 'zone_high': high, 'stop': stop,
                       'estimated_fill': fill or None,
                       'target_r': target_r, 'illustrative_target': target,
                       'illustrative_2r_target': target if target_r == 2 else None,
                       'estimated_cost_per_unit': costs,
                       'net_rr_at_illustrative_target': (target_r * risk - costs) / (risk + costs) if target else None,
                       'expires_at': row.get('expires_utc'), 'fill_probability': None,
                       'expected_net_return': None},
    }
