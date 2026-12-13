"""Non-authoritative watcher diagnostics, isolated from signal publication."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from execution_risk import preview_candidate
from pipeline_utils import atomic_write_json


def annotate_observation(candidate, *, source_candidate, quote, depth, candles,
                         observed_at, data_directory, risk_policy, policy_source):
    """Add diagnostics only. Shadow failures never change the baseline decision."""
    try:
        candidate['execution_compatibility'] = preview_candidate(
            candidate, policy=risk_policy, quote=quote, policy_source=policy_source)
    except Exception as exc:
        candidate['execution_compatibility'] = {'status': 'unavailable', 'can_authorize_execution': False,
                                               'reason': 'RISK_DIAGNOSTIC_FAILED',
                                               'error_type': type(exc).__name__}
    try:
        from entry_timing_shadow import observe_timing_shadow, record_shadow_observation
        observation = observe_timing_shadow(source_candidate, quote=quote, depth=depth,
                                             candles=candles, observed_at=observed_at,
                                             baseline_result=candidate)
        receipt = record_shadow_observation(Path(data_directory) / 'entry_timing_shadow.sqlite3', observation)
        candidate['timing_shadow'] = {
            key: observation.get(key) for key in
            ('schema_version', 'observation_id', 'observed_at', 'shadow_plan_id', 'shadow_only', 'can_authorize_execution')}
        candidate['timing_shadow']['branches'] = {
            name: {key: branch.get(key) for key in ('shadow_id', 'variant', 'eligible', 'state', 'reason')}
            for name, branch in observation['branches'].items()}
        candidate['timing_shadow']['recorded'] = receipt['recorded']
    except Exception as exc:
        # Only a fixed error type is published; never propagate untrusted raw
        # data/error strings or convert a diagnostic failure into an order gate.
        candidate['timing_shadow'] = {'status': 'unavailable', 'shadow_only': True,
                                      'can_authorize_execution': False,
                                      'reason': 'SHADOW_DIAGNOSTIC_FAILED', 'error_type': type(exc).__name__}


def read_timing_shadow_report(directory, *, now):
    """Rebuild the timing comparison from the shadow ledger and verified local inputs."""
    from entry_timing_shadow import shadow_report
    from entry_timing_shadow_settlement import load_shadow_market_inputs

    directory = Path(directory)
    return shadow_report(directory / 'entry_timing_shadow.sqlite3', now_ms=int(now.timestamp() * 1000),
                         market_inputs=load_shadow_market_inputs(directory))


def write_observation_reports(data_directory, *, now=None):
    """Called after the official feed commit. Does not rewrite that feed."""
    directory = Path(data_directory)
    now = now or datetime.now(timezone.utc)
    health = {'as_of': now.isoformat(), 'can_authorize_execution': False}
    shadow = None
    try:
        shadow = read_timing_shadow_report(directory, now=now)
        atomic_write_json(directory / 'entry_timing_shadow_report.json', shadow)
        health['shadow_report'] = 'written'
    except Exception as exc:
        health['shadow_report'] = 'unavailable'
        health['shadow_error_type'] = type(exc).__name__
    try:
        from top50_execution_report import write_execution_report
        write_execution_report(directory, now=now, shadow_summary=shadow)
        health['execution_report'] = 'written'
    except Exception as exc:
        health['execution_report'] = 'unavailable'
        health['execution_error_type'] = type(exc).__name__
    atomic_write_json(directory / 'top50_observability_health.json', health)
    return health
