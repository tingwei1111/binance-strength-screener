"""Pure, fail-closed research identities and read-only legacy provenance.

Never rewrite immutable observations. Legacy envelopes are derived only from
recorded configuration/model evidence; an unknown record is quarantined.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from contextlib import closing
import json
import math
from pathlib import Path
import re
import sqlite3
from typing import Any, Iterable, Mapping

from pipeline_utils import STRATEGY_VERSION, canonical_sha256, parse_utc
from strategy_policy import row_strategy_version, target_r_for

SCHEMA = 'research-experiment-v1'
SIZING_MODEL = 'fixed-risk50-cash10000-max3-no-leverage-v1'
REPLAY_MODEL = 'forward-replay-2'
RANKED_REPLAY_MODEL = 'forward-replay-4-ranked-1r'
REPLAY_MODELS_BY_STRATEGY_VERSION = {
    '2.12.0': 'forward-replay-3-1r',
    '2.13.0': RANKED_REPLAY_MODEL,
    '2.14.0': RANKED_REPLAY_MODEL,
    '2.15.0': RANKED_REPLAY_MODEL,
    '2.16.0': RANKED_REPLAY_MODEL,
}
CURRENT_REPLAY_MODEL = REPLAY_MODELS_BY_STRATEGY_VERSION[STRATEGY_VERSION]
DIMENSIONS = ('family', 'strategy_version', 'config_hash', 'timing_version',
              'execution_model', 'sizing_model', 'cost_model')


def replay_model_for_version(version: str | None) -> str:
    """Keep the legacy 2R model immutable when the running policy changes."""
    return REPLAY_MODELS_BY_STRATEGY_VERSION.get(version, REPLAY_MODEL)


def replay_contract(row: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve exits from recorded version evidence, rejecting mixed contracts."""
    version = row_strategy_version(row)
    experiment = None
    if 'experiment' in row or 'experiment_id' in row:
        experiment = validated_experiment(row.get('experiment'))
        if not experiment or row.get('experiment_id') != experiment['experiment_id']:
            raise ValueError('INVALID_REPLAY_EXPERIMENT')
        if version and version != experiment['strategy_version']:
            raise ValueError('REPLAY_EXPERIMENT_VERSION_MISMATCH')
        version = version or experiment['strategy_version']
    model = replay_model_for_version(version)
    if experiment and not experiment['execution_model'].endswith('+' + model):
        raise ValueError('REPLAY_EXPERIMENT_MODEL_MISMATCH')
    if row.get('model_version') and row['model_version'] != model:
        raise ValueError('REPLAY_MODEL_VERSION_MISMATCH')
    target = target_r_for(dict(row, strategy_version=version))
    return {'model_version': model, 'target_r': target, 'max_holding_hours': 24,
            'target_basis': 'entry_fill_minus_original_stop', 'target_is_before_costs': True}


def make_experiment(*, family: str, strategy_version: str, config_hash: str,
                    timing_version: str, execution_model: str,
                    sizing_model: str = SIZING_MODEL,
                    cost_model: Mapping[str, Any] | None = None) -> dict[str, Any]:
    if family not in {'quality', 'timing'} or not all((strategy_version, config_hash,
                                                     timing_version, execution_model, sizing_model)):
        raise ValueError('INCOMPLETE_EXPERIMENT_IDENTITY')
    body = dict(family=family, strategy_version=strategy_version, config_hash=config_hash,
                timing_version=timing_version, execution_model=execution_model,
                sizing_model=sizing_model, cost_model=dict(cost_model or {
                    'version': 'replay-cost-v1', 'fee_bps_per_side': 5,
                    'exit_impact_bps': 15, 'entry_impact': 'captured-fill',
                    'funding': 'published-events'}))
    for key in ('fee_bps_per_side','exit_impact_bps'):
        value = body['cost_model'].get(key)
        if isinstance(value,float) and value.is_integer():
            body['cost_model'][key] = int(value)
    return dict(body, schema_version=SCHEMA, experiment_id=canonical_sha256([SCHEMA, body]))


def validated_experiment(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, Mapping) or value.get('schema_version') != SCHEMA:
        return None
    try:
        expected = make_experiment(**{key: value[key] for key in DIMENSIONS})
        return expected if value.get('experiment_id') == expected['experiment_id'] else None
    except (KeyError, TypeError, ValueError):
        return None


def current_experiment(directory: Path | None = None, family: str = 'quality', *,
                       config_hash: str | None = None) -> dict[str, Any] | None:
    """Use the published configuration, never assume a missing hash is current."""
    if not config_hash and directory is not None:
        try:
            data = json.loads((directory / 'binance_strength_ranking.json').read_text())
            versions = data['metadata']['versions']
            if versions['strategy_version'] != STRATEGY_VERSION:
                return None
            config_hash = versions['strategy_config_hash']
        except (OSError, ValueError, KeyError, TypeError):
            return None
    if not config_hash:
        return None
    from entry_timing import CURRENT_ENTRY_PLAN_VERSION, TIMING_VERSION
    from execution_audit import MODEL_VERSION
    from strategy_research import MODEL_VERSION as replay_model, FEE_RATE, EXIT_SLIPPAGE
    return make_experiment(family=family, strategy_version=STRATEGY_VERSION,
        config_hash=config_hash, timing_version=CURRENT_ENTRY_PLAN_VERSION if family == 'quality' else TIMING_VERSION,
        execution_model=f'{MODEL_VERSION if family == "quality" else "observed-ask-impact15-v1"}+{replay_model}',
        cost_model={'version':'replay-cost-v1','fee_bps_per_side':FEE_RATE*10000,
                    'exit_impact_bps':EXIT_SLIPPAGE*10000,'entry_impact':'captured-fill',
                    'funding':'published-events'})


def _signal_key(version: Any, timestamp: Any) -> tuple[str, int] | None:
    try:
        return str(version), int(parse_utc(str(timestamp)).timestamp() * 1000)
    except (TypeError, ValueError):
        return None


def load_config_provenance(directory: Path) -> dict[tuple[str, int], dict[str, Any]]:
    """Unique persisted scan config for a version/bar; ambiguous joins stay unknown."""
    path = directory / 'binance_research.sqlite3'
    if not path.exists():
        return {}
    grouped = defaultdict(lambda: defaultdict(list))
    with closing(sqlite3.connect(f'file:{path}?mode=ro', uri=True, timeout=30)) as db:
        try:
            rows = db.execute('SELECT run_id,strategy_version,signal_bar_close_utc,strategy_config_hash FROM signal_runs')
            for run_id, version, signal, config in rows:
                key = _signal_key(version, signal)
                if key and config:
                    grouped[key][config].append(run_id)
        except sqlite3.OperationalError:
            return {}
    return {key: {'config_hash': next(iter(configs)), 'source': 'immutable_signal_runs_unique_version_bar',
                   'run_ids': next(iter(configs.values()))}
            for key, configs in grouped.items() if len(configs) == 1}


def observation_experiment(row: Mapping[str, Any], family: str = 'quality', *,
                           provenance: Mapping | None = None) -> dict[str, Any] | None:
    life = row.get('lifecycle') or {}
    try:
        version = row_strategy_version(row)
        target_r_for(row)
    except (TypeError, ValueError):
        return None
    recorded_configs = [row[k] for k in ('strategy_config_hash','config_hash') if row.get(k)]
    suffix = str(life.get('signal_id') or '').rsplit(':',1)[-1]
    if re.fullmatch('[0-9a-f]{64}',suffix):
        recorded_configs.append(suffix)
    if len(set(recorded_configs)) > 1:
        return None
    timing = (row.get('timing_plan') or {}).get('timing_version')
    if 'experiment' in row or 'experiment_id' in row:
        explicit = validated_experiment(row.get('experiment'))
        if not explicit or explicit['family'] != family or row.get('experiment_id') != explicit['experiment_id']:
            return None
        if ((version and version != explicit['strategy_version'])
                or (recorded_configs and recorded_configs[0] != explicit['config_hash'])
                or (timing and timing != explicit['timing_version'])
                or (row.get('model_version') and not explicit['execution_model'].endswith('+'+str(row['model_version'])))
                or (family == 'quality' and row.get('execution_model_version') and not
                    explicit['execution_model'].startswith(str(row['execution_model_version'])+'+'))):
            return None
        replay_model = explicit['execution_model'].rsplit('+', 1)[-1]
        if replay_model.startswith('forward-replay-') and replay_model != replay_model_for_version(explicit['strategy_version']):
            return None
        return explicit
    config = recorded_configs[0] if recorded_configs else None
    if not config and provenance:
        proof = provenance.get(_signal_key(version, row.get('signal_bar_close_utc')))
        config = proof.get('config_hash') if proof else None
    if family == 'quality':
        entry_model = row.get('execution_model_version')
        # Only this recorded audited execution model has a legacy contract.
        if entry_model != 'perpetual-quantity-depth-v2':
            return None
    else:
        if timing != 'timing-v1' or (row.get('mode') and row.get('entry_slippage_assumption_bps') != 15):
            return None
        entry_model = 'observed-ask-impact15-v1'
    if not all((version, config, timing)):
        return None
    return make_experiment(family=family, strategy_version=version, config_hash=config,
                           timing_version=timing, execution_model=f'{entry_model}+{replay_model_for_version(version)}')


def attach_experiment(row: Mapping[str, Any], family: str = 'quality', *,
                      provenance: Mapping | None = None) -> dict[str, Any]:
    result = dict(row)
    experiment = observation_experiment(row, family, provenance=provenance)
    if experiment:
        result.pop('experiment_quarantine',None)
        result.update(experiment=experiment, experiment_id=experiment['experiment_id'])
        life = row.get('lifecycle') or {}
        proof = (provenance or {}).get(_signal_key(life.get('strategy_version') or row.get('strategy_version'),
                                                 row.get('signal_bar_close_utc')))
        config_source = ('explicit_config_hash' if row.get('strategy_config_hash') or row.get('config_hash') else
                         'lifecycle_signal_id_sha256' if str(life.get('signal_id') or '').endswith(experiment['config_hash']) else
                         'immutable_signal_runs_unique_version_bar')
        result['experiment_provenance'] = row.get('experiment_provenance') or {
            'method':'recorded_envelope' if 'experiment' in row else 'derived_legacy_contract',
            'config_source':config_source,'config_hash':experiment['config_hash'],
            'run_ids':proof['run_ids'] if proof and config_source.startswith('immutable') else [],
            'replay_contract':experiment['execution_model'].rsplit('+', 1)[-1] +
                ': versioned target, 24h, fixed 5bps/side, exit15bps, published funding',
            'timing_source':'recorded_timing_plan','execution_source':
                'recorded_execution_model_version' if family == 'quality' else 'recorded_timing_v1_and_entry_impact15'}
    else:
        result['experiment_quarantine'] = 'MISSING_AMBIGUOUS_OR_INVALID_EXPERIMENT_IDENTITY'
    return result


def capture_experiment(row: Mapping[str, Any]) -> dict[str, Any]:
    """Stamp a newly checked executable quote with the running research contract.

    Historical readers use attach_experiment instead. This function is only
    called while producing a new observation, never to migrate stored rows.
    """
    result = dict(row)
    life = row.get('lifecycle') or {}
    config = row.get('strategy_config_hash') or row.get('config_hash')
    suffix = str(life.get('signal_id') or '').rsplit(':',1)[-1]
    if config and re.fullmatch('[0-9a-f]{64}',suffix) and config != suffix:
        return attach_experiment(row)
    if not config and re.fullmatch('[0-9a-f]{64}',suffix):
        config = suffix
    from execution_audit import MODEL_VERSION
    from entry_timing import CURRENT_ENTRY_PLAN_VERSION
    if (config and life.get('strategy_version') == STRATEGY_VERSION
            and row.get('execution_model_version') == MODEL_VERSION
            and (row.get('timing_plan') or {}).get('timing_version') == CURRENT_ENTRY_PLAN_VERSION):
        experiment = current_experiment(config_hash=config)
        result.update(experiment=experiment,experiment_id=experiment['experiment_id'],
                      experiment_provenance='captured_current_research_contract')
        result.pop('experiment_quarantine',None)
        return result
    return attach_experiment(row)


def select_experiment(rows: Iterable[Mapping[str, Any]], expected: Mapping[str, Any] | None,
                      family: str = 'quality', *, provenance: Mapping | None = None
                      ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    accepted, rejected = [], Counter()
    expected = validated_experiment(expected)
    for row in rows:
        attached = attach_experiment(row, family, provenance=provenance)
        if attached.get('experiment_quarantine'):
            rejected['unknown_or_invalid_identity'] += 1
        elif not expected:
            rejected['current_identity_unavailable'] += 1
        elif attached['experiment_id'] != expected['experiment_id']:
            rejected['different_experiment'] += 1
        else:
            accepted.append(attached)
    return accepted, {'accepted': len(accepted), 'quarantined': dict(rejected),
                      'experiment_id': expected['experiment_id'] if expected else None}


def same_experiment(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
    if left.get('experiment_quarantine') or right.get('experiment_quarantine'):
        return False
    a, b = validated_experiment(left.get('experiment')), validated_experiment(right.get('experiment'))
    return bool(a and b and a['experiment_id'] == b['experiment_id'] ==
                left.get('experiment_id') == right.get('experiment_id'))


def bind_legacy_outcome(outcome: Mapping[str, Any], observation: Mapping[str, Any]
                        ) -> dict[str, Any]:
    """A derived view of a legacy label, after checking its immutable source/costs."""
    result = dict(outcome)
    if 'experiment' in result or 'experiment_id' in result:
        return result
    experiment = validated_experiment(observation.get('experiment'))
    try:
        risk = float(observation['simulated_entry_price']) - float(observation['initial_stop'])
        model = replay_contract(observation)['model_version']
        valid = (experiment and outcome['model_version'] == model and risk > 0
            and outcome['strategy_version'] == experiment['strategy_version']
            and outcome['entry_ms'] == int(parse_utc(observation['quote_observed_utc']).timestamp() * 1000)
            and outcome['symbol'] == observation['symbol']
            and outcome['entry_price'] == observation['simulated_entry_price']
            and outcome['initial_stop'] == observation['initial_stop']
            and math.isclose(outcome['fees_r'], (outcome['entry_price'] + outcome['exit_price']) * .0005 / risk)
            and math.isclose(outcome['exit_slippage_r'], outcome['exit_price'] * .0015 / risk))
    except (KeyError, TypeError, ValueError, ZeroDivisionError):
        valid = False
    if valid:
        result.update(experiment=experiment, experiment_id=experiment['experiment_id'],
                      experiment_provenance='derived_immutable_source_join_and_verified_' + model.replace('-', '_') + '_costs')
    return result
