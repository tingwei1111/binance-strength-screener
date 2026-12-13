"""Versioned forward replay and out-of-time calibration.

All trades are research simulations. Quotes are recorded observations; prices
are never substituted with idealised next-bar opens. OHLC uncertainty is kept
explicit rather than pretending to know the ordering inside a candle.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
from statistics import mean, stdev
from typing import Any, Iterable, Mapping

from derivatives_enrichment import fetch_funding_history
from pipeline_utils import atomic_write_json, canonical_sha256, exclusive_lock, parse_utc, STRATEGY_VERSION
from research_store import fetch_futures_klines
from research_experiment import (attach_experiment, bind_legacy_outcome, current_experiment,
    select_experiment, same_experiment, validated_experiment, replay_contract,
    CURRENT_REPLAY_MODEL, make_experiment)
from strategy_policy import ONE_R_STRATEGY_VERSIONS, row_strategy_version
from research_accounting import BAR_MS, DAY_MS as HORIZON_MS, FEE_RATE, EXIT_SLIPPAGE

MODEL_VERSION = CURRENT_REPLAY_MODEL
VARIANTS = {'baseline': 0, 'quality_70': 70, 'quality_80': 80}
MAX_FETCH_ITEMS = 50


def timestamp(value: str) -> int:
    return int(parse_utc(value).timestamp() * 1000)


def _recorded_version(row: Mapping[str, Any]) -> str | None:
    """Use captured evidence even when the scanner has since changed versions."""
    for source in (row.get('lifecycle'), row, row.get('experiment')):
        if isinstance(source, Mapping) and source.get('strategy_version'):
            return source['strategy_version']
    return None


def uses_ranked_replay(row: Mapping[str, Any]) -> bool:
    parts = str(_recorded_version(row)).split('.')
    return len(parts) == 3 and all(p.isdecimal() for p in parts) and tuple(map(int, parts)) >= (2, 13, 0)


def frozen_strength_rank(row: Mapping[str, Any]) -> int | None:
    """Only an observed positive integer can win a ranked slot."""
    rank = row.get('strength_rank')
    if isinstance(rank, str) and rank.isdecimal():
        try:
            rank = int(rank)
        except ValueError:
            return None
    elif isinstance(rank, float) and rank.is_integer():
        rank = int(rank)
    return rank if type(rank) is int and rank > 0 else None


def portfolio_order_key(row: Mapping[str, Any], at_ms: int, legacy_id: str) -> tuple:
    """Apply the same time/rank/symbol/ID tie-break in both simulated ledgers."""
    if not uses_ranked_replay(row):
        return at_ms, math.inf, '', str(legacy_id)
    return (at_ms, frozen_strength_rank(row) or math.inf, str(row['symbol']),
            str(row.get('candidate_id') or legacy_id))


def init_db(db: sqlite3.Connection) -> None:
    db.executescript('''
      CREATE TABLE IF NOT EXISTS replay_outcomes(
        id TEXT PRIMARY KEY, model_version TEXT NOT NULL, signal_id TEXT NOT NULL,
        entry_ms INTEGER NOT NULL, exit_ms INTEGER NOT NULL, payload TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS research_inputs(
        id TEXT PRIMARY KEY, symbol TEXT NOT NULL, payload TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS research_work_queue(
        id TEXT PRIMARY KEY, last_attempt INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS promotion_events(
        id TEXT PRIMARY KEY, at TEXT NOT NULL, payload TEXT NOT NULL);
    ''')
    for table in ('replay_outcomes', 'research_inputs', 'promotion_events'):
        db.executescript(f'''
          CREATE TRIGGER IF NOT EXISTS {table}_no_update BEFORE UPDATE ON {table}
            BEGIN SELECT RAISE(ABORT, 'immutable research'); END;
          CREATE TRIGGER IF NOT EXISTS {table}_no_delete BEFORE DELETE ON {table}
            BEGIN SELECT RAISE(ABORT, 'immutable research'); END;
        ''')


def validate_path(bars: list[dict[str, Any]], start_ms: int, end_ms: int) -> list[dict[str, Any]]:
    """Require complete contiguous closed bars; gaps are not zero returns."""
    first, last = start_ms // BAR_MS * BAR_MS, (end_ms - 1) // BAR_MS * BAR_MS
    indexed = {int(row['open_time']): row for row in bars}
    if any(t not in indexed for t in range(first, last + 1, BAR_MS)):
        raise ValueError('INCOMPLETE_PRICE_PATH')
    selected = [indexed[t] for t in range(first, last + 1, BAR_MS)]
    for row in selected:
        o, h, l, c = (float(row[k]) for k in ('open', 'high', 'low', 'close'))
        if not all(math.isfinite(v) and v > 0 for v in (o, h, l, c)) or not l <= min(o, c) <= max(o, c) <= h:
            raise ValueError('INVALID_OHLC')
    return selected


def excursions(bars: list[dict[str, Any]], entry_ms: int, exit_ms: int,
               entry: float, exit_price: float, risk: float, *,
               intrabar_exit: bool = False) -> dict[str, Any]:
    """Exact full-bar extrema plus bounds for partial entry/exit candles.

    Extrema in partial candles may precede entry/follow exit; use an interval.
    This is complete OHLC coverage, not tick-exact MFE/MAE.
    """
    path = validate_path(bars, entry_ms, exit_ms)
    # A STOP/TARGET is timestamped at the next boundary for accounting. Its
    # candle can extend past the fill. A timed close does own the final candle.
    held = path[:-1] if intrabar_exit else path
    inner = [b for b in held if int(b['open_time']) >= entry_ms and int(b['close_time']) < exit_ms]
    high_low = max([entry, exit_price] + [float(b['high']) for b in inner])
    high_high = max([entry, exit_price] + [float(b['high']) for b in path])
    low_high = min([entry, exit_price] + [float(b['low']) for b in inner])
    low_low = min([entry, exit_price] + [float(b['low']) for b in path])
    return {'mfe_r_lower': (high_low-entry)/risk, 'mfe_r_upper': (high_high-entry)/risk,
            'mae_r_lower': (entry-low_high)/risk, 'mae_r_upper': (entry-low_low)/risk,
            'price_path_complete': True, 'resolution': '5m',
            'excursions_exact': high_low == high_high and low_high == low_low}


def funding_cost(events: Iterable[Mapping[str, Any]], start_ms: int, end_ms: int,
                 quantity: float) -> float:
    """Frozen replay-cost-v1 contract. New fixed exits use research_accounting instead."""
    total = 0.0
    for event in events:
        if start_ms < int(event['fundingTime']) <= end_ms:
            mark, rate = float(event.get('markPrice') or 0), float(event['fundingRate'])
            if not math.isfinite(mark) or mark <= 0 or not math.isfinite(rate):
                raise ValueError('FUNDING_MARK_MISSING')
            total += quantity * mark * rate
    return total


def replay(row: Mapping[str, Any], bars: list[dict[str, Any]], funding: list[dict[str, Any]],
           now_ms: int) -> dict[str, Any]:
    """Versioned 1R/legacy 2R trade, original stop and unchanged 24h time exit."""
    contract = replay_contract(row)
    entry_ms = timestamp(str(row['quote_observed_utc']))
    # The time exit is the first closed 5m boundary at or after the 24h horizon.
    end_ms = math.ceil((entry_ms + HORIZON_MS) / BAR_MS) * BAR_MS
    if now_ms < end_ms:
        raise ValueError('HORIZON_PENDING')
    path = validate_path(bars, entry_ms, end_ms)
    entry, stop = float(row['simulated_entry_price']), float(row['initial_stop'])
    risk = entry-stop
    if risk <= 0:
        raise ValueError('INVALID_INITIAL_RISK')
    target = entry + contract['target_r']*risk
    exit_price, exit_ms, reason, ambiguous = float(path[-1]['close']), end_ms, 'TIME_24H', False
    for bar in path:
        hit_stop, hit_target = float(bar['low']) <= stop, float(bar['high']) >= target
        if hit_stop or hit_target:
            # Stops take precedence when both are touched. Any hit in the
            # partial entry candle cannot be proven to have followed entry.
            ambiguous = (hit_stop and hit_target) or int(bar['open_time']) < entry_ms
            reason = 'STOP' if hit_stop else f'TARGET_{contract["target_r"]:g}R'
            exit_price = min(stop, float(bar['open'])) if hit_stop else target
            exit_ms = int(bar['close_time']) + 1
            break
    quantity = 1 / risk  # one USDT of initial price risk; strategies scale later
    gross_r = (exit_price-entry) / risk
    fees_r = (entry+exit_price)*FEE_RATE / risk
    slip_r = exit_price*EXIT_SLIPPAGE / risk
    funding_r = funding_cost(funding, entry_ms, exit_ms, quantity)
    state = row.get('lifecycle') or {}
    result = {'signal_id': state.get('signal_id', row['candidate_id']), 'symbol': row['symbol'],
              'strategy_version': state.get('strategy_version') or row.get('strategy_version', 'unknown'),
              'source': row.get('signal_origin', 'strength'), 'regime': row.get('market_regime_state'),
              'signal_bar': row.get('signal_bar_close_utc'), 'entry_ms': entry_ms, 'exit_ms': exit_ms,
              'score': row.get('entry_quality_score'), 'score_version': row.get('entry_quality_version'),
              'entry_price': entry, 'exit_price': exit_price, 'initial_stop': stop,
              'gross_r': gross_r, 'fees_r': fees_r, 'exit_slippage_r': slip_r, 'funding_r': funding_r,
              'net_r': gross_r-fees_r-slip_r-funding_r, 'exit_reason': reason,
              'execution_ambiguous': ambiguous, **contract, 'target_price': target,
              'setup_category': row.get('setup_category') or row.get('trade_setup') or 'unknown',
              'population': 'captured executable observations; hypothetical exit policy'}
    ranked_replay = uses_ranked_replay(row)
    if ranked_replay:
        result.update(strength_rank=frozen_strength_rank(row), candidate_id=row['candidate_id'],
                      strategy_version=_recorded_version(row))
    result.update(excursions(bars, entry_ms, exit_ms, entry, exit_price, risk,
                             intrabar_exit=ranked_replay and reason != 'TIME_24H'))
    source = attach_experiment(row, 'timing' if row.get('signal_origin') == 'waiting_comparison' else 'quality')
    if source.get('experiment_id'):
        result.update(experiment=source['experiment'], experiment_id=source['experiment_id'],
                      experiment_provenance='captured_observation_and_replay_contract')
    return result


def independently_select(outcomes: list[dict[str, Any]], minimum_score: float) -> list[dict[str, Any]]:
    """Chronological replay, one trade per signal, max 3 slots, no symbol overlap.

    No realised outcome is consulted to select an entry. Every variant owns
    an independent cash budget and portfolio, not a copy of baseline fills.
    """
    accepted, active, seen = [], [], set()
    for row in sorted(outcomes, key=lambda r: portfolio_order_key(r, r['entry_ms'], r['signal_id'])):
        if float(row.get('score') or 0) < minimum_score or row['signal_id'] in seen:
            continue
        active = [a for a in active if a['exit_ms'] > row['entry_ms']]
        if len(active) >= 3 or any(a['symbol'] == row['symbol'] for a in active):
            continue
        # Fixed 50-USDT risk, 10k starting cash; realised PnL only from trades
        # already closed. Reserve at most one-third of cash for each notional.
        cash = 10000 + sum(a['net_r'] * a['risk_usdt'] for a in accepted if a['exit_ms'] <= row['entry_ms'])
        available = cash - sum(a['notional_usdt'] for a in active)
        unit_notional = row['entry_price'] / (row['entry_price'] - row['initial_stop'])
        risk_usdt = min(50., max(0, available) / unit_notional, max(0, cash)/3/unit_notional)
        if risk_usdt <= 0:
            continue
        trade = dict(row, risk_usdt=risk_usdt, notional_usdt=risk_usdt*unit_notional)
        accepted.append(trade)
        active.append(trade)
        seen.add(row['signal_id'])
    return accepted


def statistics(rows: list[dict[str, Any]]) -> dict[str, Any]:
    from research_evidence import wilson_interval
    ambiguous = sum(bool(row.get('execution_ambiguous')) for row in rows)
    # Replay capacity is computed before excluding uncertain labels. Never
    # use a future OHLC ambiguity flag to free a portfolio slot retroactively.
    rows = [row for row in rows if not row.get('execution_ambiguous')]
    values = [float(row['net_r']) for row in rows]
    n = len(values)
    wins = sum(v > 0 for v in values)
    # Aggregate by signal bar to account for same-bar correlated signals.
    groups: dict[str, list[float]] = defaultdict(list)
    for row in rows:
        groups[str(row['signal_bar'])].append(float(row['net_r']))
    clusters = [mean(v) for v in groups.values()]
    lower = mean(clusters) - 1.96*stdev(clusters)/math.sqrt(len(clusters)) if len(clusters)>1 else None
    pnl = sum(row['net_r']*row.get('risk_usdt', 1) for row in rows)
    equity, peak, drawdown = 10000., 10000., 0.
    daily = {}
    for row in sorted(rows, key=lambda r:r['exit_ms']):
        equity += row['net_r'] * row.get('risk_usdt', 1)
        peak = max(peak, equity)
        drawdown = max(drawdown, peak-equity)
        day = datetime.fromtimestamp(row['exit_ms']/1000, timezone.utc).date().isoformat()
        daily[day] = equity
    return {'n': n, 'ambiguous_labels_excluded': ambiguous, 'independent_signal_bars': len(clusters),
            'win_rate': wins/n if n else None, 'expected_net_r': mean(values) if n else None,
            'win_rate_wilson_95':wilson_interval(wins,n),
            'win_rate_interval_scope':'descriptive binomial interval; correlated signals require separate cluster gates',
            'cluster_mean_net_r_lower_95': lower, 'net_pnl_usdt': pnl,
            'closed_equity_max_drawdown_usdt': drawdown,
            'daily_closed_equity': [{'date_utc': day, 'equity_usdt': value} for day, value in daily.items()],
            'equity_scope': 'realized closes only; not intraday mark-to-market NAV',
            'entry_days': len({datetime.fromtimestamp(row['entry_ms']/1000, timezone.utc).date() for row in rows}),
            'setup_counts': dict(Counter(row.get('setup_category', 'unknown') for row in rows)),
            'span_days': (max(r['entry_ms'] for r in rows)-min(r['entry_ms'] for r in rows))/86400000 if rows else 0}


def calibrate(outcomes: list[dict[str, Any]], experiment: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Chronological development/validation/holdout with a 24h purge on boundaries."""
    experiment = validated_experiment(experiment)
    selected, isolation = select_experiment(outcomes, experiment, 'quality')
    clean = [r for r in selected if r.get('score_version') == 'diagnostic-v1'
             and r.get('strategy_version') == STRATEGY_VERSION]
    identity = {'experiment':experiment,'experiment_id':experiment['experiment_id'] if experiment else None,
                'experiment_isolation':isolation}
    times = sorted(set(r['entry_ms'] for r in clean))
    if len(times) < 3:
        return {'status':'collecting', 'promotion_allowed':False, 'reason':'INSUFFICIENT_OBSERVATIONS',
                'calibration':[], 'variants':{}, 'model_version':MODEL_VERSION,
                'current_version_sample_summary':statistics(independently_select(clean,0)), **identity}
    # Fixed chronological windows prevent repeatedly moving the test boundary
    # until a favourable result appears. First 30d develop, next 30d validate,
    # following 30d holdout; only completed trades inside each window qualify.
    split1, split2 = times[0]+30*86400000, times[0]+60*86400000
    holdout_end = times[0]+90*86400000
    splits = {'development':[r for r in clean if r['entry_ms'] < split1],
              'validation':[r for r in clean if split1 <= r['entry_ms'] < split2],
              'holdout':[r for r in clean if split2 <= r['entry_ms'] < holdout_end]}
    ends={'development':split1,'validation':split2,'holdout':holdout_end}
    variants = {name:{part:statistics([trade for trade in independently_select(rows, threshold)
                                      if trade['exit_ms'] <= ends[part]])
                      for part,rows in splits.items()} for name,threshold in VARIANTS.items()}
    # Select on validation only. Holdout is not used to choose a winner.
    chosen = max(('quality_70','quality_80'), key=lambda n:variants[n]['validation']['expected_net_r']
                 if variants[n]['validation']['expected_net_r'] is not None else -math.inf)
    eligible = True
    failures = []
    if max((r['exit_ms'] for r in clean),default=0)<holdout_end:
        eligible=False
        failures.append('HOLDOUT_WINDOW_NOT_COMPLETE')
    for part in ('validation','holdout'):
        a,b=variants[chosen][part],variants['baseline'][part]
        valid = (a['n'] >= 100 and b['n'] >= 100 and a['independent_signal_bars'] >= 30
                 and a['ambiguous_labels_excluded']==0 and b['ambiguous_labels_excluded']==0
                 and a['span_days'] >= 25 and (a['cluster_mean_net_r_lower_95'] or -math.inf)>0
                 and a['expected_net_r'] >= b['expected_net_r'] + .10
                 and a['net_pnl_usdt'] > b['net_pnl_usdt']
                 and a['closed_equity_max_drawdown_usdt'] <= b['closed_equity_max_drawdown_usdt'])
        if not valid:
            eligible=False
            failures.append(part.upper()+'_GATE_NOT_MET')
    bins=[]
    holdout=[r for r in independently_select(splits['holdout'],0) if r['exit_ms']<=holdout_end]
    for low in (0,50,60,70,80,90):
        high = 50 if low==0 else low+10
        selected=[r for r in holdout if low <= float(r['score']) < high or high==100 and float(r['score'])==100]
        stats=statistics(selected)
        bins.append(dict(score_low=low,score_high=high,**stats,
                         trades_remaining=max(0,100-stats['n']),
                         independent_bars_remaining=max(0,30-stats['independent_signal_bars']),
                         calibrated=stats['n']>=100 and stats['independent_signal_bars']>=30
                         and stats['span_days']>=25 and stats['ambiguous_labels_excluded']==0))
    return {'status':'validated' if eligible else 'collecting', 'promotion_allowed':eligible,
            'chosen_variant':chosen, 'minimum_score':VARIANTS[chosen], 'failures':failures,
            'validation_start_ms':split1, 'holdout_start_ms':split2, 'variants':variants,
            'calibration':bins, 'model_version':MODEL_VERSION,
            'holdout_end_ms':holdout_end,
            'method':'fixed 30d development / 30d validation / 30d holdout, purged by exit time; candidate chosen on validation',
            'population':'historically observed simulated entries, not exchange-account fills', **identity}


def promote(db: sqlite3.Connection, report: Mapping[str, Any], output: Path, now: datetime) -> dict[str, Any]:
    """Only allowlisted score gates may be promoted to the simulation engine."""
    current = json.loads(output.read_text()) if output.exists() else {}
    experiment = validated_experiment(report.get('experiment'))
    if not experiment or report.get('experiment_id') != experiment['experiment_id']:
        return {'status':'baseline','minimum_score':0,'strategy_version':STRATEGY_VERSION,
                'scope':'simulation_entry_quality_only','reason':'EXPERIMENT_IDENTITY_UNVERIFIED'}
    if current and not same_experiment(current, report):
        current = {}  # Previous experiments cannot supply this experiment's gate.
    if not report.get('promotion_allowed'):
        if not current:
            current={'status':'baseline', 'minimum_score':0, 'strategy_version':STRATEGY_VERSION,
                     'scope':'simulation_entry_quality_only','experiment':experiment,
                     'experiment_id':experiment['experiment_id']}
            atomic_write_json(output,current)
        return current
    threshold = int(report['minimum_score'])
    if threshold not in (70,80):
        raise ValueError('promotion outside score-gate allowlist')
    # Frozen holdout after promotion: later runs cannot repeatedly tune on it.
    if current.get('status') in {'active','rolled_back'} and same_experiment(current, report):
        return current
    event = {'status':'active','strategy_version':STRATEGY_VERSION,'model_version':MODEL_VERSION,
             'minimum_score':threshold,'variant':report['chosen_variant'],'activated_at':now.isoformat(),
             'holdout_end_ms':report['data_end_ms'],'evaluation_digest':canonical_sha256(report),
             'scope':'simulation_entry_quality_only','previous':current,
             'experiment':experiment,'experiment_id':experiment['experiment_id']}
    event['id']=canonical_sha256(event)
    with db:
        db.execute('INSERT OR IGNORE INTO promotion_events VALUES(?,?,?)',(event['id'],now.isoformat(),json.dumps(event)))
    atomic_write_json(output,event)
    return event


def rollback(db:sqlite3.Connection, policy:dict[str,Any], outcomes:list[dict[str,Any]], output:Path,
             now:datetime) -> dict[str,Any]:
    if policy.get('status') != 'active':
        return policy
    activated=timestamp(policy['activated_at'])
    trades=independently_select([r for r in outcomes if r['entry_ms']>activated and
                                same_experiment(r,policy)],policy['minimum_score'])
    # Ambiguity is known only after execution. Never use it to free a portfolio
    # slot retrospectively; uncertain labels also cannot justify an auto rollback.
    if any(r['execution_ambiguous'] for r in trades):
        return policy
    if len(trades)<30:
        return policy
    values=[r['net_r'] for r in trades]
    upper=mean(values)+1.96*stdev(values)/math.sqrt(len(values))
    if upper>=0:
        return policy
    event=dict(policy,status='rolled_back',minimum_score=0,rollback_at=now.isoformat(),
               rollback_reason='POST_PROMOTION_30_TRADES_UPPER_CI_NEGATIVE')
    event['id']=canonical_sha256(event)
    with db:
        db.execute('INSERT OR IGNORE INTO promotion_events VALUES(?,?,?)',(event['id'],now.isoformat(),json.dumps(event)))
    atomic_write_json(output,event)
    return event


def first_ready_quotes(rows, cutoff):
    """Use one selection rule for read-only reports and cross-version settlement."""
    counts = Counter()
    first = {}
    for row in rows:
        if row.get('status') != 'READY' or row.get('observation_phase') == 'allocation':
            continue
        counts['ready_snapshots'] += 1
        try:
            version = row_strategy_version(row)
        except (ValueError, AttributeError):
            counts['quarantined'] += 1
            continue
        if not isinstance(version, str) or version not in ONE_R_STRATEGY_VERSIONS:
            counts['other_policy'] += 1
            continue
        if not all(row.get(field) is True for field in (
            'execution_ready', 'execution_quote_valid', 'entry_15m_confirmed', 'entry_policy_allowed'
        )) or row.get('experiment_quarantine'):
            counts['quarantined'] += 1
            continue
        row = attach_experiment(row)
        if (row.get('experiment_quarantine') or row['experiment']['timing_version'] != 'timing-v3'
                or not row['experiment']['execution_model'].startswith('perpetual-quantity-depth-v2+')):
            counts['quarantined'] += 1
            continue
        try:
            start = timestamp(row['quote_observed_utc'])
        except (KeyError, ValueError, AttributeError, TypeError, OverflowError):
            counts['quarantined'] += 1
            continue
        if start > cutoff:
            counts['after_cutoff'] += 1
            continue
        signal = (row.get('lifecycle') or {}).get('signal_id') or row['candidate_id']
        key = row['experiment_id'], signal
        if key not in first or start < first[key][0]:
            first[key] = (start, row)
    counts['unique_signals'] = len(first)
    return first, counts


def _prior_ready_jobs(db, observations, now_ms):
    """Finish first V2.12 quotes under their original contract, never recalibrate them."""
    first, _ = first_ready_quotes((row for row in observations
                                  if _recorded_version(row) == '2.12.0'), now_ms)
    jobs = {}
    pending = 0
    for start, row in first.values():
        model = replay_contract(row)['model_version']
        expected = make_experiment(family='quality', strategy_version='2.12.0',
            config_hash=row['experiment']['config_hash'], timing_version='timing-v3',
            execution_model='perpetual-quantity-depth-v2+' + model)
        if row['experiment'] != expected or FEE_RATE != .0005 or EXIT_SLIPPAGE != .0015:
            continue
        identity = canonical_sha256([model, row['experiment_id'], row['candidate_id'], start])
        legacy = canonical_sha256([model, row['candidate_id'], start])
        if db.execute('SELECT 1 FROM replay_outcomes WHERE id IN (?,?)', (identity, legacy)).fetchone():
            continue
        end = math.ceil((start + HORIZON_MS) / BAR_MS) * BAR_MS
        if end > now_ms:
            pending += 1
        else:
            jobs[identity] = dict(kind='archive', start=start, end=end, row=row)
    return jobs, pending


def eligible_observations(db: sqlite3.Connection) -> list[dict[str, Any]]:
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='entry_observations'").fetchone():
        return []
    result=[]
    for (text,) in db.execute('SELECT payload FROM entry_observations ORDER BY at, rowid'):
        row=json.loads(text)
        # v2.6 records this before promotion and portfolio gating, preserving
        # counterfactual candidates even after a score gate is promoted.
        if row.get('research_execution_eligible') is True or (
            row.get('status') in {'READY','ENTERED'} and row.get('entry_15m_confirmed') is True
            and row.get('entry_policy_allowed') is True):
            if row.get('quote_observed_utc') and row.get('entry_quality_score') is not None:
                result.append(row)
    return result


def run(directory: Path, *, fetch_market: bool = True,
        now: datetime | None = None) -> dict[str, Any]:
    directory.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(directory / 'strategy_research.sqlite3', timeout=30)) as db:
        init_db(db)
        with closing(sqlite3.connect(directory / 'signal_lifecycle.sqlite3', timeout=30)) as source:
            rows = eligible_observations(source)
        return run_research(db, directory, rows, fetch_market=fetch_market,
                            now=now or datetime.now(timezone.utc))


def run_research(db: sqlite3.Connection, directory: Path, rows: list[dict[str, Any]],
                 *, fetch_market: bool, now: datetime) -> dict[str, Any]:
    now_ms = int(now.timestamp() * 1000)
    failures = Counter()
    attempted = 0
    completed = 0
    cache = {}
    experiment = current_experiment(directory, 'quality')
    all_rows = rows
    rows, isolation = select_experiment(rows, experiment, 'quality')
    source_by_legacy_id = {}
    for row in rows:
        if row.get('observation_phase') != 'allocation':
            source_by_legacy_id.setdefault(canonical_sha256([replay_contract(row)['model_version'], row['candidate_id'],
                timestamp(row['quote_observed_utc'])]), row)
    stored = []
    completed_ids = set()
    for key, payload in db.execute('SELECT id,payload FROM replay_outcomes WHERE model_version=?',(MODEL_VERSION,)):
        result = json.loads(payload)
        if result.get('model_version') != MODEL_VERSION:
            continue
        if key in source_by_legacy_id:
            result = bind_legacy_outcome(result, source_by_legacy_id[key])
        if experiment and same_experiment(result, {'experiment':experiment,'experiment_id':experiment['experiment_id']}):
            stored.append(result)
            completed_ids.add((result['signal_id'],result['entry_ms']))

    def market(symbol: str, start: int, end: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        key = (symbol, start, end)
        if key not in cache:
            bars=fetch_futures_klines(symbol,start_ms=start,end_ms=end,server_ms=now_ms)
            funding=fetch_funding_history(symbol,start_ms=start,end_ms=end)
            if len(funding)>=1000:
                raise ValueError('FUNDING_HISTORY_TRUNCATED')
            funding=[{'fundingTime':timestamp(item['funding_time_utc']),
                      'fundingRate':item['funding_rate'],'markPrice':item['mark_price'],
                      'rateType':item.get('rate_type', 'REGULAR')} for item in funding]
            payload={'bars':bars,'funding':funding,'fetched_at':now.isoformat()}
            digest=canonical_sha256(payload)
            with db:
                db.execute('INSERT OR IGNORE INTO research_inputs VALUES(?,?,?)',(digest,symbol,json.dumps(payload)))
            cache[key]=(bars,funding,digest)
        bars,funding,_=cache[key]
        return bars,funding
    # Only missing current fingerprints enter the bounded market work queue.
    jobs = {}
    for row in rows:
        if row.get('observation_phase') == 'allocation':
            continue  # Calibration can use the receipt; replay uses the pre-allocation observation.
        start = timestamp(row['quote_observed_utc'])
        end = math.ceil((start + HORIZON_MS) / BAR_MS) * BAR_MS
        identity = canonical_sha256([replay_contract(row)['model_version'], row['experiment_id'], row['candidate_id'], start])
        if ((row.get('lifecycle') or {}).get('signal_id',row['candidate_id']),start) in completed_ids:
            continue
        if db.execute('SELECT 1 FROM replay_outcomes WHERE id=?', (identity,)).fetchone():
            continue
        if end > now_ms:
            failures['HORIZON_PENDING'] += 1
            continue
        # Preserve the first observation for each existing replay identity.
        jobs.setdefault(identity, {'kind': 'replay', 'start': start, 'end': end, 'row': row})
    archive_jobs, archive_pending = _prior_ready_jobs(db, all_rows, now_ms)
    archive_failures = Counter()
    archive_completed = 0
    current_jobs = len(jobs)
    jobs.update(archive_jobs)
    previous_attempts = dict(db.execute('SELECT id, last_attempt FROM research_work_queue'))
    sequence = max(previous_attempts.values(), default=0)
    ordered = sorted(jobs, key=lambda key: (key in archive_jobs, previous_attempts.get(key, 0),
                                            jobs[key]['start'], jobs[key]['kind'], key))
    for identity in ordered:
        job = jobs[identity]
        errors = archive_failures if identity in archive_jobs else failures
        if not fetch_market or attempted >= MAX_FETCH_ITEMS:
            errors['FETCH_DEFERRED'] += 1
            continue
        attempted += 1
        sequence += 1
        # Persist before I/O so a failing or interrupted item yields to other
        # work next round.
        with db:
            db.execute('INSERT INTO research_work_queue VALUES(?,?) '
                       'ON CONFLICT(id) DO UPDATE SET last_attempt=excluded.last_attempt',
                       (identity, sequence))
        row = job['row']
        try:
            bars, funding = market(row['symbol'], job['start'], job['end'])
            result = replay(row, bars, funding, now_ms)
            result['input_digest'] = cache[(row['symbol'], job['start'], job['end'])][2]
            with db:
                db.execute('INSERT OR IGNORE INTO replay_outcomes VALUES(?,?,?,?,?,?)',
                           (identity, result['model_version'], result['signal_id'], job['start'],
                            result['exit_ms'], json.dumps(result)))
                db.execute('DELETE FROM research_work_queue WHERE id=?', (identity,))
            if identity in archive_jobs:
                archive_completed += 1
            else:
                completed += 1
                stored.append(result)
        except Exception as exc:
            errors[type(exc).__name__ + ':' + str(exc)[:160]] += 1
    outcomes=stored
    report=calibrate(outcomes, experiment)
    report['exit_contract'] = replay_contract({'strategy_version': STRATEGY_VERSION})
    report['observation_isolation']=isolation
    report['all_history_observations']=len(all_rows)
    if any(key != 'HORIZON_PENDING' for key in failures):
        report['promotion_allowed']=False
        report['status']='incomplete_data'
    report.update(generated_at=now.isoformat(),data_end_ms=max((r['exit_ms'] for r in outcomes),default=0),
                  strategy_version=STRATEGY_VERSION,failures_or_pending=dict(failures),observations=len(rows),
                  completed_outcomes=len(outcomes), market_items_attempted=attempted,
                  market_items_limit=MAX_FETCH_ITEMS, pending_work_items=current_jobs - completed,
                  prior_ready_settlement=dict(version='2.12.0', pending_24h=archive_pending,
                      due=len(archive_jobs), completed=archive_completed, errors=dict(archive_failures)))
    for variant,threshold in VARIANTS.items():
        trades=independently_select([r for r in outcomes if r['strategy_version']==STRATEGY_VERSION],threshold)
        atomic_write_json(directory/f'shadow_{variant}.json',{'model_version':MODEL_VERSION,'threshold':threshold,
                          'experiment':experiment,'experiment_id':experiment['experiment_id'] if experiment else None,
                          'initial_cash_usdt':10000,'risk_per_trade_usdt':50,'max_positions':3,
                          'exit_contract':report['exit_contract'],
                          'summary':statistics(trades),'trades':trades})
    # A completed label is distinct from a current-version sample. Do not mix
    # legacy strategy outcomes into evidence for a freshly versioned policy.
    report['current_version_completed_outcomes']=sum(r.get('strategy_version')==STRATEGY_VERSION for r in outcomes)
    current_rows=[r for r in rows if (r.get('lifecycle') or {}).get('strategy_version')==STRATEGY_VERSION
                  and r.get('observation_phase')!='allocation']
    report['current_version_observations']=len({(r['candidate_id'],timestamp(r['quote_observed_utc'])) for r in current_rows})
    from research_evidence import evidence
    nav_path=directory/'research_nav_quality_report.json'
    try:
        nav=json.loads(nav_path.read_text()) if nav_path.exists() else {}
    except (OSError,ValueError):
        nav={}
    report['evidence']=evidence(report,nav,now)
    if not report['evidence']['promotion_ready']:
        report['promotion_allowed']=False
        if report.get('status')=='validated':
            report['status']='awaiting_nav_evidence'
    atomic_write_json(directory/'research_evidence_report.json',dict(report['evidence'],generated_at=now.isoformat(),strategy_version=STRATEGY_VERSION))
    report['active_policy']=promote(db,report,directory/'active_entry_policy.json',now)
    report['active_policy']=rollback(db,report['active_policy'],outcomes,directory/'active_entry_policy.json',now)
    atomic_write_json(directory/'entry_quality_calibration.json',{
        'population':'hypothetical research replay outcomes; not account fills or positions',
        'matching_rule':f'versioned signal observation with fixed {report["exit_contract"]["target_r"]:g}R target and 24h replay',
        'exit_contract':report['exit_contract'],
        'generated_at':now.isoformat(),'strategy_version':STRATEGY_VERSION,
        'experiment':experiment,'experiment_id':experiment['experiment_id'] if experiment else None,
        'bins':report.get('calibration',[]),'shadow_holdout_bins':report.get('calibration',[])})
    atomic_write_json(directory/'strategy_research_report.json',report)
    return report


def main() -> int:
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory',type=Path,default=Path('data'))
    parser.add_argument('--offline',action='store_true')
    args=parser.parse_args()
    with exclusive_lock(args.directory/'.strategy_research.lock'):
        report=run(args.directory,fetch_market=not args.offline)
    summary={k:report.get(k) for k in ('status','observations','completed_outcomes','promotion_allowed','failures_or_pending')}
    # Independent research-only settlement must not affect baseline promotion,
    # signal publication, or the exit status of a successful baseline run.
    try:
        from entry_timing_shadow_settlement import settle_shadow_entries
        summary['timing_shadow_settlement']=settle_shadow_entries(
            args.directory,fetch_market=not args.offline,max_requests=8)
    except Exception as exc:
        summary['timing_shadow_settlement']={'status':'unavailable','can_authorize_execution':False,
                                             'reason':'SHADOW_SETTLEMENT_FAILED','error_type':type(exc).__name__}
    print(json.dumps(summary))
    return 0


if __name__=='__main__':
    raise SystemExit(main())
