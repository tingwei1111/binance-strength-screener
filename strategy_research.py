"""Versioned forward replay, cost attribution and out-of-time calibration.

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

MODEL_VERSION = 'forward-replay-2'
BAR_MS = 300000
HORIZON_MS = 24 * 3600000
VARIANTS = {'baseline': 0, 'quality_70': 70, 'quality_80': 80}
FEE_RATE = .0005
EXIT_SLIPPAGE = .0015
MAX_FETCH_ITEMS = 50


def timestamp(value: str) -> int:
    return int(parse_utc(value).timestamp() * 1000)


def init_db(db: sqlite3.Connection) -> None:
    db.executescript('''
      CREATE TABLE IF NOT EXISTS replay_outcomes(
        id TEXT PRIMARY KEY, model_version TEXT NOT NULL, signal_id TEXT NOT NULL,
        entry_ms INTEGER NOT NULL, exit_ms INTEGER NOT NULL, payload TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS position_attributions(
        id TEXT PRIMARY KEY, position_id TEXT NOT NULL, payload TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS research_inputs(
        id TEXT PRIMARY KEY, symbol TEXT NOT NULL, payload TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS research_work_queue(
        id TEXT PRIMARY KEY, last_attempt INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS promotion_events(
        id TEXT PRIMARY KEY, at TEXT NOT NULL, payload TEXT NOT NULL);
    ''')
    for table in ('replay_outcomes', 'position_attributions', 'research_inputs', 'promotion_events'):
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
               entry: float, exit_price: float, risk: float) -> dict[str, Any]:
    """Exact full-bar extrema plus bounds for partial entry/exit candles.

    Extrema in partial candles may precede entry/follow exit; use an interval.
    This is complete OHLC coverage, not tick-exact MFE/MAE.
    """
    path = validate_path(bars, entry_ms, exit_ms)
    inner = [b for b in path if int(b['open_time']) >= entry_ms and int(b['close_time']) < exit_ms]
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
    """One fixed-risk hypothetical trade: 2R target, initial stop, 24h time exit."""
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
    target = entry + 2*risk
    exit_price, exit_ms, reason, ambiguous = float(path[-1]['close']), end_ms, 'TIME_24H', False
    for bar in path:
        hit_stop, hit_target = float(bar['low']) <= stop, float(bar['high']) >= target
        if hit_stop or hit_target:
            # Stops take precedence when both are touched. Any hit in the
            # partial entry candle cannot be proven to have followed entry.
            ambiguous = (hit_stop and hit_target) or int(bar['open_time']) < entry_ms
            reason = 'STOP' if hit_stop else 'TARGET_2R'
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
              'strategy_version': state.get('strategy_version', 'unknown'),
              'source': row.get('signal_origin', 'strength'), 'regime': row.get('market_regime_state'),
              'signal_bar': row.get('signal_bar_close_utc'), 'entry_ms': entry_ms, 'exit_ms': exit_ms,
              'score': row.get('entry_quality_score'), 'score_version': row.get('entry_quality_version'),
              'entry_price': entry, 'exit_price': exit_price, 'initial_stop': stop,
              'gross_r': gross_r, 'fees_r': fees_r, 'exit_slippage_r': slip_r, 'funding_r': funding_r,
              'net_r': gross_r-fees_r-slip_r-funding_r, 'exit_reason': reason,
              'execution_ambiguous': ambiguous, 'model_version': MODEL_VERSION,
              'setup_category': row.get('setup_category') or row.get('trade_setup') or 'unknown',
              'population': 'captured executable observations; hypothetical exit policy'}
    result.update(excursions(bars, entry_ms, exit_ms, entry, exit_price, risk))
    return result


def independently_select(outcomes: list[dict[str, Any]], minimum_score: float) -> list[dict[str, Any]]:
    """Chronological replay, one trade per signal, max 3 slots, no symbol overlap.

    No realised outcome is consulted to select an entry. Every variant owns
    an independent cash budget and portfolio, not a copy of baseline fills.
    """
    accepted, active, seen = [], [], set()
    for row in sorted(outcomes, key=lambda r: (r['entry_ms'], r['signal_id'])):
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
            'cluster_mean_net_r_lower_95': lower, 'net_pnl_usdt': pnl,
            'closed_equity_max_drawdown_usdt': drawdown,
            'daily_closed_equity': [{'date_utc': day, 'equity_usdt': value} for day, value in daily.items()],
            'equity_scope': 'realized closes only; not intraday mark-to-market NAV',
            'entry_days': len({datetime.fromtimestamp(row['entry_ms']/1000, timezone.utc).date() for row in rows}),
            'setup_counts': dict(Counter(row.get('setup_category', 'unknown') for row in rows)),
            'span_days': (max(r['entry_ms'] for r in rows)-min(r['entry_ms'] for r in rows))/86400000 if rows else 0}


def calibrate(outcomes: list[dict[str, Any]]) -> dict[str, Any]:
    """Chronological development/validation/holdout with a 24h purge on boundaries."""
    clean = [r for r in outcomes if r.get('score_version') == 'diagnostic-v1'
             and r.get('strategy_version') == STRATEGY_VERSION]
    times = sorted(set(r['entry_ms'] for r in clean))
    if len(times) < 3:
        return {'status':'collecting', 'promotion_allowed':False, 'reason':'INSUFFICIENT_OBSERVATIONS',
                'calibration':[], 'variants':{}, 'model_version':MODEL_VERSION}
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
                         calibrated=stats['n']>=100 and stats['independent_signal_bars']>=30))
    return {'status':'validated' if eligible else 'collecting', 'promotion_allowed':eligible,
            'chosen_variant':chosen, 'minimum_score':VARIANTS[chosen], 'failures':failures,
            'validation_start_ms':split1, 'holdout_start_ms':split2, 'variants':variants,
            'calibration':bins, 'model_version':MODEL_VERSION,
            'holdout_end_ms':holdout_end,
            'method':'fixed 30d development / 30d validation / 30d holdout, purged by exit time; candidate chosen on validation',
            'population':'historically observed simulated entries, not exchange-account fills'}


def promote(db: sqlite3.Connection, report: Mapping[str, Any], output: Path, now: datetime) -> dict[str, Any]:
    """Only allowlisted score gates may be promoted to the simulation engine."""
    current = json.loads(output.read_text()) if output.exists() else {}
    if not report.get('promotion_allowed'):
        if not current:
            current={'status':'baseline', 'minimum_score':0, 'strategy_version':STRATEGY_VERSION,
                     'scope':'simulation_entry_quality_only'}
            atomic_write_json(output,current)
        return current
    threshold = int(report['minimum_score'])
    if threshold not in (70,80):
        raise ValueError('promotion outside score-gate allowlist')
    # Frozen holdout after promotion: later runs cannot repeatedly tune on it.
    if current.get('status') in {'active','rolled_back'} and current.get('strategy_version') == STRATEGY_VERSION:
        return current
    event = {'status':'active','strategy_version':STRATEGY_VERSION,'model_version':MODEL_VERSION,
             'minimum_score':threshold,'variant':report['chosen_variant'],'activated_at':now.isoformat(),
             'holdout_end_ms':report['data_end_ms'],'evaluation_digest':canonical_sha256(report),
             'scope':'simulation_entry_quality_only','previous':current}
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
                                r['strategy_version']==policy['strategy_version']],policy['minimum_score'])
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


def eligible_observations(db: sqlite3.Connection) -> list[dict[str, Any]]:
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='entry_observations'").fetchone():
        return []
    result=[]
    for (text,) in db.execute('SELECT payload FROM entry_observations ORDER BY at'):
        row=json.loads(text)
        # v2.6 records this before promotion and portfolio gating, preserving
        # counterfactual candidates even after a score gate is promoted.
        if row.get('research_execution_eligible') is True or (
            row.get('status') in {'READY','ENTERED'} and row.get('entry_15m_confirmed') is True
            and row.get('entry_policy_allowed') is True):
            if row.get('quote_observed_utc') and row.get('entry_quality_score') is not None:
                result.append(row)
    return result


def attribute_position(position: Mapping[str, Any], events: list[dict[str, Any]],
                       bars: list[dict[str, Any]], funding: list[dict[str, Any]], end_ms:int) -> dict[str, Any]:
    entry=float(position['entry_price']); stop=float(position['initial_stop']); risk=entry-stop
    start=timestamp(str(position['entry_time_utc']))
    exits=sorted([e for e in events if e['event_type'] in {'REDUCE','CLOSE'}],key=lambda e:e['event_time_utc'])
    original=float(position['original_size_notional'])/entry
    gross,exit_fees,slippage=0.,0.,0.
    for event in exits:
        qty=(float(event['size_before_notional'])-float(event['size_after_notional']))/entry
        price=float(event['reference_price'])
        details = event.get('details') or json.loads(event.get('details_json') or '{}')
        gross+=qty*(price-entry); exit_fees+=qty*price*FEE_RATE
        if not details.get('exit_slippage_included'):
            slippage+=qty*price*EXIT_SLIPPAGE
    funding_usdt=0.
    for payment in funding:
        t=int(payment['fundingTime'])
        qty=original-sum((float(e['size_before_notional'])-float(e['size_after_notional']))/entry
                         for e in exits if timestamp(e['event_time_utc'])<t)
        funding_usdt+=funding_cost([payment],start,end_ms,max(0,qty))
    fees=original*entry*FEE_RATE+exit_fees
    net=gross-fees-slippage-funding_usdt
    last=float(position.get('exit_price') or position.get('last_price') or entry)
    result={'position_id':position['position_id'],'status':position['status'], 'entry_ms':start,'exit_ms':end_ms,
            'gross_realized_usdt':gross,'fees_usdt':fees,'exit_slippage_usdt':slippage,'funding_usdt':funding_usdt,
            'net_realized_usdt':net,'initial_risk_usdt':original*risk,'net_realized_r':net/(original*risk),
            'unrealized_usdt':float(position['size_notional'])/entry*(last-entry),
            'exit_reason':position.get('exit_reason'),'model_version':MODEL_VERSION,
            'population':'recorded simulation; 5bps fees; actual depth exits include impact, legacy exits add 15bps'}
    result.update(excursions(bars,start,end_ms,entry,last,risk))
    return result


def position_snapshots(database: Path) -> list[tuple[dict[str, Any], list[dict[str, Any]]]]:
    """Read all positions and their events in one consistent, short transaction."""
    if not database.exists():
        return []
    with closing(sqlite3.connect(database, timeout=30)) as source, source:
        source.row_factory = sqlite3.Row
        source.execute('BEGIN')
        if not source.execute("SELECT 1 FROM sqlite_master WHERE name='positions'").fetchone():
            return []
        positions = [dict(row) for row in source.execute(
            'SELECT * FROM positions ORDER BY entry_time_utc, position_id')]
        events: dict[str, list[dict[str, Any]]] = defaultdict(list)
        # Preserve insertion order used by the existing content fingerprints.
        for event in source.execute('SELECT * FROM position_events ORDER BY rowid'):
            events[event['position_id']].append(dict(event))
    return [(position, events[position['position_id']]) for position in positions]


def observed_calibration(attributions: list[dict[str, Any]],
                         positions: Mapping[str, Mapping[str, Any]],
                         rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Match each current position result to its actual entry observation once."""
    lookup = {}
    for row in rows:
        if ((row.get('lifecycle') or {}).get('strategy_version') == STRATEGY_VERSION
                and row.get('entry_quality_version') == 'diagnostic-v1'):
            lookup[('pending:' + str(row.get('plan_id') or row['candidate_id']),
                    timestamp(row.get('fill_at') or row['quote_observed_utc']))] = row
    matched = []
    for attribution in attributions:
        position = positions[attribution['position_id']]
        observation = lookup.get((position['entry_run_id'], timestamp(position['entry_time_utc'])))
        if (attribution['status'] == 'CLOSED' and attribution.get('model_version') == MODEL_VERSION
                and observation and observation.get('signal_bar_close_utc')):
            score = float(observation['entry_quality_score'])
            net_r = float(attribution['net_realized_r'])
            if math.isfinite(score) and 0 <= score <= 100 and math.isfinite(net_r):
                matched.append((score, net_r, observation['signal_bar_close_utc']))
    bins = []
    for low, high in ((0, 50), (50, 60), (60, 70), (70, 80), (80, 90), (90, 101)):
        bucket = [row for row in matched if low <= row[0] < high]
        values = [row[1] for row in bucket]
        grouped: dict[str, list[float]] = defaultdict(list)
        for _, net_r, signal_bar in bucket:
            grouped[signal_bar].append(net_r)
        clusters = [mean(values) for values in grouped.values()]
        ci_half = 1.96 * stdev(clusters) / math.sqrt(len(clusters)) if len(clusters) > 1 else None
        bins.append({
            'score_low': low, 'score_high': min(high, 100), 'n': len(values),
            'independent_signal_bars': len(clusters),
            'win_rate': sum(value > 0 for value in values) / len(values) if values else None,
            'expected_net_r': mean(values) if values else None,
            'cluster_mean_net_r_95': [mean(clusters) - ci_half, mean(clusters) + ci_half]
                if ci_half is not None else None,
            'calibrated': len(values) >= 100 and len(clusters) >= 30,
        })
    return bins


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

    def market(symbol: str, start: int, end: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        key = (symbol, start, end)
        if key not in cache:
            bars=fetch_futures_klines(symbol,start_ms=start,end_ms=end,server_ms=now_ms)
            funding=fetch_funding_history(symbol,start_ms=start,end_ms=end)
            if len(funding)>=1000:
                raise ValueError('FUNDING_HISTORY_TRUNCATED')
            funding=[{'fundingTime':timestamp(item['funding_time_utc']),
                      'fundingRate':item['funding_rate'],'markPrice':item['mark_price']} for item in funding]
            payload={'bars':bars,'funding':funding,'fetched_at':now.isoformat()}
            digest=canonical_sha256(payload)
            with db:
                db.execute('INSERT OR IGNORE INTO research_inputs VALUES(?,?,?)',(digest,symbol,json.dumps(payload)))
            cache[key]=(bars,funding,digest)
        bars,funding,_=cache[key]
        return bars,funding
    # Cached results are collected across the complete position history. Only
    # missing current fingerprints enter the bounded market work queue.
    jobs = {}
    attributions = []
    positions = {}
    for position, events in position_snapshots(directory / 'binance_research.sqlite3'):
        positions[position['position_id']] = position
        identity = canonical_sha256([MODEL_VERSION, position, events])
        existing = db.execute('SELECT payload FROM position_attributions WHERE id=?', (identity,)).fetchone()
        if existing:
            attributions.append(json.loads(existing[0]))
            continue
        start = timestamp(position['entry_time_utc'])
        end = timestamp(position.get('closed_time_utc') or position['updated_utc'])
        fetch_end = math.ceil(end / BAR_MS) * BAR_MS
        if end <= start or fetch_end > now_ms:
            failures['POSITION_PATH_PENDING'] += 1
            continue
        jobs[identity] = {'kind': 'position', 'start': start, 'end': fetch_end,
                          'exit': end, 'row': position, 'events': events}
    for row in rows:
        if row.get('observation_phase') == 'allocation':
            continue  # Calibration can use the receipt; replay uses the pre-allocation observation.
        start = timestamp(row['quote_observed_utc'])
        end = math.ceil((start + HORIZON_MS) / BAR_MS) * BAR_MS
        identity = canonical_sha256([MODEL_VERSION, row['candidate_id'], start])
        if db.execute('SELECT 1 FROM replay_outcomes WHERE id=?', (identity,)).fetchone():
            continue
        if end > now_ms:
            failures['HORIZON_PENDING'] += 1
            continue
        # Preserve the first observation for each existing replay identity.
        jobs.setdefault(identity, {'kind': 'replay', 'start': start, 'end': end, 'row': row})
    previous_attempts = dict(db.execute('SELECT id, last_attempt FROM research_work_queue'))
    sequence = max(previous_attempts.values(), default=0)
    ordered = sorted(jobs, key=lambda key: (previous_attempts.get(key, 0),
                                            jobs[key]['start'], jobs[key]['kind'], key))
    for identity in ordered:
        job = jobs[identity]
        is_position = job['kind'] == 'position'
        if not fetch_market or attempted >= MAX_FETCH_ITEMS:
            failures['POSITION_FETCH_DEFERRED' if is_position else 'FETCH_DEFERRED'] += 1
            continue
        attempted += 1
        sequence += 1
        # Persist before I/O so a failing or interrupted item yields to other
        # work next round. Replay and position work share this fair queue.
        with db:
            db.execute('INSERT INTO research_work_queue VALUES(?,?) '
                       'ON CONFLICT(id) DO UPDATE SET last_attempt=excluded.last_attempt',
                       (identity, sequence))
        row = job['row']
        try:
            bars, funding = market(row['symbol'], job['start'], job['end'])
            if is_position:
                result = attribute_position(row, job['events'], bars, funding, job['exit'])
            else:
                result = replay(row, bars, funding, now_ms)
            result['input_digest'] = cache[(row['symbol'], job['start'], job['end'])][2]
            with db:
                if is_position:
                    db.execute('INSERT OR IGNORE INTO position_attributions VALUES(?,?,?)',
                               (identity, row['position_id'], json.dumps(result)))
                else:
                    db.execute('INSERT OR IGNORE INTO replay_outcomes VALUES(?,?,?,?,?,?)',
                               (identity, MODEL_VERSION, result['signal_id'], job['start'],
                                result['exit_ms'], json.dumps(result)))
                db.execute('DELETE FROM research_work_queue WHERE id=?', (identity,))
            completed += 1
            if is_position:
                attributions.append(result)
        except Exception as exc:
            prefix = 'POSITION:' if is_position else ''
            failures[prefix + type(exc).__name__ + ':' + str(exc)[:160]] += 1
    attributions.sort(key=lambda row: (row['entry_ms'], row['position_id']))
    outcomes=[json.loads(r[0]) for r in db.execute('SELECT payload FROM replay_outcomes WHERE model_version=?',(MODEL_VERSION,))]
    report=calibrate(outcomes)
    if any(key!='HORIZON_PENDING' and not key.startswith('POSITION') for key in failures):
        report['promotion_allowed']=False
        report['status']='incomplete_data'
    report.update(generated_at=now.isoformat(),data_end_ms=max((r['exit_ms'] for r in outcomes),default=0),
                  strategy_version=STRATEGY_VERSION,failures_or_pending=dict(failures),observations=len(rows),
                  completed_outcomes=len(outcomes),position_attributions=attributions,
                  position_count=len(positions), market_items_attempted=attempted,
                  market_items_limit=MAX_FETCH_ITEMS, pending_work_items=len(jobs) - completed)
    for variant,threshold in VARIANTS.items():
        trades=independently_select([r for r in outcomes if r['strategy_version']==STRATEGY_VERSION],threshold)
        atomic_write_json(directory/f'shadow_{variant}.json',{'model_version':MODEL_VERSION,'threshold':threshold,
                          'initial_cash_usdt':10000,'risk_per_trade_usdt':50,'max_positions':3,
                          'summary':statistics(trades),'trades':trades})
    report['active_policy']=promote(db,report,directory/'active_entry_policy.json',now)
    report['active_policy']=rollback(db,report['active_policy'],outcomes,directory/'active_entry_policy.json',now)
    actual_bins = observed_calibration(attributions, positions, rows)
    atomic_write_json(directory/'entry_quality_calibration.json',{
        'population':'observed closed simulation positions; not real-money account fills',
        'matching_rule':'current position fingerprint and exact entry quote time; diagnostic-v1 only',
        'generated_at':now.isoformat(),'strategy_version':STRATEGY_VERSION,
        'bins':actual_bins,'shadow_holdout_bins':report.get('calibration',[])})
    atomic_write_json(directory/'strategy_research_report.json',report)
    return report


def main() -> int:
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory',type=Path,default=Path('data'))
    parser.add_argument('--offline',action='store_true')
    args=parser.parse_args()
    with exclusive_lock(args.directory/'.strategy_research.lock'):
        report=run(args.directory,fetch_market=not args.offline)
    print(json.dumps({k:report.get(k) for k in ('status','observations','completed_outcomes','promotion_allowed','failures_or_pending')}))
    return 0


if __name__=='__main__':
    raise SystemExit(main())
