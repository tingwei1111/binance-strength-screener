"""Independent, unlevered research NAV; never submits orders or owns positions.

Contract OHLC determines hypothetical exits. Mark OHLC closes value open risk.
Both are closed 5m bars, not ticks. Inputs/reports are append-only; missing data
invalidates a portfolio instead of silently treating an unknown return as zero.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
import time
from statistics import mean, stdev
from typing import Any, Mapping

from pipeline_utils import (STRATEGY_VERSION, atomic_write_json, canonical_sha256,
                            exclusive_lock, parse_utc, PipelineBusyError)
from strategy_research import (BAR_MS, HORIZON_MS, FEE_RATE, EXIT_SLIPPAGE,
                               VARIANTS, eligible_observations, validate_path, funding_cost,
                               frozen_strength_rank, portfolio_order_key, uses_ranked_replay)
from research_experiment import current_experiment, replay_contract, same_experiment
import research_nav_cache as market_cache

NAV_VERSION = 'mark-nav-1'
DAY_MS = 86400000
MIN_SHARPE_DAYS = 30
NAV_FAMILIES = ('quality', 'timing')
INPUT_REF_SCHEMA = 'nav-input-refs-delta-v1'


def entry_ms(row: Mapping[str, Any]) -> int:
    return int(parse_utc(str(row['quote_observed_utc'])).timestamp()*1000)


def identity(row: Mapping[str, Any]) -> str:
    return canonical_sha256([row['candidate_id'], entry_ms(row)])


def nav_statistics(curve: list[dict[str, Any]], *, annual_risk_free: float = 0.0) -> dict[str, Any]:
    """Calendar-day close-to-close returns, including flat days, UTC boundaries.

    Partial first/last days are excluded. 365-day annualisation is descriptive;
    autocorrelation/non-stationarity mean it is NOT proof of future performance.
    """
    if annual_risk_free <= -1 or not math.isfinite(annual_risk_free):
        raise ValueError('INVALID_RISK_FREE_RATE')
    midnight = {p['at_ms']:p['nav_usdt'] for p in curve if p['at_ms'] % DAY_MS == 0}
    daily = [{'end_ms':t, 'return':value/midnight[t-DAY_MS]-1}
             for t,value in sorted(midnight.items()) if t-DAY_MS in midnight and midnight[t-DAY_MS]>0]
    values = [p['return'] for p in daily]
    vol = stdev(values) if len(values)>1 else None
    sharpe = ((mean(values)-math.expm1(math.log1p(annual_risk_free)/365))/vol*math.sqrt(365)
              if len(values)>=MIN_SHARPE_DAYS and vol and vol>0 else None)
    peak = 10000.0
    dd, dd_pct = 0.0, 0.0
    for point in curve:
        peak = max(peak, point['nav_usdt'])
        dd = max(dd, peak-point['nav_usdt'])
        dd_pct = max(dd_pct, (peak-point['nav_usdt'])/peak)
    return {'daily_returns':daily, 'daily_returns_n':len(values), 'sharpe_annualized':sharpe,
            'sharpe_min_days':MIN_SHARPE_DAYS, 'sharpe_days_remaining':max(0, MIN_SHARPE_DAYS-len(values)),
            'sharpe_status':'available_descriptive_only' if sharpe is not None else
                            'insufficient_days' if len(values)<MIN_SHARPE_DAYS else 'zero_volatility',
            'annualization_days':365, 'annual_risk_free_rate':annual_risk_free,
            'mark_nav_max_drawdown_usdt':dd if curve else None,
            'mark_nav_max_drawdown_pct':dd_pct*100 if curve else None}


def portfolio_nav(rows: list[dict[str, Any]], inputs: Mapping[str, dict[str, Any]],
                  as_of_ms: int, *, minimum_score: float = 0,
                  anchor_ms: int | None = None) -> dict[str, Any]:
    """Replay all events chronologically, with separate cash and unrealized PnL.

    Fees are paid on entry/exit, funding at actual settlement timestamps. At a
    shared timestamp funding precedes exit, exit precedes entry (same convention
    as forward replay). Reserve full notional: no leverage/liquidation fiction.
    Future exit outcomes NEVER determine entry selection. OHLC ambiguity stays
    in NAV and is reported, not removed to improve performance retrospectively.
    """
    as_of_ms = as_of_ms//BAR_MS*BAR_MS
    rows = sorted((r for r in rows if float(r.get('entry_quality_score') or 0)>=minimum_score
                   and entry_ms(r)<as_of_ms),
                  key=lambda r: portfolio_order_key(r, entry_ms(r), r['candidate_id']))
    distinct = {}
    for row in rows:
        distinct.setdefault(identity(row),row)  # repeated watcher receipts are not extra fills/funding
    rows = list(distinct.values())
    if anchor_ms is None:
        anchor_ms = min((entry_ms(r) for r in rows),default=as_of_ms)
    anchor_ms = anchor_ms//BAR_MS*BAR_MS
    events: dict[int, list[tuple[str, str, Any]]] = defaultdict(list)
    paths: dict[str, dict[str, Any]] = {}
    missing = []
    # Validate ALL opportunities first, including capacity-rejected ones. Never
    # allow missing earlier input to free slots for selectively available data.
    for row in rows:
        key, start = identity(row), entry_ms(row)
        end = math.ceil((start+HORIZON_MS)/BAR_MS)*BAR_MS
        needed = min(as_of_ms,end)
        try:
            exit_contract = replay_contract(row)
            data = inputs[key]
            if data['through_ms'] < needed or not data.get('funding_checked'):
                raise ValueError('INCOMPLETE_INPUT_COVERAGE')
            contract = validate_path(data['bars'],start,needed)
            marks = validate_path(data['marks'],start,needed)
            if any(int(b['close_time'])+1!=int(b['open_time'])+BAR_MS for b in contract+marks):
                raise ValueError('INVALID_BAR_CLOSE_TIME')
            price, stop = float(row['simulated_entry_price']), float(row['initial_stop'])
            if not math.isfinite(price) or not math.isfinite(stop) or not price>stop>0:
                raise ValueError('INVALID_INITIAL_RISK')
            funding_cost(data['funding'],start,needed,1)  # validate settlement inputs
        except (KeyError, ValueError, TypeError) as exc:
            missing.append({'id':key,'symbol':row['symbol'],'reason':type(exc).__name__+':'+str(exc)[:100]})
            continue
        exit_at, exit_price, reason, ambiguous = None, None, None, False
        target = price+exit_contract['target_r']*(price-stop)
        for bar in contract:
            hard, take = float(bar['low'])<=stop, float(bar['high'])>=target
            if hard or take:
                exit_at = int(bar['close_time'])+1
                exit_price = min(stop,float(bar['open'])) if hard else target
                reason = 'STOP' if hard else f'TARGET_{exit_contract["target_r"]:g}R'
                ambiguous = (hard and take) or int(bar['open_time'])<start
                break
        if exit_at is None and needed==end:
            exit_at, exit_price, reason = end, float(contract[-1]['close']), 'TIME_24H'
        paths[key] = {'row':row, 'entry':price, 'stop':stop, 'exit_ms':exit_at,
                      'exit_contract':exit_contract, 'target_price':target,
                      'exit_price':exit_price, 'exit_reason':reason, 'ambiguous':ambiguous,
                      'marks':{int(b['close_time'])+1:float(b['close']) for b in marks}}
        events[start].append(('entry',key,None))
        if exit_at is not None:
            events[exit_at].append(('exit',key,exit_price))
        for funding in data['funding']:
            at = int(funding['fundingTime'])
            if start<at<=min(exit_at or needed,needed):
                events[at].append(('funding',key,float(funding['markPrice'])*float(funding['fundingRate'])))
    if missing:
        return {'status':'incomplete_data','nav_usdt':None,'input_errors':missing,
                'required_inputs':len(rows), 'available_inputs':len(rows)-len(missing),
                'sharpe_annualized':None, 'curve':[], 'promotion_eligible':False}
    cash, realized, fees, funding_paid, slip_paid = 10000.0, 0.0, 0.0, 0.0, 0.0
    active: dict[str, dict[str, Any]] = {}
    accepted, ledger, curve = [], [], []
    seen: set[str] = set()
    rejected = Counter()
    ticks = set(range(anchor_ms,as_of_ms+1,BAR_MS))
    order = {'funding':0,'exit':1,'entry':2}
    # Entry events were inserted in portfolio_order_key order. A stable sort
    # preserves it while keeping legacy funding and exit ordering unchanged.
    def event_order(event):
        kind, key, _ = event
        return order[kind], '' if kind == 'entry' else str(paths[key]['row']['candidate_id'])

    for at in sorted(ticks | set(events)):
        for kind,key,value in sorted(events.get(at,[]),key=event_order):
            p = paths[key]
            if kind=='entry':
                signal = str((p['row'].get('lifecycle') or {}).get('signal_id') or p['row']['candidate_id'])
                if signal in seen:
                    rejected['duplicate_signal']+=1
                    continue
                if len(active)>=3 or any(a['symbol']==p['row']['symbol'] for a in active.values()):
                    rejected['capacity_or_symbol_overlap']+=1
                    continue
                free = cash-sum(a['notional_usdt'] for a in active.values())
                qty = min(50/(p['entry']-p['stop']),max(0,cash)/3/p['entry'],
                          max(0,free)/(p['entry']*(1+FEE_RATE)))
                if qty<=0:
                    rejected['cash_budget']+=1
                    continue
                fee = qty*p['entry']*FEE_RATE
                cash-=fee; fees+=fee
                trade = {'id':key,'symbol':p['row']['symbol'],'entry_ms':at,'entry_price':p['entry'],
                         **p['exit_contract'], 'target_price':p['target_price'],
                         'quantity':qty,'risk_usdt':qty*(p['entry']-p['stop']),
                         'notional_usdt':qty*p['entry'],'exit_ms':None,'execution_ambiguous':p['ambiguous']}
                if uses_ranked_replay(p['row']):
                    trade.update(strength_rank=frozen_strength_rank(p['row']),
                                 candidate_id=p['row']['candidate_id'])
                active[key]=trade
                accepted.append(trade)
                seen.add(signal)
                ledger.append({'at_ms':at,'event':'HYPOTHETICAL_ENTRY','id':key,'cash_delta':-fee})
            elif key in active:
                trade = active[key]
                if kind=='funding':
                    cost = value*trade['quantity']
                    cash-=cost; funding_paid+=cost
                    ledger.append({'at_ms':at,'event':'FUNDING','id':key,'cash_delta':-cost})
                else:
                    gross = (value-p['entry'])*trade['quantity']
                    fee, slip = value*trade['quantity']*FEE_RATE, value*trade['quantity']*EXIT_SLIPPAGE
                    cash+=gross-fee-slip; realized+=gross; fees+=fee; slip_paid+=slip
                    trade.update(exit_ms=at,exit_reason=p['exit_reason'],exit_price=value)
                    del active[key]
                    ledger.append({'at_ms':at,'event':'HYPOTHETICAL_EXIT','id':key,'cash_delta':gross-fee-slip})
        if at in ticks:
            unrealized = sum(a['quantity']*((a['entry_price'] if a['entry_ms']==at else paths[k]['marks'][at])
                                            -a['entry_price']) for k,a in active.items())
            curve.append({'at_ms':at,'nav_usdt':cash+unrealized,'cash_usdt':cash,
                          'unrealized_pnl_usdt':unrealized,'open_hypotheses':len(active)})
    latest = curve[-1] if curve else {'nav_usdt':10000.0,'cash_usdt':10000.0,'unrealized_pnl_usdt':0.0}
    return {'status':'complete_through_as_of' if rows else 'no_entries', 'as_of_ms':as_of_ms,
            'initial_cash_usdt':10000, **latest, **nav_statistics(curve),
            'total_return_pct':(latest['nav_usdt']/10000-1)*100,
            'realized_gross_pnl_usdt':realized,'fees_usdt':fees,'funding_usdt':funding_paid,
            'exit_slippage_usdt':slip_paid,'observed_entries':len(rows),'accepted_hypotheses':len(accepted),
            'closed_hypotheses':sum(t['exit_ms'] is not None for t in accepted),
            'ambiguous_hypotheses':sum(t['execution_ambiguous'] for t in accepted),
            'rejected':dict(rejected),'curve':curve,'event_ledger':ledger,'hypotheses':accepted,
            'promotion_eligible':False}


def connect(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path,timeout=30)
    for table in ('inputs','reports'):
        db.execute(f'CREATE TABLE IF NOT EXISTS {table}(id TEXT PRIMARY KEY,payload TEXT NOT NULL)')
        for action in ('UPDATE','DELETE'):
            db.execute(f"CREATE TRIGGER IF NOT EXISTS immutable_{table}_{action} BEFORE {action} ON {table} BEGIN SELECT RAISE(ABORT,'immutable NAV research'); END")
    db.execute('CREATE TABLE IF NOT EXISTS work_queue(id TEXT PRIMARY KEY,last_attempt INTEGER NOT NULL)')
    db.execute('CREATE TABLE IF NOT EXISTS nav_records(id INTEGER PRIMARY KEY,digest TEXT UNIQUE NOT NULL,payload TEXT NOT NULL)')
    for action in ('UPDATE','DELETE'):
        db.execute(f"CREATE TRIGGER IF NOT EXISTS immutable_nav_records_{action} BEFORE {action} ON nav_records BEGIN SELECT RAISE(ABORT,'immutable NAV series'); END")
    market_cache.initialize(db)
    db.executescript('''
      CREATE TABLE IF NOT EXISTS nav_input_ref_sets(
        id TEXT PRIMARY KEY, scope TEXT NOT NULL, parent_id TEXT,
        ref_count INTEGER NOT NULL CHECK(ref_count >= 0));
      CREATE TABLE IF NOT EXISTS nav_input_ref_changes(
        set_id TEXT NOT NULL, observation_id TEXT NOT NULL, input_id TEXT,
        PRIMARY KEY(set_id, observation_id));
      CREATE TABLE IF NOT EXISTS nav_input_ref_heads(
        scope TEXT PRIMARY KEY, set_id TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS nav_input_ref_current(
        scope TEXT NOT NULL, observation_id TEXT NOT NULL, input_id TEXT NOT NULL,
        PRIMARY KEY(scope, observation_id));
    ''')
    for table in ('nav_input_ref_sets', 'nav_input_ref_changes'):
        for action in ('UPDATE', 'DELETE'):
            db.execute(f"CREATE TRIGGER IF NOT EXISTS immutable_{table}_{action} "
                       f"BEFORE {action} ON {table} BEGIN SELECT RAISE(ABORT,'immutable NAV input references'); END")
    return db


def _checked_input_refs(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping) or any(
            not isinstance(key, str) or not key or not isinstance(item, str) or not item
            for key, item in value.items()):
        raise ValueError('INVALID_NAV_INPUT_REFS')
    return dict(value)


def _input_ref_id(scope: str, refs: Mapping[str, str]) -> str:
    return canonical_sha256([INPUT_REF_SCHEMA, scope, refs])


def _input_ref_scope(payload: Mapping[str, Any]) -> str:
    # Clock changes share a delta chain; families and experiment series do not.
    series = {name: portfolio.get('series_id') or
              f'{NAV_VERSION}:{STRATEGY_VERSION}:{name}:{portfolio.get("experiment_id")}'
              for name, portfolio in payload['portfolios'].items()}
    return canonical_sha256([INPUT_REF_SCHEMA, payload.get('family', 'aggregate'),
                             payload.get('experiment_id'), series])


def resolve_report_input_refs(db: sqlite3.Connection, report: Mapping[str, Any]) -> dict[str, str]:
    """Read old inline references or reconstruct an immutable delta-set snapshot.

    Missing sets, cycles, cross-scope parents and incomplete changes fail closed.
    The final content hash and count validate the complete reconstructed map.
    Mutable head/current tables are only writer indexes and are never evidence.
    """
    descriptor = report.get('input_ref_set')
    if descriptor is None:
        return _checked_input_refs(report.get('input_refs', {}))
    if (not isinstance(descriptor, Mapping)
            or descriptor.get('schema') != INPUT_REF_SCHEMA
            or not isinstance(descriptor.get('set_id'), str)
            or not isinstance(descriptor.get('scope'), str)
            or type(descriptor.get('count')) is not int or descriptor['count'] < 0):
        raise ValueError('INVALID_NAV_INPUT_REF_SET')
    scope, set_id = descriptor['scope'], descriptor['set_id']
    cursor, visited, resolved = set_id, set(), {}
    first = True
    while cursor is not None:
        if cursor in visited:
            raise ValueError('CYCLIC_NAV_INPUT_REF_SET')
        visited.add(cursor)
        row = db.execute('SELECT scope,parent_id,ref_count FROM nav_input_ref_sets WHERE id=?',
                         (cursor,)).fetchone()
        if row is None or row[0] != scope or (first and row[2] != descriptor['count']):
            raise ValueError('MISSING_OR_INVALID_NAV_INPUT_REF_SET')
        for key, value in db.execute(
                'SELECT observation_id,input_id FROM nav_input_ref_changes WHERE set_id=?', (cursor,)):
            # Walk newest first. A tombstone must suppress older membership.
            resolved.setdefault(key, value)
        cursor, first = row[1], False
    refs = _checked_input_refs({key: value for key, value in resolved.items() if value is not None})
    if len(refs) != descriptor['count'] or _input_ref_id(scope, refs) != set_id:
        raise ValueError('INCOMPLETE_NAV_INPUT_REF_SET')
    if 'input_refs' in report and _checked_input_refs(report['input_refs']) != refs:
        raise ValueError('CONFLICTING_NAV_INPUT_REFS')
    return refs


def read_report(db: sqlite3.Connection, report_id: str) -> dict[str, Any]:
    """Load a historical report manifest with a backward-compatible input_refs map.

    Curve/event reconstruction continues to use its existing record_watermark;
    this reader materializes only the report's input-reference manifest.
    """
    row = db.execute('SELECT payload FROM reports WHERE id=?', (report_id,)).fetchone()
    if row is None:
        raise KeyError(report_id)
    report = json.loads(row[0])
    if 'input_refs' in report or 'input_ref_set' in report:
        report['input_refs'] = resolve_report_input_refs(db, report)
    return report


def _persist_input_refs(db: sqlite3.Connection, payload: Mapping[str, Any]) -> dict[str, Any]:
    """Append only changed memberships, under persist_report's write transaction."""
    refs = _checked_input_refs(payload['input_refs'])
    scope = _input_ref_scope(payload)
    set_id = _input_ref_id(scope, refs)
    head = db.execute('SELECT set_id FROM nav_input_ref_heads WHERE scope=?', (scope,)).fetchone()
    parent = head[0] if head else None
    previous = dict(db.execute(
        'SELECT observation_id,input_id FROM nav_input_ref_current WHERE scope=?', (scope,)))
    if parent:
        row = db.execute('SELECT scope,ref_count FROM nav_input_ref_sets WHERE id=?', (parent,)).fetchone()
        if row is None or row[0] != scope:
            raise ValueError('MISSING_OR_INVALID_NAV_INPUT_REF_HEAD')
        if len(previous) != row[1] or _input_ref_id(scope, previous) != parent:
            # The materialized writer index is disposable; recover it only from
            # immutable sets, never assume absent index rows mean absent inputs.
            previous = resolve_report_input_refs(db, {'input_ref_set': {
                'schema': INPUT_REF_SCHEMA, 'set_id': parent, 'scope': scope, 'count': row[1]}})
            db.execute('DELETE FROM nav_input_ref_current WHERE scope=?', (scope,))
            db.executemany('INSERT INTO nav_input_ref_current VALUES(?,?,?)',
                           [(scope, key, value) for key, value in previous.items()])
    elif previous:
        raise ValueError('NAV_INPUT_REF_INDEX_WITHOUT_HEAD')
    changes = {key: value for key, value in refs.items() if previous.get(key) != value}
    changes.update({key: None for key in previous.keys() - refs.keys()})
    descriptor = {'schema': INPUT_REF_SCHEMA, 'set_id': set_id, 'scope': scope, 'count': len(refs)}
    existing = db.execute('SELECT scope,ref_count FROM nav_input_ref_sets WHERE id=?', (set_id,)).fetchone()
    if existing is None:
        db.execute('INSERT INTO nav_input_ref_sets VALUES(?,?,?,?)', (set_id, scope, parent, len(refs)))
        db.executemany('INSERT INTO nav_input_ref_changes VALUES(?,?,?)',
                       [(set_id, key, value) for key, value in changes.items()])
    elif existing != (scope, len(refs)):
        raise ValueError('CONFLICTING_NAV_INPUT_REF_SET')
    elif parent != set_id:
        # A return to an older map reuses its snapshot without adding a cycle.
        if resolve_report_input_refs(db, {'input_ref_set': descriptor}) != refs:
            raise ValueError('CONFLICTING_NAV_INPUT_REF_SET')
    if parent != set_id:
        db.executemany('DELETE FROM nav_input_ref_current WHERE scope=? AND observation_id=?',
                       [(scope, key) for key, value in changes.items() if value is None])
        db.executemany('''INSERT INTO nav_input_ref_current VALUES(?,?,?)
            ON CONFLICT(scope,observation_id) DO UPDATE SET input_id=excluded.input_id''',
                       [(scope, key, value) for key, value in changes.items() if value is not None])
        db.execute('''INSERT INTO nav_input_ref_heads VALUES(?,?)
            ON CONFLICT(scope) DO UPDATE SET set_id=excluded.set_id''', (scope, set_id))
    return descriptor


def persist_report(db: sqlite3.Connection, payload: dict[str, Any]) -> None:
    """Store changed points/events once, not a full growing curve every 15m.

    A manifest's record watermark reconstructs its historical view: choose the
    latest record <= watermark for (series, kind, point time / hypothesis ID).
    Restated input creates an explicit new record, never overwrites old points.
    Input references use immutable membership deltas, so each report does not
    copy every past input. read_report restores old/new reference manifests.
    Latest JSON remains a self-contained convenience view.
    """
    manifest = dict(payload, portfolios={})
    with db:
        if not db.in_transaction:
            db.execute('BEGIN IMMEDIATE')
        if 'input_refs' in payload:
            manifest['input_ref_set'] = _persist_input_refs(db, payload)
            manifest.pop('input_refs')
        for name,portfolio in payload['portfolios'].items():
            series = portfolio.get('series_id') or f'{NAV_VERSION}:{STRATEGY_VERSION}:{name}'
            summary = {k:v for k,v in portfolio.items() if k not in ('curve','event_ledger','hypotheses','daily_returns')}
            manifest['portfolios'][name] = dict(summary,series_id=series)
            for kind in ('curve','event_ledger','hypotheses'):
                for value in portfolio.get(kind,[]):
                    record = {'series':series,'kind':kind,'value':value}
                    digest = canonical_sha256(record)
                    db.execute('INSERT OR IGNORE INTO nav_records(digest,payload) VALUES(?,?)',
                               (digest,json.dumps(record,allow_nan=False)))
        manifest['record_watermark'] = db.execute('SELECT COALESCE(MAX(id),0) FROM nav_records').fetchone()[0]
        manifest['history_storage']='append-only deduplicated series; latest record per logical key at/below watermark'
        db.execute('INSERT OR IGNORE INTO reports VALUES(?,?)',(canonical_sha256(manifest),json.dumps(manifest,allow_nan=False)))


def fetch_inputs(row: Mapping[str, Any], through_ms: int) -> dict[str, Any]:
    from research_store import fetch_futures_klines, normalize_futures_klines
    from derivatives_enrichment import fetch_funding_history, futures_url
    from market_snapshot import fetch_json
    start = entry_ms(row)//BAR_MS*BAR_MS
    bars = fetch_futures_klines(row['symbol'],start_ms=start,end_ms=through_ms-1,server_ms=through_ms)
    raw = fetch_json(futures_url('/fapi/v1/markPriceKlines',symbol=row['symbol'],interval='5m',
                     startTime=start,endTime=through_ms-1,limit=1500))
    if not isinstance(raw,list) or len(raw)>=1500:
        raise ValueError('MARK_PATH_INVALID_OR_TRUNCATED')
    marks = normalize_futures_klines(raw,through_ms)
    funding = fetch_funding_history(row['symbol'],start_ms=entry_ms(row),end_ms=through_ms)
    if len(funding)>=1000:
        raise ValueError('FUNDING_TRUNCATED')
    normalized = [{'fundingTime':int(parse_utc(f['funding_time_utc']).timestamp()*1000),
                   'fundingRate':f['funding_rate'],'markPrice':f['mark_price']} for f in funding]
    validate_path(bars,entry_ms(row),through_ms)
    validate_path(marks,entry_ms(row),through_ms)
    funding_cost(normalized,entry_ms(row),through_ms,1)
    return {'bars':bars,'marks':marks,'funding':normalized,'funding_checked':True,
            'through_ms':through_ms,'observed_at':datetime.now(timezone.utc).isoformat()}


class Populations(dict):
    """Selected observations plus explicit experiment/provenance diagnostics."""
    experiments: dict[str,Any]
    selection: dict[str,Any]


def load_populations(directory: Path) -> dict[str, list[dict[str, Any]]]:
    from waiting_comparison import MODES
    from research_experiment import current_experiment, load_config_provenance, select_experiment
    result = Populations({f'timing_{m}':[] for m in MODES})
    result.experiments = {family:current_experiment(directory,family) for family in NAV_FAMILIES}
    result.selection = {}
    provenance = load_config_provenance(directory)
    path = directory/'waiting_comparison.sqlite3'
    timing_rows = []
    if path.exists():
        with closing(sqlite3.connect(f'file:{path}?mode=ro',uri=True,timeout=30)) as db:
            timing_rows = [json.loads(payload) for (payload,) in db.execute('SELECT payload FROM entries ORDER BY id')]
    timing_rows,result.selection['timing'] = select_experiment(timing_rows,result.experiments['timing'],
                                                               'timing',provenance=provenance)
    for row in timing_rows:
        result['timing_'+row['mode']].append(row)
    path = directory/'signal_lifecycle.sqlite3'
    rows = []
    if path.exists():
        with closing(sqlite3.connect(f'file:{path}?mode=ro',uri=True,timeout=30)) as db:
            rows = [r for r in eligible_observations(db) if r.get('observation_phase')!='allocation']
    rows,result.selection['quality'] = select_experiment(rows,result.experiments['quality'],
                                                         'quality',provenance=provenance)
    for name,threshold in VARIANTS.items():
        result['quality_'+name] = [r for r in rows if float(r['entry_quality_score'])>=threshold]
    return result


@contextmanager
def _publication_lock(directory: Path):
    """Wait briefly only while another family publishes; never around fetching."""
    deadline = time.monotonic() + 30
    while True:
        manager = exclusive_lock(directory/'.research_nav_publish.lock')
        try:
            manager.__enter__()
        except PipelineBusyError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.05)
            continue
        break
    try:
        yield
    finally:
        manager.__exit__(None, None, None)


def _family_metadata(payload: Mapping[str, Any]) -> dict[str, Any]:
    return {key:payload[key] for key in ('family','experiment','experiment_id','as_of_ms',
            'generated_at','batch','market_items_attempted','deferred_inputs','fetch_errors','selection','identity_status') if key in payload}


def _publish_family(directory: Path, db: sqlite3.Connection,
                    payload: dict[str, Any]) -> dict[str, Any]:
    """Read/merge/publish in one critical section so sibling results cannot vanish."""
    with _publication_lock(directory):
        family = payload['family']
        reports = {}
        excluded = {}
        for name in NAV_FAMILIES:
            path = directory/f'research_nav_{name}_report.json'
            if name == family:
                reports[name] = payload
            elif path.exists():
                previous = json.loads(path.read_text())
                expected = current_experiment(family=name,
                    config_hash=(payload.get('experiment') or {}).get('config_hash'))
                if expected and same_experiment(previous,
                        {'experiment':expected, 'experiment_id':expected['experiment_id']}):
                    reports[name] = previous
                else:
                    # Keep the old report and immutable history available, but
                    # never label an old sibling's 2R NAV as the new 1R policy.
                    excluded[name] = {'reason':'DIFFERENT_OR_UNAVAILABLE_EXPERIMENT',
                                      'strategy_version':previous.get('strategy_version'),
                                      'experiment_id':previous.get('experiment_id')}
        merged = dict(payload)
        merged.pop('family',None)
        merged.pop('experiment',None)
        merged.pop('experiment_id',None)
        merged['families'] = {name:_family_metadata(report) for name,report in reports.items()}
        merged['excluded_family_reports'] = excluded
        merged['family_as_of_ms'] = {name:report['as_of_ms'] for name,report in reports.items()}
        merged['portfolios'] = {name:value for report in reports.values()
                                for name,value in report['portfolios'].items()}
        merged['as_of_ms'] = min(merged['family_as_of_ms'].values())
        merged['as_of_semantics'] = 'oldest published family cutoff; use family_as_of_ms or portfolio.as_of_ms for each account'
        merged['input_refs'] = {key:value for report in reports.values() for key,value in report['input_refs'].items()}
        merged['deferred_inputs'] = sum(report['deferred_inputs'] for report in reports.values())
        merged['market_items_attempted'] = sum(report['market_items_attempted'] for report in reports.values())
        merged['fetch_errors'] = {f'{name}:{key}':value for name,report in reports.items()
                                  for key,value in report['fetch_errors'].items()}
        batches = [report['batch'] for report in reports.values()]
        merged['batch'] = dict(batches[0])
        if len(batches)>1:
            merged['batch'].update(
                id=canonical_sha256([b['id'] for b in batches]),
                started_at=min(b['started_at'] for b in batches),
                population_digest=canonical_sha256([b['population_digest'] for b in batches]),
                target_as_of_ms=max(b['target_as_of_ms'] for b in batches),
                status='complete' if all(b['status']=='complete' for b in batches) else 'collecting',
                valuation_lag_seconds=max(b['target_as_of_ms'] for b in batches)/1000-merged['as_of_ms']/1000)
            for key in ('observations','pending_observations','shared_range_jobs','deferred_range_jobs',
                        'legacy_inputs_reused','legacy_ranges_seeded'):
                merged['batch'][key] = sum(b[key] for b in batches)
        merged['batch']['scope'] = 'aggregate family summaries; cutoffs may differ'
        persist_report(db,payload)
        persist_report(db,merged)
        atomic_write_json(directory/f'research_nav_{family}_report.json',payload)
        atomic_write_json(directory/'research_nav_report.json',merged)
        return merged


def run(directory: Path, *, offline: bool = False, now: datetime | None = None,
        max_fetch: int = 60, family: str = 'all') -> dict[str, Any]:
    """Replay independent family batches; missing timing data cannot freeze quality.

    max_fetch remains an invocation-wide acquisition cap. An all-family call
    processes quality first with a reserved quarter, then lends unused work to
    timing. Scheduled single-family invocations have independent run locks.
    """
    if max_fetch < 0:
        raise ValueError('INVALID_MAX_FETCH')
    if family not in (*NAV_FAMILIES,'all'):
        raise ValueError('INVALID_NAV_FAMILY')
    directory.mkdir(parents=True,exist_ok=True)
    if family == 'all':
        with exclusive_lock(directory/'.research_nav.lock'):
            return _run_families(directory,offline=offline,now=now or datetime.now(timezone.utc),
                                 max_fetch=max_fetch,family=family)
    return _run_families(directory,offline=offline,now=now or datetime.now(timezone.utc),
                         max_fetch=max_fetch,family=family)


def _run_families(directory: Path, *, offline: bool, now: datetime,
                  max_fetch: int, family: str) -> dict[str, Any]:
    populations = load_populations(directory)
    selected = [name for name in NAV_FAMILIES if family in ('all',name)
                and any(key.startswith(name+'_') for key in populations)]
    remaining = max_fetch
    result = None
    for name in selected:
        selected_populations = {key:rows for key,rows in populations.items() if key.startswith(name+'_')}
        limit = remaining
        if name == 'quality' and len(selected)>1 and any(populations[key] for key in populations if key.startswith('timing_')):
            limit = min(remaining,max(1,max_fetch//4)) if remaining else 0
        with exclusive_lock(directory/f'.research_nav_{name}.lock'):
            result, attempted = _run_family_locked(directory,offline=offline,now=now,
                max_fetch=limit,family=name,populations=selected_populations,
                experiment=getattr(populations,'experiments',{}).get(name),
                selection=getattr(populations,'selection',{}).get(name,{}))
        remaining -= attempted
    if result is None:
        raise ValueError('NAV_FAMILY_POPULATION_MISSING')
    return result


def _run_family_locked(directory: Path, *, offline: bool, now: datetime,
                max_fetch: int, family: str, populations: dict[str,list[dict[str,Any]]],
                experiment: dict[str,Any] | None = None, selection: dict[str,Any] | None = None) -> tuple[dict[str,Any],int]:
    target_as_of = (int(now.timestamp()*1000)-5000)//BAR_MS*BAR_MS
    identity_unavailable = experiment is None
    if identity_unavailable:
        # Do not interpret missing configuration as a flat verified account or
        # acquire data for observations whose active experiment is unknown.
        populations = {name:[] for name in populations}
    with closing(connect(directory/'research_nav.sqlite3')) as db:
        experiment_id = experiment['experiment_id'] if experiment else None
        state_id = f'{NAV_VERSION}:{STRATEGY_VERSION}:{family}:{experiment_id or "unavailable"}'
        found = db.execute('SELECT payload FROM nav_batch_state WHERE id=?',(state_id,)).fetchone()
        batch = json.loads(found[0]) if found else None
        migration = None
        if batch is None and experiment_id:
            # Derive at most one family view of the old active batch. The old
            # state, reports and inputs remain unchanged and auditable.
            legacy_id = f'{NAV_VERSION}:{STRATEGY_VERSION}'
            old = db.execute('SELECT payload FROM nav_batch_state WHERE id=?',(legacy_id,)).fetchone()
            legacy = json.loads(old[0]) if old else None
            if legacy and legacy.get('status')!='complete' and legacy['as_of_ms']<=target_as_of:
                membership = {name:ids for name,ids in legacy.get('membership',{}).items()
                              if name.startswith(family+'_')}
                available = {name:{identity(row) for row in rows if entry_ms(row)<legacy['as_of_ms']}
                             for name,rows in populations.items()}
                if membership and all(set(ids)<=available.get(name,set()) for name,ids in membership.items()):
                    batch = dict(legacy,membership=membership,population_digest=canonical_sha256(membership),
                                 migrated_from_legacy_state=legacy_id,experiment_id=experiment_id,family=family)
                    batch['id'] = canonical_sha256([state_id,batch['as_of_ms'],batch['population_digest']])
                    migration = 'derived_family_view_of_legacy_frozen_batch'
                else:
                    migration = 'legacy_batch_retained_but_not_reused_due_to_experiment_membership_mismatch'
        if not batch or batch['status'] == 'complete':
            membership = {name:sorted({identity(r) for r in rows if entry_ms(r)<target_as_of})
                          for name,rows in populations.items()}
            batch = {'as_of_ms':target_as_of,'started_at':now.isoformat(),'status':'collecting',
                     'membership':membership,'population_digest':canonical_sha256(membership),
                     'experiment_id':experiment_id,'family':family}
            batch['id'] = canonical_sha256([state_id,target_as_of,batch['population_digest']])
            with db:
                db.execute('INSERT INTO nav_batch_state VALUES(?,?) ON CONFLICT(id) DO UPDATE SET payload=excluded.payload',
                           (state_id,json.dumps(batch)))
        if migration and migration.startswith('derived_'):
            with db:
                db.execute('INSERT INTO nav_batch_state VALUES(?,?)', (state_id,json.dumps(batch)))
        as_of = batch['as_of_ms']
        if as_of > target_as_of:
            raise ValueError('BATCH_CUTOFF_IN_FUTURE')
        # Freeze both the clock and the observed cohort. Newly captured or
        # backfilled receipts join the next batch, not this in-progress one.
        frozen = {}
        for name,ids in batch['membership'].items():
            available = {identity(r):r for r in populations.get(name,[]) if entry_ms(r)<as_of}
            if any(key not in available for key in ids):
                raise ValueError('BATCH_SOURCE_OBSERVATION_MISSING')
            frozen[name] = [available[key] for key in ids]
        populations = frozen
        unique = {identity(r):r for rows in populations.values() for r in rows}
        quality_ids = {identity(r) for name,rows in populations.items() if name.startswith('quality_') for r in rows}
        queue_prefix = state_id + ':'
        previous = {key[len(queue_prefix):]:value for key,value in db.execute('SELECT id,last_attempt FROM work_queue')
                    if key.startswith(queue_prefix)}
        sequence = max(previous.values(),default=0)
        cached, input_refs, manifests, errors = {}, {}, {}, {}
        ends = {key:min(as_of,math.ceil((entry_ms(row)+HORIZON_MS)/BAR_MS)*BAR_MS)
                for key,row in unique.items()}
        for key,row in unique.items():
            digest = canonical_sha256([NAV_VERSION,key,ends[key]])
            input_refs[key] = digest
            found = db.execute('SELECT payload FROM inputs WHERE id=?',(digest,)).fetchone()
            if found:
                data = json.loads(found[0])
                if data.get('input_schema') == market_cache.CACHE_SCHEMA:
                    manifests[key] = data
                else:
                    cached[key] = data
        legacy_hits = len(cached)
        bounds = {}
        for key,row in unique.items():
            if key in cached:
                continue
            start = entry_ms(row)//BAR_MS*BAR_MS
            low,high = bounds.get(row['symbol'],(start,ends[key]))
            bounds[row['symbol']] = (min(low,start),max(high,ends[key]))

        def load_shared() -> dict[str,dict[str,Any]]:
            return {symbol:market_cache.load_range(db,symbol,start,end)
                    for symbol,(start,end) in bounds.items()}

        shared = load_shared()
        # Lazy migration only probes keys belonging to the current incomplete
        # observations. Do not scan or rewrite the old multi-GB input history.
        legacy_seeded = 0
        for key,row in unique.items():
            if key in cached or key in manifests:
                continue
            if market_cache.assemble(shared[row['symbol']],entry_ms(row),ends[key]) is not None:
                continue
            first = entry_ms(row)//BAR_MS*BAR_MS
            for older_end in range(ends[key]-BAR_MS,first,-BAR_MS):
                digest = canonical_sha256([NAV_VERSION,key,older_end])
                found = db.execute('SELECT payload FROM inputs WHERE id=?',(digest,)).fetchone()
                if not found:
                    continue
                data = json.loads(found[0])
                if data.get('input_schema') == market_cache.CACHE_SCHEMA:
                    break  # immutable shared rows already exist
                try:
                    market_cache.store_range(db,row['symbol'],entry_ms(row),older_end,data)
                    legacy_seeded += 1
                except (KeyError,TypeError,ValueError) as exc:
                    if str(exc).startswith('CONFLICTING_'):
                        raise  # do not publish a selectively mixed price revision
                    errors['legacy:'+key] = type(exc).__name__+':'+str(exc)[:80]
                break
        if legacy_seeded:
            shared = load_shared()
        missing, quality_missing = defaultdict(set), defaultdict(set)
        for key,row in unique.items():
            if key in cached:
                continue
            cells = market_cache.missing_cells(shared[row['symbol']],entry_ms(row),ends[key])
            missing[row['symbol']].update(cells)
            if key in quality_ids:
                quality_missing[row['symbol']].update(cells)
        jobs = market_cache.range_jobs(missing,quality_missing)
        work = [] if offline else market_cache.select_jobs(jobs,previous,max_fetch)
        # Persist attempts before I/O. A failed symbol yields its general-work
        # slot next round; quality has a reserved share without taking all slots.
        with db:
            for job in work:
                sequence += 1
                db.execute('INSERT INTO work_queue VALUES(?,?) ON CONFLICT(id) DO UPDATE SET last_attempt=excluded.last_attempt',
                           (queue_prefix+job['id'],sequence))

        def obtain(job: dict[str,Any]) -> tuple:
            proxy = {'symbol':job['symbol'],'quote_observed_utc':
                     datetime.fromtimestamp(job['start_ms']/1000,timezone.utc).isoformat()}
            try:
                return job,fetch_inputs(proxy,job['end_ms']),None
            except Exception as exc:
                return job,None,type(exc).__name__
        with ThreadPoolExecutor(max_workers=4) as pool:
            for job,data,error in pool.map(obtain,work):
                if error:
                    errors[job['id']] = error
                    continue
                try:
                    market_cache.store_range(db,job['symbol'],job['start_ms'],job['end_ms'],data)
                except (KeyError,TypeError,ValueError) as exc:
                    if str(exc).startswith('CONFLICTING_'):
                        raise
                    errors[job['id']] = type(exc).__name__+':'+str(exc)[:80]
        if work:
            shared = load_shared()
        for key,row in unique.items():
            if key in cached:
                continue
            data = market_cache.assemble(shared[row['symbol']],entry_ms(row),ends[key])
            if data is None:
                continue
            if key in manifests:
                # Preserve the funding view recorded with this immutable input.
                data['funding'] = manifests[key]['funding']
            else:
                manifest = market_cache.input_manifest(row['symbol'],entry_ms(row),data)
                with db:
                    db.execute('INSERT OR IGNORE INTO inputs VALUES(?,?)',
                               (input_refs[key],json.dumps(manifest,allow_nan=False)))
            cached[key] = data
        timing_anchor = min((entry_ms(r) for name,rows in populations.items() if name.startswith('timing_') for r in rows),default=as_of)
        quality_anchor = min((entry_ms(r) for name,rows in populations.items() if name.startswith('quality_') for r in rows),default=as_of)
        portfolios = {name:portfolio_nav(rows,cached,as_of,anchor_ms=timing_anchor if name.startswith('timing_') else quality_anchor)
                      for name,rows in populations.items()}
        if identity_unavailable:
            portfolios = {name:{'status':'incomplete_data','nav_usdt':None,
                'input_errors':[{'reason':'CURRENT_EXPERIMENT_IDENTITY_UNAVAILABLE'}],
                'required_inputs':0,'available_inputs':0,'sharpe_annualized':None,
                'curve':[],'promotion_eligible':False} for name in populations}
        for portfolio in portfolios.values():
            portfolio['as_of_ms'] = as_of
            portfolio['experiment_id'] = experiment_id
            portfolio['experiment'] = experiment
        for name,portfolio in portfolios.items():
            portfolio['series_id'] = f'{NAV_VERSION}:{STRATEGY_VERSION}:{name}:{experiment_id or "unavailable"}'
        exit_contract = replay_contract({'experiment':experiment, 'experiment_id':experiment_id}) if experiment else None
        payload = {'identity_status':'unavailable' if identity_unavailable else 'verified',
                   'experiment':experiment,'experiment_id':experiment_id,'selection':selection or {},'schema_version':2,'family':family,'nav_version':NAV_VERSION,'strategy_version':STRATEGY_VERSION,
                   'generated_at':now.isoformat(),'as_of_ms':as_of,'portfolios':portfolios,
                   'market_items_attempted':len(work),'deferred_inputs':len(unique)-len(cached),'fetch_errors':errors,
                   'batch':{'id':batch['id'],'started_at':batch['started_at'],
                            'status':'collecting','target_as_of_ms':target_as_of,
                            'valuation_lag_seconds':max(0,(target_as_of-as_of)/1000),
                            'population_digest':batch['population_digest'],
                            'observations':len(unique),'pending_observations':len(unique)-len(cached),
                            'shared_range_jobs':len(jobs),'deferred_range_jobs':len(jobs)-len(work),
                            'cache_schema':market_cache.CACHE_SCHEMA,
                            'legacy_inputs_reused':legacy_hits,'legacy_ranges_seeded':legacy_seeded,
                            'legacy_migration':migration or batch.get('migrated_from_legacy_state')},
                   'input_refs':{k:input_refs[k] for k in cached},
                   'population':'independent hypothetical research accounts; no live or managed positions',
                   'method':{'initial_cash_usdt':10000,'price_risk_budget_usdt':50,'max_concurrent':3,
                             'fee_bps_per_side':5,'exit_impact_bps':15,'valuation':'closed 5m mark-price',
                             'exit_contract':exit_contract,
                             'exit_policy':f'contract {exit_contract["target_r"]:g}R / initial stop / 24h; ambiguous OHLC retained' if exit_contract else 'unavailable experiment contract',
                             'entry_price':'captured simulated fill; entry impact already included'},
                   'limitations':['5m mark drawdown misses intrabar extremes; no leveraged liquidation model.',
                       'Sharpe requires 30 full UTC daily returns, zero risk-free reference, sqrt(365); descriptive only.',
                       'Published funding is used; empty successful endpoint response assumes no settlement in interval.',
                       'Research entry monitoring gaps are not reconstructed; results are conditional on captured observations.']}
        if all(p['status']!='incomplete_data' for p in portfolios.values()):
            batch['status'] = 'complete'
            payload['batch']['status'] = 'complete'
        merged = _publish_family(directory,db,payload)
        with db:
            db.execute('UPDATE nav_batch_state SET payload=? WHERE id=?',(json.dumps(batch),state_id))
        return merged, len(work)


if __name__=='__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory',type=Path,default=Path('data'))
    parser.add_argument('--offline',action='store_true')
    parser.add_argument('--family',choices=('quality','timing','all'),default='all')
    parser.add_argument('--max-fetch',type=int,default=60)
    args = parser.parse_args()
    try:
        result = run(args.directory,offline=args.offline,family=args.family,max_fetch=args.max_fetch)
        print(json.dumps({'as_of_ms':result['as_of_ms'],'family_as_of_ms':result['family_as_of_ms'],'fetch_errors':len(result['fetch_errors']),
                          'portfolios':{k:{a:v.get(a) for a in ('status','nav_usdt','accepted_hypotheses','sharpe_annualized')}
                                        for k,v in result['portfolios'].items()}}))
    except PipelineBusyError:
        print('{"status":"busy"}')
