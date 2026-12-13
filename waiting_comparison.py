"""Forward-only, independent Top50 timing experiment; never opens positions."""
from __future__ import annotations

import argparse
import json
import math
import sqlite3
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from entry_timing import make_plan, trigger, TIMING_VERSION
from pipeline_utils import atomic_write_json, parse_utc, exclusive_lock, PipelineBusyError, canonical_sha256, STRATEGY_VERSION
from research_experiment import (attach_experiment, bind_legacy_outcome, current_experiment,
    load_config_provenance, make_experiment, observation_experiment, replay_model_for_version,
    select_experiment, same_experiment)

MODES = ('IMMEDIATE', 'PULLBACK', 'BREAKOUT')
MAX_FETCH_ITEMS = 30
BAR_MS = 300000
HORIZON_MS = 86400000
PREVIOUS_VERSION = '2.12.0'


def _timing_experiment(versions: dict) -> dict | None:
    """Resolve the frozen board's contract without rereading a newer ranking."""
    version, config = versions.get('strategy_version'), versions.get('strategy_config_hash')
    if not config:
        return None
    if version == STRATEGY_VERSION:
        return current_experiment(family='timing', config_hash=config)
    if version == PREVIOUS_VERSION:
        from strategy_research import FEE_RATE, EXIT_SLIPPAGE
        if TIMING_VERSION != 'timing-v1' or FEE_RATE != .0005 or EXIT_SLIPPAGE != .0015:
            return None
        return make_experiment(family='timing', strategy_version=version, config_hash=config,
            timing_version=TIMING_VERSION, execution_model='observed-ask-impact15-v1+' + replay_model_for_version(version))
    return None


def _prior_entry(key: str, row: dict) -> bool:
    """Only settle recorded timing entries with the original replay and cost model."""
    if (row.get('strategy_version') != PREVIOUS_VERSION or row.get('experiment_quarantine')
            or row.get('signal_origin') != 'waiting_comparison' or row.get('mode') not in MODES
            or row.get('entry_slippage_assumption_bps') != 15 or not row.get('experiment_id')
            or key != f"{row.get('cohort_id')}:{row['mode']}"):
        return False
    expected = _timing_experiment(row)
    try:
        maturity_ms(row)
        return expected is not None and observation_experiment(row, 'timing') == expected
    except (KeyError, TypeError, AttributeError, ValueError, OverflowError):
        return False


def maturity_ms(entry: dict[str, Any]) -> int:
    """Same first closed 5m boundary as the replay engine, without extra lag."""
    start = int(parse_utc(entry['quote_observed_utc']).timestamp()*1000)
    return math.ceil((start+HORIZON_MS)/BAR_MS)*BAR_MS


def progress(entries: dict[str, dict[str, Any]], done: dict[str, dict[str, Any]],
             now_ms: int, *, attempted: int = 0, errors: int = 0) -> dict[str, Any]:
    pending = [maturity_ms(e) for key,e in entries.items() if key not in done]
    future = [t for t in pending if t>now_ms]
    due = len(pending)-len(future)
    return {'observed_hypotheses':len(entries),'completed_labels':len(done),
            'pending_horizon':len(future),'mature_awaiting_data':due,
            'attempted_this_run':attempted,'failed_this_run':errors,
            'deferred_this_run':max(0,due-errors),
            'next_label_eligible_at':datetime.fromtimestamp(min(future)/1000,timezone.utc).isoformat() if future else None,
            'meaning':'Hypothetical observations, not positions. Eligibility time is not guaranteed fetch completion.'}


def queued_jobs(db: sqlite3.Connection, entries: dict[str, dict[str, Any]],
                done: dict[str, dict[str, Any]], now_ms: int) -> list[str]:
    attempts = dict(db.execute('SELECT id,last_attempt FROM work_queue'))
    return sorted((k for k,e in entries.items() if k not in done and maturity_ms(e)<=now_ms),
                  key=lambda k:(attempts.get(k,0),maturity_ms(entries[k]),k))


def connect(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path, timeout=30)
    for table in ('cohorts', 'entries', 'outcomes', 'market_inputs', 'reports'):
        db.execute(f'CREATE TABLE IF NOT EXISTS {table}(id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
        for action in ('UPDATE', 'DELETE'):
            db.execute(f"CREATE TRIGGER IF NOT EXISTS immutable_{table}_{action} BEFORE {action} ON {table} BEGIN SELECT RAISE(ABORT,'immutable experiment record'); END")
    db.execute('CREATE TABLE IF NOT EXISTS observations(id INTEGER PRIMARY KEY, payload TEXT NOT NULL)')
    db.execute('CREATE TABLE IF NOT EXISTS work_queue(id TEXT PRIMARY KEY,last_attempt INTEGER NOT NULL)')
    for action in ('UPDATE','DELETE'):
        db.execute(f"CREATE TRIGGER IF NOT EXISTS immutable_observations_{action} BEFORE {action} ON observations BEGIN SELECT RAISE(ABORT,'immutable observation'); END")
    return db


def _refresh_directions(directory: Path, **inputs) -> None:
    # A direction-report failure must not discard this experiment's observations.
    try:
        from top50_direction_monitor import refresh_direction_monitor
        refresh_direction_monitor(directory, **inputs)
    except Exception:
        logging.exception('Could not update the Top50 direction report')


def observe(directory: Path) -> dict[str, Any]:
    direction_inputs = {'bars_by_symbol': {}}
    try:
        return _observe_timing(directory, direction_inputs)
    finally:
        _refresh_directions(directory, **direction_inputs)


def _observe_timing(directory: Path, direction_inputs: dict) -> dict[str, Any]:
    """Freeze a common Top50 cohort and record first actually observed entries.

    IMMEDIATE means the first fresh quote after report publication, not a
    reconstructed price at the signal close. Every branch uses a conservative
    15bps entry impact assumption, then the same versioned target/24h replay and costs.
    """
    from market_snapshot import fetch_json
    from pending_execution import futures_url
    from strategy_research import frozen_strength_rank, uses_ranked_replay
    now = datetime.now(timezone.utc)
    ranking = json.loads((directory/'binance_strength_ranking.json').read_text())
    metadata = ranking['metadata']
    direction_inputs.update(expected_id=metadata.get('execution_id', ''), observed_at=now)
    experiment = _timing_experiment(metadata.get('versions') or {})
    if not experiment:
        direction_inputs['bars_by_symbol'] = None
        return {'status':'waiting_for_experiment_identity'}
    provenance = load_config_provenance(directory)
    if any('ema20_slope_atr' not in row for row in ranking['ranking'][:50]):
        direction_inputs['bars_by_symbol'] = None
        return {'status':'waiting_for_versioned_scan'}
    signal = metadata['signal_bar_close_utc']
    expires = parse_utc(signal).timestamp()*1000 + 4*3600000
    if now.timestamp()*1000 >= expires:
        return {'status':'expired_cohort'}
    db = connect(directory/'waiting_comparison.sqlite3')
    try:
        rows = ranking['ranking'][:50]
        ids = []
        for row in rows:
            legacy_key = f'{TIMING_VERSION}:{signal}:{row["symbol"]}'
            old_key = (legacy_key if metadata['versions']['strategy_version'] == '2.9.0' else
                   f'{metadata["versions"]["strategy_version"]}:{legacy_key}')
            key = f'{experiment["experiment_id"]}:{old_key}'
            old = db.execute('SELECT payload FROM cohorts WHERE id=?',(old_key,)).fetchone()
            if old and same_experiment(attach_experiment(json.loads(old[0]),'timing',provenance=provenance),
                                       {'experiment':experiment,'experiment_id':experiment['experiment_id']}):
                key = old_key
            # Availability timestamp is when this process can first see the
            # published cohort, never its earlier K-bar closing timestamp.
            payload = dict(row, cohort_id=key, signal_bar_close_utc=signal, expires_ms=expires,
                           available_ms=int(now.timestamp()*1000), strategy_version=metadata['versions']['strategy_version'],
                           strategy_config_hash=metadata['versions']['strategy_config_hash'])
            if uses_ranked_replay(payload):
                # Freeze at initial publication. A later scan cannot change the
                # priority of an already observed opportunity.
                payload['strength_rank'] = frozen_strength_rank(row)
            payload['timing_plan'] = make_plan(row, payload['available_ms'])
            payload.update(experiment=experiment,experiment_id=experiment['experiment_id'],
                           experiment_provenance='published_config_and_current_timing_research_contract')
            payload = attach_experiment(payload, 'timing')
            db.execute('INSERT OR IGNORE INTO cohorts VALUES(?,?)',(key,json.dumps(payload)))
            ids.append(key)
        db.commit()
        cohorts = [attach_experiment(json.loads(db.execute('SELECT payload FROM cohorts WHERE id=?',(key,)).fetchone()[0]),
                    'timing',provenance=provenance) for key in ids]
        existing = {r[0] for r in db.execute('SELECT id FROM entries')}
        # One kline request per symbol; quote is obtained afterwards so the
        # experiment cannot execute on a quote preceding its trigger evidence.
        def candles(row):
            try:
                return row['symbol'], fetch_json(futures_url('/fapi/v1/klines',symbol=row['symbol'],interval='15m',limit=40))
            except Exception:
                return row['symbol'], None
        candles_as_of = datetime.now(timezone.utc)
        with ThreadPoolExecutor(max_workers=4) as pool:
            bars = dict(pool.map(candles, cohorts))
        direction_inputs.update(bars_by_symbol=bars, observed_at=candles_as_of)
        quotes = {q['symbol']:q for q in fetch_json(futures_url('/fapi/v1/ticker/bookTicker'))}
        now = datetime.now(timezone.utc)
        added = 0
        for row in cohorts:
            quote = quotes.get(row['symbol'], {})
            for mode in MODES:
                key = row['cohort_id'] + ':' + mode
                if key in existing:
                    continue
                reason = 'WAIT_TRIGGER'
                ready = mode == 'IMMEDIATE'
                if mode != 'IMMEDIATE' and bars[row['symbol']] is not None:
                    decision = trigger(row['timing_plan'],bars[row['symbol']],int(now.timestamp()*1000),mode)
                    ready, reason = decision['ready'], decision['reason']
                elif mode != 'IMMEDIATE':
                    reason = 'MONITOR_DATA_MISSING'
                try:
                    if now.timestamp()*1000 >= row['expires_ms']:
                        raise ValueError('EXPIRED')
                    if not 0 <= now.timestamp()*1000-int(quote['time']) <= 60000:
                        raise ValueError('STALE_QUOTE')
                    fill = float(quote['askPrice'])*1.0015
                    stop = row['timing_plan']['initial_stop']
                    if not stop or not fill > stop > 0:
                        raise ValueError('INVALID_COMMON_STOP')
                    if ready:
                        entry = dict(row, candidate_id=row['cohort_id'], mode=mode,
                                     simulated_entry_price=fill, initial_stop=stop,
                                     quote_observed_utc=now.isoformat(), entry_quality_score=100,
                                     entry_quality_version=TIMING_VERSION, lifecycle={'strategy_version':row['strategy_version']},
                                     quote=quote, trigger_candles=bars[row['symbol']],
                                     signal_origin='waiting_comparison', entry_slippage_assumption_bps=15)
                        db.execute('INSERT OR IGNORE INTO entries VALUES(?,?)',(key,json.dumps(entry)))
                        added += 1
                        reason = 'ENTRY_OBSERVED'
                except (ValueError, KeyError, TypeError) as exc:
                    reason = str(exc)
                db.execute('INSERT INTO observations(payload) VALUES(?)',(json.dumps({
                    'id':key,'at':now.isoformat(),'reason':reason}),))
        db.commit()
        return {'status':'observed','cohorts':len(cohorts),'new_entries':added}
    finally:
        db.close()


def comparable_cohorts(cohorts: dict, entries: dict, done: dict, now_ms: int) -> tuple[set[str], dict | None]:
    """Require complete labels across all branches before scoring a scan.

    The per-run fetch budget can fill only an alphabetical prefix of a scan.
    A partial scan must never let an unranked symbol take a stronger one's slot.
    Older experiments keep their original per-symbol maturity rule.
    """
    from strategy_research import uses_ranked_replay
    scans = {}
    for key, row in sorted(cohorts.items(), key=lambda item: (item[1]['available_ms'], item[0])):
        scan = ('scan', row.get('signal_bar_close_utc') or row['available_ms']) if uses_ranked_replay(row) else ('id', key)
        scans.setdefault(scan, []).append(key)
    mature = set()
    for keys in scans.values():
        for key in keys:
            eligible_at = cohorts[key]['expires_ms'] + HORIZON_MS + BAR_MS
            if eligible_at > now_ms or any(key+':'+m in entries and key+':'+m not in done for m in MODES):
                return mature, {
                    'cohort_id': key,
                    'eligible_at': datetime.fromtimestamp(eligible_at/1000, timezone.utc).isoformat(),
                    'reason': 'WAIT_COMMON_WINDOW' if eligible_at > now_ms else 'MATURE_LABEL_DATA_MISSING',
                }
        mature.update(keys)
    return mature, None


def report(directory: Path, *, offline: bool = False) -> dict[str, Any]:
    from strategy_research import replay, independently_select, statistics
    from research_store import fetch_futures_klines
    from derivatives_enrichment import fetch_funding_history
    db = connect(directory/'waiting_comparison.sqlite3')
    now = datetime.now(timezone.utc)
    errors: dict[str, int] = {}
    entries = {k:json.loads(v) for k,v in db.execute('SELECT id,payload FROM entries')}
    done = {k:json.loads(v) for k,v in db.execute('SELECT id,payload FROM outcomes')}
    history_counts={'entries':len(entries),'outcomes':len(done)}
    experiment = current_experiment(directory, 'timing')
    provenance = load_config_provenance(directory)
    selected, isolation = select_experiment([dict(v,_record_id=k) for k,v in entries.items()],
                                            experiment,'timing',provenance=provenance)
    # Previous-version labels remain in the immutable archive only. Give the
    # current comparison first use of the existing, shared request budget.
    prior = {k:v for k,v in entries.items() if k not in done and _prior_entry(k, v)}
    entries = {v.pop('_record_id'):v for v in selected}
    done = {k:bind_legacy_outcome(v,entries[k]) for k,v in done.items() if k in entries}
    done = {k:v for k,v in done.items() if same_experiment(v,entries[k])}
    requests = 0
    prior_stats = {'strategy_version': PREVIOUS_VERSION, 'attempted': 0, 'completed': 0, 'errors': {}}
    sequence = db.execute('SELECT COALESCE(MAX(last_attempt),0) FROM work_queue').fetchone()[0]
    now_ms = int(now.timestamp()*1000)
    jobs = [] if offline else queued_jobs(db, entries, done, now_ms)
    if prior and not offline and len(jobs) < MAX_FETCH_ITEMS:
        jobs.extend(queued_jobs(db, prior, {}, now_ms))
    for key in jobs[:MAX_FETCH_ITEMS]:
        entry = prior[key] if key in prior else entries[key]
        start = int(parse_utc(entry['quote_observed_utc']).timestamp()*1000)
        if key in prior:
            prior_stats['attempted'] += 1
        else:
            requests += 1
        sequence += 1
        with db:
            db.execute('INSERT INTO work_queue VALUES(?,?) ON CONFLICT(id) DO UPDATE SET last_attempt=excluded.last_attempt',(key,sequence))
        try:
            end = maturity_ms(entry)
            bars = fetch_futures_klines(entry['symbol'],start_ms=start//300000*300000,end_ms=end,server_ms=int(now.timestamp()*1000))
            funding = fetch_funding_history(entry['symbol'], start_ms=start, end_ms=end)
            if len(funding) >= 1000:
                raise ValueError('FUNDING_TRUNCATED')
            normalized = [{'fundingTime':int(parse_utc(f['funding_time_utc']).timestamp()*1000),
                           'fundingRate':f['funding_rate'],'markPrice':f['mark_price']} for f in funding]
            inputs = {'bars':bars,'funding':normalized,'fetched_at':now.isoformat()}
            digest = canonical_sha256(inputs)
            db.execute('INSERT OR IGNORE INTO market_inputs VALUES(?,?)',(digest,json.dumps(inputs)))
            outcome = replay(entry,bars,normalized,int(now.timestamp()*1000))
            outcome.update(mode=entry['mode'], cohort_id=entry['cohort_id'],market_input_digest=digest)
            db.execute('INSERT INTO outcomes VALUES(?,?)',(key,json.dumps(outcome)))
            if key in prior:
                prior_stats['completed'] += 1
            else:
                done[key] = outcome
        except Exception as exc:
            error = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
            failures = prior_stats['errors'] if key in prior else errors
            failures[error] = failures.get(error,0)+1
    db.commit()
    cohorts = {k:json.loads(v) for k,v in db.execute('SELECT id,payload FROM cohorts')}
    selected, cohort_isolation = select_experiment([dict(v,_record_id=k) for k,v in cohorts.items()],
                                                   experiment,'timing',provenance=provenance)
    cohorts = {v.pop('_record_id'):v for v in selected}
    mature, blocked_by = comparable_cohorts(cohorts, entries, done, int(now.timestamp()*1000))
    variants = {}
    windows = {}
    latest_reasons = {}
    for (value,) in db.execute('SELECT payload FROM observations ORDER BY id'):
        observation = json.loads(value)
        latest_reasons[observation['id']] = observation['reason']
    anchor = min((c['available_ms'] for c in cohorts.values()),default=int(now.timestamp()*1000))
    day = 86400000
    for mode in MODES:
        available = [v for v in done.values() if v['mode']==mode and v['cohort_id'] in mature]
        selected = independently_select(available,0)
        variants[mode] = dict(statistics(selected), opportunities=len(mature),
            entered_opportunities=len(available), no_entry_opportunities=len(mature)-len(available),
            portfolio_rejected=len(available)-len(selected))
        from collections import Counter
        variants[mode]['no_entry_last_reasons'] = dict(Counter(
            latest_reasons.get(k+':'+mode,'NO_OBSERVATION') for k in mature if k+':'+mode not in entries))
        windows[mode] = []
        start = anchor + 30*day
        while start+7*day <= now.timestamp()*1000:
            end = start+7*day
            # Capacity is replayed before window boundaries are applied.
            windows[mode].append({'start_ms':start,'end_ms':end,
                **statistics([v for v in selected if start <= v['entry_ms'] and v['exit_ms'] < end])})
            start = end
    missed = {}
    for mode in MODES[1:]:
        baseline = [done[k+':IMMEDIATE'] for k in mature if k+':IMMEDIATE' in done and k+':'+mode not in entries
                    and not done[k+':IMMEDIATE'].get('execution_ambiguous')]
        # Missing monitoring is an unknown counterfactual, not evidence that a
        # strategy deliberately avoided a losing trade. Only known wait states
        # contribute to this conditional comparison (not full coverage proof).
        known = {k for k in mature if latest_reasons.get(k+':'+mode,'').startswith('WAIT_')}
        unknown = [v for v in baseline if v['cohort_id'] not in known]
        baseline = [v for v in baseline if v['cohort_id'] in known]
        missed[mode] = {'missed_positive_baseline':sum(v['net_r']>0 for v in baseline),
                        'avoided_negative_baseline':sum(v['net_r']<0 for v in baseline),
                        'unknown_monitoring_or_rejection':len(unknown),
                        'scope':'conditional on a known final WAIT state; not proof of full 15m monitoring coverage'}
    payload = {'version':TIMING_VERSION,'generated_at':now.isoformat(),'status':'collecting',
               'cohorts':len(cohorts),'entries':len(entries),'completed_outcomes':len(done),
               'comparable_cohorts':len(mature),'variants':variants,'waiting_opportunity_cost':missed,
               'errors':errors,'promote_allowed':False,'weekly_out_of_sample':windows,
               'progress':progress(entries,done,int(now.timestamp()*1000),attempted=requests,errors=sum(errors.values())),
               'comparison_blocker':blocked_by,'schema_version':2,
               'strategy_version':STRATEGY_VERSION,'all_history_counts':history_counts,
               'prior_settlement':prior_stats,
               'experiment':experiment,'experiment_id':experiment['experiment_id'] if experiment else None,
               'experiment_isolation':isolation,'cohort_isolation':cohort_isolation,
               'validation_protocol':'30 initial development days; frozen rules, following nonoverlapping 7-day test windows; no tuning on test windows',
               'limitations':['First observed quote after publication; not ideal signal-close execution.',
                   'Entry impact 15bps assumption; fee5bps/side, exit15bps, published funding.',
                   'No entry includes missing monitoring; not automatically a rejected setup.',
                   'Independent 10000USDT accounts, max3 symbols; closed-equity drawdown only.',
                   'No out-of-sample evidence until prospective observations mature.']}
    nav_path=directory/'research_nav_timing_report.json'
    try:
        nav=json.loads(nav_path.read_text()) if nav_path.exists() else {}
    except (OSError,ValueError):
        nav={}
    if not same_experiment(payload,nav):
        nav={}
    payload['mark_nav']={'generated_at':nav.get('generated_at'),'as_of_ms':nav.get('as_of_ms'),
        'strategy_version':nav.get('strategy_version'),'report_file':'research_nav_timing_report.json',
        'experiment_id':nav.get('experiment_id'),
        'variants':{m:{k:v for k,v in nav.get('portfolios',{}).get('timing_'+m,{}).items()
                       if k in ('status','nav_usdt','unrealized_pnl_usdt','accepted_hypotheses','closed_hypotheses',
                                'sharpe_annualized','daily_returns_n','mark_nav_max_drawdown_usdt')} for m in MODES}}
    with db:
        db.execute('INSERT OR IGNORE INTO reports VALUES(?,?)',(canonical_sha256(payload),json.dumps(payload,allow_nan=False)))
    atomic_write_json(directory/'waiting_comparison_report.json',payload)
    db.close()
    return payload


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--directory',type=Path,default=Path('data'))
    parser.add_argument('--observe',action='store_true')
    parser.add_argument('--offline',action='store_true')
    args = parser.parse_args()
    try:
        with exclusive_lock(args.directory/'.waiting_comparison.lock'):
            result = observe(args.directory) if args.observe else report(args.directory,offline=args.offline)
            print(json.dumps({k:v for k,v in result.items() if k in ('status','cohorts','entries','new_entries','completed_outcomes')}))
    except PipelineBusyError:
        print('{"status":"busy"}')
        if args.observe:
            # An unrelated timing-label job can own this lock for several minutes.
            _refresh_directions(args.directory)
    finally:
        if args.observe and not args.offline:
            from top50_forward_studies import launch_studies
            launch_studies(args.directory, 'scheduled_15m')
