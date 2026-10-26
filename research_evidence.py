"""Explain sample/coverage gates without lowering them or inventing evidence."""
from __future__ import annotations

from datetime import datetime, timezone
import math
from typing import Any, Mapping

from pipeline_utils import STRATEGY_VERSION, parse_utc
from research_experiment import same_experiment


def wilson_interval(wins: int, n: int) -> list[float] | None:
    """Descriptive binomial Wilson 95% interval, NOT a cluster-adjusted CI.

    Same-bar crypto signals are correlated; retain the independent-bar and
    clustered-return gates. This interval alone never authorizes promotion.
    """
    if n<=0:
        return None
    if not 0<=wins<=n:
        raise ValueError('INVALID_WIN_COUNTS')
    z, p = 1.96, wins/n
    denominator = 1+z*z/n
    center = (p+z*z/(2*n))/denominator
    spread = z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/denominator
    return [max(0.,center-spread), min(1.,center+spread)]


def sample_requirements(stats: Mapping[str, Any]) -> dict[str, Any]:
    return {'trades':{'current':stats.get('n',0),'required':100,'remaining':max(0,100-stats.get('n',0))},
            'independent_signal_bars':{'current':stats.get('independent_signal_bars',0),'required':30,
                'remaining':max(0,30-stats.get('independent_signal_bars',0))},
            'entry_span_days':{'current':stats.get('span_days',0),'required':25,
                'remaining':max(0,25-stats.get('span_days',0))}}


def window_drawdown(curve: list[dict[str, Any]], start: int, end: int) -> float | None:
    # Use the last valuation at/before the start as the window opening NAV.
    # Both boundaries must be covered; missing history is not a zero drawdown.
    earlier = [p for p in curve if p['at_ms']<=start]
    if not earlier or not curve or curve[-1]['at_ms']<end:
        return None
    points = [earlier[-1]]+[p for p in curve if start<p['at_ms']<=end]
    if any(b['at_ms']-a['at_ms']>300000 for a,b in zip(points,points[1:])):
        return None
    peak, worst = points[0]['nav_usdt'], 0.
    for p in points:
        peak=max(peak,p['nav_usdt'])
        worst=max(worst,peak-p['nav_usdt'])
    return worst


def evidence(report: Mapping[str, Any], nav: Mapping[str, Any], now: datetime) -> dict[str, Any]:
    blockers = []
    chosen = report.get('chosen_variant')
    if not report.get('promotion_allowed'):
        blockers.append('EXISTING_OUT_OF_SAMPLE_GATES_NOT_MET')
    if nav.get('strategy_version')!=STRATEGY_VERSION or nav.get('nav_version')!='mark-nav-1':
        blockers.append('NAV_VERSION_MISSING_OR_MISMATCH')
    if not same_experiment(report, nav):
        blockers.append('NAV_EXPERIMENT_MISSING_OR_MISMATCH')
    try:
        age = now.timestamp()-parse_utc(nav['generated_at']).timestamp()
        valuation_age = now.timestamp()-int(nav['as_of_ms'])/1000
        if not 0<=age<=1800 or not 0<=valuation_age<=1800:
            blockers.append('NAV_STALE')
    except (KeyError, ValueError, TypeError):
        blockers.append('NAV_TIMESTAMP_MISSING')
    portfolios = nav.get('portfolios',{})
    compared = {}
    for name in ('baseline',chosen):
        if not name:
            blockers.append('NO_VALIDATION_WINNER')
            continue
        p=portfolios.get('quality_'+name,{})
        if not same_experiment(report, p):
            blockers.append(name.upper()+'_NAV_EXPERIMENT_MISSING_OR_MISMATCH')
        if p.get('status')!='complete_through_as_of' or p.get('daily_returns_n',0)<30:
            blockers.append(name.upper()+'_NAV_COVERAGE_OR_DAYS_INSUFFICIENT')
        if p.get('ambiguous_hypotheses',0):
            blockers.append(name.upper()+'_NAV_OHLC_AMBIGUITY')
        compared[name]={}
        for part,lo,hi in (('validation','validation_start_ms','holdout_start_ms'),
                           ('holdout','holdout_start_ms','holdout_end_ms')):
            start,end = report.get(lo),report.get(hi)
            value = window_drawdown(p.get('curve',[]),start,end) if start is not None and end is not None else None
            compared[name][part]=value
            if value is None:
                blockers.append(name.upper()+'_'+part.upper()+'_NAV_WINDOW_INCOMPLETE')
    if chosen and chosen in compared and 'baseline' in compared:
        for part in ('validation','holdout'):
            a,b=compared[chosen][part],compared['baseline'][part]
            if a is not None and b is not None and a>b:
                blockers.append(part.upper()+'_MARK_DRAWDOWN_WORSE_THAN_BASELINE')
    progress={name:{part:sample_requirements(s) for part,s in splits.items()}
              for name,splits in report.get('variants',{}).items()}
    if not progress:
        progress={'current_version':sample_requirements(report.get('current_version_sample_summary',{}))}
    return {'schema_version':2,'promotion_ready':not blockers,'blockers':list(dict.fromkeys(blockers)),
            'experiment':report.get('experiment'),'experiment_id':report.get('experiment_id'),
            'sample_progress':progress,'mark_nav_window_drawdown_usdt':compared,
            'unchanged_requirements':'30d development + 30d validation + 30d holdout; >=100 trades and >=30 independent signal bars per required window; positive clustered lower bound and baseline improvement',
            'added_requirements':'fresh exact-experiment mark NAV; >=30 full daily returns; complete validation/holdout NAV windows; no ambiguous fills; mark drawdown no worse than baseline',
            'not_guaranteed':'Passing sample thresholds or descriptive Sharpe does not establish future profitability.'}
