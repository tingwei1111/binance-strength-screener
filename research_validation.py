"""Paired, calendar-based walk-forward checks for mature research-only signals.

Input must already share one model, version, observation window and risk unit.
Each pair has the same entry and a complete 24-hour follow-up. Equal timestamps
arrive in the official priority order. This module never queries an exchange,
writes strategy settings or grants execution permission.
"""

from bisect import bisect_left
from math import fsum, isfinite, prod, sqrt
from random import Random
from statistics import fmean, stdev

from research_accounting import DAY_MS as DAY, horizon_ms

TRAIN_DAYS = 28
FIRST_TRAIN_DAYS = 7
TEST_DAYS = 7
HORIZON = DAY
REGIMES = ('bull', 'bear', 'sideways', 'unknown')
POLICIES = ('1R', '2R')
METRICS = ('net_1r', 'net_2r', 'stress_1r', 'stress_2r')


def _valid_num(value):
    return type(value) in (float, int) and isfinite(value)


def _single_slot(rows):
    """Reserve the full label window even if one exit would finish earlier."""
    seen, ordered = set(), []
    for row in rows:
        sid = row.get('signal_id')
        if not isinstance(sid, str) or not sid or sid in seen:
            raise ValueError('paired signals require unique non-empty IDs')
        seen.add(sid)
        if type(row.get('entry_ms')) != int or not 0 <= row['entry_ms'] < 253402300800000:
            raise ValueError('invalid UTC entry timestamp')
        if not all(_valid_num(row.get(k)) for k in METRICS):
            raise ValueError('incomplete or non-finite paired outcomes')
        if row.get('regime') not in REGIMES:
            raise ValueError('unknown regime label')
        ordered.append(row)
    slots = []
    for row in sorted(ordered, key=lambda r: r['entry_ms']):
        if slots and row['entry_ms'] < horizon_ms(slots[-1]['entry_ms']):
            continue
        slots.append(row)
    return slots


def _mdd(multipliers):
    # Ratio to the running peak avoids overflows in long shuffled paths.
    relative = 1.0
    trough = 1.0
    for multiplier in multipliers:
        relative = min(1.0, relative * multiplier)
        trough = min(relative, trough)
    return round(100 * (1 - trough), 12)


def _stats(values, days, risk):
    n = len(values)
    stats = dict(n=n, calendar_days=days, mean_net_r=None, profit_factor=None,
                 win_rate=None, max_drawdown_pct=None, return_pct=None, sharpe=None)
    if not n:
        return stats
    gains = fsum(v for v in values if v > 0)
    losses = -fsum(v for v in values if v < 0)
    # With at most one entry per UTC day, the moments of this daily series
    # equal those of the date-indexed stream, including flat days.
    daily = [max(-1.0, risk * v) for v in values]
    factors = [1 + v for v in daily]
    stats.update(mean_net_r=fmean(values), profit_factor=gains/losses if losses else None,
                 win_rate=sum(v > 0 for v in values)/n,
                 max_drawdown_pct=_mdd(factors), return_pct=(prod(factors)-1)*100)
    if n >= 2 and min(factors) > 0:
        daily.extend([0.] * (days - n))
        sigma = stdev(daily)
        if sigma > 0:
            stats['sharpe'] = sqrt(365) * fmean(daily) / sigma
    if any(isinstance(x, float) and not isfinite(x) for x in stats.values()):
        raise ValueError('non-finite performance metric')
    return stats


def _returns(rows, policy, prefix):
    return [r[prefix + '_' + (r['selected'] if policy == 'selected' else policy).lower()]
            for r in rows]


def _table(rows, days, risk, *, selected=True):
    result = {}
    for policy in (POLICIES + ('selected',) if selected else POLICIES):
        base = _stats(_returns(rows, policy, 'net'), days, risk)
        stress = _stats(_returns(rows, policy, 'stress'), days, risk)
        result[policy] = dict(base, mean_stress_r=stress['mean_net_r'], stress=stress)
    return result


def _walk_forward(rows, start, end):
    """Use prior observations only. Boundaries are UTC, left closed/right open."""
    timestamps = [r['entry_ms'] for r in rows]
    first = start + FIRST_TRAIN_DAYS * DAY + HORIZON
    folds, oos = [], []
    for at in range(first, end, TEST_DAYS * DAY):
        train_end = at - HORIZON
        train_start = max(start, train_end - TRAIN_DAYS * DAY)
        test_end = min(end, at + TEST_DAYS * DAY)
        train = rows[bisect_left(timestamps, train_start):bisect_left(timestamps, train_end)]
        test = rows[bisect_left(timestamps, at):bisect_left(timestamps, test_end)]
        means = {p: fmean(_returns(train, p, 'net')) if train else None for p in POLICIES}
        # Stable tie-break keeps the pre-existing 1R baseline.
        choice = max(POLICIES, key=means.get) if train else None
        samples = [dict(r, selected=choice) for r in test] if choice else []
        oos.extend(samples)
        folds.append(dict(train_start_ms=train_start, train_end_ms=train_end,
                          test_start_ms=at, test_end_ms=test_end, selected=choice,
                          train_n=len(train), test_n=len(test), oos_n=len(samples),
                          train_mean_1r=means['1R'], train_mean_2r=means['2R'],
                          mean_net_r=fmean(_returns(samples, 'selected', 'net')) if samples else None,
                          mean_stress_r=fmean(_returns(samples, 'selected', 'stress')) if samples else None))
    return folds, oos, max(0, (end-first)//DAY)


def _percentile(values, q):
    if not values:
        return None
    offset = (len(values)-1) * q
    index = int(offset)
    a, b = values[index], values[min(index+1, len(values)-1)]
    return a + (b-a) * (offset-index)


def _shuffle_paths(rows, risk, simulations, seed):
    """Shuffle whole paired rows; terminal compounded return is order invariant."""
    rng = Random(seed)
    factors = {p: [max(0., 1 + risk*r) for r in _returns(rows, p, 'net')]
               for p in POLICIES + ('selected',)}
    samples = {p: [] for p in factors}
    order = list(range(len(rows)))
    if len(order) >= 2:
        for _ in range(simulations):
            rng.shuffle(order)
            for p, values in factors.items():
                samples[p].append(_mdd(values[i] for i in order))
    result = {}
    for p, draws in samples.items():
        draws.sort()
        result[p] = dict(simulations=len(draws),
                         p05_mdd_pct=_percentile(draws, .05),
                         p50_mdd_pct=_percentile(draws, .50),
                         p95_mdd_pct=_percentile(draws, .95))
    return result


def validate_pairs(rows, *, risk_fraction=0.01, simulations=1000, seed=218):
    """Return a strict-JSON, research-only report for a single paired cohort.

    P&L is assigned to the UTC entry day as a proxy for a 24h holding window.
    MDD uses compounded closed-trade equity, not unknown intratrade marks.
    The selection rule, warm-up, purge and gate thresholds are fixed a priori.
    """
    if not _valid_num(risk_fraction) or not 0 < risk_fraction <= 1:
        raise ValueError('risk_fraction must be in (0, 1]')
    if type(simulations) != int or simulations <= 0 or type(seed) != int:
        raise ValueError('require a positive integer simulation count and an integer seed')
    rows = list(rows)
    slots = _single_slot(rows)
    start = slots[0]['entry_ms']//DAY*DAY if slots else 0
    end = (max(r['entry_ms'] for r in rows)//DAY+1)*DAY if rows else 0
    folds, oos, test_days = _walk_forward(slots, start, end)
    metrics = _table(oos, test_days, risk_fraction)
    chosen = metrics['selected']
    gates = dict(
        profit_factor_gt_1_5=chosen['profit_factor'] is not None and chosen['profit_factor'] > 1.5,
        sharpe_gt_1_5=chosen['sharpe'] is not None and chosen['sharpe'] > 1.5,
        max_drawdown_lt_15_pct=chosen['max_drawdown_pct'] is not None and chosen['max_drawdown_pct'] < 15,
        oos_at_least_300=len(oos) >= 300,
        positive_stress_mean=chosen['mean_stress_r'] is not None and chosen['mean_stress_r'] > 0,
    )
    return dict(
        model='paired-walk-forward-v1', input_n=len(rows), eligible_n=len(slots),
        oos_n=len(oos), folds=folds, in_sample=_table(slots, (end-start)//DAY, risk_fraction, selected=False),
        oos=metrics, regimes={regime: _table([r for r in oos if r['regime'] == regime],
                                            test_days, risk_fraction) for regime in REGIMES},
        monte_carlo=_shuffle_paths(oos, risk_fraction, simulations, seed),
        gates=gates, passed=all(gates.values()), can_authorize_execution=False,
        method=dict(
            risk_fraction=risk_fraction, seed=seed, simulations=simulations,
            calendar='UTC', first_train_days=FIRST_TRAIN_DAYS, max_train_days=TRAIN_DAYS,
            test_days=TEST_DAYS, purge_hours=24, slot_hours=24, oos_calendar_days=test_days,
            selection='highest training mean net R, tied means select 1R, empty training skips the fold',
            slot_policy='stable input priority, reserve 24h through its final 5m close across all folds and regimes',
            in_sample='full cohort description including later OOS trades',
            profit_factor='sum of positive net R divided by absolute negative net R, null without losses',
            sharpe='sqrt(365), zero risk-free rate, UTC entry days, zeros on idle days, sample SD',
            mdd='compounded closed-trade equity, floor at zero, no intratrade marks',
            permutation='paired OOS order only, changes drawdown paths but not final compounded return',
            stress='same selection and pairs under doubled fee and slippage inputs',
            gate_scope='research performance only, never authorizes orders or certifies execution safety',
        ),
    )
