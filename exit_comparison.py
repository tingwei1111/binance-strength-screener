"""V2.14 matched exits and V2.15 stress tests. Each observation risks one price R.

No portfolio allocation, data fetching, signal generation or policy promotion.
The caller supplies one captured quote per signal, a complete closed 5m path
through the 24h boundary and the corresponding funding history.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
import math
from random import Random
from typing import Any

from research_experiment import observation_experiment, replay_contract
from strategy_policy import row_strategy_version
from strategy_research import (
    BAR_MS, HORIZON_MS, FEE_RATE, EXIT_SLIPPAGE, funding_cost, timestamp, validate_path,
)

MODEL = 'matched-exits-v1'
POLICIES = {'1R': 1.0, '1.5R': 1.5, '2R': 2.0, 'half_trail': 1.0}
BANDS = ('<=0.10R', '(0.10,0.20]R', '>0.20R')
STRESS_MODEL = 'exit-stress-v1'
# These grids are declared before any history is inspected. Keep the four
# original policies and their common sample independent of the extra targets.
_NEIGHBORS = {'0.75R': .75, '1.25R': 1.25, '1.75R': 1.75, '2.25R': 2.25}
_MULTIPLES = {**POLICIES, **_NEIGHBORS}
_FIXED = tuple(p for p in sorted(_MULTIPLES, key=_MULTIPLES.get) if p != 'half_trail')
_COST_MULTIPLIERS = (1, 1.5, 2)
_COST_CAPS = (.10, .15, .20, .25, .30)


def _number(raw: Any) -> float:
    value = float(raw)
    if isinstance(raw, bool) or not math.isfinite(value):
        raise ValueError('NONFINITE_OR_INVALID_VALUE')
    return value


def _ms(raw: Any) -> int:
    if isinstance(raw, bool) or not isinstance(raw, (int, str)) or not str(raw).isdigit():
        raise ValueError('INVALID_MILLISECOND_TIMESTAMP')
    return int(raw)


def _inputs(sample: dict) -> tuple:
    row, bars, funding = sample['row'], sample['bars'], sample['funding']
    candidate, symbol = row['candidate_id'], row['symbol']
    signal = (row.get('lifecycle') or {}).get('signal_id') or candidate
    if any(not isinstance(k, str) or not k.strip() for k in (candidate, signal, symbol)):
        raise ValueError('INVALID_ENTRY_ID')
    if datetime.fromisoformat(row['quote_observed_utc']).tzinfo is None:
        raise ValueError('TIMEZONE_REQUIRED')
    start = timestamp(row['quote_observed_utc'])
    end = (start + HORIZON_MS + BAR_MS - 1) // BAR_MS * BAR_MS
    entry, stop = _number(row['simulated_entry_price']), _number(row['initial_stop'])
    if not entry > stop > 0:
        raise ValueError('INVALID_INITIAL_RISK')
    if sample.get('through_ms') is not None and _ms(sample['through_ms']) < end:
        raise ValueError('HORIZON_PENDING')
    if not isinstance(bars, list) or not isinstance(funding, list):
        raise ValueError('INVALID_MARKET_INPUTS')
    if sample.get('funding_checked', True) is not True or len(funding) >= 1000:
        raise ValueError('UNVERIFIED_OR_TRUNCATED_FUNDING')
    seen = set()
    for bar in bars:
        at = _ms(bar['open_time'])
        if at % BAR_MS or _ms(bar['close_time']) != at + BAR_MS - 1 or at in seen:
            raise ValueError('INVALID_OR_DUPLICATE_BAR')
        seen.add(at)
        if any(isinstance(bar[k], bool) for k in ('open', 'high', 'low', 'close')):
            raise ValueError('INVALID_OHLC')
    path = validate_path(bars, start, end)
    seen.clear()
    for event in funding:
        at = _ms(event['fundingTime'])
        # A regular and a special funding event may settle at the same instant.
        kind = event.get('rateType', 'REGULAR')
        if kind not in ('REGULAR', 'SPECIAL') or (at, kind) in seen or _number(event['markPrice']) <= 0:
            raise ValueError('INVALID_OR_DUPLICATE_FUNDING')
        seen.add((at, kind))
        _number(event['fundingRate'])
    return signal, start, entry, stop, path, funding


def _cohort(row: dict) -> tuple:
    """An external sample without an envelope never joins a captured experiment."""
    version = row_strategy_version(row)
    experiment_id = row.get('experiment_id')
    if 'experiment' in row or 'experiment_id' in row:
        replay_contract(row)
        if not observation_experiment(row, row['experiment']['family']):
            raise ValueError('INVALID_REPLAY_EXPERIMENT')
    if row.get('experiment_quarantine'):
        raise ValueError('QUARANTINED_EXPERIMENT')
    return (experiment_id, version, row.get('strategy_config_hash') or row.get('config_hash'),
            (row.get('timing_plan') or {}).get('timing_version'),
            row.get('execution_model_version'), row.get('mode'))


def _simulate(policy: str, start: int, entry: float, stop: float,
              path: list[dict], funding: list[dict]) -> dict:
    risk = entry - stop
    target = _number(entry + _MULTIPLES[policy] * risk)
    split = policy == 'half_trail'
    legs = []
    ambiguous = False
    remaining = 1.0
    for bar in path:
        at = int(bar['close_time']) + 1
        high, low = float(bar['high']), float(bar['low'])
        stop_hit = low <= stop
        target_hit = not legs and high >= target
        if stop_hit or target_hit:
            ambiguous |= (stop_hit and target_hit) or int(bar['open_time']) < start
        if stop_hit:
            legs.append({'fraction': remaining, 'exit_ms': at, 'price': min(stop, float(bar['open'])),
                         'reason': 'TRAIL_STOP' if legs else 'STOP'})
            break
        if target_hit:
            legs.append({'fraction': .5 if split else 1., 'exit_ms': at, 'price': target,
                         'reason': 'HALF_1R' if split else 'TARGET_' + policy})
            if not split:
                break
            remaining = .5
        if legs:
            # A bar's high becomes usable only after its close. Never tighten
            # the stop and retroactively trigger it against that same bar's low.
            stop = max(entry, stop, high - risk)
    else:
        legs.append({'fraction': remaining, 'exit_ms': int(path[-1]['close_time']) + 1,
                     'price': float(path[-1]['close']), 'reason': 'TIME_24H'})

    # Each exited fraction owes funding over (entry, its exit], including
    # settlements at the partial fill for both halves, then only the remainder.
    for leg in legs:
        weight, price = leg['fraction'], leg['price']
        leg['gross_r'] = weight * (price - entry) / risk
        leg['fees_r'] = weight * (entry + price) * FEE_RATE / risk
        leg['exit_slippage_r'] = weight * price * EXIT_SLIPPAGE / risk
        leg['funding_r'] = funding_cost(funding, start, leg['exit_ms'], weight / risk)
    result = {k: _number(math.fsum(leg[k] for leg in legs))
              for k in ('gross_r', 'fees_r', 'exit_slippage_r', 'funding_r')}
    costs = result['fees_r'] + result['exit_slippage_r'] + result['funding_r']
    return dict(result, legs=legs, execution_ambiguous=ambiguous,
                exit_ms=legs[-1]['exit_ms'], exit_reason=legs[-1]['reason'],
                cost_r=_number(costs), net_r=_number(result['gross_r'] - costs))


def _summary(trades: list[dict]) -> dict:
    result = {}
    for policy in POLICIES:
        outcomes = [t['policies'][policy] for t in trades]
        n = len(outcomes)
        values = [o['net_r'] for o in outcomes]
        wins = sum(v > 0 for v in values)
        profit = math.fsum(v for v in values if v > 0)
        loss = -math.fsum(v for v in values if v < 0)
        stats = {
            'n': n, 'wins': wins, 'win_rate': wins / n if n else None,
            'profit_factor': profit / loss if loss else None,
            'ambiguous_n': sum(o['execution_ambiguous'] for o in outcomes),
            'exit_reasons': dict(Counter(o['exit_reason'] for o in outcomes)),
            'mean_delta_vs_1r': math.fsum(
                t['policies'][policy]['net_r'] - t['policies']['1R']['net_r']
                for t in trades) / n if n else None,
        }
        for key in ('net_r', 'gross_r', 'cost_r', 'fees_r', 'exit_slippage_r', 'funding_r'):
            total = math.fsum(o[key] for o in outcomes)
            stats['sum_' + key] = total if n else None
            stats['mean_' + key] = total / n if n else None
        result[policy] = stats
    return result


def weekly_deltas(trades: list[dict], *, draws=2000) -> dict:
    """Paired changes vs 1R. Resample UTC weeks with both symbols kept together."""
    weeks = defaultdict(list)
    for trade in trades:
        if not trade['ambiguous']:
            # First Monday after the Unix epoch.
            weeks[(trade['entry_ms'] - 4 * 86400000) // (7 * 86400000)].append(trade)
    result = {'nonempty_utc_weeks': len(weeks), 'seed': 214, 'draws': draws,
              'percentile_95': {}, 'scope': 'Exploratory paired differences in mean net R vs 1R'}
    if len(weeks) < 2:
        return result
    keys = sorted(weeks)
    for policy in POLICIES:
        if policy == '1R':
            continue
        rng = Random(result['seed'])
        blocks = [(len(weeks[k]), math.fsum(t['policies'][policy]['net_r'] -
                   t['policies']['1R']['net_r'] for t in weeks[k])) for k in keys]
        stats = []
        for _ in range(draws):
            sample = rng.choices(blocks, k=len(blocks))
            stats.append(math.fsum(total for _, total in sample) / sum(n for n, _ in sample))
        stats.sort()
        result['percentile_95'][policy] = [stats[math.ceil(q * draws)-1] for q in (.025, .975)]
    return result


def _stress_totals(rows: list[dict], policies: tuple, multiplier: float) -> dict:
    """Keep wins and sums additive so a leave-one-out pass stays linear."""
    totals = {}
    for policy in policies:
        returns = []
        for row in rows:
            outcome = row[policy]
            # Entry fill already embeds entry impact. Escalate just the two
            # commissions and the modeled exit impact, never historic funding.
            extra = (multiplier - 1) * (outcome['fees_r'] + outcome['exit_slippage_r'])
            returns.append(_number(outcome['net_r'] - extra))
        wins = sum(r > 0 for r in returns)
        total = math.fsum(returns)
        # Keep the rounding remainder before subtracting a dominant group.
        returns.append(-total)
        totals[policy] = (wins, total, math.fsum(returns))
    return totals


def _stress_stats(totals: dict, n: int, opportunities: int) -> dict:
    stats = {}
    for policy, (wins, total, _) in totals.items():
        stats[policy] = {
            'n': n, 'mean_net_r': total / n if n else None,
            'win_rate': wins / n if n else None,
            'net_r_per_opportunity': total / opportunities if opportunities else None,
            'mean_delta_vs_1r': (total - totals['1R'][1]) / n if n else None,
        }
    return stats


def _cost_grid(rows: list[dict], *, policies=tuple(POLICIES), opportunities=None) -> dict:
    denominator = len(rows) if opportunities is None else opportunities
    return {f'{m}x': _stress_stats(_stress_totals(rows, policies, m), len(rows), denominator)
            for m in _COST_MULTIPLIERS}


def _slices(common: list[dict], totals: dict, key) -> dict:
    """At base costs, remove one whole symbol or month at a time."""
    groups = defaultdict(list)
    for trade in common:
        groups[key(trade)].append(trade['policies'])
    result = {}
    for label, rows in sorted(groups.items()):
        only = _stress_totals(rows, tuple(POLICIES), 1)
        without = {}
        for policy, (wins, total, remainder) in totals.items():
            hits, part, residual = only[policy]
            net = math.fsum((total, remainder, -part, -residual))
            without[policy] = (wins - hits, net, 0.)
        remaining = len(common) - len(rows)
        result[label] = {
            'only': _stress_stats(only, len(rows), len(rows)),
            'without': _stress_stats(without, remaining, remaining),
        }
    return result


def _stress(common: list[dict], target_rows: list[dict], total: int) -> dict:
    n = len(common)
    rows = [t['policies'] for t in common]
    costs = _cost_grid(rows)
    totals = _stress_totals(rows, tuple(POLICIES), 1)
    caps = {}
    for cap in _COST_CAPS:
        # This selection remains frozen even when realized costs are doubled.
        kept = [t['policies'] for t in common if t['estimated_cost_r'] <= cap]
        grid = _cost_grid(kept, opportunities=n)
        for scenario, results in grid.items():
            for item in results.values():
                item['delta_vs_all_1r_per_opportunity'] = (
                    item['net_r_per_opportunity'] - costs[scenario]['1R']['mean_net_r']
                    if n else None)
        caps[f'{cap:.2f}'] = {
            'retained_n': len(kept), 'retention_pct': 100 * len(kept) / n if n else None,
            'costs': grid,
        }
    return {
        'model': STRESS_MODEL, 'promotion_allowed': False, 'common_n': n,
        'scope': 'Exploratory matched net R, no strategy selection or portfolio sizing.',
        'cost_method': 'Multiply fees on both sides and exit impact. Preserve entry fill and funding.',
        'cap_method': 'Freeze estimated cost <= cap before shocks. Skipped signals contribute zero '
                      'to net_r_per_opportunity. mean_delta_vs_1r compares retained signals only.',
        'costs': costs, 'cost_caps': caps,
        'by_month': _slices(common, totals, lambda t: datetime.fromtimestamp(
            t['entry_ms'] / 1000, timezone.utc).strftime('%Y-%m')),
        'by_symbol': _slices(common, totals, lambda t: t['symbol']),
        'targets': {
            'scope': 'Fixed targets on the joint unambiguous sample over all eight exits.',
            'common_n': len(target_rows), 'ambiguous_n': total - len(target_rows),
            'costs': _cost_grid(target_rows, policies=_FIXED),
        },
    }


def compare_exits(samples: list[dict]) -> dict:
    """Pair four outcomes per unique signal; reject bad inputs before reporting.

    A sample is {row, bars, funding}. Empty funding means the caller established
    no events (or supplied an explicitly disclosed zero-funding scenario).
    Input path errors fail the comparison rather than silently dropping trades.
    """
    trades, seen, cohort = [], set(), None
    target_rows = []
    for index, sample in enumerate(samples):
        try:
            signal, start, entry, stop, path, funding = _inputs(sample)
            row = sample['row']
            identity = _cohort(row)
            if cohort is not None and identity != cohort:
                raise ValueError('MIXED_EXPERIMENTS')
            cohort = identity
            if signal in seen:
                raise ValueError('DUPLICATE_SIGNAL')
            seen.add(signal)
            # At the observed fill, approximate the two fees and exit impact.
            # Future exit prices and future funding must not determine the band.
            cost = _number(entry * (2 * FEE_RATE + EXIT_SLIPPAGE) / (entry - stop))
            band = BANDS[0] if cost <= .10 else BANDS[1] if cost <= .20 else BANDS[2]
            outcomes = {p: _simulate(p, start, entry, stop, path, funding) for p in POLICIES}
            ambiguous = any(o['execution_ambiguous'] for o in outcomes.values())
            if not ambiguous:
                neighbors = {p: _simulate(p, start, entry, stop, path, funding) for p in _NEIGHBORS}
                if not any(o['execution_ambiguous'] for o in neighbors.values()):
                    target_rows.append({**outcomes, **neighbors})
            trades.append({'signal_id': signal, 'candidate_id': row['candidate_id'],
                           'symbol': row['symbol'], 'entry_ms': start, 'entry_price': entry,
                           'initial_stop': stop, 'estimated_cost_r': cost, 'cost_band': band,
                           'ambiguous': ambiguous,
                           'policies': outcomes})
        except (KeyError, TypeError, AttributeError, ArithmeticError, ValueError) as exc:
            raise ValueError(f'sample[{index}]: {exc}') from exc

    trades.sort(key=lambda t: (t['entry_ms'], t['signal_id']))
    common = [t for t in trades if not t['ambiguous']]
    return {
        'model': MODEL, 'experiment_id': cohort[0] if cohort else None,
        'strategy_version': cohort[1] if cohort else None,
        'scope': 'Matched hypothetical signals, one price R each. No portfolio allocation or NAV.',
        'promotion_allowed': False, 'fee_rate_per_side': FEE_RATE, 'exit_slippage': EXIT_SLIPPAGE,
        'n': len(trades), 'common_n': len(common), 'ambiguous_n': len(trades) - len(common),
        'common': _summary(common), 'all_stop_first': _summary(trades),
        'paired_week_bootstrap': weekly_deltas(common),
        'stress': _stress(common, target_rows, len(trades)),
        'cost_bands': {b: _summary([t for t in common if t['cost_band'] == b]) for b in BANDS},
        'trades': trades,
    }
