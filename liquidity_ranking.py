"""Research-only comparison of full-universe and liquid-universe rankings.

The production rank, eligibility and policy are never modified. Both comparison
universes use the same raw factors, fixed weights, median/MAD normalization,
clipping, unbounded tie-break and inclusive percentile rule. Membership changes
are not performance evidence and do not establish fresh execution eligibility.
"""
from __future__ import annotations

import math
import statistics
from typing import Any, Mapping, Sequence


SCHEMA = 'liquidity-ranking-comparison-v1'
FACTORS = ('alpha_raw', 'trend_raw', 'volume_confirmation_raw')
INDEPENDENT_GATES = ('alpha_positive', 'trend_positive', 'above_ema20',
                     'market_regime_not_crash', 'four_hour_uptrend', 'daily_uptrend',
                     'contract_data_complete', 'quality_contract_risk_pass')
DEFAULT_MIN_SPOT_VOLUME = 1_000_000.0
DEFAULT_MIN_FUTURES_VOLUME = 5_000_000.0


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _raw_factors(row: Mapping[str, Any], explicit: Mapping | None) -> tuple[dict[str, float], str]:
    symbol = row['symbol']
    if explicit is not None:
        source, precision = explicit.get(symbol), 'exact_explicit'
    elif 'ranking_raw_factors' in row:
        source, precision = row['ranking_raw_factors'], 'exact_embedded'
    elif all(key in row for key in FACTORS):
        source, precision = row, 'exact_row'
    else:
        alpha = _finite(row.get('alpha_raw_pct'))
        trend = _finite(row.get('trend_raw_pct'))
        volume = _finite(row.get('volume_confirmation_raw'))
        if alpha is None or alpha <= -100 or trend is None or trend <= -100 or volume is None:
            raise ValueError(f'INVALID_FORMATTED_RANKING_FACTORS:{symbol}')
        return {'alpha_raw': math.log1p(alpha / 100),
                'trend_raw': math.log1p(trend / 100),
                'volume_confirmation_raw': volume}, 'reconstructed_formatted'
    if not isinstance(source, Mapping):
        raise ValueError(f'MISSING_EXACT_RANKING_FACTORS:{symbol}')
    values = {key: _finite(source.get(key)) for key in FACTORS}
    if any(value is None for value in values.values()):
        raise ValueError(f'INVALID_EXACT_RANKING_FACTORS:{symbol}')
    return values, precision


def _normalization(values: list[float]) -> tuple[list[float], dict[str, Any]]:
    center = statistics.median(values)
    mad = statistics.median(abs(value - center) for value in values)
    scale = 1.4826 * mad
    fallback = None
    if scale <= 1e-12:
        scale = statistics.pstdev(values)
        fallback = 'population_std_with_median_center'
        if not scale:
            scale, fallback = 1.0, 'unit_scale_with_median_center'
    if not math.isfinite(scale) or scale <= 0:
        raise ValueError('INVALID_FACTOR_NORMALIZATION_SCALE')
    scores = [(value - center) / scale for value in values]
    if not all(math.isfinite(score) for score in scores):
        raise ValueError('NONFINITE_NORMALIZED_FACTOR')
    return scores, {'median': center, 'mad': mad, 'scale': scale,
                    'fallback': fallback, 'clipped_count': sum(abs(score) > 4 for score in scores)}


def _percentile(rank: int, count: int) -> float:
    return 100.0 if count == 1 else 100.0 * (count - rank) / (count - 1)


def _rank(symbols: list[str], factors: Mapping[str, Mapping[str, float]]) -> tuple[dict, dict]:
    if not symbols:
        return {}, {}
    tails, diagnostics = {}, {}
    for factor in FACTORS:
        tails[factor], diagnostics[factor] = _normalization([factors[symbol][factor] for symbol in symbols])
    ranked = []
    for index, symbol in enumerate(symbols):
        alpha, trend, volume = (tails[key][index] for key in FACTORS)
        clipped = [max(-4.0, min(4.0, value)) for value in (alpha, trend, volume)]
        score = 0.50 * clipped[0] + 0.35 * clipped[1] + 0.15 * clipped[2]
        tail = 0.50 * alpha + 0.35 * trend + 0.15 * volume
        ranked.append((symbol, score, tail))
    ranked.sort(key=lambda item: (-item[1], -item[2], item[0]))
    return {symbol: {'rank': rank, 'score': score, 'tiebreak_score': tail,
                     'percentile': _percentile(rank, len(ranked)),
                     'top10': _percentile(rank, len(ranked)) >= 90.0}
            for rank, (symbol, score, tail) in enumerate(ranked, 1)}, diagnostics


def compare_liquidity_ranking(
        rows: Sequence[Mapping[str, Any]], *,
        raw_factors: Mapping[str, Mapping[str, float]] | None = None,
        min_spot_volume: float = DEFAULT_MIN_SPOT_VOLUME,
        min_futures_volume: float = DEFAULT_MIN_FUTURES_VOLUME) -> dict[str, Any]:
    """Return separate research metadata/rows; never mutate production rows.

    Exact factors supplied by symbol take precedence, then ranking_raw_factors
    embedded in new outputs. Older outputs reconstruct log factors from rounded
    percent fields; that limitation is carried into the result. A subset's top
    decile uses its own size (113 symbols yields 12), not backfilling 36 slots.
    """
    spot_min, futures_min = _finite(min_spot_volume), _finite(min_futures_volume)
    if spot_min is None or futures_min is None or min(spot_min, futures_min) < 0:
        raise ValueError('INVALID_LIQUIDITY_THRESHOLDS')
    if raw_factors is not None and not isinstance(raw_factors, Mapping):
        raise ValueError('INVALID_EXPLICIT_RANKING_FACTORS')
    by_symbol = {}
    for row in rows:
        if not isinstance(row, Mapping) or not isinstance(row.get('symbol'), str) or not row['symbol']:
            raise ValueError('INVALID_RANKING_SYMBOL')
        if row['symbol'] in by_symbol:
            raise ValueError('DUPLICATE_RANKING_SYMBOL')
        by_symbol[row['symbol']] = row
    symbols = sorted(by_symbol)
    factors, precision, eligible, rejected = {}, {}, [], {}
    for symbol in symbols:
        row = by_symbol[symbol]
        factors[symbol], precision[symbol] = _raw_factors(row, raw_factors)
        reasons = []
        for field, minimum, label in (
                ('spot_quote_volume_24h_usdt', spot_min, 'spot'),
                ('futures_quote_volume_24h_usdt', futures_min, 'futures')):
            value = _finite(row.get(field))
            if value is None or value < 0:
                reasons.append(label + '_volume_missing_or_invalid')
            elif value < minimum:
                reasons.append(label + '_volume_below_threshold')
        if reasons:
            rejected[symbol] = reasons
        else:
            eligible.append(symbol)
    full, full_stats = _rank(symbols, factors)
    liquid, liquid_stats = _rank(eligible, factors)
    has_original = any('strength_rank' in row for row in rows)
    if has_original:
        ranks = [_finite(row.get('strength_rank')) for row in rows]
        if (any(rank is None or not rank.is_integer() for rank in ranks)
                or set(ranks) != set(range(1, len(rows) + 1))):
            raise ValueError('INVALID_OR_INCOMPLETE_ORIGINAL_RANKS')
    output = []
    for symbol in symbols:
        row, base, alt = by_symbol[symbol], full[symbol], liquid.get(symbol)
        original_rank = int(row['strength_rank']) if has_original else base['rank']
        original_top = _percentile(original_rank, len(rows)) >= 90.0
        missing = [gate for gate in INDEPENDENT_GATES if type(row.get(gate)) is not bool]
        failed = [gate for gate in INDEPENDENT_GATES if row.get(gate) is not True]
        liquid_top = bool(alt and alt['top10'])
        output.append({
            'symbol': symbol, 'factor_precision': precision[symbol],
            'original_strength_rank': original_rank,
            'original_top10': original_top,
            'liquidity_pass': symbol in liquid, 'liquidity_failure_reasons': rejected.get(symbol, []),
            'full_rank': base['rank'], 'full_score': base['score'],
            'full_tiebreak_score': base['tiebreak_score'], 'full_percentile': base['percentile'],
            'liquid_rank': alt['rank'] if alt else None,
            'liquid_score': alt['score'] if alt else None,
            'liquid_tiebreak_score': alt['tiebreak_score'] if alt else None,
            'liquid_percentile': alt['percentile'] if alt else None,
            'liquid_top10': liquid_top,
            'entered_liquid_top10': liquid_top and not original_top,
            'left_original_top10': original_top and not liquid_top,
            'passes_recorded_independent_gates': not failed,
            'failed_independent_gates': failed, 'missing_independent_gates': missing,
            'potential_candidate_after_rerank': liquid_top and not failed,
        })
    output.sort(key=lambda row: row['original_strength_rank'])
    approximated = any(value == 'reconstructed_formatted' for value in precision.values())
    metadata = {
        'schema_version': SCHEMA, 'research_only': True, 'active_ranking_unchanged': True,
        'status': 'empty_universe' if not rows else 'no_liquid_symbols' if not eligible else 'compared',
        'input_count': len(rows), 'liquidity_eligible_count': len(eligible),
        'liquidity_ineligible_count': len(rejected),
        'liquidity_thresholds': {'spot_quote_volume_24h_usdt': spot_min,
                                 'futures_quote_volume_24h_usdt': futures_min,
                                 'comparison': 'greater_than_or_equal; missing/invalid fails closed'},
        'weights': {'alpha': 0.50, 'trend': 0.35, 'volume_confirmation': 0.15},
        'normalization': 'median/(1.4826*MAD); scale<=1e-12 uses population std, retaining median center; zero std uses 1',
        'clipping': [-4, 4], 'tie_break': 'same weighted unbounded normalized factors, then symbol',
        'top10_rule': '100*(count-rank)/(count-1)>=90; count=1 gives 100; use each population count',
        'original_rank_source': 'recorded_strength_rank' if has_original else 'full_population_recomputed',
        'factor_precision': 'reconstructed_formatted' if approximated and all(value == 'reconstructed_formatted' for value in precision.values())
                            else 'mixed_exact_and_formatted' if approximated else 'exact_raw',
        'formatted_factor_limitations': ['Older alpha_raw_pct and trend_raw_pct were rounded to four decimals before log1p reconstruction; volume_confirmation_raw was rounded to six decimals.',
                                         'Full-population rerank can therefore differ from the original exact-raw ranking.'] if approximated else [],
        'full_population_factor_stats': full_stats, 'liquid_population_factor_stats': liquid_stats,
        'full_recompute_rank_mismatch_count': sum(row['original_strength_rank'] != row['full_rank'] for row in output),
        'original_top10_count': sum(row['original_top10'] for row in output),
        'original_top10_illiquid_count': sum(row['original_top10'] and not row['liquidity_pass'] for row in output),
        'liquid_top10_count': sum(row['liquid_top10'] for row in output),
        'original_top10_liquid_passing_recorded_gates_count': sum(row['original_top10'] and row['liquidity_pass'] and row['passes_recorded_independent_gates'] for row in output),
        'liquid_top10_passing_recorded_gates_count': sum(row['potential_candidate_after_rerank'] for row in output),
        'entered_liquid_top10_symbols': [row['symbol'] for row in output if row['entered_liquid_top10']],
        'left_original_top10_symbols': [row['symbol'] for row in output if row['left_original_top10']],
        'recorded_independent_gates': list(INDEPENDENT_GATES),
        'limitations': ['This is a fixed-snapshot membership comparison, not a return, win-rate or performance backtest.',
                       'A smaller liquid universe keeps its own top decile; it does not backfill the original top-decile count.',
                       'Recorded independent gates are held fixed; missing gates fail closed.',
                       'Original long_candidate, execution_state and execution_ready depend on the original ranking, so they are not reused as independent gates.',
                       'Potential candidates still require second-stage contract checks and fresh 15m, quote, depth, risk and entry validation; no orders or policy promotion occur.'],
    }
    return {'metadata': metadata, 'rows': output}
