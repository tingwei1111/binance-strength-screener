"""Pure V2.20 long exit replays on frozen V2.18 research inputs."""
from __future__ import annotations

from execution_risk import number
from research_accounting import (ACCOUNTING_VERSION, BAR_MS, PARTIAL, Fill, account_fill,
                                 evaluate_exit, fill_in_r, horizon_ms, stress_long_exit,
                                 validated_bars)

ATR_PERIOD = 14
ATR_MULTIPLE = 2
CASH_FIELDS = ('gross_r', 'fees_r', 'exit_slippage_r', 'funding_r', 'net_r')


def _scale_out(one, two):
    """The second half keeps its original stop. Each half pays for its own holding window."""
    legs = []
    for result in (one, two):
        leg = dict(result, fraction=.5)
        for key in CASH_FIELDS:
            if leg[key] is not None:
                leg[key] /= 2
        legs.append(leg)
    bad = next((leg for leg in legs if leg['ambiguous']), None)
    if bad:
        return dict(accounting_version=ACCOUNTING_VERSION, exit_reason='AMBIGUOUS',
                    exit_price=None, exit_ms=bad['exit_ms'], ambiguous=True,
                    ambiguity_reason=bad['ambiguity_reason'], legs=legs,
                    **dict.fromkeys(CASH_FIELDS))
    reason = two['exit_reason']
    if one['exit_reason'] == 'TARGET_1R':
        reason = 'SCALE_1R_' + ('2R' if reason == 'TARGET_2R' else reason)
    return dict(accounting_version=ACCOUNTING_VERSION, exit_reason=reason,
                exit_price=(one['exit_price'] + two['exit_price']) / 2,
                exit_ms=two['exit_ms'], ambiguous=False, ambiguity_reason=None, legs=legs,
                **{key: sum(leg[key] for leg in legs) for key in CASH_FIELDS})


def _true_range(high, low, prior):
    return max(high, prior) - min(low, prior)


def _trail(inputs, warmup):
    """Ratchet only after a complete bar. The stop at the open governs the entire bar."""
    entry_ms = inputs['entry_ms']
    first = entry_ms // BAR_MS * BAR_MS
    end_ms = horizon_ms(entry_ms)
    entry, initial = inputs['entry_price'], inputs['initial_stop']
    risk = entry - initial
    audit = dict(activation_ms=None, stop_updates=[], initial_atr=None, final_stop=float(initial))
    if warmup is None or len(warmup) < ATR_PERIOD + 1:
        return dict(accounting_version=ACCOUNTING_VERSION, exit_reason='UNAVAILABLE', exit_ms=None,
                    exit_price=None, ambiguous=True, ambiguity_reason='atr_warmup_missing',
                    **dict.fromkeys(CASH_FIELDS), **audit)
    if len(warmup) != ATR_PERIOD + 1:
        raise ValueError('INVALID_ATR_WARMUP_LENGTH')
    seed = list(validated_bars(warmup, first - (ATR_PERIOD + 1) * BAR_MS, first))
    atr = sum(_true_range(b[3], b[4], a[5]) for a, b in zip(seed, seed[1:])) / ATR_PERIOD
    audit['initial_atr'] = float(atr)
    previous = seed[-1][5]
    peak, stop = entry, initial
    # Both fixed replays have already checked the complete path through end_ms.
    for at, end, op, high, low, close in validated_bars(inputs['bars'], first, end_ms):
        crosses = audit['activation_ms'] is None and high >= entry + risk
        if ((at < entry_ms and (low <= stop or crosses)) or (low <= stop and crosses)):
            decision = Fill(end, 'AMBIGUOUS', ambiguity=PARTIAL)
            break
        if low <= stop:
            decision = Fill(end, 'TRAILING_STOP' if stop > initial else 'STOP', min(op, stop))
            break
        if end == end_ms:
            decision = Fill(end, 'TIME_24H', close)
            break
        if at >= entry_ms:
            atr = ((ATR_PERIOD - 1) * atr + _true_range(high, low, previous)) / ATR_PERIOD
            peak = max(peak, high)
            if crosses:
                audit['activation_ms'] = end
            proposed = peak - ATR_MULTIPLE * atr
            if audit['activation_ms'] is not None and proposed > stop:
                stop = proposed
                audit['stop_updates'].append(dict(effective_ms=end, peak=float(peak),
                                                  atr=float(atr), stop=float(stop)))
        # An incomplete entry bar contributes only the next bar's prior close.
        previous = close
    else:
        raise ValueError('HORIZON_PENDING')
    audit['final_stop'] = float(stop)
    fill = account_fill(decision, entry_ms=entry_ms, entry=entry, funding=inputs['funding'],
                        symbol=inputs['symbol'])
    return dict(fill_in_r(fill, risk, fill.reason), **audit)


def replay_exits(row, sample, entry_ms, warmup):
    """Score one matched long entry. No reads, market requests or execution side effects."""
    if type(entry_ms) is not int or entry_ms < 0:
        raise ValueError('INVALID_ENTRY_TIME')
    through = sample.get('through_ms')
    if through is not None and (type(through) is not int or through < horizon_ms(entry_ms)):
        raise ValueError('HORIZON_PENDING')
    if sample.get('funding_checked') is not True or len(sample['funding']) >= 1000:
        raise ValueError('UNVERIFIED_OR_TRUNCATED_FUNDING')
    inputs = dict(entry_ms=entry_ms, entry_price=number(row['simulated_entry_price']),
                  initial_stop=number(row['initial_stop']), symbol=row['symbol'],
                  bars=tuple(sample['bars']), funding=tuple(sample['funding']))
    one = evaluate_exit(**inputs, target_r=1)
    two = evaluate_exit(**inputs, target_r=2)
    results = dict(fixed_1r=one, atr_trail=_trail(inputs, warmup), scale_out=_scale_out(one, two))
    for result in results.values():
        result['stress_r'] = None if result['ambiguous'] else stress_long_exit(row, result)[1]
    return results
