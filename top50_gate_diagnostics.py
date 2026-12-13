"""Attribute published Top50 long-screen decisions to the recorded gates."""
from __future__ import annotations

from collections import Counter, defaultdict

from finalize_quality_picks import REASON_LABELS, execution_state


_BASE_FIELDS = ('long_candidate', 'four_hour_uptrend', 'daily_uptrend', 'quality_contract_risk_pass')
_LONG_FACTORS = {
    'alpha_positive': 'ALPHA_NOT_POSITIVE',
    'trend_positive': 'TREND_NOT_POSITIVE',
    'above_ema20': 'PRICE_NOT_ABOVE_EMA20',
    'top_10_percent': 'OUTSIDE_TOP_DECILE',
    'market_regime_not_crash': 'CRASH_REGIME',
}
_CONTRACT_CODES = {
    '合約資料不完整': 'CONTRACT_DATA_INCOMPLETE',
    '現貨成交額不足': 'SPOT_VOLUME_LOW',
    '合約成交額不足': 'FUTURES_VOLUME_LOW',
    '正資金費率過高': 'FUNDING_EVENT_GT_10BPS',
    '疑似軋空擁擠': 'SHORT_SQUEEZE_RISK',
    'spread過寬': 'SPREAD_GT_20BPS',
    '正premium過高': 'PREMIUM_GT_100BPS',
    'ADL高風險': 'ADL_HIGH',
}
_HARD_REASONS = {
    'ADL_HIGH', 'TARGET_DEPTH_INSUFFICIENT', 'SPREAD_GT_20BPS', 'PREMIUM_GT_100BPS',
    'FUNDING_EVENT_GT_10BPS', 'OI_C_SHORT_BUILDUP_BLOCK', 'OI_D_UNCONFIRMED_PULLBACK_BLOCK',
    'OI_PRICE_DATA_UNAVAILABLE', 'PARTIAL_ENRICHMENT', 'SECOND_STAGE_MISSING',
}
_CAUTION_REASONS = {
    'ABS_FUNDING_24H_GT_20BPS', 'ABS_BASIS_GT_50BPS', 'OI_AND_PRICE_ACCELERATION',
    'TARGET_SLIPPAGE_GT_10BPS', 'OI_B_SHORT_SQUEEZE', 'OI_D_HEALTHY_PULLBACK', 'OI_PRICE_NEUTRAL',
}
_POSITIVE_REASONS = {'OI_A_HEALTHY_LONG_BUILDUP'}
_OI_BLOCKS = {'OI_C_SHORT_BUILDUP_BLOCK', 'OI_D_UNCONFIRMED_PULLBACK_BLOCK', 'OI_PRICE_DATA_UNAVAILABLE'}
LABELS = {
    **REASON_LABELS,
    **{value: key for key, value in _CONTRACT_CODES.items() if value not in REASON_LABELS},
    'ALPHA_NOT_POSITIVE': '相對 BTC 的 Alpha 未大於零', 'TREND_NOT_POSITIVE': '趨勢因子未大於零',
    'PRICE_NOT_ABOVE_EMA20': '4H 收盤未站上 EMA20', 'OUTSIDE_TOP_DECILE': '未入全市場強度前 10%',
    'CRASH_REGIME': '市場急跌，多方候選門檻關閉', 'LONG_CANDIDATE_FAILED': '未過多方候選門檻，未記載明細',
    'FOUR_HOUR_TREND_FAILED': '4H 趨勢門檻未過', 'DAILY_TREND_FAILED': '日線趨勢門檻未過',
    'CONTRACT_RISK_FAILED': '第一層合約風險未過，原因未辨明',
    'SECOND_STAGE_MISSING': '第二層缺少該幣資料', 'OI_GATE_BLOCK': 'OI 規則阻擋，未記載象限原因',
    'DERIVATIVE_GATE_BLOCK': '第二層阻擋，未記載可辨識的硬門檻',
}


def _flag(row, field):
    value = row.get(field)
    return value if isinstance(value, bool) else None


def _base_evidence(row):
    gates = {key: _flag(row, key) for key in _BASE_FIELDS}
    blockers = []
    unknown = [key for key, value in gates.items() if value is None]
    detail = {key: _flag(row, key) for key in _LONG_FACTORS}
    if gates['long_candidate'] is False:
        failures = [code for key, code in _LONG_FACTORS.items() if detail[key] is False]
        unknown.extend(key for key in detail if detail[key] is None)
        blockers.extend(failures or ['LONG_CANDIDATE_FAILED'])
    if gates['four_hour_uptrend'] is False:
        blockers.append('FOUR_HOUR_TREND_FAILED')
    if gates['daily_uptrend'] is False:
        blockers.append('DAILY_TREND_FAILED')
    contract_reasons = str(row.get('contract_risk_reasons') or '').split('；')
    unclassified = [code for code in contract_reasons if code and code not in _CONTRACT_CODES]
    if gates['quality_contract_risk_pass'] is False:
        known = [_CONTRACT_CODES[reason] for reason in contract_reasons if reason in _CONTRACT_CODES]
        blockers.extend(known or ['CONTRACT_RISK_FAILED'])
    return {
        'status': 'blocked' if False in gates.values() else 'unknown' if None in gates.values() else 'pass',
        'gates': gates, 'long_factors': detail, 'blockers': sorted(set(blockers)),
        'missing_fields': unknown, 'unclassified_contract_reasons': unclassified,
    }


def _derivative_evidence(record, *, source_available, base_status):
    derivative = record or {}
    state, multiplier, reasons = execution_state(record) if source_available else ('unknown', None, [])
    reasons = set(reasons)
    hard = reasons & _HARD_REASONS
    oi_allowed = _flag(derivative, 'oi_trade_allowed')
    depth_ok = _flag(derivative, 'target_depth_sufficient')
    if oi_allowed is False and not hard.intersection(_OI_BLOCKS):
        hard.add('OI_GATE_BLOCK')
    if depth_ok is False:
        hard.add('TARGET_DEPTH_INSUFFICIENT')
    if state == 'blocked' and not hard:
        hard.add('DERIVATIVE_GATE_BLOCK')
    missing = [key for key in ('oi_trade_allowed', 'target_depth_sufficient', 'data_complete',
                               'crowding_reasons', 'crowding_state', 'crowding_multiplier')
               if derivative.get(key) is None]
    return {
        'status': state, 'effective_multiplier': multiplier,
        'reached_after_base': {'pass': True, 'blocked': False, 'unknown': None}[base_status],
        'record_present': record is not None, 'data_complete': _flag(derivative, 'data_complete'),
        'oi_trade_allowed': oi_allowed, 'oi_quadrant_4h': derivative.get('oi_quadrant_4h'),
        'oi_quadrant_24h': derivative.get('oi_quadrant_24h'),
        'target_notional_usdt': derivative.get('target_notional_usdt'),
        'target_depth_sufficient': depth_ok, 'hard_blockers': sorted(hard),
        'measurements': {key: derivative.get(key) for key in ('adl_risk', 'spread_bps', 'premium_bps',
                         'last_funding_rate_bps', 'funding_24h_bps', 'basis_rate_bps', 'buy_slippage_bps',
                         'sell_slippage_bps', 'depth_observed_utc')},
        'cautions': sorted(reasons & _CAUTION_REASONS), 'positive': sorted(reasons & _POSITIVE_REASONS),
        'unclassified_reasons': sorted(reasons - _HARD_REASONS - _CAUTION_REASONS - _POSITIVE_REASONS),
        'missing_fields': missing,
    }


def _require_run(source, run_id, close, close_field):
    if source.get('execution_id') != run_id or source.get(close_field) != close:
        raise ValueError('Top50 gate diagnostics: input run or signal close mismatch')


def _check_row(row, close):
    if not row.get('symbol') or row.get('signal_bar_close_utc') not in (None, close):
        raise ValueError('Top50 gate diagnostics: invalid symbol or mismatched signal close')


def _reason_counts(rows, group, field):
    return dict(sorted(Counter(code for row in rows for code in row[group][field]).items()))


def build_gate_diagnostics(ranking_payload, derivative_payload, pending_payload=None):
    """Describe the published long screen. A later-stage observation can exist for a base reject."""
    meta = ranking_payload['metadata']
    run_id, close = meta.get('execution_id'), meta.get('signal_bar_close_utc')
    if not run_id or not close:
        raise ValueError('Top50 gate diagnostics: missing ranking identity')
    derivatives = {}
    if derivative_payload is not None:
        _require_run(derivative_payload['metadata'], run_id, close, 'source_signal_bar_close_utc')
        for row in derivative_payload['symbols']:
            _check_row(row, close)
            symbol = row['symbol']
            if symbol in derivatives:
                raise ValueError(f'Duplicate derivative symbol: {symbol}')
            derivatives[symbol] = row
    pending_by_symbol = defaultdict(list)
    if pending_payload is not None:
        _require_run(pending_payload, run_id, close, 'signal_bar_close_utc')
        for row in pending_payload['candidates']:
            if row.get('signal_origin', 'strength') != 'strength':
                continue
            _check_row(row, close)
            pending_by_symbol[row['symbol']].append({
                'status': row.get('status'), 'entry_status': row.get('entry_status'),
                'candidate_id': row.get('candidate_id'), 'last_checked_utc': row.get('last_checked_utc'),
                'timing_reason': (row.get('timing_trigger') or {}).get('reason'),
                'entry_policy_allowed': _flag(row, 'entry_policy_allowed'),
                'why_not': row.get('why_not'), 'last_error': row.get('last_error'),
            })
    rows = []
    seen = set()
    for row in ranking_payload['ranking']:
        rank = int(row.get('strength_rank') or 999999)
        if not 1 <= rank <= 50:
            continue
        _check_row(row, close)
        symbol = row['symbol']
        if symbol in seen:
            raise ValueError(f'Duplicate Top50 ranking symbol: {symbol}')
        seen.add(symbol)
        base = _base_evidence(row)
        derivative = _derivative_evidence(derivatives.get(symbol), source_available=derivative_payload is not None,
                                          base_status=base['status'])
        pending = None if pending_payload is None else pending_by_symbol[symbol]
        rows.append({
            'symbol': symbol, 'strength_rank': rank, 'base': base, 'derivatives': derivative,
            'formal': {key: row.get(key) for key in ('execution_state', 'entry_status', 'quality_long_pick',
                       'quality_long_rank', 'liquidation_safe', 'portfolio_constraint_reasons')},
            'pending': pending,
        })
    rows.sort(key=lambda r: r['strength_rank'])
    after_base = [r for r in rows if r['base']['status'] == 'pass']
    derivative_rows = [r['derivatives'] for r in rows]
    summary = {
        'top50_count': len(rows), 'base_pass_count': len(after_base),
        'base_blocked_count': sum(r['base']['status'] == 'blocked' for r in rows),
        'base_unknown_count': sum(r['base']['status'] == 'unknown' for r in rows),
        'derivative_blocked_count': sum(d['status'] == 'blocked' for d in derivative_rows),
        'derivative_unknown_count': sum(d['status'] == 'unknown' for d in derivative_rows),
        'derivative_blocked_after_base_count': sum(r['derivatives']['status'] == 'blocked' for r in after_base),
        'oi_block_count': sum(d['oi_trade_allowed'] is False for d in derivative_rows),
        'oi_unknown_count': sum(d['oi_trade_allowed'] is None for d in derivative_rows),
        'depth_pass_count': sum(d['target_depth_sufficient'] is True for d in derivative_rows),
        'depth_fail_count': sum(d['target_depth_sufficient'] is False for d in derivative_rows),
        'depth_unknown_count': sum(d['target_depth_sufficient'] is None for d in derivative_rows),
        'base_blocker_counts': _reason_counts(rows, 'base', 'blockers'),
        'derived_blocker_counts': _reason_counts(rows, 'derivatives', 'hard_blockers'),
        'derived_blocker_counts_after_base': _reason_counts(after_base, 'derivatives', 'hard_blockers'),
        'derived_caution_counts': _reason_counts(rows, 'derivatives', 'cautions'),
        'derived_positive_counts': _reason_counts(rows, 'derivatives', 'positive'),
        'multiple_derivative_blockers_count': sum(len(d['hard_blockers']) > 1 for d in derivative_rows),
        'strength_symbols_with_pending_record': None if pending_payload is None else sum(bool(r['pending']) for r in rows),
    }
    return {'schema_version': 1, 'execution_id': run_id, 'signal_bar_close_utc': close,
            'pending_observed_utc': (pending_payload or {}).get('checked_utc') or (pending_payload or {}).get('armed_utc'),
            'scope': 'Top50 published strength long screen', 'summary': summary, 'rows': rows, 'labels': LABELS.copy()}
