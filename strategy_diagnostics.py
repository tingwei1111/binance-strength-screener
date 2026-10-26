"""Observed screening paths, without fabricating counterfactual returns."""
from collections import Counter
from datetime import datetime, timezone

from execution_audit import finite, validate_entry_clock
from pipeline_utils import parse_utc


ENTRY_SCREENING_LABELS = {
    'ready': '符合進場條件',
    'waiting': '等待觸發',
    'blocked': '暫不進場',
    'observing': '僅觀察',
}

_WAIT_REASONS = {
    'waiting_timing_trigger': '等待回踩高點突破後回測，或收斂箱頂放量突破',
    'waiting_15m_confirmation': '等待新的 15 分鐘收盤確認',
    'wait_15m_confirmation': '等待新的 15 分鐘收盤確認',
    'waiting_pullback': '等待價格回到計畫進場區間',
    'waiting_entry_zone': '等待價格進入計畫區間',
    'wait_entry_zone': '等待價格進入計畫區間',
    'wait_breakout_level': '等待突破計畫觸發價',
}
_BLOCK_REASONS = {
    'waiting_data': '行情或執行資料不足，等待更新',
    'waiting_liquidity': '深度或滑價未通過',
    'rejected_risk': '風險、數量或保證金檢查未通過',
    'rejected_margin': '保證金檢查未通過',
    'invalid_stop': '停損位置失效',
    'waiting_regime': '市場狀態不允許新增多單',
    'waiting_entry_quality': '現行進場品質條件未通過',
    'waiting_policy_data': '進場政策資料不足，等待更新',
    'waiting_portfolio': '組合剩餘額度不足',
    'waiting_existing_position': '已有同標的候選訊號',
    'execution_check_failed': '執行檢查未通過',
}


def _entry_screening_status(row, *, same_run, now):
    """Describe an entry observation; never grant order or position permission."""
    state = row.get('lifecycle') or {}
    status, entry_status = row.get('status'), row.get('entry_status')
    if not same_run:
        return 'blocked', 'SOURCE_MISMATCH', '監控資料與本輪 4 小時篩選不一致'
    try:
        from strategy_policy import validate_plan_policy
        validate_plan_policy(row)
    except (KeyError, TypeError, ValueError, OverflowError):
        return 'blocked', 'STRATEGY_POLICY_MISMATCH', '計畫版本、期限或風險政策不一致，等待重新建立計畫'
    if status == 'ENTERED' or state.get('entry_state') == 'ENTERED':
        return 'blocked', 'ALREADY_CONFIRMED', '已確認過本輪訊號，等待新的研究觀察'
    if status in {'EXPIRED', 'REJECTED'} or state.get('signal_state') in {'EXPIRED', 'INVALIDATED', 'CLOSED'}:
        return 'blocked', 'TERMINAL_PLAN', '計畫已到期、失效或結束，等待新計畫'
    try:
        expires = parse_utc(row['expires_utc'])
        if now >= expires:
            return 'blocked', 'EXPIRED', '計畫已到期，等待下一輪 4 小時篩選'
        signal_close = parse_utc(row['signal_bar_close_utc'])
        armed = parse_utc(row['armed_utc'])
        if not signal_close < armed <= now:
            raise ValueError('invalid plan clock')
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
        return 'blocked', 'PLAN_DATA_MISSING', '計畫時間資料不完整或異常'
    if row.get('status') == 'OBSERVING' or (row.get('timing_plan') or {}).get('entry_mode') == 'OBSERVE':
        return 'observing', 'MODE_NOT_PREPARED', '所選進場模式尚未準備好，本輪僅觀察，等待新的 4H 計畫'
    low, high, stop = (finite(row.get(k)) for k in ('entry_zone_low', 'entry_zone_high', 'initial_stop'))
    if any(value is None for value in (low, high, stop)) or not high >= low > stop > 0:
        return 'blocked', 'PLAN_PRICE_INVALID', '進場區間或停損資料不完整'
    extension = finite(state.get('extension_in_atr'))
    if state.get('price_condition') == 'EXTENDED' or (extension is not None and extension > 1.5):
        return 'blocked', 'PRICE_EXTENDED', '價格偏離原計畫超過 1.5 ATR，暫不追價'
    if row.get('market_regime_state') not in {'risk_on', 'caution'} or row.get('entry_policy_allowed') is False:
        return 'blocked', 'REGIME_BLOCKED', '市場狀態不允許新增多單或資料不足'
    if row.get('liquidation_safe') is False:
        return 'blocked', 'MARGIN_BLOCKED', '保證金與停損安全距離未通過'
    if row.get('execution_quote_valid') is False:
        return 'blocked', 'QUOTE_UNAVAILABLE', '執行行情無效，等待更新'
    if entry_status in _BLOCK_REASONS:
        return 'blocked', entry_status.upper(), _BLOCK_REASONS[entry_status]
    checked = row.get('last_checked_utc')
    if checked is not None:
        try:
            if not 0 <= (now - parse_utc(checked)).total_seconds() <= 900:
                return 'blocked', 'OBSERVATION_STALE', '15 分鐘監控資料已過時，等待重新檢查'
        except (TypeError, ValueError, AttributeError, OverflowError):
            return 'blocked', 'OBSERVATION_INVALID', '監控時間資料異常'
    if status == 'READY':
        quantity = finite(row.get('recommended_quantity'))
        if (row.get('execution_ready') is not True or row.get('entry_15m_confirmed') is not True
                or row.get('execution_quote_valid') is not True or row.get('entry_policy_allowed') is not True
                or row.get('liquidation_safe') is not True or not quantity or quantity <= 0
                or row.get('last_error') or state.get('entry_state') != 'READY'
                or state.get('signal_state') not in {'ACTIVE', 'WATCH'}):
            return 'blocked', 'READY_EVIDENCE_INCOMPLETE', '進場確認或風控證據不完整，等待重新檢查'
        try:
            validate_entry_clock(row, now)
            confirmed = parse_utc(row['confirmation_bar_close_utc'])
            if not signal_close < confirmed < now or (now - confirmed).total_seconds() > 900:
                raise ValueError('confirmation stale or before signal')
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            return 'blocked', 'READY_EVIDENCE_STALE', '確認或報價已失效，等待新的 15 分鐘檢查'
        try:
            from entry_timing import validate_timing_entry
            validate_timing_entry(row, int(now.timestamp()*1000))
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            return 'blocked', 'TIMING_ZONE_UNVERIFIED', '回測進場區間或確認證據不完整，等待重新檢查'
        return 'ready', 'CONFIRMED_FOR_RESEARCH', '15 分鐘收盤確認與風控資料通過；僅供研究與人工判讀'
    if status == 'PENDING' and entry_status in _WAIT_REASONS:
        from entry_timing import REVISED_PLAN_VERSIONS
        if entry_status == 'waiting_timing_trigger' or (
                (row.get('timing_plan') or {}).get('timing_version') in REVISED_PLAN_VERSIONS
                and (row.get('timing_trigger') or {}).get('ready') is not True):
            from entry_timing import REASON_LABELS
            reason = (row.get('timing_trigger') or {}).get('reason')
            return 'waiting', reason or entry_status.upper(), REASON_LABELS.get(reason, _WAIT_REASONS[entry_status])
        return 'waiting', entry_status.upper(), _WAIT_REASONS[entry_status]
    return 'blocked', 'UNVERIFIED_STATE', '尚無可核對的進場判斷，等待監控更新'


def build_entry_screening(metadata, pending, *, observed_at=None, early_warning=None):
    """Recompute the three-state list at display time, including snapshot expiry."""
    now = observed_at or datetime.now(timezone.utc)
    same_run = (bool(metadata.get('execution_id'))
                and metadata.get('execution_id') == pending.get('execution_id')
                and bool(metadata.get('signal_bar_close_utc'))
                and metadata.get('signal_bar_close_utc') == pending.get('signal_bar_close_utc'))
    metadata_version = (metadata.get('versions') or metadata.get('strategy_versions') or {}).get('strategy_version')
    pending_version = (pending.get('strategy_versions') or {}).get('strategy_version')
    if metadata_version and pending_version and metadata_version != pending_version:
        same_run = False
    entries = []
    for row in pending.get('candidates', []):
        matches = same_run and row.get('signal_bar_close_utc') == pending.get('signal_bar_close_utc')
        try:
            from strategy_policy import validate_plan_policy
            validate_plan_policy(row, expected_strategy_version=pending_version or metadata_version)
            category, reason_code, reason = _entry_screening_status(row, same_run=matches, now=now)
        except (KeyError, TypeError, ValueError, OverflowError):
            category, reason_code, reason = ('blocked', 'STRATEGY_POLICY_MISMATCH',
                                            '計畫版本、期限或風險政策不一致，等待重新建立計畫')
        state = row.get('lifecycle') or {}
        entries.append({
            'strategy_version': (row.get('lifecycle') or {}).get('strategy_version') or row.get('strategy_version'),
            'exit_policy': row.get('exit_policy'),
            'trade_exit_plan': row.get('trade_exit_plan'),
            'simulated_entry_price': row.get('simulated_entry_price'),
            'quote_observed_utc': row.get('quote_observed_utc'),
            'symbol': row.get('symbol'), 'strength_rank': row.get('strength_rank'),
            'status': category, 'label': ENTRY_SCREENING_LABELS[category],
            'reason_code': reason_code, 'reason': reason,
            'source_status': row.get('status'), 'source_entry_status': row.get('entry_status'),
            'signal_origin': row.get('signal_origin', 'strength'),
            'timing_context': row.get('timing_context', {}),
            'timing_trigger': row.get('timing_trigger', {}),
            'timing_plan': row.get('timing_plan', {}),
            'entry_zone_revision': row.get('entry_zone_revision'),
            'support_zone': row.get('support_zone'),
            'rank_tracking': row.get('rank_tracking', {}),
            'trigger_price': (row.get('timing_trigger') or {}).get('trigger_price') or (
                None if row.get('timing_plan') and state.get('entry_mode') == 'PULLBACK' else state.get('breakout_level')),
            'entry_mode': state.get('entry_mode'),
            'last_checked_utc': row.get('last_checked_utc'),
            'confirmation_bar_close_utc': row.get('confirmation_bar_close_utc'),
            'market_event_time': row.get('market_event_time'),
            'expires_utc': row.get('expires_utc'),
            'entry_zone_low': finite(row.get('entry_zone_low')),
            'entry_zone_high': finite(row.get('entry_zone_high')),
            'initial_stop': finite(row.get('initial_stop')),
            'cost_in_r': finite((row.get('entry_costs') or {}).get('cost_in_r')),
        })
    counts = Counter(row['status'] for row in entries)
    report = {
        'schema_version': 1, 'scope': 'entry_candidate_checklist',
        'execution_id': metadata.get('execution_id'),
        'signal_bar_close_utc': metadata.get('signal_bar_close_utc'),
        'as_of_utc': now.isoformat(), 'source_matches': bool(same_run),
        'source_observed_utc': pending.get('checked_utc') or pending.get('armed_utc'),
        'counts': {key: counts[key] for key in ENTRY_SCREENING_LABELS},
        'candidates': entries,
        'performance_validation': '4h_vs_4h_15m_not_validated',
    }
    if early_warning is not None:
        from early_warning import screening
        report['early_warning'] = screening(early_warning, now)
    return report


def screening_report(rows, pending):
    armed = {row['symbol'] for row in pending.get('candidates', []) if row.get('status') != 'OBSERVING'}
    paths = []
    for row in rows:
        if int(row.get('strength_rank') or 999999) > 50:
            continue
        gates = {
            'absolute_strength': row.get('long_candidate'),
            'daily_trend': row.get('daily_uptrend'),
            'four_hour_trend': row.get('four_hour_uptrend'),
            'contract_data': row.get('contract_data_complete'),
            'contract_risk': row.get('quality_contract_risk_pass'),
            'margin': row.get('liquidation_safe'),
            'armed_for_15m': row['symbol'] in armed,
        }
        failures = [key.upper() for key, value in gates.items() if value is False and key != 'armed_for_15m']
        paths.append({'symbol': row['symbol'], 'gates': gates, 'failed_gates': failures,
                      'entry_status': row.get('entry_status'), 'trade_setup': row.get('trade_setup'),
                      'contract_context': row.get('execution_reasons'),
                      'portfolio_context': row.get('portfolio_constraint_reasons')})
    return {'scope': 'current Top 50; null means not evaluated or unavailable',
            'top50_count': len(paths), 'armed_count': len(armed),
            'failed_gate_counts': dict(Counter(reason for row in paths for reason in row['failed_gates'])),
            'paths': paths, 'counterfactual_performance': 'not evaluated; blockers are not evidence of benefit'}
