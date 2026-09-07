"""Observed screening paths, without fabricating counterfactual returns."""
from collections import Counter


def screening_report(rows, pending):
    armed = {row['symbol'] for row in pending.get('candidates', [])}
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
