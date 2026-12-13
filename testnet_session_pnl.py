"""Realized results for one Top50 USD-M demo campaign, from its execution ledger."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

from execution_risk import number


def _utc(value):
    timestamp = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if timestamp.tzinfo is None:
        raise ValueError('session timestamps require a UTC offset')
    return timestamp.astimezone(timezone.utc)


def _positive(value):
    try:
        result = number(value)
    except ValueError:
        return None
    return result if result > 0 else None


def _fill_totals(fills, side):
    """Return quantity and notional from the actual fills on one side."""
    quantity = notional = Decimal('0')
    for fill in fills:
        if fill.get('side') != side:
            continue
        qty, price = _positive(fill.get('qty')), _positive(fill.get('price'))
        if qty is None or price is None:
            return None, None
        quantity += qty
        notional += qty * price
    return (quantity, notional) if quantity else (None, None)


def _trade(row):
    # The order response can establish an entry VWAP before userTrades becomes
    # available. Partial fill histories cannot replace the known full quantity.
    quantity, entry = _positive(row.get('quantity')), _positive(row.get('entry_price'))
    fills = row.get('fills') or []
    bought, buy_notional = _fill_totals(fills, 'BUY')
    sold, sell_notional = _fill_totals(fills, 'SELL')
    reference = _positive(row.get('entry_reference_ask'))
    slip = None
    if quantity and bought == quantity:
        entry = buy_notional / bought
        if reference:
            slip = buy_notional - reference * quantity
    elif reference and quantity and entry:
        slip = (entry - reference) * quantity
    exit_price = sell_notional / sold if quantity and sold == quantity else None
    status = row['status']
    record = {
        'signal_id': row['signal_id'], 'symbol': row['signal']['symbol'],
        'status': status, 'claimed_at': row['created_at'],
        'opened_at': row.get('opened_at'), 'closed_at': row.get('closed_at'),
        'quantity': str(quantity) if quantity is not None else None,
        'entry_fill_vwap': str(entry) if entry is not None else None,
        'exit_fill_vwap': str(exit_price) if exit_price is not None else None,
        'entry_reference_ask': str(reference) if reference is not None else None,
        'entry_slippage_usdt': str(slip) if slip is not None else None,
        'exit_slippage_usdt': None,
        'gross_pnl_usdt': None, 'fees_usdt': None, 'funding_usdt': None,
        'net_pnl_usdt': None, 'accounting_status': 'pending',
    }
    if status in ('REJECTED', 'NO_FILL') and quantity is None:
        record['accounting_status'] = 'no_trade'
    elif status == 'CLOSED' and row.get('accounting_complete') is True:
        try:
            gross, fees, funding, net = (number(row.get(key)) for key in (
                'gross_pnl_usdt', 'fees_usdt', 'funding_usdt', 'net_pnl_usdt'))
        except ValueError:
            return record
        if gross - fees + funding == net:
            record.update(accounting_status='reconciled', gross_pnl_usdt=str(gross),
                          fees_usdt=str(fees), funding_usdt=str(funding), net_pnl_usdt=str(net))
    return record


def build_session_pnl(entries, *, started_at, initial_capital_usdt):
    """Aggregate session claims once from one consistent testnet ledger snapshot.

    Only reconciled round trips contribute to the settled balance. Unknown or
    still-open trades withhold a final balance. Demo account deposits, manual
    orders, smoke tests and claims before the fixed boundary are outside scope.
    """
    start = _utc(started_at)
    initial = number(initial_capital_usdt)
    if initial <= 0:
        raise ValueError('simulated capital must be positive')
    trades = []
    for row in entries:
        signal = row.get('signal') or {}
        if (row.get('mode') == 'testnet' and signal.get('source') == 'screener'
                and not signal.get('test_only') and _utc(row['created_at']) >= start):
            trades.append(_trade(row))
    reconciled = [trade for trade in trades if trade['accounting_status'] == 'reconciled']
    pending = sum(trade['accounting_status'] == 'pending' for trade in trades)
    totals = {key: sum((number(trade[key]) for trade in reconciled), Decimal('0'))
              for key in ('gross_pnl_usdt', 'fees_usdt', 'funding_usdt', 'net_pnl_usdt')}
    settled_balance = initial + totals['net_pnl_usdt']
    measured_slippage = [number(trade['entry_slippage_usdt']) for trade in reconciled
                         if trade['entry_slippage_usdt'] is not None]
    return {
        'schema_version': 1, 'mode': 'testnet', 'started_at': start.isoformat(),
        'initial_capital_usdt': str(initial), 'reconciled_trade_count': len(reconciled),
        'open_trade_count': sum(trade['status'] == 'OPEN' for trade in trades),
        'unsettled_count': pending,
        'no_trade_count': sum(trade['accounting_status'] == 'no_trade' for trade in trades),
        'settled_gross_pnl_usdt': str(totals['gross_pnl_usdt']),
        'settled_fees_usdt': str(totals['fees_usdt']),
        'settled_funding_usdt': str(totals['funding_usdt']),
        'entry_slippage_measured_trade_count': len(measured_slippage),
        'settled_entry_slippage_usdt': (str(sum(measured_slippage, Decimal('0')))
                                       if reconciled and len(measured_slippage) == len(reconciled) else None),
        'settled_net_pnl_usdt': str(totals['net_pnl_usdt']),
        'settled_balance_usdt': str(settled_balance),
        'net_pnl_usdt': None if pending else str(totals['net_pnl_usdt']),
        'realized_balance_usdt': None if pending else str(settled_balance),
        'valuation': 'closed_reconciled_demo_fills_only',
        'slippage_basis': ('Actual execution prices include entry and exit slippage. '
                           'Entry attribution is signed against the last accepted demo ask. '
                           'An independent exit quote is unavailable. '
                           'Attribution is never deducted again.'),
        'trades': trades,
    }
