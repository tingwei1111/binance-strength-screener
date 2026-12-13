"""Extract fill and safety notifications from one committed Demo service snapshot."""
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
import re

from pipeline_utils import canonical_sha256
from testnet_session_pnl import build_session_pnl
from top50_execution_report import _number, _receipt_evidence


def _utc(value):
    at = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if at.tzinfo is None:
        raise ValueError('fill evidence requires a timezone')
    return at.astimezone(timezone.utc)


def _exchange_time(value):
    if type(value) is int and value > 0:
        return datetime.fromtimestamp(value / 1000, timezone.utc)
    return None


def _safety_time(raw, fallback):
    try:
        return _utc(raw).isoformat()
    except (TypeError, ValueError, OverflowError):
        return fallback


def build_safety_events(status):
    """Return minimal, replayable alerts even when receipt accounting is incomplete."""
    if status.get('mode') != 'testnet' or (status.get('config') or {}).get('mode') != 'testnet':
        return []
    ledger = status.get('ledger') or {}
    if ledger.get('mode') not in (None, 'testnet'):
        return []
    as_of = _utc(status['as_of']).isoformat()
    rows = {row['signal_id']: row for row in ledger.get('entries', [])
            if row.get('mode') == 'testnet' and row.get('signal_id')}
    events = {}

    def add(code, at, sid=None):
        # An unresolved condition may be recorded every tick. Anchor this alert
        # to the trade or service incident, never to the changing heartbeat.
        key = canonical_sha256(['testnet', 'safety-v1', code, sid or at])
        symbol = (rows.get(sid, {}).get('signal') or {}).get('symbol')
        if not isinstance(symbol, str) or not re.fullmatch(r'[A-Z0-9]{1,24}USDT', symbol):
            symbol = None
        events.setdefault(key, dict(kind='safety', event_id=key, code=code,
                                    symbol=symbol, occurred_at=at))

    # Replay durable alerts even if emergency flattening completed before
    # this worker's first poll. A successful lookup retry alone is not an alert.
    for event in ledger.get('events', []):
        if event.get('mode') != 'testnet' or event.get('event_type') != 'PROTECTION_ALERT':
            continue
        code = (event.get('details') or {}).get('reason')
        if code not in ('STOP_UNCONFIRMED', 'POSITION_UNCONFIRMED',
                        'ENTRY_RECEIPT_PENDING', 'CLOSE_PROOF_PENDING'):
            code = 'PROTECTION_ALERT'
        add(code, _safety_time(event.get('created_at'), as_of), event.get('signal_id'))
    for sid, row in rows.items():
        if row.get('position_confirmed_zero') is True:
            continue
        if row.get('status') not in ('OPEN', 'ENTRY_UNKNOWN', 'PROTECTION_FAILED', 'CLOSE_UNKNOWN', 'HALTED'):
            continue
        confirmed = row.get('stop_confirmed', row.get('protection_confirmed'))
        if confirmed is True:
            continue
        quantity = _number(row.get('quantity')) or 0
        if row.get('status') not in ('OPEN', 'PROTECTION_FAILED') and quantity <= 0:
            continue
        add('STOP_UNCONFIRMED', _safety_time(row.get('updated_at'), as_of), sid)
    since = _safety_time(status.get('api_error_since'), None)
    if since:
        add('API_UNAVAILABLE', since)
    halted = _safety_time(status.get('halt_at'), None)
    if status.get('halted') is True and halted:
        add('HALTED', halted)
    return list(events.values())


def _entry_receipt(order, history, symbol):
    """Use the first positive cumulative receipt, even after a later IOC cancellation."""
    request = order['request']
    client_id = order['client_id']
    requested = _number(request.get('quantity'))
    if (request.get('side') != 'BUY' or request.get('symbol') != symbol
            or request.get('newClientOrderId') != client_id or not requested or requested <= 0):
        return None
    receipts = [(event['details']['response'], event['created_at']) for event in history]
    receipts.append((order.get('response'), order['updated_at']))
    first = None
    for response, received_at in receipts:
        if (not isinstance(response, dict) or response.get('symbol') != symbol
                or response.get('clientOrderId') != client_id or response.get('side', 'BUY') != 'BUY'):
            continue
        order_id, _, quantity = _receipt_evidence(response, client_id, symbol)
        if order_id is None or quantity is None or not 0 < quantity <= requested:
            continue
        price = _number(response.get('avgPrice'))
        if not price or price <= 0:
            cost = _number(response.get('cumQuote'))
            price = cost / quantity if cost and cost > 0 else None
        if first is None:
            first = dict(order_id=order_id, quantity=quantity, price=price,
                         at=_exchange_time(response.get('updateTime')) or _utc(received_at),
                         partial=quantity < requested)
        elif first['price'] is None and first['order_id'] == order_id and first['quantity'] == quantity:
            first['price'] = price
        if first['price'] is not None:
            break
    return first


def _exit_ids(orders, symbol):
    owned = set()
    for order in orders:
        request = order['request']
        if request.get('side') != 'SELL' or request.get('symbol') != symbol:
            continue
        response = order.get('response') or {}
        client_id = order['client_id']
        if order['kind'] in ('s', 't'):
            if (request.get('clientAlgoId') != client_id or response.get('clientAlgoId') != client_id
                    or response.get('symbol') != symbol):
                continue
            identifier = str(response.get('actualOrderId') or '')
            if identifier.isascii() and identifier.isdigit() and int(identifier) > 0:
                owned.add(identifier.lstrip('0'))
        elif request.get('newClientOrderId') == client_id and (order['kind'] == 'x' or order['kind'].startswith('x-')):
            identifier, rejected, _ = _receipt_evidence(response, client_id, symbol)
            if identifier and not rejected:
                owned.add(identifier)
    return owned


def _confirmed_close(row, trade, entry_order_id, orders):
    """Tie both sides of the executor's final accounting to this strategy's orders."""
    if trade['accounting_status'] != 'reconciled' or row.get('position_confirmed_zero') is not True:
        return None
    symbol = trade['symbol']
    exits = _exit_ids(orders, symbol)
    bought = sold = Decimal(0)
    sell_times = []
    for fill in row.get('fills', []):
        qty = _number(fill.get('qty'))
        order_id = str(fill.get('orderId'))
        when = _exchange_time(fill.get('time'))
        if fill.get('symbol') != symbol or qty is None or qty <= 0 or when is None:
            return None
        if fill['side'] == 'BUY' and order_id == entry_order_id:
            bought += qty
        elif fill['side'] == 'SELL' and order_id in exits:
            sold += qty
            sell_times.append(when)
        else:
            return None
    if sold and bought == sold == _number(trade['quantity']) and sell_times:
        return max(sell_times)
    return None


def build_fill_events(status):
    """Return ordered, replayable entry/close events. No network or state mutations."""
    config = status.get('config') or {}
    if status.get('mode') != 'testnet' or config.get('mode') != 'testnet' or not config.get('session_started_at'):
        return []
    ledger = status['ledger']
    if ledger.get('mode') != 'testnet':
        return []
    pnl = build_session_pnl(ledger['entries'], started_at=config['session_started_at'],
                            initial_capital_usdt=config['simulated_capital_usdt'])
    rows = {row['signal_id']: row for row in ledger['entries'] if row.get('mode') == 'testnet'}
    orders, history = defaultdict(list), defaultdict(list)
    for order in ledger['orders']:
        if order.get('mode') == 'testnet':
            orders[order['signal_id']].append(order)
    for event in ledger['events']:  # export() returns append-only events in journal order.
        detail = event['details']
        if (event.get('mode') == 'testnet' and event['event_type'] in ('ORDER_PREPARED', 'ORDER_UPDATED')
                and detail.get('kind') == 'entry' and detail.get('response')):
            history[event['signal_id'], detail['client_id']].append(event)

    events, settlements = [], []
    for trade in pnl['trades']:
        sid, symbol = trade['signal_id'], trade['symbol']
        row = rows[sid]
        entry_order = next((order for order in orders[sid] if order['kind'] == 'entry'), None)
        receipt = (_entry_receipt(entry_order, history[sid, entry_order['client_id']], symbol)
                   if entry_order else None)
        # The session ledger owns the realized balance, including reconciled
        # trades whose individual notification lacks sufficient order evidence.
        settled_at = _utc(trade['closed_at']) if trade['accounting_status'] == 'reconciled' else None
        if settled_at is not None:
            settlements.append((settled_at, _utc(trade['claimed_at']), sid, _number(trade['net_pnl_usdt'])))
        if not receipt:
            continue
        common = dict(trade, initial_capital_usdt=pnl['initial_capital_usdt'], balance_usdt=None)
        closed = _confirmed_close(row, trade, receipt['order_id'], orders[sid])
        price = receipt['price']
        if price is None and closed is not None and receipt['quantity'] == _number(trade['quantity']):
            price = _number(trade['entry_fill_vwap'])
        ref = _number(trade['entry_reference_ask'])
        event = dict(common, kind='entry', quantity=str(receipt['quantity']), partial_fill=receipt['partial'],
                     entry_fill_vwap=str(price) if price is not None else None,
                     entry_slippage_usdt=str((price - ref) * receipt['quantity']) if price and ref else None,
                     occurred_at=receipt['at'].isoformat(), time_basis='receipt')
        if closed is not None and closed == settled_at:
            # The order's updateTime can represent a later cancellation. Final
            # exchange fills provide the actual opening time on settled trades.
            event.update(occurred_at=trade['opened_at'], time_basis='fill')
            events.append(dict(common, kind='close', occurred_at=closed.isoformat(), time_basis='fill',
                               partial_fill=False))
        events.append(event)

    balance = Decimal(pnl['initial_capital_usdt'])
    after = {}
    for _, _, sid, net in sorted(settlements):
        balance += net
        after[sid] = str(balance)
    for event in events:
        if event['kind'] == 'close':
            event['balance_usdt'] = after[event['signal_id']]
            event['latest_settled_balance_usdt'] = pnl['settled_balance_usdt']
        event['event_id'] = canonical_sha256(['testnet', pnl['started_at'], event['signal_id'], event['kind']])
    return sorted(events, key=lambda e: (_utc(e['occurred_at']), _utc(e['claimed_at']),
                                         e['signal_id'], e['kind'] == 'close'))
