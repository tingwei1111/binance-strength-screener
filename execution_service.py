#!/usr/bin/env python3
"""Single-writer, demo-only USD-M execution service. No live trading mode exists.

The screener remains the sole signal authority. Grok reads this service's JSON
report; chat messages are never accepted as executable orders.
"""
from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN, ROUND_UP, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import time

from execution_ledger import ExecutionLedger
from execution_signals import SUPPORTED_STRATEGY_VERSIONS
from execution_risk import (MARGIN_RESERVE, RiskPolicy, POLICY_VERSION as RISK_POLICY_VERSION,
                            stop_compatibility, size_limits, risk_policy_digest)
from pipeline_utils import atomic_write_json, exclusive_lock, PipelineBusyError

ROOT = Path(__file__).resolve().parent
ACTIVE = ('CLAIMED', 'ENTRY_UNKNOWN', 'OPEN', 'PROTECTION_FAILED', 'CLOSE_UNKNOWN',
          'HALTED', 'AMBIGUOUS', 'UNKNOWN')
TESTNET_CONFIRM_SECONDS = 1.5
TESTNET_RECHECK_DELAYS = (0.12, 0.25)
ALGO_TERMINAL = ('CANCELED', 'FINISHED', 'REJECTED', 'EXPIRED')
ENTRY_TERMINAL = ('FILLED', 'CANCELED', 'REJECTED', 'EXPIRED', 'EXPIRED_IN_MATCH')


def utcnow():
    return datetime.now(timezone.utc)


def stamp(value):
    return value.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')


def instant(value):
    result = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if result.tzinfo is None:
        raise ValueError('timestamp must include timezone')
    return result.astimezone(timezone.utc)


def number(value):
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError):
        raise ValueError('invalid numeric field') from None
    if not result.is_finite():
        raise ValueError('nonfinite numeric field')
    return result


def decimal_text(value):
    return format(number(value), 'f')


def spread_bps(best_ask, best_bid):
    return (best_ask - best_bid) / best_ask * 10000


def rounded(value, step, up=False):
    step = number(step)
    if step <= 0:
        raise ValueError('invalid exchange increment')
    return (number(value) / step).to_integral_value(rounding=ROUND_UP if up else ROUND_DOWN) * step


def client_id(mode, signal_id, kind):
    return ('p50' if mode == 'paper' else 't50') + '-' + hashlib.sha256(
        signal_id.encode()).hexdigest()[:24] + '-' + kind


@dataclass(frozen=True)
class Config:
    mode: str = 'paper'
    enabled: bool = False
    submit_orders: bool = False
    leverage: int = 10
    margin_type: str = 'ISOLATED'
    max_margin_usdt: str = '100'
    max_notional_usdt: str = '1000'
    max_risk_usdt: str = '5'
    max_daily_loss_usdt: str = '20'
    max_open_positions: int = 1
    max_signal_age_seconds: int = 90
    max_quote_age_seconds: int = 10
    max_spread_bps: str = '20'
    max_slippage_bps: str = '20'
    fee_bps: str = '5'
    poll_seconds: int = 5
    simulated_capital_usdt: str | None = None
    session_started_at: str | None = None

    def validate(self):
        if self.mode not in ('paper', 'testnet'):
            raise ValueError('only paper/testnet modes are supported')
        if type(self.enabled) is not bool or type(self.submit_orders) is not bool:
            raise ValueError('flags must be booleans')
        # 20x is permitted only on the Binance USD-M Demo testnet; paper stays 1..10.
        max_leverage = 20 if self.mode == 'testnet' else 10
        if type(self.leverage) is not int or not 1 <= self.leverage <= max_leverage:
            raise ValueError(f'demo leverage must be 1..{max_leverage}')
        if self.margin_type not in ('ISOLATED', 'CROSSED'):
            raise ValueError('margin_type must be ISOLATED or CROSSED')
        if type(self.max_open_positions) is not int or self.max_open_positions != 1:
            raise ValueError('initial demo service permits one position at a time')
        for field in ('max_margin_usdt', 'max_notional_usdt', 'max_risk_usdt',
                      'max_daily_loss_usdt', 'max_spread_bps', 'max_slippage_bps', 'fee_bps'):
            if number(getattr(self, field)) <= 0:
                raise ValueError('risk limits must be positive')
        if not 1 <= self.max_signal_age_seconds <= 90 or not 1 <= self.max_quote_age_seconds <= 10:
            raise ValueError('freshness limits exceed safety bounds')
        if not 2 <= self.poll_seconds <= 30:
            raise ValueError('poll_seconds must be 2..30')
        if self.mode == 'paper' and self.submit_orders:
            raise ValueError('paper mode cannot submit orders')
        if self.simulated_capital_usdt is not None or self.session_started_at is not None:
            if (self.mode != 'testnet' or self.simulated_capital_usdt is None
                    or self.session_started_at is None or number(self.simulated_capital_usdt) <= 0):
                raise ValueError('testnet session requires a starting balance and start time')
            instant(self.session_started_at)
        return self

    @classmethod
    def read(cls, path):
        return cls(**json.loads(Path(path).read_text())).validate()


class GuardError(ValueError):
    def __init__(self, reason, *, diagnostics=None):
        super().__init__(reason)
        self.diagnostics = diagnostics


class ExecutionService:
    ledger_class = ExecutionLedger
    supported_strategy_versions = SUPPORTED_STRATEGY_VERSIONS

    def __init__(self, directory, client, config=None, clock=utcnow):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.client = client
        self.config = (config or Config()).validate()
        self.clock = clock
        self.ledger = self.ledger_class(self.directory / 'ledger.sqlite3')
        self.halt_path = self.directory / 'halt.json'
        self._metadata = None
        self._metadata_at = None
        self.api_error_since = None
        self._account_checked = False

    @property
    def mode(self):
        return self.config.mode

    def _uses_exchange_orders(self):
        return self.mode == 'testnet'

    def _client_id(self, sid, kind):
        return client_id(self.mode, sid, kind)

    def _market_source(self):
        return 'binance_usdm_testnet'

    def _confirm_settings(self, symbol, leverage):
        if int(leverage['leverage']) != self.config.leverage:
            raise GuardError('LEVERAGE_NOT_CONFIRMED')

    def _validate_order_response(self, sid, kind, response):
        if self.mode == 'testnet' and (kind == 'entry' or kind == 'x' or kind.startswith('x-')):
            order = self._order(sid, kind)
            if not order or not isinstance(response, dict):
                raise GuardError('ORDER_RECEIPT_INVALID')
            previous = (order.get('response') or {}).get('orderId')
            remote = str(response.get('orderId', ''))
            if (not remote.isdecimal() or int(remote) <= 0
                    or (previous is not None and remote != str(previous))
                    or response.get('clientOrderId') != order['client_id']
                    or any(response.get(k) != order['request'][k] for k in ('symbol', 'side', 'positionSide'))):
                raise GuardError('ORDER_RECEIPT_MISMATCH')
            return
        if self.mode != 'testnet' or kind not in ('s', 't'):
            return
        order = self._order(sid, kind)
        if not order or not isinstance(response, dict):
            raise GuardError('PROTECTION_RECEIPT_INVALID')
        request = order['request']
        remote = str(response.get('algoId', ''))
        previous = order.get('response') or {}
        if (not remote.isdecimal() or int(remote) <= 0
                or (previous and remote != str(previous.get('algoId')))
                or response.get('clientAlgoId') != order['client_id']
                or response.get('symbol') != request['symbol']
                or response.get('side') != request['side']
                or response.get('positionSide') != request['positionSide']
                or response.get('orderType', response.get('type')) != request['type']):
            raise GuardError('PROTECTION_RECEIPT_MISMATCH')

    def _validate_algo_cancel_response(self, sid, kind, response):
        """Cancellation ACKs can omit order details; subsequent query is authoritative."""

    def _validate_position_settings(self, symbol, position):
        expected = {'ISOLATED': 'isolated', 'CROSSED': 'cross'}[self.config.margin_type]
        if str(position.get('marginType', 'isolated')).lower() != expected:
            raise GuardError('POSITION_MARGIN_MISMATCH')

    def _close_quantity_matches(self, row, quantity, expected):
        return 0 <= quantity <= expected

    def _refresh_owned_order_fills(self, sid, *, for_close=False):
        """Optional receipt refresh before attributing a position to this signal."""

    def _protection_expected_quantity(self, row):
        return number(row['plan']['quantity']) if row.get('entry_cancel_pending') else number(row['quantity'])

    def _validate_accounting_records(self, sid, trades, income):
        """Optional source identity checks before calculating settled PnL."""

    def halt(self, reason, signal_id=None):
        atomic_write_json(self.halt_path, {'reason': reason, 'signal_id': signal_id,
                                         'at': stamp(self.clock()), 'new_entries_blocked': True})

    def _alert(self, sid, reason):
        if self.mode != 'testnet':
            return
        if not self.halt_path.exists():
            self.halt(reason, sid)
        if self.ledger.get(self.mode, sid).get('safety_alert') != reason:
            self.ledger.event(self.mode, sid, 'PROTECTION_ALERT', {'reason': reason})
            self.ledger.update(self.mode, sid, safety_alert=reason)

    def _api_failed(self, exc):
        if self.mode == 'testnet' and not isinstance(exc, GuardError):
            self.api_error_since = self.api_error_since or stamp(self.clock())

    def _check_entry_enabled(self):
        if self.halt_path.exists():
            raise GuardError('SERVICE_HALTED')
        if self.mode == 'testnet' and self.api_error_since:
            raise GuardError('EXCHANGE_API_UNAVAILABLE')

    def _age(self, value, limit, label):
        age = (self.clock() - instant(value)).total_seconds()
        if age < -2 or age > limit:
            raise GuardError(label + '_STALE_OR_FUTURE')

    def _signal_fresh(self, signal):
        self._age(signal['observed_at'], self.config.max_signal_age_seconds, 'SIGNAL')
        if instant(signal['expires_at']) <= self.clock():
            raise GuardError('SIGNAL_EXPIRED')
        self._age(signal['confirmation_at'], 900, 'CONFIRMATION')

    def _submission_gate(self, signal, plan):
        # Account/settings requests can consume the entire signal lifetime.
        # Fetch depth again, then validate freshness immediately before intent.
        _, _, asks, _ = self.market(signal['symbol'])
        self._signal_fresh(signal)
        ask, limit = asks[0][0], number(plan['limit_price'])
        slip = min(number(self.config.max_slippage_bps),
                   number(signal.get('max_entry_slippage_bps', '20')))
        if not number(signal['entry_low']) <= ask <= min(number(signal['entry_high']), limit):
            raise GuardError('PRICE_MOVED_BEFORE_SUBMISSION')
        if limit > ask*(1+slip/10000):
            raise GuardError('SLIPPAGE_CHANGED_BEFORE_SUBMISSION')
        if sum((q for p, q in asks if p <= limit), Decimal('0')) < number(plan['quantity']):
            raise GuardError('DEPTH_CHANGED_BEFORE_SUBMISSION')
        return ask

    def _session_pnl(self, entries):
        from testnet_session_pnl import build_session_pnl
        return build_session_pnl(entries, started_at=self.config.session_started_at,
                                 initial_capital_usdt=self.config.simulated_capital_usdt)

    def market(self, symbol):
        now = self.clock()
        if self._metadata is None or (now - self._metadata_at).total_seconds() > 300:
            self._metadata = self.client.exchange_info()
            self._metadata_at = now
        info = next((s for s in self._metadata['symbols'] if s['symbol'] == symbol), None)
        if (not info or info.get('status') != 'TRADING' or info.get('contractType') != 'PERPETUAL'
                or info.get('quoteAsset') != 'USDT' or info.get('marginAsset') != 'USDT'):
            raise GuardError('SYMBOL_UNAVAILABLE_ON_TESTNET')
        filters = {x['filterType']: x for x in info['filters']}
        depth = self.client.depth(symbol, limit=20)
        event = depth.get('T', depth.get('E'))
        if event is None:
            raise GuardError('DEPTH_TIMESTAMP_MISSING')
        self._age(stamp(datetime.fromtimestamp(int(event)/1000, timezone.utc)),
                  self.config.max_quote_age_seconds, 'DEPTH')
        asks = [(number(p), number(q)) for p, q in depth['asks']]
        bids = [(number(p), number(q)) for p, q in depth['bids']]
        if (not asks or not bids or any(p <= 0 or q <= 0 for p, q in asks + bids)
                or asks != sorted(asks) or bids != sorted(bids, reverse=True)
                or bids[0][0] >= asks[0][0]):
            raise GuardError('INVALID_DEPTH')
        spread = spread_bps(asks[0][0], bids[0][0])
        if spread > number(self.config.max_spread_bps):
            raise GuardError('SPREAD_LIMIT', diagnostics={
                'reason': 'SPREAD_LIMIT', 'spread_bps': decimal_text(spread),
                'max_spread_bps': self.config.max_spread_bps, 'can_authorize_execution': False})
        return info, filters, asks, bids

    def plan(self, signal, *, allow_smoke=False):
        c = self.config
        if signal.get('side') != 'BUY':
            raise GuardError('ONLY_LONG_SIGNALS_SUPPORTED')
        if signal.get('test_only') or signal.get('source') == 'smoke':
            if not allow_smoke or self.mode != 'testnet':
                raise GuardError('TEST_SIGNAL_NOT_ALLOWED')
        elif (signal.get('source') != 'screener'
              or signal.get('strategy_version') not in self.supported_strategy_versions):
            raise GuardError('UNSUPPORTED_SIGNAL_SOURCE_OR_POLICY')
        self._signal_fresh(signal)
        if signal.get('market_regime_state') == 'crash':
            raise GuardError('MARKET_CRASH')
        if self.ledger.list(self.mode, ACTIVE):
            raise GuardError('POSITION_OR_UNCERTAINTY_LIMIT')
        self._check_entry_enabled()
        session = self.mode == 'testnet' and c.session_started_at is not None
        if session and instant(signal['observed_at']) < instant(c.session_started_at):
            raise GuardError('SIGNAL_BEFORE_TESTNET_SESSION')
        today = self.clock().date()
        daily = Decimal('0')
        for row in self.ledger.list(self.mode, ('CLOSED',)):
            if session and (instant(row['created_at']) < instant(c.session_started_at)
                            or row['signal'].get('source') != 'screener' or row['signal'].get('test_only')):
                continue
            if instant(row['closed_at']).date() == today:
                if row.get('net_pnl_usdt') is None:
                    raise GuardError('PNL_NOT_RECONCILED')
                daily += number(row['net_pnl_usdt'])
        if daily <= -number(c.max_daily_loss_usdt):
            raise GuardError('DAILY_LOSS_LIMIT')
        _, filters, asks, bids = self.market(signal['symbol'])
        tick = number(filters['PRICE_FILTER']['tickSize'])
        lot = filters['LOT_SIZE']
        ask = asks[0][0]
        low, high = number(signal['entry_low']), number(signal['entry_high'])
        if not low <= ask <= high:
            raise GuardError('TESTNET_PRICE_OUTSIDE_ENTRY_ZONE')
        slippage = min(number(c.max_slippage_bps), number(signal.get('max_entry_slippage_bps', '20')))
        limit = rounded(min(high, ask*(1+slippage/10000)), tick)
        stop = rounded(signal['stop_price'], tick)
        if not 0 < stop < ask <= limit:
            raise GuardError('INVALID_STOP_OR_ENTRY')
        # Conservative pre-fill bound. Actual liquidation is checked again
        # from positionRisk; this estimate is never presented as an exchange value.
        compatibility = stop_compatibility(limit, stop, c.leverage)
        if not compatibility['stop_rule_pass']:
            compatibility.update(spread_bps=decimal_text(spread_bps(ask, bids[0][0])),
                                 max_spread_bps=c.max_spread_bps)
            raise GuardError('STOP_TOO_FAR_FOR_LEVERAGE', diagnostics=compatibility)
        policy = RiskPolicy.from_mapping(asdict(c))
        if session:
            balance = self._session_pnl(self.ledger.list(self.mode))['realized_balance_usdt']
            if balance is None:
                raise GuardError('TESTNET_SESSION_PNL_NOT_RECONCILED')
            if number(balance) <= 0:
                raise GuardError('TESTNET_SESSION_CAPITAL_EXHAUSTED')
            policy = policy.for_session_balance(balance)
        sizing = size_limits(limit, stop, policy=policy,
                             signal_quantity=signal['quantity'], signal_risk_usdt=signal['max_risk_usdt'],
                             signal_notional_usdt=signal['max_notional_usdt'])
        risk_unit = sizing['risk_unit']
        quantity = rounded(sizing['quantity_unrounded'], lot['stepSize'])
        if not number(lot['minQty']) <= quantity <= number(lot['maxQty']):
            raise GuardError('QUANTITY_FILTER')
        minimum = number(filters.get('MIN_NOTIONAL', {}).get('notional', '0'))
        if quantity*ask < minimum:
            raise GuardError('MIN_NOTIONAL')
        remaining, cost = quantity, Decimal('0')
        for price, volume in asks:
            if price > limit:
                break
            taken = min(volume, remaining)
            cost += taken*price
            remaining -= taken
            if remaining <= 0:
                break
        if remaining > 0:
            raise GuardError('INSUFFICIENT_DEPTH_AT_LIMIT')
        fill = cost/quantity
        hours = number(signal['max_hold_hours'])
        if hours != 24:
            raise GuardError('UNSUPPORTED_HOLD_POLICY')
        plan = {k: decimal_text(v) for k, v in {
            'quantity': quantity, 'entry_price': fill, 'limit_price': limit,
            'stop_price': stop, 'target_price': rounded(fill+(fill-stop), tick, up=True),
            'tick_size': tick, 'max_hold_hours': hours,
            'estimated_risk_usdt': quantity*risk_unit, 'notional_usdt': quantity*limit,
            'margin_usdt': quantity*limit/c.leverage, 'fee_bps': number(c.fee_bps)}.items()}
        if session:
            plan.update(session_balance_usdt=balance, stop_slippage_budget_bps=policy.stop_slippage_bps)
        return plan

    def _account_gate(self, symbol, plan):
        if self.client.position_mode().get('dualSidePosition') is not False:
            raise GuardError('ONE_WAY_POSITION_MODE_REQUIRED')
        settings = self.client.account_config()
        account = self.client.account()
        if settings.get('canTrade') is not True:
            raise GuardError('TESTNET_TRADING_NOT_ENABLED')
        if settings.get('multiAssetsMargin') is not False:
            raise GuardError('SINGLE_ASSET_MARGIN_REQUIRED')
        if number(account['availableBalance']) < number(plan['margin_usdt'])*MARGIN_RESERVE:
            raise GuardError('INSUFFICIENT_TESTNET_MARGIN')
        if any(number(p['positionAmt']) != 0 for p in self.client.positions()):
            raise GuardError('EXISTING_ACCOUNT_POSITION')
        if self.client.open_orders() or self.client.open_algo_orders():
            raise GuardError('EXISTING_ACCOUNT_ORDERS')

    def process(self, signal, *, allow_smoke=False):
        if self.ledger.get(self.mode, signal['signal_id']):
            return 'DUPLICATE'
        if not self.config.enabled:
            return 'DISABLED'
        if self._uses_exchange_orders() and not self.config.submit_orders:
            return 'SUBMISSION_DISABLED'
        # Validation precedes claim: temporary price/capacity failures may be
        # reconsidered only while the same authorized signal is still fresh.
        plan = self.plan(signal, allow_smoke=allow_smoke)
        if self._uses_exchange_orders():
            self._account_gate(signal['symbol'], plan)
        else:
            self._signal_fresh(signal)
        if not self.ledger.claim(self.mode, signal):
            return 'DUPLICATE'
        sid = signal['signal_id']
        self.ledger.update(self.mode, sid, plan=plan)
        if self.mode == 'paper':
            from paper_execution import open_paper
            if self.halt_path.exists():
                self.ledger.update(self.mode, sid, status='REJECTED', reason='SERVICE_HALTED')
                return 'REJECTED'
            open_paper(self.ledger, signal, plan, self.clock())
            return 'OPEN'
        try:
            try:
                self.client.set_margin_type(signal['symbol'], self.config.margin_type)
            except Exception as exc:
                if getattr(exc, 'code', None) != -4046:
                    raise
            leverage = self.client.set_leverage(signal['symbol'], self.config.leverage)
            self._confirm_settings(signal['symbol'], leverage)
            reference_ask = self._submission_gate(signal, plan)
            self._check_entry_enabled()
            request = dict(symbol=signal['symbol'], side='BUY', positionSide='BOTH',
                           type='LIMIT', timeInForce='IOC', quantity=plan['quantity'],
                           price=plan['limit_price'], newClientOrderId=self._client_id(sid, 'e'),
                           newOrderRespType='RESULT')
            self.ledger.record_order(self.mode, sid, request['newClientOrderId'], 'entry', request)
            reference = ({'entry_reference_ask': decimal_text(reference_ask)}
                         if self.mode == 'testnet' and self.config.session_started_at is not None else {})
            self.ledger.update(self.mode, sid, status='ENTRY_UNKNOWN',
                               entry_intent_at=stamp(self.clock()), **reference)
            # A halt can arrive while writing the durable intent. Never abort an
            # exit, cancellation or protective order on account of this gate.
            try:
                self._signal_fresh(signal)
                self._check_entry_enabled()
            except GuardError as guard:
                self.ledger.record_order(self.mode, sid, request['newClientOrderId'], 'entry',
                                         request, status='NOT_SENT')
                self.ledger.update(self.mode, sid, status='REJECTED', reason=self.error_code(guard))
                return 'REJECTED'
            try:
                response = self.client.new_order(**request)
                self._order_response(sid, 'entry', response)
            except Exception as exc:
                if self.mode != 'testnet':
                    raise
                self._api_failed(exc)
                # Never repeat a write after a timeout, malformed ACK or crash.
                # A fill might already exist, so reconcile the original ID now.
                self.ledger.event(self.mode, sid, 'ENTRY_RECEIPT_QUERY', {'reason': self.error_code(exc)})
                response = self.client.query_order(signal['symbol'], request['newClientOrderId'])
                self._order_response(sid, 'entry', response)
            self._settle_entry(sid, response)
        except Exception as exc:
            # No network write is retried here. Prepared orders survive restart.
            self._api_failed(exc)
            current = self.ledger.get(self.mode, sid)
            if current['status'] == 'CLAIMED':
                fields = {'reason': self.error_code(exc)}
                if isinstance(exc, GuardError) and exc.diagnostics is not None:
                    fields['execution_compatibility'] = exc.diagnostics
                self.ledger.update(self.mode, sid, status='REJECTED', **fields)
            else:
                if current['status'] == 'ENTRY_UNKNOWN' and not current.get('stop_confirmed'):
                    self._alert(sid, 'ENTRY_RECEIPT_PENDING')
                self.ledger.event(self.mode, sid, 'EXECUTION_EXCEPTION', {'reason': self.error_code(exc)})
        return self.ledger.get(self.mode, sid)['status']

    @staticmethod
    def error_code(exc):
        # Never persist raw network exception text: it may contain signed URLs.
        if isinstance(exc, GuardError):
            return str(exc)
        return type(exc).__name__ + ':' + str(getattr(exc, 'code', ''))

    def _order(self, sid, kind):
        return next((x for x in self.ledger.orders(self.mode, sid) if x['kind'] == kind), None)

    def _order_response(self, sid, kind, response):
        self._validate_order_response(sid, kind, response)
        order = self._order(sid, kind)
        if self.mode == 'testnet' and kind == 'entry' and order.get('response'):
            previous = order['response']
            self._validate_order_response(sid, kind, previous)
            # Two receipts for the same terminal order describe the same
            # fill. A sparse poll cannot erase earlier durable evidence.
            if (previous.get('status') in ENTRY_TERMINAL
                    and response.get('status') == previous['status']):
                response = dict(response)
                for key in ('executedQty', 'avgPrice', 'cumQuote', 'origQty'):
                    if response.get(key) in (None, '') and previous.get(key) not in (None, ''):
                        response[key] = previous[key]
        self.ledger.record_order(self.mode, sid, order['client_id'], kind, order['request'],
                                 response=response, status=response.get('status', response.get('algoStatus', 'UNKNOWN')))
        return response

    def _demo_entry_fills(self, row, order_id):
        """Use complete, unique BUY fills belonging to the persisted order only."""
        symbol = row['signal']['symbol']
        start = int(instant(row['entry_intent_at']).timestamp() * 1000) - 1000
        records = self.client.user_trades(symbol, start_time=start, limit=1000)
        if not isinstance(records, list) or len(records) >= 1000:
            raise GuardError('INCOMPLETE_ENTRY_HISTORY')
        seen, quantity, quote = set(), Decimal(0), Decimal(0)
        for fill in records:
            if str(fill.get('orderId')) != str(order_id):
                continue
            ident = str(fill.get('id'))
            qty, price = number(fill.get('qty')), number(fill.get('price'))
            if (not ident.isdecimal() or ident in seen or fill.get('symbol') != symbol
                    or fill.get('side') != 'BUY' or int(fill.get('time', 0)) < start
                    or qty <= 0 or price <= 0):
                raise GuardError('INVALID_ENTRY_TRADES')
            seen.add(ident)
            quantity += qty
            quote += qty * price
        return quantity, quote / quantity if quantity else Decimal(0)

    def _resolve_entry(self, sid, response):
        row = self.ledger.get(self.mode, sid)
        order = self._order(sid, 'entry')
        planned = number(row['plan']['quantity'])
        symbol = row['signal']['symbol']
        response = order.get('response') or response
        for attempt in range(2):
            status = response.get('status')
            try:
                qty = number(response.get('executedQty'))
            except ValueError:
                qty = None
            if qty is not None and (qty < 0 or qty > planned or qty < number(row.get('quantity', 0))):
                self._alert(sid, 'ENTRY_RECEIPT_PENDING')
                raise GuardError('INVALID_ENTRY_FILL')
            if qty == 0 and status in ('NEW', 'CANCELED', 'EXPIRED', 'EXPIRED_IN_MATCH', 'REJECTED'):
                if status == 'NEW' or not number(self._position(symbol)['positionAmt']):
                    return response
            if qty:
                try:
                    price = number(response.get('avgPrice') or 0)
                    if price <= 0:
                        price = number(response.get('cumQuote') or 0) / qty
                except ValueError:
                    price = Decimal(0)
                if 0 < price <= number(row['plan']['limit_price']) and (status != 'FILLED' or qty == planned):
                    return dict(response, avgPrice=decimal_text(price))
            if attempt == 0:
                try:
                    queried = self.client.query_order(symbol, order['client_id'])
                    response = self._order_response(sid, 'entry', queried)
                except Exception as exc:
                    self._api_failed(exc)
                    break
        # An order can be valid even when both the initial RESULT and its query
        # omit fill details. Never substitute the limit price for an actual fill.
        try:
            total, vwap = self._demo_entry_fills(row, response['orderId'])
        except Exception as exc:
            self._api_failed(exc)
            total, vwap = Decimal(0), Decimal(0)
        expected = planned if status == 'FILLED' else qty
        if (total > 0 and total == expected and total <= planned
                and vwap <= number(row['plan']['limit_price'])):
            return dict(response, executedQty=decimal_text(total), avgPrice=decimal_text(vwap))
        # Unresolved price: secure the known filled quantity now. Do not create
        # a guessed target, certify a zero fill or wait for the next 4h scan.
        known = max(qty or Decimal(0), total, number(row.get('quantity', 0)))
        # A lagging trade feed is a lower bound. A validated FILLED receipt
        # with the original size proves the fill size, never its mean price.
        if status == 'FILLED' and not qty and known <= planned:
            try:
                if number(response.get('origQty')) == planned:
                    known = planned
            except ValueError:
                pass
        if not known:
            # An expired IOC may still have filled partially. Only attribute
            # the observed quantity if the original order corroborates it.
            try:
                amount = number(self._position(symbol)['positionAmt'])
                average = number(response.get('avgPrice') or 0)
                quote = number(response.get('cumQuote') or 0)
                if (0 < amount <= planned and average > 0 and quote > 0 and
                        abs(average * amount - quote) <= max(Decimal('1e-8'), quote * Decimal('1e-7'))):
                    known = amount
                elif status == 'FILLED' and amount == planned:
                    known = planned
            except Exception as exc:
                self._api_failed(exc)
        self.ledger.update(self.mode, sid, status='ENTRY_UNKNOWN', reason='ENTRY_RECEIPT_PENDING',
                           entry_cancel_pending=status not in ENTRY_TERMINAL, protection_confirmed=False)
        self._alert(sid, 'ENTRY_RECEIPT_PENDING')
        if known and 0 < known <= planned:
            origin = instant(row['entry_intent_at'])
            self.ledger.update(self.mode, sid, quantity=decimal_text(known),
                               stop_price=row['plan']['stop_price'], opened_at=stamp(origin),
                               hold_until=stamp(origin+timedelta(hours=24)), entry_price_pending=True)
            self._protect(sid)
            updated = self.ledger.get(self.mode, sid)
            if (updated['status'] == 'ENTRY_UNKNOWN' and not updated.get('entry_cancel_pending')
                    and self.clock() >= instant(updated['hold_until'])):
                self.close(sid, 'max_hold_24h')
        if status not in ENTRY_TERMINAL:
            self._cancel_entry(sid, row)
        return None

    def _cancel_entry(self, sid, entry):
        order = self._order(sid, 'entry')
        self.ledger.event(self.mode, sid, 'ENTRY_CANCEL_ATTEMPT', {})
        canceled = self.client.cancel_order(entry['signal']['symbol'], order['client_id'])
        self._order_response(sid, 'entry', canceled)
        if canceled.get('status') in ('FILLED', 'CANCELED', 'EXPIRED', 'EXPIRED_IN_MATCH', 'REJECTED'):
            self._settle_entry(sid, canceled)

    def _settle_entry(self, sid, response):
        entry = self.ledger.get(self.mode, sid)
        if self.mode == 'testnet':
            response = self._resolve_entry(sid, response)
            if response is None:
                return
            self.ledger.update(self.mode, sid, entry_price_pending=False)
        status = response.get('status')
        quantity = number(response.get('executedQty', '0'))
        pending = status not in ('FILLED', 'CANCELED', 'EXPIRED', 'EXPIRED_IN_MATCH', 'REJECTED')
        self.ledger.update(self.mode, sid, entry_cancel_pending=pending)
        if quantity > 0:
            fill = number(response.get('avgPrice', '0'))
            if fill <= 0:
                cumulative = number(response.get('cumQuote', '0'))
                fill = cumulative/quantity if cumulative > 0 else Decimal('0')
            if fill <= 0 and quantity <= number(entry['plan']['quantity']):
                # Demo RESULT responses may omit both avgPrice and cumQuote.
                # Query the persisted ID; a missing field is not a bad fill.
                self.ledger.update(self.mode, sid, status='ENTRY_UNKNOWN')
                confirmed = self.client.query_order(entry['signal']['symbol'], self._order(sid, 'entry')['client_id'])
                self._order_response(sid, 'entry', confirmed)
                if number(confirmed.get('avgPrice', '0')) <= 0 and number(confirmed.get('cumQuote', '0')) <= 0:
                    raise GuardError('ENTRY_FILL_PRICE_PENDING')
                return self._settle_entry(sid, confirmed)
            if fill <= 0 or quantity > number(entry['plan']['quantity']):
                self.halt('INVALID_ENTRY_FILL', sid)
                self.ledger.update(self.mode, sid, status='HALTED', reason='INVALID_ENTRY_FILL')
                return
            # The order's updateTime may be the later cancellation time. Use
            # the persisted intent as a conservative start until fills arrive.
            fill_at = instant(entry.get('opened_at') or entry.get('entry_intent_at') or entry['created_at'])
            stop = number(entry['plan']['stop_price'])
            target = rounded(fill+(fill-stop), entry['plan']['tick_size'], up=True)
            self.ledger.update(self.mode, sid, status='OPEN', quantity=decimal_text(quantity),
                               entry_price=decimal_text(fill), stop_price=decimal_text(stop),
                               target_price=decimal_text(target), opened_at=stamp(fill_at),
                               hold_until=stamp(fill_at+timedelta(hours=24)), protection_confirmed=False,
                               market_source=self._market_source(), paper=False, reason=None)
            if quantity > number(entry.get('quantity', '0')):
                self.ledger.update(self.mode, sid, position_confirmed_zero=False)
            if self.mode == 'testnet' and not pending and self.clock() >= fill_at + timedelta(hours=24):
                self.close(sid, 'max_hold_24h')
                return
            # Even an unexpectedly resting IOC must protect its partial fill.
            # closePosition STOP covers further fills; target waits for cancel.
            try:
                self._protect(sid)
            except Exception as exc:
                if not pending:
                    raise
                # Failure to protect/flatten cannot prevent cancellation of the
                # still-resting entry. Persist and proceed to the independent cancel.
                self.ledger.event(self.mode, sid, 'PARTIAL_PROTECTION_PENDING',
                                  {'reason': self.error_code(exc)})
        elif not pending:
            self.ledger.update(self.mode, sid, status='NO_FILL', reason=status)
        if pending:
            self._cancel_entry(sid, entry)

    def _position(self, symbol):
        positions = self.client.positions(symbol)
        matches = [p for p in positions if p['symbol'] == symbol and p.get('positionSide') == 'BOTH']
        if not positions:
            return {'symbol': symbol, 'positionSide': 'BOTH', 'positionAmt': '0'}
        if len(matches) != 1:
            raise GuardError('POSITION_NOT_CONFIRMED')
        return matches[0]

    @staticmethod
    def _check_active_protection(response, symbol, identifier, order_type, trigger):
        if response.get('algoStatus') not in ('NEW', 'WORKING'):
            raise GuardError('PROTECTION_NOT_ACTIVE')
        if (response.get('symbol') != symbol or response.get('side') != 'SELL'
                or response.get('orderType', response.get('type')) != order_type
                or response.get('clientAlgoId') != identifier
                or response.get('positionSide') != 'BOTH'
                or response.get('workingType') != 'MARK_PRICE'
                or response.get('closePosition') not in (True, 'true')
                or number(response.get('triggerPrice', '0')) != number(trigger)):
            raise GuardError('PROTECTION_DETAILS_MISMATCH')

    def _submit_testnet_protection(self, sid, kind, request):
        """Submit once, then confirm the same ID. A POST receipt is not proof of protection."""
        from binance_testnet import ExchangeError
        identifier = request['clientAlgoId']
        try:
            ack = self.client.new_algo_order(**request)
        except ExchangeError as exc:
            if not exc.ambiguous:
                if exc.code == -2021 and exc.status == 400:
                    # Explicit immediate-trigger rejection, not an unknown submission.
                    self.ledger.record_order(self.mode, sid, identifier, kind, request,
                                             status='SUBMIT_REJECTED')
                raise
            self.ledger.event(self.mode, sid, 'PROTECTION_SUBMIT_UNKNOWN', {'kind': kind})
        else:
            self._validate_order_response(sid, kind, ack)
            self.ledger.record_order(self.mode, sid, identifier, kind, request,
                                     response=ack, status='ACKNOWLEDGED')
            self._check_active_protection(ack, request['symbol'], identifier, request['type'],
                                          request['triggerPrice'])

        deadline = time.monotonic() + TESTNET_CONFIRM_SECONDS
        attempt = 0
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise GuardError('PROTECTION_CONFIRMATION_TIMEOUT')
            try:
                result = self.client.query_algo_order(identifier, timeout=remaining)
            except ExchangeError as exc:
                if (exc.code != -2013 or exc.status != 400 or exc.retry_after is not None
                        or attempt >= len(TESTNET_RECHECK_DELAYS)):
                    raise
                delay = TESTNET_RECHECK_DELAYS[attempt]
                if time.monotonic() + delay >= deadline:
                    raise
                attempt += 1
                self.ledger.event(self.mode, sid, 'PROTECTION_LOOKUP_RETRY',
                                  {'kind': kind, 'retry': attempt, 'code': -2013})
                time.sleep(delay)
                continue
            if time.monotonic() > deadline:
                raise GuardError('PROTECTION_CONFIRMATION_TIMEOUT')
            return result

    def _owned_exit_proven(self, sid):
        """PositionRisk can lag a fill. Do not tear down a stop on its own evidence."""
        row = self.ledger.get(self.mode, sid)
        if row.get('position_confirmed_zero'):
            return True
        expected = number(row['quantity'])
        orders = self.ledger.orders(self.mode, sid)
        sold = Decimal(0)
        for order in orders:
            if order['kind'] == 'x' or order['kind'].startswith('x-'):
                receipt = order.get('response') or {}
                if receipt:
                    self._validate_order_response(sid, order['kind'], receipt)
                    sold += number(receipt.get('executedQty', 0))
        if sold == expected:
            return True
        for order in orders:
            if order['kind'] not in ('s', 't'):
                continue
            receipt = self.client.query_algo_order(order['client_id'])
            self._order_response(sid, order['kind'], receipt)
            if receipt.get('algoStatus') == 'FINISHED' and receipt.get('actualOrderId'):
                sold += number(receipt.get('actualQty') or 0)
        return sold == expected

    def _retain_stop(self, sid, row, reason='CLOSE_PROOF_PENDING'):
        """Protect a verified fill while waiting for an independent position snapshot."""
        self._alert(sid, reason)
        self.ledger.update(self.mode, sid, position_confirmed_zero=False, protection_confirmed=False)
        try:
            self._ensure_leg(sid, row['signal']['symbol'], 's', 'STOP_MARKET', row['stop_price'])
            self.ledger.update(self.mode, sid, stop_confirmed=True, protection_checked_at=stamp(self.clock()))
        except Exception as exc:
            self._api_failed(exc)
            self.ledger.update(self.mode, sid, stop_confirmed=False, status='PROTECTION_FAILED')
            self._alert(sid, 'STOP_UNCONFIRMED')

    def _ensure_leg(self, sid, symbol, kind, order_type, trigger):
        identifier = self._client_id(sid, kind)
        existing = self._order(sid, kind)
        if existing:
            response = self.client.query_algo_order(identifier)
        else:
            request = dict(symbol=symbol, side='SELL', positionSide='BOTH',
                           algoType='CONDITIONAL', type=order_type, triggerPrice=trigger,
                           closePosition='true', workingType='MARK_PRICE', clientAlgoId=identifier)
            self.ledger.record_order(self.mode, sid, identifier, kind, request)
            if self.mode == 'testnet':
                response = self._submit_testnet_protection(sid, kind, request)
            else:
                try:
                    submitted = self.client.new_algo_order(**request)
                    self._validate_order_response(sid, kind, submitted)
                except Exception:
                    # Query by the same ID even when the submit outcome is unknown.
                    pass
                response = self.client.query_algo_order(identifier)
        self._order_response(sid, kind, response)
        self._check_active_protection(response, symbol, identifier, order_type, trigger)

    def _protect(self, sid):
        row = self.ledger.get(self.mode, sid)
        symbol = row['signal']['symbol']
        try:
            self._refresh_owned_order_fills(sid)
            expected = self._protection_expected_quantity(row)
            try:
                pos = self._position(symbol)
                qty = number(pos['positionAmt'])
                if self.mode == 'testnet' and qty != number(row['quantity']):
                    pos = self._position(symbol)
                    qty = number(pos['positionAmt'])
            except Exception as exc:
                if self.mode != 'testnet':
                    raise
                self._api_failed(exc)
                self._retain_stop(sid, row, 'POSITION_UNCONFIRMED')
                return
            if self.mode == 'testnet' and 0 < qty < number(row['quantity']):
                self._retain_stop(sid, row, 'POSITION_UNCONFIRMED')
                return
            if qty == 0:
                self._finish(sid)
                return
            if qty < 0 or qty > expected or (not row.get('entry_cancel_pending') and qty != expected):
                self._external_position_change(sid)
                return
            self._validate_position_settings(symbol, pos)
            stop_only = row.get('entry_cancel_pending') or row.get('entry_price_pending')
            liquidation = number(pos.get('liquidationPrice', '0'))
            mark = number(pos['markPrice'])
            stop = number(row['stop_price'])
            if (liquidation > 0 and stop <= liquidation*Decimal('1.01')) or mark <= stop or (not stop_only and mark >= number(row['target_price'])):
                raise GuardError('UNSAFE_STOP_OR_TARGET_ALREADY_CROSSED')
            for kind, order_type, trigger in [('s', 'STOP_MARKET', row['stop_price']),
                                               ('t', 'TAKE_PROFIT_MARKET', row.get('target_price'))]:
                if kind == 't' and stop_only:
                    continue
                self._ensure_leg(sid, symbol, kind, order_type, trigger)
            self.ledger.update(self.mode, sid, protection_confirmed=not stop_only,
                               stop_confirmed=True,
                               protection_checked_at=stamp(self.clock()))
        except Exception as exc:
            self._api_failed(exc)
            self.halt('PROTECTION_FAILURE:' + self.error_code(exc), sid)
            fields = {'protection_confirmed': False} if self.mode == 'testnet' else {}
            self.ledger.update(self.mode, sid, status='PROTECTION_FAILED', reason=self.error_code(exc), **fields)
            self._alert(sid, 'STOP_UNCONFIRMED')
            self.close(sid, 'protection_failure')

    def _cancel_protection(self, sid):
        pending = False
        for kind in ('s', 't'):
            order = self._order(sid, kind)
            if not order:
                continue
            try:
                self._cancel_one_protection(sid, kind, order)
            except Exception as exc:
                if self.mode != 'testnet':
                    raise
                # A missing stop must not skip the target. Reconcile again while flat.
                pending = True
                self.ledger.event(self.mode, sid, 'PROTECTION_CLEANUP_PENDING',
                                  {'kind': kind, 'reason': self.error_code(exc)})
        if pending:
            raise GuardError('ORPHAN_PROTECTION_NOT_CANCELED')

    def _cancel_one_protection(self, sid, kind, order):
        try:
            response = self.client.query_algo_order(order['client_id'])
        except Exception as exc:
            if getattr(exc, 'code', None) == -2013 and (
                    self.mode != 'testnet' or order['status'] == 'SUBMIT_REJECTED'
                    or (order.get('response') or {}).get('algoStatus') in ALGO_TERMINAL):
                return
            raise
        self._validate_order_response(sid, kind, response)
        if response.get('algoStatus') in ('NEW', 'WORKING'):
            try:
                canceled = self.client.cancel_algo_order(order['client_id'])
                self._validate_algo_cancel_response(sid, kind, canceled)
            except Exception as exc:
                if getattr(exc, 'code', None) != -2011:
                    raise
                # A closePosition order can expire between query and cancel.
            response = self.client.query_algo_order(order['client_id'])
        self._order_response(sid, kind, response)
        if response.get('algoStatus') not in ALGO_TERMINAL:
            raise GuardError('ORPHAN_PROTECTION_NOT_CANCELED')

    def _external_position_change(self, sid):
        self.halt('EXTERNAL_POSITION_CHANGE', sid)
        self.ledger.update(self.mode, sid, status='HALTED', reason='EXTERNAL_POSITION_CHANGE',
                           protection_confirmed=False)
        # Our closePosition algos would also close externally added exposure.
        # Remove only this signal's algos and never resize the external position.
        self._cancel_protection(sid)
        self.ledger.update(self.mode, sid, own_protection_canceled=True)

    def close(self, sid, reason='time_exit'):
        row = self.ledger.get(self.mode, sid)
        symbol = row['signal']['symbol']
        self._refresh_owned_order_fills(sid, for_close=True)
        exits = [o for o in self.ledger.orders(self.mode, sid) if o['kind'] == 'x' or o['kind'].startswith('x-')]
        for existing in exits:
            response = self.client.query_order(symbol, existing['client_id'])
            self._order_response(sid, existing['kind'], response)
            if response.get('status') not in ('FILLED', 'CANCELED', 'EXPIRED', 'EXPIRED_IN_MATCH', 'REJECTED'):
                return  # Unknown/pending exit must never be duplicated.
        pos = self._position(symbol)
        qty = number(pos['positionAmt'])
        if qty == 0:
            self._finish(sid)
            return
        if row.get('position_confirmed_zero') and not row.get('entry_cancel_pending'):
            self._external_position_change(sid)
            return
        expected = number(row['plan']['quantity']) if row.get('entry_cancel_pending') else number(row['quantity'])
        if not row.get('entry_cancel_pending'):
            sold = sum((number((o.get('response') or {}).get('executedQty', '0'))
                        for o in self.ledger.orders(self.mode, sid)
                        if o['kind'] == 'x' or o['kind'].startswith('x-')), Decimal('0'))
            sold += sum((number((o.get('response') or {}).get('actualQty', '0'))
                         for o in self.ledger.orders(self.mode, sid) if o['kind'] in ('s', 't')), Decimal('0'))
            expected -= sold
        if not self._close_quantity_matches(row, qty, expected):
            self._external_position_change(sid)
            return
        if len(exits) >= 4:
            self.halt('EXIT_LEFT_RESIDUAL_POSITION', sid)
            return
        # A confirmed terminal partial exit may leave residual quantity. Each
        # subsequent reduce-only attempt has its own persisted identity.
        kind = 'x' if not exits else 'x-' + str(len(exits))
        request = dict(symbol=symbol, side='SELL', positionSide='BOTH', type='MARKET',
                       quantity=decimal_text(qty), reduceOnly='true',
                       newClientOrderId=self._client_id(sid, kind), newOrderRespType='RESULT')
        self.ledger.record_order(self.mode, sid, request['newClientOrderId'], kind, request)
        self.ledger.update(self.mode, sid, status='CLOSE_UNKNOWN', exit_reason=reason)
        response = self.client.new_order(**request)
        self._order_response(sid, kind, response)
        if number(self._position(symbol)['positionAmt']) == 0:
            self._finish(sid)

    def _finish(self, sid):
        row = self.ledger.get(self.mode, sid)
        symbol = row['signal']['symbol']
        if number(self._position(symbol)['positionAmt']) != 0:
            raise GuardError('CLOSE_NOT_CONFIRMED')
        if self.mode == 'testnet' and not self._owned_exit_proven(sid):
            self._retain_stop(sid, row)
            return
        # Persist proof of flatness before cleanup/accounting network requests;
        # a crash here must not make later external exposure look like ours.
        self.ledger.update(self.mode, sid, status='CLOSE_UNKNOWN', position_confirmed_zero=True,
                           flat_confirmed_at=row.get('flat_confirmed_at') or stamp(self.clock()))
        if row.get('entry_cancel_pending'):
            self.ledger.update(self.mode, sid, status='ENTRY_UNKNOWN', position_confirmed_zero=True)
            return
        self._cancel_protection(sid)
        now = self.clock()
        start = int(instant(row.get('entry_intent_at') or row['opened_at']).timestamp()*1000)-1000
        trades = self.client.user_trades(symbol, start_time=start, limit=1000)
        income = self.client.income(symbol, start_time=start, income_type='FUNDING_FEE', limit=1000)
        self._validate_accounting_records(sid, trades, income)
        ids = set()
        for order in self.ledger.orders(self.mode, sid):
            response = order.get('response') or {}
            for key in ('orderId', 'actualOrderId'):
                if response.get(key):
                    ids.add(str(response[key]))
        fills = [f for f in trades if str(f['orderId']) in ids]
        buy_times = [int(f['time']) for f in fills if f['side'] == 'BUY' and f.get('time')]
        sell_times = [int(f['time']) for f in fills if f['side'] == 'SELL' and f.get('time')]
        valid_income_times = all(isinstance(f.get('time'), (int, float)) for f in income)
        relevant_income = ([f for f in income if min(buy_times) <= int(f['time']) <= max(sell_times)]
                           if buy_times and sell_times and valid_income_times else [])
        buys = sum((number(f['qty']) for f in fills if f['side'] == 'BUY'), Decimal('0'))
        sells = sum((number(f['qty']) for f in fills if f['side'] == 'SELL'), Decimal('0'))
        valid_fill_times = all(isinstance(f.get('time'), (int, float)) and f['time'] > 0 for f in fills)
        complete = (len(trades) < 1000 and len(income) < 1000 and valid_income_times and valid_fill_times
                    and bool(buy_times) and bool(sell_times)
                    and buys == sells == number(row['quantity'])
                    and all(f['commissionAsset'] == 'USDT' for f in fills)
                    and all(f.get('asset') == 'USDT' for f in income))
        gross = sum((number(f['realizedPnl']) for f in fills), Decimal('0'))
        fees = sum((number(f['commission']) for f in fills), Decimal('0'))
        funding = sum((number(f['income']) for f in relevant_income), Decimal('0'))
        opened_at = stamp(datetime.fromtimestamp(min(buy_times)/1000, timezone.utc)) if buy_times else row['opened_at']
        self.ledger.update(self.mode, sid, status='CLOSED' if complete else 'CLOSE_UNKNOWN',
                           closed_at=(stamp(datetime.fromtimestamp(max(sell_times)/1000, timezone.utc))
                                      if sell_times else row.get('closed_at') or stamp(now)), opened_at=opened_at,
                           reason=None if complete else 'FILL_ACCOUNTING_PENDING',
                           gross_pnl_usdt=decimal_text(gross) if complete else None,
                           fees_usdt=decimal_text(fees) if complete else None,
                           funding_usdt=decimal_text(funding) if complete else None,
                           net_pnl_usdt=decimal_text(gross-fees+funding) if complete else None,
                           accounting_complete=complete, fills=fills, funding_records=relevant_income,
                           exit_reason=row.get('exit_reason', 'exchange_protection'),
                           protection_confirmed=False, position_confirmed_zero=True)
        if not complete:
            self.ledger.event(self.mode, sid, 'FILL_ACCOUNTING_PENDING', {})

    def _check_demo_account(self):
        """On startup and after outages, block new entries until a signed snapshot succeeds."""
        if (self.mode != 'testnet' or not self.config.enabled or not self.config.submit_orders
                or (self._account_checked and not self.api_error_since)
                or self.ledger.list(self.mode, ACTIVE)):
            return
        try:
            positions = self.client.positions()
            orders = self.client.open_orders()
            algos = self.client.open_algo_orders()
            if not all(isinstance(seq, list) for seq in (positions, orders, algos)):
                raise ValueError('MALFORMED_EXCHANGE_SNAPSHOT')
            if orders or algos or any(number(p['positionAmt']) for p in positions):
                if not self.halt_path.exists():
                    self.halt('UNATTRIBUTED_ACCOUNT_EXPOSURE')
            self._account_checked = True
            self.api_error_since = None
        except Exception as exc:
            self._api_failed(exc)

    def reconcile(self):
        if self.mode == 'paper':
            from paper_execution import reconcile_paper
            return reconcile_paper(self.ledger, self.client, self.clock(), fee_bps=number(self.config.fee_bps))
        self._check_demo_account()
        for row in self.ledger.list(self.mode, ACTIVE):
            sid = row['signal_id']
            try:
                if (row.get('entry_cancel_pending') or row['status'] in ('CLAIMED', 'ENTRY_UNKNOWN')
                        or (row['status'] == 'HALTED' and row.get('reason') == 'INVALID_ENTRY_FILL')):
                    order = self._order(sid, 'entry')
                    if not order:
                        self.ledger.update(self.mode, sid, status='REJECTED', reason='INTERRUPTED_BEFORE_PREPARE')
                        continue
                    if order['status'] == 'NOT_SENT':
                        self.ledger.update(self.mode, sid, status='REJECTED', reason='INTERRUPTED_BEFORE_SEND')
                        continue
                    try:
                        response = self.client.query_order(row['signal']['symbol'], order['client_id'])
                        self._order_response(sid, 'entry', response)
                    except Exception as exc:
                        cached = order.get('response') or {}
                        if self.mode != 'testnet' or cached.get('status') not in ENTRY_TERMINAL:
                            raise
                        # Recovery may start between persisting a receipt and
                        # protecting its fill. Never require a second fill ACK.
                        self._api_failed(exc)
                        self._validate_order_response(sid, 'entry', cached)
                        response = cached
                    self._settle_entry(sid, response)
                elif row['status'] in ('PROTECTION_FAILED', 'CLOSE_UNKNOWN'):
                    self.close(sid, row.get('exit_reason', 'protection_failure'))
                elif row['status'] == 'HALTED' and row.get('reason') == 'EXTERNAL_POSITION_CHANGE':
                    self._cancel_protection(sid)
                    self.ledger.update(self.mode, sid, own_protection_canceled=True)
                elif row['status'] == 'OPEN':
                    pos = self._position(row['signal']['symbol'])
                    if number(pos['positionAmt']) == 0:
                        self._finish(sid)
                    elif instant(row['hold_until']) <= self.clock():
                        self.close(sid, 'max_hold_24h')
                    else:
                        self._protect(sid)
            except Exception as exc:
                self._api_failed(exc)
                if self.mode == 'testnet' and row['status'] == 'OPEN' and not row.get('position_confirmed_zero'):
                    self._retain_stop(sid, row, 'POSITION_UNCONFIRMED')
                if row['status'] in ('ENTRY_UNKNOWN', 'OPEN', 'PROTECTION_FAILED') and not row.get('stop_confirmed'):
                    self._alert(sid, 'POSITION_UNCONFIRMED')
                self.ledger.event(self.mode, sid, 'RECONCILE_PENDING', {'reason': self.error_code(exc)})
        return []

    def report(self, *, state='ok', reason=None, inputs=None, decisions=None, persist=True):
        report = {'schema_version': 1, 'as_of': stamp(self.clock()), 'state': state, 'reason': reason,
                  'mode': self.mode, 'exchange': 'Binance USD-M Demo', 'live_trading_supported': False,
                  'config': asdict(self.config), 'halted': self.halt_path.exists(),
                  'supported_strategy_versions': sorted(self.supported_strategy_versions),
                  'risk_policy_version': RISK_POLICY_VERSION,
                  'risk_policy_hash': risk_policy_digest(RiskPolicy.from_mapping(asdict(self.config))),
                  'credentials_configured': bool(getattr(self.client, 'credentials_configured', False)),
                  'input_status': inputs, 'decisions': decisions or [], 'ledger': self.ledger.export(self.mode)}
        if self.mode == 'testnet':
            halt_at = None
            if report['halted']:
                try:
                    halt_at = stamp(instant(json.loads(self.halt_path.read_bytes())['at']))
                except (OSError, ValueError, TypeError, KeyError):
                    pass  # An unreadable halt still blocks new orders.
            report.update(api_error_since=self.api_error_since, halt_at=halt_at,
                          safety_version='2.17.0')
            report['new_protection_lookup'] = {'max_same_id_gets': 1 + len(TESTNET_RECHECK_DELAYS),
                                               'budget_seconds': TESTNET_CONFIRM_SECONDS}
        if self.mode == 'testnet' and self.config.session_started_at is not None:
            pnl = self._session_pnl(report['ledger']['entries'])
            pnl['as_of'] = report['as_of']
            report['session_pnl'] = {key: pnl[key] for key in (
                'started_at', 'initial_capital_usdt', 'reconciled_trade_count', 'unsettled_count',
                'settled_fees_usdt', 'settled_funding_usdt', 'settled_net_pnl_usdt',
                'realized_balance_usdt', 'settled_balance_usdt')}
            report['session_pnl']['path'] = 'session_pnl.json'
            if persist:
                atomic_write_json(self.directory / 'session_pnl.json', pnl)
        if persist:
            atomic_write_json(self.directory / 'status.json', report)
        return report

    def tick(self, feed):
        decisions = []
        self.reconcile()  # existing exposure is managed even when new entries are disabled
        try:
            from execution_signals import load_verified_signals
            signals = load_verified_signals(Path(feed), now=self.clock())
        except (OSError, ValueError, KeyError) as exc:
            return self.report(state='waiting_for_valid_signals', reason=type(exc).__name__, inputs='unavailable_or_stale')
        for signal in signals:
            diagnostics = None
            try:
                result = self.process(signal)
            except Exception as exc:
                self._api_failed(exc)
                result = self.error_code(exc)
                diagnostics = getattr(exc, 'diagnostics', None)
            decision = {'signal_id': signal['signal_id'], 'symbol': signal['symbol'], 'result': result}
            if diagnostics is not None:
                decision['execution_compatibility'] = diagnostics
            decisions.append(decision)
        return self.report(inputs='verified', decisions=decisions)


def load_credentials(path):
    """Only explicitly configured, owner-only local files; never search secrets."""
    path = Path(path)
    st = path.stat()
    if path.is_symlink() or st.st_uid != os.getuid() or st.st_mode & 0o077:
        raise ValueError('credential file must be owned by you and mode 0600')
    data = json.loads(path.read_text())
    if set(data) != {'api_key', 'api_secret'} or not all(isinstance(x, str) and x for x in data.values()):
        raise ValueError('invalid testnet credential file')
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('status', 'check', 'once', 'run', 'smoke'))
    parser.add_argument('--config', type=Path, default=ROOT/'execution_config.json')
    parser.add_argument('--directory', type=Path, default=ROOT/'data'/'execution')
    parser.add_argument('--feed', type=Path, default=ROOT/'data'/'trade_signals.json')
    parser.add_argument('--credentials', type=Path)
    parser.add_argument('--symbol', default='BTCUSDT')
    args = parser.parse_args()
    from binance_testnet import BinanceTestnet
    config = Config.read(args.config) if args.config.exists() else Config()
    credentials = load_credentials(args.credentials) if args.credentials else {}
    client = BinanceTestnet(**credentials, cooldown_path=args.directory/'testnet_cooldown.json')
    service = ExecutionService(args.directory, client, config)
    if args.command == 'status':
        saved = args.directory/'status.json'
        print(saved.read_text() if saved.exists() else json.dumps(service.report(state='status_only', persist=False), ensure_ascii=False))
        return 0
    if args.command == 'check':
        client.sync_time()
        summary = {'testnet_public_connection': True, 'credentials_configured': client.credentials_configured}
        if client.credentials_configured:
            account = client.account()
            settings = client.account_config()
            summary.update(signed_connection_verified=True, can_trade=settings.get('canTrade'),
                           multi_assets_margin=settings.get('multiAssetsMargin'),
                           position_mode=client.position_mode())
        print(json.dumps(summary))
        return 0
    with exclusive_lock(args.directory/'.service.lock'):
        if args.command == 'smoke':
            if config.mode != 'testnet' or not config.enabled or not config.submit_orders:
                raise ValueError('smoke requires enabled testnet submission config')
            client.sync_time()
            now = utcnow()
            _, filters, asks, _ = service.market(args.symbol)
            price = asks[0][0]
            signal = dict(signal_id='smoke-'+stamp(now), symbol=args.symbol, side='BUY',
                          source='smoke', test_only=True, strategy_version='smoke-only',
                          observed_at=stamp(now), confirmation_at=stamp(now),
                          expires_at=stamp(now+timedelta(minutes=1)), max_hold_hours='24',
                          entry_low=decimal_text(price*Decimal('.995')), entry_high=decimal_text(price*Decimal('1.005')),
                          stop_price=decimal_text(price*Decimal('.99')), quantity=decimal_text(Decimal('200')/price),
                          max_risk_usdt='5', max_notional_usdt='200', market_regime_state='test')
            service.process(signal, allow_smoke=True)
            for _ in range(12):
                service.reconcile()
                row = service.ledger.get('testnet', signal['signal_id'])
                if row and row['status'] == 'OPEN' and row.get('protection_confirmed'):
                    service.close(signal['signal_id'], 'smoke_round_trip')
                row = service.ledger.get('testnet', signal['signal_id'])
                if row and row['status'] in ('CLOSED', 'NO_FILL', 'REJECTED', 'HALTED'):
                    break
                time.sleep(2)
            report = service.report(state='smoke_result')
            print(json.dumps(report, ensure_ascii=False))
            return 0 if row and row['status'] == 'CLOSED' and row.get('accounting_complete') else 1
        last_time_sync = None
        while True:
            try:
                if service.mode == 'testnet' and client.credentials_configured and (
                        last_time_sync is None or time.monotonic()-last_time_sync > 600):
                    try:
                        client.sync_time()
                    except Exception as exc:
                        service._api_failed(exc)
                        # Time sync is a prerequisite for new entries only.
                        service.reconcile()
                        service._api_failed(exc)
                        raise
                    last_time_sync = time.monotonic()
                report = service.tick(args.feed)
                print(json.dumps({'at': report['as_of'], 'state': report['state'], 'mode': service.mode,
                                  'halted': report['halted'], 'decisions': report['decisions']}), flush=True)
            except Exception as exc:
                service.report(state='error', reason=service.error_code(exc))
                print(json.dumps({'state': 'error', 'reason': service.error_code(exc)}), flush=True)
                if args.command == 'once':
                    return 1
            if args.command == 'once':
                return 0
            time.sleep(config.poll_seconds)


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except PipelineBusyError:
        print('{"state":"another_execution_service_is_running"}')
        raise SystemExit(2)
    except (ValueError, OSError) as exc:
        print(json.dumps({'state': 'startup_failed', 'reason': type(exc).__name__}))
        raise SystemExit(2)
