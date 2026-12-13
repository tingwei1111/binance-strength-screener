"""Telegram HTML for Top50 demo safety alerts, fills and reconciled closes."""
from html import escape
import re

from execution_risk import number
from pipeline_utils import parse_utc
from telegram_delivery import TAIPEI, display_price


_SAFETY_LABELS = {
    'STOP_UNCONFIRMED': '停損保護未確認',
    'POSITION_UNCONFIRMED': '持倉狀態未確認',
    'ENTRY_RECEIPT_PENDING': '進場成交回執待核對',
    'CLOSE_PROOF_PENDING': '平倉證據待核對',
    'PROTECTION_ALERT': '保護單或持倉出現異常',
    'API_UNAVAILABLE': '交易所 API 異常',
    'HALTED': '已觸發暫停開新倉',
}


def format_safety_message(events):
    """Avoid quoting raw exchange errors, identifiers or account data."""
    lines = ['<b>Top50 測試網｜緊急通知</b>', '異常時間（台北）']
    for event in events:
        when = parse_utc(event['occurred_at']).astimezone(TAIPEI)
        label = _SAFETY_LABELS[event['code']]
        symbol = event.get('symbol')
        if isinstance(symbol, str) and re.fullmatch(r'[A-Z0-9]{1,24}USDT', symbol):
            label = f'<code>{symbol}</code>　{label}'
        lines.append(f'{when:%Y-%m-%d %H:%M:%S}　{label}')
    lines.append('請立即核對最新持倉、掛單與停損狀態。未確認前請勿重複下單。')
    return '\n'.join(lines)


def _decimal(value, *, signed=False):
    value = number(value)
    if value == 0:
        return '0'
    text = format(value, 'f')
    if '.' in text:
        text = text.rstrip('0').rstrip('.')
    return '+' + text if signed and value > 0 else text


def _time(event):
    try:
        timestamp = parse_utc(event['occurred_at']).astimezone(TAIPEI)
    except (KeyError, AttributeError, ValueError, TypeError, OverflowError):
        return '時間待核對'
    label = '成交回報時間' if event.get('time_basis') == 'receipt' else '成交時間'
    return f'{label}（台北） {timestamp:%Y-%m-%d %H:%M:%S}'


def _price(value):
    try:
        price = number(value)
    except ValueError:
        return '待核對'
    return f'{display_price(price)} USDT' if price > 0 else '待核對'


def format_fill_message(event):
    """Render one confirmed event. Required accounting amounts must be present."""
    kind = event['kind']
    symbol = escape(event['symbol'])
    quantity = number(event['quantity'])
    if kind not in ('entry', 'close') or not symbol or quantity <= 0:
        raise ValueError('invalid testnet fill event')
    if kind == 'entry':
        action = '進場部分成交' if event.get('partial_fill') else '進場成交'
        return '\n'.join((
            f'<b>Top50 測試網｜{action}</b>',
            f'<code>{symbol}</code> 做多',
            f'已成交數量 {_decimal(quantity)}',
            f'進場成交均價 {_price(event.get("entry_fill_vwap"))}',
            _time(event),
        ))

    net = _decimal(event['net_pnl_usdt'], signed=True)
    balance = _decimal(event['balance_usdt'])
    initial = _decimal(event['initial_capital_usdt'])
    lines = [
        '<b>Top50 測試網｜平倉已結算</b>',
        f'<code>{symbol}</code>　平倉數量 {_decimal(quantity)}',
        f'<b>本筆淨損益 {net} USDT</b>',
        f'<b>平倉後餘額 {balance} USDT</b>（起始本金 {initial} USDT）',
    ]
    if event.get('latest_settled_balance_usdt') is not None:
        latest = _decimal(event['latest_settled_balance_usdt'])
        if latest != balance:
            lines.append(f'<b>最新帳本已結算餘額 {latest} USDT</b>')
    lines.extend((
        '',
        f'進場成交均價 {_price(event.get("entry_fill_vwap"))}',
        f'平倉成交均價 {_price(event.get("exit_fill_vwap"))}',
        f'毛損益 {_decimal(event["gross_pnl_usdt"], signed=True)} USDT',
        f'雙邊手續費 {_decimal(event["fees_usdt"])} USDT',
        f'資金費收支 {_decimal(event["funding_usdt"], signed=True)} USDT',
    ))
    if event.get('entry_slippage_usdt') is not None:
        slip = _decimal(event['entry_slippage_usdt'], signed=True)
        lines.append(f'進場滑價成本 {slip} USDT（相對送單前最佳賣價）')
    lines.extend(('淨損益按實際成交價結算，已反映進出場滑價。', _time(event)))
    return '\n'.join(lines)
