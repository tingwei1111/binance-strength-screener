#!/usr/bin/env python3
"""Independent, closed-bar 1H/5m research alerts. Never creates entry plans."""
from __future__ import annotations

import argparse
import html
import json
import math
import sqlite3
import ssl
import statistics
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import certifi

from binance_rate_limit import (BinanceRateLimitError, BinanceBudgetError, RateLimitStateError,
                                public_request, record_response_usage, record_rate_limit)

from pipeline_utils import (PipelineBusyError, atomic_write_json, atomic_write_text,
                            canonical_sha256, exclusive_lock, parse_utc)

VERSION = 'early-warning-v1'
HOUR, FIVE = 3_600_000, 300_000
CONFIG = {
    'spot_quote_volume_min': 1_000_000, 'futures_quote_volume_min': 5_000_000,
    'range_ratio_max_exclusive': 1.0, 'volume_ratio_max_exclusive': 1.0,
    'distance_to_box_atr_max': 0.5, 'activation_volume_ratio_min': 1.5,
    'activation_close_location_min': 0.75, 'universe_max_age_seconds': 18_000,
}
LABELS = {'watching': '1H 蓄勢', 'alerted': '5m 啟動預警',
          'data_pending': '資料待更新', 'invalidated': '蓄勢失效', 'expired': '觀察已到期'}
REPORT_FILE = 'early_warning.json'
GUIDANCE_VERSION = 'early-guidance-v1'
RETEST_BAND_ATR = 0.15  # Diagnostic hypothesis; does not authorize entry.
TLS_CONTEXT = ssl.create_default_context(cafile=certifi.where())


def utc_now():
    return datetime.now(timezone.utc)


def iso(milliseconds):
    return datetime.fromtimestamp(milliseconds / 1000, timezone.utc).isoformat()


def finite(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (ValueError, TypeError, OverflowError):
        return None


def read_json(path):
    try:
        result = json.loads(path.read_text(encoding='utf-8'))
        return result if isinstance(result, dict) else {}
    except (OSError, ValueError):
        return {}


class MarketUnavailable(RuntimeError):
    def __init__(self, reason, retry_after=0):
        super().__init__(reason)
        self.retry_after = retry_after


def fetch_public(url):
    """Bounded, unauthenticated requests; respect exchange rate-limit backoff."""
    try:
        with public_request(url):
            try:
                with urlopen(Request(url, headers={'User-Agent': VERSION}), timeout=8, context=TLS_CONTEXT) as response:
                    record_response_usage(url, getattr(response, 'headers', {}))
                    value = json.load(response)
            except HTTPError as exc:
                record_rate_limit(url, exc.code, exc.headers)
                if exc.code in (418, 429):
                    delay = finite(exc.headers.get('Retry-After')) or (3600 if exc.code == 418 else 60)
                    raise MarketUnavailable(f'HTTP_{exc.code}', max(60, delay)) from None
                raise MarketUnavailable(f'HTTP_{exc.code}') from None
        time.sleep(0.05)
        if not isinstance(value, list):
            raise MarketUnavailable('INVALID_MARKET_RESPONSE')
        return value
    except (BinanceRateLimitError, BinanceBudgetError) as exc:
        raise MarketUnavailable(str(exc), exc.retry_after) from None
    except RateLimitStateError:
        raise MarketUnavailable('BINANCE_COOLDOWN_STATE_UNAVAILABLE', 60) from None
    except MarketUnavailable:
        raise
    except Exception:
        raise MarketUnavailable('MARKET_REQUEST_FAILED') from None


def closed_bars(raw, interval, now_ms, count):
    """Reject gaps, duplicates, malformed OHLCV, stale bars and future data."""
    if not isinstance(raw, list):
        raise ValueError('INVALID_BARS')
    bars = []
    for b in raw:
        if not isinstance(b, (list, tuple)) or len(b) < 11:
            raise ValueError('INVALID_BAR')
        start, end = int(b[0]), int(b[6])
        if end >= now_ms:
            continue
        if start % interval or end != start + interval - 1:
            raise ValueError('BAR_CLOCK_INVALID')
        o, h, low, c, v, q, buy = (finite(b[i]) for i in (1, 2, 3, 4, 5, 7, 9))
        if (any(x is None for x in (o, h, low, c, v, q, buy))
                or not 0 < low <= min(o, c) <= max(o, c) <= h
                or min(v, q, buy) < 0 or buy > v):
            raise ValueError('OHLCV_INVALID')
        bars.append({'start': start, 'end': end, 'open': o, 'high': h, 'low': low,
                     'close': c, 'volume': v, 'quote_volume': q, 'buy_volume': buy})
    bars.sort(key=lambda b: b['start'])
    if len(bars) < count:
        raise ValueError('INSUFFICIENT_BARS')
    bars = bars[-count:]
    if any(b['start'] - a['start'] != interval for a, b in zip(bars, bars[1:])):
        raise ValueError('BAR_GAP_OR_DUPLICATE')
    if bars[-1]['end'] != (now_ms // interval) * interval - 1:
        raise ValueError('STALE_BARS')
    return bars


def hourly_setup(symbol, raw, btc_raw, observed_at):
    now_ms = int(observed_at.timestamp() * 1000)
    bars = closed_bars(raw, HOUR, now_ms, 61)
    btc = closed_bars(btc_raw, HOUR, now_ms, 61)
    ranges = [(b['high'] - b['low']) / b['close'] for b in bars]
    prior_range = statistics.mean(ranges[-20:-5])
    prior_volume = statistics.mean(b['quote_volume'] for b in bars[-23:-3])
    if prior_range <= 0 or prior_volume <= 0:
        raise ValueError('ZERO_BASELINE')
    compression = statistics.mean(ranges[-5:]) / prior_range
    dryup = statistics.mean(b['quote_volume'] for b in bars[-3:]) / prior_volume
    tr = [max(b['high'] - b['low'], abs(b['high'] - a['close']),
              abs(b['low'] - a['close'])) for a, b in zip(bars, bars[1:])]
    atr = statistics.mean(tr[-14:])
    if atr <= 0:
        raise ValueError('ZERO_ATR')
    ema = bars[0]['close']
    for b in bars[1:]:
        ema += (b['close'] - ema) * 2 / 21
    close = bars[-1]['close']
    box = max(b['high'] for b in bars[-20:])
    distance = (box - close) / atr
    relative = close / bars[-4]['close'] - btc[-1]['close'] / btc[-4]['close']
    floor = min(b['low'] for b in bars[-5:])
    rising_lows = min(b['low'] for b in bars[-3:]) > min(b['low'] for b in bars[-6:-3])
    if not (0 < compression < CONFIG['range_ratio_max_exclusive']
            and 0 < dryup < CONFIG['volume_ratio_max_exclusive']
            and 0 <= distance <= CONFIG['distance_to_box_atr_max']
            and close >= ema and relative > 0 and rising_lows):
        return None
    signal = bars[-1]['end']
    return {
        'symbol': symbol, 'plan_id': f'{VERSION}:{canonical_sha256(CONFIG)[:12]}:{symbol}:{signal}',
        'version': VERSION, 'config': dict(CONFIG), 'config_hash': canonical_sha256(CONFIG),
        'status': 'watching', 'research_only': True, 'execution_ready': False,
        'hour_close_utc': iso(signal), 'prepared_at_utc': observed_at.isoformat(),
        'expires_utc': iso(signal + 1 + HOUR), 'box_top': box,
        'structure_floor': floor, 'atr_1h': atr, 'close_1h': close,
        'range_ratio': compression, 'dryup_ratio': dryup,
        'distance_to_box_atr': distance, 'relative_btc_3h_pct': relative * 100,
        'reason': '1H 波動與量能收縮、低點墊高，靠近整理上緣且相對 BTC 轉強',
        'bars_1h': raw, 'btc_bars_1h': btc_raw,
    }


def price_guidance(plan, bars, prepared_ms):
    """Closed-bar location and sequential retest; independent of activation rules."""
    box, atr = plan['box_top'], plan['atr_1h']
    latest = bars[-1]
    gap = (latest['close'] - box) / atr
    active = [b for b in bars if b['start'] >= prepared_ms]
    prior = active[:-1]
    broke = any(b['close'] > box for b in prior)
    # A breakout and its retest must be different fully formed bars after preparation.
    retest = bool(broke and box-RETEST_BAND_ATR*atr <= latest['low'] <= box+RETEST_BAND_ATR*atr
                  and box <= latest['close'] <= box+RETEST_BAND_ATR*atr
                  and latest['close'] >= latest['open'])
    if not active:
        state, label = 'await_first_bar', '蓄勢已建立，等待啟用後完整 5m 棒'
    elif gap > CONFIG['distance_to_box_atr_max']:
        state, label = 'extended', '已超出上緣 0.5 ATR，暫不追價'
    elif retest:
        state, label = 'retest_held', '突破後回踩上緣守住，留意正式 15m 確認'
    elif gap > 0:
        state, label = 'above_box', '已越過整理上緣，等待回踩或正式確認'
    elif gap >= -CONFIG['distance_to_box_atr_max']:
        state, label = 'near_box', '尚在整理上緣下方，可提前準備觀察'
    else:
        state, label = 'below_band', '退離上緣附近，等待重新靠近'
    if broke and latest['close'] < box and state != 'extended':
        state, label = 'lost_box', '突破後收回箱內，尚未守住上緣'
    return dict(version=GUIDANCE_VERSION, state=state, label=label,
                as_of_utc=iso(latest['end']), reference_close=latest['close'],
                box_extension_atr=gap, below_box_pct=max(0., (box/latest['close']-1)*100),
                preparation_band_low=box-CONFIG['distance_to_box_atr_max']*atr,
                preparation_band_high=box, retest_band_atr=RETEST_BAND_ATR,
                retest_held=retest, prior_breakout=broke,
                higher_low=bool(prior and latest['low'] > prior[-1]['low']),
                higher_close=bool(prior and latest['close'] > prior[-1]['close']),
                research_only=True, execution_ready=False)


def check_activation(plan, raw, observed_at):
    row = dict(plan, research_only=True, execution_ready=False,
               checked_at_utc=observed_at.isoformat(), five_close_utc=None,
               volume_ratio_5m=None, close_location_5m=None, taker_buy_ratio_5m=None,
               guidance=None)
    if observed_at >= parse_utc(plan['expires_utc']):
        return dict(row, status='expired', reason='本輪 1H 觀察已到期，等待新掃描')
    if plan.get('status') == 'invalidated':
        return row
    now_ms = int(observed_at.timestamp() * 1000)
    try:
        bars = closed_bars(raw, FIVE, now_ms, 25)
    except (ValueError, TypeError, OverflowError):
        return dict(row, status='data_pending', reason='5m 資料缺失、間斷或過期')
    row['five_close_utc'] = iso(bars[-1]['end'])
    prepared = int(parse_utc(plan['prepared_at_utc']).timestamp() * 1000)
    active = [b for b in bars if b['start'] >= prepared]
    if any(b['low'] <= plan['structure_floor'] for b in active):
        return dict(row, status='invalidated', reason='觀察啟用後跌破 1H 整理結構')
    row['guidance'] = price_guidance(plan, bars, prepared)
    if not active:
        return dict(row, status='watching', reason='1H 蓄勢；等待觀察啟用後完整形成的 5m 收盤棒')
    latest, previous = bars[-1], bars[-2]
    baseline = statistics.mean(b['quote_volume'] for b in bars[-21:-1])
    if baseline <= 0 or latest['high'] <= latest['low']:
        return dict(row, status='data_pending', reason='5m 成交量或振幅基準不足')
    ratio = latest['quote_volume'] / baseline
    location = (latest['close'] - latest['low']) / (latest['high'] - latest['low'])
    gap = (latest['close'] - plan['box_top']) / plan['atr_1h']
    row.update(volume_ratio_5m=ratio, close_location_5m=location,
               taker_buy_ratio_5m=(latest['buy_volume'] / latest['volume'] if latest['volume'] else None),
               close_5m=latest['close'])
    if (latest['close'] > previous['high']
            and ratio >= CONFIG['activation_volume_ratio_min']
            and location >= CONFIG['activation_close_location_min']
            and abs(gap) <= CONFIG['distance_to_box_atr_max']):
        return dict(row, status='alerted', reason='5m 放量越過前棒高點，收在上方且接近 1H 整理上緣；尚非進場確認')
    return dict(row, status='watching', reason='1H 蓄勢；5m 啟動條件尚未同時成立')


def screening(payload, observed_at=None):
    """Display-time expiry is independent from all 4H/15m eligibility counts."""
    now = observed_at or utc_now()
    if not isinstance(payload, dict):
        payload = {}
    result = {k: v for k, v in payload.items() if k != 'candidates'}
    result.update(research_only=True, execution_ready=False, candidates=[])
    try:
        fresh = (payload.get('version') == VERSION
                 and 0 <= (now - parse_utc(payload['generated_utc'])).total_seconds() <= 300)
    except (KeyError, ValueError, TypeError):
        fresh = False
    sources = payload.get('candidates', [])
    if not isinstance(sources, list) or any(not isinstance(row, dict) for row in sources):
        sources, fresh = [], False
        result['status'] = 'unavailable'
    result['fresh'] = fresh
    for source in sources:
        row = {k: v for k, v in source.items() if k not in ('bars_1h', 'btc_bars_1h', 'bars_5m')}
        status = row.get('status')
        try:
            if now >= parse_utc(row['expires_utc']):
                status = 'expired'
            elif not fresh or status not in LABELS or now < parse_utc(row['prepared_at_utc']):
                status = 'data_pending'
            elif status in ('alerted', 'watching'):
                if not 0 < (now - parse_utc(row['five_close_utc'])).total_seconds() <= 300:
                    status = 'data_pending'
                if any(finite(row.get(k)) is None or finite(row[k]) <= 0
                       for k in ('box_top', 'structure_floor', 'atr_1h')):
                    status = 'data_pending'
        except (KeyError, TypeError, ValueError):
            status = 'data_pending'
        if status != row.get('status'):
            row['reason'] = '觀察已到期' if status == 'expired' else '資料時效不足，等待重新檢查'
        if status not in ('watching', 'alerted'):
            row['guidance'] = None
            row['evidence'] = None
        row.update(status=status, label=LABELS[status], research_only=True, execution_ready=False)
        row['symbol'] = str(row.get('symbol') or '標的資料缺失')
        result['candidates'].append(row)
    result['counts'] = {s: sum(r['status'] == s for r in result['candidates']) for s in LABELS}
    return result


def formal_next_step(symbol, formal_report):
    """Explain the existing formal decision; never infer readiness from early evidence."""
    if not isinstance(formal_report, dict) or not formal_report.get('source_matches'):
        return '等待最新 4H 與進場監控來源核對'
    entry = next((r for r in formal_report.get('candidates', []) if r.get('symbol') == symbol), None)
    if entry is None:
        return '等待新的有效 4H 計畫；目前保留早期觀察'
    reason = entry.get('reason_code')
    if entry.get('status') == 'ready':
        return '查看最新正式清單，重新核對報價與風控時效'
    if entry.get('status') == 'observing' or reason in {'EXPIRED','TERMINAL_PLAN','ALREADY_CONFIRMED'}:
        return '等待下一輪有效 4H 計畫，不沿用舊觀察開倉'
    if entry.get('status') != 'waiting':
        return '等待正式監控解除上述阻擋並重新檢查'
    return {
        'WAIT_PULLBACK_ZONE':'等待回到原計畫支撐區，再檢查 15m 型態',
        'WAIT_PULLBACK_PIVOT_BREAK':'等待回踩後突破已確認局部高點',
        'WAIT_RETEST_AFTER_PIVOT_BREAK':'等待突破後的後續 15m 回測守住',
        'WAIT_BOX_BREAKOUT':'等待正式箱頂突破與量能確認',
        'WAIT_FRESH_15M':'等待新的完整 15m 收盤資料',
        'MISSING_15M_BAR':'先補齊連續 15m 行情',
    }.get(reason, '等待上述正式觸發條件，不以早期線索替代')


def messages(payload, observed_at=None, *, selected_plan_ids=None, title=None,
             formal_report=None, price_metadata=None):
    from early_warning_display import render
    now = observed_at or utc_now()
    return render(screening(payload, now), now, selected_plan_ids=selected_plan_ids,
                  title=title, formal_report=formal_report, metadata=price_metadata)


def record_event(directory, row, kind, raw_5m=None):
    event_id = f"{row['plan_id']}:{kind}:{row.get('five_close_utc') if kind == 'alerted' else ''}"
    with sqlite3.connect(directory / 'early_warning.sqlite3') as db:
        db.execute('CREATE TABLE IF NOT EXISTS observations (event_id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
        db.execute('INSERT OR IGNORE INTO observations VALUES (?, ?)',
                   (event_id, json.dumps(dict(row, event_kind=kind, bars_5m=raw_5m), ensure_ascii=False)))


def record_guidance(directory, row, raw):
    """Keep positive and negative location observations outside the V1 event cohort."""
    if not row.get('five_close_utc'):
        return
    event_id = f"{GUIDANCE_VERSION}:{row['plan_id']}:{row['five_close_utc']}"
    payload = {k: v for k, v in row.items() if k not in ('bars_1h', 'btc_bars_1h')}
    payload.update(guidance_version=GUIDANCE_VERSION, bars_5m=raw)
    with sqlite3.connect(directory / 'early_warning.sqlite3') as db:
        db.execute('CREATE TABLE IF NOT EXISTS guidance_observations (event_id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
        db.execute('INSERT OR IGNORE INTO guidance_observations VALUES (?, ?)',
                   (event_id, json.dumps(payload, ensure_ascii=False)))


def add_evidence(row, plan, raw, ranking):
    """Optional research evidence cannot alter V1 state, plans or order readiness."""
    row = dict(row, evidence=None)
    if row['status'] not in ('watching', 'alerted'):
        return row
    try:
        from early_evidence import build_evidence
        observed = parse_utc(row['checked_at_utc'])
        hourly = closed_bars(plan['bars_1h'], HOUR,
                             int(parse_utc(plan['prepared_at_utc']).timestamp()*1000), 61)
        five = closed_bars(raw, FIVE, int(observed.timestamp()*1000), 25)
        row['evidence'] = build_evidence(row, hourly, five, observed, ranking)
    except (ValueError, TypeError, KeyError, OverflowError):
        row['evidence_error'] = '研究辨識資料不足，原預警仍依既有條件判斷'
    return row


def record_evidence(directory, row, raw):
    evidence = row.get('evidence')
    if not evidence: return
    context = evidence['room'].get('source_context') or {}
    event_id = ':'.join([evidence['version'], evidence['config_hash'][:12], row['plan_id'],
                         row['five_close_utc'], canonical_sha256(context)[:12]])
    payload = {k:v for k,v in row.items() if k not in ('bars_1h','btc_bars_1h')}
    payload['bars_5m'] = raw
    with sqlite3.connect(directory / 'early_warning.sqlite3') as db:
        db.execute('CREATE TABLE IF NOT EXISTS evidence_observations (event_id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
        db.execute('INSERT OR IGNORE INTO evidence_observations VALUES (?, ?)',
                   (event_id, json.dumps(payload, ensure_ascii=False)))


def scan(directory, *, fetcher=fetch_public, clock=utc_now, budget_seconds=180):
    """Resume unfinished hourly coverage; only watch 5m on prepared symbols."""
    started = time.monotonic()
    now = clock()
    hour = int(now.timestamp() * 1000) // HOUR * HOUR - 1
    universe = read_json(directory / 'binance_universe.json')
    metadata = universe.get('metadata') or {}
    base = dict(version=VERSION, config=CONFIG, config_hash=canonical_sha256(CONFIG),
                research_only=True, execution_ready=False, generated_utc=now.isoformat(),
                hour_close_utc=iso(hour), universe_snapshot_utc=metadata.get('snapshot_utc'),
                status='unavailable', candidates=[])
    try:
        if not 0 <= (now - parse_utc(metadata['snapshot_utc'])).total_seconds() <= CONFIG['universe_max_age_seconds']:
            raise ValueError('UNIVERSE_STALE')
        eligible = [r for r in universe['symbols'] if r.get('passes_min_history') is True
                    and r.get('spot_status') == r.get('futures_status') == 'TRADING'
                    and r.get('contract_type') == 'PERPETUAL']
    except (KeyError, TypeError, ValueError):
        return dict(base, reason='UNIVERSE_MISSING_OR_STALE')
    cache_path = directory / 'early_warning_cache.json'
    cache = read_json(cache_path)
    cooldown = cache.get('retry_after_utc')
    if cache.get('hour_close_utc') != base['hour_close_utc'] or cache.get('config_hash') != base['config_hash']:
        cache = dict(hour_close_utc=base['hour_close_utc'], config_hash=base['config_hash'],
                     done={}, failures={}, retry_after_utc=cooldown)
    def fetch(url):
        if cache.get('retry_after_utc') and clock() < parse_utc(cache['retry_after_utc']):
            raise MarketUnavailable('RATE_LIMIT_COOLDOWN')
        if time.monotonic() - started >= budget_seconds:
            raise MarketUnavailable('SCAN_BUDGET_PENDING')
        try:
            value = fetcher(url)
        except MarketUnavailable as exc:
            if exc.retry_after:
                cache['retry_after_utc'] = iso(clock().timestamp()*1000 + exc.retry_after*1000)
            raise
        return value
    def klines(symbol, interval, limit):
        return fetch('https://api.binance.com/api/v3/klines?' + urlencode(
            dict(symbol=symbol, interval=interval, limit=limit)))
    try:
        if 'liquid_symbols' not in cache:
            spots = fetch('https://api.binance.com/api/v3/ticker/24hr?type=MINI')
            futures = fetch('https://fapi.binance.com/fapi/v1/ticker/24hr')
            def volumes(rows):
                if not isinstance(rows, list) or not rows or any(not isinstance(r, dict) or 'symbol' not in r for r in rows):
                    raise MarketUnavailable('INVALID_TICKERS')
                return {r['symbol']: finite(r.get('quoteVolume')) for r in rows}
            spot, future = volumes(spots), volumes(futures)
            missing = [r['symbol'] for r in eligible if spot.get(r['symbol']) is None or future.get(r['symbol']) is None]
            if missing:
                raise MarketUnavailable('LIQUIDITY_DATA_INCOMPLETE')
            cache['liquid_symbols'] = sorted({r['symbol'] for r in eligible
                if spot[r['symbol']] >= CONFIG['spot_quote_volume_min']
                and future[r['symbol']] >= CONFIG['futures_quote_volume_min']})
            cache['liquidity_observed_utc'] = clock().isoformat()
        if 'btc_raw' not in cache:
            btc_raw = klines('BTCUSDT', '1h', 62)
            closed_bars(btc_raw, HOUR, int(clock().timestamp()*1000), 61)
            cache['btc_raw'] = btc_raw
        # Untouched symbols precede retries so repeated failures cannot starve coverage.
        todo = [s for s in cache['liquid_symbols'] if s not in cache['done']]
        todo.sort(key=lambda s: (s in cache['failures'], s))
        for symbol in todo:
            try:
                # Reserve the last third of the budget for prepared 5m observations.
                if time.monotonic() - started >= budget_seconds * 2 / 3:
                    raise MarketUnavailable('SCAN_BUDGET_PENDING')
                raw = cache['btc_raw'] if symbol == 'BTCUSDT' else klines(symbol, '1h', 62)
                observed = clock()
                if int(observed.timestamp()*1000) // HOUR * HOUR - 1 != hour:
                    raise MarketUnavailable('HOUR_ROLLED_OVER')
                plan = hourly_setup(symbol, raw, cache['btc_raw'], observed)
                cache['done'][symbol] = plan
                cache['failures'].pop(symbol, None)
                if plan:
                    record_event(directory, plan, 'prepared')
            except (ValueError, TypeError, MarketUnavailable) as exc:
                cache['failures'][symbol] = str(exc)
                if isinstance(exc, MarketUnavailable) and (exc.retry_after or str(exc) in {
                        'RATE_LIMIT_COOLDOWN', 'SCAN_BUDGET_PENDING', 'HOUR_ROLLED_OVER'}):
                    break
    except (ValueError, TypeError, MarketUnavailable) as exc:
        base['reason'] = str(exc)
    from early_warning_display import price_metadata
    display_prices = price_metadata(universe, clock())
    candidates = []
    ranking = read_json(directory / 'binance_strength_ranking.json')
    for symbol, plan in cache['done'].items():
        if not plan:
            continue
        raw = None
        try:
            raw = [] if plan.get('status') == 'invalidated' else klines(symbol, '5m', 26)
            row = check_activation(plan, raw, clock())
        except (ValueError, TypeError, MarketUnavailable):
            row = dict(plan, status='data_pending', reason='5m 行情暫缺，等待下一輪更新',
                       checked_at_utc=clock().isoformat(), five_close_utc=None)
        if row['status'] == 'invalidated':
            cache['done'][symbol] = row
        if row['status'] == 'alerted':
            record_event(directory, row, 'alerted', raw)
        row = add_evidence(row, plan, raw, ranking)
        record_guidance(directory, row, raw)
        record_evidence(directory, row, raw)
        row = dict(row, display_price=display_prices.get(symbol))
        candidates.append({k: v for k, v in row.items() if k not in ('bars_1h', 'btc_bars_1h')})
    atomic_write_json(cache_path, cache)
    liquid = cache.get('liquid_symbols')
    pending = len(liquid) - len(cache['done']) if liquid is not None else None
    status = ('unavailable' if liquid is None or 'btc_raw' not in cache else
              'partial' if pending or any(r['status'] == 'data_pending' for r in candidates) else 'complete')
    return dict(base, generated_utc=clock().isoformat(), status=status, candidates=candidates,
                retry_after_utc=cache.get('retry_after_utc'),
                coverage=dict(universe_eligible=len(eligible), liquid_symbols=len(liquid) if liquid is not None else None,
                              scanned_1h=len(cache['done']), pending_1h=pending,
                              failed_1h=len(cache['failures'])), failures=cache['failures'])


def formal_snapshot(directory, now):
    from strategy_diagnostics import build_entry_screening
    try:
        metadata = read_json(directory / 'binance_strength_ranking.json').get('metadata') or {}
        return build_entry_screening(metadata, read_json(directory / 'pending_execution.json'), observed_at=now)
    except (TypeError, ValueError, KeyError, AttributeError):
        return dict(source_matches=False, candidates=[])


def publish(directory, payload):
    atomic_write_json(directory / REPORT_FILE, payload)
    report = screening(payload)
    from early_warning_display import price_metadata
    now = utc_now()
    text = '\n\n'.join(messages(payload, now, formal_report=formal_snapshot(directory, now),
                                  price_metadata=price_metadata(read_json(directory / 'binance_universe.json'), now)))
    text = text.replace('<b>', '**').replace('</b>', '**')
    atomic_write_text(directory / 'early_warning_checklist.md', html.unescape(text) + '\n')
    symbols = [r['symbol'] for r in report['candidates'] if r['status'] in ('watching', 'alerted')]
    atomic_write_text(directory / 'tradingview_early_warning.txt',
                      ','.join(f'BINANCE:{s}.P' for s in sorted(set(symbols))) + '\n')


def notify_activations(directory, payload, *, delivery_budget_seconds=None):
    """Fresh preparation digest, activation and retest; preserve old activation keys."""
    from telegram_delivery import TelegramClient, read_config
    path = directory / 'early_warning_notifications.json'
    sent = json.loads(path.read_text(encoding='utf-8')) if path.exists() else {}
    journal_path = directory / 'early_warning_delivery_journal.json'
    journal = (json.loads(journal_path.read_text(encoding='utf-8')) if journal_path.exists()
               else {'version': 1, 'deliveries': {}})
    if not isinstance(sent, dict) or not isinstance(journal, dict) or not isinstance(journal.get('deliveries'), dict):
        raise ValueError('INVALID_EARLY_WARNING_DELIVERY_STATE')
    deliveries = journal['deliveries']
    deadline = (time.monotonic() + delivery_budget_seconds
                if delivery_budget_seconds is not None else None)
    now = utc_now()
    report = screening(payload, now)
    formal = formal_snapshot(directory, now)
    from early_warning_display import price_metadata
    display_prices = price_metadata(read_json(directory / 'binance_universe.json'), now)
    def resume(delivery):
        if delivery['status'] != 'pending':
            return
        # Keep the original snapshot and part boundaries across retries. A new
        # scan must not change hashes and resend the already delivered prefix.
        config = client = None
        for index, message in enumerate(delivery['messages']):
            if str(index) in delivery['parts']:
                continue
            if utc_now() >= parse_utc(delivery['valid_until_utc']):
                delivery['status'] = 'expired'
                atomic_write_json(journal_path, journal)
                return
            if deadline is not None and time.monotonic() >= deadline:
                return
            if client is None:
                config = read_config(directory.parent / '.telegram_config.json')
                client = TelegramClient(config['bot_token'])
            result = client.send_html(config['chat_id'], message)
            message_id = result.get('message_id') if isinstance(result, dict) else None
            delivery['parts'][str(index)] = {
                'sha256': canonical_sha256(message), 'message_id': message_id,
                'sent_utc': utc_now().isoformat(),
            }
            atomic_write_json(journal_path, journal)
        delivered_utc = utc_now().isoformat()
        for key in delivery['keys']:
            sent[key] = delivered_utc
        atomic_write_json(path, sent)
        delivery.update(status='success', completed_utc=delivered_utc)
        # Successful receipts remain inspectable without retaining every full
        # rendered message forever. Plan keys are durable before this removal.
        delivery.pop('messages', None)
        atomic_write_json(journal_path, journal)

    for delivery in list(deliveries.values()):
        resume(delivery)
        if deadline is not None and time.monotonic() >= deadline:
            break
    claimed = {key for delivery in deliveries.values() for key in delivery['keys']}

    def deliver(rows, title, keys):
        if not rows:
            return
        delivery_id = canonical_sha256(sorted(keys))
        if delivery_id in deliveries:
            return
        # One row per activation/retest; preparations retain explicit global counts.
        parts = messages(payload, now, selected_plan_ids={r['plan_id'] for r in rows},
                         title=title, formal_report=formal, price_metadata=display_prices)
        freshness_deadlines = [parse_utc(payload['generated_utc']) + timedelta(seconds=300)]
        for row in rows:
            freshness_deadlines.extend([parse_utc(row['expires_utc']),
                                       parse_utc(row['five_close_utc']) + timedelta(seconds=300)])
            if 'prepared:' + row['plan_id'] in keys:
                freshness_deadlines.append(parse_utc(row['prepared_at_utc']) + timedelta(seconds=300))
        valid_until = min(freshness_deadlines)
        delivery = {'status': 'pending', 'keys': sorted(keys), 'messages': parts, 'parts': {},
                    'created_utc': now.isoformat(), 'valid_until_utc': valid_until.isoformat()}
        deliveries[delivery_id] = delivery
        claimed.update(keys)
        atomic_write_json(journal_path, journal)
        resume(delivery)

    preparations = [r for r in report['candidates'] if r['status']=='watching'
        and 'prepared:'+r['plan_id'] not in sent and r['plan_id'] not in sent
        and 'prepared:'+r['plan_id'] not in claimed and r['plan_id'] not in claimed
        and (r.get('guidance') or {}).get('state') in {'near_box', 'await_first_bar'}
        and 0 <= (now-parse_utc(r['prepared_at_utc'])).total_seconds() <= 300]
    deliver(preparations, '🔎 新增 1H 蓄勢｜提前觀察', ['prepared:'+r['plan_id'] for r in preparations])
    for row in report['candidates']:
        if row['status'] not in ('watching', 'alerted'):
            continue
        if row['status'] == 'alerted' and row['plan_id'] not in sent and row['plan_id'] not in claimed:
            keys = [row['plan_id']]
            if (row.get('guidance') or {}).get('state') == 'retest_held':
                keys.append('retest:'+row['plan_id'])
            deliver([row], '🔔 新增 5m 啟動預警｜尚非進場', keys)
        # Avoid two alerts for the same candle; activation delivery carries location too.
        elif ((row.get('guidance') or {}).get('state') == 'retest_held'
              and 'retest:'+row['plan_id'] not in sent and 'retest:'+row['plan_id'] not in claimed):
            deliver([row], '🔎 突破後回踩守住｜研究觀察', ['retest:'+row['plan_id']])


def retry_notifications(directory):
    """Resume frozen fresh parts without scanning, publishing, or creating alerts.

    The 10-second dispatch budget plus the client's 30-second request timeout
    stays within the scheduler's 45-second subprocess limit.
    """
    if (directory / 'early_warning_delivery_journal.json').exists():
        notify_activations(directory, {}, delivery_budget_seconds=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, default=Path(__file__).resolve().parent / 'data')
    notifications = parser.add_mutually_exclusive_group()
    notifications.add_argument('--notify', action='store_true', help='Send fresh 1H preparation, 5m activation and retest observations to the existing Telegram destination.')
    notifications.add_argument('--retry-notifications', action='store_true', help='Resume only frozen, still-fresh notification parts without market scanning.')
    args = parser.parse_args()
    try:
        with exclusive_lock(args.directory / '.early_warning.lock'):
            if args.retry_notifications:
                retry_notifications(args.directory)
                return 0
            payload = scan(args.directory)
            publish(args.directory, payload)
            if args.notify:
                notify_activations(args.directory, payload)
        print(json.dumps({k: payload.get(k) for k in ('status', 'generated_utc', 'coverage', 'reason')}, ensure_ascii=False))
        return 0
    except PipelineBusyError:
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
