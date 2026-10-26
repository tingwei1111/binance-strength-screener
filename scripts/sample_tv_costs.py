"""Public order-book observations only; not fills or historical cost calibration."""
from __future__ import annotations
import argparse
import concurrent.futures
import datetime as dt
import json
import math
import pathlib
import statistics
import time
from validate_tv_v31 import get_json

ROOT = pathlib.Path(__file__).resolve().parents[1]
SYMBOLS = ['SOPHUSDT', 'BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'ATOMUSDT']


def vwap(levels, qty):
    remaining, quote = qty, 0.0
    for price, volume in levels:
        amount = min(remaining, float(volume))
        quote += amount * float(price)
        remaining -= amount
        if remaining <= qty * 1e-12:
            return quote / qty
    return None


def observe(symbol, spec, notional):
    requested = time.time_ns() // 1_000_000
    book = get_json('/fapi/v1/depth', {'symbol': symbol, 'limit': 100})
    received = time.time_ns() // 1_000_000
    filters = {f['filterType']: f for f in spec['filters']}
    tick = float(filters['PRICE_FILTER']['tickSize'])
    bid, ask = float(book['bids'][0][0]), float(book['asks'][0][0])
    assert 0 < bid <= ask
    mid, qty = (bid + ask) / 2, notional / ((bid + ask) / 2)
    buy, sell = vwap(book['asks'], qty), vwap(book['bids'], qty)
    # Equal hypothetical quantities, not rounded exchange orders. No fees included here.
    return dict(symbol=symbol, request_ms=requested, received_ms=received,
                exchange_ms=book['T'], age_ms=received-book['T'], tick=tick,
                mid=mid, notional=notional, hypothetical_qty=qty,
                spread_ticks=(ask-bid)/tick, legacy_one_side_bps=10*tick/mid*10000,
                buy_book_impact_bps=None if buy is None else (buy-mid)/mid*10000,
                sell_book_impact_bps=None if sell is None else (mid-sell)/mid*10000,
                raw_book=book)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--samples', type=int, default=7)
    p.add_argument('--interval', type=float, default=10)
    p.add_argument('--notional', type=float, default=100)
    a = p.parse_args()
    assert 1 <= a.samples <= 60 and 1 <= a.interval <= 60 and a.notional > 0
    exchange = get_json('/fapi/v1/exchangeInfo', {})
    specs = {s['symbol']: s for s in exchange['symbols'] if s['symbol'] in SYMBOLS}
    assert set(specs) == set(SYMBOLS)
    rows = []
    for n in range(a.samples):
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
            rows.extend(pool.map(lambda s: observe(s, specs[s], a.notional), SYMBOLS))
        if n+1 < a.samples:
            time.sleep(a.interval)
    summary = {}
    for symbol in SYMBOLS:
        valid = [r for r in rows if r['symbol'] == symbol and -1000 <= r['age_ms'] <= 5000]
        summary[symbol] = dict(valid_n=len(valid))
        for key in ['spread_ticks', 'legacy_one_side_bps', 'buy_book_impact_bps', 'sell_book_impact_bps']:
            values = [r[key] for r in valid if r[key] is not None]
            summary[symbol][key] = dict(n=len(values), median=statistics.median(values) if values else None,
                                       maximum=max(values) if values else None)
    out = ROOT / 'docs' / 'v32_validation'
    out.mkdir(exist_ok=True)
    stamp = dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    target = out / f'cost_observations_{stamp}.json'
    target.write_text(json.dumps(dict(scope='Public book snapshots; excludes delay, adverse movement, stops, fees, funding and queue effects. Not historical slippage or actual execution calibration. No automatic cost recommendation.',
        endpoint='/fapi/v1/depth', requested_samples=a.samples, interval_seconds=a.interval,
        notional=a.notional, specs=specs, observations=rows, summary=summary), indent=2))
    print(json.dumps(dict(file=str(target), summary=summary), ensure_ascii=False))


if __name__ == '__main__':
    main()
