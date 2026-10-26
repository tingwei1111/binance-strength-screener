#!/usr/bin/env python3
import json
import math
import subprocess
import statistics
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

from binance_rate_limit import run_public_curl, BinanceRateLimitError, BinanceBudgetError, RateLimitStateError

BASE = "https://fapi.binance.com"
SOURCE = Path.home() / "Downloads" / "tradingview_strength_top50.txt"


def get(path, params=None):
    url = BASE + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    for attempt in range(4):
        try:
            command = ["curl", "-fsS", "--max-time", "20", "-H", "User-Agent: market-screen/1.0", url]
            result = run_public_curl(command, url, runner=subprocess.run)
            if result.returncode:
                raise RuntimeError(f'market request failed ({result.returncode})')
            return json.loads(result.stdout)
        except (BinanceRateLimitError, BinanceBudgetError, RateLimitStateError):
            raise
        except Exception:
            if attempt == 3:
                raise
            time.sleep(0.4 * (attempt + 1))


def ema(values, n):
    alpha = 2 / (n + 1)
    out = [values[0]]
    for value in values[1:]:
        out.append(alpha * value + (1 - alpha) * out[-1])
    return out


def rsi(values, n=14):
    gains, losses = [], []
    for a, b in zip(values, values[1:]):
        delta = b - a
        gains.append(max(delta, 0))
        losses.append(max(-delta, 0))
    if len(gains) < n:
        return float("nan")
    avg_gain = sum(gains[:n]) / n
    avg_loss = sum(losses[:n]) / n
    out = [float("nan")] * n
    out.append(100 if avg_loss == 0 else 100 - 100 / (1 + avg_gain / avg_loss))
    for i in range(n, len(gains)):
        avg_gain = (avg_gain * (n - 1) + gains[i]) / n
        avg_loss = (avg_loss * (n - 1) + losses[i]) / n
        out.append(100 if avg_loss == 0 else 100 - 100 / (1 + avg_gain / avg_loss))
    return out[-1]


def atr(highs, lows, closes, n=14):
    trs = []
    for i in range(1, len(closes)):
        trs.append(max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1])))
    if len(trs) < n:
        return float("nan")
    value = sum(trs[:n]) / n
    for tr in trs[n:]:
        value = (value * (n - 1) + tr) / n
    return value


def timeframe(symbol, interval, limit=260):
    rows = get("/fapi/v1/klines", {"symbol": symbol, "interval": interval, "limit": limit})
    rows = rows[:-1]  # exclude the still-forming candle
    closes = [float(r[4]) for r in rows]
    highs = [float(r[2]) for r in rows]
    lows = [float(r[3]) for r in rows]
    vols = [float(r[7]) for r in rows]  # quote-volume, comparable within one symbol
    e20, e50, e200 = ema(closes, 20)[-1], ema(closes, 50)[-1], ema(closes, 200)[-1]
    macd = [a - b for a, b in zip(ema(closes, 12), ema(closes, 26))]
    signal = ema(macd, 9)
    hist = [a - b for a, b in zip(macd, signal)]
    prior_high = max(highs[-21:-1])
    prior_low = min(lows[-21:-1])
    swing_high = max(highs[-10:])
    swing_low = min(lows[-10:])
    avg_vol = statistics.fmean(vols[-21:-1])
    return {
        "close": closes[-1], "ema20": e20, "ema50": e50, "ema200": e200,
        "rsi": rsi(closes), "macd_hist": hist[-1], "macd_hist_prev": hist[-2],
        "atr": atr(highs, lows, closes), "volume_ratio": vols[-1] / avg_vol if avg_vol else None,
        "prior20_high": prior_high, "prior20_low": prior_low,
        "swing10_high": swing_high, "swing10_low": swing_low,
        "candle_time": rows[-1][6],
    }


def pct(a, b):
    return (a / b - 1) * 100 if b else None


def derivative_data(symbol):
    premium = get("/fapi/v1/premiumIndex", {"symbol": symbol})
    current_oi = float(get("/fapi/v1/openInterest", {"symbol": symbol})["openInterest"])
    hist = get("/futures/data/openInterestHist", {"symbol": symbol, "period": "1h", "limit": 25})
    oi_now_value = float(hist[-1]["sumOpenInterestValue"]) if hist else None
    oi_4h = pct(oi_now_value, float(hist[-5]["sumOpenInterestValue"])) if len(hist) >= 5 else None
    oi_24h = pct(oi_now_value, float(hist[0]["sumOpenInterestValue"])) if len(hist) >= 24 else None
    funding_hist = get("/fapi/v1/fundingRate", {"symbol": symbol, "limit": 3})
    funding = float(premium.get("lastFundingRate") or 0) * 100
    funding_avg = statistics.fmean(float(x["fundingRate"]) for x in funding_hist) * 100 if funding_hist else funding
    return {"open_interest": current_oi, "oi_value": oi_now_value, "oi_4h_pct": oi_4h,
            "oi_24h_pct": oi_24h, "funding_pct": funding, "funding_3avg_pct": funding_avg,
            "mark_price": float(premium["markPrice"])}


def tf_score(m):
    score = 0.0
    if m["close"] > m["ema20"] > m["ema50"]:
        score += 2
    elif m["close"] > m["ema20"]:
        score += 1
    if m["ema50"] > m["ema200"]:
        score += 0.5
    if m["close"] < m["ema20"] < m["ema50"]:
        score -= 2
    elif m["close"] < m["ema20"]:
        score -= 1
    if m["ema50"] < m["ema200"]:
        score -= 0.5
    if m["macd_hist"] > 0:
        score += 0.5
    else:
        score -= 0.5
    if m["macd_hist"] > m["macd_hist_prev"]:
        score += 0.25
    else:
        score -= 0.25
    return score


def overall_score(d, h4, h1, deriv):
    score = 3 * tf_score(d) + 2 * tf_score(h4) + tf_score(h1)
    if 55 <= h4["rsi"] <= 72:
        score += 1
    if h4["volume_ratio"] >= 1.2:
        score += 1
    if deriv["oi_24h_pct"] is not None and deriv["oi_24h_pct"] > 3:
        score += 0.75
    if deriv["funding_pct"] > 0.08:
        score -= 0.75  # crowded-long penalty
    if h4["rsi"] > 78 and h4["macd_hist"] < h4["macd_hist_prev"]:
        score -= 1.5  # exhaustion penalty
    return score


def main():
    raw = SOURCE.read_text().strip()
    symbols = [x.split(":", 1)[1].removesuffix(".P") for x in raw.split(",")]
    exchange = get("/fapi/v1/exchangeInfo")
    available = {x["symbol"] for x in exchange["symbols"] if x["status"] == "TRADING"}
    tickers = {x["symbol"]: x for x in get("/fapi/v1/ticker/24hr")}
    results, errors = [], []
    for idx, symbol in enumerate(symbols + ["BTCUSDT"], 1):
        if symbol not in available:
            errors.append({"symbol": symbol, "error": "not TRADING"})
            continue
        try:
            d = timeframe(symbol, "1d")
            h4 = timeframe(symbol, "4h")
            h1 = timeframe(symbol, "1h")
            deriv = derivative_data(symbol)
            ticker = tickers[symbol]
            row = {
                "symbol": symbol,
                "last": float(ticker["lastPrice"]),
                "change_24h_pct": float(ticker["priceChangePercent"]),
                "quote_volume_24h": float(ticker["quoteVolume"]),
                "daily": d, "h4": h4, "h1": h1, "derivatives": deriv,
            }
            row["score"] = overall_score(d, h4, h1, deriv)
            results.append(row)
            print(f"{idx}/{len(symbols)+1} {symbol}", flush=True)
        except Exception as exc:
            errors.append({"symbol": symbol, "error": repr(exc)})
    server_ms = get("/fapi/v1/time")["serverTime"]
    payload = {
        "as_of_utc": datetime.fromtimestamp(server_ms / 1000, tz=timezone.utc).isoformat(),
        "source_file": str(SOURCE), "input_count": len(symbols),
        "results": results, "errors": errors,
    }
    out = Path(__file__).resolve().with_name("strength_analysis.json")
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2))
    print(f"WROTE {out}; rows={len(results)} errors={len(errors)}")


if __name__ == "__main__":
    main()
