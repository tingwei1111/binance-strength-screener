"""Read-only audit of native TradingView XLSX exports. Does not simulate fills."""
from __future__ import annotations

import collections
import datetime as dt
import hashlib
import json
import math
import pathlib
import shutil

import openpyxl

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT / "output" / "sma168_backtest_20260913"
DOWNLOADS = pathlib.Path.home() / "Downloads"
INPUTS = [
    "Ting_v3.2_BINANCE_ILVUSDT.P_2026-09-13_9f159.xlsx",
    "SMA168_Lab_BINANCE_ILVUSDT.P_2026-09-13_a722b.xlsx",
    "SMA168_Lab_BINANCE_ILVUSDT.P_2026-09-13_f880e.xlsx",
    "SMA168_Lab_BINANCE_ILVUSDT.P_2026-09-13_a4b3a.xlsx",
]
COMMON = {
    "商品": "BINANCE:ILVUSDT.P", "時間週期": "15 分鐘", "Tick大小": "0.001",
    "圖表類型": "K線", "初始資金": "1000", "預設訂單大小": "10% 權益",
    "金字塔式": "0 訂單", "K線細節": "高（~每根K線約28個tick）",
    "腳本執行": "在K線關閉時", "手續費": "0.05", "做多槓桿": "1x",
    "空頭槓桿": "1x", "滑點": "10 ticks", "限價單執行": "請求價格", "訂單執行延遲": "一個Tick",
}


def rows_by_name(sheet):
    return {r[0]: r[1:] for r in sheet.iter_rows(values_only=True) if r[0] is not None}


def wilson(wins, count):
    if not count:
        return None
    z = 1.959963984540054
    p = wins / count
    denominator = 1 + z * z / count
    center = (p + z * z / (2 * count)) / denominator
    radius = z * math.sqrt(p * (1 - p) / count + z * z / (4 * count * count)) / denominator
    return [(center - radius) * 100, (center + radius) * 100]


def analyze(path):
    book = openpyxl.load_workbook(path, read_only=True, data_only=True)
    props = {k: v[0] for k, v in rows_by_name(book["屬性"]).items()}
    for key, expected in COMMON.items():
        assert props[key] == expected, (path.name, key, props[key], expected)
    mode = props.get("Entry rule", "original")
    if mode != "original":
        assert props["Start UTC"] == "2026年2月1日 08:00"
        assert props["End UTC"] == "2026年9月13日 17:30"
    performance = rows_by_name(book["績效"])
    analysis = rows_by_name(book["交易分析"])
    risk = rows_by_name(book["風險調整後績效"])
    rows = list(book["交易"].values)
    headers = rows[0]
    grouped = collections.defaultdict(list)
    for row in rows[1:]:
        grouped[row[0]].append(dict(zip(headers, row)))
    trades = []
    for trade_id, pair in sorted(grouped.items()):
        assert len(pair) == 2
        en = next(r for r in pair if r["類型"] == "多頭進場")
        ex = next(r for r in pair if r["類型"] == "多頭出場")
        entry, exit_price, qty = en["價格 USDT"], ex["價格 USDT"], en["大小（數量）"]
        assert qty == ex["大小（數量）"] and en["日期和時間"] <= ex["日期和時間"]
        assert dt.datetime(2026, 2, 1, 8) <= en["日期和時間"] < dt.datetime(2026, 9, 13, 17, 30)
        assert ex["日期和時間"] <= dt.datetime(2026, 9, 13, 17, 30)
        commission = (entry + exit_price) * qty * 0.0005
        net = (exit_price - entry) * qty - commission
        # XLSX monetary cells round to 0.01 USDT. Prices/quantity retain sufficient precision.
        assert abs(net - ex["淨損益 USDT"]) <= 0.00501, (mode, trade_id, net, ex["淨損益 USDT"])
        assert abs(commission - ex["手續費 USDT"]) <= 0.00501
        trades.append({"id": trade_id, "entry_time_taipei": en["日期和時間"].isoformat(),
                       "exit_time_taipei": ex["日期和時間"].isoformat(), "entry": entry,
                       "exit": exit_price, "qty": qty, "commission_recomputed": commission,
                       "net_recomputed": net, "net_export": ex["淨損益 USDT"], "reason": ex["訊號"]})
    total = sum(t["net_recomputed"] for t in trades)
    commissions = sum(t["commission_recomputed"] for t in trades)
    gp = sum(max(t["net_recomputed"], 0) for t in trades)
    gl = sum(max(-t["net_recomputed"], 0) for t in trades)
    wins = sum(t["net_recomputed"] > 0 for t in trades)
    assert len(trades) == analysis["總交易量"][0]
    assert wins == analysis["總獲利交易數"][0]
    assert analysis["總未平倉交易"][0] == 0 and performance["未實現損益"][0] == 0
    assert abs(total - performance["淨利"][0]) <= 0.00501
    assert abs(commissions - performance["已支付佣金"][0]) <= 0.00501
    assert abs(gp - performance["毛利"][0]) <= 0.00501
    assert abs(gl - performance["總損失"][0]) <= 0.00501
    assert abs(gp / gl - risk["獲利因子"][0]) <= 0.000501
    months = {}
    for month in [f"2026-{m:02d}" for m in range(2, 10)]:
        ts = [t for t in trades if t["exit_time_taipei"].startswith(month)]
        months[month] = {"closed": len(ts), "wins": sum(t["net_recomputed"] > 0 for t in ts),
                         "net": sum(t["net_recomputed"] for t in ts)}
    best = max(t["net_recomputed"] for t in trades)
    return {"mode": mode, "source": path.name, "source_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "properties": props, "closed": len(trades), "wins": wins, "win_rate_pct": wins / len(trades) * 100,
            "net": total, "return_pct": total / 1000 * 100, "profit_factor": gp / gl,
            "max_drawdown_intrabar": performance["最大回撤（intrabar）"][0],
            "max_drawdown_pct": performance["最大回撤（intrabar）"][1],
            "commission": commissions, "average_net": total / len(trades), "best_trade": best,
            "net_without_best_trade": total - best, "open_trades": 0, "funding_included": False,
            "wilson_95_pct_descriptive_only": wilson(wins, len(trades)), "monthly_by_exit": months, "trades": trades}


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    original_code = (ROOT / "docs/v32_validation/ting_v32_before_c4h.pine").read_text()
    lab_code = (ROOT / "docs/ting_sma168_retest_lab.pine").read_text()
    # Broker order calls are preserved verbatim; display/logging can differ.
    order_lines = lambda code: [line.strip() for line in code.splitlines() if line.lstrip().startswith(("strategy.entry(", "strategy.exit(", "strategy.close(", "strategy.close_all("))]
    assert order_lines(original_code) == order_lines(lab_code)
    for prefix in ["rsi =", "basis =", "dev =", "rsiUp =", "rsiDown =", "bbUp =", "bbDown =", "atr =", "stopTicksNow =", "costDistance =", "costOk =", "stopOk =", "cooldownOk =", "eligible =", "submittedNow ="]:
        assert next(l for l in original_code.splitlines() if l.startswith(prefix)) == next(l for l in lab_code.splitlines() if l.startswith(prefix)), prefix
    results = []
    for name in INPUTS:
        source = DOWNLOADS / name
        target = OUT / name
        if not target.exists():
            shutil.copy2(source, target)
        else:
            assert target.read_bytes() == source.read_bytes()
        results.append(analyze(target))
    by_mode = {r["mode"]: r for r in results}
    assert set(by_mode) == {"original", "A: RSI + BB", "D: SMA168 retest", "E: SMA168 retest rising"}
    assert by_mode["original"]["trades"] == by_mode["A: RSI + BB"]["trades"]
    payload = {"engine": "TradingView native broker emulator", "baseline_exact_trade_match": True,
               "original_order_calls_and_risk_gates_preserved": True,
               "instrument_scope": "Single symbol ILVUSDT.P, standard 15m",
               "source_timezone": "Asia/Taipei; Pine input epoch constants use UTC",
               "execution": "Research backtest only; no alerts or broker orders created",
               "source_script_sha256": hashlib.sha256((ROOT / "docs/ting_sma168_retest_lab.pine").read_bytes()).hexdigest(),
               "results": results}
    (OUT / "verified_results.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"baseline_exact_trade_match": True, "results": [{k: v for k, v in r.items() if k not in {"properties", "trades"}} for r in results]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
