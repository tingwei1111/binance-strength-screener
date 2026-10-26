"""Reproducible read-only analysis of TradingView's downloaded Pine JSON logs.

No credentials, private exchange endpoints, order submission or bot integration.
Funding uses reported TV bar timestamps; boundary uncertainty is retained.
"""
from __future__ import annotations

import argparse
import collections
import csv
import decimal
import hashlib
import json
import pathlib
import shutil
import sys
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "v31_validation"
BAR = 900_000
FUNNEL = ["bars", "ready", "rsi_cross", "bb_cross", "both", "flat_cooldown", "cost_stop", "submitted", "filled"]
REASONS = ["not_ready", "in_position", "cooldown", "cost", "max_stop", "equity", "quantity"]


def records(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        result = [json.loads(row["訊息"]) for row in csv.DictReader(f)]
    return result


def capture(label):
    OUT.mkdir(exist_ok=True)
    files = list(pathlib.Path.home().joinpath("Downloads").glob("pine-logs-Ting v3.1*.csv"))
    src = max(files, key=lambda p: p.stat().st_mtime_ns)
    dst = OUT / f"{label}.csv"
    if dst.exists():
        raise FileExistsError(dst)
    shutil.copy2(src, dst)
    print(json.dumps({"captured": str(dst), "source": str(src), "sha256": hashlib.sha256(dst.read_bytes()).hexdigest()}))


def get_json(path, params):
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from derivatives_enrichment import fetch_json
    url = "https://fapi.binance.com" + path + "?" + urllib.parse.urlencode(params)
    return fetch_json(url, timeout_seconds=30)


def fetch_funding(symbol="SOPHUSDT"):
    start, end = 1769904000000, 1788865200000
    data, cursor = [], start
    while cursor <= end:
        page = get_json("/fapi/v1/fundingRate", dict(symbol=symbol, startTime=cursor, endTime=end, limit=1000))
        if not isinstance(page, list):
            raise ValueError(page)
        if not page:
            break
        data.extend(page)
        next_cursor = max(int(r["fundingTime"]) for r in page) + 1
        assert next_cursor > cursor
        cursor = next_cursor
    assert len({r["fundingTime"] for r in data}) == len(data)
    OUT.mkdir(exist_ok=True)
    (OUT / f"{symbol}_funding.json").write_text(json.dumps({"endpoint": "/fapi/v1/fundingRate", "start": start, "end": end, "records": data}, indent=2))
    print(json.dumps({"funding_symbol": symbol, "records": len(data), "first": data[0] if data else None, "last": data[-1] if data else None}))


def describe(values):
    vals = sorted(v for v in values if v is not None)
    if not vals:
        return {"n": 0}
    def q(p):
        i = (len(vals) - 1) * p
        lo = int(i)
        return vals[lo] + (vals[min(lo + 1, len(vals) - 1)] - vals[lo]) * (i - lo)
    return dict(n=len(vals), min=vals[0], q25=q(.25), median=q(.5), q75=q(.75), max=vals[-1], mean=sum(vals)/len(vals))


def pf(values):
    profit = sum(v for v in values if v > 0)
    loss = -sum(v for v in values if v < 0)
    return profit / loss if loss else None


def analyze_file(path):
    rows = records(path)
    audits = [r for r in rows if r["kind"] == "audit"]
    assert len(audits) == 1, (path, "exactly one run required", audits)
    audit = audits[0]
    trades = [r for r in rows if r["kind"] == "trade"]
    candidates = [r for r in rows if r["kind"] == "candidate"]
    months = [r for r in rows if r["kind"] == "month"]
    assert len(trades) == audit["closed"]
    assert len({r["signal_id"] for r in trades}) == len(trades)
    assert abs(sum(t["net"] for t in trades) - audit["net"]) < 1e-6
    for t in trades:
        assert abs((t["exit"]-t["entry"])*t["qty"]*t["pointvalue"]-t["commission"]-t["net"]) < 1e-6
        assert abs(t["net"]-t["tv_profit"]) < 1e-6
        assert t["entry_time"] <= t["exit_time"]
    month_stats = []
    for row in months:
        c = row["counts"]
        assert c[4] == c[7] + sum(c[16:23]), (row, "first-reject counts do not reconcile")
        assert c[7] == c[8], (row, "unfilled/pending order; inspect")
        m = dict(month=row["month"], **dict(zip(FUNNEL, c[:9])))
        m["independent_failures"] = dict(zip(REASONS, c[9:16]))
        m["first_failures"] = dict(zip(REASONS, c[16:23]))
        m["infeasible_candidates"], m["infeasible_bars"] = c[24:26]
        cs = [x for x in candidates if x["month"] == row["month"]]
        assert len(cs) == c[4]
        m["candidate_r_cost"] = describe([x["r_cost"] for x in cs])
        m["candidate_r_price_pct"] = describe([x["r_price"] * 100 for x in cs])
        month_stats.append(m)
    by_reason = {}
    for reason in sorted({t["reason"] for t in trades}):
        ts = [t for t in trades if t["reason"] == reason]
        by_reason[reason] = dict(n=len(ts), net=sum(t["net"] for t in ts), net_r=describe([t["net_r"] for t in ts]))
    result = dict(file=path.name, sha256=hashlib.sha256(path.read_bytes()).hexdigest(), audit=audit, pf=pf([t["net"] for t in trades]), months=month_stats, exits=by_reason)
    result["distributions"] = {key: describe([t[key] for t in trades]) for key in ["net_r", "mfe_r", "mae_r", "bars", "first_05_bars", "first_10_bars", "first_15_bars", "risk_equity_pct"]}
    result["first_hit_upper_bound_counts"] = {key: sum(t[key] for t in trades) for key in ["first_05_upper_bound", "first_10_upper_bound", "first_15_upper_bound"]}
    result["equal_R_pf"] = pf([t["net_r"] for t in trades])
    result["cap_bound_count"] = sum(t["cap_bound"] for t in trades)
    constraints = OUT / "exchange_constraints_snapshot.json"
    if constraints.exists():
        symbol = audit["symbol"].split(":")[-1].removesuffix(".P")
        specs = next(s for s in json.loads(constraints.read_text())["symbols"] if s["symbol"] == symbol)
        filters = {f["filterType"]: f for f in specs["filters"]}
        lot = filters["MARKET_LOT_SIZE"]
        step = decimal.Decimal(lot["stepSize"])
        notional_min = float(filters["MIN_NOTIONAL"]["notional"])
        checks = []
        for t in trades:
            qty = decimal.Decimal(str(t["qty"]))
            rounded = (qty / step).to_integral_value(rounding=decimal.ROUND_FLOOR) * step
            checks.append(dict(signal_id=t["signal_id"], actual_qty=t["qty"], step_aligned=qty % step == 0, rounded_down_qty=float(rounded), rounded_down_notional_at_entry=float(rounded)*t["entry"]*t["pointvalue"], within_market_qty_range=decimal.Decimal(lot["minQty"]) <= rounded <= decimal.Decimal(lot["maxQty"]), clears_min_notional_at_entry=float(rounded)*t["entry"]*t["pointvalue"] >= notional_min))
        result["current_exchange_quantity_check"] = dict(scope="Current specification snapshot only; historical filters and live mark/orderbook checks unavailable. Diagnostic only, no order or backtest mutation.", step=str(step), min_notional=notional_min, unaligned_qty_count=sum(not c["step_aligned"] for c in checks), rows=checks)
    funding_file = OUT / f'{audit["symbol"].split(":")[-1].removesuffix(".P")}_funding.json'
    if funding_file.exists():
        rates = json.loads(funding_file.read_text())["records"]
        assert len({r["fundingTime"] for r in rates}) == len(rates)
        assert all(float(r["markPrice"]) > 0 for r in rates)
        gaps = []
        if len(rates) > 1:
            intervals = [round((b["fundingTime"]-a["fundingTime"])/3_600_000, 3) for a,b in zip(rates,rates[1:])]
            modal = collections.Counter(intervals).most_common(1)[0][0]
            for a,b in zip(rates,rates[1:]):
                if b["fundingTime"]-a["fundingTime"] > modal * 1.5 * 3_600_000:
                    gaps.append(dict(start=a["fundingTime"],end=b["fundingTime"],overlapping_trade_ids=[t["signal_id"] for t in trades if t["entry_time"] < b["fundingTime"] and t["exit_time"]+BAR > a["fundingTime"]]))
        ledger = []
        for t in trades:
            settled, certain, ambiguous = [], [], []
            for r in rates:
                ft = int(r["fundingTime"])
                # TV reports bar timestamps; retain the entire entry/exit bar as an uncertainty band.
                if t["entry_time"] <= ft < t["exit_time"] + BAR:
                    cf = -t["qty"] * t["pointvalue"] * float(r["markPrice"]) * float(r["fundingRate"])
                    item = dict(signal_id=t["signal_id"], funding_time=ft, rate=float(r["fundingRate"]), mark=float(r["markPrice"]), cashflow=cf)
                    if ft < t["exit_time"]:
                        settled.append(item)
                    if t["entry_time"] + BAR <= ft < t["exit_time"]:
                        certain.append(item)
                    else:
                        ambiguous.append(item)
            definite = sum(r["cashflow"] for r in certain)
            est = sum(r["cashflow"] for r in settled)
            low = definite + sum(min(0, r["cashflow"]) for r in ambiguous)
            high = definite + sum(max(0, r["cashflow"]) for r in ambiguous)
            ledger.append(dict(signal_id=t["signal_id"], tv_net=t["net"], estimated_funding=est, funding_lower=low, funding_upper=high, net_after_estimated_funding=t["net"]+est, timestamp_join_events=settled, certain_events=certain, boundary_events=ambiguous))
        result["funding"] = dict(method="TV timestamp join entry<=funding<exit; all entry/exit-bar settlements retained as boundary uncertainty", ledger=ledger, cashflow=sum(r["estimated_funding"] for r in ledger), lower=sum(r["funding_lower"] for r in ledger), upper=sum(r["funding_upper"] for r in ledger), net_after=sum(r["net_after_estimated_funding"] for r in ledger), pf_after=pf([r["net_after_estimated_funding"] for r in ledger]))
        result["funding"]["data_coverage"] = dict(records=len(rates),first=rates[0]["fundingTime"] if rates else None,last=rates[-1]["fundingTime"] if rates else None,longer_than_modal_intervals=gaps,note="Actual API timestamps used; no missing settlements filled with zero. A longer interval alone does not establish a missing payment.")
    return result


def compare_common(base, protect):
    a = {t["signal_id"]: t for t in records(base) if t["kind"] == "trade"}
    b = {t["signal_id"]: t for t in records(protect) if t["kind"] == "trade"}
    matched = []
    for sid in sorted(a.keys() & b.keys()):
        x, y = a[sid], b[sid]
        assert x["entry_time"] == y["entry_time"] and abs(x["entry"] - y["entry"]) < 1e-12 and abs(x["distance"] - y["distance"]) < 1e-12
        matched.append(dict(signal_id=sid, base_reason=x["reason"], protect_reason=y["reason"], base_net_r=x["net_r"], protect_net_r=y["net_r"], delta_net_r=y["net_r"]-x["net_r"], delta_at_protect_quantity=(y["net_r"]-x["net_r"])*y["cash_r"]))
    only_a = [a[s] for s in sorted(a.keys()-b.keys())]
    only_b = [b[s] for s in sorted(b.keys()-a.keys())]
    fixed = []
    for sid, y in b.items():
        if sid in a:
            x = a[sid]
            base_net = ((x["exit"]-x["entry"])*x["pointvalue"] - x["commission"]/x["qty"]) * y["qty"]
            method = "matched TradingView fill path, rescaled to protected-entry quantity"
        elif y["reason"] == "TARGET":
            # This extension is exact for Trial 0 versus Trial 3 only: identical
            # target/market exits, and the unprotected stop is always lower.
            # A long that survives the higher protective stop to TARGET also
            # survives the lower initial stop; removing protection changes no
            # remaining order, holding clock, or threshold on that entry path.
            assert all(t["trial"] == 0 for t in a.values()) and y["trial"] == 3
            base_net = y["net"]
            method = "counterfactual by nested-stop invariant: observed TARGET survives stricter stop"
        else:
            raise ValueError("Unmatched non-target entry requires independent bar-path replay")
        fixed.append(dict(signal_id=sid, entry=y["entry"], initial_r=y["distance"], qty=y["qty"], no_protection_net=base_net, protection_net=y["net"], delta=y["net"]-base_net, method=method))
    sizing_effect = sum(((a[s]["exit"]-a[s]["entry"])*a[s]["pointvalue"]-a[s]["commission"]/a[s]["qty"])*(b[s]["qty"]-a[s]["qty"]) for s in a.keys() & b.keys())
    delta = sum(y["net"] for y in b.values())-sum(x["net"] for x in a.values())
    direct = sum(r["delta"] for r in fixed)
    extra = sum(t["net"] for t in only_b)-sum(t["net"] for t in only_a)
    assert abs(delta - direct - extra - sizing_effect) < 1e-6
    return dict(method="Same signal ID, actual entry/time and initial R. Normalize quantity with Net R. Fixed-entry diagnostic is not a capital-constrained equity curve.", matched=matched, base_only=only_a, protect_only=only_b, delta_net_r=sum(r["delta_net_r"] for r in matched), delta_at_protect_quantity=sum(r["delta_at_protect_quantity"] for r in matched), fixed_entries=fixed, fixed_entry_no_protection_net=sum(r["no_protection_net"] for r in fixed), fixed_entry_protection_net=sum(r["protection_net"] for r in fixed), decomposition=dict(full_strategy_delta=delta, exit_rule_effect=direct, added_entry_effect=extra, equity_sizing_effect=sizing_effect))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--capture")
    parser.add_argument("--fetch-funding", nargs="?", const="SOPHUSDT")
    parser.add_argument("--analyze", action="store_true")
    args = parser.parse_args()
    if args.capture:
        capture(args.capture)
    if args.fetch_funding:
        fetch_funding(args.fetch_funding)
    if args.analyze:
        result = {p.stem: analyze_file(p) for p in sorted(OUT.glob("*.csv"))}
        base, protect = OUT/"soph_trial0_window2_slip10_limit0.csv", OUT/"soph_trial3_window2_slip10_limit0.csv"
        if base.exists() and protect.exists():
            result["matched_entry_comparison"] = compare_common(base, protect)
        (OUT/"analysis.json").write_text(json.dumps(result, indent=2, ensure_ascii=False))
        for key, r in result.items():
            if "audit" in r:
                print(json.dumps({"run": key, "audit": r["audit"], "pf": r["pf"], "equal_R_pf": r["equal_R_pf"], "funding": {k:v for k,v in r.get("funding",{}).items() if k not in ("ledger","method")}}))
            else:
                print(json.dumps({"comparison": key, "matched":len(r["matched"]), "base_only":len(r["base_only"]), "protect_only":len(r["protect_only"]), "delta_net_r":r["delta_net_r"], "delta_at_protect_quantity":r["delta_at_protect_quantity"]}))


if __name__ == "__main__":
    main()
