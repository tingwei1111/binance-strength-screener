"""Publish the V2.13 diagnostic report from committed local inputs."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from pipeline_postprocess import SnapshotError, job_directory
from pipeline_utils import PipelineBusyError, atomic_write_json, atomic_write_text, exclusive_lock, parse_utc
from strategy_policy import ONE_R_STRATEGY_VERSIONS, row_strategy_version
from top50_direction_archive import (
    cached_closed_klines, closed_candle_cache, committed_derivative_inputs, signal_boundary_ms,
    verified_archive_json,
)

DIAGNOSTICS_VERSION = "2.13.0"
REPORT = "top50_strategy_diagnostics"
RANKING = "binance_strength_ranking.json"
DERIVATIVES = "binance_derivatives_top50.json"
HISTORY = "binance_derivatives_history.json"
PENDING = "pending_execution.json"


def paired_oi(directory, signal, ranking, derivatives, histories):
    from derivatives_enrichment import oi_diagnostics_from_history

    ranked = sorted((r for r in ranking["ranking"] if 1 <= int(r["strength_rank"]) <= 50),
                    key=lambda r: int(r["strength_rank"]))
    symbols = {r["symbol"]: r for r in derivatives["symbols"]}
    rebuild = any("oi_diagnostics" not in symbols.get(r["symbol"], {}) for r in ranked)
    boundary = signal_boundary_ms(signal)
    rows = []
    with (closed_candle_cache(directory) if rebuild else nullcontext()) as db:
        for candidate in ranked:
            symbol = candidate["symbol"]
            row = symbols.get(symbol, {})
            if "oi_diagnostics" in row:
                diag = row["oi_diagnostics"]
                if diag.get("signal_bar_close_utc") != signal or diag.get("schema_version") != DIAGNOSTICS_VERSION:
                    raise SnapshotError("invalid published OI diagnostic identity")
                source = "published"
            else:
                history = histories.get(symbol, {})
                bars = None if history.get("futures_price_history") else cached_closed_klines(db, symbol, boundary)
                diag = oi_diagnostics_from_history(
                    history, signal_bar_close_utc=signal,
                    healthy_pullback=candidate.get("healthy_pullback"), public_klines=bars,
                )
                source = "reconstructed"
            rows.append({"symbol": symbol, "source": source,
                         "published_oi_trade_allowed": row.get("oi_trade_allowed"), **diag})

    summary = {"total": len(rows), "sources": dict(Counter(r["source"] for r in rows)),
               "paired_both": sum(r["paired_both_windows"] for r in rows),
               "gate_differs": sum(r["trade_allowed_differs"] is True for r in rows),
               "gate_compared": sum(r["trade_allowed_differs"] is not None for r in rows),
               "both_allow": sum(r["notional_trade_allowed"] is True and r["contract_trade_allowed"] is True for r in rows),
               "only_contract_allows": sum(r["notional_trade_allowed"] is False and r["contract_trade_allowed"] is True for r in rows),
               "only_notional_allows": sum(r["notional_trade_allowed"] is True and r["contract_trade_allowed"] is False for r in rows),
               "windows": {}, "incomplete_symbols": [r["symbol"] for r in rows if not r["paired_both_windows"]]}
    for horizon in ("4h", "24h"):
        windows = [r["windows"][horizon] for r in rows]
        summary["windows"][horizon] = {"paired": sum(w["available"] for w in windows),
                                       "quadrant_differs": sum(w["quadrant_differs"] is True for w in windows)}
    return {"summary": summary, "rows": rows}


def _source_id(commit):
    artifacts = commit.get("artifacts", {})
    return (commit.get("status"), commit.get("execution_id"), commit.get("signal_bar_close_utc"),
            *(artifacts.get(name) for name in (RANKING, DERIVATIVES, PENDING)))


def _build(directory, commit, *, current_monitor=True):
    from top50_gate_diagnostics import build_gate_diagnostics
    from top50_sizing_diagnostics import sizing_summary

    run = commit["execution_id"]
    job = json.loads((job_directory(directory, run) / "job.json").read_bytes())
    archive, manifest, ranking, derivatives, histories = committed_derivative_inputs(directory, job)
    if (run != job["execution_id"] or job["signal_bar_close_utc"] != commit["signal_bar_close_utc"]
            or any(commit["artifacts"][name] != manifest[name] for name in (RANKING, DERIVATIVES))):
        raise SnapshotError("diagnostic inputs do not match the current publication")
    published_pending = verified_archive_json(archive, PENDING, manifest)
    # The monitor can change pending between reads. Only consume bytes covered by the current receipt.
    pending = verified_archive_json(directory, PENDING, commit["artifacts"]) if current_monitor else None
    if pending is not None and (pending.get("execution_id") != run
                                or pending.get("signal_bar_close_utc") != job["signal_bar_close_utc"]):
        raise SnapshotError("pending diagnostics belong to another publication")
    versions = ranking["metadata"]["versions"]
    if versions["strategy_version"] not in ONE_R_STRATEGY_VERSIONS:
        raise SnapshotError("unsupported diagnostic strategy version")
    for source in (commit.get("versions"), job.get("versions"), published_pending.get("strategy_versions"),
                   (pending or {}).get("strategy_versions")):
        if source is not None and (not isinstance(source, dict) or any(
                source.get(key) != versions[key] for key in ("strategy_version", "strategy_config_hash"))):
            raise SnapshotError("strategy diagnostics version or configuration mismatch")
    for payload in (published_pending, pending or {}):
        if any(row_strategy_version(row) != versions["strategy_version"] for row in payload.get("candidates", [])):
            raise SnapshotError("strategy diagnostics candidate version mismatch")
    signal = job["signal_bar_close_utc"]
    gate = build_gate_diagnostics(ranking, derivatives, published_pending)
    return {
        "diagnostics_version": DIAGNOSTICS_VERSION, "can_authorize_execution": False,
        "status": "complete", "execution_id": run, "signal_bar_close_utc": signal,
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "strategy_version": versions["strategy_version"], "strategy_config_hash": versions["strategy_config_hash"],
        "published_utc": job["data_commit"]["committed_utc"], "monitor_checked_utc": (pending or {}).get("checked_utc"),
        "sources": {"archive_sha256": {k: manifest[k]["sha256"] for k in (RANKING, DERIVATIVES, HISTORY, PENDING)},
                    "current_pending_sha256": commit["artifacts"][PENDING]["sha256"] if current_monitor else None},
        "oi": paired_oi(directory, signal, ranking, derivatives, histories), "gates": gate,
        "sizing": sizing_summary(ranking, pending),
    }


def replay_publication(directory, execution_id, output_dir):
    """Replay 4H decisions independently of the mutable watcher and its latest report."""
    directory = Path(directory)
    job = json.loads((job_directory(directory, execution_id) / "job.json").read_bytes())
    if job.get("execution_id") != execution_id:
        raise SnapshotError("requested diagnostic run does not match archive job")
    report = _build(directory, job["data_commit"], current_monitor=False)
    dest = Path(output_dir) / execution_id
    atomic_write_json(dest / (REPORT + ".json"), report)
    atomic_write_text(dest / (REPORT + ".md"), render_diagnostics(report, replay=True))
    return {"status": "complete", "execution_id": execution_id, "report": str(dest / (REPORT + ".md"))}


def refresh_strategy_diagnostics(directory):
    directory = Path(directory)
    def current():
        return json.loads((directory / "data_commit.json").read_bytes())

    with exclusive_lock(directory / ".top50_strategy_diagnostics.lock"):
        for attempt in range(2):
            commit = current()
            if commit.get("status") != "committed":
                return {"status": "awaiting_publication"}
            try:
                report = _build(directory, commit)
                markdown = render_diagnostics(report)
            except (OSError, ValueError, KeyError, SnapshotError):
                if attempt == 0 and _source_id(commit) != _source_id(current()):
                    continue
                raise
            if _source_id(commit) != _source_id(current()):
                continue
            atomic_write_json(directory / (REPORT + ".json"), report)
            atomic_write_text(directory / (REPORT + ".md"), markdown)
            return {"status": "complete", "diagnostics_version": DIAGNOSTICS_VERSION,
                    "execution_id": report["execution_id"], "generated_utc": report["generated_utc"]}
        return {"status": "publication_changed"}


def render_diagnostics(report, *, replay=False):
    from top50_sizing_diagnostics import render_sizing

    oi = report["oi"]["summary"]
    gates = report["gates"]
    g = gates["summary"]
    taipei = ZoneInfo("Asia/Taipei")
    boundary = (parse_utc(report["signal_bar_close_utc"]) + timedelta(milliseconds=1)).astimezone(taipei)
    generated = parse_utc(report["generated_utc"]).astimezone(taipei)
    lines = [
        "# Binance Top50 策略診斷", "",
        f"診斷版 V{report['diagnostics_version']}，正式策略 V{report['strategy_version']}。"
        f"本輪 4H 收盤為台北 {boundary:%Y-%m-%d %H:%M}，報告更新於 {generated:%m-%d %H:%M:%S}。", "",
        "## 正式多單卡在哪一層", "",
        f"Top50 共 {g['top50_count']} 檔，第一層放行 {g['base_pass_count']} 檔、阻擋 {g['base_blocked_count']} 檔，"
        f"資料不足以判定 {g['base_unknown_count']} 檔。已過第一層的標的中，第二層再擋下 "
        f"{g['derivative_blocked_after_base_count']} 檔。", "",
        f"對全榜獨立檢查合約條件，{g['derivative_blocked_count']} 檔會被阻擋，其中有 "
        f"{g['multiple_derivative_blockers_count']} 檔同時觸及多個阻擋原因。"
        f"正式策略的 OI 門檻擋下 {g['oi_block_count']} 檔，OI 狀態未知 {g['oi_unknown_count']} 檔。"
        f"目標名目深度通過 {g['depth_pass_count']} 檔、不足 {g['depth_fail_count']} 檔、未知 {g['depth_unknown_count']} 檔。",
        "", "| 篩選層級 | 逐項阻擋原因 | 觸及檔數（可重疊） |", "|---|---|---:|",
    ]
    def reasons(codes):
        return "、".join(gates["labels"].get(k, k) for k in codes)

    for name, field in (("第一層", "base_blocker_counts"), ("全榜合約檢查", "derived_blocker_counts")):
        for code, count in sorted(g[field].items(), key=lambda pair: (-pair[1], pair[0])):
            lines.append(f"| {name} | {reasons([code])} | {count} |")
    lines += ["", "## 合約數與 USDT 名目 OI", "",
              f"在兩個視窗都有完整資料的 {oi['paired_both']}/{oi['total']} 檔中，"
              f"有 {oi['gate_differs']} 檔因 OI 口徑改變多方 OI 放行結果（可判定 {oi['gate_compared']} 檔）。"
              f"兩種口徑皆放行 {oi['both_allow']} 檔，僅合約數放行 {oi['only_contract_allows']} 檔，"
              f"僅名目放行 {oi['only_notional_allows']} 檔。"
              "兩種算法配對同一批合約收盤價，24 小時需要連續七個 4 小時觀測點。", "",
              "| 觀測視窗 | 可配對檔數 | 象限不同檔數 |", "|---|---:|---:|"]
    for horizon, window in oi["windows"].items():
        lines.append(f"| {horizon} | {window['paired']} | {window['quadrant_differs']} |")
    if oi["incomplete_symbols"]:
        lines += ["", "缺少完整配對的標的為 " + "、".join(oi["incomplete_symbols"]) + "。"]
    lines += ["", f"本輪有 {oi['sources'].get('published', 0)} 檔使用發布時保存的雙口徑紀錄，"
              f"{oi['sources'].get('reconstructed', 0)} 檔使用封存 OI 與已收盤的合約 K 線重建。"
              "逐時端點、原始數值與缺格時間列在 JSON。", ""]
    if replay:
        lines += ["封存重播顯示 4H 發布當刻的計畫，15 分鐘成交估價需另查該計畫的歷史監控紀錄。", ""]
    elif report["monitor_checked_utc"]:
        checked = parse_utc(report["monitor_checked_utc"]).astimezone(taipei)
        lines += [f"最近一次配對的 15 分鐘監控為台北 {checked:%m-%d %H:%M:%S}。", ""]
    lines.extend(render_sizing(report["sizing"]))
    lines += ["", "## 每檔的實際篩選結果", "",
              "合約檢查欄列出每檔獨立觀測到的硬門檻。第一層已擋下時，該幣的正式流程在第一層結束。"
              "完整 JSON 另列提示、正面條件、未識別的原因及發布當刻的待確認紀錄。", "",
              "| 排名 | 標的 | 第一層 | 合約檢查 |", "|---:|---|---|---|"]
    states = {"pass": "通過", "blocked": "阻擋", "caution": "謹慎放行", "normal": "通過", "unknown": "未知"}
    for row in gates["rows"]:
        base, deriv = row["base"], row["derivatives"]
        base_text = reasons(base["blockers"]) or states.get(base["status"], base["status"])
        deriv_text = reasons(deriv["hard_blockers"]) or states.get(deriv["status"], deriv["status"])
        lines.append(f"| {row['strength_rank']} | {row['symbol']} | {base_text} | {deriv_text} |")
    links = f"[逐幣完整資料]({REPORT}.json)"
    if not replay:
        links += " · [4 倍、20 倍與 1R／2R 追蹤](top50_forward_studies.md)"
    lines += ["", links]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, default=Path(__file__).resolve().parent / "data")
    parser.add_argument("--execution-id", help="Replay and save the named committed 4H bar separately.")
    args = parser.parse_args()
    try:
        result = (replay_publication(args.directory, args.execution_id, args.directory / "top50_diagnostics_replays")
                  if args.execution_id else refresh_strategy_diagnostics(args.directory))
    except PipelineBusyError:
        result = {"status": "diagnostics_busy"}
    print(json.dumps(result, ensure_ascii=False))
