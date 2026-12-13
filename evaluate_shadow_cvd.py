#!/usr/bin/env python3
"""Publish net-return factor diagnostics alongside the historical gross IC report."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
from statistics import fmean
from contextlib import closing

from factor_research import build_factor_report, spearman

from pipeline_utils import atomic_write_json


def build_ic_report(connection: sqlite3.Connection) -> dict[str, object]:
    rows = connection.execute(
        """
        SELECT run_id, symbol, old_vol_score, shadow_cvd_score,
               forward_4h_ret, forward_24h_ret
        FROM shadow_factor_observations
        WHERE forward_4h_ret IS NOT NULL OR forward_24h_ret IS NOT NULL
        ORDER BY run_id, symbol
        """
    ).fetchall()
    by_run: dict[str, list[sqlite3.Row]] = {}
    for row in rows:
        by_run.setdefault(str(row["run_id"]), []).append(row)

    run_results: list[dict[str, object]] = []
    for run_id, run_rows in by_run.items():
        result: dict[str, object] = {"run_id": run_id, "symbols": len(run_rows)}
        for horizon in ("4h", "24h"):
            return_field = f"forward_{horizon}_ret"
            eligible = [row for row in run_rows if row[return_field] is not None]
            result[f"observations_{horizon}"] = len(eligible)
            if len(eligible) < 3:
                result[f"old_volume_ic_{horizon}"] = None
                result[f"shadow_cvd_ic_{horizon}"] = None
                continue
            returns = [float(row[return_field]) for row in eligible]
            result[f"old_volume_ic_{horizon}"] = spearman(
                [float(row["old_vol_score"]) for row in eligible], returns
            )
            result[f"shadow_cvd_ic_{horizon}"] = spearman(
                [float(row["shadow_cvd_score"]) for row in eligible], returns
            )
        run_results.append(result)

    summary: dict[str, object] = {}
    for factor in ("old_volume", "shadow_cvd"):
        for horizon in ("4h", "24h"):
            key = f"{factor}_ic_{horizon}"
            values: list[float] = []
            for row in run_results:
                value = row.get(key)
                if isinstance(value, (int, float)) and math.isfinite(float(value)):
                    values.append(float(value))
            summary[f"mean_{key}"] = fmean(values) if values else None
            summary[f"positive_{key}_ratio"] = (
                sum(value > 0 for value in values) / len(values) if values else None
            )
            summary[f"runs_{key}"] = len(values)

    return {
        "generated_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "return_basis": "legacy gross_return_pct, after modeled slippage, before fees and funding",
        "method": "per-run cross-sectional Spearman rank IC; summary is the arithmetic mean of run ICs",
        "minimum_symbols_per_run": 3,
        "summary": summary,
        "runs": run_results,
        "decision_gate": "shadow only; do not replace the production factor without walk-forward validation",
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=Path("data/binance_research.sqlite3"))
    parser.add_argument("--output", type=Path, default=Path("data/shadow_cvd_ic_report.json"))
    parser.add_argument("--net-output", type=Path,
                        help="Net factor report. Defaults to net_factor_report.json next to --output.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    net_path = args.net_output or args.output.with_name("net_factor_report.json")
    database = args.database.resolve()
    if (len({database, net_path.resolve(), args.output.resolve()}) != 3
            or any(p.suffix.lower() != ".json" for p in (net_path, args.output))):
        raise ValueError("Use two separate JSON report files outside the database")
    # Use one consistent read snapshot. Never create an empty database on a typo.
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=10)) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        report = build_ic_report(connection)
        net = build_factor_report(connection)
    net["generated_utc"] = report["generated_utc"]
    json.dumps(net, allow_nan=False)
    atomic_write_json(net_path, net)
    atomic_write_json(args.output, report)
    print(json.dumps(dict(report["summary"], net_report=str(net_path),
                          net_status=net["status"], net_coverage=net["coverage"]), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
