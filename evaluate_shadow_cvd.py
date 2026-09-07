#!/usr/bin/env python3
"""Evaluate old-volume and shadow-CVD factor IC from the research ledger."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
from statistics import fmean
from typing import Sequence

from pipeline_utils import atomic_write_json


def _average_ranks(values: Sequence[float]) -> list[float]:
    """Return 1-based average ranks, including deterministic tie handling."""
    order = sorted(range(len(values)), key=lambda index: values[index])
    ranks = [0.0] * len(values)
    start = 0
    while start < len(order):
        end = start + 1
        while end < len(order) and values[order[end]] == values[order[start]]:
            end += 1
        average = (start + 1 + end) / 2.0
        for index in order[start:end]:
            ranks[index] = average
        start = end
    return ranks


def _pearson(left: Sequence[float], right: Sequence[float]) -> float | None:
    if len(left) != len(right) or len(left) < 3:
        return None
    left_mean = fmean(left)
    right_mean = fmean(right)
    numerator = sum((x - left_mean) * (y - right_mean) for x, y in zip(left, right))
    denominator = math.sqrt(
        sum((x - left_mean) ** 2 for x in left)
        * sum((y - right_mean) ** 2 for y in right)
    )
    return None if denominator <= 0 else numerator / denominator


def spearman(left: Sequence[float], right: Sequence[float]) -> float | None:
    return _pearson(_average_ranks(left), _average_ranks(right))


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
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    connection = sqlite3.connect(args.database)
    connection.row_factory = sqlite3.Row
    try:
        report = build_ic_report(connection)
    finally:
        connection.close()
    atomic_write_json(args.output, report)
    print(json.dumps(report["summary"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
