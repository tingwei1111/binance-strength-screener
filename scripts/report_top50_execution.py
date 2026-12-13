"""Generate a local read-only report for Grok; does not send messages or orders."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from top50_execution_report import write_execution_report
from top50_observability import read_timing_shadow_report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=ROOT / "data")
    parser.add_argument("--output", type=Path, required=True, help="JSON output; companion .md is also written")
    parser.add_argument("--lookback-hours", type=int, default=168)
    args = parser.parse_args()
    if args.output.suffix.lower() == ".md":
        parser.error("--output must be different from its companion Markdown file")
    now = datetime.now(timezone.utc)
    try:
        shadow = read_timing_shadow_report(args.data, now=now)
    except Exception as exc:
        # Keep the execution diagnostics available if the independent research cache fails.
        print(f"Timing comparison unavailable ({type(exc).__name__})", file=sys.stderr)
        shadow = None
    report = write_execution_report(args.data, args.output, args.output.with_suffix(".md"),
                                    now=now, lookback_hours=args.lookback_hours, shadow_summary=shadow)
    print(json.dumps({"output": str(args.output), "can_authorize_execution": False,
                      "ledger_counts_cumulative": report["execution"]["ledger_counts_cumulative"]}))
