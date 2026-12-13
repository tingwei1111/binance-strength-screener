"""Read-only audit of saved executor evidence; never imports a trading client."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3


def audit(root: Path) -> dict:
    directory = root / "data/execution"
    sources = {}

    def read(relative: str) -> bytes:
        path = directory / relative
        raw = path.read_bytes()
        sources[str(path)] = {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        return raw

    status = json.loads(read("status.json"))
    rows, malformed = [], 0
    for line in read("logs/service.stdout.log").splitlines():
        try:
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError("not an object")
            rows.append(row)
        except (ValueError, TypeError):
            malformed += 1
    groups = {}
    for row in rows:
        for decision in row.get("decisions", []):
            key = (decision.get("signal_id"), decision.get("result"))
            item = groups.setdefault(key, {**decision, "observations": 0,
                                          "first_at": row.get("at"), "last_at": row.get("at")})
            item["observations"] += 1
            item["last_at"] = row.get("at")
    with sqlite3.connect((directory / "ledger.sqlite3").resolve().as_uri() + "?mode=ro", uri=True) as conn:
        conn.execute("BEGIN")
        entries = []
        for mode, sid, state, signal_json, created, updated in conn.execute(
                "SELECT mode,signal_id,status,signal_json,created_at,updated_at FROM execution_signals"):
            signal = json.loads(signal_json)
            entries.append({"mode": mode, "signal_id": sid, "status": state,
                            "symbol": signal.get("symbol"), "source": signal.get("source"),
                            "test_only": signal.get("test_only"), "created_at": created, "updated_at": updated})
        orders = [dict(zip(("mode", "kind", "status", "count"), row)) for row in conn.execute(
            "SELECT mode,kind,status,count(*) FROM execution_orders GROUP BY mode,kind,status")]
        conn.rollback()
    config_keys = ("mode", "enabled", "submit_orders", "leverage", "max_margin_usdt",
                   "max_notional_usdt", "max_risk_usdt", "max_daily_loss_usdt", "max_open_positions")
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(), "sources": sources,
        "status": {k: status.get(k) for k in ("as_of", "state", "mode", "halted", "input_status")},
        "config": {k: status.get("config", {}).get(k) for k in config_keys},
        "log_range": {"first": rows[0].get("at") if rows else None,
                      "last": rows[-1].get("at") if rows else None,
                      "rows": len(rows), "malformed_rows": malformed},
        "states": dict(Counter(row.get("state") for row in rows)),
        "decisions_by_signal_and_reason": list(groups.values()),
        "ledger_entries": entries, "orders_by_kind_and_status": orders,
        "formal_screener_ledger_entries": sum(e["source"] == "screener" and e["test_only"] is False for e in entries),
        "limitations": ["Saved local evidence only; no exchange account query.",
                        "Repeated polling decisions are not distinct orders.",
                        "The log begins after some earlier research READY observations.",
                        "Status, logs and ledger are read separately; each is an observation snapshot."],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = audit(args.root.resolve())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"output": str(args.output), "decision_groups": len(result["decisions_by_signal_and_reason"]),
                      "formal_screener_ledger_entries": result["formal_screener_ledger_entries"]}))
