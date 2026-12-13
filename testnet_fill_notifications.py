"""Deliver confirmed Top50 demo fills independently of the trading process."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pipeline_utils import PipelineBusyError, atomic_write_json, exclusive_lock
from telegram_delivery import DEFAULT_CONFIG, TelegramClient, read_config
from testnet_fill_events import build_fill_events
from testnet_fill_messages import format_fill_message


DEFAULT_DIRECTORY = Path(__file__).resolve().parent / "data" / "execution"
RECEIPTS = "fill_notification_receipts.json"
HEALTH = "fill_notification_health.json"


def _now():
    return datetime.now(timezone.utc).isoformat()


def _receipts(path):
    if not path.exists():
        state = {"schema_version": 1, "delivered": {}}
        atomic_write_json(path, state)
        return state
    state = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(state, dict) or state.get("schema_version") != 1
            or not isinstance(state.get("delivered"), dict)):
        raise ValueError("INVALID_FILL_RECEIPTS")
    for receipt in state["delivered"].values():
        if (not isinstance(receipt, dict) or type(receipt.get("message_id")) is not int
                or receipt["message_id"] <= 0):
            raise ValueError("INVALID_FILL_RECEIPT")
    return state


def _deliver_locked(directory, config_path):
    health = {"schema_version": 1, "checked_at": _now(), "status": "ok",
              "source_as_of": None, "pending_count": None, "sent_count": 0}
    stage = "source"
    try:
        # The execution service atomically publishes ledger entries, orders,
        # events and the session configuration together in this one file.
        status = json.loads((directory / "status.json").read_text(encoding="utf-8"))
        observed = datetime.fromisoformat(status["as_of"].replace("Z", "+00:00"))
        if observed.tzinfo is None:
            raise ValueError("MISSING_SOURCE_OFFSET")
        health["source_as_of"] = observed.astimezone(timezone.utc).isoformat()
        events = build_fill_events(status)
        stage = "receipts"
        path = directory / RECEIPTS
        state = _receipts(path)
        pending = [event for event in events if event["event_id"] not in state["delivered"]]
        health["pending_count"] = len(pending)
        if pending:
            stage = "telegram_config"
            config = read_config(config_path)
            client = TelegramClient(config["bot_token"])
            for event in pending:
                stage = "format"
                message = format_fill_message(event)
                stage = "telegram_send"
                response = client.send_html(config["chat_id"], message)
                if (not isinstance(response, dict) or type(response.get("message_id")) is not int
                        or response["message_id"] <= 0):
                    raise ValueError("NO_TELEGRAM_MESSAGE_ID")
                stage = "save_receipt"
                state["delivered"][event["event_id"]] = {
                    "message_id": response["message_id"], "sent_at": _now()}
                atomic_write_json(path, state)
                health["sent_count"] += 1
                health["pending_count"] -= 1
    except Exception as exc:
        # Telegram/network exceptions or malformed input can contain sensitive
        # values. Expose only the component and the exception type.
        health.update(status="retry_pending", error_stage=stage, error_type=type(exc).__name__)
    atomic_write_json(directory / HEALTH, health)
    return health


def deliver_once(directory=DEFAULT_DIRECTORY, config_path=DEFAULT_CONFIG):
    directory = Path(directory)
    try:
        with exclusive_lock(directory / ".fill_notifications.lock"):
            return _deliver_locked(directory, Path(config_path))
    except PipelineBusyError:
        return {"status": "busy"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", required=True)
    parser.add_argument("--directory", type=Path, default=DEFAULT_DIRECTORY)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    args = parser.parse_args(argv)
    try:
        health = deliver_once(args.directory, args.config)
    except OSError as exc:
        print(f"Fill notification storage error: {type(exc).__name__}", file=sys.stderr)
        return 1
    return int(health["status"] == "retry_pending")


if __name__ == "__main__":
    raise SystemExit(main())
