"""Deliver urgent safety alerts and confirmed Demo fills outside the trading process."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pipeline_utils import PipelineBusyError, atomic_write_json, exclusive_lock
from telegram_delivery import DEFAULT_CONFIG, TelegramClient, read_config
from testnet_fill_events import build_fill_events, build_safety_events
from testnet_fill_messages import format_fill_message, format_safety_message


DEFAULT_DIRECTORY = Path(__file__).resolve().parent / "data" / "execution"
RECEIPTS = "fill_notification_receipts.json"
HEALTH = "fill_notification_health.json"
ALERT_BATCH_SIZE = 12  # Keep bounded HTML messages even after an extended outage.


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
    queue = state.get("pending_safety", {})
    if not isinstance(queue, dict) or any(
            not isinstance(item, dict) or item.get("kind") != "safety"
            or item.get("event_id") != key or key in state["delivered"]
            for key, item in queue.items()):
        raise ValueError("INVALID_SAFETY_QUEUE")
    return state


def _deliver_locked(directory, config_path):
    health = {"schema_version": 1, "checked_at": _now(), "status": "ok",
              "source_as_of": None, "pending_count": None, "sent_count": 0}
    stage = "receipts"
    try:
        path = directory / RECEIPTS
        state = _receipts(path)
        queue = state.setdefault("pending_safety", {})
        events, alerts, source_error = [], [], None
        try:
            # A malformed fill must not block safety alerts. The persisted queue
            # can also drain while the execution service is restarting.
            status = json.loads((directory / "status.json").read_text(encoding="utf-8"))
            observed = datetime.fromisoformat(status["as_of"].replace("Z", "+00:00"))
            if observed.tzinfo is None:
                raise ValueError("MISSING_SOURCE_OFFSET")
            health["source_as_of"] = observed.astimezone(timezone.utc).isoformat()
            alerts = build_safety_events(status)
            events = build_fill_events(status)
        except Exception as exc:
            source_error = exc
        previous = len(queue)
        for alert in alerts:
            if alert["event_id"] not in state["delivered"]:
                queue.setdefault(alert["event_id"], alert)
        if len(queue) != previous:
            # Persist transient API and halt incidents before attempting delivery.
            stage = "save_safety"
            atomic_write_json(path, state)
        alerts = list(queue.values())
        pending = [alerts[i:i + ALERT_BATCH_SIZE] for i in range(0, len(alerts), ALERT_BATCH_SIZE)]
        pending.extend([event] for event in events if event["event_id"] not in state["delivered"])
        health["pending_count"] = len(pending)
        health["pending_safety_count"] = len(queue)
        if pending:
            stage = "telegram_config"
            config = read_config(config_path)
            client = TelegramClient(config["bot_token"])
            for batch in pending:
                stage = "format"
                message = (format_safety_message(batch) if batch[0]["kind"] == "safety"
                           else format_fill_message(batch[0]))
                stage = "telegram_send"
                response = client.send_html(config["chat_id"], message)
                if (not isinstance(response, dict) or type(response.get("message_id")) is not int
                        or response["message_id"] <= 0):
                    raise ValueError("NO_TELEGRAM_MESSAGE_ID")
                stage = "save_receipt"
                receipt = {"message_id": response["message_id"], "sent_at": _now()}
                for event in batch:
                    state["delivered"][event["event_id"]] = receipt
                    queue.pop(event["event_id"], None)
                atomic_write_json(path, state)
                health["sent_count"] += 1
                health["pending_count"] -= 1
                health["pending_safety_count"] = len(queue)
        if source_error is not None:
            stage = "source"
            raise source_error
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
