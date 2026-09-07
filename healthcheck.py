#!/usr/bin/env python3
"""Best-effort external heartbeat pings without leaking webhook URLs."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import os
import urllib.error
import urllib.request


class PingState(str, Enum):
    START = "start"
    SUCCESS = "success"
    FAILURE = "fail"


@dataclass(frozen=True)
class PingResult:
    attempted: bool
    delivered: bool
    state: PingState
    error: str | None = None


def _state_url(base_url: str, state: PingState) -> str:
    clean = base_url.rstrip("/")
    if state is PingState.SUCCESS:
        return clean
    return f"{clean}/{state.value}"


def ping_healthcheck(
    state: PingState,
    *,
    base_url: str | None = None,
    timeout_seconds: float = 8.0,
) -> PingResult:
    """Send a Healthchecks-compatible ping; failures never hide pipeline status."""
    url = (base_url or os.environ.get("HEALTHCHECK_PING_URL") or "").strip()
    if not url:
        return PingResult(False, False, state)
    try:
        request = urllib.request.Request(
            _state_url(url, state),
            method="GET",
            headers={"User-Agent": "binance-strength-healthcheck/1.0"},
        )
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            delivered = 200 <= int(response.status) < 300
        return PingResult(True, delivered, state, None if delivered else "non-2xx response")
    except (OSError, urllib.error.URLError, ValueError) as exc:
        # Never include the URL because webhook paths are credentials.
        return PingResult(True, False, state, f"{type(exc).__name__}: request failed")
