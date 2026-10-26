"""Run a pipeline in an owned process group and clean up timed-out descendants."""

from __future__ import annotations

import os
import signal
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path


def _stop_group(process: subprocess.Popen, grace_seconds: float = 1.0):
    """Terminate the entire group, including children that outlive its leader."""
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        output = process.communicate(timeout=grace_seconds)
    except subprocess.TimeoutExpired:
        output = None
    finally:
        # Even if the leader exited promptly, an inherited child may ignore TERM.
        # Kill the group before allowing another pipeline to acquire its lock.
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    return process.communicate() if output is None else output


def run_process_tree(
    command: Sequence[str], *, timeout: float,
    cwd: str | Path | None = None,
    env: Mapping[str, str] | None = None,
    capture_output: bool = False,
    text: bool = False,
) -> subprocess.CompletedProcess:
    """Like ``subprocess.run``, with timeout cleanup for an entire POSIX group.

    Pipeline stages must inherit this group (no nested ``start_new_session``).
    A timeout is reported only after the group has been signalled and its leader
    reaped, so an ordinary scheduler retry cannot overlap surviving stages.
    """
    process = subprocess.Popen(
        command, cwd=cwd, env=env, text=text, start_new_session=True,
        stdout=subprocess.PIPE if capture_output else None,
        stderr=subprocess.PIPE if capture_output else None,
    )
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        stdout, stderr = _stop_group(process)
        exc.output, exc.stderr = stdout, stderr
        raise
    except BaseException:
        _stop_group(process)
        raise
    return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)
