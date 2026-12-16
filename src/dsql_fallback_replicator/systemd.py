# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What systemd knows of the service: its state read with ``systemctl show``, said in one line.

``read_unit`` answers None where there is no systemd (a workstation, a checkout, the tests'
default), and every caller then says what it says today. Nothing here imports the rest of the
tool: the service verbs, status, the configuration writes and the resync build on it.

A resync in the background runs as a transient unit of its own (``RESYNC_UNIT``), started with
``systemd-run`` as the service user, so that it outlives the session that started it and its
log is in the journal next to run's.
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable, Literal, Optional

if TYPE_CHECKING:
    from .activity import Entry

UNIT = "dsql-fallback-replicator"
RESYNC_UNIT = "dsql-fallback-replicator-resync"      # the transient unit of a background resync

# The same three words as runnable.Phase (after_config_change takes it).
Phase = Literal["active", "stopped", "never"]

# What run's exit codes mean to systemd (deploy/dsql-fallback-replicator.service:
# Restart=on-failure, RestartPreventExitStatus=2 3 4, SuccessExitStatus=4).
EXIT_MEANINGS = {1: "a crash: systemd restarts it", 2: "an operator must act: not restarted",
                 3: "restarts suppressed (sentinel)", 4: "frozen by rollback"}

# How systemd ended the main process when it did not exit with a code of its own (Result=).
# "success" without a code: a stop signal (systemctl stop, SIGTERM) ended it, which systemd counts as clean.
_RESULTS = {"success": "stopped by a signal", "signal": "killed by a signal",
            "core-dump": "killed by a signal (core dump)", "timeout": "a timeout",
            "watchdog": "the watchdog stopped it", "start-limit-hit": "restarted too often (start limit)",
            "oom-kill": "out of memory"}

PROPERTIES = ("LoadState", "ActiveState", "SubState", "Result", "ExecMainCode", "ExecMainStatus", "MainPID",
              "NRestarts", "ActiveEnterTimestamp", "InactiveEnterTimestamp", "ExecMainExitTimestamp",
              "UnitFileState")
_RUNNING = ("active", "activating", "reloading")
_CLD_EXITED = "1"                    # ExecMainCode: the process exited with ExecMainStatus as its code
_TIMEOUT = 15.0


@dataclass(frozen=True)
class UnitState:
    load: str                       # loaded | not-found
    active: str                     # active | inactive | failed | activating | deactivating
    sub: str                        # running | dead | failed | auto-restart | start
    result: str                     # success | exit-code | signal | timeout | watchdog | ...
    exit_code: Optional[int]        # ExecMainStatus, when the process exited with a code
    main_pid: Optional[int]
    restarts: int                   # NRestarts
    since: Optional[datetime]       # ActiveEnterTimestamp (active) or InactiveEnterTimestamp
    exited_at: Optional[datetime]   # ExecMainExitTimestamp
    enabled: Optional[str]          # UnitFileState


def _number(value: str) -> Optional[int]:
    try:
        return int(value)
    except ValueError:
        return None


def _timestamp(value: str) -> Optional[datetime]:
    """systemctl's time, which read_unit asks for in UTC: ``Wed 2026-12-02 05:12:03 UTC``, or
    ``@1764652323`` (--timestamp=unix); empty or ``n/a`` when there is none."""
    value = value.strip()
    if value.startswith("@"):
        seconds = _number(value[1:].split(".", 1)[0])
        return None if seconds is None else datetime.fromtimestamp(seconds, timezone.utc)
    words = value.split()
    if len(words) < 3 or words[-1] not in ("UTC", "GMT"):
        return None
    try:
        return datetime.strptime(" ".join(words[-3:-1]), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def parse_show(text: str) -> Optional[UnitState]:
    """The ``name=value`` lines of ``systemctl show -p ...``; None without a LoadState."""
    values: dict[str, str] = {}
    for row in text.splitlines():
        name, sep, value = row.partition("=")
        if sep:
            values[name.strip()] = value.strip()
    if not values.get("LoadState"):
        return None
    active = values.get("ActiveState", "")
    exited_at = _timestamp(values.get("ExecMainExitTimestamp", ""))
    code = values.get("ExecMainCode", "")
    status = _number(values.get("ExecMainStatus", ""))
    # Without ExecMainCode (an older systemd, a stand-in systemctl), a code counts once the process exited.
    exit_code = status if (code == _CLD_EXITED or (not code and exited_at is not None)) else None
    pid = _number(values.get("MainPID", "")) or None
    since = _timestamp(values.get("ActiveEnterTimestamp" if active in _RUNNING else "InactiveEnterTimestamp", ""))
    return UnitState(load=values["LoadState"], active=active, sub=values.get("SubState", ""),
                     result=values.get("Result", ""), exit_code=exit_code, main_pid=pid,
                     restarts=_number(values.get("NRestarts", "")) or 0, since=since, exited_at=exited_at,
                     enabled=values.get("UnitFileState") or None)


def read_unit(unit: str = UNIT, *, run: Callable[..., Any] = subprocess.run) -> Optional[UnitState]:
    """The unit's state from ``systemctl show``; None without systemctl, or where it cannot
    answer (no systemd as PID 1)."""
    argv = ["systemctl", "show", "-p", ",".join(PROPERTIES), unit]
    try:
        done = run(argv, capture_output=True, text=True, check=False, timeout=_TIMEOUT,
                   env={**os.environ, "TZ": "UTC", "LC_ALL": "C"})
    except (OSError, subprocess.SubprocessError):
        return None                  # no systemctl here, or it did not answer
    if done.returncode != 0:
        return None
    return parse_show(done.stdout or "")


def _clock(moment: datetime, now: datetime) -> str:
    """``05:12:03 UTC`` today, ``2026-11-30 05:12 UTC`` another day."""
    utc, today = moment.astimezone(timezone.utc), now.astimezone(timezone.utc)
    return f"{utc:%H:%M:%S} UTC" if utc.date() == today.date() else f"{utc:%Y-%m-%d %H:%M} UTC"


def _ago(moment: datetime, now: datetime) -> str:
    seconds = int(max(0.0, (now - moment).total_seconds()))
    parts = []
    for name, size in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1)):
        amount, seconds = divmod(seconds, size)
        if amount:
            parts.append(f"{amount}{name}")
    return f"{' '.join(parts[:2]) or '0s'} ago"


def _ending(state: UnitState, now: datetime) -> str:
    """How the main process ended: ``exit 2 at 12:31:02 UTC (an operator must act: not restarted)``."""
    at = f" at {_clock(state.exited_at, now)}" if state.exited_at else ""
    if state.exit_code is not None and state.result == "start-limit-hit":
        # exit 1's meaning ("systemd restarts it") no longer holds: systemd gave up restarting it
        return f"{_RESULTS[state.result]}, last exit {state.exit_code}{at}"
    if state.exit_code is not None:
        meaning = EXIT_MEANINGS.get(state.exit_code)
        return f"exit {state.exit_code}{at}" + (f" ({meaning})" if meaning else "")
    return f"{_RESULTS.get(state.result, state.result or 'stopped')}{at}"


def describe(state: UnitState, now: datetime) -> str:
    """The unit in one line, as the service verbs and status print it."""
    if state.load == "not-found":
        return "not installed: systemd has no unit of that name"
    pid = f", pid {state.main_pid}" if state.main_pid else ""
    if state.active == "active":
        since = f", since {_clock(state.since, now)} ({_ago(state.since, now)})" if state.since else ""
        return f"active ({state.sub}){pid}{since}"
    if state.active == "activating" and state.sub.startswith("auto-restart"):    # -queued: systemd 254 on
        if state.exit_code is not None:
            after = f" after exit {state.exit_code}"
        elif state.result and state.result != "success":
            after = f": {_RESULTS.get(state.result, state.result)}"
        else:
            after = ""
        restarts = f" · {state.restarts} restart{'s' if state.restarts != 1 else ''}"
        return f"activating (auto-restart){after}{restarts}"
    if state.active == "failed":
        return f"failed: {_ending(state, now)}"
    if state.active == "inactive":
        dead = f"inactive ({state.sub or 'dead'})"
        if state.exited_at is not None and state.exit_code is not None:
            return f"{dead} after {_ending(state, now)}"
        if state.exited_at is not None:                         # ended by a signal: no code of its own
            return f"{dead}: {_ending(state, now)}"
        return f"{dead} since {_clock(state.since, now)}" if state.since else f"{dead}: never started"
    return f"{state.active} ({state.sub}){pid}"


def phase(state: Optional[UnitState], last_run: Optional["Entry"]) -> Phase:
    """active: the unit is active, starting or reloading; stopped: it is not, but it is enabled
    or run has a line in the activity log (it ran before); never: neither."""
    if state is not None and state.active in _RUNNING:
        return "active"
    enabled = state is not None and (state.enabled or "").startswith("enabled")
    return "stopped" if enabled or last_run is not None else "never"


def start_transient(unit: str, argv: Sequence[str], *, user: str = "dfr", env_file: str,
                    environment: Mapping[str, str], run: Callable[..., Any] = subprocess.run
                    ) -> Optional[UnitState]:
    """Start ``argv`` as the transient unit ``unit``, run as ``user`` with the service's env file
    and ``environment``, and return its state; None without systemd. A unit of that name that is
    still active (or starting, or stopping) starts nothing: its state comes back, and the caller
    refuses. systemd-run's own error, if any, goes to stderr as it printed it; the state read
    after it is then not active (often ``not-found``), and the caller says it did not start.
    A unit that ended at once is collected (``--collect``) and reads ``not-found`` too."""
    found = read_unit(unit, run=run)
    if found is None:
        return None
    if found.active in (*_RUNNING, "deactivating"):
        return found
    if found.active == "failed":         # a failed unit of that name keeps its name taken
        try:
            run(["systemctl", "reset-failed", unit], capture_output=True, text=True, check=False, timeout=_TIMEOUT)
        except (OSError, subprocess.SubprocessError):
            pass
    command = ["systemd-run", f"--unit={unit}", f"--uid={user}", f"--gid={user}",
               f"--property=EnvironmentFile=-{env_file}",
               *(f"--setenv={name}={value}" for name, value in environment.items()),
               "--collect", "--quiet", "--", *argv]
    try:
        run(command, check=False, timeout=_TIMEOUT)
    except (OSError, subprocess.SubprocessError):
        return None                  # no systemd-run here
    return read_unit(unit, run=run)
