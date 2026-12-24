# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Restart suppression after repeated fatal exits (requirements 8-11, 7-8).

systemd restarts ``run`` after a failure. A fault that persists (a bad mapping, a full DLQ,
a lost checkpoint) would then loop forever while looking alive. After ``crash_loop_limit``
consecutive fatal exits a sentinel file is written; while it exists ``run`` exits at once
with code 3, which the unit's ``RestartPreventExitStatus`` stops restarting.

The sentinel is the only replication state on local disk, and it holds no progress: losing
the directory only loses the restart counter.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from .config.model import ReplicatorConfig
from .errors import ReplicatorError
from .exit_codes import ExitCode
from .redact import redact
from .runnable import logs_command, start_commands

STATE_DIR_ENV = "DFR_STATE_DIR"
SYSTEMD_STATE_ENV = "STATE_DIRECTORY"     # set by systemd's StateDirectory=
HEALTHY_AFTER_SECONDS = 600               # a run this long resets the counter


class SentinelError(ReplicatorError):
    default_exit_code = ExitCode.SENTINEL


class SentinelUnreadable(SentinelError):
    """The sentinel's path cannot be read, so whether restarts are suppressed is unknown. Exit 3
    as well: systemd must not restart into the same error, and the fix is on this host."""


# The sentinel and its counter belong to the service user (StateDirectory=): another user can
# neither read nor remove them, which used to read as an internal error with a bug report.
AS_SERVICE_USER = "run it as the service user dfr: the dfr wrapper does this"


SYSTEMD_STATE_DIR = Path("/var/lib/dsql-fallback-replicator")   # StateDirectory= of deploy/*.service


def state_dir(environ: Optional[dict[str, str]] = None, *, systemd_dir: Path = SYSTEMD_STATE_DIR) -> Path:
    """Where the sentinel lives. A shell has no STATE_DIRECTORY, so ``status`` and
    ``run --reset-crash-limit`` typed by an operator use the systemd unit's directory when it exists:
    otherwise they would look in the operator's home and never see the service's sentinel."""
    env = dict(os.environ) if environ is None else environ
    if env.get(STATE_DIR_ENV):
        return Path(env[STATE_DIR_ENV])
    if env.get(SYSTEMD_STATE_ENV):
        return Path(env[SYSTEMD_STATE_ENV].split(":")[0])
    if systemd_dir.is_dir():
        return systemd_dir
    return Path.home() / ".local" / "state" / "dsql-fallback-replicator"


def instance_name(cfg: ReplicatorConfig) -> str:
    """One counter per replication setup on this host."""
    target = cfg.target
    key = "|".join([cfg.source.cluster_id, cfg.source.cdc_stream_id or "", target.engine, target.host,
                    str(target.effective_port), target.database])
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]


_LAST_AT = re.compile(r"the last at (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d UTC)")


def last_fatal_at(detail: str) -> Optional[str]:
    """The time of the last fatal exit in the sentinel's line, as ``journalctl --since`` takes it
    (``2026-11-27 10:00:00 UTC``); None when the line has none."""
    found = _LAST_AT.search(detail)
    return found.group(1) if found else None


@dataclass
class CrashCounter:
    consecutive_fatal: int = 0
    last_error: Optional[str] = None
    last_at: Optional[str] = None


class Sentinel:
    def __init__(self, directory: Path, instance: str, limit: int) -> None:
        self.directory = directory
        self.limit = limit
        self.counter_path = directory / f"{instance}.crashes.json"
        self.sentinel_path = directory / f"{instance}.sentinel"

    @classmethod
    def for_config(cls, cfg: ReplicatorConfig, directory: Optional[Path] = None) -> "Sentinel":
        return cls(directory or state_dir(), instance_name(cfg), cfg.policy.crash_loop_limit)

    def check(self) -> None:
        try:
            if not self.sentinel_path.exists():
                return
            detail = self._text()
        except OSError as exc:
            raise SentinelUnreadable(f"the sentinel {self.sentinel_path} cannot be read",
                                     why=f"{type(exc).__name__}: {exc.strerror or exc}",
                                     action=AS_SERVICE_USER) from None
        since = last_fatal_at(detail)
        raise SentinelError(
            "restarts are suppressed after repeated fatal errors",
            why=f"{detail} (sentinel {self.sentinel_path})",
            # One line under its tag (the 2026-12-18 skeleton): the log is the first step; the start
            # after the fix is the next one (then:, in the full rendering and the notice).
            action="see the error in the log, then fix it",
            commands=(logs_command(since=since), *start_commands()),
        )

    def detail(self) -> Optional[str]:
        """The sentinel's line (fatal exits, the time of the last one, its error), for ``status``.
        None without a sentinel, or when this user cannot read it."""
        try:
            text = self._text()
        except OSError:
            return None
        return text.splitlines()[0] if text else None

    def _text(self) -> str:
        # Bytes that are not UTF-8 (a line cut inside the em dash) are replaced: status and
        # rollback read this file, and a decoding error made status unavailable.
        return self.sentinel_path.read_text(encoding="utf-8", errors="replace").strip()

    def _read(self) -> CrashCounter:
        try:
            data = json.loads(self.counter_path.read_text(encoding="utf-8"))
            return CrashCounter(int(data.get("consecutive_fatal", 0)), data.get("last_error"), data.get("last_at"))
        except (OSError, ValueError):
            return CrashCounter()

    def _write(self, counter: CrashCounter) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        temporary = self.counter_path.with_suffix(".tmp")
        temporary.write_text(json.dumps(counter.__dict__), encoding="utf-8")
        temporary.replace(self.counter_path)

    def record_fatal(self, error: str) -> bool:
        """Count one fatal exit. True when this one created the sentinel."""
        counter = self._read()
        counter.consecutive_fatal += 1
        counter.last_error = redact(error)[:2000]
        moment = datetime.now(timezone.utc)
        counter.last_at = moment.isoformat()
        self._write(counter)
        if counter.consecutive_fatal >= self.limit and not self.sentinel_path.exists():
            # The time as journalctl --since takes it: the error block of that exit follows it.
            self.sentinel_path.write_text(
                f"{counter.consecutive_fatal} consecutive fatal exits, the last at {moment:%Y-%m-%d %H:%M:%S} UTC: "
                f"{counter.last_error}\n", encoding="utf-8")
            return True
        return False

    def record_healthy(self) -> None:
        if self._read().consecutive_fatal:
            self._write(CrashCounter())

    def clear(self) -> bool:
        try:
            existed = self.sentinel_path.exists()
            if existed:
                self.sentinel_path.unlink()
            if self.counter_path.exists():
                self.counter_path.unlink()
        except OSError as exc:
            raise ReplicatorError(f"the sentinel in {self.directory} cannot be removed",
                                  why=f"{type(exc).__name__}: {exc.strerror or exc}", action=AS_SERVICE_USER) from None
        return existed

    @property
    def consecutive_fatal(self) -> int:
        return self._read().consecutive_fatal
