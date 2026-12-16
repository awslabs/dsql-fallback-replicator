# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Continuous verification in a child process (requirement 19-11, D69).

Comparing rows is CPU work in Python: decoding DSQL rows, encoding them as replication would and
comparing column by column. In a thread of ``run`` it holds the GIL against the shard workers
(the Seoul PostgreSQL E2E run measured 40% less apply throughput with it on). The child process
has an interpreter, and a GIL, of its own.

The child is started with ``spawn`` (a fork of a process with running threads can copy held
locks). ``spawn`` imports the parent's ``__main__`` module again in the child: the entry points
guard ``main()`` (the console script, ``cli/main.py``), and so must any script that embeds ``run``.
The child gets only picklable things: the configuration and ``VerifyConnectors`` to open its own
DSQL and target connections, the settings, and the encode policy. Two queues (a put never
blocks, so neither side can stall the other):

- to the child: the current catalogs (the mapping) whenever ``run`` refreshes them,
- to the parent: the verifier's ``state()`` for the status document, and its log events, which
  the parent writes to its own log stream (one JSON stream, redacted the same way).

Two events are shared: stop, and "replication is behind" (rounds wait, as in the thread). The
child ends when stop is set or when its parent process is gone. A child that exits on its own is
started again after ``restart_seconds``; verification never stops ``run``.
Results go to ``_dfr_meta.verify_log`` as before; the child writes nothing else.
"""

from __future__ import annotations

import logging
import multiprocessing
import os
import queue
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from ..apply.encoding import EncodePolicy
from ..config.model import ReplicatorConfig
from ..logs import LOGGER_NAME, event
from ..target.db import TargetDb
from .verify import ContinuousVerifier, VerifySettings

_SPAWN = multiprocessing.get_context("spawn")
_POLL_SECONDS = 1.0


@dataclass(frozen=True)
class VerifyConnectors:
    """How the verification process opens its connections. Picklable: it crosses ``spawn``.

    The child resolves target credentials itself (Secrets Manager, IAM, or the environment it
    inherited); nothing secret goes through the pipe."""

    cfg: ReplicatorConfig
    dsql_factory: Optional[Callable[[ReplicatorConfig], TargetDb]] = None   # tests: a picklable stand-in

    def open_target(self) -> TargetDb:
        from ..target.connect import open_target
        from ..target.credentials import CredentialResolver

        cfg = self.cfg
        return open_target(cfg.target, cfg.target.credentials, resolver=CredentialResolver(),
                           region=cfg.source.effective_region)

    def open_dsql(self) -> TargetDb:
        if self.dsql_factory is not None:
            return self.dsql_factory(self.cfg)
        from ..source.dsql_conn import open_dsql

        return open_dsql(self.cfg)


@dataclass(frozen=True)
class _ChildSpec:
    connectors: VerifyConnectors
    settings: VerifySettings
    engine: str
    policy: EncodePolicy
    canary_enabled: bool
    log_level: int


class VerifierProcess:
    """The parent's handle: ``start``, ``state``, ``join``, like ``ContinuousVerifier``."""

    def __init__(self, *, settings: VerifySettings, connectors: VerifyConnectors, catalogs: Callable[[], Any],
                 engine: str, policy: EncodePolicy, lagging: Callable[[], bool], stop: threading.Event,
                 log: logging.Logger, canary_enabled: bool = True, restart_seconds: float = 60.0,
                 clock: Callable[[], float] = time.monotonic,
                 wall: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> None:
        self._spec = _ChildSpec(connectors, settings, engine, policy, canary_enabled, log.getEffectiveLevel())
        self._catalogs = catalogs
        self._lagging_now = lagging
        self._stop = stop
        self.log = log
        self.restart_seconds = restart_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._state: dict[str, Any] = {}
        self._restarts = 0
        self._exit_code: Optional[int] = None
        self._restart_at: Optional[float] = None
        # When the child was first seen gone, until a child sends its state again: a child that dies
        # at once after each restart stays down from its first exit (status: verify_down).
        self._down_since: Optional[datetime] = None
        self._wall = wall
        self._child_stop = _SPAWN.Event()
        self._behind = _SPAWN.Event()
        self._process: Optional[Any] = None
        self._to_child: Optional[Any] = None
        self._to_parent: Optional[Any] = None
        self._sent: Any = None
        self._feeder = threading.Thread(target=self._feed, name="dfr-verify-feed", daemon=True)

    # ------------------------------------------------------------------ parent side

    def start(self) -> None:
        self._spawn()
        self._feeder.start()

    @property
    def pid(self) -> Optional[int]:
        return self._process.pid if self._process is not None else None

    def state(self) -> dict[str, Any]:
        with self._lock:
            alive = self._process is not None and self._process.is_alive()
            down = self._down_since if not alive else None
            return {**self._state, "process": {"pid": self.pid, "alive": alive, "restarts": self._restarts,
                                               "last_exit_code": self._exit_code,
                                               "down_since": down.isoformat() if down is not None else None}}

    def join(self, timeout: Optional[float] = None) -> None:
        self._child_stop.set()
        self._feeder.join(timeout)
        self._end_child(timeout)

    def _spawn(self) -> None:
        to_child, to_parent = _SPAWN.Queue(), _SPAWN.Queue()
        process = _SPAWN.Process(target=_child_main, name="dfr-verify",
                                 args=(self._spec, to_child, to_parent, self._child_stop, self._behind), daemon=True)
        process.start()
        self._process, self._to_child, self._to_parent, self._sent = process, to_child, to_parent, None
        event(self.log, logging.INFO, "continuous verification process started", pid=process.pid)

    def _feed(self) -> None:
        while not self._stop.is_set() and not self._child_stop.is_set():
            try:
                self._tick()
            except Exception as exc:  # noqa: BLE001 - verification never stops run
                event(self.log, logging.WARNING, "continuous verification process: feeder error", error=str(exc)[:500])
                self._stop.wait(_POLL_SECONDS)
        self._child_stop.set()

    def _tick(self) -> None:
        process, to_child, to_parent = self._process, self._to_child, self._to_parent
        if process is None or to_child is None or to_parent is None:
            return
        if not process.is_alive():
            self._exited(process)
            return
        (self._behind.set if self._lagging_now() else self._behind.clear)()
        state = self._catalogs()
        if state is not None and state is not self._sent:
            to_child.put(("catalogs", state))
            self._sent = state
        try:
            self._receive(to_parent.get(timeout=_POLL_SECONDS))
        except queue.Empty:
            pass

    def _receive(self, message: tuple[Any, ...]) -> None:
        kind = message[0]
        if kind == "state":
            with self._lock:
                self._state = dict(message[1])
                if self._process is not None and self._process.is_alive():
                    self._down_since = None
        elif kind == "log":
            _, level, text, fields = message
            self.log.log(level, text, extra={"fields": {**fields, "process": "verify"}})

    def _exited(self, process: Any) -> None:
        if self._restart_at is None:
            process.join(0)
            self._drain()
            with self._lock:
                self._exit_code = process.exitcode
                if self._down_since is None:
                    self._down_since = self._wall()
                self._state = {**self._state, "error": f"verification process exited (code {process.exitcode})"}
            event(self.log, logging.WARNING, "continuous verification process exited; starting it again later",
                  pid=process.pid, exit_code=process.exitcode, restart_seconds=int(self.restart_seconds))
            self._restart_at = self._clock() + self.restart_seconds
        if self._clock() >= self._restart_at:
            self._restart_at = None
            with self._lock:
                self._restarts += 1
            self._close_queues()
            self._spawn()
        else:
            self._stop.wait(min(_POLL_SECONDS, max(0.0, self._restart_at - self._clock())))

    def _drain(self) -> None:
        to_parent = self._to_parent
        try:
            while to_parent is not None:
                self._receive(to_parent.get(timeout=0.2))
        except (queue.Empty, EOFError, OSError):
            pass

    def _end_child(self, timeout: Optional[float]) -> None:
        process = self._process
        if process is None:
            return
        process.join(timeout)
        if process.is_alive():
            event(self.log, logging.WARNING, "continuous verification process did not stop; terminating it",
                  pid=process.pid)
            process.terminate()
            process.join(5.0)
            if process.is_alive():
                process.kill()
                process.join(5.0)
        self._drain()
        self._close_queues()

    def _close_queues(self) -> None:
        for q in (self._to_child, self._to_parent):
            if q is not None:
                q.cancel_join_thread()      # the child is gone: nothing left to flush to it
                q.close()
        self._to_child = self._to_parent = None


# --------------------------------------------------------------------------- child side


class _PipeHandler(logging.Handler):
    """Sends log events to the parent, which writes them to its own stream."""

    def __init__(self, send: Callable[[tuple[Any, ...]], None]) -> None:
        super().__init__()
        self._send = send

    def emit(self, record: logging.LogRecord) -> None:
        try:
            fields = getattr(record, "fields", None)
            self._send(("log", record.levelno, record.getMessage(), dict(fields) if isinstance(fields, dict) else {}))
        except Exception:  # noqa: BLE001 - logging must not fail the verifier
            self.handleError(record)


def _child_main(spec: _ChildSpec, to_child: Any, to_parent: Any, stop: Any, behind: Any) -> None:
    """``stop`` belongs to the parent: the child only reads it. Setting it here would also stop the
    next child the parent starts."""
    send = to_parent.put
    package = logging.getLogger(LOGGER_NAME)    # every logger of the package in this process, not only the verifier's
    package.handlers[:] = [_PipeHandler(send)]
    package.setLevel(spec.log_level)
    package.propagate = False
    log = logging.getLogger(f"{LOGGER_NAME}.verify")
    parent = os.getppid()
    current: list[Any] = [None]
    while current[0] is None and not stop.is_set() and os.getppid() == parent:   # sent right after the start
        _receive_catalogs(to_child, current)
    if current[0] is None:
        return
    ending = threading.Event()
    verifier = ContinuousVerifier(settings=spec.settings, open_dsql=spec.connectors.open_dsql,
                                  open_target=spec.connectors.open_target, catalogs=lambda: current[0],
                                  engine=spec.engine, policy=spec.policy, lagging=behind.is_set, stop=ending,
                                  log=log, canary_enabled=spec.canary_enabled)
    verifier.start()
    last: Optional[dict[str, Any]] = None
    try:
        while not stop.is_set() and os.getppid() == parent and verifier.is_alive():
            _receive_catalogs(to_child, current)
            now = verifier.state()
            if now != last:
                send(("state", now))
                last = now
    finally:
        orphaned = os.getppid() != parent
        ending.set()             # the parent is gone or asked to stop: end the verifier thread
        verifier.join(30.0)
        if orphaned:
            to_parent.cancel_join_thread()   # nobody reads it any more
        else:
            send(("state", verifier.state()))
        to_parent.close()


def _receive_catalogs(to_child: Any, current: list[Any]) -> None:
    """Wait up to a second for the next catalogs; keep the newest."""
    try:
        kind, payload = to_child.get(timeout=_POLL_SECONDS)
    except queue.Empty:
        return
    if kind == "catalogs":
        current[0] = payload


__all__ = ["VerifierProcess", "VerifyConnectors"]
