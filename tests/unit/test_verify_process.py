# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The verification process's lifecycle (D69): started with spawn, restarted after it dies, stopped
with run. It idles here (replication is "behind"), so no database is needed."""

from __future__ import annotations

import logging
import os
import signal
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable

from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.supervisor.catalog_refresh import CatalogState
from dsql_fallback_replicator.supervisor.verify import VerifySettings
from dsql_fallback_replicator.supervisor.verify_process import VerifierProcess, VerifyConnectors
from dsql_fallback_replicator.target.catalog import CatalogSnapshot

from .catalog_builders import col, table


class _Records(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


def _until(check: Callable[[], bool], timeout: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return True
        time.sleep(0.1)
    return False


def _catalogs(cfg: ReplicatorConfig) -> CatalogState:
    info = table("app.orders", [col("id", "int8", nullable=False), col("note", "text")], pk=("id",))
    now = datetime.now(timezone.utc)
    dsql = CatalogSnapshot(side="dsql", engine="dsql", tables={info.key: info}, taken_at=now, server={})
    target = CatalogSnapshot(side="target", engine=cfg.target.engine, tables={info.key: info}, taken_at=now, server={})
    return CatalogState(dsql, target, derive_mappings(dsql, target, cfg.mapping, cfg.target.engine))


def _handle(minimal: dict[str, Any], log: logging.Logger, stop: threading.Event) -> VerifierProcess:
    cfg = ReplicatorConfig.model_validate(minimal)
    state = _catalogs(cfg)
    return VerifierProcess(settings=VerifySettings(300, 100, 5.0), connectors=VerifyConnectors(cfg),
                           catalogs=lambda: state, engine=cfg.target.engine, policy=EncodePolicy.of(cfg.policy),
                           lagging=lambda: True, stop=stop, log=log, restart_seconds=0.2)


def test_runs_in_another_process_is_restarted_when_it_dies_and_stops_with_run(minimal: dict[str, Any]) -> None:
    records = _Records()
    log = logging.getLogger("dsql_fallback_replicator.test_verify_process")
    log.addHandler(records)
    log.setLevel(logging.INFO)
    stop = threading.Event()
    handle = _handle(minimal, log, stop)
    handle.start()
    try:
        assert _until(lambda: handle.state()["process"]["alive"])
        first = handle.pid
        assert first is not None and first != os.getpid()
        os.kill(first, signal.SIGKILL)
        assert _until(lambda: handle.state()["process"]["restarts"] == 1 and handle.state()["process"]["alive"])
        assert handle.pid != first
        assert handle.state()["process"]["last_exit_code"] == -signal.SIGKILL
        assert any("process exited" in m for m in records.messages)
    finally:
        stop.set()
        handle.join(30)
    assert not handle.state()["process"]["alive"]


def test_stop_ends_the_child_quickly(minimal: dict[str, Any]) -> None:
    stop = threading.Event()
    handle = _handle(minimal, logging.getLogger("dsql_fallback_replicator.test_verify_process"), stop)
    handle.start()
    assert _until(lambda: handle.state()["process"]["alive"])
    started = time.monotonic()
    stop.set()
    handle.join(30)
    assert not handle.state()["process"]["alive"]
    assert time.monotonic() - started < 10       # the child sees the shared stop event, nothing is terminated


def _dsql_that_ends_the_child(cfg: Any) -> Any:
    raise SystemExit(3)     # not caught by the verifier: its thread ends and the child exits normally


def test_a_child_that_ends_by_itself_is_started_again_each_time(minimal: dict[str, Any]) -> None:
    """The child must not set the parent's stop event on its way out: the next child would stop at once
    and no further restart would happen."""
    cfg = ReplicatorConfig.model_validate(minimal)
    state = _catalogs(cfg)
    stop = threading.Event()
    handle = VerifierProcess(settings=VerifySettings(300, 100, 5.0),
                             connectors=VerifyConnectors(cfg, dsql_factory=_dsql_that_ends_the_child),
                             catalogs=lambda: state, engine=cfg.target.engine, policy=EncodePolicy.of(cfg.policy),
                             lagging=lambda: False, stop=stop,
                             log=logging.getLogger("dsql_fallback_replicator.test_verify_process"), restart_seconds=0.2)
    handle.start()
    try:
        assert _until(lambda: handle.state()["process"]["restarts"] >= 3, timeout=60)
        assert handle.state()["process"]["last_exit_code"] == 0
    finally:
        stop.set()
        handle.join(30)


def _dsql_that_logs_and_ends_the_child(cfg: Any) -> Any:
    logging.getLogger("dsql_fallback_replicator.source.dsql_conn").info("a module logger in the child")
    raise SystemExit(3)


def test_module_loggers_of_the_child_reach_the_parent(minimal: dict[str, Any]) -> None:
    """Not only the verifier's own logger: e.g. the DSQL connection renewal (D74) logs from its module."""
    cfg = ReplicatorConfig.model_validate(minimal)
    state = _catalogs(cfg)
    records = _Records()
    log = logging.getLogger("dsql_fallback_replicator.test_verify_process_modules")
    log.addHandler(records)
    log.setLevel(logging.INFO)
    stop = threading.Event()
    handle = VerifierProcess(settings=VerifySettings(300, 100, 5.0),
                             connectors=VerifyConnectors(cfg, dsql_factory=_dsql_that_logs_and_ends_the_child),
                             catalogs=lambda: state, engine=cfg.target.engine, policy=EncodePolicy.of(cfg.policy),
                             lagging=lambda: False, stop=stop, log=log, restart_seconds=60)
    handle.start()
    try:
        assert _until(lambda: "a module logger in the child" in records.messages)
    finally:
        stop.set()
        handle.join(30)


def test_a_child_that_is_gone_says_since_when(minimal: dict[str, Any]) -> None:
    """status raises verify_down once the child has been gone 10 minutes (or restarted 3 times):
    ``down_since`` is when it was first seen gone, cleared once a new child reports."""
    cfg = ReplicatorConfig.model_validate(minimal)
    state = _catalogs(cfg)
    stop = threading.Event()
    gone = datetime(2026, 12, 2, 5, 12, tzinfo=timezone.utc)
    handle = VerifierProcess(settings=VerifySettings(300, 100, 5.0),
                             connectors=VerifyConnectors(cfg, dsql_factory=_dsql_that_ends_the_child),
                             catalogs=lambda: state, engine=cfg.target.engine, policy=EncodePolicy.of(cfg.policy),
                             lagging=lambda: False, stop=stop,
                             log=logging.getLogger("dsql_fallback_replicator.test_verify_process"),
                             restart_seconds=600, wall=lambda: gone)
    assert handle.state()["process"]["down_since"] is None
    handle.start()
    try:
        assert _until(lambda: handle.state()["process"]["down_since"] is not None, timeout=60)
        process = handle.state()["process"]
        assert process["alive"] is False and process["down_since"] == gone.isoformat()
        assert process["restarts"] == 0 and process["last_exit_code"] == 0
    finally:
        stop.set()
        handle.join(30)
