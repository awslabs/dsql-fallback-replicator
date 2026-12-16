# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Shared pieces of the Appendix A fault matrix (task 15.1).

Every test drives the real ``run`` (or the command the runbook names) against a real target,
with FakeKinesis standing in for Kinesis and a PostgreSQL database standing in for DSQL, and
injects one fault from outside: a kill point, a driver error, a read-only or unreachable
target, a throttled or resharded stream, a changed catalog, and so on.
"""

from __future__ import annotations

import io
import socket
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, NamedTuple, Optional, TextIO

from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.cli.run_cmd import run_replicator
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.meta import checkpoint
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.target.db import TargetDb

from ..integration.apply_env import dsql_ddl, target_ddl
from ..integration.conftest import (KINESIS_CREATED, DbTarget, FakeAws, FakeDsql, make_services, new_standin, open_db,
                                    scratch_dir)
from ..integration.test_supervisor_run import FAST
from ..unit.cdc_records import change

__all__ = ["FAST", "KINESIS_CREATED", "Connections", "Outcome", "Scenario", "order", "setup", "user", "wait_for"]


class Outcome(NamedTuple):
    code: Optional[int]
    error: Optional[BaseException]
    logs: str

    @property
    def ok(self) -> bool:
        return self.error is None and self.code == ExitCode.OK


def order(schema: str, pk: int, qty: Any, ts: int, *, tx: Optional[str] = None, total: int = 1,
          record: Optional[str] = None, note: Optional[str] = None, op: str = "u") -> bytes:
    tx = tx or f"tx{ts}-{pk}"
    row = {"id": pk} if op == "d" else {"id": pk, "qty": qty, "note": note if note is not None else tx,
                                        "price": "1.00", "placed": None}
    return change(f"{schema}.orders", op, row, ts, tx=tx, record_id=record or f"{tx}-{pk}", total=total)


def user(schema: str, pk: int, email: str, ts: int, *, tx: Optional[str] = None, total: int = 1) -> bytes:
    tx = tx or f"u{ts}-{pk}"
    return change(f"{schema}.users", "u", {"id": pk, "email": email, "name": f"n{pk}"}, ts, tx=tx,
                  record_id=f"{tx}-{pk}", total=total)


def wait_for(condition: Callable[[], bool], timeout: float = 20.0, what: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.05)


def closed_port() -> int:
    """A local port nobody listens on: connecting is refused at once, like a target that is down."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


@dataclass
class Scenario:
    target: DbTarget
    schema: str
    cfg: ReplicatorConfig
    dsql: Callable[[], TargetDb]                 # the DSQL stand-in
    aws: FakeAws
    state_dir: Path = field(default_factory=lambda: scratch_dir("dfr-fault-"))  # removed after the test
    cleanups: list[Callable[[], None]] = field(default_factory=list)

    @property
    def engine(self) -> str:
        return self.target.engine

    @property
    def mysql(self) -> bool:
        return self.engine == "aurora-mysql"

    # ------------------------------------------------------------------ services and run

    def services(self, kinesis: Optional[FakeKinesis] = None, **kwargs: Any) -> Services:
        kwargs.setdefault("dsql", FakeDsql(standin=self.dsql))
        kwargs.setdefault("aws", self.aws)
        kwargs.setdefault("job_intervals", FAST)
        kwargs.setdefault("state_dir", self.state_dir)
        return make_services(self.target, kinesis=kinesis, **kwargs)

    def run(self, kinesis: Optional[FakeKinesis] = None, done: Callable[[], bool] = lambda: False, *,
            timeout: float = 30.0, services: Optional[Services] = None, cfg: Optional[ReplicatorConfig] = None,
            log_stream: Optional[TextIO] = None, log_level: str = "INFO", **service_args: Any) -> Outcome:
        """Run until ``done()`` holds (checked every 0.1 s), run stops by itself, or ``timeout``."""
        services = services or self.services(kinesis, **service_args)
        stream = log_stream if log_stream is not None else io.StringIO()
        stop = threading.Event()
        outcome: dict[str, Any] = {}

        def body() -> None:
            try:
                outcome["code"] = run_replicator(cfg or self.cfg, services, stop=stop,
                                                 log=configure_logging(log_level, stream), heartbeat_interval=0.05)
            except BaseException as exc:  # noqa: BLE001 - the test inspects it
                outcome["error"] = exc

        thread = threading.Thread(target=body, name="fault-run")
        thread.start()
        deadline = time.monotonic() + timeout
        while thread.is_alive() and time.monotonic() < deadline:
            if done():
                break
            time.sleep(0.1)
        stop.set()
        thread.join(40)
        assert not thread.is_alive(), "run did not stop"
        logs = stream.getvalue() if isinstance(stream, io.StringIO) else ""
        return Outcome(outcome.get("code"), outcome.get("error"), logs)

    # ------------------------------------------------------------------ target access

    def db(self) -> TargetDb:
        return open_db(self.target)

    def q(self, table: str = "orders") -> str:
        return f"`{self.schema}`.`{table}`" if self.mysql else f'"{self.schema}"."{table}"'

    def meta(self, table: str) -> str:
        return f"`_dfr_meta`.`{table}`" if self.mysql else f'"_dfr_meta"."{table}"'

    @property
    def now_sql(self) -> str:
        return "UTC_TIMESTAMP(6)" if self.mysql else "now()"

    def sql(self, *statements: str, params: tuple[Any, ...] = ()) -> None:
        db = self.db()
        try:
            for statement in statements:
                db.execute(statement, params)
            db.commit()
        finally:
            db.close()

    def rows(self, statement: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        db = self.db()
        try:
            rows = db.fetchall(statement, params)
            db.rollback()
            return rows
        finally:
            db.close()

    def scalar(self, statement: str, params: tuple[Any, ...] = ()) -> Any:
        rows = self.rows(statement, params)
        return rows[0][0] if rows else None

    def count(self, meta_table: str, where: str = "1=1", params: tuple[Any, ...] = ()) -> int:
        return int(self.scalar(f"SELECT count(*) FROM {self.meta(meta_table)} WHERE {where}", params))

    def orders(self) -> dict[int, Optional[int]]:
        return {int(i): (None if qty is None else int(qty))
                for i, qty in self.rows(f"SELECT id, qty FROM {self.q('orders')}")}

    def users(self) -> dict[int, str]:
        return {int(i): e for i, e in self.rows(f"SELECT id, email FROM {self.q('users')}")}

    def checkpoints(self) -> dict[str, checkpoint.CheckpointRow]:
        db = self.db()
        try:
            rows = checkpoint.rows(db)
            db.rollback()
            return {r.shard_id: r for r in rows}
        finally:
            db.close()

    def sequences(self) -> dict[str, Optional[str]]:
        return {k: v.sequence_number for k, v in self.checkpoints().items()}

    def status(self) -> Optional[dict[str, Any]]:
        import json

        value = self.scalar(f"SELECT value_json FROM {self.meta('status_cache')} WHERE cache_key = 'run'")
        return json.loads(value) if value else None

    def reasons(self) -> list[str]:
        doc = self.status()
        return [r["code"] for r in doc["verdict"]["reasons"]] if doc else []

    # ------------------------------------------------------------------ DSQL stand-in

    def dsql_sql(self, *statements: str) -> None:
        db = self.dsql()
        try:
            for statement in statements:
                db.execute(statement)
            db.commit()
        finally:
            db.close()

    def drop(self) -> None:
        try:
            for cleanup in reversed(self.cleanups):
                cleanup()
        finally:
            if self.mysql:
                self.sql(f"DROP DATABASE IF EXISTS `{self.schema}`")


def setup(target: DbTarget, *, aws: Optional[FakeAws] = None, target_sql: Iterable[str] = (),
          dsql_sql: Iterable[str] = (), init: bool = True, **config: Any) -> Scenario:
    """Target tables (orders, users, pairs and ``target_sql``), a DSQL stand-in with the same tables
    (and ``dsql_sql``), and a real first ``init`` unless ``init`` is False. ``{s}`` in the extra
    statements is the schema."""
    schema = f"app_{uuid.uuid4().hex[:8]}"
    db = open_db(target)
    try:
        for statement in target_ddl(target.engine, schema) + [s.format(s=schema) for s in target_sql]:
            db.execute(statement)
        db.commit()
    finally:
        db.close()
    standin = new_standin(*dsql_ddl(schema), *[s.format(s=schema) for s in dsql_sql])
    scenario = Scenario(target, schema, target.config(**config), standin, aws or FakeAws())
    if not init:
        return scenario
    out = io.StringIO()
    code = run_init(scenario.cfg, scenario.services(), config_label="t.yaml", out=out,
                    options=InitOptions(forward_cdc_stopped=True))
    assert code == ExitCode.OK, out.getvalue()
    return scenario


class Connections:
    """Every target connection one ``Services`` opens, so a test can cut them from the server side
    (a failover or an outage) and make new ones fail the way an unreachable target does.

    The admin connection is opened up front: a read-only MySQL refuses new replicator connections,
    including the ones the test would use to switch it back."""

    def __init__(self, scenario: Scenario, services: Services) -> None:
        self.scenario = scenario
        self.opened: list[tuple[TargetDb, int]] = []
        self.down = False
        self.lock = threading.Lock()
        self.admin = scenario.db()
        self.gate = threading.Lock()
        self._read_only = False
        scenario.cleanups.append(self.close)
        real = services.open_target

        def open_target(cfg: ReplicatorConfig, *, admin: bool = False) -> TargetDb:
            with self.gate:      # held by ``paused()``: a change the test makes looks atomic to run
                pass
            if self.down:
                cfg = cfg.model_copy(update={"target": cfg.target.model_copy(update={"port": closed_port()})})
            db = real(cfg, admin=admin)
            backend = db.raw.connection_id if db.dialect.is_mysql else db.raw.info.backend_pid
            with self.lock:
                self.opened.append((db, int(backend)))
            return db

        services.open_target = open_target  # type: ignore[method-assign]

    @property
    def count(self) -> int:
        with self.lock:
            return len(self.opened)

    @contextmanager
    def paused(self) -> Iterator[None]:
        """No new connection is opened inside this block."""
        with self.gate:
            yield

    def cut(self) -> int:
        """Terminate every connection opened so far, from the server side. Returns how many were alive."""
        with self.lock:
            backends = [b for _, b in self.opened]
        admin, killed = self.admin, 0
        for backend in backends:
            if self.scenario.mysql:
                alive = admin.fetchone("SELECT count(*) FROM information_schema.processlist WHERE id = %s",
                                       (backend,))
                if alive and alive[0]:
                    try:
                        admin.execute(f"KILL {int(backend)}")
                        killed += 1
                    except Exception:  # noqa: BLE001 - it ended on its own meanwhile
                        pass
            else:
                row = admin.fetchone("SELECT pg_terminate_backend(%s)", (backend,))
                killed += 1 if row and row[0] else 0
        admin.commit()
        return killed

    def read_only(self, on: bool) -> None:
        """The writer turns read-only, as the old writer does during a failover (8-2, 8-13).

        MySQL: the server-wide ``super_read_only``. PostgreSQL: a database default, which new sessions
        pick up (``pg_is_in_recovery()`` cannot be faked without a replica; Aurora is checked in task 15)."""
        s, admin = self.scenario, self.admin
        if s.mysql:
            admin.execute("SET GLOBAL super_read_only = ON" if on else "SET GLOBAL super_read_only = OFF")
            if not on:
                admin.execute("SET GLOBAL read_only = OFF")
        else:
            name = s.target.database
            admin.execute(f'ALTER DATABASE "{name}" SET default_transaction_read_only = on' if on
                          else f'ALTER DATABASE "{name}" RESET default_transaction_read_only')
        admin.commit()
        self._read_only = on

    def close(self) -> None:
        try:
            if self._read_only:
                self.read_only(False)
        finally:
            self.admin.close()
