# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Integration test fixtures. See dev/compose.yaml for how to start the databases.

Tests read only DFR_TEST_PG_DSN and DFR_TEST_MYSQL_DSN and skip the engine whose
variable is unset. They are destructive (they drop _dfr_meta), so a non-loopback host
is refused unless DFR_TEST_ALLOW_REMOTE=1 is set for a disposable dev cluster.
"""

from __future__ import annotations

import atexit
import os
import shutil
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional
from urllib.parse import unquote, urlsplit

import mysql.connector
import psycopg
import pytest

from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.host import ProcessIdentity
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.aws import CdcStreamInfo, KinesisStreamInfo
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.target.credentials import CredentialResolver
from dsql_fallback_replicator.target.db import TargetDb

PASSWORD_ENV = "DFR_TEST_TARGET_PASSWORD"
KINESIS_ARN = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"
CLUSTER_ID = "exampleclusterid0123456789"
CDC_STREAM_ID = "abcd2345efgh6789ijkl0mnopq"
# Recent, so the retention guard (design §3.12) sees nothing that could have expired.
KINESIS_CREATED = (datetime.now(timezone.utc) - timedelta(hours=1)).replace(microsecond=0)
_LOOPBACK = {"127.0.0.1", "localhost", "::1"}


def with_cutover(cfg: ReplicatorConfig) -> ReplicatorConfig:
    """``cfg`` as dfr setup clone leaves it for init: a declared baseline read from cutover_at
    (KINESIS_CREATED unless set). init refuses a declared baseline read from the trim horizon."""
    base = cfg.baseline
    if base.mode != "declared" or (base.start == "at-timestamp" and base.cutover_at is not None):
        return cfg
    return cfg.model_copy(update={"baseline": base.model_copy(
        update={"start": "at-timestamp", "cutover_at": base.cutover_at or KINESIS_CREATED})})


pytestmark = pytest.mark.integration

# Every state or scratch directory a helper here (or the fault harness) makes, in the order made.
# _remove_scratch_dirs removes the ones a test made when it ends; atexit removes the rest (made
# outside a test, or by code that imports these helpers without the fixture). Without this, a full
# run left tens of thousands of dfr-state-*/dfr-fault-* directories in $TMPDIR.
_SCRATCH: list[Path] = []
_SCRATCH_LOCK = threading.Lock()


def scratch_dir(prefix: str) -> Path:
    """A new directory in $TMPDIR (as tempfile.mkdtemp makes it), removed after the test that made it."""
    path = Path(tempfile.mkdtemp(prefix=prefix))
    with _SCRATCH_LOCK:
        _SCRATCH.append(path)
    return path


def remove_scratch(start: int = 0) -> list[Path]:
    """Removes the directories made since ``_SCRATCH[start]``; returns the ones still there."""
    with _SCRATCH_LOCK:
        made = _SCRATCH[start:]
        del _SCRATCH[start:]
    for path in made:
        try:
            shutil.rmtree(path, ignore_errors=True)
        except OSError:      # the read-only mode's audit hook refuses before ignore_errors applies
            pass
    return [path for path in made if path.exists()]


def _remove_scratch_at_exit() -> None:
    left = remove_scratch()
    if left:
        print(f"tests: could not remove {len(left)} scratch directories, e.g. {left[0]}", file=sys.stderr)


atexit.register(_remove_scratch_at_exit)


@pytest.fixture(autouse=True)
def _remove_scratch_dirs() -> Iterator[None]:
    """Removes the directories this test made through scratch_dir. Autouse, so it is set up before
    the test's other function fixtures and torn down after them (the scenario's own cleanups still
    see the state directory). A directory that cannot be removed yet (a child still writing to it)
    goes back on the list and is tried again at exit."""
    with _SCRATCH_LOCK:
        start = len(_SCRATCH)
    yield
    left = remove_scratch(start)
    if left:
        with _SCRATCH_LOCK:
            _SCRATCH.extend(left)


@dataclass(frozen=True)
class DbTarget:
    engine: str
    host: str
    port: int
    user: str
    password: str = field(repr=False)
    database: str

    def config(self, **sections: Any) -> ReplicatorConfig:
        data: dict[str, Any] = {
            "source": {"cluster_id": CLUSTER_ID, "cdc_stream_id": CDC_STREAM_ID, "kinesis_stream_arn": KINESIS_ARN},
            "target": {
                "engine": self.engine,
                "host": self.host,
                "port": self.port,
                "database": self.database,
                "tls": "disable" if self.engine == "aurora-postgresql" and self.host in _LOOPBACK else "require",
                "credentials": {"username": self.user, "password_env": PASSWORD_ENV},
            },
            # The fakes (FakeDsql, FakeKinesis) live in this process, so verification runs in a thread
            # here; test_run_verifies_in_a_child_process covers verify.isolation: process.
            "verify": {"isolation": "thread"},
        }
        for name, values in sections.items():
            data.setdefault(name, {}).update(values)
        # As dfr setup clone leaves the file: init refuses a declared baseline read from the trim horizon.
        return with_cutover(ReplicatorConfig.model_validate(data))

    def resolver(self) -> CredentialResolver:
        return CredentialResolver(environ={PASSWORD_ENV: self.password})


class FakeAws:
    """Stands in for Kinesis and DSQL. Tests change the fields to simulate the account."""

    def __init__(self) -> None:
        self.kinesis = KinesisStreamInfo(arn=KINESIS_ARN, status="ACTIVE", created_at=KINESIS_CREATED,
                                         retention_hours=168)
        self.cdc = CdcStreamInfo(cluster_id=CLUSTER_ID, stream_id=CDC_STREAM_ID, status="ACTIVE",
                                 kinesis_arn=KINESIS_ARN)

    def kinesis_stream(self, arn: str) -> KinesisStreamInfo:
        return self.kinesis

    def cdc_stream(self, cluster_id: str, stream_id: str) -> CdcStreamInfo:
        return self.cdc

    def cdc_streams(self, cluster_id: str) -> list[CdcStreamInfo]:
        return [self.cdc]


class FakeDsql:
    """The DSQL side for tests. The canary row is simulated: every write can emit the CDC record the
    real stream would deliver (``on_write``). Everything else goes to ``standin``, a PostgreSQL
    database playing DSQL, when one is given; without it catalog queries fail like an unreachable DSQL."""

    def __init__(self, on_write: Optional[Callable[[int, datetime], None]] = None,
                 standin: Optional[Callable[[], TargetDb]] = None) -> None:
        self.on_write = on_write
        self.standin = standin
        self.seq = 0
        self.table = False
        self.fail: Optional[str] = None
        self.writes = 0
        self.lock = threading.Lock()

    def connect(self, cfg: Any) -> "FakeDsqlConnection":
        if self.fail:
            raise ReplicatorError("cannot connect to Aurora DSQL", why=self.fail)
        return FakeDsqlConnection(self, self.standin() if self.standin else None)


def _canary_sql(sql: str, params: Any) -> bool:
    return "_dfr_canary" in sql or "_dfr_canary" in [str(p) for p in (params or ())]


class FakeDsqlConnection:
    description = "fake dsql"

    def __init__(self, dsql: FakeDsql, real: Optional[TargetDb]) -> None:
        self.dsql = dsql
        self.real = real

    @property
    def raw(self) -> Any:
        assert self.real is not None, "this fake DSQL has no stand-in database"
        return self.real.raw

    @property
    def dialect(self) -> Any:
        from dsql_fallback_replicator.target.dialect import POSTGRESQL

        return POSTGRESQL

    def fetchone(self, sql: str, params: Any = ()) -> Optional[tuple[Any, ...]]:
        if _canary_sql(sql, params):
            return (1,) if self.dsql.table else None
        if self.real is not None:
            return self.real.fetchone(sql, params)
        raise RuntimeError(f"fake DSQL cannot run: {sql[:60]}")

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        if self.real is not None:
            return self.real.fetchall(sql, params)
        raise RuntimeError("fake DSQL has no catalog")

    def execute(self, sql: str, params: Any = ()) -> int:
        if not _canary_sql(sql, params):
            if self.real is not None:
                return self.real.execute(sql, params)
            raise RuntimeError(f"fake DSQL cannot run: {sql[:60]}")
        with self.dsql.lock:
            if self.dsql.fail:
                raise ReplicatorError("DSQL is unreachable", why=self.dsql.fail)
            if sql.startswith(("CREATE TABLE", "INSERT")):
                self.dsql.table = True
                return 1
            if sql.startswith("UPDATE"):
                self.dsql.seq += 1
                self.dsql.writes += 1
                seq, moment = self.dsql.seq, datetime.now(timezone.utc)
            else:
                raise RuntimeError(f"fake DSQL cannot run: {sql[:60]}")
        if self.dsql.on_write is not None:
            self.dsql.on_write(seq, moment)
        return 1

    def commit(self) -> None:
        if self.real is not None:
            self.real.commit()

    def rollback(self) -> None:
        if self.real is not None:
            self.real.rollback()

    def close(self) -> None:
        if self.real is not None:
            self.real.close()


_STANDINS: list[str] = []


def _pg_raw(dbname: str, autocommit: bool = False) -> Any:
    base = _parse("DFR_TEST_PG_DSN", "aurora-postgresql")
    sslmode = "disable" if base.host in _LOOPBACK else "require"
    return psycopg.connect(host=base.host, port=base.port, user=base.user, password=base.password, dbname=dbname,
                           sslmode=sslmode, autocommit=autocommit, connect_timeout=5)


def _pg_admin() -> tuple[Any, Callable[..., Any]]:
    base = _parse("DFR_TEST_PG_DSN", "aurora-postgresql")
    return _wait(lambda: _pg_raw(base.database, autocommit=True), "PostgreSQL"), _pg_raw


@dataclass(frozen=True)
class Standin:
    """A PostgreSQL database playing DSQL. Picklable, so the verification process opens it too
    (it reads DFR_TEST_PG_DSN from the environment it inherited)."""

    database: str

    def __call__(self) -> TargetDb:
        from dsql_fallback_replicator.target.dialect import POSTGRESQL

        return TargetDb(_pg_raw(self.database), POSTGRESQL, "dsql stand-in")

    def for_config(self, cfg: Any) -> TargetDb:
        return self()


def new_standin(*statements: str) -> Standin:
    """A fresh PostgreSQL database playing DSQL, dropped at the end of the session."""
    admin, _ = _pg_admin()
    name = f"dfr_dsql_{uuid.uuid4().hex[:12]}"
    try:
        admin.execute(f'CREATE DATABASE "{name}"')
    finally:
        admin.close()
    _STANDINS.append(name)
    connect = Standin(name)

    if statements:
        db = connect()
        try:
            for statement in statements:
                db.execute(statement)
            db.commit()
        finally:
            db.close()
    return connect


@pytest.fixture(scope="session", autouse=True)
def _drop_standins() -> Iterator[None]:
    yield
    if not _STANDINS or not os.environ.get("DFR_TEST_PG_DSN"):
        return
    admin, _ = _pg_admin()
    try:
        for name in _STANDINS:
            admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    finally:
        admin.close()


class FakeCloudWatch:
    def __init__(self) -> None:
        self.calls: list[tuple[str, list[dict[str, Any]]]] = []
        self.fail = False

    def put_metric_data(self, namespace: str, data: Any) -> None:
        if self.fail:
            raise RuntimeError("cloudwatch unavailable")
        self.calls.append((namespace, list(data)))

    def latest(self, name: str) -> Optional[float]:
        for _, data in reversed(self.calls):
            for datum in data:
                if datum["MetricName"] == name:
                    return float(datum["Value"])
        return None


class FakeSns:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str]] = []

    def publish(self, subject: str, message: str) -> None:
        self.messages.append((subject, message))


def make_services(target: DbTarget, identity: Optional[ProcessIdentity] = None, aws: Optional[FakeAws] = None,
                  pid_alive: Any = None, kinesis: Optional[FakeKinesis] = None, kill_point: Any = None,
                  state_dir: Optional[Path] = None, dsql: Optional[FakeDsql] = None,
                  cloudwatch: Optional[FakeCloudWatch] = None, sns: Optional[FakeSns] = None,
                  job_intervals: Optional[dict[str, float]] = None) -> Services:
    me = identity or ProcessIdentity(instance_id="i-0aaaaaaaaaaaaaaaa", pid=os.getpid(), started_at=int(time.time()))
    stream = kinesis or FakeKinesis(1, created_at=KINESIS_CREATED)
    fake_dsql = dsql or FakeDsql()
    services = Services(aws=aws or FakeAws(), resolver=target.resolver(), identity_factory=lambda: me,
                        kinesis_factory=lambda cfg: stream, idle_sleep=0.05,
                        state_dir=state_dir or scratch_dir("dfr-state-"),
                        dsql_factory=fake_dsql.connect,  # type: ignore[arg-type]
                        metrics_factory=lambda cfg: cloudwatch,
                        notifier_factory=lambda cfg: sns,
                        job_intervals=job_intervals)
    if pid_alive is not None:
        services.pid_alive = pid_alive
    if kill_point is not None:
        services.kill_point = kill_point
    return services


def _parse(var: str, engine: str) -> DbTarget:
    raw = os.environ.get(var)
    if not raw:
        pytest.skip(f"{var} is not set (see dev/compose.yaml)")
    url = urlsplit(raw)
    host = url.hostname or "127.0.0.1"
    if host not in _LOOPBACK and os.environ.get("DFR_TEST_ALLOW_REMOTE") != "1":
        pytest.fail(
            f"refusing destructive integration tests against non-loopback host {host}; "
            "set DFR_TEST_ALLOW_REMOTE=1 only for a disposable dev cluster"
        )
    return DbTarget(
        engine=engine,
        host=host,
        port=url.port or (5432 if engine == "aurora-postgresql" else 3306),
        user=unquote(url.username or ""),
        password=unquote(url.password or ""),
        database=(url.path or "/").lstrip("/") or "postgres",
    )


def _wait(connect: Any, what: str, timeout: float = 90.0) -> Any:
    deadline = time.monotonic() + timeout
    while True:
        try:
            return connect()
        except (psycopg.OperationalError, mysql.connector.Error) as exc:
            if time.monotonic() > deadline:
                pytest.fail(f"{what} is not reachable: {exc}")
            time.sleep(1)


@pytest.fixture
def pg_target() -> Iterator[DbTarget]:
    base = _parse("DFR_TEST_PG_DSN", "aurora-postgresql")
    sslmode = "disable" if base.host in _LOOPBACK else "require"
    admin = _wait(
        lambda: psycopg.connect(host=base.host, port=base.port, user=base.user, password=base.password,
                                dbname=base.database, sslmode=sslmode, autocommit=True, connect_timeout=5),
        "PostgreSQL",
    )
    name = f"dfr_test_{uuid.uuid4().hex[:12]}"
    admin.execute(f'CREATE DATABASE "{name}"')
    try:
        yield DbTarget(base.engine, base.host, base.port, base.user, base.password, name)
    finally:
        admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        admin.close()


@pytest.fixture
def mysql_target() -> Iterator[DbTarget]:
    base = _parse("DFR_TEST_MYSQL_DSN", "aurora-mysql")
    admin = _wait(
        lambda: mysql.connector.connect(host=base.host, port=base.port, user=base.user, password=base.password,
                                        autocommit=True, connection_timeout=5, use_pure=True),
        "MySQL",
    )
    cursor = admin.cursor()
    cursor.execute("DROP DATABASE IF EXISTS `_dfr_meta`")
    try:
        yield base
    finally:
        cursor.execute("DROP DATABASE IF EXISTS `_dfr_meta`")
        cursor.close()
        admin.close()


@pytest.fixture(params=["postgresql", "mysql"])
def target(request: pytest.FixtureRequest) -> DbTarget:
    return request.getfixturevalue("pg_target" if request.param == "postgresql" else "mysql_target")


@pytest.fixture
def db(target: DbTarget) -> Iterator[TargetDb]:
    """A replicator connection to the target (TLS and writer checks included)."""
    cfg = target.config()
    connection = make_services(target).open_target(cfg)
    try:
        yield connection
    finally:
        connection.close()


def open_db(target: DbTarget) -> TargetDb:
    return make_services(target).open_target(target.config())


@pytest.fixture
def dsql_standin() -> Iterator[Callable[[], TargetDb]]:
    """A PostgreSQL database standing in for DSQL's catalog (information_schema only)."""
    from dsql_fallback_replicator.target.dialect import POSTGRESQL

    base = _parse("DFR_TEST_PG_DSN", "aurora-postgresql")
    sslmode = "disable" if base.host in _LOOPBACK else "require"

    def raw(dbname: str, autocommit: bool = False) -> Any:
        return psycopg.connect(host=base.host, port=base.port, user=base.user, password=base.password, dbname=dbname,
                               sslmode=sslmode, autocommit=autocommit, connect_timeout=5)

    admin = _wait(lambda: raw(base.database, autocommit=True), "PostgreSQL")
    name = f"dfr_dsql_{uuid.uuid4().hex[:12]}"
    admin.execute(f'CREATE DATABASE "{name}"')
    try:
        yield lambda: TargetDb(raw(name), POSTGRESQL, "dsql stand-in")
    finally:
        admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        admin.close()


def mark_verified(target: DbTarget) -> None:
    """What a finished round of continuous verification leaves behind: every DSQL table matched.
    For tests of rollback that are not about verification."""
    import time as _time

    from dsql_fallback_replicator.meta import verify_log
    from dsql_fallback_replicator.target.catalog import load_catalog

    db = open_db(target)
    try:
        catalog = load_catalog(db, "dsql")
        assert catalog is not None, "init has not saved the DSQL catalog"
        for key in catalog.tables:
            verify_log.record_match(db, key, _time.time_ns())
        db.commit()
    finally:
        db.close()
