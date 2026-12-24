# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Replication connections: session settings and a small pool (requirements 7-11, 8-13, 11-2, 20-1, 20-4).

Every replication session runs with:
- PostgreSQL: ``session_replication_role = replica`` (no FK checks, no CASCADE, no ordinary
  triggers), READ COMMITTED, UTC, ``idle_in_transaction_session_timeout``, ``statement_timeout``.
- MySQL: ``foreign_key_checks = 0``, READ-COMMITTED (design D21), UTC, a strict ``sql_mode``,
  ``innodb_lock_wait_timeout``, ``max_execution_time``, ``wait_timeout`` (MySQL has no
  idle-in-transaction timeout: a session that stops talking is closed and its transaction
  rolled back after this, D46).

Settings are applied once per connection and checked at the start of every batch
transaction (design §3.3 step 0a). A connection whose settings do not hold is never used.

New connections come only from ``target/connect.open_target`` (design D19), which checks
TLS and that the server is the writer. After a failover the pool drops every connection;
the next ones resolve the cluster endpoint again and land on the new writer. A connection
idle longer than ``max_idle_seconds`` is closed instead of reused, before MySQL's
``wait_timeout`` would close it under a batch.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Optional

import mysql.connector
import psycopg

from ..errors import ReplicatorError
from ..runnable import dfr
from .db import TargetDb

# NO_AUTO_VALUE_ON_ZERO: a replicated key 0 is the value 0. Without it MySQL treats 0 in an
# AUTO_INCREMENT column as "generate the next value", so the row would be stored under another key
# and every later change of it would insert yet another row (found in the Seoul E2E validation).
_MYSQL_STRICT_MODES = ("STRICT_TRANS_TABLES", "STRICT_ALL_TABLES", "NO_ENGINE_SUBSTITUTION",
                       "ERROR_FOR_DIVISION_BY_ZERO", "NO_AUTO_VALUE_ON_ZERO")
_MYSQL_ZERO_DATE_MODES = ("NO_ZERO_IN_DATE", "NO_ZERO_DATE")


class SessionSetupError(ReplicatorError):
    """The replication session settings could not be applied (e.g. a missing privilege, 20-3)."""


@dataclass(frozen=True)
class SessionSettings:
    engine: str
    zero_date: str = "fail"                 # policy.zero_date: "zero-date" allows '0000-00-00'
    idle_in_transaction_seconds: int = 60
    statement_timeout_seconds: int = 300
    lock_wait_timeout_seconds: int = 30
    wait_timeout_seconds: int = 300          # MySQL: an idle session (in a transaction or not) is closed

    @property
    def is_mysql(self) -> bool:
        return self.engine == "aurora-mysql"

    @property
    def sql_mode(self) -> str:
        modes = list(_MYSQL_STRICT_MODES)
        if self.zero_date != "zero-date":
            modes += _MYSQL_ZERO_DATE_MODES
        return ",".join(sorted(modes))

    def statements(self) -> list[str]:
        if self.is_mysql:
            statements = [
                "SET SESSION foreign_key_checks = 0",
                "SET SESSION time_zone = '+00:00'",
                f"SET SESSION sql_mode = '{self.sql_mode}'",
                "SET SESSION transaction_isolation = 'READ-COMMITTED'",
                f"SET SESSION innodb_lock_wait_timeout = {int(self.lock_wait_timeout_seconds)}",
                f"SET SESSION max_execution_time = {int(self.statement_timeout_seconds) * 1000}",
                f"SET SESSION wait_timeout = {int(self.wait_timeout_seconds)}",
                "SET SESSION autocommit = 0",
                "SET NAMES utf8mb4",
            ]
            return statements
        return [
            "SET session_replication_role = replica",
            "SET TIME ZONE 'UTC'",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED",
            f"SET idle_in_transaction_session_timeout = '{int(self.idle_in_transaction_seconds)}s'",
            f"SET statement_timeout = '{int(self.statement_timeout_seconds)}s'",
        ]


_MYSQL_SESSION = ("SELECT @@session.foreign_key_checks, @@session.time_zone, @@session.sql_mode, "
                  "@@session.transaction_isolation, @@session.autocommit, @@session.character_set_client")
_PG_SESSION = ("SELECT current_setting('session_replication_role'), current_setting('TimeZone'), "
               "current_setting('transaction_isolation')")


def session_check_sql(settings: SessionSettings) -> str:
    """The statement ``check_session`` reads; a batch sends it first (``TargetDb.send``)."""
    return _MYSQL_SESSION if settings.is_mysql else _PG_SESSION


def session_problems(db: TargetDb, settings: SessionSettings, row: Optional[tuple[Any, ...]]) -> list[str]:
    """Settings in ``row`` (the result of ``session_check_sql``) that differ from the expected ones."""
    assert row is not None
    problems: list[str] = []
    if settings.is_mysql:
        fk, zone, mode, isolation, autocommit, charset = row
        if int(fk) != 0:
            problems.append(f"foreign_key_checks is {fk}")
        if zone not in ("+00:00", "UTC"):
            problems.append(f"time_zone is {zone}")
        if set(str(mode).split(",")) != set(settings.sql_mode.split(",")):
            problems.append(f"sql_mode is {mode}")
        if isolation != "READ-COMMITTED":
            problems.append(f"transaction_isolation is {isolation}")
        if int(autocommit) != 0:
            problems.append("autocommit is on")
        if charset != "utf8mb4":
            problems.append(f"character_set_client is {charset}")
        return problems
    role, zone, isolation = row
    if role != "replica":
        problems.append(f"session_replication_role is {role}")
    if zone not in ("UTC", "Etc/UTC"):
        problems.append(f"TimeZone is {zone}")
    if isolation != "read committed":
        problems.append(f"transaction_isolation is {isolation}")
    if db.raw.autocommit:
        problems.append("autocommit is on")
    return problems


def check_session(db: TargetDb, settings: SessionSettings) -> list[str]:
    """Settings that differ from the expected values; empty when the session is usable.

    Read-only and lock-free, so it is safe as the first statement of a batch transaction.
    """
    return session_problems(db, settings, db.fetchone(session_check_sql(settings)))


def apply_session(db: TargetDb, settings: SessionSettings) -> None:
    """Apply and verify the replication session settings; raise when they do not hold (20-4).

    A read-only connection (a read-only command's, design S2) commits nothing: its settings go
    through ``TargetDb.set_session`` (PostgreSQL outside a transaction, so no rollback undoes
    them; O2 B12)."""
    try:
        if getattr(db, "read_only", False):
            db.set_session(settings.statements())
        else:
            for statement in settings.statements():
                db.execute(statement)
            db.commit()
    except (psycopg.Error, mysql.connector.Error) as exc:
        db.rollback()
        raise SessionSetupError(
            "cannot apply the replication session settings",
            why=str(exc).strip(),
            action="grant the replicator's account its privileges (on Aurora PostgreSQL they include SET on the "
                   "parameter session_replication_role); this prints the grants",
            commands=(dfr("setup", "sql"),),
        ) from None
    problems = check_session(db, settings)
    db.rollback()
    if problems:
        raise SessionSetupError("the replication session settings did not take effect", why="; ".join(problems),
                                action="check the privileges of the replicator's account and the parameter group")


class PoolExhausted(ReplicatorError):
    """No connection became free in time."""


class TargetPool:
    """A pool of replication connections, one per worker plus spares (9-3). It grows with the
    workers (``grow``, after resharding) and never shrinks. Connections open on demand, so the
    size is a limit, not a count of open connections."""

    def __init__(self, connect: Callable[[], TargetDb], settings: SessionSettings, size: int, *,
                 acquire_timeout: float = 300.0, max_idle_seconds: Optional[float] = None,
                 clock: Callable[[], float] = time.monotonic) -> None:
        if size < 1:
            raise ValueError("pool size must be at least 1")
        self._connect = connect
        self.settings = settings
        self.size = size
        self._acquire_timeout = acquire_timeout
        # Well inside MySQL's wait_timeout, so the server never closes a connection the pool hands out.
        self._max_idle = max_idle_seconds if max_idle_seconds is not None else settings.wait_timeout_seconds * 0.8
        self._clock = clock
        self._lock = threading.Condition()
        self._idle: list[tuple[int, TargetDb, float]] = []
        self._in_use = 0
        self._generation = 0
        self._closed = False
        self.last_wait_seconds = 0.0           # read by backpressure (8-10)
        self.connections_opened = 0

    def _open(self) -> TargetDb:
        db = self._connect()
        try:
            apply_session(db, self.settings)
        except BaseException:
            db.close()
            raise
        self.connections_opened += 1
        return db

    @contextmanager
    def connection(self) -> Iterator[TargetDb]:
        """A ready connection for one unit of work. The caller ends its transaction.

        On a driver error the connection is dropped; on anything else it is rolled back and
        returned. A connection taken before ``discard_all`` is dropped when returned.
        """
        generation, db = self._take()
        healthy = True
        try:
            yield db
        except (psycopg.OperationalError, psycopg.InterfaceError, mysql.connector.errors.OperationalError,
                mysql.connector.errors.InterfaceError, mysql.connector.errors.ReadTimeoutError,
                mysql.connector.errors.WriteTimeoutError):
            healthy = False
            raise
        finally:
            if healthy:
                try:
                    db.rollback()
                except Exception:  # noqa: BLE001 - a connection that cannot roll back is broken
                    healthy = False
            self._give_back(generation, db, healthy)

    def _take(self) -> tuple[int, TargetDb]:
        started = self._clock()
        with self._lock:
            while True:
                if self._closed:
                    raise ReplicatorError("the target connection pool is closed")
                if self._idle:
                    generation, db, returned_at = self._idle.pop()
                    if generation == self._generation and self._clock() - returned_at < self._max_idle:
                        self._in_use += 1
                        self.last_wait_seconds = self._clock() - started
                        return generation, db
                    db.close()
                    continue
                if self._in_use < self.size:
                    self._in_use += 1
                    generation = self._generation
                    break
                remaining = self._acquire_timeout - (self._clock() - started)
                if remaining <= 0:
                    raise PoolExhausted("no target connection became free",
                                        why=f"all {self.size} connections stayed busy for {self._acquire_timeout:.0f}s")
                self._lock.wait(timeout=min(remaining, 1.0))
        try:
            db = self._open()
        except BaseException:
            with self._lock:
                self._in_use -= 1
                self._lock.notify()
            raise
        self.last_wait_seconds = self._clock() - started
        return generation, db

    def _give_back(self, generation: int, db: TargetDb, healthy: bool) -> None:
        with self._lock:
            self._in_use -= 1
            if healthy and not self._closed and generation == self._generation:
                self._idle.append((generation, db, self._clock()))
                db = None  # type: ignore[assignment]
            self._lock.notify()
        if db is not None:
            db.close()

    def grow(self, size: int) -> None:
        """Room for more workers. A smaller ``size`` changes nothing."""
        with self._lock:
            if size > self.size:
                self.size = size
                self._lock.notify_all()

    def discard_all(self) -> None:
        """After a failover: no existing connection may be used again (8-13)."""
        with self._lock:
            self._generation += 1
            idle, self._idle = self._idle, []
            self._lock.notify_all()
        for _, db, _ in idle:
            db.close()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            idle, self._idle = self._idle, []
            self._lock.notify_all()
        for _, db, _ in idle:
            db.close()

    @property
    def idle_count(self) -> int:
        with self._lock:
            return len(self._idle)


def settings_for(engine: str, zero_date: str) -> SessionSettings:
    return SessionSettings(engine=engine, zero_date=zero_date)
