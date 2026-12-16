# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Appendix A, the target side: lost connections, failover, outages, transient errors, stuck
transactions, password rotation and schema changes on the target."""

from __future__ import annotations

import io
import random
import time
import uuid
from typing import Any

import mysql.connector
import psycopg
import psycopg.errors
import pytest

from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.errors import TargetUnavailable
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.sentinel import SentinelError
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis

from ..integration.test_run_replication import Stream
from .harness import KINESIS_CREATED, Connections, Scenario, order

pytestmark = pytest.mark.integration


def lost_connection(mysql_engine: bool) -> Exception:
    if mysql_engine:
        return mysql.connector.errors.OperationalError(errno=2013, msg="Lost connection to MySQL server during query")
    return psycopg.OperationalError("server closed the connection unexpectedly")


@pytest.mark.parametrize("point", ["before_commit", "after_commit"])
def test_a02_connection_lost_around_the_commit(scenario: Any, point: str) -> None:
    """A2: the connection drops after the commit was requested, before the answer.

    Requirements: 7-7

    The driver error comes either before the COMMIT reached the server (nothing committed) or after
    it (committed). run cannot tell; it applies the same batch again and LWW makes the second
    application a no-op. The final state, the watermarks and the ledger are as if nothing happened.
    """
    s: Scenario = scenario(concurrency={"batch_rows": 5})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=3)
    kinesis.put_many(stream.payloads(40), rng=random.Random(1))
    raised = {"n": 0, "calls": 0}

    def drop_once(name: str) -> None:        # every third commit of the first nine, on different batches
        if name == point:
            raised["calls"] += 1
            if raised["calls"] % 3 == 1 and raised["n"] < 3:
                raised["n"] += 1
                raise lost_connection(s.mysql)

    outcome = s.run(kinesis, lambda: s.orders() == stream.present(), kill_point=drop_once)
    assert outcome.ok, outcome.logs[-3000:]
    assert raised["n"] == 3
    assert s.orders() == stream.present()
    assert s.count("dlq") == 0
    assert s.count("tx_ledger", "status <> 'complete'") == 0
    assert s.count("tx_ledger", "received_count <> total_records") == 0


def test_a03_failover_read_only_writer_then_new_writer(scenario: Any) -> None:
    """A3: target Aurora failover.

    Requirements: 8-2, 8-13

    While run applies, the writer turns read-only and every connection is cut. The batch in flight
    counts as rolled back, the pool is dropped, new connections are refused while the server is
    read-only (MySQL: the writer check; PostgreSQL: the read-only error), and once a writer
    accepts writes again the batch is applied from the start. Only the lag grows.
    """
    s: Scenario = scenario(concurrency={"batch_rows": 10}, retry={"base_seconds": 0.05, "cap_seconds": 0.2,
                                                                  "max_retries": 2})
    kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=5)
    kinesis.put_many(stream.payloads(30), rng=random.Random(2))
    services = s.services(kinesis)
    conns = Connections(s, services)
    phase: dict[str, Any] = {"n": 0, "at": 0.0}

    def done() -> bool:
        if phase["n"] == 0 and s.orders() == stream.present():
            conns.read_only(True)
            conns.cut()
            kinesis.put_many(stream.payloads(30), rng=random.Random(3))
            phase.update(n=1, at=time.monotonic(), opened=conns.count)
        elif phase["n"] == 1 and time.monotonic() - phase["at"] > 2.0:
            conns.read_only(False)
            phase["n"] = 2
        elif phase["n"] == 2:
            return s.orders() == stream.present()
        return False

    outcome = s.run(services=services, done=done, timeout=40)
    assert outcome.ok, outcome.logs[-3000:]
    assert phase["n"] == 2 and s.orders() == stream.present()
    assert s.count("dlq") == 0
    assert conns.count > phase["opened"], "the pool did not reconnect"


def test_a04_long_target_outage_is_retried_without_limit(scenario: Any) -> None:
    """A4: the target stays down for a long time.

    Requirements: 8-1, 8-12, 14-7

    Connections are cut and new ones refused for far longer than retry.max_retries backoffs.
    run keeps retrying, commits nothing (the checkpoint stays put, Kinesis is the buffer), sends
    nothing to the DLQ, and catches up once the target is back. A run started during the outage
    exits without counting toward the crash-loop sentinel, so systemd keeps restarting it.
    """
    s: Scenario = scenario(retry={"base_seconds": 0.05, "cap_seconds": 0.1, "max_retries": 1},
                           policy={"crash_loop_limit": 2})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=7)
    kinesis.put_many(stream.payloads(20))
    services = s.services(kinesis)
    conns = Connections(s, services)
    phase: dict[str, Any] = {"n": 0}

    def done() -> bool:
        if phase["n"] == 0 and s.orders() == stream.present():
            phase["before"] = s.sequences()
            conns.down = True
            conns.cut()
            kinesis.put_many(stream.payloads(20))
            phase.update(n=1, at=time.monotonic())
        elif phase["n"] == 1 and time.monotonic() - phase["at"] > 3.0:
            phase["during"] = s.sequences()
            conns.down = False
            phase["n"] = 2
        elif phase["n"] == 2:
            return s.orders() == stream.present()
        return False

    outcome = s.run(services=services, done=done, timeout=40)
    assert outcome.ok, outcome.logs[-3000:]
    assert phase["during"] == phase["before"]
    assert s.orders() == stream.present() and s.count("dlq") == 0
    assert '"msg": "lease heartbeat failed"' in outcome.logs

    # Started while the target is down: exit 1 for systemd to restart, never the sentinel.
    down = s.services(kinesis)
    Connections(s, down).down = True
    for _ in range(4):
        outcome = s.run(services=down, timeout=5)
        assert isinstance(outcome.error, TargetUnavailable), outcome
        assert not isinstance(outcome.error, SentinelError)
    assert down.sentinel(s.cfg).consecutive_fatal == 0


def transient_error(mysql_engine: bool, kind: str) -> Exception:
    if mysql_engine:
        if kind == "deadlock":
            return mysql.connector.errors.InternalError(errno=1213, msg="Deadlock found when trying to get lock")
        return mysql.connector.errors.DatabaseError(errno=1205, msg="Lock wait timeout exceeded")
    if kind == "deadlock":
        return psycopg.errors.DeadlockDetected("deadlock detected")
    return psycopg.errors.LockNotAvailable("canceling statement due to lock timeout")


@pytest.mark.parametrize("kind", ["deadlock", "lock-timeout"])
def test_a14_transient_database_errors_retry_and_never_dead_letter(scenario: Any, kind: str) -> None:
    """A14: transient database errors (deadlock, lock wait timeout).

    Requirements: 8-1, 8-3

    The target raises the engine's own deadlock or lock-timeout error inside the batch transaction,
    fewer times than retry.max_retries. The whole batch is retried after a backoff; nothing goes
    to the DLQ and the result is the same as without the errors.
    """
    s: Scenario = scenario(retry={"base_seconds": 0.02, "cap_seconds": 0.05, "max_retries": 5})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=9)
    kinesis.put_many(stream.payloads(20))
    raised = {"n": 0}

    def fail(name: str) -> None:
        if name == "before_commit" and raised["n"] < 4:
            raised["n"] += 1
            raise transient_error(s.mysql, kind)

    outcome = s.run(kinesis, lambda: s.orders() == stream.present(), kill_point=fail)
    assert outcome.ok, outcome.logs[-3000:]
    assert raised["n"] == 4 and s.orders() == stream.present()
    assert s.count("dlq") == 0


def test_a31_a_stuck_transaction_is_ended_by_the_database(scenario: Any) -> None:
    """A31: the process stops inside a transaction while it holds locks.

    Requirements: 7-11

    Replication sessions carry the server-side timeouts (PostgreSQL idle_in_transaction_session_timeout
    and statement_timeout; MySQL innodb_lock_wait_timeout, max_execution_time and wait_timeout, since
    MySQL has no idle-in-transaction timeout). A replication session that locks a row and then
    stops talking is ended by the database (the timeout is shortened to one second for the test):
    the lock is released for the next writer, and the stuck session's next statement fails with
    an error the apply path treats as a lost connection, which it retries.
    """
    from dsql_fallback_replicator.apply.errors import is_connection_loss
    from dsql_fallback_replicator.target.pool import TargetPool, settings_for

    s: Scenario = scenario()
    s.sql(f"INSERT INTO {s.q()} (id, qty) VALUES (1, 1)")
    pool = TargetPool(s.db, settings_for(s.engine, "fail"), size=2)
    try:
        with pool.connection() as stuck:
            if s.mysql:
                assert stuck.fetchone("SELECT @@session.innodb_lock_wait_timeout, @@session.max_execution_time, "
                                      "@@session.wait_timeout") == (30, 300_000, 300)
                stuck.execute("SET SESSION wait_timeout = 1")
            else:
                assert stuck.fetchone("SELECT current_setting('idle_in_transaction_session_timeout'), "
                                      "current_setting('statement_timeout')") == ("1min", "5min")
                stuck.execute("SET idle_in_transaction_session_timeout = '1s'")
            stuck.commit()
            stuck.fetchone(f"SELECT qty FROM {s.q()} WHERE id = 1 FOR UPDATE")   # the lock, then silence
            time.sleep(2.5)

            other = s.db()
            try:
                other.execute("SET SESSION innodb_lock_wait_timeout = 1" if s.mysql else "SET lock_timeout = '1s'")
                assert other.fetchone(f"SELECT qty FROM {s.q()} WHERE id = 1 FOR UPDATE") == (1,)
                other.rollback()
            finally:
                other.close()
            with pytest.raises(Exception) as caught:
                stuck.fetchone("SELECT 1")
            assert is_connection_loss(caught.value), repr(caught.value)
    except (psycopg.Error, mysql.connector.Error):
        pass     # the pool drops the dead connection on the way out
    finally:
        pool.close()


def test_a43_target_schema_change_while_running(scenario: Any) -> None:
    """A43: the target (Aurora) schema changes while run applies.

    Requirements: 17-11-1, 17-11-2

    A column the mapping writes is dropped on the target and a new column with a default is added.
    The next batch fails with "unknown column"; run re-reads the target catalog, derives the mapping
    again and applies the batch without the dropped column. The new column is not in DSQL, so rows
    keep its default. Nothing goes to the DLQ.
    """
    s: Scenario = scenario()
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    for pk in range(1, 4):
        kinesis.put(order(s.schema, pk, pk, 100 + pk))
    phase = {"n": 0}

    def done() -> bool:
        if phase["n"] == 0 and len(s.orders()) == 3:
            s.sql(f"ALTER TABLE {s.q()} DROP COLUMN note", f"ALTER TABLE {s.q()} ADD COLUMN extra integer DEFAULT 7")
            for pk in range(2, 6):
                kinesis.put(order(s.schema, pk, pk * 10, 200 + pk))
            phase["n"] = 1
        elif phase["n"] == 1:
            return s.orders() == {1: 1, 2: 20, 3: 30, 4: 40, 5: 50}
        return False

    outcome = s.run(kinesis, done)
    assert outcome.ok, outcome.logs[-3000:]
    assert s.orders() == {1: 1, 2: 20, 3: 30, 4: 40, 5: 50}
    assert dict(s.rows(f"SELECT id, extra FROM {s.q()}")) == {1: 7, 2: 7, 3: 7, 4: 7, 5: 7}
    assert s.count("dlq") == 0
    assert '"msg": "catalog changed"' in outcome.logs


class RotatingSecret(dict):  # type: ignore[type-arg]
    """A password source that keeps returning the old value ``stale`` more times after a rotation,
    the way a cached or not yet propagated secret does."""

    def __init__(self, name: str, value: str) -> None:
        super().__init__({name: value})
        self.name, self.current, self.old, self.stale, self.reads = name, value, value, 0, 0

    def rotate(self, new: str, *, stale: int) -> None:
        self.old, self.current, self.stale, self.reads = self.current, new, stale, 0

    def get(self, key: str, default: Any = None) -> Any:
        if key != self.name:
            return super().get(key, default)
        self.reads += 1
        if self.stale > 0:
            self.stale -= 1
            return self.old
        return self.current


@pytest.mark.parametrize("secret_updated", [True, False])
def test_a45_password_rotation_reads_the_secret_again(scenario: Any, secret_updated: bool) -> None:
    """A45: the target password is rotated.

    Requirements: 2-4-1

    The account's password changes and every connection is cut. The first reconnect still reads the
    old password and is refused; run reads the credentials again and retries once, which succeeds,
    and replication goes on. If the secret was not updated at all the second attempt fails too and
    run stops with an error that names the credentials, not as an outage.
    """
    from dsql_fallback_replicator.target.credentials import CredentialResolver

    from ..integration.conftest import PASSWORD_ENV

    s: Scenario = scenario()
    account = f"dfr_rot_{uuid.uuid4().hex[:6]}"
    if s.mysql:
        s.sql(f"CREATE USER '{account}'@'%' IDENTIFIED BY 'old-Pass-1'", f"GRANT ALL PRIVILEGES ON *.* TO '{account}'@'%'")
    else:
        s.sql(f"CREATE ROLE {account} LOGIN SUPERUSER PASSWORD 'old-Pass-1'")

    def forget_account() -> None:
        admin = s.db()
        try:
            if s.mysql:
                admin.execute(f"DROP USER IF EXISTS '{account}'@'%'")
            else:
                admin.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = %s", (account,))
                admin.execute(f"DROP ROLE IF EXISTS {account}")
            admin.commit()
        finally:
            admin.close()

    s.cleanups.append(forget_account)
    creds = s.cfg.target.credentials.model_copy(update={"username": account})
    cfg = s.cfg.model_copy(update={"target": s.cfg.target.model_copy(update={"credentials": creds})})
    # Another account is a change of the target section: init checks it before the first start (D4).
    out = io.StringIO()
    checking = s.services()
    checking.resolver = CredentialResolver(environ={PASSWORD_ENV: "old-Pass-1"})
    assert run_init(cfg, checking, config_label="t.yaml", out=out,
                    options=InitOptions(forward_cdc_stopped=True)) == ExitCode.OK, out.getvalue()
    secret = RotatingSecret(PASSWORD_ENV, "old-Pass-1")
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(order(s.schema, 1, 1, 100))
    services = s.services(kinesis)
    services.resolver = CredentialResolver(environ=secret)
    conns = Connections(s, services)
    phase = {"n": 0}

    def done() -> bool:
        if phase["n"] == 0 and s.orders() == {1: 1}:
            with conns.paused():          # password, secret and cut change together
                if s.mysql:
                    s.sql(f"ALTER USER '{account}'@'%' IDENTIFIED BY 'new-Pass-2'")
                else:
                    s.sql(f"ALTER ROLE {account} PASSWORD 'new-Pass-2'")
                secret.rotate("new-Pass-2", stale=1 if secret_updated else 1_000_000)
                conns.cut()
            kinesis.put(order(s.schema, 2, 2, 200))
            phase["n"] = 1
        return phase["n"] == 1 and s.orders() == {1: 1, 2: 2}

    outcome = s.run(services=services, cfg=cfg, done=done, timeout=20)
    if secret_updated:
        assert outcome.ok, (getattr(outcome.error, "why", None), outcome.logs[-3000:])
        assert s.orders() == {1: 1, 2: 2} and secret.reads >= 2
        return
    assert outcome.error is not None and not isinstance(outcome.error, TargetUnavailable), outcome
    # The variable stands in for a rotating secret here. Read twice, it still failed: the action names the
    # variable; where to put the right one depends on what started the process (unit tests cover each).
    action = getattr(outcome.error, "action", None) or ""
    assert f"{PASSWORD_ENV} does not hold the password of {account}: " in action, outcome.error
    assert f"dfr config set-password {PASSWORD_ENV}" in [c.text for c in outcome.error.commands], outcome.error
    assert s.orders() == {1: 1}
    assert services.sentinel(cfg).consecutive_fatal == 1     # counted: retrying will not fix it
