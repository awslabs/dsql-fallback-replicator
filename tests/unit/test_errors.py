# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Error classifier (task 6.1, requirement 8-3): every table entry, promotion, application errors."""

from __future__ import annotations

import mysql.connector
import psycopg
import pytest

from dsql_fallback_replicator.apply.applier import DlqThreshold, DlqThresholdExceeded, _ReceivedWindow, check_dlq_threshold
from dsql_fallback_replicator.apply.encoding import LossyConversionError
from dsql_fallback_replicator.apply.errors import MYSQL_CODES, PG_CLASSES, PG_CODES, ErrorClass, classify
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.meta.lease import LeaseLostError
from dsql_fallback_replicator.record.decode import DecodeError
from dsql_fallback_replicator.record.envelope import UnsupportedEnvelopeVersion
from dsql_fallback_replicator.source.kinesis import KinesisThrottled
from dsql_fallback_replicator.target.pool import PoolExhausted


def pg_error(sqlstate: str) -> psycopg.Error:
    try:
        cls = psycopg.errors.lookup(sqlstate)
    except KeyError:
        cls = psycopg.errors.lookup(sqlstate[:2] + "000")
    return cls("boom")


@pytest.mark.parametrize("sqlstate, rule", sorted(PG_CODES.items()))
def test_every_postgresql_code(sqlstate, rule) -> None:
    result = classify(pg_error(sqlstate))
    assert (result.cls, result.connection, result.failover, result.catalog_refresh) == \
        (rule.cls, rule.connection, rule.failover, rule.catalog_refresh)
    assert result.code == f"pg:{sqlstate}"


@pytest.mark.parametrize("prefix, rule", sorted(PG_CLASSES.items()))
def test_every_postgresql_class(prefix, rule) -> None:
    sqlstate = {"08": "08006", "53": "53100", "22": "22003", "28": "28P01", "3D": "3D000", "XX": "XX000"}[prefix]
    assert classify(pg_error(sqlstate)).cls is rule.cls


@pytest.mark.parametrize("errno, rule", sorted(MYSQL_CODES.items()))
def test_every_mysql_code(errno, rule) -> None:
    result = classify(mysql.connector.errors.Error(msg="Duplicate entry 'x' for key 'users.uq'", errno=errno))
    assert (result.cls, result.connection, result.failover, result.catalog_refresh) == \
        (rule.cls, rule.connection, rule.failover, rule.catalog_refresh)


def test_mysql_primary_key_duplicate_is_not_a_hold() -> None:
    error = mysql.connector.errors.IntegrityError(msg="Duplicate entry '1' for key 'users.PRIMARY'", errno=1062)
    assert classify(error).cls is ErrorClass.TRANSIENT


def test_connection_errors_without_codes() -> None:
    assert classify(psycopg.OperationalError("server closed the connection")).connection
    assert classify(mysql.connector.errors.OperationalError(msg="lost")).connection
    assert classify(mysql.connector.errors.Error(msg="client", errno=2027)).connection
    assert classify(ConnectionResetError()).connection


@pytest.mark.parametrize("exc, cls", [
    (DecodeError("bad"), ErrorClass.PERMANENT),
    (LossyConversionError("c", "too big"), ErrorClass.PERMANENT),
    (UnsupportedEnvelopeVersion("2.0"), ErrorClass.PERMANENT),
    (KinesisThrottled("x"), ErrorClass.TRANSIENT),
    (LeaseLostError("lost"), ErrorClass.FATAL),
    (ReplicatorError("anything"), ErrorClass.FATAL),
    (RuntimeError("unknown"), ErrorClass.TRANSIENT),
])
def test_application_errors(exc, cls) -> None:
    assert classify(exc).cls is cls


def test_pool_exhaustion_retries_without_limit() -> None:
    result = classify(PoolExhausted("busy"))
    assert result.cls is ErrorClass.TRANSIENT and result.connection


def test_unknown_errors_are_promoted_to_permanent() -> None:
    result = classify(RuntimeError("weird")).promoted()
    assert result.cls is ErrorClass.PERMANENT and "after retries" in result.message


def test_dlq_threshold() -> None:
    threshold = DlqThreshold(count=10, ratio_1h=0.001)
    check_dlq_threshold(threshold, pending=9, recent=9, received_last_hour=0)
    with pytest.raises(DlqThresholdExceeded):
        check_dlq_threshold(threshold, pending=10, recent=0, received_last_hour=0)
    # the ratio needs at least 1/ratio records to mean anything
    check_dlq_threshold(DlqThreshold(100, 0.001), pending=5, recent=5, received_last_hour=999)
    with pytest.raises(DlqThresholdExceeded):
        check_dlq_threshold(DlqThreshold(100, 0.001), pending=5, recent=5, received_last_hour=1000)


def test_received_window_forgets_after_an_hour() -> None:
    now = [0.0]
    window = _ReceivedWindow(clock=lambda: now[0])
    window.add(10)
    now[0] = 1800
    window.add(5)
    assert window.total() == 15
    now[0] = 3700
    assert window.total() == 5


# --------------------------------------------------------------------------- an unreachable target (D44, D45)


def test_an_unreachable_or_read_only_target_retries_without_limit() -> None:
    from dsql_fallback_replicator.apply.errors import is_connection_loss
    from dsql_fallback_replicator.errors import TargetUnavailable

    down = classify(TargetUnavailable("cannot connect"))
    assert (down.cls, down.connection, down.failover) == (ErrorClass.TRANSIENT, True, False)
    read_only = classify(TargetUnavailable("read-only", failover=True))
    assert (read_only.cls, read_only.connection, read_only.failover) == (ErrorClass.TRANSIENT, True, True)
    assert is_connection_loss(TargetUnavailable("x")) and is_connection_loss(pg_error("25P03"))
    assert is_connection_loss(mysql.connector.errors.OperationalError(msg="gone", errno=4031))
    assert not is_connection_loss(pg_error("40P01")) and not is_connection_loss(ReplicatorError("config"))
    assert not is_connection_loss(KeyboardInterrupt())


@pytest.mark.parametrize("exc, kind", [
    (psycopg.OperationalError('connection to server at "h", port 5432 failed: Connection refused'), "unavailable"),
    (psycopg.OperationalError('connection to server at "h" failed: timeout expired'), "unavailable"),
    (psycopg.OperationalError('failed: could not translate host name "h" to address'), "unavailable"),
    (psycopg.OperationalError("failed: FATAL:  the database system is starting up"), "unavailable"),
    (psycopg.OperationalError("failed: FATAL:  sorry, too many clients already"), "unavailable"),
    (psycopg.OperationalError('failed: FATAL:  password authentication failed for user "u"'), "auth"),
    (psycopg.OperationalError('failed: FATAL:  PAM authentication failed for user "u"'), "auth"),
    (psycopg.OperationalError('failed: FATAL:  database "x" does not exist'), "other"),
    (psycopg.OperationalError('failed: FATAL:  no pg_hba.conf entry for host "1.2.3.4"'), "other"),
    (mysql.connector.errors.InterfaceError(msg="Can't connect", errno=2003), "unavailable"),
    (mysql.connector.errors.OperationalError(msg="Lost connection", errno=2013), "unavailable"),
    (mysql.connector.errors.DatabaseError(msg="Too many connections", errno=1040), "unavailable"),
    (mysql.connector.errors.ProgrammingError(msg="Access denied", errno=1045), "auth"),
    (mysql.connector.errors.ProgrammingError(msg="Unknown database", errno=1049), "other"),
    (mysql.connector.errors.InterfaceError(msg="SSL connection error", errno=2026), "other"),
    (ConnectionRefusedError(), "unavailable"),
])
def test_connection_failures_are_told_apart(exc: BaseException, kind: str) -> None:
    from dsql_fallback_replicator.target.connect import failure_kind

    assert failure_kind(exc) == kind


def test_only_target_outages_are_not_counted_as_crashes() -> None:
    from dsql_fallback_replicator.cli.run_cmd import _counts_as_crash
    from dsql_fallback_replicator.errors import TargetUnavailable
    from dsql_fallback_replicator.source.kinesis import KinesisUnavailable

    assert not _counts_as_crash(TargetUnavailable("down"))
    assert not _counts_as_crash(psycopg.OperationalError("server closed the connection"))
    assert not _counts_as_crash(KinesisThrottled("x")) and not _counts_as_crash(KinesisUnavailable("x"))
    lost = LeaseLostError("lease heartbeats failed")
    assert _counts_as_crash(lost)
    lost.counts_as_crash = False
    assert not _counts_as_crash(lost)
    assert _counts_as_crash(ReplicatorError("bad mapping")) and _counts_as_crash(RuntimeError("bug"))


# --------------------------------------------------------------------------- the commands field and the kind (§2.1.2)

def test_an_error_carries_its_commands_and_a_kind() -> None:
    from dsql_fallback_replicator.errors import ConfigError, TargetUnavailable
    from dsql_fallback_replicator.meta.lease import FrozenError
    from dsql_fallback_replicator.runnable import dfr
    from dsql_fallback_replicator.sentinel import SentinelError, SentinelUnreadable

    err = ReplicatorError("x", action="start it", commands=[dfr("start")])
    assert err.commands == (dfr("start"),) and err.action == "start it" and err.kind == "runtime"
    assert ReplicatorError("x").commands == ()
    assert ConfigError("x").kind == "config"
    assert TargetUnavailable("x", commands=(dfr("status"),)).commands == (dfr("status"),)
    assert TargetUnavailable("x").kind == "unavailable" and TargetUnavailable("x", failover=True).failover
    assert SentinelError("x").kind == "refused" and SentinelUnreadable("x").kind == "refused"
    assert FrozenError("x").kind == "refused"
    assert DlqThresholdExceeded.__mro__[1] is ReplicatorError and LeaseLostError("x").kind == "runtime"
    assert ReplicatorError("x", kind="internal").kind == "internal"
    assert ConfigError("x", kind="refused").kind == "refused"
    with pytest.raises(ValueError):
        ReplicatorError("x", kind="other")


def test_a_subclass_that_skips_the_base_init_still_has_the_fields() -> None:
    class Odd(ReplicatorError):
        def __init__(self) -> None:  # noqa: D107
            Exception.__init__(self, "odd")

    odd = Odd()
    assert odd.commands == () and odd.kind == "runtime"


def test_an_error_with_commands_survives_pickling() -> None:
    import pickle

    from dsql_fallback_replicator.errors import TargetUnavailable
    from dsql_fallback_replicator.runnable import dfr

    err = pickle.loads(pickle.dumps(ReplicatorError("x", commands=(dfr("status"),), kind="internal")))
    assert (err.what, err.commands, err.kind) == ("x", (dfr("status"),), "internal")
    down = pickle.loads(pickle.dumps(TargetUnavailable("down", commands=(dfr("status"),))))
    assert down.kind == "unavailable"
