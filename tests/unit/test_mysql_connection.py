# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""MySQL connection hygiene (design D84): a reply the client did not read closes the connection;
no ROLLBACK is sent after a successful COMMIT; CLIENT_FOUND_ROWS stays off."""

from __future__ import annotations

from typing import Any

import pytest
from mysql.connector import errors as mysql_errors
from mysql.connector.constants import ClientFlag
from mysql.connector.conversion import MySQLConverter

from dsql_fallback_replicator.apply.errors import ErrorClass, classify
from dsql_fallback_replicator.target.db import TargetDb
from dsql_fallback_replicator.target.dialect import MYSQL
from dsql_fallback_replicator.target.pool import TargetPool, settings_for


class _Raw:
    """Records what goes on the wire; ``fail`` raises from the next cmd_query."""

    python_charset = "utf8"
    sql_mode = ""

    def __init__(self) -> None:
        self.converter = MySQLConverter("utf8mb4", True)
        self.sent: list[str] = []
        self.closed = False
        self.fail: Any = None

    def cmd_query(self, statement: bytes) -> dict[str, Any]:
        if self.closed:
            raise mysql_errors.OperationalError("MySQL Connection not available")
        self.sent.append(statement.decode())
        if self.fail is not None:
            exc, self.fail = self.fail, None
            raise exc
        return {"affected_rows": 1}

    def commit(self) -> None:
        self.sent.append("COMMIT")

    def rollback(self) -> None:
        if self.closed:
            raise mysql_errors.OperationalError("MySQL Connection not available")
        self.sent.append("ROLLBACK")

    def close(self) -> None:
        self.closed = True


def _db() -> tuple[TargetDb, _Raw]:
    raw = _Raw()
    return TargetDb(raw, MYSQL, "test"), raw


def test_a_read_timeout_closes_the_connection_and_keeps_its_classification() -> None:
    """The late reply of a timed-out statement would be read by the next command (one reply behind)."""
    db, raw = _db()
    raw.fail = mysql_errors.ReadTimeoutError(errno=3024, msg="Query execution was interrupted")
    with pytest.raises(mysql_errors.ReadTimeoutError) as caught:
        db.execute("UPDATE t SET a = %s", (1,))
    assert raw.closed
    classified = classify(caught.value)
    assert classified.cls is ErrorClass.TRANSIENT and not classified.connection     # still counted, then promoted


def test_a_server_error_keeps_the_connection() -> None:
    db, raw = _db()
    raw.fail = mysql_errors.ProgrammingError(errno=1064, msg="syntax", sqlstate="42000")
    with pytest.raises(mysql_errors.ProgrammingError):
        db.execute("UPDATE t SET a = 1")
    raw.fail = mysql_errors.InternalError(errno=1213, msg="Deadlock found", sqlstate="40001")
    with pytest.raises(mysql_errors.InternalError):
        db.execute("UPDATE t SET a = 1")
    assert not raw.closed


def test_a_parameter_error_before_sending_keeps_the_connection() -> None:
    db, raw = _db()
    with pytest.raises(mysql_errors.ProgrammingError):
        db.execute("UPDATE t SET a = %s", (object(),))
    assert not raw.closed and raw.sent == []


def test_no_rollback_after_a_successful_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator.target import pool as pool_module

    monkeypatch.setattr(pool_module, "apply_session", lambda db, settings: None)
    db, raw = _db()
    pool = TargetPool(lambda: db, settings_for("aurora-mysql", "fail"), size=1)
    with pool.connection() as conn:
        conn.execute("UPDATE t SET a = 1")
        conn.commit()
    assert raw.sent == ["UPDATE t SET a = 1", "COMMIT"]           # nothing open: no ROLLBACK round trip
    with pool.connection() as conn:
        conn.execute("UPDATE t SET a = 2")
        conn.commit()
        conn.execute("SELECT 1")                                    # work after the commit: rolled back
    assert raw.sent[-2:] == ["SELECT 1", "ROLLBACK"]
    with pytest.raises(RuntimeError), pool.connection() as conn:
        conn.execute("UPDATE t SET a = 3")
        raise RuntimeError("the unit of work failed")
    assert raw.sent[-2:] == ["UPDATE t SET a = 3", "ROLLBACK"]


def test_the_mysql_connection_keeps_found_rows_off(monkeypatch: pytest.MonkeyPatch) -> None:
    """Affected-row counts must mean rows changed: winner detection, the canary and
    checkpoint.check_advanced depend on it (design §1.3)."""
    import mysql.connector

    from dsql_fallback_replicator.config.model import TargetConfig
    from dsql_fallback_replicator.target import connect

    seen: dict[str, Any] = {}
    monkeypatch.setattr(mysql.connector, "connect", lambda **kwargs: seen.update(kwargs) or object())
    target = TargetConfig.model_validate({"engine": "aurora-mysql", "host": "db.example.com", "database": "app",
                                          "credentials": {"username": "u", "password_env": "PW"}})
    creds = type("C", (), {"username": "u", "password": "p", "iam": False})()
    connect._connect_mysql(target, 3306, creds, 10.0)          # type: ignore[arg-type]
    assert -ClientFlag.FOUND_ROWS in seen["client_flags"]


def _open_in_mode(monkeypatch: pytest.MonkeyPatch, mode: Any) -> tuple[TargetDb, _Raw]:
    from dsql_fallback_replicator import readonly
    from dsql_fallback_replicator.config.model import TargetConfig
    from dsql_fallback_replicator.target import connect

    raw = _Raw()
    monkeypatch.setattr(connect, "_connect_mysql", lambda *args: raw)
    monkeypatch.setattr(connect, "_require_tls", lambda db, target: None)
    target = TargetConfig.model_validate({"engine": "aurora-mysql", "host": "db.example.com", "database": "app",
                                          "credentials": {"username": "u", "password_env": "PW"}})
    resolver = type("R", (), {"resolve": lambda self, credentials, **kwargs: type(
        "C", (), {"username": "u", "password": "p", "iam": False})()})()
    if mode:
        readonly.enter(mode)
    try:
        db = connect.open_target(target, target.credentials, resolver=resolver,  # type: ignore[arg-type]
                                 region="us-east-1")
    finally:
        readonly.leave()
    return db, raw


def test_a_read_only_command_opens_a_read_only_mysql_session(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first statement (design S2, §3.3): every later transaction, DDL included, is refused at the
    server with ER 1792."""
    db, raw = _open_in_mode(monkeypatch, "status")
    assert db.read_only is True
    assert raw.sent[0] == "SET SESSION TRANSACTION READ ONLY"
    db, raw = _open_in_mode(monkeypatch, None)
    assert db.read_only is False and "SET SESSION TRANSACTION READ ONLY" not in raw.sent


def test_a_read_only_mysql_commit_rolls_back_and_records() -> None:
    from dsql_fallback_replicator import readonly

    raw = _Raw()
    db = TargetDb(raw, MYSQL, "test", read_only=True)
    readonly.enter("check")
    try:
        db.execute("DELETE FROM t WHERE 1 = 0")
        db.commit()
        assert raw.sent[-2:] == ["DELETE FROM t WHERE 1 = 0", "ROLLBACK"] and "COMMIT" not in raw.sent
        db.fetchall("SELECT 1")
        db.commit()                         # after a read too: the read paths end with rollback()
        assert raw.sent[-1] == "ROLLBACK" and "COMMIT" not in raw.sent
        assert [r.what for r in readonly.refusals] == ["a commit on test", "a commit on test"]
    finally:
        readonly.leave()
        readonly.refusals.clear()


def test_the_run_accounts_settings_on_a_read_only_mysql_session_commit_nothing() -> None:
    """O2 B12: apply_session on a read-only connection sends its SETs and a ROLLBACK (MySQL's
    session variables outlast it), never a COMMIT, and records nothing."""
    from dsql_fallback_replicator import readonly
    from dsql_fallback_replicator.target.pool import apply_session
    from dsql_fallback_replicator.target.pool import session_check_sql as settings_check

    settings = settings_for("aurora-mysql", "fail")

    class _Session(_Raw):
        def cmd_query(self, statement: bytes) -> dict[str, Any]:
            result = super().cmd_query(statement)
            return {"columns": [()] * 6} if statement.startswith(b"SELECT @@session") else result

        def get_rows(self) -> tuple[list[tuple[Any, ...]], None]:
            return [(0, "+00:00", settings.sql_mode, "READ-COMMITTED", 0, "utf8mb4")], None

    raw = _Session()
    db = TargetDb(raw, MYSQL, "test", read_only=True)
    readonly.enter("check")
    try:
        db.set_session(settings.statements())
        assert raw.sent == ["ROLLBACK", *settings.statements(), "ROLLBACK"]
        raw.sent.clear()
        apply_session(db, settings)
        assert raw.sent == ["ROLLBACK", *settings.statements(), "ROLLBACK", settings_check(settings), "ROLLBACK"]
        assert readonly.refusals == []
    finally:
        readonly.leave()
        readonly.refusals.clear()
