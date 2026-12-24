# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A connection opened while a read-only command runs is read-only at the server (design S2, §3.3):
it reports a read-only session and the server refuses INSERT and CREATE TABLE; its commit rolls back
and is recorded. The privilege probes still report a revoked privilege on such a session (R5), the
replicator's account's session settings apply with no commit and outlast a rollback (O2 B12), and
the DSQL reads end with a rollback on a read-only session (O2 A11, B7)."""

from __future__ import annotations

import faulthandler
import os
import random
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from dsql_fallback_replicator import readonly
from dsql_fallback_replicator.source import dsql_rows
from dsql_fallback_replicator.target import server
from dsql_fallback_replicator.target.catalog import ColumnInfo, TableInfo
from dsql_fallback_replicator.target.db import TargetDb
from dsql_fallback_replicator.target.pool import apply_session, check_session, settings_for

from .conftest import PASSWORD_ENV, DbTarget, make_services, open_db

pytestmark = pytest.mark.integration

SCHEMA = "_dfr_meta"            # the MySQL fixture drops it before and after each test
TABLE = "ro_probe"
_USERS: list[str] = []          # the accounts the running test created, dropped after it
LOCK_WAIT_SECONDS = 30          # the fixture's own statements never wait longer for a lock


def _watchdog(request: pytest.FixtureRequest, seconds: float) -> Iterator[None]:
    """A test that hangs ends the whole run after ``seconds`` with every thread's traceback. The
    traceback goes to a copy of the real stderr: pytest's capture would swallow it, and the run
    would end with exit 1 and no word."""
    capture = request.config.pluginmanager.getplugin("capturemanager")
    if capture is None:
        fd = os.dup(2)
    else:
        with capture.global_and_fixture_disabled():
            fd = os.dup(2)
    faulthandler.dump_traceback_later(seconds, exit=True, file=fd)
    try:
        yield
    finally:
        faulthandler.cancel_dump_traceback_later()
        os.close(fd)


@pytest.fixture(autouse=True)
def _bounded(request: pytest.FixtureRequest) -> Iterator[None]:
    """A test that hangs (a lock held by a connection left open) ends the run with every thread's
    traceback instead of stopping it without a word; the MySQL connections' read timeout and the
    fixture's lock timeouts bound the usual waits sooner."""
    yield from _watchdog(request, 300)


@pytest.fixture
def probe(target: DbTarget) -> Iterator[DbTarget]:
    """The target with ``_dfr_meta.ro_probe (id, note)``, made with an ordinary connection; the users
    a test creates are dropped after it."""
    _sql(target, f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}",
         f"CREATE TABLE {SCHEMA}.{TABLE} (id INT PRIMARY KEY, note VARCHAR(20))",
         f"INSERT INTO {SCHEMA}.{TABLE} VALUES (1, 'kept')")
    _USERS[:] = []
    try:
        yield target
    finally:
        readonly.leave()
        readonly.refusals.clear()
        if target.engine == "aurora-mysql":
            _sql(target, *[f"DROP USER IF EXISTS '{u}'@'%'" for u in _USERS])
        else:
            _sql(target, f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
            _sql(target, *[f"DROP ROLE IF EXISTS {u}" for u in _USERS])


def _sql(target: DbTarget, *statements: str) -> None:
    db = open_db(target)
    try:
        db.execute(f"SET SESSION lock_wait_timeout = {LOCK_WAIT_SECONDS}" if target.engine == "aurora-mysql"
                   else f"SET lock_timeout = '{LOCK_WAIT_SECONDS}s'")
        for statement in statements:
            db.execute(statement)
        db.commit()
    finally:
        db.close()


def _rows(target: DbTarget, statement: str) -> list[tuple[Any, ...]]:
    db = open_db(target)
    try:
        rows = db.fetchall(statement)
        db.rollback()
        return rows
    finally:
        db.close()


def _read_only(target: DbTarget, user: str | None = None) -> TargetDb:
    """A connection opened while a read-only command runs: the mode is on until the test ends."""
    sections: dict[str, Any] = {}
    if user is not None:
        sections = {"target": {"credentials": {"username": user, "password_env": PASSWORD_ENV}}}
    readonly.leave()
    services = make_services(target)        # its temporary state directory before the mode
    readonly.enter("status")
    return services.open_target(target.config(**sections))


def _refused_at_the_server(exc: BaseException) -> bool:
    return getattr(exc, "sqlstate", None) == "25006" or getattr(exc, "errno", None) == 1792


def _limited_user(target: DbTarget) -> str:
    """An account that may only SELECT the probe table."""
    user = f"dfr_ro_{random.Random().randrange(16**8):08x}"
    _USERS.append(user)
    if target.engine == "aurora-mysql":
        _sql(target, f"CREATE USER '{user}'@'%' IDENTIFIED BY '{target.password}'",
             f"GRANT SELECT ON `{SCHEMA}`.`{TABLE}` TO '{user}'@'%'")
    else:
        _sql(target, f"CREATE ROLE {user} LOGIN PASSWORD '{target.password}'",
             f"GRANT USAGE ON SCHEMA {SCHEMA} TO {user}", f"GRANT SELECT ON {SCHEMA}.{TABLE} TO {user}")
    return user


def test_a_connection_opened_in_the_mode_reports_a_read_only_session(probe: DbTarget) -> None:
    db = _read_only(probe)
    try:
        assert db.read_only is True
        if db.dialect.is_mysql:
            assert int(db.fetchone("SELECT @@transaction_read_only")[0]) == 1  # type: ignore[index]
        else:
            assert db.fetchone("SHOW transaction_read_only") == ("on",)
            assert db.fetchone("SHOW default_transaction_read_only") == ("on",)
        db.rollback()
    finally:
        db.close()
    readonly.leave()
    db = open_db(probe)                      # the mode off: as before
    try:
        assert db.read_only is False
        row = db.fetchone("SELECT @@transaction_read_only" if db.dialect.is_mysql else "SHOW transaction_read_only")
        assert row is not None and str(row[0]) in ("0", "off")
        db.rollback()
    finally:
        db.close()


def test_the_server_refuses_writes_and_ddl_on_it(probe: DbTarget) -> None:
    db = _read_only(probe)
    statements = (f"INSERT INTO {SCHEMA}.{TABLE} VALUES (2, 'written')",
                  f"UPDATE {SCHEMA}.{TABLE} SET note = 'changed'",
                  f"CREATE TABLE {SCHEMA}.ro_created (id INT)",
                  f"ALTER TABLE {SCHEMA}.{TABLE} ADD COLUMN extra INT")
    try:
        for statement in statements:
            with pytest.raises(Exception) as caught:
                db.execute(statement)
            assert _refused_at_the_server(caught.value), (statement, caught.value)
            db.commit()                      # rolls back and records: never a commit after a write
    finally:
        db.close()
    assert [r.what for r in readonly.refusals] == [f"a commit on {db.description}"] * len(statements)
    readonly.leave()
    assert _rows(probe, f"SELECT id, note FROM {SCHEMA}.{TABLE} ORDER BY id") == [(1, "kept")]
    tables = _rows(probe, "SELECT table_name FROM information_schema.tables "
                          f"WHERE table_schema = '{SCHEMA}' ORDER BY table_name")
    assert [str(r[0]) for r in tables] == [TABLE]
    columns = _rows(probe, "SELECT column_name FROM information_schema.columns "
                           f"WHERE table_schema = '{SCHEMA}' AND table_name = '{TABLE}'")
    assert sorted(str(r[0]).lower() for r in columns) == ["id", "note"]


def test_the_privilege_probe_still_reports_a_revoked_privilege(probe: DbTarget) -> None:
    """R5: the probes are EXPLAINs of DML. On a read-only session a granted privilege must not read
    as missing, and a revoked one must still be reported."""
    tables = [(SCHEMA, TABLE, "id")]
    user = _limited_user(probe)
    expected = [server.MissingPrivilege(SCHEMA, TABLE, ("INSERT", "UPDATE", "DELETE"))]
    db = _read_only(probe, user)
    try:
        assert db.read_only is True
        assert server.missing_privileges(db, tables) == expected
    finally:
        db.close()
    db = _read_only(probe)                   # the test's own account has every privilege
    try:
        assert server.missing_privileges(db, tables) == []
    finally:
        db.close()
    assert readonly.refusals == []
    readonly.leave()
    db = open_db(probe)
    try:
        assert server.missing_privileges(db, tables) == []
    finally:
        db.close()


def test_the_run_accounts_session_settings_hold_on_a_read_only_session(probe: DbTarget) -> None:
    """O2 B12: on a read-only connection apply_session commits nothing (PostgreSQL: the SETs run
    outside a transaction), records nothing, and the settings outlast the rollbacks after it."""
    settings = settings_for(probe.engine, "fail")
    db = _read_only(probe)
    try:
        apply_session(db, settings)
        assert check_session(db, settings) == []
        db.rollback()
        assert check_session(db, settings) == []        # not undone by a rollback
        db.rollback()
        if db.dialect.is_mysql:
            assert int(db.fetchone("SELECT @@transaction_read_only")[0]) == 1  # type: ignore[index]
        else:
            assert db.fetchone("SHOW transaction_read_only") == ("on",)
        db.rollback()
    finally:
        db.close()
    assert readonly.refusals == []


def test_an_account_with_few_privileges_on_a_read_only_session(probe: DbTarget) -> None:
    """O2 B12 with an account that may only SELECT: PostgreSQL refuses it SET
    session_replication_role, so apply_session raises SessionSetupError and the connection is back
    in read-only transactions after it; MySQL's session settings need no privilege, so they apply.
    Nothing is recorded either way."""
    from dsql_fallback_replicator.target.pool import SessionSetupError

    settings = settings_for(probe.engine, "fail")
    db = _read_only(probe, _limited_user(probe))
    try:
        if db.dialect.is_mysql:
            apply_session(db, settings)
            assert check_session(db, settings) == []
            assert int(db.fetchone("SELECT @@transaction_read_only")[0]) == 1  # type: ignore[index]
        else:
            with pytest.raises(SessionSetupError):
                apply_session(db, settings)
            assert db.raw.autocommit is False
            assert db.fetchone("SHOW transaction_read_only") == ("on",)
        db.rollback()
    finally:
        db.close()
    assert readonly.refusals == []


def test_the_dsql_reads_end_with_a_rollback_on_a_read_only_session(dsql_standin: Callable[[], TargetDb]) -> None:
    """O2 A11, B7: dfr check's row counts and verify --pk's reads on a read-only DSQL connection
    (as source.dsql_conn opens it: every transaction BEGIN READ ONLY) send no commit and record
    nothing. The stand-in is PostgreSQL, which takes BEGIN READ ONLY as DSQL does."""
    setup = dsql_standin()
    try:
        setup.execute("CREATE SCHEMA app")
        setup.execute("CREATE TABLE app.t (id bigint PRIMARY KEY, note text)")
        setup.execute("INSERT INTO app.t VALUES (1, 'a'), (2, 'b')")
        setup.commit()
    finally:
        setup.close()
    table = TableInfo("app", "t", (ColumnInfo("id", 1, "int8", "bigint", False),
                                   ColumnInfo("note", 2, "text", "text", True)), ("id",))
    readonly.enter("check")
    try:
        opened = dsql_standin()
        opened.raw.read_only = True          # what dsql_conn._connect sets in the mode
        db = TargetDb(opened.raw, opened.dialect, "dsql stand-in", read_only=True)
        try:
            assert db.fetchone("SHOW transaction_read_only") == ("on",)
            db.rollback()
            assert dsql_rows.count_rows(db, table) == 2
            assert dsql_rows.now_ns(db) > 0
            rows = dsql_rows.read_rows_by_key(db, table, ["id"], [(2,)])
            assert [row["note"] for row in rows] == ["b"]
            assert dsql_rows.typed_values(db, table, ["1"]) == {"id": 1}
            assert dsql_rows.read_chunk(db, table, None, 10).cursor == ["2"]
            with pytest.raises(Exception) as caught:
                db.execute("INSERT INTO app.t VALUES (3, 'c')")
            assert _refused_at_the_server(caught.value)
            db.rollback()
        finally:
            db.close()
        assert readonly.refusals == []
    finally:
        readonly.leave()
        readonly.refusals.clear()


def test_the_dsql_shell_s_own_begin_and_rollback_print_no_tag(pg_target: DbTarget) -> None:
    """Re-test P-28: the read-only dsql shell's BEGIN READ ONLY and ROLLBACK printed their tags
    around the result, and ROLLBACK read as dfr's rollback. The real psql, on PostgreSQL (which
    takes BEGIN READ ONLY as DSQL does), with the shell's words: neither tag prints, and the tag of
    a statement of the user's own still does (QUIET is on only around dfr's two). A COMMIT that
    gets past the guard still shows: its tag, and the server's warning at the ROLLBACK after it."""
    import shutil
    import subprocess

    from dsql_fallback_replicator.cli import shell_cmd

    from .conftest import _LOOPBACK

    psql = shutil.which("psql")
    if psql is None:
        pytest.skip("psql is not installed")
    sslmode = "disable" if pg_target.host in _LOOPBACK else "require"
    conninfo = (f"host={pg_target.host} port={pg_target.port} dbname={pg_target.database} "
                f"user={pg_target.user} sslmode={sslmode} connect_timeout=10")
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PGPASSWORD": pg_target.password}   # never in argv

    def run(*sql: str) -> subprocess.CompletedProcess[str]:
        words = [word for statement in sql for word in ("-c", statement)]
        return subprocess.run([psql, "-X", conninfo, *shell_cmd.DSQL_BEGIN, *words, *shell_cmd.DSQL_END],
                              env=env, capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL,
                              check=False)

    done = run("SELECT 1 AS one", "SET search_path = public")
    assert done.returncode == 0, done.stderr
    lines = done.stdout.splitlines()
    assert any(line.strip() == "one" for line in lines) and "(1 row)" in lines, done.stdout
    assert "SET" in lines, done.stdout
    assert "BEGIN" not in lines and "ROLLBACK" not in lines, done.stdout
    assert done.stderr == "", done.stderr
    committed = run("SELECT 1 AS one", "COMMIT")
    assert committed.returncode == 0, committed.stderr
    assert "COMMIT" in committed.stdout.splitlines() and "ROLLBACK" not in committed.stdout.splitlines()
    assert "there is no transaction in progress" in committed.stderr, committed.stderr
