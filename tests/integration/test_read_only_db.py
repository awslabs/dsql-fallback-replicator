# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read-only commands on real targets (design S2, §3.7, R5): MySQL and PostgreSQL through
dev/with-test-db, in four states the fixtures make (not prepared, prepared, started, frozen).

- The read-only commands run in process, with the read-only mode on and the real target
  connections: every connection opened reports a read-only session (``SHOW transaction_read_only``
  is on, ``SELECT @@transaction_read_only`` is 1); no statement the tool sends is a write and no
  connection commits; the guard refuses nothing; and the target's ``_dfr_meta`` is as it was.
- Negatives through such a connection, each refused by the server (SQLSTATE 25006, ER 1792):
  INSERT, CREATE TABLE _dfr_meta.x, ALTER TABLE, and DROP TRIGGER on MySQL.
- Pinned as the server's own behaviour, which only the unit test's path proof covers: GET_LOCK and
  pg_advisory_lock succeed on a read-only session, and so does MySQL DML on a temporary table.
- DSQL: the production connector (``source.dsql_conn``) opened on the suite's DSQL stand-in starts
  each transaction READ ONLY: the stand-in reports a read-only transaction and refuses a write.
"""

from __future__ import annotations

import faulthandler
import io
import os
import threading
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from dsql_fallback_replicator import readonly, services as services_module
from dsql_fallback_replicator.cli import next_cmd
from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.cli.run_cmd import run_replicator
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.meta import lease
from dsql_fallback_replicator.target import connect
from dsql_fallback_replicator.target.db import TargetDb

from .conftest import (PASSWORD_ENV, DbTarget, FakeDsql, make_services, new_standin, open_db,
                       with_cutover)

pytestmark = pytest.mark.integration

STATES = ("not_prepared", "prepared", "started", "frozen")
# The first words of a statement the tool may send in a read-only command (as the unit test's).
READ_STARTS = ("SELECT", "WITH", "SHOW", "EXPLAIN", "SET", "BEGIN READ ONLY", "START TRANSACTION READ ONLY",
               "ROLLBACK", "VALUES", "TABLE")


def _watchdog(request: pytest.FixtureRequest, seconds: float) -> Iterator[None]:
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
    readonly.leave()
    try:
        yield from _watchdog(request, 600)
    finally:
        readonly.leave()
        readonly.refusals.clear()


# --------------------------------------------------------------------------- the states


def _init(target: DbTarget) -> None:
    out = io.StringIO()
    services = make_services(target, dsql=FakeDsql(standin=new_standin()))
    code = run_init(with_cutover(target.config()), services, config_label="t.yaml", out=out,
                    options=InitOptions(forward_cdc_stopped=True))
    assert code == ExitCode.OK, out.getvalue()


def _run_briefly(target: DbTarget, seconds: float = 2.0) -> None:
    stop = threading.Event()
    timer = threading.Timer(seconds, stop.set)
    timer.start()
    try:
        run_replicator(target.config(), make_services(target), stop=stop, log=configure_logging("INFO", io.StringIO()),
                       heartbeat_interval=0.1)
    finally:
        timer.cancel()


def _freeze(target: DbTarget) -> None:
    db = open_db(target)
    try:
        lease.freeze(db, "ops", "incident 42")
        db.commit()
    finally:
        db.close()


def _make(state: str, target: DbTarget) -> None:
    if state == "not_prepared":
        return
    _init(target)
    if state in ("started", "frozen"):
        _run_briefly(target)
    if state == "frozen":
        _freeze(target)


def _meta(target: DbTarget) -> dict[str, list[tuple[Any, ...]]]:
    """Every row of every _dfr_meta table (the lease's heartbeat aside), for before and after."""
    db = open_db(target)
    try:
        if db.dialect.is_mysql:
            names = [str(r[0]) for r in db.fetchall("SELECT table_name FROM information_schema.tables "
                                                    "WHERE table_schema = '_dfr_meta' ORDER BY 1")]
        else:
            names = [str(r[0]) for r in db.fetchall("SELECT table_name FROM information_schema.tables "
                                                    "WHERE table_schema = '_dfr_meta' ORDER BY 1")]
        found: dict[str, list[tuple[Any, ...]]] = {}
        for name in names:
            rows = db.fetchall(f"SELECT * FROM {db.dialect.meta(name)}")
            found[name] = sorted((tuple(str(v) for v in row) for row in rows))
        db.rollback()
        return found
    finally:
        db.close()


# --------------------------------------------------------------------------- the recorder


class Seen:
    """What the tool sent through ``TargetDb`` while the mode was on, and the sessions it opened."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, str]] = []
        self.commits: list[str] = []
        self.sessions: list[tuple[str, bool]] = []      # (connection, the server says read-only)
        self.lock = threading.Lock()


@pytest.fixture
def seen(monkeypatch: pytest.MonkeyPatch) -> Seen:
    record = Seen()
    run, commit, opener = TargetDb._run, TargetDb.commit, connect.open_target

    def _run(self: TargetDb, sql: str, params: Any, fetch: bool) -> Any:
        if readonly.active() is not None:
            with record.lock:
                record.statements.append((self.description, sql))
        return run(self, sql, params, fetch)

    def _commit(self: TargetDb) -> None:
        if readonly.active() is not None:
            with record.lock:
                record.commits.append(self.description)
        return commit(self)

    def _open(*args: Any, **kwargs: Any) -> TargetDb:
        db = opener(*args, **kwargs)
        if readonly.active() is not None:
            # A read of the session itself, as the server sees it, sent before the command's own.
            sql = "SELECT @@transaction_read_only" if db.dialect.is_mysql else "SHOW transaction_read_only"
            value = run(db, sql, (), True)[1][0][0]
            run(db, "ROLLBACK", (), False) if db.dialect.is_mysql else db.raw.rollback()
            with record.lock:
                record.sessions.append((db.description, str(value) in ("1", "on")))
        return db

    monkeypatch.setattr(TargetDb, "_run", _run)
    monkeypatch.setattr(TargetDb, "commit", _commit)
    monkeypatch.setattr(connect, "open_target", _open)
    monkeypatch.setattr(services_module, "open_target", _open)
    return record


def _is_read(sql: str) -> bool:
    words = " ".join(sql.strip().lstrip("(").split()[:3]).upper()
    if words.startswith("EXPLAIN"):
        return "ANALYZE" not in words
    return any(words.startswith(start) for start in READ_STARTS) and not (
        words.startswith(("BEGIN", "START")) and "READ ONLY" not in words)


# --------------------------------------------------------------------------- the commands


def _commands(target: DbTarget) -> dict[str, Callable[[Any, Any], int]]:
    from dsql_fallback_replicator.cli import admin_checkpoint, admin_dlq, admin_mapping, check_cmd, ledger_cmd
    from dsql_fallback_replicator.cli import shadow_cmd, status_cmd

    out = io.StringIO()
    return {
        "status": lambda cfg, s: status_cmd.run_status(cfg, s, config_label="t.yaml", out=out),
        "status --json": lambda cfg, s: status_cmd.run_status(cfg, s, config_label="t.yaml", out=out, as_json=True),
        "status --tables": lambda cfg, s: admin_mapping.run_show(cfg, s, out=out, every=True),
        "check": lambda cfg, s: check_cmd.run_full_check(cfg, s, config_label="t.yaml", out=out,
                                                         options=InitOptions()),
        "run --check": lambda cfg, s: check_cmd.run_check(cfg, s, config_label="t.yaml", out=out),
        "run --dry-run": lambda cfg, s: shadow_cmd.run_shadow(cfg, s, seconds=0.5, records=100, out=out,
                                                              config_label="t.yaml"),
        "admin dlq": lambda cfg, s: admin_dlq.run_list(cfg, s, status="pending", table=None, limit=20, out=out),
        "admin transactions": lambda cfg, s: ledger_cmd.run_ledger_show(cfg, s, statuses=["incomplete"], limit=20,
                                                                         as_json=False, out=out),
        "admin checkpoint": lambda cfg, s: admin_checkpoint.run_show(cfg, s, out=out),
        "admin mapping export": lambda cfg, s: admin_mapping.run_export(cfg, s, config_label="t.yaml", out=out),
        "dfr (the target read)": lambda cfg, s: (next_cmd.read_target(cfg), 0)[1],
    }


COMMANDS = ("status", "status --json", "status --tables", "check", "run --check", "run --dry-run", "admin dlq",
            "admin transactions", "admin checkpoint", "admin mapping export", "dfr (the target read)")


@pytest.mark.parametrize("state", STATES)
def test_the_read_only_commands_write_nothing_on_a_real_target(state: str, target: DbTarget, seen: Seen,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    _make(state, target)
    monkeypatch.setenv(PASSWORD_ENV, target.password)          # dfr alone's own connection reads it
    before = _meta(target)
    cfg = with_cutover(target.config())
    commands = _commands(target)
    raised: dict[str, str] = {}
    for name in COMMANDS:
        services = make_services(target, dsql=FakeDsql(standin=new_standin()))   # its files before the mode
        readonly.enter(name)
        try:
            commands[name](cfg, services)
        except ReplicatorError as exc:      # a command that refuses (not prepared) writes nothing either
            assert not isinstance(exc, readonly.WriteRefused), (name, exc)
            raised[name] = type(exc).__name__
        finally:
            refused = [r.what for r in readonly.refusals]
            readonly.leave()
        assert refused == [], (state, name, refused)
    # Only a target without _dfr_meta makes a command refuse: in the other states each one ran to its
    # end, so the reads above are the whole command's.
    assert raised == {} or state == "not_prepared", (state, raised)
    writes = [(where, sql) for where, sql in seen.statements if not _is_read(sql)]
    assert writes == [], writes
    assert seen.commits == []
    assert seen.sessions and all(read_only for _, read_only in seen.sessions), seen.sessions
    after = _meta(target)
    if "lease" in before and state == "started":
        before.pop("lease"), after.pop("lease")               # no run is left; nothing heartbeats it
    assert after == before


# --------------------------------------------------------------------------- the server refuses


def _read_only(target: DbTarget) -> TargetDb:
    services = make_services(target)
    readonly.enter("status")
    return services.open_target(target.config())


def _refused(exc: BaseException) -> bool:
    return getattr(exc, "sqlstate", None) == "25006" or getattr(exc, "errno", None) == 1792


def _admin(target: DbTarget, *statements: str) -> None:
    db = open_db(target)
    try:
        for statement in statements:
            db.execute(statement)
        db.commit()
    finally:
        db.close()


@pytest.fixture
def prepared(target: DbTarget) -> Iterator[DbTarget]:
    _init(target)
    if target.engine == "aurora-mysql":
        _admin(target, "CREATE TABLE IF NOT EXISTS `_dfr_meta`.ro_t (id INT PRIMARY KEY, note VARCHAR(20))",
               "INSERT INTO `_dfr_meta`.ro_t VALUES (1, 'kept')",
               "CREATE TRIGGER `_dfr_meta`.ro_trg BEFORE INSERT ON `_dfr_meta`.ro_t "
               "FOR EACH ROW SET NEW.note = NEW.note")
    else:
        _admin(target, "CREATE TABLE _dfr_meta.ro_t (id INT PRIMARY KEY, note VARCHAR(20))",
               "INSERT INTO _dfr_meta.ro_t VALUES (1, 'kept')")
    yield target


def _statements(target: DbTarget) -> list[str]:
    meta = "`_dfr_meta`" if target.engine == "aurora-mysql" else "_dfr_meta"
    found = [f"INSERT INTO {meta}.ro_t VALUES (2, 'written')",
             f"CREATE TABLE {meta}.x (id INT)",
             f"ALTER TABLE {meta}.ro_t ADD COLUMN extra INT"]
    if target.engine == "aurora-mysql":
        found.append(f"DROP TRIGGER {meta}.ro_trg")
    return found


def test_the_server_refuses_every_write_on_a_read_only_connection(prepared: DbTarget) -> None:
    db = _read_only(prepared)
    try:
        for statement in _statements(prepared):
            with pytest.raises(Exception) as caught:
                db.execute(statement)
            assert _refused(caught.value), (statement, caught.value)
            db.rollback()
    finally:
        db.close()
        readonly.leave()
    rows = open_db(prepared)
    try:
        assert [tuple(r) for r in rows.fetchall(f"SELECT id, note FROM {rows.dialect.meta('ro_t')}")] == [(1, "kept")]
        names = {str(r[0]) for r in rows.fetchall(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = '_dfr_meta'")}
        assert "x" not in names
        if prepared.engine == "aurora-mysql":
            triggers = rows.fetchall("SELECT trigger_name FROM information_schema.triggers "
                                     "WHERE trigger_schema = '_dfr_meta'")
            assert [str(r[0]) for r in triggers] == ["ro_trg"]
        columns = {str(r[0]).lower() for r in rows.fetchall(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = '_dfr_meta' "
            "AND table_name = 'ro_t'")}
        assert columns == {"id", "note"}
        rows.rollback()
    finally:
        rows.close()


def test_what_a_read_only_session_still_allows_is_the_servers_own(prepared: DbTarget) -> None:
    """Pinned: a session lock and MySQL's temporary tables are not refused by a read-only session.
    The tool sends neither in a read-only command (the unit test's path proof)."""
    db = _read_only(prepared)
    try:
        if db.dialect.is_mysql:
            assert int(db.fetchone("SELECT GET_LOCK('dfr_ro_probe', 1)")[0]) == 1  # type: ignore[index]
            assert int(db.fetchone("SELECT RELEASE_LOCK('dfr_ro_probe')")[0]) == 1  # type: ignore[index]
            # DDL on a temporary table is refused like any DDL (ER 1792); DML on one the session made
            # before it turned read-only is not.
            with pytest.raises(Exception) as caught:
                db.execute("CREATE TEMPORARY TABLE `_dfr_meta`.ro_tmp (id INT)")
            assert _refused(caught.value)
            db.rollback()
            db.execute("SET SESSION TRANSACTION READ WRITE")
            db.execute("CREATE TEMPORARY TABLE `_dfr_meta`.ro_tmp (id INT)")
            db.execute("SET SESSION TRANSACTION READ ONLY")
            db.execute("INSERT INTO `_dfr_meta`.ro_tmp VALUES (1)")
            db.execute("UPDATE `_dfr_meta`.ro_tmp SET id = 2")
            found = db.fetchone("SELECT count(*) FROM `_dfr_meta`.ro_tmp WHERE id = 2")
            assert found is not None and int(found[0]) == 1
            assert int(db.fetchone("SELECT @@transaction_read_only")[0]) == 1  # type: ignore[index]
        else:
            db.fetchone("SELECT pg_advisory_lock(424242)")
            assert db.fetchone("SELECT pg_advisory_unlock(424242)") == (True,)
        db.rollback()
    finally:
        db.close()
        readonly.leave()
    assert readonly.refusals == []


# --------------------------------------------------------------------------- DSQL


def test_the_dsql_connector_begins_every_transaction_read_only(monkeypatch: pytest.MonkeyPatch,
                                                               target: DbTarget) -> None:
    """source.dsql_conn's own connection, on the stand-in (PostgreSQL takes BEGIN READ ONLY as DSQL
    does): psycopg's read_only makes each transaction read-only, which the stand-in reports, and it
    refuses a write."""
    import aurora_dsql_psycopg

    from dsql_fallback_replicator.source import dsql_conn

    if target.engine != "aurora-postgresql":
        pytest.skip("the DSQL stand-in is PostgreSQL: once is enough")
    standin = new_standin("CREATE SCHEMA app", "CREATE TABLE app.t (id bigint PRIMARY KEY)",
                          "INSERT INTO app.t VALUES (1)")
    given: list[dict[str, Any]] = []

    def connect_standin(**kwargs: Any) -> Any:
        given.append(kwargs)
        return standin().raw

    monkeypatch.setattr(aurora_dsql_psycopg, "connect", connect_standin)
    cfg = target.config()
    readonly.enter("check")
    try:
        db = dsql_conn.open_dsql(cfg)
        try:
            assert db.read_only is True and db.raw.read_only is True
            assert db.fetchone("SELECT count(*) FROM app.t") == (1,)
            assert db.fetchone("SHOW transaction_read_only") == ("on",)
            db.rollback()
            with pytest.raises(Exception) as caught:
                db.execute("INSERT INTO app.t VALUES (2)")
            assert _refused(caught.value)
            db.rollback()
        finally:
            db.close()
        assert readonly.refusals == []
    finally:
        readonly.leave()
    assert given and given[0]["sslmode"] == "verify-full"
    check = standin()
    try:
        assert check.fetchone("SELECT count(*) FROM app.t") == (1,)
    finally:
        check.close()
