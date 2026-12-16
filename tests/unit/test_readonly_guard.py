# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The read-only mode (design S2, §3.2–§3.4): the audit hook refuses file writes and process starts
outside its allow list, in every thread; the AWS hook refuses every operation but Describe, Get
and List; connections opened in the mode are read-only and their commit rolls back."""

from __future__ import annotations

import faulthandler
import io
import multiprocessing
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import types
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator import activity, readonly
from dsql_fallback_replicator.cli.output import prose_lines
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source import dsql_conn
from dsql_fallback_replicator.target import connect
from dsql_fallback_replicator.target.credentials import ResolvedCredentials
from dsql_fallback_replicator.target.db import TargetDb
from dsql_fallback_replicator.target.dialect import POSTGRESQL


WAIT = 30                       # seconds: every wait of these tests is bounded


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
def _mode_off(request: pytest.FixtureRequest) -> Iterator[None]:
    # A hang the per-call timeouts cannot reach (a process start or a lock the hook got wrong) ends
    # the run with every thread's traceback instead of stopping it without a word.
    readonly.leave()
    try:
        yield from _watchdog(request, 120)
    finally:
        readonly.leave()
        readonly.refusals.clear()


@pytest.fixture
def stubs(tmp_path: Path) -> dict[str, str]:
    """An environment whose PATH holds only stand-in programs that exit 0 and write nothing."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in ("systemctl", "psql", "mysql", "mariadb", "bash", "journalctl", "lsb_release"):
        script = bin_dir / name
        script.write_text("#!/bin/sh\necho 'mariadb  Ver 15.1 Distrib 10.11.6-MariaDB'\nexit 0\n")
        script.chmod(0o755)
    return {"PATH": str(bin_dir)}


def _refused(action: Callable[[], Any]) -> str:
    with pytest.raises(PermissionError) as caught:
        action()
    return str(caught.value)


# --------------------------------------------------------------------------- the mode


def test_enter_turns_bytecode_off_and_leave_restores_it() -> None:
    before = sys.dont_write_bytecode
    readonly.enter("status")
    assert readonly.active() == "status" and sys.dont_write_bytecode is True
    readonly.leave()
    assert readonly.active() is None and sys.dont_write_bytecode is before


def test_enter_is_idempotent_and_starts_a_new_list_of_refusals(tmp_path: Path) -> None:
    readonly.enter("status")
    _refused(lambda: open(tmp_path / "a", "w"))
    assert len(readonly.refusals) == 1
    readonly.enter("status")
    readonly.enter("config")
    assert readonly.refusals == [] and readonly.active() == "config"
    _refused(lambda: open(tmp_path / "a", "w"))
    assert len(readonly.refusals) == 1      # one hook, however often enter ran


def test_the_hook_does_nothing_while_the_mode_is_off(tmp_path: Path) -> None:
    readonly.enter("status")
    readonly.leave()
    (tmp_path / "f").write_text("x")
    os.mkdir(tmp_path / "d")
    assert readonly.refusals == []


# --------------------------------------------------------------------------- files


def test_every_file_write_is_refused_and_recorded(tmp_path: Path) -> None:
    existing = tmp_path / "existing"
    existing.write_text("x")
    folder = tmp_path / "folder"
    folder.mkdir()
    (folder / "inside").write_text("y")
    readonly.enter("status")
    actions: list[tuple[str, Callable[[], Any]]] = [
        ("open w", lambda: open(tmp_path / "new", "w")),
        ("open a", lambda: open(existing, "a")),
        ("open x", lambda: open(tmp_path / "x", "x")),
        ("open r+", lambda: open(existing, "r+")),
        ("write_text", lambda: (tmp_path / "t").write_text("x")),
        ("os.open O_CREAT", lambda: os.open(tmp_path / "o", os.O_RDONLY | os.O_CREAT)),
        ("os.open O_WRONLY", lambda: os.open(existing, os.O_WRONLY)),
        ("os.open O_APPEND", lambda: os.open(existing, os.O_RDONLY | os.O_APPEND)),
        ("os.open O_TRUNC", lambda: os.open(existing, os.O_RDONLY | os.O_TRUNC)),
        ("rename", lambda: os.rename(existing, tmp_path / "moved")),
        ("replace", lambda: os.replace(existing, tmp_path / "moved")),
        ("remove", lambda: os.remove(existing)),
        ("unlink", lambda: existing.unlink()),
        ("rmdir", lambda: os.rmdir(folder)),
        ("mkdir", lambda: os.mkdir(tmp_path / "m")),
        ("makedirs", lambda: os.makedirs(tmp_path / "a" / "b")),
        ("chmod", lambda: os.chmod(existing, 0o600)),
        ("chown", lambda: os.chown(existing, os.getuid(), os.getgid())),
        ("utime", lambda: os.utime(existing)),
        ("truncate", lambda: os.truncate(existing, 0)),
        ("link", lambda: os.link(existing, tmp_path / "hard")),
        ("symlink", lambda: os.symlink(existing, tmp_path / "soft")),
        ("copyfile", lambda: shutil.copyfile(existing, tmp_path / "copy")),
        ("copymode", lambda: shutil.copymode(existing, existing)),
        ("copystat", lambda: shutil.copystat(existing, existing)),
        ("copytree", lambda: shutil.copytree(folder, tmp_path / "tree")),
        ("move", lambda: shutil.move(existing, tmp_path / "elsewhere")),
        ("rmtree", lambda: shutil.rmtree(folder)),
        ("mkstemp", lambda: tempfile.mkstemp(dir=tmp_path)),
        ("mkdtemp", lambda: tempfile.mkdtemp(dir=tmp_path)),
    ]
    for label, action in actions:
        assert "read-only: " in _refused(action), label
    readonly.leave()
    assert existing.read_text() == "x" and (folder / "inside").read_text() == "y"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["existing", "folder"]
    assert len(readonly.refusals) >= len(actions)
    assert all(r.where for r in readonly.refusals)
    assert "test_readonly_guard.py" in readonly.refusals[0].where


def test_reads_dev_null_and_the_tty_are_allowed(tmp_path: Path) -> None:
    existing = tmp_path / "existing"
    existing.write_text("x")
    readonly.enter("status")
    assert existing.read_text() == "x"
    with open(existing, "rb") as handle:
        assert handle.read() == b"x"
    with open(os.devnull, "w") as sink:
        sink.write("nothing")
    os.close(os.open(os.devnull, os.O_RDWR))
    assert readonly.active() == "status" and readonly.refusals == []


def test_the_activity_log_may_be_appended_created_moved_and_chowned(tmp_path: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    log = tmp_path / "activity.log"
    settings = activity.Settings(path=str(log))
    readonly.enter("status")
    assert activity.write("one\n", settings=settings)               # created
    assert activity.write("two\n", settings=settings)               # appended
    monkeypatch.setattr(activity, "MAX_BYTES", 4)
    assert activity.write("three\n", settings=settings)             # moved to .1, created again
    with readonly.allowing(log):
        fd = os.open(log, os.O_WRONLY | os.O_APPEND)
        try:
            os.fchown(fd, os.getuid(), os.getgid())                 # by its descriptor
        finally:
            os.close(fd)
    assert readonly.refusals == []
    assert (tmp_path / "activity.log.1").read_text() == "one\ntwo\n" and log.read_text() == "three\n"
    # Only the log and only inside the scope: its directory stays read-only.
    with readonly.allowing(log):
        _refused(lambda: open(tmp_path / "other", "a"))
        _refused(lambda: open(log, "w"))                            # never truncated
        _refused(lambda: os.remove(log))
        _refused(lambda: os.chmod(log, 0o600))
    _refused(lambda: open(log, "a"))
    assert len(readonly.refusals) == 5


# --------------------------------------------------------------------------- processes


def test_systemctl_reads_are_the_only_processes_of_a_read_only_command(stubs: dict[str, str]) -> None:
    readonly.enter("status")
    for verb in ("show", "is-enabled", "is-active"):
        assert subprocess.run(["systemctl", verb, "x"], env=stubs, capture_output=True, timeout=WAIT).returncode == 0
    for argv in (["systemctl", "restart", "x"], ["systemctl"], ["psql", "-c", "SELECT 1"], ["mysql", "--version"],
                 ["mariadb", "--version"], ["bash", "-c", "true"], ["journalctl", "--rotate"]):
        assert "read-only: start" in _refused(lambda: subprocess.run(argv, env=stubs, timeout=WAIT)), argv
    assert len(readonly.refusals) == 7


def test_the_mysql_drivers_platform_probe_alone(stubs: dict[str, str]) -> None:
    """mysql-connector-python reads the platform for its connection attributes with ``lsb_release
    -a`` on a Linux without /etc/lsb-release (AL2023; re-test P-1): exactly that argv, which only
    prints. Other arguments, none, or a path to it stay refused."""
    readonly.enter("status")
    assert subprocess.check_output(("lsb_release", "-a"), env=stubs, timeout=WAIT)
    for argv in (["lsb_release"], ["lsb_release", "-s"], ["lsb_release", "-a", "-s"],
                 [f"{stubs['PATH']}/lsb_release", "-a"]):
        assert "read-only: start" in _refused(lambda: subprocess.run(argv, env=stubs, timeout=WAIT)), argv
    assert len(readonly.refusals) == 4


def test_the_mysql_driver_on_a_linux_without_lsb_release_file(stubs: dict[str, str],
                                                              monkeypatch: pytest.MonkeyPatch) -> None:
    """The driver's own path on AL2023, walked for real: no refusal, so no end note (re-test P-1)."""
    from mysql.connector import utils

    monkeypatch.setattr(utils.platform, "system", lambda: "Linux")
    monkeypatch.setattr(utils, "_parse_lsb_release", lambda: {})
    monkeypatch.setenv("PATH", stubs["PATH"])
    utils.get_platform.cache_clear()
    try:
        readonly.enter("status")
        utils.get_platform()
        assert readonly.refusals == [] and readonly.end_note() is None
    finally:
        utils.get_platform.cache_clear()


def test_the_shell_client_and_its_version_probe_only_while_the_mode_is_a_shell(stubs: dict[str, str]) -> None:
    from dsql_fallback_replicator.cli import shell_cmd

    for mode in ("shell target", "shell dsql", "shell"):
        readonly.enter(mode)
        for argv in (["psql", "-X", "-c", "SELECT 1"], ["mysql", "--version"], ["mariadb", "-e", "SELECT 1"]):
            assert subprocess.Popen(argv, env=stubs, stdout=subprocess.DEVNULL).wait(WAIT) == 0
        found = shell_cmd.find_mysql_client(stubs["PATH"])
        assert found is not None and found.command == "mariadb" and found.flavour == "mariadb"
        assert "read-only: start bash" in _refused(
            lambda: subprocess.run(["bash", "-c", "true"], env=stubs, timeout=WAIT))
        assert len(readonly.refusals) == 1
    readonly.enter("status")
    assert "start psql" in _refused(lambda: subprocess.run(["psql"], env=stubs, timeout=WAIT))
    assert "start mariadb --version" in _refused(
        lambda: subprocess.run(["mariadb", "--version"], env=stubs, timeout=WAIT))


def test_other_process_starts_are_refused_before_they_happen() -> None:
    readonly.enter("status")
    assert "os.system" in _refused(lambda: os.system("true"))

    def fork() -> None:
        pid = os.fork()
        if pid == 0:                         # only if the hook let it through
            os._exit(0)
        os.waitpid(pid, 0)

    assert "os.fork" in _refused(fork)
    for event, args in (("os.exec", ("/bin/true", ["true"], None)), ("os.forkpty", ()),
                        ("os.spawn", (os.P_WAIT, "/bin/true", ["true"], None))):
        assert event in _refused(lambda: readonly._audit(event, args)), event
    assert "start true" in _refused(lambda: readonly._audit("os.posix_spawn", ("/bin/true", ["true"], {})))
    assert "start systemctl show" in _refused(
        lambda: readonly._audit("os.posix_spawn", ("/bin/systemctl", ["systemctl", "show"], {})))


def _nothing() -> None:
    """A spawned child's target (it must be importable by name)."""


def test_a_multiprocessing_spawn_is_refused() -> None:
    """The spawn start method raises no audit event of its own (CPython 3.11): the wrapper of
    multiprocessing.util.spawnv_passfds refuses it while the mode is on."""
    from multiprocessing import util

    readonly.enter("status")
    assert hasattr(util.spawnv_passfds, "__wrapped__")
    process = multiprocessing.get_context("spawn").Process(target=_nothing)
    try:
        assert "read-only: start " in _refused(process.start)
    finally:
        if process.pid is not None:              # only if the wrapper let it through
            process.join(WAIT)
    assert process.pid is None and readonly.refusals and readonly.refusals[0].what.startswith("start ")


def test_a_spawn_that_carries_an_allowed_popen_goes_through() -> None:
    readonly.enter("status")
    readonly._audit("subprocess.Popen", ("systemctl", ["systemctl", "show", "x"], None, None))
    readonly._audit("os.posix_spawn", ("/usr/bin/systemctl", ["systemctl", "show", "x"], {}))
    # Once only, and only with the same words.
    _refused(lambda: readonly._audit("os.posix_spawn", ("/usr/bin/systemctl", ["systemctl", "show", "x"], {})))
    readonly._audit("subprocess.Popen", ("systemctl", ["systemctl", "show", "x"], None, None))
    _refused(lambda: readonly._audit("os.posix_spawn", ("/bin/sh", ["sh", "-c", "x"], {})))


# --------------------------------------------------------------------------- threads


def _write_and_connect(path: Path, opened: list[TargetDb]) -> str:
    """A handler's thread: a file write (refused) and a target connection (read-only)."""
    try:
        path.write_text("x")
        result = "written"
    except PermissionError as exc:
        result = str(exc)
    opened.append(_open_pg())
    return result


def _open_pg() -> TargetDb:
    cfg = ReplicatorConfig.model_validate({
        "source": {"cluster_id": "exampleclusterid0123456789", "cdc_stream_id": "str-abc123",
                   "kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"},
        "target": {"engine": "aurora-postgresql", "host": "db.example", "credentials": {"username": "dfr_run",
                                                                                        "password_env": "X"}}})
    return connect.open_target(cfg.target, cfg.target.credentials, resolver=_Resolver(), region="us-east-1")


class _Resolver:
    def resolve(self, credentials: Any, *, host: str, port: int, region: str) -> ResolvedCredentials:
        return ResolvedCredentials("dfr_run", "secret")


class _PgRaw:
    """A psycopg connection as open_target and TargetDb use it, recording what reached it."""

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.read_only = False
        self.autocommit = False
        self.calls: list[str] = []
        self.answers: dict[str, list[tuple[Any, ...]]] = {}

    def commit(self) -> None:
        self.calls.append("commit")

    def rollback(self) -> None:
        self.calls.append("rollback")

    def close(self) -> None:
        self.calls.append("close")


@pytest.fixture
def fake_pg(monkeypatch: pytest.MonkeyPatch) -> list[_PgRaw]:
    made: list[_PgRaw] = []

    def connect_pg(**kwargs: Any) -> _PgRaw:
        made.append(_PgRaw(**kwargs))
        return made[-1]

    monkeypatch.setattr(connect.psycopg, "connect", connect_pg)
    monkeypatch.setattr(connect, "_require_writer", lambda db: None)
    return made


def test_a_thread_and_an_executor_worker_see_the_mode(tmp_path: Path, fake_pg: list[_PgRaw]) -> None:
    readonly.enter("status")
    opened: list[TargetDb] = []
    results: list[str] = []
    thread = threading.Thread(target=lambda: results.append(_write_and_connect(tmp_path / "thread", opened)))
    thread.start()
    thread.join(WAIT)
    assert not thread.is_alive()
    with ThreadPoolExecutor(max_workers=1) as pool:
        results.append(pool.submit(_write_and_connect, tmp_path / "worker", opened).result(WAIT))
    assert all("read-only: open" in text for text in results) and len(results) == 2
    assert not (tmp_path / "thread").exists() and not (tmp_path / "worker").exists()
    assert [db.read_only for db in opened] == [True, True]
    assert all(raw.read_only and "default_transaction_read_only=on" in raw.kwargs["options"] for raw in fake_pg)
    assert len(readonly.refusals) == 2


# --------------------------------------------------------------------------- connections


def test_open_target_is_read_only_while_the_mode_is_on(fake_pg: list[_PgRaw]) -> None:
    db = _open_pg()
    assert db.read_only is False and fake_pg[0].read_only is False
    assert "default_transaction_read_only" not in fake_pg[0].kwargs["options"]
    readonly.enter("status")
    db = _open_pg()
    assert db.read_only is True and fake_pg[1].read_only is True
    assert fake_pg[1].kwargs["options"] == "-c TimeZone=UTC -c extra_float_digits=1 -c default_transaction_read_only=on"


class _Cursor:
    """A cursor of ``_PgRaw``: it records each statement (`` [autocommit]`` when sent outside a
    transaction) and answers what ``raw.answers`` holds for its first words."""

    def __init__(self, raw: Any) -> None:
        self.raw, self.description, self.rowcount, self._rows = raw, None, 0, []

    def execute(self, sql: str, params: Any = None) -> None:
        self.raw.calls.append(sql + (" [autocommit]" if self.raw.autocommit else ""))
        for start, rows in self.raw.answers.items():
            if sql.startswith(start):
                self.description, self._rows = [()], rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows

    def close(self) -> None:
        pass


def _pg_db(monkeypatch: pytest.MonkeyPatch, *, read_only: bool = True) -> tuple[TargetDb, _PgRaw]:
    raw = _PgRaw()
    db = TargetDb(raw, POSTGRESQL, "pg test", read_only=read_only)
    monkeypatch.setattr(db, "_pg_cursor", lambda: _Cursor(raw))
    return db, raw


def test_a_read_only_commit_rolls_back_and_records(monkeypatch: pytest.MonkeyPatch) -> None:
    """Design §3.3: after a write (the server refused it already) and after reads alike; the read
    paths of the read-only commands end with rollback(), so any commit is a bug to report."""
    readonly.enter("status")
    db, raw = _pg_db(monkeypatch)
    db.execute("INSERT INTO _dfr_meta.status (key) VALUES (%s)", ("x",))
    db.commit()
    assert raw.calls[-1] == "rollback" and "commit" not in raw.calls
    db.fetchall("SELECT 1")
    db.commit()
    assert raw.calls[-1] == "rollback" and "commit" not in raw.calls
    assert [r.what for r in readonly.refusals] == ["a commit on pg test", "a commit on pg test"]
    assert "test_readonly_guard.py" in readonly.refusals[0].where


def test_session_settings_on_a_read_only_postgresql_connection_commit_nothing(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """O2 B12: the SETs run outside a transaction (a rollback would undo them), then the
    connection is back in transactions; apply_session's check reads them; nothing is committed
    and nothing recorded."""
    from dsql_fallback_replicator.target.pool import apply_session, session_check_sql, settings_for

    settings = settings_for("aurora-postgresql", "fail")
    readonly.enter("check")
    db, raw = _pg_db(monkeypatch)
    raw.answers[session_check_sql(settings)] = [("replica", "UTC", "read committed")]
    apply_session(db, settings)
    assert raw.calls == ["rollback", *(f"{s} [autocommit]" for s in settings.statements()),
                         session_check_sql(settings), "rollback"]
    assert raw.autocommit is False and readonly.refusals == []


def test_a_failing_setting_leaves_the_connection_in_transactions(monkeypatch: pytest.MonkeyPatch) -> None:
    import psycopg

    from dsql_fallback_replicator.target.pool import SessionSetupError, apply_session, settings_for

    readonly.enter("check")
    db, raw = _pg_db(monkeypatch)

    def refuse(sql: str, params: Any = None) -> None:
        raise psycopg.errors.InsufficientPrivilege("permission denied to set parameter")

    monkeypatch.setattr(db, "_pg_cursor", lambda: types.SimpleNamespace(execute=refuse, close=lambda: None))
    with pytest.raises(SessionSetupError):
        apply_session(db, settings_for("aurora-postgresql", "fail"))
    assert raw.autocommit is False and "commit" not in raw.calls and readonly.refusals == []


def test_set_session_gives_back_the_autocommit_it_found(monkeypatch: pytest.MonkeyPatch) -> None:
    readonly.enter("check")
    db, raw = _pg_db(monkeypatch)
    raw.autocommit = True
    db.set_session(["SET TIME ZONE 'UTC'"])
    assert raw.autocommit is True and raw.calls == ["rollback", "SET TIME ZONE 'UTC' [autocommit]"]
    db._pipeline = object()                 # inside a pipeline: refused, nothing sent
    with pytest.raises(RuntimeError):
        db.set_session(["SET TIME ZONE 'UTC'"])
    assert len(raw.calls) == 2


def test_a_connection_that_is_not_read_only_commits_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator.target.pool import apply_session, session_check_sql, settings_for

    readonly.enter("status")                 # the mode alone changes nothing: the opener decides
    db, raw = _pg_db(monkeypatch, read_only=False)
    db.execute("INSERT INTO t VALUES (1)")
    db.commit()
    assert raw.calls[-1] == "commit" and readonly.refusals == []
    settings = settings_for("aurora-postgresql", "fail")
    raw.answers[session_check_sql(settings)] = [("replica", "UTC", "read committed")]
    raw.calls.clear()
    apply_session(db, settings)              # the run's own pool: in a transaction, committed
    assert raw.calls == [*settings.statements(), "commit", session_check_sql(settings), "rollback"]


def test_dsql_connections_are_read_only_while_the_mode_is_on(minimal: dict[str, Any],
                                                             monkeypatch: pytest.MonkeyPatch) -> None:
    made: list[Any] = []

    def fake_connect(**kwargs: Any) -> Any:
        made.append(types.SimpleNamespace(read_only=False, kwargs=kwargs, rollback=lambda: None,
                                          commit=lambda: made.append("commit")))
        return made[-1]

    monkeypatch.setitem(sys.modules, "aurora_dsql_psycopg", types.SimpleNamespace(connect=fake_connect))
    cfg = ReplicatorConfig.model_validate(minimal)
    assert dsql_conn.open_dsql(cfg).read_only is False and made[0].read_only is False
    readonly.enter("verify")
    db = dsql_conn.open_dsql(cfg)
    assert db.read_only is True and made[1].read_only is True          # BEGIN READ ONLY
    assert dsql_conn._connect(cfg).read_only is True                    # a renewal too
    db.commit()
    assert "commit" not in made and [r.what for r in readonly.refusals] == [f"a commit on {db.description}"]
    # The endpoint and the role, no "dsql " before them: the labels say DSQL (re-test Q-49).
    assert db.description == f"{cfg.source.effective_endpoint} as {cfg.source.database_role}"


def test_the_dsql_reads_end_with_a_rollback(monkeypatch: pytest.MonkeyPatch) -> None:
    """O2 A11, B7: verify --pk's and dfr check's DSQL reads commit nothing on a read-only
    connection, so they record no refusal."""
    from datetime import datetime, timezone

    from dsql_fallback_replicator.source import dsql_rows
    from dsql_fallback_replicator.target.catalog import ColumnInfo, TableInfo

    readonly.enter("verify")
    db, raw = _pg_db(monkeypatch)
    raw.answers.update({"SELECT count(*)": [(3,)], "SELECT now()": [(datetime(2026, 12, 3, tzinfo=timezone.utc),)],
                        "SELECT indexdef": [("CREATE UNIQUE INDEX t_pkey ON app.t USING btree (id)",)]})
    table = TableInfo("app", "t", (ColumnInfo("id", 1, "int8", "bigint", False),), ("id",))
    assert dsql_rows.count_rows(db, table) == 3
    assert dsql_rows.now_ns(db) > 0
    assert dsql_rows.index_leads(db, table) == [("id",)]
    assert "commit" not in raw.calls and raw.calls.count("rollback") == 3 and readonly.refusals == []
    # The reads of verify --pk and the snapshot alike: no commit() is left in the module.
    assert ".commit()" not in Path(dsql_rows.__file__).read_text()


def test_services_send_no_metrics_or_notifications_in_the_mode(minimal: dict[str, Any]) -> None:
    cfg = ReplicatorConfig.model_validate(minimal)
    sink, notifier = object(), object()
    services = Services(aws=None, resolver=None, metrics_factory=lambda c: sink,  # type: ignore[arg-type]
                        notifier_factory=lambda c: notifier)
    assert services.metrics(cfg) is sink and services.notifier(cfg) is notifier
    readonly.enter("status")
    assert services.metrics(cfg) is None and services.notifier(cfg) is None


# --------------------------------------------------------------------------- AWS


def _client(service: str) -> Any:
    import botocore.session

    session = botocore.session.get_session()
    return session.create_client(service, region_name="us-east-1", aws_access_key_id="AKIDEXAMPLE",
                                 aws_secret_access_key="example")


def test_the_aws_hook_allows_reads_and_refuses_every_other_operation() -> None:
    from botocore.stub import Stubber

    readonly.enter("status")
    kinesis, secrets, dsql = _client("kinesis"), _client("secretsmanager"), _client("dsql")
    cloudwatch, sns = _client("cloudwatch"), _client("sns")
    with Stubber(kinesis) as k, Stubber(secrets) as s, Stubber(dsql) as d, Stubber(cloudwatch), Stubber(sns):
        k.add_response("describe_stream_summary", {"StreamDescriptionSummary": {
            "StreamName": "s", "StreamARN": "arn:aws:kinesis:us-east-1:111122223333:stream/s",
            "StreamStatus": "ACTIVE", "RetentionPeriodHours": 24,
            "StreamCreationTimestamp": "2026-12-01T00:00:00Z", "EnhancedMonitoring": [], "OpenShardCount": 1}})
        k.add_response("list_shards", {"Shards": []})
        k.add_response("get_records", {"Records": []})
        s.add_response("get_secret_value", {"SecretString": "x"})
        d.add_response("get_stream", {"clusterIdentifier": "c", "streamIdentifier": "s",
                                      "arn": "arn:aws:dsql:us-east-1:111122223333:cluster/c/stream/s",
                                      "status": "ACTIVE", "creationTime": "2026-12-01T00:00:00Z",
                                      "ordering": "UNORDERED", "format": "JSON"})
        kinesis.describe_stream_summary(StreamName="s")
        kinesis.list_shards(StreamName="s")
        kinesis.get_records(ShardIterator="i")
        secrets.get_secret_value(SecretId="x")
        dsql.get_stream(clusterIdentifier="c", streamIdentifier="s")
        assert readonly.refusals == []
        for call in (lambda: kinesis.put_record(StreamName="s", Data=b"x", PartitionKey="p"),
                     lambda: cloudwatch.put_metric_data(Namespace="n", MetricData=[]),
                     lambda: sns.publish(TopicArn="arn:aws:sns:us-east-1:111122223333:t", Message="m")):
            with pytest.raises(readonly.WriteRefused) as caught:
                call()
            assert caught.value.exit_code == 1 and caught.value.kind == "internal"
        k.assert_no_pending_responses()
    assert [r.what for r in readonly.refusals] == ["AWS kinesis PutRecord", "AWS cloudwatch PutMetricData",
                                                   "AWS sns Publish"]
    assert str(caught.value) == "dfr status is read-only and reached a write (AWS sns Publish): nothing was changed"


def test_the_aws_hook_lets_a_profile_fetch_its_role_credentials() -> None:
    """A workstation's assume-role profile calls STS AssumeRole before the reads: it changes
    nothing in AWS, so it passes; STS's other operations are judged like any other."""
    from botocore.stub import Stubber

    readonly.enter("status")
    sts = _client("sts")
    with Stubber(sts) as stub:
        stub.add_response("assume_role", {"Credentials": {
            "AccessKeyId": "AKIDEXAMPLE0000000", "SecretAccessKey": "x", "SessionToken": "y",
            "Expiration": "2026-12-03T06:00:00Z"}})
        sts.assume_role(RoleArn="arn:aws:iam::111122223333:role/r", RoleSessionName="dfr-test")
        with pytest.raises(readonly.WriteRefused):
            sts.decode_authorization_message(EncodedMessage="m")
    assert [r.what for r in readonly.refusals] == ["AWS sts DecodeAuthorizationMessage"]


def test_the_aws_hook_passes_everything_while_the_mode_is_off() -> None:
    from botocore.stub import Stubber

    readonly.enter("status")
    readonly.leave()
    kinesis = _client("kinesis")
    with Stubber(kinesis) as k:
        k.add_response("put_record", {"ShardId": "shardId-0", "SequenceNumber": "1"})
        kinesis.put_record(StreamName="s", Data=b"x", PartitionKey="p")
    assert readonly.refusals == []


def test_botocore_has_the_attribute_the_hook_wraps() -> None:
    from botocore.client import BaseClient

    assert callable(getattr(BaseClient, "_make_api_call", None))
    readonly.enter("status")
    assert readonly.aws_guarded() is True
    assert hasattr(BaseClient._make_api_call, "__wrapped__")


def test_without_the_attribute_one_note_and_no_aws_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    from botocore.client import BaseClient

    monkeypatch.setattr(readonly, "_aws_guarded", None)
    monkeypatch.delattr(BaseClient, "_make_api_call")
    err = io.StringIO()
    assert readonly._guard_aws(err) is False
    assert err.getvalue() == "note: AWS calls are not guarded (botocore changed)\n"
    assert readonly._guard_aws(err) is False and err.getvalue().count("note:") == 1


# --------------------------------------------------------------------------- the end note


def test_the_end_note_names_the_command_and_the_first_refusal(tmp_path: Path, crash_directory: Path) -> None:
    """A refusal the command went on after is a bug in dfr: its sites go to a crash file, and the
    note says where and what to attach, never a rerun with --debug (STYLE rule 32, a read-only
    command's form; batch B's review, B-C6). --debug adds each site after it, as before."""
    readonly.enter("status")
    assert readonly.end_note() is None
    _refused(lambda: open(tmp_path / "a", "w"))
    _refused(lambda: os.mkdir(tmp_path / "b"))
    readonly.leave()
    note = readonly.end_note("status")
    assert note == (f"note: dfr status is read-only and refused a write (open {tmp_path / 'a'} for writing, "
                    "and 1 more); nothing was changed; a bug in dfr")
    err = io.StringIO()
    readonly.print_end_note(err, debug=True, command="status")
    lines = err.getvalue().splitlines()
    [written] = list(crash_directory.iterdir())
    # The note wraps at 76 under its text (re-test P-1); only a path longer than a line passes it.
    wrapped = prose_lines(note, indent=0, hang=2, width=76)
    assert len(wrapped) > 1 and all(len(line) <= 76 or " " not in line.strip() for line in wrapped)
    assert lines[:len(wrapped) + 3] == [*wrapped, f"  trace: {written}", "next: attach the trace file and what this "
                                        "prints to a GitHub issue:", "    dfr --version --verbose"]
    assert len(lines) == len(wrapped) + 5 and all(" at " in row for row in lines[len(wrapped) + 3:])
    text = written.read_text()
    assert text.startswith("dfr crash report\n") and "RefusedWrites: read-only: refused open " in text
    assert text.count("read-only: refused ") == 2 and "--debug" not in err.getvalue()
    assert oct(written.stat().st_mode & 0o777) == "0o640"
    # Not written (no directory to write in): why, and the report follows.
    readonly.enter("status")
    _refused(lambda: open(tmp_path / "c", "w"))
    readonly.leave()
    crash_directory.chmod(0o500)
    try:
        err = io.StringIO()
        readonly.print_end_note(err, command="status")
    finally:
        crash_directory.chmod(0o750)
    said = err.getvalue()
    assert "  trace: not written (" in said and "; it follows below\n" in said
    assert "next: attach the report below and what this prints to a GitHub issue:\n    dfr --version --verbose\n" in said
    assert "dfr crash report\n" in said
    # The command ended in a bug whose error named its file (WriteRefused): no second file.
    readonly.enter("status")
    _refused(lambda: open(tmp_path / "d", "w"))
    readonly.leave()
    err = io.StringIO()
    readonly.print_end_note(err, command="status", trace=str(written))
    said = " ".join(line.strip() for line in err.getvalue().splitlines())
    assert said.endswith("; a bug in dfr: the error above names its trace file")
    assert err.getvalue().endswith(" trace file\n")
    assert len(list(crash_directory.iterdir())) == 1


def test_write_refused_is_an_internal_error() -> None:
    exc = readonly.WriteRefused("admin dlq", "AWS sqs SendMessage")
    assert isinstance(exc, ReplicatorError) and exc.exit_code == 1 and exc.kind == "internal"
    assert exc.what == "dfr admin dlq is read-only and reached a write (AWS sqs SendMessage): nothing was changed"
