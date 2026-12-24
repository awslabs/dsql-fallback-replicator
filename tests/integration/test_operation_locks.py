# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Commands in progress on real servers (``meta/operation``; rank 2 (2) of the CLI benchmark of
2026-12-09, D4, D5 and D9 of batch B), PostgreSQL's two-int advisory locks and MySQL's named ones:
a lock dies with its process and its row then reads as left over; the lock matrix (a rollback
refuses another rollback and a resync, a teardown refuses a rollback, and a resync never holds a
rollback up); the teardown's holder child (``teardown_cmd hold``) run as the host part runs it,
and the drop of ``_dfr_meta`` it never holds up; a resync's record that runs exactly while its
session holds the resync lock (batch B's review, B-R8); ``admin state reset`` and ``drop``
refused while a rollback holds its lock (B-C8). Times are this run's clock, never a fixed date."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator.cli import admin_meta, admin_tables, cutback_cmd, teardown_cmd
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import operation, resync_run, schema
from dsql_fallback_replicator.target.db import TargetDb

from .conftest import PASSWORD_ENV, DbTarget, make_services, open_db

pytestmark = pytest.mark.integration

# A process killed, its connection closed by the kernel: the server ends the session (and its
# locks) within this, as soon as it reads the closed socket.
GONE_SECONDS = 10.0


@pytest.fixture
def meta(target: DbTarget, monkeypatch: pytest.MonkeyPatch) -> Iterator[TargetDb]:
    """``_dfr_meta`` migrated (``status_cache`` there); no activity line from the commands' code."""
    monkeypatch.setenv("DFR_ACTIVITY", "off")
    db = open_db(target)
    schema.migrate(db)
    try:
        yield db
    finally:
        db.close()


@pytest.fixture
def config_file(target: DbTarget, tmp_path: Path) -> Path:
    """The target's configuration as a file (mode 0640), as the holder child reads it: the password
    stays in the child's environment (``password_env``), never in the file."""
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(target.config().model_dump(mode="json", exclude_none=True)))
    path.chmod(0o640)
    return path


def _child_env(target: DbTarget) -> dict[str, str]:
    env = {name: value for name, value in os.environ.items() if name != "DFR_ENV_FILE"}
    env.update({PASSWORD_ENV: target.password, "DFR_ACTIVITY": "off", "DFR_NO_PROMPT": "1"})
    return env


def _line(process: subprocess.Popen[str], seconds: float = 30.0) -> dict[str, Any]:
    """The child's next JSON line, or the test fails (never a hang)."""
    import select

    assert process.stdout is not None
    ready, _, _ = select.select([process.stdout], [], [], seconds)
    assert ready, "the child said nothing"
    text = process.stdout.readline()
    assert text, f"the child ended (exit {process.wait(5)})"
    found = json.loads(text)
    assert isinstance(found, dict)
    return found


def _holder_child(target: DbTarget, config_file: Path, *, by: str = "carol") -> subprocess.Popen[str]:
    """``teardown_cmd hold`` as ``hold_argv`` runs it, without ``runuser`` (here it is this user)
    and without ``-I`` (the tree under test is on PYTHONPATH)."""
    words = teardown_cmd.hold_argv(str(config_file), {}, by=by, pid=4242)
    at = words.index("-m")
    return subprocess.Popen([sys.executable, *words[at:]], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, text=True, env=_child_env(target))


ROLLBACK_CHILD = """
import os, sys
from dsql_fallback_replicator.config import load_config
from dsql_fallback_replicator.meta import operation
from dsql_fallback_replicator.services import default_services
cfg = load_config(sys.argv[1], environ=os.environ)
db = default_services(cfg).open_target(cfg)
holder = operation.begin(db, "rollback", command="rollback", by="alice", phase="at its questions")
print("held" if holder is not None else "refused", flush=True)
sys.stdin.read()
"""


def _rollback_child(target: DbTarget, config_file: Path) -> subprocess.Popen[str]:
    """A rollback's lock and row held by a process of its own, at its questions until killed."""
    process = subprocess.Popen([sys.executable, "-c", ROLLBACK_CHILD, str(config_file)], stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env=_child_env(target))
    assert process.stdout is not None
    assert process.stdout.readline().strip() == "held"
    return process


def _until(check: Callable[[], bool], seconds: float = GONE_SECONDS) -> bool:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if check():
            return True
        time.sleep(0.2)
    return check()


def _kinds(db: TargetDb, *, stale: Optional[bool] = None) -> list[str]:
    return [entry.kind for entry in operation.read(db) if stale is None or entry.stale is stale]


def _stop(process: subprocess.Popen[str]) -> None:
    if process.poll() is None:
        process.kill()
    process.wait(10)


# --------------------------------------------------------------------------- a lock dies with its process


def test_a_killed_rollback_leaves_its_row_left_over_and_its_lock_free(meta: TargetDb, target: DbTarget,
                                                                     config_file: Path) -> None:
    child = _rollback_child(target, config_file)
    try:
        [found] = operation.read(meta)
        assert (found.kind, found.by, found.phase, found.stale, found.written) == (
            "rollback", "alice", "at its questions", False, True)
        assert operation.begin(meta, "rollback", command="rollback", by="bob", phase="at its checks") is None
        child.send_signal(signal.SIGKILL)
        child.wait(10)
        assert _until(lambda: _kinds(meta, stale=True) == ["rollback"]), operation.read(meta)
        [left] = operation.read(meta)
        assert left.by == "alice" and left.left_over(datetime.now(timezone.utc))
        assert operation.held_by(meta, "rollback") is None
        # The next rollback takes the lock and overwrites the row.
        holder = operation.begin(meta, "rollback", command="rollback", by="bob", phase="at its checks")
        assert holder is not None
        other = open_db(target)
        try:
            [fresh] = operation.read(other)
        finally:
            other.close()
        assert not fresh.stale and fresh.by == "bob"
        holder.end()
        assert operation.read(meta) == []
    finally:
        _stop(child)


def test_a_killed_teardown_holder_frees_its_lock(meta: TargetDb, target: DbTarget, config_file: Path) -> None:
    child = _holder_child(target, config_file)
    try:
        first = _line(child)
        assert first.get("held") is True and isinstance(first.get("session"), int)
        assert _kinds(meta, stale=False) == ["teardown"]
        child.send_signal(signal.SIGKILL)
        child.wait(10)
        assert _until(lambda: operation.held_by(meta, "teardown") is None)
        assert _kinds(meta, stale=True) == ["teardown"]
    finally:
        _stop(child)


# --------------------------------------------------------------------------- the lock matrix (D4)


def test_a_rollback_is_refused_while_another_holds(meta: TargetDb, target: DbTarget, config_file: Path) -> None:
    child = _rollback_child(target, config_file)
    try:
        with pytest.raises(ReplicatorError) as caught:
            cutback_cmd._hold(meta)
        assert caught.value.exit_code == 1 and caught.value.kind == "refused"
        assert caught.value.what.startswith("rollback refused: dfr rollback by alice is in progress (since ")
        assert caught.value.what.endswith(", at its questions); nothing changed")
        assert caught.value.why is not None and caught.value.why.startswith(
            "one rollback at a time: alice's holds the rollback lock (pid ")
        assert _kinds(meta) == ["rollback"]
    finally:
        _stop(child)


def test_a_resync_is_refused_while_a_rollback_holds(meta: TargetDb, target: DbTarget, config_file: Path) -> None:
    child = _rollback_child(target, config_file)
    try:
        with pytest.raises(ReplicatorError) as caught:
            admin_tables._hold(meta, by="carol", now=datetime.now(timezone.utc))
        assert caught.value.what.startswith("resync refused: dfr rollback by alice is in progress")
        assert caught.value.why == operation.WHY[("resync", "rollback")]
        assert _kinds(meta) == ["rollback"]          # the resync gave its lock back
        # The second look, right before the resync records its run, refuses the same.
        with pytest.raises(ReplicatorError):
            admin_tables._refuse_others(meta)
    finally:
        _stop(child)
    assert _until(lambda: operation.held_by(meta, "rollback") is None)
    holder = admin_tables._hold(meta, by="carol", now=datetime.now(timezone.utc))
    assert _kinds(meta, stale=False) == ["resync"]
    holder.end()


def test_a_rollback_never_waits_behind_a_resync(meta: TargetDb, target: DbTarget) -> None:
    resync = open_db(target)
    try:
        held = operation.begin(resync, "resync", command="admin resync --all", by="carol", phase="reloading")
        assert held is not None
        started = time.monotonic()
        holder = cutback_cmd._hold(meta)
        assert time.monotonic() - started < 5.0
        assert _kinds(meta, stale=False) == ["rollback", "resync"]
        # ... and the resync's second look refuses it now.
        with pytest.raises(ReplicatorError) as caught:
            admin_tables._refuse_others(resync)
        assert caught.value.what.startswith("resync refused: dfr rollback by ")
        holder.end()
        held.end()
    finally:
        resync.close()
    assert operation.read(meta) == []


# --------------------------------------------------------------------------- the teardown's holder child (D9)


def test_the_holder_child_holds_writes_its_phases_and_ends_at_eof(meta: TargetDb, target: DbTarget,
                                                                 config_file: Path) -> None:
    child = _holder_child(target, config_file, by="carol")
    try:
        first = _line(child)
        assert first.get("held") is True
        [found] = operation.read(meta)
        assert (found.kind, found.command, found.by, found.pid, found.phase) == (
            "teardown", "teardown", "carol", 4242, "at its question")
        with pytest.raises(ReplicatorError) as caught:
            cutback_cmd._hold(meta)
        assert caught.value.what.startswith("rollback refused: dfr teardown by carol is in progress")
        assert caught.value.why == operation.WHY[("rollback", "teardown")]
        with pytest.raises(ReplicatorError):
            admin_tables._hold(meta, by="dave", now=datetime.now(timezone.utc))
        assert child.stdin is not None
        child.stdin.write("stopping replication\n")
        child.stdin.flush()
        assert _line(child) == {"ok": True}
        assert [entry.phase for entry in operation.read(meta)] == ["stopping replication"]
        # A second holder is refused and holds nothing.
        second = _holder_child(target, config_file, by="dave")
        try:
            refused = _line(second)
            assert refused["refused"]["kind"] == "teardown" and refused["refused"]["by"] == "carol"
            assert second.wait(30) == 1
        finally:
            _stop(second)
        child.stdin.close()
        assert child.wait(30) == 0
        assert operation.read(meta) == []
    finally:
        _stop(child)


def test_the_holder_child_is_refused_while_a_rollback_holds(meta: TargetDb, target: DbTarget,
                                                           config_file: Path) -> None:
    rollback = _rollback_child(target, config_file)
    try:
        child = _holder_child(target, config_file)
        try:
            refused = _line(child)
            assert refused["refused"]["kind"] == "rollback" and refused["refused"]["by"] == "alice"
            assert child.wait(30) == 1
        finally:
            _stop(child)
        assert _kinds(meta) == ["rollback"]          # it gave the teardown lock back
    finally:
        _stop(rollback)


def test_the_drop_completes_while_the_holder_is_idle(meta: TargetDb, target: DbTarget, config_file: Path) -> None:
    """Between its phases the holder has no open transaction: the drop of ``_dfr_meta`` does not
    wait on it (a lock timeout makes a wait a failure here, never a hang); at its end it finds
    ``_dfr_meta`` gone, gives the lock back and exits 0."""
    child = _holder_child(target, config_file)
    dropper = open_db(target)
    try:
        assert _line(child).get("held") is True
        assert child.stdin is not None
        child.stdin.write("dropping _dfr_meta\n")
        child.stdin.flush()
        assert _line(child) == {"ok": True}
        if dropper.dialect.is_mysql:
            dropper.execute("SET SESSION lock_wait_timeout = 10")
            dropper.execute("DROP DATABASE `_dfr_meta`")
        else:
            dropper.execute("SET lock_timeout = '10s'")
            dropper.execute("DROP SCHEMA _dfr_meta CASCADE")
        dropper.commit()
        assert operation.held_by(dropper, "teardown") is not None     # the lock outlives the schema
        child.stdin.close()
        assert child.wait(30) == 0
        assert operation.holders(dropper) == {}
        dropper.rollback()
    finally:
        _stop(child)
        dropper.close()


# --------------------------------------------------------------------------- the resync's record and its session (B-R8)


def test_a_resync_record_runs_exactly_while_its_session_holds_the_lock(meta: TargetDb, target: DbTarget) -> None:
    """``resync_run.state`` compares the resync lock's holder (``pg_locks``, ``IS_USED_LOCK``) with
    the record's session (``pg_backend_pid()``, ``CONNECTION_ID()``): from another connection the
    run runs while that session holds the lock, whatever its unit says; the caller's own session
    is not another resync; once the holder's connection closes the run no longer runs, though it
    started under five minutes ago (the rule a record without a session still gets)."""
    resync = open_db(target)
    closed = False
    try:
        holder = operation.begin(resync, "resync", command="admin resync --all", by="carol", phase="reloading")
        assert holder is not None and isinstance(holder.session, int)
        assert operation.lock_holder(meta, "resync") == holder.session
        meta.rollback()
        resync_run.begin(resync, run_id="r-lock", by="carol", tables=["app.a"], estimates={"app.a": 1}, unit=None,
                         session=holder.session)
        now = datetime.now(timezone.utc)
        found = resync_run.state(meta, now=now)
        assert found.running and found.run is not None and found.run.session == holder.session
        assert found.reloading == frozenset({"app.a"})
        assert resync_run.state(meta, now=now, unit_active=False).running      # the lock, not the unit
        assert not resync_run.state(meta, now=now, own_session=holder.session).running
        resync.close()
        closed = True
        assert _until(lambda: not resync_run.state(meta, now=datetime.now(timezone.utc)).running)
        after = resync_run.state(meta, now=datetime.now(timezone.utc), unit_active=True)
        assert not after.running and after.run is not None and after.run.run_id == "r-lock"
        # A record without a session (an earlier version's) is judged as before: it moved just now.
        resync_run.begin(meta, run_id="r-old", by="carol", tables=["app.a"], estimates={}, unit=None)
        assert resync_run.state(meta, now=datetime.now(timezone.utc)).running
    finally:
        if not closed:
            resync.close()


# --------------------------------------------------------------------------- admin state reset and drop (B-C8)


def test_admin_state_reset_and_drop_are_refused_while_a_rollback_holds(meta: TargetDb, target: DbTarget,
                                                                       config_file: Path) -> None:
    """With run stopped, a reset or a drop would empty or remove ``_dfr_meta`` under a rollback at
    its questions: both are refused while its lock is held (exit 1, nothing changed: the row and
    ``_dfr_meta`` stay); once its process is gone the reset goes and takes the row left over with
    the rest of ``status_cache``."""
    import io

    cfg = target.config()
    services = make_services(target)
    child = _rollback_child(target, config_file)
    try:
        for run in (lambda: admin_meta.run_reset(cfg, services, yes=True, out=io.StringIO()),
                    lambda: admin_meta.run_drop(cfg, services, yes=True, force=False, out=io.StringIO())):
            with pytest.raises(ReplicatorError) as caught:
                run()
            assert caught.value.exit_code == 1 and caught.value.kind == "refused"
            assert caught.value.what.startswith("`admin state ")
            assert caught.value.what.endswith(", at its questions); nothing changed")
            assert "dfr rollback by alice is in progress (since " in caught.value.what
        assert schema.schema_version(meta) != 0
        meta.rollback()
        assert _kinds(meta, stale=False) == ["rollback"]
    finally:
        _stop(child)
    assert _until(lambda: operation.held_by(meta, "rollback") is None)
    assert admin_meta.run_reset(cfg, services, yes=True, out=io.StringIO()) == ExitCode.OK
    assert operation.read(meta) == []
