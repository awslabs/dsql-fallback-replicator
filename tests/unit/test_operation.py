# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Commands in progress (``meta/operation``; rank 2 (2) of the CLI benchmark of 2026-12-09): each
holds a session lock of its kind and keeps a row its lock proves. The statements per dialect,
begin, phase and end, a fresh row, a stale one and one whose details are not written yet, an
older store, and a row of another session left as it is. Every time here is NOW, pinned, and each
function is given it: none is compared with the real clock (a fixed date against datetime.now broke
on 2026-12-11)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.meta import operation
from dsql_fallback_replicator.runnable import dfr, program_command

from .lock_fakes import Server

NOW = datetime(2026, 12, 11, 10, 4, tzinfo=timezone.utc)        # pinned: every call here is given it


@pytest.fixture(params=[False, True], ids=["postgresql", "mysql"])
def server(request: pytest.FixtureRequest) -> Server:
    return Server(mysql=request.param)


# --------------------------------------------------------------------------- the statements


def test_the_statements_of_each_dialect() -> None:
    pg, my = Server().session(), Server(mysql=True).session()
    assert operation.lock_sql(pg, "rollback") == "SELECT pg_try_advisory_lock(1684435456, 1)"
    assert operation.lock_sql(pg, "teardown") == "SELECT pg_try_advisory_lock(1684435456, 3)"
    assert operation.unlock_sql(pg, "resync") == "SELECT pg_advisory_unlock(1684435456, 2)"
    assert operation.session_sql(pg) == "SELECT pg_backend_pid()"
    # pg_locks: every role reads it; the two-int form is objsubid 2, the migration lock's bigint 1.
    assert operation.holders_sql(pg) == (
        "SELECT objid, pid FROM pg_locks WHERE locktype = 'advisory' AND database = (SELECT oid FROM "
        "pg_database WHERE datname = current_database()) AND classid = 1684435456 AND objsubid = 2 AND granted")
    assert operation.lock_sql(my, "rollback") == "SELECT GET_LOCK('_dfr_meta.rollback', 0)"
    assert operation.unlock_sql(my, "resync") == "SELECT RELEASE_LOCK('_dfr_meta.resync')"
    assert operation.session_sql(my) == "SELECT CONNECTION_ID()"
    assert operation.holders_sql(my) == ("SELECT IS_USED_LOCK('_dfr_meta.rollback'), IS_USED_LOCK('_dfr_meta.resync'), "
                                         "IS_USED_LOCK('_dfr_meta.teardown')")
    # The migration lock's id, "dfr\0": the same class, another form (meta/schema.py).
    assert operation.LOCK_CLASS == 0x64667200 == 1684435456


def test_a_lock_never_waits() -> None:
    """A rollback never waits behind another command: each lock is a try (``0`` seconds, or the
    try form), never ``pg_advisory_lock`` or a ``GET_LOCK`` with a timeout."""
    for mysql in (False, True):
        db = Server(mysql=mysql).session()
        for kind in operation.KINDS:
            sql = operation.lock_sql(db, kind)
            assert "pg_try_advisory_lock" in sql or sql.endswith(", 0)"), sql


# --------------------------------------------------------------------------- begin, phase, end


def test_begin_writes_the_row_its_lock_proves(server: Server) -> None:
    db = server.session()
    holder = operation.begin(db, "rollback", command="rollback", by="alice", phase="at its checks", pid=4242,
                             host="ip-10-0-1-5", now=NOW)
    assert holder is not None and holder.session == db.id and server.locks == {"rollback": db.id}
    assert json.loads(server.rows["in_progress:rollback"]) == {
        "kind": "rollback", "command": "rollback", "by": "alice", "pid": 4242, "host": "ip-10-0-1-5",
        "session": db.id, "phase": "at its checks", "since": NOW.isoformat()}
    assert db.commits == 1
    [found] = operation.read(server.session())
    assert found == operation.InProgress("rollback", command="rollback", by="alice", pid=4242, host="ip-10-0-1-5",
                                         session=db.id, phase="at its checks", since=NOW)
    assert found.text(NOW + timedelta(minutes=3)) == "dfr rollback by alice since 10:04 UTC, at its checks"
    holder.phase("at its questions")
    assert json.loads(server.rows["in_progress:rollback"])["phase"] == "at its questions"
    holder.end()
    assert server.rows == {} and server.locks == {}
    holder.end()                                      # once
    assert operation.read(server.session()) == []


def test_a_second_command_of_a_kind_gets_none_and_reads_who(server: Server) -> None:
    first = operation.begin(server.session(), "rollback", command="rollback", by="bob", phase="at its questions",
                            pid=4242, host="ip-10-0-1-5", now=NOW)
    assert first is not None
    other = server.session()
    assert operation.begin(other, "rollback", command="rollback", by="alice", phase="at its checks") is None
    assert json.loads(server.rows["in_progress:rollback"])["by"] == "bob"      # untouched
    found = operation.held_by(other, "rollback")
    assert found is not None and found.by == "bob"
    error = operation.refusal("rollback", found, why=operation.own_lock_why(found), now=NOW + timedelta(minutes=1))
    assert isinstance(error, ReplicatorError) and error.exit_code == 1 and error.kind == "refused"
    assert error.what == ("rollback refused: dfr rollback by bob is in progress (since 10:04 UTC, at its "
                          "questions); nothing changed")
    assert error.why == "one rollback at a time: bob's holds the rollback lock (pid 4242 on ip-10-0-1-5)"
    assert [c.text for c in error.commands] == ["dfr status"]
    # Another kind is free: the kinds do not block each other by their locks (the matrix does).
    assert operation.begin(other, "resync", command="admin resync", by="alice", phase="at its question") is not None


def test_a_row_whose_process_died_is_stale_and_blocks_nothing(server: Server) -> None:
    db = server.session()
    assert operation.begin(db, "resync", command="admin resync --all", by="carol", phase="reloading",
                           now=NOW - timedelta(hours=1)) is not None
    db.die()                                          # killed: its connection, and its lock, are gone
    [found] = operation.read(server.session())
    assert found.stale and found.kind == "resync" and found.phase == "reloading"
    assert operation.held_by(server.session(), "resync") is None
    # Reloading changes tables: it may have changed something (batch B's review, B-UX-9).
    assert found.text(NOW) == ("dfr admin resync by carol (09:04 UTC) ended without finishing; it was "
                               "reloading and may have changed something (this screen shows what is left)")
    # Shown as left over for 24 hours after its start, then the JSON only.
    assert found.shown(NOW) and found.left_over(NOW)
    later = NOW - timedelta(hours=1) + operation.LEFT_OVER
    assert not found.shown(later) and found.as_json()["stale"] is True
    # The next command of that kind takes the lock and overwrites it.
    again = server.session()
    holder = operation.begin(again, "resync", command="admin resync", by="dave", phase="at its question")
    assert holder is not None
    [fresh] = operation.read(server.session())
    assert not fresh.stale and fresh.by == "dave"


def test_a_lock_without_its_row_is_in_progress_with_its_details_not_written(server: Server) -> None:
    """Between the lock and the row: in progress, the details not written yet."""
    db = server.session()
    db.fetchone(operation.lock_sql(db, "teardown"))
    [found] = operation.read(server.session())
    assert found == operation.InProgress("teardown", session=db.id, written=False)
    assert found.text(NOW) == "dfr teardown (its details are not written yet)"
    assert operation.describe(found, NOW) == "dfr teardown is in progress (its details are not written yet)"
    # A row of another session under a held lock reads the same: the lock proves only its own row.
    server.rows["in_progress:teardown"] = json.dumps({"kind": "teardown", "by": "x", "session": 1})
    [found] = operation.read(server.session())
    assert not found.written and not found.stale


def test_end_leaves_a_row_another_session_wrote(server: Server) -> None:
    db = server.session()
    holder = operation.begin(db, "rollback", command="rollback", by="alice", phase="at its checks")
    assert holder is not None
    server.rows["in_progress:rollback"] = json.dumps({"kind": "rollback", "by": "bob", "session": 999})
    holder.end()
    assert json.loads(server.rows["in_progress:rollback"])["by"] == "bob" and server.locks == {}


def test_a_row_an_earlier_version_wrote_reads_in_todays_words(server: Server) -> None:
    """The run words of 2026-12-24: a teardown of an earlier version wrote ``stopping run`` (a row
    it left, or one it holds while this version is installed). It reads as ``stopping replication``
    on every screen and in the JSON, live or stale; the row stays as it was written, and the hold
    child takes only today's words (``PHASES``)."""
    assert "stopping run" not in operation.PHASES and "stopping replication" in operation.PHASES
    db = server.session()
    db.fetchone(operation.lock_sql(db, "teardown"))
    server.rows["in_progress:teardown"] = json.dumps({"kind": "teardown", "command": "teardown", "by": "carol",
                                                      "session": db.id, "phase": "stopping run",
                                                      "since": NOW.isoformat()})
    [found] = operation.read(server.session())
    assert not found.stale and found.phase == "stopping replication"
    assert found.text(NOW) == "dfr teardown by carol since 10:04 UTC, stopping replication"
    assert found.as_json()["phase"] == "stopping replication"
    assert json.loads(server.rows["in_progress:teardown"])["phase"] == "stopping run"      # the row as written
    db.die()
    [left] = operation.read(server.session())
    assert left.stale and left.text(NOW).endswith("; it was stopping replication and may have changed something "
                                                  "(this screen shows what is left)")
    # The JSON's entries (dfr's and status's documents) read the same way; another phase as it is.
    back = operation.entries([{**left.as_json(), "phase": "stopping run"}, {"kind": "resync", "by": "dave",
                                                                           "phase": "reloading"}])
    assert [entry.phase for entry in back] == ["stopping replication", "reloading"]


def test_an_older_store_reads_as_nothing_recorded() -> None:
    """A store without status_cache (an older one): ``read`` says what the locks say."""
    server = Server(cache=False)
    assert operation.read(server.session()) == []
    db = server.session()
    db.fetchone(operation.lock_sql(db, "rollback"))
    assert [e.written for e in operation.read(server.session())] == [False]


def test_a_failed_row_write_gives_the_lock_back(server: Server) -> None:
    db = server.session()
    server.cache = False                              # the INSERT fails
    with pytest.raises(RuntimeError):
        operation.begin(db, "rollback", command="rollback", by="alice", phase="at its checks")
    assert server.locks == {}


def test_the_json_entries_read_back() -> None:
    """``dfr --json`` and status keep ``in_progress`` as ``as_json`` writes it (D8); a screen made
    from the document reads the same entries back."""
    fresh = operation.InProgress("rollback", command="rollback", by="alice", pid=1, host="h", session=7,
                                 phase="at its questions", since=NOW)
    pending = operation.InProgress("resync", session=8, written=False)
    document = [fresh.as_json(), pending.as_json(), {"kind": "nothing"}, "junk"]
    assert set(document[0]) == {"kind", "command", "by", "since", "phase", "pid", "host", "stale"}
    back = operation.entries(document)
    assert [e.kind for e in back] == ["rollback", "resync"]
    assert back[0].text(NOW) == fresh.text(NOW) and not back[1].written
    assert operation.entries(None) == []


def test_the_refusals_name_why() -> None:
    teardown = operation.InProgress("teardown", by="carol", phase="stopping replication", since=NOW)
    error = operation.refusal("rollback", teardown, why=operation.WHY[("rollback", "teardown")], now=NOW)
    assert error.what == ("rollback refused: dfr teardown by carol is in progress (since 10:04 UTC, "
                          "stopping replication); nothing changed")
    assert error.why == "the teardown drops _dfr_meta, where the rollback records its freeze"
    assert operation.WHY[("resync", "rollback")] == "a resync now would change tables the rollback is about to freeze"


def test_a_left_over_row_says_whether_it_changed_anything() -> None:
    """Batch B's review, B-UX-9: a row left over before any change says it changed nothing; after
    one, that it may have, and where to look (this screen: dfr's headline, status's verdict)."""
    left = operation.InProgress("rollback", by="alice", phase="at its questions", since=NOW, stale=True)
    for phase in operation.UNCHANGED:
        assert replace_phase(left, phase).text(NOW + timedelta(minutes=5)) == (
            f"dfr rollback by alice (10:04 UTC) ended without finishing; it was {phase} and changed nothing")
    for phase in ("rolling back", "finishing", "reloading", "stopping the resync", "saving the final reports",
                  "stopping replication", "dropping _dfr_meta"):
        assert replace_phase(left, phase).text(NOW).endswith(
            f"; it was {phase} and may have changed something (this screen shows what is left)")
    assert set(operation.UNCHANGED) | {"rolling back", "finishing", "reloading", "stopping the resync",
                                       "saving the final reports", "stopping replication",
                                       "dropping _dfr_meta"} == set(operation.PHASES)
    # No phase written: no claim either way.
    assert replace_phase(left, None).text(NOW) == "dfr rollback by alice (10:04 UTC) ended without finishing"


def replace_phase(entry: operation.InProgress, phase: object) -> operation.InProgress:
    from dataclasses import replace

    return replace(entry, phase=phase)


def test_one_in_progress_says_what_it_refuses_when_asked() -> None:
    """dfr and status show what a command in progress refuses (B-UX-1); a refusal's own lines do not."""
    rollback = operation.InProgress("rollback", by="alice", phase="at its questions", since=NOW)
    assert rollback.text(NOW) == "dfr rollback by alice since 10:04 UTC, at its questions"
    assert rollback.text(NOW, refusing=True) == ("dfr rollback by alice since 10:04 UTC, at its questions; a "
                                                 "rollback, resync or teardown is refused until it ends")
    resync = operation.InProgress("resync", by="carol", phase="reloading", since=NOW)
    assert resync.text(NOW, refusing=True).endswith("reloading; a resync is refused until it ends")
    pending = operation.InProgress("teardown", session=3, written=False)
    assert pending.text(NOW, refusing=True) == ("dfr teardown (its details are not written yet); a rollback, "
                                                "resync or teardown is refused until it ends")


def test_a_refusal_says_how_it_ends() -> None:
    """Batch B's review, B-R1 and B-UX-4: a holder at its question has changed nothing and holds
    the lock until its process ends: who can answer it, Ctrl-C there, or the process to stop; a
    later phase is let finish. ``dfr status`` stays the command; ``then`` the refused one."""
    asking = operation.InProgress("rollback", by="alice", pid=4242, host="ip-10-0-1-5", phase="at its questions",
                                  since=NOW)
    error = operation.refusal("rollback", asking, why=operation.own_lock_why(asking), now=NOW)
    assert error.action == ("it waits for an answer and has changed nothing: ask alice to answer it or press "
                            "Ctrl-C in its terminal, or stop pid 4242 on ip-10-0-1-5 once you know it was left "
                            "there (its lock ends with it); then see where it stands")
    assert [c.text for c in error.commands] == ["dfr status"] and error.then_commands == ()
    teardown = operation.InProgress("teardown", by="carol", phase="at its question", since=NOW)
    assert operation.way_out(teardown) == ("it waits for an answer and has changed nothing: ask carol to answer "
                                           "it or press Ctrl-C in its terminal; then see where it stands")
    later = operation.InProgress("teardown", by="carol", phase="stopping replication", since=NOW)
    error = operation.refusal("rollback", later, why="w", now=NOW, then_note="once it has finished, roll back",
                              then=(dfr("rollback"),))
    assert error.action == operation.FINISH_NOTE == "let it finish; see when it ends (it changes nothing)"
    assert error.then_note == "once it has finished, roll back" and [c.text for c in error.then_commands] == [
        "dfr rollback"]
    assert operation.way_out(operation.InProgress("rollback", written=False)) == operation.STATUS_NOTE


def test_blocking_names_the_command_the_matrix_refuses() -> None:
    """``dfr``'s step waits for the command in progress that would refuse it (B-UX-1, D4)."""
    rollback = operation.InProgress("rollback", by="alice", phase="at its questions", since=NOW)
    resync = operation.InProgress("resync", by="carol", phase="reloading", since=NOW)
    stale = operation.InProgress("teardown", by="dave", phase="stopping replication", since=NOW, stale=True)
    other = "/home/ops/rehearsal.yaml"
    for command in (dfr("rollback"), dfr("rollback", "--apply"), dfr("rollback", "--apply", "--json"),
                    dfr("teardown"), dfr("admin", "resync", "--all"), program_command(other, "rollback"),
                    program_command(other, "admin", "resync", "--all")):
        assert operation.blocking(command, [rollback]) is rollback, command.text
    for command in (dfr("rollback", "--dry-run"), dfr("rollback", "--json"), dfr("status"), dfr("run"),
                    dfr("admin", "dlq", "list"), program_command(other, "status")):
        assert operation.blocking(command, [rollback]) is None, command.text
    # A resync refuses only another resync; a stale row refuses nothing.
    assert operation.blocking(dfr("rollback"), [resync]) is None
    assert operation.blocking(dfr("admin", "resync", "--all"), [resync]) is resync
    assert operation.blocking(dfr("teardown"), [stale]) is None
