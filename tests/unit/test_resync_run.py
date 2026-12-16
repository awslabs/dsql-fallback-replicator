# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The newest resync's record, and where it is: running, its done tables, the table it is
reloading, and the tables an interrupted resync left half-reloaded."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import pytest

from dsql_fallback_replicator.meta import resync_run, snapshot_progress
from dsql_fallback_replicator.meta.snapshot_progress import DELETE, DONE, UPSERT

from .test_snapshot_progress import NOW, SqliteDb

TABLES = ("app.a", "app.b", "app.c")
UNIT = "dsql-fallback-replicator-resync"


@pytest.fixture
def db() -> Any:
    return SqliteDb()


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[datetime]:
    times = [NOW]
    monkeypatch.setattr(resync_run, "_now", lambda: times[0])
    return times


def begin(db: Any, run_id: str = "r1", unit: Any = UNIT) -> resync_run.ResyncRun:
    return resync_run.begin(db, run_id=run_id, by="ssm-user", tables=TABLES,
                            estimates={"app.a": 10, "app.b": 4_000_000, "app.c": 0}, unit=unit)


def test_begin_end_and_current(db: Any, clock: list[datetime]) -> None:
    assert resync_run.current(db) is None
    run = begin(db)
    assert db.commits == 1
    assert run == resync_run.current(db)
    assert (run.run_id, run.by, run.started_at, run.tables, run.unit) == ("r1", "ssm-user", NOW, TABLES, UNIT)
    assert dict(run.estimates) == {"app.a": 10, "app.b": 4_000_000, "app.c": 0}
    assert (run.finished_at, run.result) == (None, None)
    clock[0] = NOW + timedelta(minutes=28)
    resync_run.end(db, "r1", result="done")
    ended = resync_run.current(db)
    assert ended is not None and (ended.finished_at, ended.result) == (NOW + timedelta(minutes=28), "done")
    # Ending again, or another run's end, changes nothing.
    clock[0] = NOW + timedelta(hours=1)
    resync_run.end(db, "r1", result="stopped: interrupted")
    resync_run.end(db, "r0", result="done")
    assert resync_run.current(db) == ended


def test_a_new_resync_replaces_the_record(db: Any, clock: list[datetime]) -> None:
    begin(db, "r1")
    clock[0] = NOW + timedelta(hours=1)
    begin(db, "r2", unit=None)
    run = resync_run.current(db)
    assert run is not None and (run.run_id, run.unit, run.started_at) == ("r2", None, NOW + timedelta(hours=1))
    resync_run.end(db, "r1", result="done")       # the older one's end leaves the newer one running
    assert resync_run.current(db) == run


def _rows(db: Any, run_id: str, *, done: tuple[str, ...] = (), working: tuple[str, ...] = ()) -> None:
    for key in done:
        snapshot_progress.start(db, key, run_id=run_id, by="ssm-user", fingerprint="fp")
        snapshot_progress.advance(db, key, phase=DONE, cursor=None, upserted=10)
    for key in working:
        snapshot_progress.start(db, key, run_id=run_id, by="ssm-user", fingerprint="fp")
        snapshot_progress.advance(db, key, phase=UPSERT, cursor=["1204331"], upserted=1_204_331)


def test_nothing_recorded(db: Any) -> None:
    state = resync_run.state(db, now=NOW)
    assert state == resync_run.ResyncState(None, False, (), None, ())
    assert resync_run.status_block(state) == {
        "running": False, "run_id": None, "by": None, "started_at": None, "tables": [], "done": [],
        "current": None, "unfinished": [], "finished_at": None, "result": None}


def test_running_by_the_unit(db: Any, clock: list[datetime]) -> None:
    begin(db)
    _rows(db, "r1", done=("app.a",), working=("app.b",))
    later = NOW + timedelta(hours=1)               # nothing moved for an hour: a long chunk
    state = resync_run.state(db, now=later, unit_active=True)
    assert state.running and state.done == ("app.a",)
    assert state.current is not None and state.current.table_key == "app.b"
    assert state.unfinished == ()                  # app.b is the running resync's work
    assert state.reloading == frozenset({"app.b", "app.c"})
    # The unit stopped: a run with a unit runs only while the unit is active, moved or not.
    stopped = resync_run.state(db, now=NOW + timedelta(seconds=10), unit_active=False)
    assert not stopped.running and stopped.current is None and stopped.reloading == frozenset()
    assert [p.table_key for p in stopped.unfinished] == ["app.b"]


def test_running_in_the_foreground_while_a_row_moved_in_five_minutes(db: Any, clock: list[datetime]) -> None:
    begin(db, unit=None)
    db.clock = NOW + timedelta(minutes=20)
    _rows(db, "r1", working=("app.a",))
    assert resync_run.state(db, now=NOW + timedelta(minutes=24)).running
    assert resync_run.state(db, now=NOW + timedelta(minutes=24), unit_active=False).running   # no unit to ask
    killed = resync_run.state(db, now=NOW + timedelta(minutes=26))
    assert not killed.running and [p.table_key for p in killed.unfinished] == ["app.a"]


def test_a_resync_that_just_began_runs_before_its_first_row(db: Any, clock: list[datetime]) -> None:
    begin(db, unit=None)
    assert resync_run.state(db, now=NOW + timedelta(minutes=2)).running
    assert resync_run.state(db, now=NOW + timedelta(minutes=2)).current is None
    assert not resync_run.state(db, now=NOW + timedelta(minutes=6)).running


def test_a_finished_resync_does_not_run(db: Any, clock: list[datetime]) -> None:
    begin(db)
    _rows(db, "r1", done=TABLES)
    resync_run.end(db, "r1", result="done")
    state = resync_run.state(db, now=NOW, unit_active=True)
    assert not state.running and state.done == TABLES and state.unfinished == ()


def test_an_interrupted_resync_leaves_its_rows_unfinished(db: Any, clock: list[datetime]) -> None:
    """Rows of an older resync, a legacy one included, are leftovers whatever runs now, unless
    the running resync is about to reload their tables."""
    snapshot_progress.start(db, "app.legacy")
    _rows(db, "r0", working=("app.b", "app.old"))
    begin(db, "r1")
    _rows(db, "r1", working=("app.a",))
    state = resync_run.state(db, now=NOW, unit_active=True)
    assert state.running and state.current is not None and state.current.table_key == "app.a"
    assert [p.table_key for p in state.unfinished] == ["app.legacy", "app.old"]
    idle = resync_run.state(db, now=NOW, unit_active=False)
    assert [p.table_key for p in idle.unfinished] == ["app.a", "app.b", "app.legacy", "app.old"]
    assert idle.done == ()


def test_the_done_tables_are_this_runs(db: Any, clock: list[datetime]) -> None:
    _rows(db, "r0", done=("app.c",))
    begin(db, "r1")
    _rows(db, "r1", done=("app.a",))
    assert resync_run.state(db, now=NOW, unit_active=True).done == ("app.a",)


def test_the_status_block(db: Any, clock: list[datetime]) -> None:
    begin(db)
    _rows(db, "r1", done=("app.a",), working=("app.b",))
    snapshot_progress.start(db, "app.x", run_id="r0", by="ops", fingerprint="fp")
    state = resync_run.state(db, now=NOW, unit_active=True)
    assert resync_run.status_block(state) == {
        "running": True, "run_id": "r1", "by": "ssm-user", "started_at": NOW.isoformat(),
        "tables": list(TABLES), "done": ["app.a"],
        "current": {"table": "app.b", "phase": UPSERT, "rows": 1_204_331, "estimate": 4_000_000},
        "unfinished": [{"table": "app.x", "phase": DELETE, "since": NOW.isoformat(), "rows": 0}],
        "finished_at": None, "result": None}


# --------------------------------------------------------------------------- by its lock (rank 2 (2) of batch B)


class Locked(SqliteDb):
    """The records in SQLite, who holds each lock on a ``lock_fakes`` server (``pg_locks``)."""

    def __init__(self, server: Any) -> None:
        super().__init__()
        self.server = server
        self.session = server.session()

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        if "pg_locks" in sql:
            return self.session.fetchall(sql, params)
        return super().fetchall(sql, params)


def test_a_resync_that_names_its_session_runs_exactly_while_its_lock_is_held(clock: list[datetime]) -> None:
    from dsql_fallback_replicator.meta import operation

    from .lock_fakes import Server

    server = Server()
    db = Locked(server)
    mine = server.session()
    assert mine.fetchone(operation.lock_sql(mine, "resync")) == (1,)
    run = resync_run.begin(db, run_id="r1", by="ssm-user", tables=TABLES, estimates={}, unit=UNIT, session=mine.id)
    assert run.session == mine.id and resync_run.current(db) == run
    # Held: running, whatever the unit says and however long since a row moved.
    assert resync_run.state(db, now=NOW + timedelta(hours=1), unit_active=False).running
    # The caller's own session (a resync about to begin holds it already): not another one running.
    assert not resync_run.state(db, now=NOW, unit_active=True, own_session=mine.id).running
    # Another session holds it (the next resync, its record not written yet): this one is not running.
    mine.die()
    other = server.session()
    assert other.fetchone(operation.lock_sql(other, "resync")) == (1,)
    assert not resync_run.state(db, now=NOW + timedelta(seconds=30), unit_active=True).running
    # Killed: the lock went with it; not running though it began a moment ago.
    other.die()
    assert not resync_run.state(db, now=NOW + timedelta(seconds=30)).running


def test_a_record_without_a_session_or_a_server_that_cannot_say_keeps_the_rules_before(
        db: Any, clock: list[datetime]) -> None:
    """An earlier version's record (no session), or a lock query that fails: the unit, else the
    rows that moved, as before."""
    begin(db, unit=None)
    assert resync_run.state(db, now=NOW + timedelta(minutes=2)).running
    assert not resync_run.state(db, now=NOW + timedelta(minutes=6)).running
    # SqliteDb has no pg_locks: the session's lock cannot be read; the rows decide.
    resync_run.begin(db, run_id="r2", by="ssm-user", tables=TABLES, estimates={}, unit=None, session=7)
    assert resync_run.state(db, now=NOW + timedelta(minutes=2)).running
    assert not resync_run.state(db, now=NOW + timedelta(minutes=6)).running


def test_the_session_reads_back_and_is_left_out_when_none(db: Any, clock: list[datetime]) -> None:
    import json

    begin(db)
    stored = json.loads(db.fetchone("SELECT value_json FROM _dfr_meta.status_cache WHERE cache_key = 'resync'")[0])
    assert "session" not in stored
    resync_run.begin(db, run_id="r2", by="ssm-user", tables=TABLES, estimates={}, unit=None, session=4242)
    run = resync_run.current(db)
    assert run is not None and run.session == 4242
    resync_run.end(db, "r2", result="done")
    ended = resync_run.current(db)
    assert ended is not None and ended.session == 4242 and ended.result == "done"
    assert resync_run._session("12") == 12 and resync_run._session(True) is None
    assert resync_run._session("x") is None and resync_run._session(1.5) is None


def _progress(table: str, rows: int, seconds: float, *, done: bool = False, run_id: str = "r1") -> Any:
    from dsql_fallback_replicator.meta.snapshot_progress import Progress

    end = NOW + timedelta(seconds=seconds)
    return Progress(table, DONE if done else UPSERT, None, rows, 0, NOW, end, end if done else None, run_id)


def test_the_time_left_counts_the_copies_only_and_waits_for_enough_of_them() -> None:
    """other6 (batch D's D22): the rate is the rows copied over the seconds each table's copy took,
    never the time between tables; none before 60 seconds and 10,000 rows, for a resync that does
    not run, or while a table left has no estimate. Another run's rows do not count."""
    run = resync_run.ResyncRun("r1", "ssm-user", NOW, TABLES, {"app.a": 40_000, "app.b": 4_000_000, "app.c": 0},
                               None, None, None)
    rows = [_progress("app.a", 40_000, 20, done=True), _progress("app.b", 80_000, 40),
            _progress("app.c", 9_999_999, 500, run_id="r0")]
    running = resync_run.ResyncState(run, True, ("app.a",), rows[1], ())
    # 120,000 rows in 60 active seconds: 3,920,000 rows left take 1,960 seconds.
    assert resync_run.eta_seconds(running, rows) == 1_960
    assert resync_run.eta_seconds(running, rows[:1]) is None                  # 20 seconds only
    assert resync_run.eta_seconds(resync_run.ResyncState(run, False, (), None, ()), rows) is None
    unknown = resync_run.ResyncRun("r1", "ssm-user", NOW, TABLES, {"app.a": 40_000, "app.b": 4_000_000}, None,
                                   None, None)
    assert resync_run.eta_seconds(resync_run.ResyncState(unknown, True, (), rows[1], ()), rows) is None
