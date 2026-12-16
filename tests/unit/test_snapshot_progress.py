# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The progress row of a resync: its delete-first form with the run, the operator and the
fingerprint, the older plain form still read as legacy, and when a row may be resumed.

``SqliteDb`` runs the PostgreSQL statements of the reload records on an in-memory SQLite with a
``_dfr_meta`` schema and a ``now()`` the test sets; the other reload-record tests use it too.
``tests/integration/test_reload_records.py`` runs the same SQL on PostgreSQL and MySQL.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.meta import snapshot_progress
from dsql_fallback_replicator.meta.snapshot_progress import DELETE, DONE, UPSERT, Progress, resume_blockers
from dsql_fallback_replicator.target.dialect import POSTGRESQL

NOW = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)

sqlite3.register_converter("timestamptz", lambda raw: datetime.fromisoformat(raw.decode()))

_TABLES = (
    """CREATE TABLE _dfr_meta.status_cache (cache_key text PRIMARY KEY, value_json text NOT NULL,
       updated_at timestamptz NOT NULL)""",
    """CREATE TABLE _dfr_meta.snapshot_progress (table_key text PRIMARY KEY, phase text NOT NULL, cursor_json text,
       rows_upserted bigint NOT NULL DEFAULT 0, rows_deleted bigint NOT NULL DEFAULT 0,
       started_at timestamptz NOT NULL, updated_at timestamptz NOT NULL, completed_at timestamptz)""",
    """CREATE TABLE _dfr_meta.verify_log (table_key text PRIMARY KEY, last_match_at timestamptz,
       last_match_ts_ns bigint, last_mismatch_at timestamptz, mismatch_detail text)""",
    """CREATE TABLE _dfr_meta.dlq (id INTEGER PRIMARY KEY, shard_id text, raw_json text NOT NULL,
       status text NOT NULL DEFAULT 'pending')""",
)


class SqliteDb:
    """Enough of ``TargetDb`` for the reload records, with the PostgreSQL dialect."""

    dialect = POSTGRESQL

    def __init__(self, now: datetime = NOW) -> None:
        self.clock = now
        self.commits = 0
        self.conn = sqlite3.connect(":memory:", detect_types=sqlite3.PARSE_DECLTYPES)
        self.conn.execute("ATTACH DATABASE ':memory:' AS _dfr_meta")
        self.conn.create_function("now", 0, lambda: self.clock.isoformat())
        for ddl in _TABLES:
            self.conn.execute(ddl)

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        return self.conn.execute(sql.replace("%s", "?"), tuple(params)).rowcount

    def fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[tuple[Any, ...]]:
        return self.conn.execute(sql.replace("%s", "?"), tuple(params)).fetchall()

    def fetchone(self, sql: str, params: Sequence[Any] = ()) -> Optional[tuple[Any, ...]]:
        return self.conn.execute(sql.replace("%s", "?"), tuple(params)).fetchone()

    def commit(self) -> None:
        self.commits += 1
        self.conn.commit()

    def rollback(self) -> None:
        self.conn.rollback()

    def raw_cursor(self, table_key: str) -> Optional[str]:
        row = self.fetchone("SELECT cursor_json FROM _dfr_meta.snapshot_progress WHERE table_key = %s", (table_key,))
        assert row is not None
        return row[0]


@pytest.fixture
def db() -> Any:
    return SqliteDb()


def _row(db: SqliteDb, table_key: str = "app.orders") -> Progress:
    progress = snapshot_progress.load(db, table_key)
    assert progress is not None
    return progress


def test_a_resync_row_starts_in_the_delete_phase_with_its_run(db: SqliteDb) -> None:
    snapshot_progress.start(db, "app.orders", run_id="r1", by="ssm-user", fingerprint="0123abcd0123abcd")
    progress = _row(db)
    assert (progress.phase, progress.cursor, progress.rows_upserted, progress.rows_deleted) == (DELETE, None, 0, 0)
    assert (progress.run_id, progress.by, progress.fingerprint) == ("r1", "ssm-user", "0123abcd0123abcd")
    assert not progress.legacy
    assert progress.started_at == progress.updated_at == NOW and progress.completed_at is None
    assert json.loads(db.raw_cursor("app.orders") or "") == {
        "run": "r1", "by": "ssm-user", "fp": "0123abcd0123abcd", "order": "delete-first", "cursor": None}


def test_advance_keeps_the_run_with_or_without_the_loaded_row(db: SqliteDb) -> None:
    snapshot_progress.start(db, "app.orders", run_id="r1", by="ssm-user", fingerprint="fp1")
    db.clock = NOW + timedelta(minutes=1)
    snapshot_progress.advance(db, "app.orders", phase=DELETE, cursor=[["int", "7"]], deleted=3)
    progress = _row(db)
    assert (progress.phase, progress.cursor, progress.rows_deleted) == (DELETE, [["int", "7"]], 3)
    assert (progress.run_id, progress.by, progress.fingerprint) == ("r1", "ssm-user", "fp1")
    assert progress.updated_at == NOW + timedelta(minutes=1)
    snapshot_progress.advance(db, "app.orders", phase=UPSERT, cursor=["500"], meta=progress, upserted=5000)
    progress = _row(db)
    assert (progress.phase, progress.cursor, progress.rows_upserted) == (UPSERT, ["500"], 5000)
    assert (progress.rows_deleted, progress.run_id) == (3, "r1")
    db.clock = NOW + timedelta(minutes=2)
    snapshot_progress.advance(db, "app.orders", phase=DONE, cursor=None, meta=progress, upserted=10)
    progress = _row(db)
    assert progress.finished and progress.completed_at == NOW + timedelta(minutes=2)
    assert (progress.cursor, progress.run_id, progress.fingerprint, progress.rows_upserted) == (None, "r1", "fp1", 5010)


def test_without_a_run_id_the_row_is_the_older_form(db: SqliteDb) -> None:
    """The snapshot code that does not pass a run id yet writes what it wrote before."""
    snapshot_progress.start(db, "app.orders")
    assert db.raw_cursor("app.orders") is None
    progress = _row(db)
    assert (progress.phase, progress.legacy, progress.run_id) == (UPSERT, True, None)
    snapshot_progress.advance(db, "app.orders", phase=UPSERT, cursor=["42"], upserted=1)
    assert db.raw_cursor("app.orders") == '["42"]'
    assert _row(db).cursor == ["42"] and _row(db).legacy


def test_a_plain_list_written_before_reads_as_legacy(db: SqliteDb) -> None:
    db.execute("INSERT INTO _dfr_meta.snapshot_progress VALUES (%s, %s, %s, 10, 0, %s, %s, NULL)",
               ("app.orders", UPSERT, '["10"]', NOW.isoformat(), NOW.isoformat()))
    progress = _row(db)
    assert progress.legacy and progress.cursor == ["10"]
    assert (progress.run_id, progress.by, progress.fingerprint) == (None, None, None)


def test_starting_again_replaces_the_row(db: SqliteDb) -> None:
    snapshot_progress.start(db, "app.orders")
    snapshot_progress.advance(db, "app.orders", phase=UPSERT, cursor=["9"], upserted=9)
    db.clock = NOW + timedelta(hours=1)
    snapshot_progress.start(db, "app.orders", run_id="r2", by="ops", fingerprint="fp2")
    progress = _row(db)
    assert (progress.phase, progress.cursor, progress.rows_upserted, progress.run_id) == (DELETE, None, 0, "r2")
    assert progress.started_at == NOW + timedelta(hours=1)


def test_an_empty_run_id_is_refused(db: SqliteDb) -> None:
    with pytest.raises(ValueError, match="run id"):
        snapshot_progress.start(db, "app.orders", run_id="", by="ops", fingerprint="fp")
    assert snapshot_progress.load(db, "app.orders") is None


def test_a_delete_first_row_without_its_run_id_reads_as_legacy_with_its_own_cursor(db: SqliteDb) -> None:
    """Never the whole document as a cursor: the snapshot code would read DSQL from it."""
    document = json.dumps({"run": None, "by": "ops", "fp": "fp", "order": "delete-first", "cursor": ["7"]})
    db.execute("INSERT INTO _dfr_meta.snapshot_progress VALUES (%s, %s, %s, 0, 0, %s, %s, NULL)",
               ("app.orders", DELETE, document, NOW.isoformat(), NOW.isoformat()))
    progress = _row(db)
    assert progress.cursor == ["7"] and progress.legacy
    assert _blockers(progress) == ["it was written by an earlier version"]


def test_advance_on_a_missing_row_fails(db: SqliteDb) -> None:
    with pytest.raises(RuntimeError, match="app.gone is missing"):
        snapshot_progress.advance(db, "app.gone", phase=DELETE, cursor=None)


def test_unfinished_lists_the_rows_in_either_phase(db: SqliteDb) -> None:
    for key in ("app.a", "app.b", "app.c"):
        snapshot_progress.start(db, key, run_id="r1", by="ops", fingerprint="fp")
    snapshot_progress.advance(db, "app.b", phase=UPSERT, cursor=None)
    snapshot_progress.advance(db, "app.c", phase=DONE, cursor=None)
    snapshot_progress.start(db, "app.d")
    assert [(p.table_key, p.phase) for p in snapshot_progress.unfinished(db)] == [
        ("app.a", DELETE), ("app.b", UPSERT), ("app.d", UPSERT)]
    assert [p.table_key for p in snapshot_progress.all_progress(db)] == ["app.a", "app.b", "app.c", "app.d"]


# ---------------------------------------------------------------------------------- resume_blockers


def _progress(**changes: Any) -> Progress:
    values: dict[str, Any] = dict(table_key="app.orders", phase=UPSERT, cursor=["500"], rows_upserted=500,
                                  rows_deleted=0, started_at=NOW - timedelta(hours=2),
                                  updated_at=NOW - timedelta(hours=1), completed_at=None, run_id="r1", by="ops",
                                  fingerprint="fp1")
    values.update(changes)
    return Progress(**values)


def _blockers(progress: Progress, **times: Any) -> list[str]:
    values: dict[str, Any] = dict(fingerprint="fp1", reset_at=None, frozen_at=None, unfrozen_at=None, now=NOW)
    values.update(times)
    return resume_blockers(progress, **values)


def test_a_fresh_row_may_be_resumed() -> None:
    assert _blockers(_progress()) == []
    # Events before the row started do not matter.
    before = NOW - timedelta(days=1)
    assert _blockers(_progress(), reset_at=before, frozen_at=before, unfrozen_at=before) == []
    assert _blockers(_progress(updated_at=NOW - timedelta(days=7))) == []


def test_each_reason_a_row_is_started_over() -> None:
    after = datetime(2026, 12, 2, 11, 10, tzinfo=timezone.utc)
    assert _blockers(_progress(run_id=None, by=None, fingerprint=None)) == ["it was written by an earlier version"]
    assert _blockers(_progress(), fingerprint="fp2") == ["the table's mapping or key changed since"]
    assert _blockers(_progress(updated_at=NOW - timedelta(days=9, hours=1))) == ["it is 9 days old"]
    assert _blockers(_progress(), reset_at=after) == ["a checkpoint reset at 2026-12-02 11:10 UTC happened since"]
    assert _blockers(_progress(), frozen_at=after) == ["the rollback freeze at 2026-12-02 11:10 UTC"]
    assert _blockers(_progress(), unfrozen_at=after) == ["the unfreeze at 2026-12-02 11:10 UTC"]


def test_every_reason_that_holds_is_given() -> None:
    after = NOW - timedelta(minutes=30)
    assert _blockers(_progress(), fingerprint="fp2", frozen_at=after, unfrozen_at=after + timedelta(minutes=5)) == [
        "the table's mapping or key changed since", "the rollback freeze at 2026-12-02 11:30 UTC",
        "the unfreeze at 2026-12-02 11:35 UTC"]


def test_a_legacy_row_gives_that_reason_alone() -> None:
    """It has no fingerprint, so a changed mapping would be a guess."""
    legacy = _progress(run_id=None, by=None, fingerprint=None)
    assert _blockers(legacy, reset_at=NOW - timedelta(minutes=1)) == ["it was written by an earlier version"]
