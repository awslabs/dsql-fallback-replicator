# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Resumable snapshot progress ``_dfr_meta.snapshot_progress`` (requirement 12-3; design §12).

One row per table, updated in the same transaction as the chunk it describes (12-6-2), so a
resumed snapshot neither skips nor repeats a committed chunk. ``phase`` is ``delete`` (removing
target rows DSQL no longer has, in target key order; it frees the UNIQUE values of those rows
before DSQL's rows need them), then ``upsert`` (copying DSQL rows in DSQL key order), then
``done``.

``cursor_json`` holds, besides the last key of the phase, whose the row is:
``{"run": <the resync's run id>, "by": <operator>, "fp": <the table's mapping fingerprint>,
"order": "delete-first", "cursor": <the last key> | null}``. A row written before that form (a
plain list or null, in the order upsert then delete) still reads: ``Progress.legacy`` is true,
and ``resume_blockers`` never resumes it. ``start`` without a run id writes that older form, for
the snapshot code that does not pass one yet.

A row is resumed only while that is still correct (``resume_blockers``): run must have kept
replicating without a gap since the row started, and the table must still be mapped the same way.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from ..target.db import TargetDb, as_utc

UPSERT, DELETE, DONE = "upsert", "delete", "done"
ORDER = "delete-first"
RESUME_DAYS = 7

_COLUMNS = "table_key, phase, cursor_json, rows_upserted, rows_deleted, started_at, updated_at, completed_at"


@dataclass(frozen=True)
class Progress:
    table_key: str
    phase: str
    cursor: Optional[Any]
    rows_upserted: int
    rows_deleted: int
    started_at: datetime
    updated_at: datetime
    completed_at: Optional[datetime]
    run_id: Optional[str] = None        # None for a row written before the run id (a plain cursor)
    by: Optional[str] = None
    fingerprint: Optional[str] = None

    @property
    def legacy(self) -> bool:
        """Written before the delete-first order: it carries no run id."""
        return self.run_id is None

    @property
    def finished(self) -> bool:
        return self.phase == DONE


def _text(value: Any) -> Optional[str]:
    return None if value is None else str(value)


def _decode(text: Optional[str]) -> tuple[Optional[Any], Optional[str], Optional[str], Optional[str]]:
    """``cursor_json`` as (cursor, run id, by, fingerprint)."""
    value = json.loads(text) if text else None
    if isinstance(value, dict) and value.get("order") == ORDER:
        # The cursor is always the inner one; a row of this form without a run id reads as legacy
        # (never resumed) rather than handing the whole document over as a cursor.
        run = value.get("run")
        return value.get("cursor"), (str(run) if run else None), _text(value.get("by")), _text(value.get("fp"))
    return value, None, None, None


def _encode(cursor: Optional[Any], run_id: Optional[str], by: Optional[str],
            fingerprint: Optional[str]) -> Optional[str]:
    if run_id is None:
        return json.dumps(cursor) if cursor is not None else None
    return json.dumps({"run": run_id, "by": by, "fp": fingerprint, "order": ORDER, "cursor": cursor})


def _progress(row: tuple[Any, ...]) -> Progress:
    cursor, run_id, by, fingerprint = _decode(row[2])
    return Progress(row[0], row[1], cursor, int(row[3]), int(row[4]),
                    as_utc(row[5]), as_utc(row[6]), as_utc(row[7]),  # type: ignore[arg-type]
                    run_id, by, fingerprint)


def load(db: TargetDb, table_key: str) -> Optional[Progress]:
    row = db.fetchone(f"SELECT {_COLUMNS} FROM {db.dialect.meta('snapshot_progress')} WHERE table_key = %s",
                      (table_key,))
    return None if row is None else _progress(row)


def start(db: TargetDb, table_key: str, *, run_id: Optional[str] = None, by: Optional[str] = None,
          fingerprint: Optional[str] = None) -> None:
    """A fresh snapshot of the table. With a run id: the delete-first form, phase delete. Without
    one: the older form, phase upsert and a plain cursor. The caller commits."""
    if run_id is not None and not run_id:
        # An empty id would write the delete-first order under a row that reads as legacy.
        raise ValueError("a resync's run id must not be empty")
    d = db.dialect
    table = d.meta("snapshot_progress")
    phase = UPSERT if run_id is None else DELETE
    cursor_json = _encode(None, run_id, by, fingerprint)
    if d.is_mysql:
        db.execute(f"INSERT INTO {table} ({_COLUMNS}) VALUES (%s, %s, %s, 0, 0, {d.now}, {d.now}, NULL) AS new "
                   "ON DUPLICATE KEY UPDATE phase = new.phase, cursor_json = new.cursor_json, rows_upserted = 0, "
                   "rows_deleted = 0, started_at = new.started_at, updated_at = new.updated_at, completed_at = NULL",
                   (table_key, phase, cursor_json))
    else:
        db.execute(f"INSERT INTO {table} ({_COLUMNS}) VALUES (%s, %s, %s, 0, 0, now(), now(), NULL) "
                   "ON CONFLICT (table_key) DO UPDATE SET phase = EXCLUDED.phase, cursor_json = EXCLUDED.cursor_json, "
                   "rows_upserted = 0, rows_deleted = 0, started_at = EXCLUDED.started_at, "
                   "updated_at = EXCLUDED.updated_at, completed_at = NULL", (table_key, phase, cursor_json))


def advance(db: TargetDb, table_key: str, *, phase: str, cursor: Optional[Any], meta: Optional[Progress] = None,
            upserted: int = 0, deleted: int = 0) -> None:
    """Inside the chunk's transaction. Keeps the row's run id, operator and fingerprint: from
    ``meta`` (the row as loaded) when given, else read from the row first."""
    d = db.dialect
    table = d.meta("snapshot_progress")
    if meta is None:
        found = db.fetchone(f"SELECT cursor_json FROM {table} WHERE table_key = %s", (table_key,))
        if found is None:
            raise RuntimeError(f"snapshot progress for {table_key} is missing")
        _, run_id, by, fingerprint = _decode(found[0])
    else:
        run_id, by, fingerprint = meta.run_id, meta.by, meta.fingerprint
    completed = d.now if phase == DONE else "NULL"
    changed = db.execute(
        f"UPDATE {table} SET phase = %s, cursor_json = %s, rows_upserted = rows_upserted + %s, "
        f"rows_deleted = rows_deleted + %s, updated_at = {d.now}, completed_at = {completed} WHERE table_key = %s",
        (phase, _encode(cursor, run_id, by, fingerprint), upserted, deleted, table_key))
    if changed != 1:
        raise RuntimeError(f"snapshot progress for {table_key} is missing")


def all_progress(db: TargetDb) -> list[Progress]:
    rows = db.fetchall(f"SELECT {_COLUMNS} FROM {db.dialect.meta('snapshot_progress')} ORDER BY table_key")
    return [_progress(row) for row in rows]


def unfinished(db: TargetDb) -> list[Progress]:
    """The rows still in the delete or upsert phase."""
    rows = db.fetchall(f"SELECT {_COLUMNS} FROM {db.dialect.meta('snapshot_progress')} "
                       "WHERE phase IN (%s, %s) ORDER BY table_key", (DELETE, UPSERT))
    return [_progress(row) for row in rows]


def _at(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def resume_blockers(progress: Progress, *, fingerprint: str, reset_at: Optional[datetime],
                    frozen_at: Optional[datetime], unfrozen_at: Optional[datetime],
                    now: datetime) -> list[str]:
    """Why the unfinished row must not be resumed, in operator words; [] when it may be.

    Resuming is correct only while run kept replicating without a gap since the row started,
    and while the table is mapped (its key included) as it was. A checkpoint reset, the rollback
    freeze and the unfreeze each break the first; the fingerprint says the second. A row not
    moved for more than ``RESUME_DAYS`` days is started over too. A row of an earlier version
    gives that reason alone: it has no fingerprint to compare."""
    if progress.legacy:
        return ["it was written by an earlier version"]
    reasons = []
    if progress.fingerprint != fingerprint:
        reasons.append("the table's mapping or key changed since")
    age = now - progress.updated_at
    if age > timedelta(days=RESUME_DAYS):
        reasons.append(f"it is {age.days} days old")
    started = progress.started_at
    if reset_at is not None and reset_at > started:
        reasons.append(f"a checkpoint reset at {_at(reset_at)} happened since")
    if frozen_at is not None and frozen_at > started:
        reasons.append(f"the rollback freeze at {_at(frozen_at)}")
    if unfrozen_at is not None and unfrozen_at > started:
        reasons.append(f"the unfreeze at {_at(unfrozen_at)}")
    return reasons
