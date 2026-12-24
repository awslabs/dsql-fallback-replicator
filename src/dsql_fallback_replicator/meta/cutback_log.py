# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``_dfr_meta.cutback_log``: every rollback apply, dry run and unfreeze (requirements 18-9, 18-16,
18-17; design §11).

An ``apply`` row is written before anything changes and finished at the end, so an interrupted
apply leaves a row without ``finished_at``. Dry runs and unfreezes are written once, finished, in
one statement (``record``): a dry run's row is the only write it makes (S44).

A dry run's kind is ``dry_run``; the releases before it wrote ``drill`` for the same rehearsal,
and such a row still counts as one (S45: no migration, the column holds 16 characters).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from ..target.db import TargetDb, as_utc

APPLY, DRY_RUN, UNFREEZE = "apply", "dry_run", "unfreeze"
# The dry run's kind before S45: an old row still counts as a dry run (last_dry_run_at).
_OLD_DRY_RUN = "drill"


@dataclass(frozen=True)
class Entry:
    id: int
    kind: str
    started_at: datetime
    finished_at: Optional[datetime]
    report: dict[str, Any]
    actions: Optional[list[Any]]


def _json(value: Any) -> str:
    return json.dumps(value, default=str)


def start(db: TargetDb, kind: str, report: dict[str, Any]) -> int:
    """Insert an unfinished row and commit it. Returns its id."""
    d = db.dialect
    table = d.meta("cutback_log")
    if d.is_mysql:
        db.execute(f"INSERT INTO {table} (kind, started_at, report_json) VALUES (%s, {d.now}, %s)",
                   (kind, _json(report)))
        row = db.fetchone("SELECT LAST_INSERT_ID()")
    else:
        row = db.fetchone(f"INSERT INTO {table} (kind, started_at, report_json) VALUES (%s, {d.now}, %s) "
                          "RETURNING id", (kind, _json(report)))
    db.commit()
    assert row is not None
    return int(row[0])


def finish(db: TargetDb, entry_id: int, report: dict[str, Any], actions: Optional[list[Any]] = None) -> None:
    d = db.dialect
    db.execute(f"UPDATE {d.meta('cutback_log')} SET finished_at = {d.now}, report_json = %s, actions_json = %s "
               "WHERE id = %s", (_json(report), _json(actions) if actions is not None else None, entry_id))
    db.commit()


def update(db: TargetDb, entry_id: int, report: dict[str, Any], actions: list[Any]) -> None:
    """Record progress without finishing (an apply step failed)."""
    d = db.dialect
    db.execute(f"UPDATE {d.meta('cutback_log')} SET report_json = %s, actions_json = %s WHERE id = %s",
               (_json(report), _json(actions), entry_id))
    db.commit()


def record(db: TargetDb, kind: str, report: dict[str, Any], actions: Optional[list[Any]] = None, *,
           commit: bool = True) -> int:
    """A finished row in one INSERT, and its commit (``commit`` False: left to the caller's
    transaction, which it belongs to). Returns its id."""
    d = db.dialect
    table = d.meta("cutback_log")
    values = (kind, _json(report), _json(actions) if actions is not None else None)
    insert = (f"INSERT INTO {table} (kind, started_at, finished_at, report_json, actions_json) "
              f"VALUES (%s, {d.now}, {d.now}, %s, %s)")
    if d.is_mysql:
        db.execute(insert, values)
        row = db.fetchone("SELECT LAST_INSERT_ID()")
    else:
        row = db.fetchone(insert + " RETURNING id", values)
    if commit:
        db.commit()
    assert row is not None
    return int(row[0])


def last(db: TargetDb, kind: str, *, finished: bool = True) -> Optional[Entry]:
    d = db.dialect
    done = " AND finished_at IS NOT NULL" if finished else ""
    row = db.fetchone("SELECT id, kind, started_at, finished_at, report_json, actions_json "
                      f"FROM {d.meta('cutback_log')} WHERE kind = %s{done} ORDER BY id DESC LIMIT 1", (kind,))
    if row is None:
        return None
    return Entry(int(row[0]), str(row[1]), as_utc(row[2]), as_utc(row[3]),  # type: ignore[arg-type]
                 json.loads(row[4]), json.loads(row[5]) if row[5] else None)


def last_apply_times(db: TargetDb) -> Optional[tuple[datetime, Optional[datetime]]]:
    """When the newest apply started and finished (None while unfinished: a step after the
    freeze failed, or it is running now), without its report. None if there has been none."""
    row = db.fetchone(f"SELECT started_at, finished_at FROM {db.dialect.meta('cutback_log')} WHERE kind = %s "
                      "ORDER BY id DESC LIMIT 1", (APPLY,))
    if row is None:
        return None
    return as_utc(row[0]), as_utc(row[1])  # type: ignore[return-value]


def last_dry_run_at(db: TargetDb) -> Optional[datetime]:
    """When the newest rollback dry run finished, of either kind (an old ``drill`` row too)."""
    row = db.fetchone(f"SELECT max(finished_at) FROM {db.dialect.meta('cutback_log')} WHERE kind IN (%s, %s)",
                      (DRY_RUN, _OLD_DRY_RUN))
    return as_utc(row[0]) if row and row[0] is not None else None


def dry_run_summary(last_at: Optional[datetime], installed_at: Optional[datetime],
                    now: datetime) -> Optional[dict[str, Any]]:
    """The status document's ``dry_run`` block (18-17, S45). No dry run yet counts from the first
    init, so a new installation is not reminded on day one but is after ``dry_run_reminder_days``."""
    since = last_at or installed_at
    if since is None:
        return None
    days = max(0, (now - since).days)              # the database clock may be a little ahead
    return {"last_at": last_at.isoformat() if last_at else None, "days_ago": days,
            "never": last_at is None}
