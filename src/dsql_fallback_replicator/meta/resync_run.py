# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The newest resync, as status, rollback and teardown see it: ``status_cache('resync')``.

A resync writes ``begin`` before its first table and ``end`` at its end, in the background unit
or in the foreground. A resync that was killed never writes ``end``: ``state`` tells it from one
that runs by its session lock (``meta/operation.py``) when its record names the session that holds
it (``session``: every resync since the CLI benchmark's rank 2, batch B), exactly; a record without
one (an earlier version's) by the unit's state, when the caller knows it, and else by whether any
of its progress rows (``meta/snapshot_progress.py``) moved in the last ``MOVED_SECONDS``. The progress rows also
say which of its tables are done and which one it is reloading, and which tables an interrupted
resync left half-reloaded.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from .. import eta
from ..supervisor.gc import get_status, put_status
from ..target.db import TargetDb
from . import operation, snapshot_progress
from .snapshot_progress import Progress

RESYNC_KEY = "resync"                              # status_cache: the newest resync's record
MOVED_SECONDS = 300                                # a row moved this recently: its resync still runs


@dataclass(frozen=True)
class ResyncRun:
    run_id: str
    by: str
    started_at: datetime
    tables: tuple[str, ...]
    estimates: Mapping[str, int]                   # DSQL rows per table, counted by the preview
    unit: Optional[str]                            # the transient unit, or None in the foreground
    finished_at: Optional[datetime]
    result: Optional[str]                          # "done" | "stopped: <what>"; none while running or when killed
    # The session of the connection that holds the resync lock (operation.begin): the run runs exactly
    # while that session holds it. None in a record an earlier version wrote.
    session: Optional[int] = None


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _time(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def _iso(value: Optional[datetime]) -> Optional[str]:
    return value.isoformat() if value is not None else None


def _document(run: ResyncRun) -> str:
    return json.dumps({"run_id": run.run_id, "by": run.by, "started_at": _iso(run.started_at),
                       "tables": list(run.tables), "estimates": dict(run.estimates), "unit": run.unit,
                       "finished_at": _iso(run.finished_at), "result": run.result,
                       **({"session": run.session} if run.session is not None else {})})


def begin(db: TargetDb, *, run_id: str, by: str, tables: Sequence[str], estimates: Mapping[str, int],
          unit: Optional[str], session: Optional[int] = None) -> ResyncRun:
    """Record a resync that starts now, replacing the record of the one before. Commits.
    ``session``: the session that holds the resync lock (``operation.Holder.session``)."""
    run = ResyncRun(run_id, by, _now(), tuple(tables), {str(k): int(v) for k, v in estimates.items()}, unit,
                    None, None, session)
    put_status(db, RESYNC_KEY, _document(run))
    db.commit()
    return run


def end(db: TargetDb, run_id: str, *, result: str) -> None:
    """Record the end of the resync ``run_id``. Nothing changes when the record is another
    resync's (a newer one replaced it) or this one has ended already. Commits."""
    run = current(db)
    if run is not None and run.run_id == run_id and run.finished_at is None:
        finished = ResyncRun(run.run_id, run.by, run.started_at, run.tables, run.estimates, run.unit, _now(), result,
                             run.session)
        put_status(db, RESYNC_KEY, _document(finished))
    db.commit()


def current(db: TargetDb) -> Optional[ResyncRun]:
    """The newest resync's record, or None when no resync wrote one."""
    value = get_status(db, RESYNC_KEY)
    if value is None or not value.get("run_id"):
        return None
    started = _time(value.get("started_at"))
    if started is None:
        return None
    estimates = value.get("estimates") or {}
    return ResyncRun(str(value["run_id"]), str(value.get("by") or ""), started,
                     tuple(str(t) for t in value.get("tables") or ()),
                     {str(k): int(v) for k, v in estimates.items()} if isinstance(estimates, dict) else {},
                     value.get("unit") or None, _time(value.get("finished_at")), value.get("result") or None,
                     _session(value.get("session")))


def _session(value: Any) -> Optional[int]:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        return None
    try:
        return int(value)
    except ValueError:
        return None


@dataclass(frozen=True)
class ResyncState:
    run: Optional[ResyncRun]
    running: bool                  # not finished, and the unit is active or a row of it moved in the last 5 min
    done: tuple[str, ...]          # the run's tables finished
    current: Optional[Progress]    # the table being reloaded
    unfinished: tuple[Progress, ...]   # rows not done while nothing runs: an interrupted resync's tables

    @property
    def reloading(self) -> frozenset[str]:
        """The tables a running resync holds: its tables not done yet."""
        if not self.running or self.run is None:
            return frozenset()
        return frozenset(self.run.tables) - frozenset(self.done)


def state(db: TargetDb, *, now: datetime, unit_active: Optional[bool] = None,
          own_session: Optional[int] = None) -> ResyncState:
    """Where the newest resync is, from its record and the progress rows.

    A run whose record names its session runs exactly while that session holds the resync lock
    (``operation.lock_holder``); ``own_session``: the caller's, which holds it itself (a resync
    about to begin): a record of that session is not another one running. When the server cannot
    say who holds it, or the record names no session (an earlier version's), the rules before:
    ``unit_active``, whether the resync's transient unit is active, when the caller checked it
    (None: not known, as without systemd). A run with a unit whose state is known runs exactly
    while the unit is active. Otherwise it runs while one of its rows, or its record, moved in
    the last ``MOVED_SECONDS``. ``unfinished`` holds the rows not done that no running resync
    is about to reload: while one runs, the rows of its own tables are its work, not leftovers."""
    run = current(db)
    rows = snapshot_progress.all_progress(db)
    if run is None:
        return ResyncState(None, False, (), None, tuple(p for p in rows if not p.finished))
    mine = [p for p in rows if p.run_id == run.run_id]
    finished = {p.table_key for p in mine if p.finished}
    done = tuple(t for t in run.tables if t in finished)
    window = timedelta(seconds=MOVED_SECONDS)
    moved = now - run.started_at <= window or any(now - p.updated_at <= window for p in mine)
    holder = _holder(db) if run.finished_at is None and run.session is not None else _UNKNOWN
    if run.finished_at is not None:
        running = False
    elif holder is not _UNKNOWN:
        running = holder is not None and holder == run.session and holder != own_session
    elif run.unit is not None and unit_active is not None:
        running = unit_active
    else:
        running = bool(unit_active) or moved
    working: Optional[Progress] = None
    if running:
        candidates = [p for p in mine if not p.finished and p.table_key in run.tables]
        working = max(candidates, key=lambda p: p.updated_at, default=None)
    held = set(run.tables) if running else set()
    left = tuple(p for p in rows if not p.finished and p.table_key not in held)
    return ResyncState(run, running, done, working, left)


_UNKNOWN = object()


def _holder(db: TargetDb) -> Any:
    """The session that holds the resync lock, None when it is free, ``_UNKNOWN`` when the server
    does not say (an error, rolled back)."""
    try:
        return operation.lock_holder(db, "resync")
    except Exception:  # noqa: BLE001 - the progress rows and the unit say it then, as before
        try:
            db.rollback()
        except Exception:  # noqa: BLE001
            pass
        return _UNKNOWN


def eta_seconds(state: ResyncState, rows: Sequence[Progress]) -> Optional[int]:
    """How long a running resync has left (other6 of the 2026-12-09 CLI benchmark, D22): the rows
    its tables have left (the preview's estimates, less the rows copied of a table it began) at the
    rate of its copies, the seconds each table's copy took only (``started_at`` to its end or last
    move): never the time between them. None before ``eta.ACTIVE_SECONDS`` and ``eta.ROWS``, for
    a resync that does not run, and while a table left has no estimate."""
    run = state.run
    if run is None or not state.running:
        return None
    mine = {p.table_key: p for p in rows if p.run_id == run.run_id and p.table_key in run.tables}
    active = sum(max(((p.completed_at or p.updated_at) - p.started_at).total_seconds(), 0.0) for p in mine.values())
    done = sum(p.rows_upserted for p in mine.values())
    left = 0
    for table in run.tables:
        found = mine.get(table)
        if found is not None and found.finished:
            continue
        estimate = run.estimates.get(table)
        if estimate is None:
            return None
        left += max(estimate - (found.rows_upserted if found is not None else 0), 0)
    return eta.seconds_left(done, active, left)


def status_block(state: ResyncState) -> dict[str, Any]:
    """The status document's ``resync`` block."""
    run = state.run
    current_block: Optional[dict[str, Any]] = None
    if state.current is not None:
        table = state.current.table_key
        current_block = {"table": table, "phase": state.current.phase, "rows": state.current.rows_upserted,
                         "estimate": run.estimates.get(table) if run is not None else None}
    return {
        "running": state.running,
        "run_id": run.run_id if run else None,
        "by": run.by if run else None,
        "started_at": _iso(run.started_at) if run else None,
        "tables": list(run.tables) if run else [],
        "done": list(state.done),
        "current": current_block,
        "unfinished": [{"table": p.table_key, "phase": p.phase, "since": _iso(p.updated_at), "rows": p.rows_upserted}
                       for p in state.unfinished],
        "finished_at": _iso(run.finished_at) if run else None,
        "result": run.result if run else None,
    }
