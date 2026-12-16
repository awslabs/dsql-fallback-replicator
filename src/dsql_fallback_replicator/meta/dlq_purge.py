# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The dead-letter purge record: ``status_cache``'s ``dlq_purges`` (the CLI benchmark of
2026-12-09, rank 5; batch B's D16).

A pending dead letter is a change the target never got. ``admin dlq purge`` deleted it without a
trace, and then trust and rollback's dead-letter count read "none pending" and "verified" for a
table that lacks it. So a purge of pending letters records, per DSQL table, when, by whom, how
many and the DSQL times of the first and last change it deleted::

    {"app.orders": {"at": "2026-12-09T10:04:00+00:00", "by": "alice", "count": 3,
                    "first_ts_ns": 1765274400000000000, "last_ts_ns": 1765274430000000000}}

The key is the DSQL name the stored catalogs give the letter's target table (``admin_dlq.Names``).
A letter whose table does not map back, or a purge with no stored catalogs, records ``"*"``
(``EVERY``): every table, the safest reading. Counts add up; ``at`` and ``by`` are the latest
purge's, ``first_ts_ns`` the earliest and ``last_ts_ns`` the latest change ever purged.

``record`` runs in the purge's own transaction, before its commit: the DELETE and the record
commit together or not at all, and ``at`` is the target's clock in that transaction, the clock
reloads (``snapshot_progress``) are recorded in, read after the row lock (PostgreSQL's
``clock_timestamp()``: its ``now()`` is the transaction's start) and never earlier than the entry it
adds to. The row is taken ``FOR UPDATE`` first, so two
purges at once add up instead of one overwriting the other. Only pending letters are recorded:
a replayed one was applied. ``meta/trust`` reads it (a table is not verified since its purge until
a match as of a later DSQL time, or a reload that finished after it); nothing else writes it.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from ..supervisor.gc import get_status, put_status
from ..target.db import TargetDb, as_utc

KEY = "dlq_purges"
EVERY = "*"                     # a letter whose table is not known: every table


@dataclass(frozen=True)
class Purge:
    """One table's entry (``key`` is its DSQL name, or ``EVERY``)."""

    key: str
    at: datetime
    by: str
    count: int
    first_ts_ns: Optional[int] = None
    last_ts_ns: Optional[int] = None

    def as_json(self) -> dict[str, Any]:
        return {"at": self.at.isoformat(), "by": self.by, "count": self.count, "first_ts_ns": self.first_ts_ns,
                "last_ts_ns": self.last_ts_ns}


def _moment(value: Any) -> Optional[datetime]:
    if isinstance(value, datetime):
        return as_utc(value)
    if isinstance(value, str):
        try:
            moment = datetime.fromisoformat(value)
        except ValueError:
            return None
        return moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc)
    return None


def _int(value: Any) -> Optional[int]:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _entries(value: Optional[Mapping[str, Any]]) -> dict[str, Purge]:
    """The record's readable entries; one without a readable time or count is left out."""
    found: dict[str, Purge] = {}
    for key, entry in (value or {}).items():
        if not isinstance(entry, Mapping):
            continue
        at, number = _moment(entry.get("at")), _int(entry.get("count"))
        if at is None or number is None:
            continue
        found[str(key)] = Purge(str(key), at, str(entry.get("by") or "?"), number, _int(entry.get("first_ts_ns")),
                                _int(entry.get("last_ts_ns")))
    return found


def read(db: TargetDb) -> dict[str, Purge]:
    """Every entry of the record (none when no pending letter was ever purged). The read is left
    in the caller's transaction; a read-only session reads it as well."""
    return _entries(get_status(db, KEY))


def latest(entries: Mapping[str, Purge] | Sequence[Purge]) -> Optional[Purge]:
    """The newest entry by ``at`` (None for none)."""
    values = list(entries.values()) if isinstance(entries, Mapping) else list(entries)
    return max(values, key=lambda p: p.at) if values else None


def _target_now(db: TargetDb) -> datetime:
    """The target's clock now, after the row lock: PostgreSQL's ``now()`` is the transaction's
    start, before a wait on another purge's lock, so its ``clock_timestamp()`` (the statement's);
    MySQL's ``UTC_TIMESTAMP(6)`` is the statement's already."""
    row = db.fetchone("SELECT " + ("UTC_TIMESTAMP(6)" if db.dialect.is_mysql else "clock_timestamp()"))
    moment = _moment(row[0]) if row else None
    return moment or datetime.now(timezone.utc)


def _lock(db: TargetDb) -> Optional[Mapping[str, Any]]:
    """The record's row, made if missing and locked for this transaction (a second purge waits
    for this one's commit, then adds to it)."""
    d = db.dialect
    table = d.meta("status_cache")
    if d.is_mysql:
        db.execute(f"INSERT INTO {table} (`cache_key`, `value_json`, `updated_at`) VALUES (%s, '{{}}', "
                   "UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE `cache_key` = `cache_key`", (KEY,))
    else:
        db.execute(f"INSERT INTO {table} (cache_key, value_json, updated_at) VALUES (%s, '{{}}', now()) "
                   "ON CONFLICT (cache_key) DO NOTHING", (KEY,))
    row = db.fetchone(f"SELECT value_json FROM {table} WHERE cache_key = %s FOR UPDATE", (KEY,))
    if row is None:
        return None
    try:
        value = json.loads(row[0])
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def record(db: TargetDb, letters: Sequence[tuple[Optional[str], Optional[int]]], names: Mapping[str, str],
           by: str) -> dict[str, Purge]:
    """Record the purge of ``letters``, the pending dead letters deleted (each its target table
    key and its DSQL time, ``ts_ns``), in the caller's transaction: no commit here. ``names``:
    target key -> DSQL key (``admin_dlq.Names.dsql``); a letter not in it counts for ``EVERY``.
    Returns the entries this purge wrote, by key (none for no letter)."""
    if not letters:
        return {}
    grouped: dict[str, list[Optional[int]]] = {}
    for target_key, ts_ns in letters:
        dsql_key = names.get(target_key or "") if target_key else None
        grouped.setdefault(dsql_key or EVERY, []).append(ts_ns)
    stored = dict(_lock(db) or {})
    before = _entries(stored)
    at = _target_now(db)
    written: dict[str, Purge] = {}
    for key, times in sorted(grouped.items()):
        known = [t for t in times if t is not None]
        old = before.get(key)
        firsts = [t for t in (min(known) if known else None, old.first_ts_ns if old else None) if t is not None]
        lasts = [t for t in (max(known) if known else None, old.last_ts_ns if old else None) if t is not None]
        # Never earlier than the entry it adds to: the table's purge moves forward only.
        written[key] = Purge(key, max(at, old.at) if old else at, by, len(times) + (old.count if old else 0),
                             min(firsts) if firsts else None, max(lasts) if lasts else None)
        stored[key] = written[key].as_json()
    put_status(db, KEY, json.dumps(stored, sort_keys=True))
    return written
