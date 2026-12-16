# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Watermark cleanup and Aurora checks (requirements 5-6, 5-9~11, 9-9; design §7, §18.1, §18.4).

Watermark GC: a watermark (or tombstone) whose ``ts_ns`` is older than
``now - Kinesis retention - 7 days - 24 hours`` can never be compared again: DSQL keeps
undelivered changes for a week and Kinesis keeps delivered ones for its retention period, so
no older record can still arrive. Two kinds of record can still be applied later with an
older ``ts_ns``: a pending dead letter (``admin dlq replay``) and a held record. Their keys
keep their watermark, otherwise a replay would win against a newer change or a delete that
the watermark still remembered. The table has no ``ts_ns`` index (design §18.4), so the job
walks the primary key in ranges of ``RANGE_ROWS`` keys, deletes the old rows of each range in
its own short transaction and stores where it stopped in ``status_cache``. After the last range
it starts over. The job never waits for a worker (design D79): it locks the old rows with SKIP
LOCKED (a row a worker holds is getting a newer ``ts_ns``) and reads the dead letters and holds
without locks, then deletes the locked rows by primary key.

Aurora checks: an inactive logical replication slot on Aurora PostgreSQL (left by the forward
CDC of the migration tool) retains WAL until storage fills up; the replicator's writes make it
fill faster. MySQL binlog state is reported only: it may be on by choice, and ``init`` warns.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Optional

from ..target.db import TargetDb, row_bytes, statement_chunks

RANGE_ROWS = 10_000
DELETE_ROWS = 500               # keys per DELETE at most: MySQL's range analysis of the key list stays small
DSQL_UNDELIVERED_RETENTION = timedelta(days=7)
MARGIN = timedelta(hours=24)
POSITION_KEY = "watermark_gc"


def cutoff_ns(now: datetime, retention: timedelta) -> int:
    """Watermarks older than this can be deleted (5-9)."""
    moment = now - retention - DSQL_UNDELIVERED_RETENTION - MARGIN
    return int(moment.timestamp()) * 1_000_000_000 + moment.microsecond * 1000


def _after(after: Optional[tuple[str, str]]) -> tuple[str, list[Any]]:
    if after is None:
        return "1=1", []
    # Expanded instead of a row comparison so both engines use a range scan of the primary key.
    return "(table_key > %s OR (table_key = %s AND pk > %s))", [after[0], after[0], after[1]]


@dataclass(frozen=True)
class Step:
    deleted: int
    position: Optional[tuple[str, str]]     # None: reached the end, the next step starts over


def _still_needed(db: TargetDb) -> str:
    """Keys whose watermark a later apply still compares against: pending dead letters, holds."""
    d = db.dialect
    return (f"NOT EXISTS (SELECT 1 FROM {d.meta('dlq')} x WHERE x.status = 'pending' "
            "AND x.table_key = w.table_key AND x.pk = w.pk) "
            f"AND NOT EXISTS (SELECT 1 FROM {d.meta('hold')} h WHERE h.table_key = w.table_key AND h.pk = w.pk)")


def watermark_step(db: TargetDb, cutoff: int, after: Optional[tuple[str, str]], rows: int = RANGE_ROWS) -> Step:
    """Delete old watermarks in the next ``rows`` keys after ``after``. The caller commits.

    The old rows are locked first, with SKIP LOCKED, and only ``w``: a DELETE with the NOT EXISTS
    subqueries took shared locks on the hold and dlq rows they read on MySQL (even at READ
    COMMITTED, which reads without locks only for INSERT ... SELECT, UPDATE and CREATE ...
    SELECT), so gc waited for a watermark row a worker held while that worker waited to upsert
    a hold gc had read: a deadlock. A row a worker holds is skipped: its ``ts_ns`` is being
    replaced by a newer one. A dead letter or hold created after the read is for a record newer
    than ``cutoff`` (no older one can still arrive), which wins against the old watermark anyway."""
    d = db.dialect
    table = d.meta("watermark")
    where, params = _after(after)
    upper = db.fetchone(f"SELECT table_key, pk FROM {table} WHERE {where} ORDER BY table_key, pk "
                        f"LIMIT 1 OFFSET {int(rows) - 1}", params)
    if upper is not None:
        where += " AND (table_key < %s OR (table_key = %s AND pk <= %s))"
        params = [*params, upper[0], upper[0], upper[1]]
    old = [(r[0], r[1]) for r in db.fetchall(
        f"SELECT w.table_key, w.pk FROM {table} AS w WHERE {where} AND w.ts_ns < %s AND {_still_needed(db)} "
        "ORDER BY w.table_key, w.pk FOR UPDATE OF w SKIP LOCKED", [*params, cutoff])]
    deleted = 0
    for chunk in statement_chunks(old, 2, d, max_rows=DELETE_ROWS, row_size=row_bytes):
        deleted += db.execute(f"{d.delete_by_key('watermark')} WHERE (table_key, pk) IN "
                              f"({', '.join(['(%s, %s)'] * len(chunk))})", [v for key in chunk for v in key])
    return Step(deleted, (upper[0], upper[1]) if upper is not None else None)


def load_position(db: TargetDb) -> Optional[tuple[str, str]]:
    row = db.fetchone(f"SELECT value_json FROM {db.dialect.meta('status_cache')} WHERE cache_key = %s",
                      (POSITION_KEY,))
    if row is None:
        return None
    value = json.loads(row[0])
    return (value["table_key"], value["pk"]) if value else None


def save_position(db: TargetDb, position: Optional[tuple[str, str]]) -> None:
    value = json.dumps({"table_key": position[0], "pk": position[1]} if position else None)
    put_status(db, POSITION_KEY, value)


def put_status(db: TargetDb, key: str, value_json: str) -> None:
    d = db.dialect
    table = d.meta("status_cache")
    if d.is_mysql:
        db.execute(f"INSERT INTO {table} (`cache_key`, `value_json`, `updated_at`) VALUES (%s, %s, UTC_TIMESTAMP(6)) "
                   "AS new ON DUPLICATE KEY UPDATE `value_json` = new.`value_json`, `updated_at` = new.`updated_at`",
                   (key, value_json))
    else:
        db.execute(f"INSERT INTO {table} (cache_key, value_json, updated_at) VALUES (%s, %s, now()) "
                   "ON CONFLICT (cache_key) DO UPDATE SET value_json = EXCLUDED.value_json, "
                   "updated_at = EXCLUDED.updated_at", (key, value_json))


def get_status(db: TargetDb, key: str) -> Optional[dict[str, Any]]:
    row = db.fetchone(f"SELECT value_json FROM {db.dialect.meta('status_cache')} WHERE cache_key = %s", (key,))
    if row is None:
        return None
    value = json.loads(row[0])
    return value if isinstance(value, dict) else None


@dataclass
class AuroraCheck:
    inactive_slots: list[str] = field(default_factory=list)
    retained_wal_bytes: Optional[int] = None
    binlog: Optional[str] = None            # "OFF" or the binlog_format
    error: Optional[str] = None

    def as_cache(self) -> dict[str, Any]:
        return {"inactive_slots": self.inactive_slots, "retained_wal_bytes": self.retained_wal_bytes,
                "binlog": self.binlog, "error": self.error}


def aurora_check(db: TargetDb) -> AuroraCheck:
    result = AuroraCheck()
    if db.dialect.is_mysql:
        row = db.fetchone("SELECT @@log_bin, @@binlog_format")
        if row is not None:
            result.binlog = str(row[1]) if int(row[0] or 0) else "OFF"
        return result
    rows = db.fetchall(
        "SELECT slot_name, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint "
        "FROM pg_replication_slots WHERE NOT active ORDER BY slot_name")
    result.inactive_slots = [r[0] for r in rows]
    retained = [int(r[1]) for r in rows if r[1] is not None]
    result.retained_wal_bytes = sum(retained) if retained else (0 if rows else None)
    return result
