# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Last-writer-wins as one conditional upsert per batch (requirements 5-1~5, 5-2-1, 9-4; design §3.4, D3, D14).

The decision is made by the database under the watermark row lock, never by comparing
values read earlier: workers on different shards can hold the same primary key at the
same time, and only the row lock orders them correctly.

A record wins when its ``ts_ns`` is strictly greater than the stored one, or when no
watermark exists. A redelivered record with the same ``ts_ns`` does not win, with one
exception: an upsert wins against a delete of the same ``ts_ns``. One DSQL transaction has one
record per DSQL row, so two records of one target key with the same commit time come from one
transaction that moved a row between DSQL keys that share the target key (COMPOSITE_KEY,
requirement 6-7: the leading column changed). The row exists afterwards, whichever of the two
arrives first. Data rows are written only for winners, in the same transaction.

PostgreSQL returns the winners with ``RETURNING``. MySQL cannot report per-row results
for a multi-row upsert, so each batch writes a fresh ``writer_tag`` that changes only on
rows it wins, and reads the winners back inside the transaction.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Any, Optional

from ..target.db import TargetDb
from .batch import RowChange

PG_ROWS_PER_STATEMENT = 16_000      # 4 parameters per row, PostgreSQL allows 65,535 (9-3-2)
MYSQL_ROWS_PER_STATEMENT = 1_000    # well inside max_allowed_packet: a row is at most ~3 KiB


def _chunks(rows: Sequence[RowChange], size: int) -> list[Sequence[RowChange]]:
    return [rows[i:i + size] for i in range(0, len(rows), size)]


def wins(ts_ns: int, delete: bool, stored_ts_ns: Optional[int], stored_deleted: bool) -> bool:
    """The rule the SQL below applies, for callers that only predict (``run --dry-run``)."""
    if stored_ts_ns is None:
        return True
    return ts_ns > stored_ts_ns or (ts_ns == stored_ts_ns and stored_deleted and not delete)


def upsert_watermarks(db: TargetDb, rows: Sequence[RowChange], writer_tag: Optional[str] = None) -> set[tuple[str, str]]:
    """Apply the watermark upsert for ``rows`` (sorted by table, pk) and return the winners."""
    if not rows:
        return set()
    if db.dialect.is_mysql:
        return _mysql(db, rows, writer_tag or str(uuid.uuid4()))
    return _postgresql(db, rows)


def _postgresql(db: TargetDb, rows: Sequence[RowChange]) -> set[tuple[str, str]]:
    pending = [db.send(sql, params, fetch=True) for sql, params in pg_statements(db, rows)]
    db.sync()
    return {(table_key, pk) for p in pending for table_key, pk in p.rows}


def pg_statements(db: TargetDb, rows: Sequence[RowChange],
                  lease_owner: Optional[str] = None) -> list[tuple[str, list[object]]]:
    """The PostgreSQL watermark upserts for ``rows``; each returns the keys it won.

    ``lease_owner``: insert only while that owner holds an unfrozen lease. A batch sends this
    together with its lease check (D73); when the lease turns out lost the upsert has taken no
    watermark lock, so it cannot wait on, or deadlock with, the new owner's batches."""
    table = db.dialect.meta("watermark")
    statements: list[tuple[str, list[object]]] = []
    for chunk in _chunks(rows, PG_ROWS_PER_STATEMENT):
        values = ", ".join(["(%s, %s, %s::bigint, %s::boolean)"] * len(chunk))
        params: list[object] = []
        for row in chunk:
            params += [row.table_key, row.pk, row.ts_ns, row.op == "delete"]
        source = f"VALUES {values}"
        if lease_owner is not None:
            source = (f"SELECT * FROM ({source}) AS v (table_key, pk, ts_ns, deleted) WHERE EXISTS "
                      f"(SELECT 1 FROM {db.dialect.meta('lease')} WHERE id = 1 AND owner_id = %s "
                      "AND frozen_at IS NULL)")
            params.append(lease_owner)
        statements.append((
            f"INSERT INTO {table} AS w (table_key, pk, ts_ns, deleted) {source} "
            "ON CONFLICT (table_key, pk) DO UPDATE SET ts_ns = EXCLUDED.ts_ns, deleted = EXCLUDED.deleted "
            "WHERE w.ts_ns < EXCLUDED.ts_ns "
            "OR (w.ts_ns = EXCLUDED.ts_ns AND w.deleted AND NOT EXCLUDED.deleted) RETURNING table_key, pk",
            params))
    return statements


class Sent:
    """Watermark upserts sent in a pipeline (PostgreSQL), or already run (MySQL)."""

    def __init__(self, pending: Sequence[Any] = (), winners: Optional[set[tuple[str, str]]] = None) -> None:
        self._pending, self._winners = pending, winners

    def winners(self) -> set[tuple[str, str]]:
        """After ``TargetDb.sync``."""
        if self._winners is None:
            self._winners = {(table_key, pk) for p in self._pending for table_key, pk in p.rows}
        return self._winners


def send_watermarks(db: TargetDb, rows: Sequence[RowChange], writer_tag: Optional[str] = None, *,
                    lease_owner: Optional[str] = None) -> Sent:
    """``upsert_watermarks`` without waiting: read ``winners()`` after the next sync. MySQL runs
    it at once (and ignores ``lease_owner``: there the lease is checked before)."""
    if not rows:
        return Sent(winners=set())
    if db.dialect.is_mysql:
        return Sent(winners=_mysql(db, rows, writer_tag or str(uuid.uuid4())))
    return Sent([db.send(sql, params, fetch=True) for sql, params in pg_statements(db, rows, lease_owner)])


def _mysql(db: TargetDb, rows: Sequence[RowChange], writer_tag: str) -> set[tuple[str, str]]:
    table = db.dialect.meta("watermark")
    winners: set[tuple[str, str]] = set()
    for chunk in _chunks(rows, MYSQL_ROWS_PER_STATEMENT):
        values = ", ".join(["(%s, %s, %s, %s, %s)"] * len(chunk))
        params: list[object] = []
        for row in chunk:
            params += [row.table_key, row.pk, row.ts_ns, 1 if row.op == "delete" else 0, writer_tag]
        # Assignments run left to right and later ones see earlier results. The win condition
        # reads ts_ns and deleted, so writer_tag goes first, deleted next (its own IF still sees
        # the stored value) and ts_ns last (equal on a same-ts win, so it needs only ">").
        # With the "AS new" alias, the stored row must be named by its table.
        old = f"{table}.`ts_ns`"
        win = (f"(new.`ts_ns` > {old} OR (new.`ts_ns` = {old} AND {table}.`deleted` = 1 AND new.`deleted` = 0))")
        db.execute(
            f"INSERT INTO {table} (`table_key`, `pk`, `ts_ns`, `deleted`, `writer_tag`) VALUES {values} AS new "
            "ON DUPLICATE KEY UPDATE "
            f"`writer_tag` = IF({win}, new.`writer_tag`, {table}.`writer_tag`), "
            f"`deleted` = IF({win}, new.`deleted`, {table}.`deleted`), "
            f"`ts_ns` = IF(new.`ts_ns` > {old}, new.`ts_ns`, {old})",
            params,
        )
        keys = ", ".join(["(%s, %s)"] * len(chunk))
        key_params: list[object] = [writer_tag]
        for row in chunk:
            key_params += [row.table_key, row.pk]
        winners.update(
            (table_key, pk) for table_key, pk in db.fetchall(
                f"SELECT `table_key`, `pk` FROM {table} WHERE `writer_tag` = %s AND (`table_key`, `pk`) IN ({keys})",
                key_params,
            )
        )
    return winners
