# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The fragment buffer (requirements 4-2~6; design §3.6).

Rows of ``_dfr_meta.fragment_buffer``, keyed by ``(chunk_id, idx)``:

- ``idx >= 0``: one fragment.
- ``idx = -1``: the chunked main record, once per chunk it references (``before``/``after``).
- ``idx = -2``: a consumed marker. The record of this chunk was reassembled and processed, so a
  later duplicate of its main record is dropped instead of waiting for fragments that were
  already released (and dead-lettering after the timeout).

Fragments and main records are stored inside the batch transaction, so the checkpoint never
moves past a piece that is not stored. Duplicate deliveries are ignored by the primary key.
``arrived_at`` is the Kinesis arrival time: timeouts are measured against how far every shard
has been read (stream time), not the wall clock, so a catch-up after an outage does not give up
on fragments that sit unread in a lagging shard.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from ..apply.batch import Batch
from ..target.db import TargetDb, as_utc, row_bytes, statement_chunks, to_db_time

MAIN_INDEX = -1
CONSUMED_INDEX = -2


class AlreadyConsumed(Exception):
    """Another worker reassembled and processed this record first."""


@dataclass(frozen=True)
class MainRow:
    chunk_id: str
    data: str
    arrived_at: datetime


# Pieces per statement at most (fewer for PostgreSQL's 65,535 parameters or MySQL's statement
# size: a piece can be close to 1 MiB). A batch holds up to concurrency.batch_rows (10,000).
ROWS_PER_STATEMENT = 2_000


def store(db: TargetDb, batch: Batch) -> int:
    rows: list[tuple[object, ...]] = []
    for piece in batch.fragments:
        rows.append((piece.chunk_id, piece.index, piece.data, None, None, None, batch.entries[piece.entry].arrival))
    for main in batch.chunked:
        entry = batch.entries[main.entry]
        for image, ref in main.record.chunk_refs:
            rows.append((ref.chunk_id, MAIN_INDEX, entry.raw_text(), ref.total_fragments, str(ref.crc32c), image,
                         entry.arrival))
    if not rows:
        return 0
    # Key order: two workers storing the same duplicate pieces lock them in the same order.
    rows.sort(key=lambda r: (r[0], r[1]))
    d = db.dialect
    columns = "(chunk_id, idx, data, total_fragments, crc32c, image, arrived_at, first_seen_at)"
    for chunk in statement_chunks(rows, 7, d, max_rows=ROWS_PER_STATEMENT, row_size=row_bytes):   # key order
        placeholders = ", ".join([f"(%s, %s, %s, %s, %s, %s, %s, {d.now})"] * len(chunk))
        values = [to_db_time(v, d) if isinstance(v, datetime) else v for row in chunk for v in row]
        _insert_ignoring_duplicates(db, columns, placeholders, values)
    return len(rows)


def _insert_ignoring_duplicates(db: TargetDb, columns: str, placeholders: str, values: Sequence[object]) -> None:
    d = db.dialect
    table = d.meta("fragment_buffer")
    if d.is_mysql:
        # Only duplicate keys may be ignored: INSERT IGNORE would also hide other errors.
        db.execute(f"INSERT INTO {table} {columns} VALUES {placeholders} AS new "
                   f"ON DUPLICATE KEY UPDATE `chunk_id` = {table}.`chunk_id`", values)
    else:
        db.execute(f"INSERT INTO {table} {columns} VALUES {placeholders} ON CONFLICT (chunk_id, idx) DO NOTHING",
                   values)


def touched_chunks(batch: Batch) -> list[str]:
    """Chunks that may have become complete when ``batch`` committed."""
    chunks = {piece.chunk_id for piece in batch.fragments}
    for main in batch.chunked:
        chunks.update(ref.chunk_id for _, ref in main.record.chunk_refs)
    return sorted(chunks)


def _in(column: str, count: int) -> str:
    return f"{column} IN ({', '.join(['%s'] * count)})"


def mains(db: TargetDb, chunk_ids: Sequence[str]) -> list[MainRow]:
    if not chunk_ids:
        return []
    rows = db.fetchall(
        f"SELECT chunk_id, data, arrived_at FROM {db.dialect.meta('fragment_buffer')} "
        f"WHERE idx = {MAIN_INDEX} AND {_in('chunk_id', len(chunk_ids))} ORDER BY chunk_id", list(chunk_ids))
    return [MainRow(r[0], r[1], as_utc(r[2])) for r in rows]  # type: ignore[arg-type]


def main_chunk_ids(db: TargetDb) -> list[str]:
    """Every chunk with a main record waiting (the startup and periodic scan)."""
    return [r[0] for r in db.fetchall(
        f"SELECT chunk_id FROM {db.dialect.meta('fragment_buffer')} WHERE idx = {MAIN_INDEX} ORDER BY chunk_id")]


def present_fragments(db: TargetDb, chunk_ids: Sequence[str]) -> dict[str, int]:
    """Distinct fragment indexes in ``[0, total_fragments)`` per chunk with a main record."""
    if not chunk_ids:
        return {}
    table = db.dialect.meta("fragment_buffer")
    rows = db.fetchall(
        f"SELECT f.chunk_id, count(*) FROM {table} f JOIN {table} m ON m.chunk_id = f.chunk_id AND m.idx = {MAIN_INDEX} "
        f"WHERE f.idx >= 0 AND f.idx < m.total_fragments AND {_in('f.chunk_id', len(chunk_ids))} GROUP BY f.chunk_id",
        list(chunk_ids))
    return {r[0]: int(r[1]) for r in rows}


def fragment_bytes(db: TargetDb, chunk_id: str, total: int) -> int:
    """The stored size of an image's fragments, read before the fragments themselves."""
    length = "length" if db.dialect.is_mysql else "octet_length"
    row = db.fetchone(f"SELECT coalesce(sum({length}(data)), 0) FROM {db.dialect.meta('fragment_buffer')} "
                      "WHERE chunk_id = %s AND idx >= 0 AND idx < %s", (chunk_id, total))
    return int(row[0]) if row else 0


def fragment_texts(db: TargetDb, chunk_id: str, total: int) -> list[str]:
    return [r[0] for r in db.fetchall(
        f"SELECT data FROM {db.dialect.meta('fragment_buffer')} WHERE chunk_id = %s AND idx >= 0 AND idx < %s "
        "ORDER BY idx", (chunk_id, total))]


def consumed(db: TargetDb, chunk_ids: Sequence[str]) -> set[str]:
    if not chunk_ids:
        return set()
    return {r[0] for r in db.fetchall(
        f"SELECT chunk_id FROM {db.dialect.meta('fragment_buffer')} "
        f"WHERE idx = {CONSUMED_INDEX} AND {_in('chunk_id', len(chunk_ids))}", list(chunk_ids))}


def claim(db: TargetDb, chunk_ids: Sequence[str], release: Sequence[str], arrived_at: datetime) -> None:
    """Inside the transaction that processes a reassembled (or abandoned) record.

    Deletes the main rows of ``chunk_ids``. The DELETE locks them, so a second worker
    processing the same record waits, finds nothing to delete and gets ``AlreadyConsumed``.
    For ``release`` chunks (one record, Kinesis arrival ``arrived_at``) the fragments are
    deleted too and a consumed marker is written."""
    if not chunk_ids:
        return
    d = db.dialect
    table = d.meta("fragment_buffer")
    ids = sorted(chunk_ids)
    deleted = db.execute(f"DELETE FROM {table} WHERE idx = {MAIN_INDEX} AND {_in('chunk_id', len(ids))}", ids)
    if deleted < len(ids):
        raise AlreadyConsumed(", ".join(ids))
    released = sorted(release)
    if not released:
        return
    db.execute(f"DELETE FROM {table} WHERE idx >= 0 AND {_in('chunk_id', len(released))}", released)
    placeholders = ", ".join([f"(%s, {CONSUMED_INDEX}, '', %s, {d.now})"] * len(released))
    values: list[object] = []
    for chunk_id in released:
        values += [chunk_id, to_db_time(arrived_at, d)]
    _insert_ignoring_duplicates(db, "(chunk_id, idx, data, arrived_at, first_seen_at)", placeholders, values)


@dataclass(frozen=True)
class WaitingMain:
    chunk_id: str
    data: str
    arrived_at: datetime
    first_seen_at: datetime


def waiting(db: TargetDb) -> list[WaitingMain]:
    """Main records still waiting for fragments, oldest first."""
    rows = db.fetchall(
        f"SELECT chunk_id, data, arrived_at, first_seen_at FROM {db.dialect.meta('fragment_buffer')} "
        f"WHERE idx = {MAIN_INDEX} ORDER BY arrived_at, chunk_id")
    return [WaitingMain(r[0], r[1], as_utc(r[2]), as_utc(r[3])) for r in rows]  # type: ignore[arg-type]


def drop_orphan_fragments(db: TargetDb, arrived_before: datetime) -> int:
    """Fragments without a main record (never arrived, dead-lettered, or duplicates of a consumed
    record) that arrived before ``arrived_before``."""
    d = db.dialect
    table = d.meta("fragment_buffer")
    cutoff = to_db_time(arrived_before, d)
    if d.is_mysql:
        # The delete target is not aliased: MySQL 8.0 rejects an aliased self-join DELETE with
        # error 1046 when the connection has no default database.
        return db.execute(
            f"DELETE {table} FROM {table} LEFT JOIN {table} AS m ON m.chunk_id = {table}.chunk_id "
            f"AND m.idx = {MAIN_INDEX} WHERE {table}.idx >= 0 AND m.chunk_id IS NULL AND {table}.arrived_at < %s",
            (cutoff,))
    return db.execute(
        f"DELETE FROM {table} f WHERE f.idx >= 0 AND f.arrived_at < %s "
        f"AND NOT EXISTS (SELECT 1 FROM {table} m WHERE m.chunk_id = f.chunk_id AND m.idx = {MAIN_INDEX})",
        (cutoff,))


def drop_consumed_markers(db: TargetDb, arrived_before: datetime) -> int:
    """Markers of records Kinesis no longer holds: no duplicate of them can be read again."""
    d = db.dialect
    return db.execute(
        f"DELETE FROM {d.meta('fragment_buffer')} WHERE idx = {CONSUMED_INDEX} AND arrived_at < %s",
        (to_db_time(arrived_before, d),))


__all__ = ["CONSUMED_INDEX", "MAIN_INDEX", "AlreadyConsumed", "MainRow", "WaitingMain", "claim", "consumed",
           "drop_consumed_markers", "drop_orphan_fragments", "fragment_texts", "main_chunk_ids", "mains",
           "present_fragments", "store", "touched_chunks", "waiting"]
