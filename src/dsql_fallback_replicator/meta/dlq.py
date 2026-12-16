# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Dead-letter queue rows (requirements 8-4, 8-6, 19-17). Written inside the batch transaction.

The raw record text is kept in full: for records older than the Kinesis retention period
it is the only copy left.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Optional

from ..apply.batch import BufferedRecord
from ..redact import redact
from ..target.db import TargetDb, row_bytes, statement_chunks


@dataclass(frozen=True)
class DeadLetter:
    entry: BufferedRecord
    error_class: str
    error_code: Optional[str]
    message: str
    table_key: Optional[str] = None
    pk: Optional[str] = None
    ts_ns: Optional[int] = None
    attempts: int = 1


# The shard_id of a resync's dead letters (snapshot.SHARD; not imported: snapshot imports the applier,
# which imports this module).
SNAPSHOT_SHARD = "snapshot"

# Letters per statement at most (fewer for PostgreSQL's 65,535 parameters or MySQL's statement
# size): a whole batch (up to concurrency.batch_rows = 10,000 records) can be dead-lettered at once.
LETTERS_PER_STATEMENT = 2_000


def insert(db: TargetDb, shard_id: Optional[str], letters: Sequence[DeadLetter]) -> int:
    if not letters:
        return 0
    d = db.dialect
    rows = [(shard_id, letter.entry.kinesis_sequence, letter.table_key, letter.pk, letter.ts_ns,
             letter.entry.raw_text(), letter.error_class, letter.error_code, redact(letter.message)[:4000],
             letter.attempts) for letter in letters]
    for chunk in statement_chunks(rows, 10, d, max_rows=LETTERS_PER_STATEMENT, row_size=row_bytes):
        placeholders = ", ".join([f"(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, {d.now})"] * len(chunk))
        db.execute(
            f"INSERT INTO {d.meta('dlq')} (shard_id, sequence_number, table_key, pk, ts_ns, raw_json, error_class, "
            f"error_code, error_message, attempts, received_at) VALUES {placeholders}",
            [v for row in chunk for v in row],
        )
    return len(letters)


def pending_count(db: TargetDb, *, include_snapshot: bool = True) -> int:
    """Dead letters not replayed or purged. ``include_snapshot=False`` leaves out a resync's
    (``shard_id`` ``snapshot``): the resync reports its own, so they do not count toward run's
    ``policy.dlq_threshold``. Status and rollback count every one."""
    sql = f"SELECT count(*) FROM {db.dialect.meta('dlq')} WHERE status = 'pending'"
    if include_snapshot:
        row = db.fetchone(sql)
    else:
        row = db.fetchone(f"{sql} AND (shard_id IS NULL OR shard_id <> %s)", (SNAPSHOT_SHARD,))
    return int(row[0]) if row else 0


def recent_count(db: TargetDb, seconds: int = 3600) -> int:
    d = db.dialect
    since = (f"UTC_TIMESTAMP(6) - INTERVAL {int(seconds)} SECOND" if d.is_mysql
             else f"now() - interval '{int(seconds)} seconds'")
    row = db.fetchone(f"SELECT count(*) FROM {d.meta('dlq')} WHERE received_at > {since}")
    return int(row[0]) if row else 0
