# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Transaction completeness ledger ``_dfr_meta.tx_ledger`` (requirements 19-1~5; design §3.7).

One row per DSQL transaction: how many distinct records arrived out of ``total_records``.
Written in the last piece of every batch transaction, so the ledger and the checkpoint move
together. The same code serves both engines:

1. insert missing rows (``open``) and lock the rows that exist, in ``tx_id`` order (two
   workers never wait on each other in a cycle);
2. read the rows (locked already);
3. merge in Python and write the merged values back in one upsert.

Without step 1 two workers seeing a new transaction at once would both read nothing and the
second write would replace the first one's record ids.

Status: ``open`` -> ``complete`` when every record arrived; ``open`` -> ``incomplete`` when the
transaction stays open for a while in stream time (``timeout_open``); ``incomplete`` (or
``acked``) -> ``complete`` when the late records arrive.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from json.encoder import encode_basestring_ascii
from typing import Any, Optional

from ..apply.batch import LedgerDelta
from ..target.db import Pending, TargetDb, as_utc, statement_chunks, to_db_time

# Larger transactions keep only a count: duplicates across batches then count twice (design §2.2).
LARGE_TRANSACTION = 10_000
# Transactions per statement at most (fewer when PostgreSQL's 65,535 parameters or MySQL's
# statement size need it). A batch of batch_rows (up to 10,000) records can carry as many.
TX_PER_STATEMENT = 2_000
STATUSES = ("open", "complete", "incomplete", "acked")
_COLUMNS = ("tx_id, total_records, received_count, record_ids, table_keys, first_seen_at, last_seen_at, "
            "first_arrival_at, status")


def _pg_array(values: Sequence[str]) -> str:
    """A text[] value as one string parameter: the array literal, every element in double quotes
    with a backslash before each quote and backslash, so the server reads every string as it is
    (an empty string, NULL, braces, commas, white space). psycopg's dumper for a Python list is
    pure Python, several microseconds per list, and every batch binds two lists per transaction
    (record_ids, table_keys); a str goes through its C dumper. The statement casts it
    (``%s::text[]``), so the server parses it as an array whatever type a str dumper would send;
    a NUL or an unencodable character fails in the dumper with the same error as before."""
    if not values:
        return "{}"
    return '{"' + '","'.join([v.replace("\\", "\\\\").replace('"', '\\"') for v in values]) + '"}'


def _json_list(values: Sequence[str]) -> str:
    """``json.dumps(list(values))`` for a list of strings, without building a JSON encoder per call
    (two lists per transaction in every batch on MySQL). Anything but strings: json.dumps."""
    try:
        return "[" + ", ".join(map(encode_basestring_ascii, values)) + "]"
    except TypeError:
        return json.dumps(list(values))


def _list_value(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    if isinstance(value, str):
        # MySQL's form of an empty JSON array: the column of every transaction opened by this batch
        return [] if value == "[]" else list(json.loads(value))
    return list(value)


def _merged_bytes(row: tuple[Any, ...]) -> int:
    """``target.db.row_bytes`` of a merged MySQL row (tx_id, two counts, two JSON lists, a time,
    the status), without its per-value type checks: the same number, so the statements are split
    where they were. Strings count 4 bytes a character plus 8, the other values 32 (value_size)."""
    tx_id, _, _, record_ids, table_keys, _, status = row
    return 4 * (len(tx_id) + len(record_ids) + len(table_keys) + len(status)) + 4 * 8 + 3 * 32 + 16


def _upsert(db: TargetDb, rows: Sequence[tuple[Any, ...]], update: bool) -> None:
    # rows are in tx_id order, and every one of them is locked already (step 1)
    for chunk in statement_chunks(rows, 7, db.dialect, max_rows=TX_PER_STATEMENT, row_size=_merged_bytes):
        sql, values = _upsert_statement(db, chunk, update)
        db.send(sql, values)


def _upsert_statement(db: TargetDb, rows: Sequence[tuple[object, ...]], update: bool) -> tuple[str, list[object]]:
    d = db.dialect
    table = d.meta("tx_ledger")
    lists = "%s" if d.is_mysql else "%s::text[]"         # PostgreSQL: the literals of _pg_array
    placeholders = ", ".join([f"(%s, %s, %s, {lists}, {lists}, {d.now}, {d.now}, %s, %s)"] * len(rows))
    values = [v for row in rows for v in row]
    if d.is_mysql:
        if update:
            tail = ("`received_count` = new.`received_count`, `record_ids` = new.`record_ids`, "
                    "`table_keys` = new.`table_keys`, `last_seen_at` = new.`last_seen_at`, "
                    "`first_arrival_at` = new.`first_arrival_at`, `status` = new.`status`")
        else:
            tail = f"`tx_id` = {table}.`tx_id`"
        return f"INSERT INTO {table} ({_COLUMNS}) VALUES {placeholders} AS new ON DUPLICATE KEY UPDATE {tail}", values
    if update:
        tail = ("DO UPDATE SET received_count = EXCLUDED.received_count, record_ids = EXCLUDED.record_ids, "
                "table_keys = EXCLUDED.table_keys, last_seen_at = EXCLUDED.last_seen_at, "
                "first_arrival_at = EXCLUDED.first_arrival_at, status = EXCLUDED.status")
    else:
        tail = "DO NOTHING"
    return f"INSERT INTO {table} ({_COLUMNS}) VALUES {placeholders} ON CONFLICT (tx_id) {tail}", values


def record(db: TargetDb, deltas: Mapping[str, LedgerDelta], *, open_missing: bool = True) -> int:
    """Merge one batch's deltas. Inside the batch transaction. Returns transactions completed now."""
    sent = send_open(db, deltas, open_missing=open_missing)
    db.sync()
    return merge(db, deltas, sent, open_missing=open_missing)


def send_open(db: TargetDb, deltas: Mapping[str, LedgerDelta], *,
              open_missing: bool = True) -> Optional[list[Pending]]:
    """Steps 1 and 2 without waiting: insert the missing rows and lock the existing ones, then
    read all of them, in ``tx_id`` order (in chunks for large batches). The INSERT locks a row
    that exists (MySQL: ON DUPLICATE KEY UPDATE; PostgreSQL: DO UPDATE ... WHERE false locks it
    without writing a new version) and waits for a row another transaction has locked, so a row
    gc is deleting is waited for and inserted again after gc's commit. DO NOTHING would not wait
    for a row gc has only locked, and the read after it would then miss the row.

    ``open_missing=False`` (side writers: replays) inserts nothing: only the rows that still
    exist are read and merged. The rows are in the results after the next sync (``merge``).
    None: nothing to record."""
    if not deltas:
        return None
    d = db.dialect
    table = d.meta("tx_ledger")
    empty = "'[]'" if d.is_mysql else "'{}'::text[]"       # literals: no list to bind per transaction
    chunks = list(statement_chunks(sorted(deltas), 3, d, max_rows=TX_PER_STATEMENT))
    for ids in chunks if open_missing else ():
        placeholders = ", ".join([f"(%s, %s, 0, {empty}, {empty}, {d.now}, {d.now}, %s, 'open')"] * len(ids))
        values = [v for tx in ids for v in (tx, deltas[tx].total_records, to_db_time(deltas[tx].first_arrival, d))]
        if d.is_mysql:
            db.send(f"INSERT INTO {table} ({_COLUMNS}) VALUES {placeholders} AS new ON DUPLICATE KEY UPDATE "
                    f"`tx_id` = {table}.`tx_id`", values)
        else:
            db.send(f"INSERT INTO {table} ({_COLUMNS}) VALUES {placeholders} ON CONFLICT (tx_id) "
                    "DO UPDATE SET tx_id = EXCLUDED.tx_id WHERE false", values)
    return [db.send("SELECT tx_id, total_records, received_count, record_ids, table_keys, first_arrival_at, status "
                    f"FROM {table} WHERE tx_id IN ({', '.join(['%s'] * len(ids))}) ORDER BY tx_id FOR UPDATE",
                    list(ids), fetch=True) for ids in chunks]


def merge(db: TargetDb, deltas: Mapping[str, LedgerDelta], sent: Optional[Sequence[Pending]], *,
          open_missing: bool = True) -> int:
    """Step 3 after the sync: merge in Python and send the merged rows. Returns transactions
    completed now."""
    if sent is None:
        return 0
    d = db.dialect
    by_id = {row[0]: row for read in sent for row in read.rows}
    if open_missing and len(by_id) != len(deltas):
        # every row was inserted or locked by this transaction (send_open): cannot happen
        raise RuntimeError("tx_ledger rows disappeared inside the batch transaction")
    as_param = _json_list if d.is_mysql else _pg_array      # JSON (MySQL) or text[] column value
    merged: list[tuple[Any, ...]] = []
    completed = 0
    for tx_id in sorted(by_id):          # tx_id order: the rows are locked in that order already
        delta = deltas[tx_id]
        _, total, received, record_ids, table_keys, first_arrival, status = by_id[tx_id]
        total = int(total)
        if total > LARGE_TRANSACTION:
            kept: list[str] = []
            count = int(received) + len(delta.record_ids)
        else:
            kept = sorted(set(_list_value(record_ids)) | delta.record_ids)
            count = len(kept)
        tables = sorted(set(_list_value(table_keys)) | delta.table_keys)
        stored = as_utc(first_arrival)
        assert stored is not None, "tx_ledger.first_arrival_at is NULL (the column is NOT NULL)"
        first = min(stored, delta.first_arrival)
        new_status = "complete" if count >= total else status
        if new_status == "complete" and status != "complete":
            completed += 1
        merged.append((tx_id, total, count, as_param(kept), as_param(tables), to_db_time(first, d), new_status))
    if merged:
        _upsert(db, merged, update=True)
    return completed


@dataclass(frozen=True)
class LedgerRow:
    tx_id: str
    total_records: int
    received_count: int
    table_keys: tuple[str, ...]
    first_seen_at: datetime
    last_seen_at: datetime
    first_arrival_at: datetime
    status: str

    @property
    def missing(self) -> int:
        return max(0, self.total_records - self.received_count)


def _row(r: tuple[Any, ...]) -> LedgerRow:
    return LedgerRow(r[0], int(r[1]), int(r[2]), tuple(_list_value(r[3])), as_utc(r[4]), as_utc(r[5]),  # type: ignore[arg-type]
                     as_utc(r[6]), r[7])  # type: ignore[arg-type]


_SELECT = ("SELECT tx_id, total_records, received_count, table_keys, first_seen_at, last_seen_at, first_arrival_at, "
           "status FROM {table}")


def _lock(db: TargetDb, ids: Sequence[str]) -> list[LedgerRow]:
    """Lock ledger rows through the primary key in tx_id order, the order every worker takes
    them (send_open). A locking read through tx_ledger_status_idx would lock them in
    first_arrival_at order, and MySQL locks the index record before the row: either closes a
    cycle with a worker merging a late record. The caller checks the status again under the lock
    and changes the rows with ``_update_locked``. Both statements have the primary key as their
    only condition, so no other index can serve them."""
    d = db.dialect
    rows: list[LedgerRow] = []
    for chunk in statement_chunks(sorted(ids), 1, d, max_rows=TX_PER_STATEMENT):
        rows += [_row(r) for r in db.fetchall(
            _SELECT.format(table=d.meta("tx_ledger")) + f" WHERE tx_id IN ({', '.join(['%s'] * len(chunk))}) "
            "ORDER BY tx_id FOR UPDATE", list(chunk))]
    return rows


def _update_locked(db: TargetDb, sql: str, ids: Sequence[str]) -> int:
    """``sql`` + ``WHERE tx_id IN (...)`` on rows this transaction has locked and checked already.
    No other condition: on MySQL one on status could read through tx_ledger_status_idx and wait
    for rows outside the set (locked by a worker that waits for one of these)."""
    changed = 0
    for chunk in statement_chunks(sorted(ids), 1, db.dialect, max_rows=TX_PER_STATEMENT):
        changed += db.execute(sql + f" WHERE tx_id IN ({', '.join(['%s'] * len(chunk))})", list(chunk))
    return changed


def timeout_open(db: TargetDb, arrived_before: datetime, limit: int = 1000) -> list[LedgerRow]:
    """``open`` transactions whose first record arrived before ``arrived_before`` become
    ``incomplete`` (19-3). The caller holds the lease and commits."""
    d = db.dialect
    candidates = [r[0] for r in db.fetchall(           # not locked: the lock goes by primary key (_lock)
        f"SELECT tx_id FROM {d.meta('tx_ledger')} WHERE status = 'open' AND first_arrival_at < %s "
        "ORDER BY tx_id LIMIT %s", (to_db_time(arrived_before, d), limit))]
    cutoff = as_utc(arrived_before)
    assert cutoff is not None
    rows = [r for r in _lock(db, candidates) if r.status == "open" and r.first_arrival_at < cutoff]
    if rows:
        _update_locked(db, f"UPDATE {d.meta('tx_ledger')} SET status = 'incomplete'", [r.tx_id for r in rows])
    return rows


def gc(db: TargetDb, arrived_before: datetime, limit: int = 10_000) -> int:
    """Delete ``complete`` and ``acked`` rows of transactions Kinesis no longer holds (19-4).

    Kept that long so a duplicate record re-read from Kinesis finds its transaction complete
    instead of opening a new row that would turn ``incomplete``."""
    d = db.dialect
    table = d.meta("tx_ledger")
    cutoff = to_db_time(arrived_before, d)
    candidates = [r[0] for r in db.fetchall(           # not locked: the lock goes by primary key (_lock)
        f"SELECT tx_id FROM {table} WHERE status IN ('complete', 'acked') AND first_arrival_at < %s "
        "ORDER BY tx_id LIMIT %s", (cutoff, limit))]
    before = as_utc(arrived_before)
    assert before is not None
    gone = [r.tx_id for r in _lock(db, candidates) if r.status in ("complete", "acked") and r.first_arrival_at < before]
    if not gone:
        return 0
    return _update_locked(db, d.delete_by_key("tx_ledger"), gone)


def counts(db: TargetDb) -> dict[str, int]:
    found = {status: 0 for status in STATUSES}
    for status, count in db.fetchall(f"SELECT status, count(*) FROM {db.dialect.meta('tx_ledger')} GROUP BY status"):
        found[status] = int(count)
    return found


def show(db: TargetDb, statuses: Sequence[str] = ("incomplete",), limit: int = 50) -> list[LedgerRow]:
    d = db.dialect
    return [_row(r) for r in db.fetchall(
        _SELECT.format(table=d.meta("tx_ledger")) + f" WHERE status IN ({', '.join(['%s'] * len(statuses))}) "
        "ORDER BY first_arrival_at, tx_id LIMIT %s", [*statuses, limit])]


def ack(db: TargetDb, tx_ids: Optional[Sequence[str]]) -> int:
    """``incomplete`` -> ``acked`` after investigation (19-4). ``None`` acknowledges all of them."""
    d = db.dialect
    if tx_ids is None:                                  # not locked: the lock goes by primary key (_lock)
        tx_ids = [r[0] for r in db.fetchall(
            f"SELECT tx_id FROM {d.meta('tx_ledger')} WHERE status = 'incomplete' ORDER BY tx_id")]
    incomplete = [r.tx_id for r in _lock(db, sorted(set(tx_ids))) if r.status == "incomplete"]
    if not incomplete:
        return 0
    return _update_locked(db, f"UPDATE {d.meta('tx_ledger')} SET status = 'acked'", incomplete)
