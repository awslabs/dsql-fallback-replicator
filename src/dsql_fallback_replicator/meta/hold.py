# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Records held back by a non-PK UNIQUE conflict (requirements 20-6~11; design §3.9).

A held record is not applied and its watermark is not moved, so a retry is not mistaken
for a redelivery. Holds are retried with growing delays (5 s doubling to 60 s) and
dead-lettered after the hold timeout (20-9).

A newer record for the same key supersedes the hold (20-10). Held again, it replaces the hold
row; applied, it moves the key's watermark past the hold, which from then on is no hold any more
(``superseded``: not counted, not listed) and is due at once: the retrier finds it losing to the
watermark and removes it. Workers do not delete superseded holds themselves (design D79): that
was a second step of hold-row locks in a worker's transaction, before the inserts of its own held
records, and two workers took them in opposite orders.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from ..target.db import TargetDb, as_utc, row_bytes, statement_chunks

RETRY_BASE_SECONDS = 5
RETRY_CAP_SECONDS = 60
_CAP_EXPONENT = next(n for n in range(64) if RETRY_BASE_SECONDS * 2 ** n >= RETRY_CAP_SECONDS)   # 4


@dataclass(frozen=True)
class HeldRecord:
    id: int
    table_key: str
    pk: str
    ts_ns: int
    raw_json: str
    constraint_name: Optional[str]
    held_since: datetime
    attempts: int
    superseded: bool = False        # lost to an applied record of its key when read (due)


def superseded(d, alias: str = "h") -> str:
    """SQL condition: the hold row ``alias`` lost to an applied record of its key, the rule of
    ``lww.wins`` (held records are upserts: an applied upsert of the same ``ts_ns`` beats them, an
    applied delete only an older one). A plain read: no lock on the watermark."""
    live = "0" if d.is_mysql else "false"
    return (f"EXISTS (SELECT 1 FROM {d.meta('watermark')} sw WHERE sw.table_key = {alias}.table_key "
            f"AND sw.pk = {alias}.pk AND (sw.ts_ns > {alias}.ts_ns OR (sw.ts_ns = {alias}.ts_ns AND sw.deleted = {live})))")


def _seconds(d, expression: str) -> str:
    return (f"UTC_TIMESTAMP(6) + INTERVAL {expression} SECOND" if d.is_mysql
            else f"now() + ({expression}) * interval '1 second'")


ROWS_PER_STATEMENT = 2_000     # at most; fewer when the parameter or size limits need it


def insert(db: TargetDb, rows: Sequence[tuple[str, str, int, str, Optional[str]]]) -> int:
    """(table_key, pk, ts_ns, raw_json, constraint). A newer record replaces an older hold of the
    same key, which is discarded (20-10): the hold time, attempts and next try start again, so the
    newer record does not inherit a timeout that was about to expire."""
    if not rows:
        return 0
    rows = sorted(rows, key=lambda r: (r[0], r[1]))     # one deterministic order for every worker
    d = db.dialect
    table = d.meta("hold")
    first = _seconds(d, str(RETRY_BASE_SECONDS))
    columns = "(table_key, pk, ts_ns, raw_json, constraint_name, held_since, attempts, next_attempt_at)"
    # admin resync can hold a whole --chunk-rows chunk: split for PostgreSQL's 65,535 parameters
    # and MySQL's statement size
    for chunk in statement_chunks(rows, 5, d, max_rows=ROWS_PER_STATEMENT, row_size=row_bytes):
        placeholders = ", ".join([f"(%s, %s, %s, %s, %s, {d.now}, 0, {first})"] * len(chunk))
        params = [value for row in chunk for value in row]
        if d.is_mysql:
            newer = f"new.`ts_ns` > {table}.`ts_ns`"
            replaced = ", ".join(f"`{c}` = IF({newer}, new.`{c}`, {table}.`{c}`)" for c in (
                "raw_json", "constraint_name", "held_since", "attempts", "next_attempt_at"))
            db.execute(      # ts_ns last: MySQL assigns left to right and the others compare the old one
                f"INSERT INTO {table} {columns} VALUES {placeholders} AS new ON DUPLICATE KEY UPDATE "
                f"{replaced}, `ts_ns` = IF({newer}, new.`ts_ns`, {table}.`ts_ns`)",
                params)
        else:
            db.execute(
                f"INSERT INTO {table} AS h {columns} VALUES {placeholders} ON CONFLICT (table_key, pk) DO UPDATE SET "
                "ts_ns = EXCLUDED.ts_ns, raw_json = EXCLUDED.raw_json, constraint_name = EXCLUDED.constraint_name, "
                "held_since = EXCLUDED.held_since, attempts = EXCLUDED.attempts, "
                "next_attempt_at = EXCLUDED.next_attempt_at WHERE h.ts_ns < EXCLUDED.ts_ns",
                params)
    return len(rows)


def count(db: TargetDb) -> tuple[int, Optional[float]]:
    """Held records and the age of the oldest in seconds (20-11). Superseded holds are not counted:
    they wait only for the retrier to remove them."""
    d = db.dialect
    row = db.fetchone(f"SELECT count(*), {d.seconds_since('min(held_since)')} FROM {d.meta('hold')} h "
                      f"WHERE NOT {superseded(d)}")
    if not row:
        return 0, None
    return int(row[0]), float(row[1]) if row[1] is not None else None


def due(db: TargetDb, limit: int = 500) -> list[HeldRecord]:
    """Holds whose next try has come with every other hold of their table, and superseded ones at
    once (the retry removes them).

    Holds that block each other (a swap split across batches) resolve only in one retry batch
    (20-8). Held seconds apart, they keep retry times of their own: each round retried one of
    them alone, which still conflicted with the other's old value, until both timed out to the
    DLQ. Retried together, they are also postponed together from then on."""
    d = db.dialect
    table = d.meta("hold")
    rows = db.fetchall(
        f"SELECT id, table_key, pk, ts_ns, raw_json, constraint_name, held_since, attempts, {superseded(d)} "
        f"FROM {table} h WHERE h.next_attempt_at <= {d.now} OR {superseded(d)} "
        f"OR EXISTS (SELECT 1 FROM {table} o WHERE o.table_key = h.table_key AND o.next_attempt_at <= {d.now}) "
        f"ORDER BY table_key, pk LIMIT {int(limit)}")
    return [HeldRecord(int(r[0]), r[1], r[2], int(r[3]), r[4], r[5], as_utc(r[6]), int(r[7]), bool(r[8]))  # type: ignore[arg-type]
            for r in rows]


def of_table(db: TargetDb, table_key: str, *, after_pk: Optional[str] = None,
             limit: int = ROWS_PER_STATEMENT) -> list[HeldRecord]:
    """The holds of one target table in key order, after ``after_pk``, with whether each lost to an
    applied record already (``superseded``): what a resync retries at the table's end (D45). A
    plain read: no lock."""
    d = db.dialect
    where, params = "h.table_key = %s", [table_key]
    if after_pk is not None:
        where += " AND h.pk > %s"
        params.append(after_pk)
    rows = db.fetchall(
        f"SELECT id, table_key, pk, ts_ns, raw_json, constraint_name, held_since, attempts, {superseded(d)} "
        f"FROM {d.meta('hold')} h WHERE {where} ORDER BY h.pk LIMIT {int(limit)}", params)
    return [HeldRecord(int(r[0]), r[1], r[2], int(r[3]), r[4], r[5],  # type: ignore[arg-type]
                       as_utc(r[6]), int(r[7]), bool(r[8])) for r in rows]


def count_table(db: TargetDb, table_key: str) -> int:
    """The records of one target table still held (superseded holds are not counted, as in ``count``)."""
    d = db.dialect
    row = db.fetchone(f"SELECT count(*) FROM {d.meta('hold')} h WHERE h.table_key = %s AND NOT {superseded(d)}",
                      (table_key,))
    return int(row[0]) if row else 0


def restart_timeout(db: TargetDb, table_key: str) -> int:
    """The holds of one target table start their timeout again: held since now, no attempt yet, the
    next try in ``RETRY_BASE_SECONDS``. A resync leaves the holds of a table it reloaded so: the
    value they wait for may be freed only by changes made after the reload (D45). The caller
    commits; returns the rows changed."""
    d = db.dialect
    return db.execute(f"UPDATE {d.meta('hold')} SET held_since = {d.now}, attempts = 0, "
                      f"next_attempt_at = {_seconds(d, str(RETRY_BASE_SECONDS))} WHERE table_key = %s",
                      (table_key,))


class HoldsBusy(Exception):
    """A hold the retry wants to settle is locked by a worker right now: the retry is rolled back
    and tried again on the next round instead of waiting for that worker."""


def settle(db: TargetDb, postponed: Sequence[HeldRecord], removed: Sequence[HeldRecord]) -> set[int]:
    """After a retry: ``postponed`` holds failed again (next try after min(5 s · 2^attempts, 60 s),
    20-7), ``removed`` ones were applied, lost to the watermark or dead-lettered. This is the only
    place the retry touches hold rows.

    The retry never waits for a hold row: a worker keeps the hold rows it upserts locked until
    its batch commits, and meanwhile it may wait for rows the retry holds (watermarks, target
    rows). The rows are locked with SKIP LOCKED; when one of them is locked (it still exists),
    ``HoldsBusy`` rolls the retry back and the next round tries again.

    Only the very records that were retried are settled: a worker may have replaced a hold with a
    newer record of the same key in the meantime (the upsert keeps the row's id), and that one
    stays held. A hold that a newer applied record superseded meanwhile (``superseded``, checked
    under the lock) is deleted whatever the retry found. Returns the ids of the replaced and the
    superseded holds: their records get no dead letter."""
    d = db.dialect
    table = d.meta("hold")
    wanted = {(h.table_key, h.pk): h for h in (*postponed, *removed)}
    if not wanted:
        return set()
    keys = sorted(wanted)
    found: dict[tuple[str, str], tuple[int, int]] = {}
    # MySQL keeps the rows by id with (table_key, pk) in a unique index, and a worker's upsert
    # locks that index entry before the row. Read through it, so this locks the entry as well
    # (a table scan, chosen for a few rows, would lock only the rows) and the DELETE below needs
    # no lock a worker could hold while it waits for one of these rows.
    hint = " FORCE INDEX (hold_table_pk)" if d.is_mysql else ""
    lost: set[tuple[str, str]] = set()
    for chunk in statement_chunks(keys, 2, d, max_rows=ROWS_PER_STATEMENT, row_size=row_bytes):
        rows = db.fetchall(f"SELECT h.table_key, h.pk, h.id, h.ts_ns, {superseded(d)} FROM {table} AS h{hint} "
                           f"WHERE (h.table_key, h.pk) IN ({', '.join(['(%s, %s)'] * len(chunk))}) "
                           "FOR UPDATE OF h SKIP LOCKED", [v for key in chunk for v in key])
        found.update({(r[0], r[1]): (int(r[2]), int(r[3])) for r in rows})
        lost.update((r[0], r[1]) for r in rows if r[4])
    missing = [key for key in keys if key not in found]
    for chunk in statement_chunks(missing, 2, d, max_rows=ROWS_PER_STATEMENT, row_size=row_bytes):
        if db.fetchall(f"SELECT id FROM {table} WHERE (table_key, pk) IN ({', '.join(['(%s, %s)'] * len(chunk))})",
                       [v for key in chunk for v in key]):       # a plain read: locked by a worker, not gone
            from ..cli.output import count     # no "(s)" (STYLE rule 3, X15)

            busy = "is" if len(missing) == 1 else "are"
            raise HoldsBusy(f"{count(len(missing), 'hold')} {busy} locked by a worker; retried on the next round")

    def unchanged(h: HeldRecord) -> bool:
        return found.get((h.table_key, h.pk)) == (h.id, h.ts_ns)

    def keeps(h: HeldRecord) -> bool:              # still the retried record, still a hold
        return unchanged(h) and (h.table_key, h.pk) not in lost

    # next_attempt_at first: MySQL evaluates SET left to right (PostgreSQL from the old row), so
    # both compute the delay from the attempts before this one. The exponent stops where the cap
    # is reached: 2^attempts overflows a double after 1,023 attempts (an error, not a delay).
    exponent = f"LEAST(attempts, {_CAP_EXPONENT})"
    delay = (f"LEAST({RETRY_CAP_SECONDS}, {RETRY_BASE_SECONDS} * POW(2, {exponent}))" if d.is_mysql
             else f"least({RETRY_CAP_SECONDS}, {RETRY_BASE_SECONDS} * power(2, {exponent}))")
    gone = [h for h in wanted.values() if unchanged(h) and (h.table_key, h.pk) in lost]
    for ids, sql in (([h.id for h in postponed if keeps(h)],
                      f"UPDATE {table} SET next_attempt_at = {_seconds(d, delay)}, attempts = attempts + 1"),
                     ([h.id for h in (*removed, *gone) if unchanged(h)], d.delete_by_key("hold"))):
        ids = sorted(set(ids))
        for part in statement_chunks(ids, 1, d, max_rows=ROWS_PER_STATEMENT):
            db.execute(sql + f" WHERE id IN ({', '.join(['%s'] * len(part))})", list(part))
    return {h.id for h in wanted.values() if not keeps(h)}
