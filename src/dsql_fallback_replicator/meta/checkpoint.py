# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Shard checkpoints in ``_dfr_meta.checkpoint`` (requirements 7-1, 7-5, 7-9; design §3.8, §3.11, §3.12).

A checkpoint moves only inside the batch transaction that applied the records it covers,
so it can never be ahead of the data.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from ..source.kinesis import IteratorPosition, ShardInfo
from ..source.retention import ShardProgress
from ..target.db import Pending, TargetDb, as_utc, to_db_time


def _parents_param(db: TargetDb, parents: tuple[str, ...]) -> object:
    return json.dumps(list(parents)) if db.dialect.is_mysql else list(parents)


def _parents_value(db: TargetDb, value: object) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, (str, bytes, bytearray)):
        return tuple(json.loads(value))
    return tuple(value)  # type: ignore[arg-type]


def ensure_shards(db: TargetDb, shards: Iterable[ShardInfo]) -> int:
    """Insert a row for every shard not seen before. Commits. Returns the number added."""
    d = db.dialect
    table = d.meta("checkpoint")
    added = 0
    for shard in shards:
        if d.is_mysql:
            sql = (f"INSERT IGNORE INTO {table} (`shard_id`, `parent_shard_ids`) VALUES (%s, CAST(%s AS JSON))")
        else:
            sql = (f"INSERT INTO {table} (shard_id, parent_shard_ids) VALUES (%s, %s) "
                   "ON CONFLICT (shard_id) DO NOTHING")
        added += db.execute(sql, (shard.shard_id, _parents_param(db, shard.parents)))
    db.commit()
    return added


def load_progress(db: TargetDb) -> dict[str, ShardProgress]:
    rows = db.fetchall(
        "SELECT shard_id, parent_shard_ids, sequence_number, last_arrival_at, caught_up_at, closed, "
        f"reset_position, reset_at FROM {db.dialect.meta('checkpoint')} ORDER BY shard_id"
    )
    return {
        shard_id: ShardProgress(
            shard_id=shard_id,
            parent_shard_ids=_parents_value(db, parents),
            sequence_number=sequence,
            last_arrival_at=as_utc(arrival),
            caught_up_at=as_utc(caught_up),
            closed=bool(closed),
            reset_position=reset_position,
            reset_at=as_utc(reset_at),
        )
        for shard_id, parents, sequence, arrival, caught_up, closed, reset_position, reset_at in rows
    }


def stream_position(progress: Iterable[ShardProgress]) -> Optional[datetime]:
    """Stream time: every open shard has been read up to at least this Kinesis arrival time.

    Timeouts for records spread over shards (fragments, transactions) use this instead of
    the wall clock, so a shard that lags during a catch-up is waited for. None while an open
    shard has not been read at all (its records may be the missing ones)."""
    times: list[datetime] = []
    for shard in progress:
        if shard.closed:
            continue
        known = [t for t in (shard.last_arrival_at, shard.caught_up_at) if t is not None]
        if not known:
            return None
        times.append(max(known))
    return min(times) if times else None


def applied_through(progress: Mapping[str, ShardProgress]) -> Optional[datetime]:
    """A time T such that every record that arrived in Kinesis before T has been applied, on every
    shard that can still hold records. None when that is not known. Continuous verification
    waits for it before it records a difference.

    A shard's position is ``max(last_arrival_at, caught_up_at)``: the arrival time of the last
    record it applied, or the time a read found nothing more. Both are committed in the batch
    transaction, so the position never runs ahead of the data. A closed shard holds nothing
    more once its children are in the checkpoint. Without them the records written after the
    split are in shards nobody has listed yet (discover adds them within a minute), so the
    answer is unknown. So is an open shard that was never read (a child waiting for its parent,
    or a reset shard).

    ``stream_position`` (hold retries) leaves closed shards out altogether; this must not: right
    after a split the only shards it would see are the ones that were not split."""
    positions = shard_positions(progress)
    if not positions or any(p is None for p in positions.values()):
        return None
    return min(p for p in positions.values() if p is not None)


def shard_positions(progress: Mapping[str, ShardProgress]) -> dict[str, Optional[datetime]]:
    """``applied_through`` per shard that counts: the shard's position, None when unknown."""
    with_children = {p for s in progress.values() for p in s.parent_shard_ids}
    out: dict[str, Optional[datetime]] = {}
    for shard_id, shard in progress.items():
        if shard.closed:
            if shard_id not in with_children:
                out[shard_id] = None
            continue
        known = [t for t in (shard.last_arrival_at, shard.caught_up_at) if t is not None]
        out[shard_id] = max(known) if known else None
    return out


def behind(progress: Mapping[str, ShardProgress], moment: datetime) -> list[str]:
    """The shards that keep ``applied_through`` before ``moment``, in shard order."""
    return sorted(s for s, p in shard_positions(progress).items() if p is None or p < moment)


def advance(db: TargetDb, shard_id: str, owner_id: str, *, sequence_number: Optional[str],
            last_ts_ns: Optional[int], last_arrival_at: Optional[datetime], caught_up_at: Optional[datetime],
            closed: bool) -> None:
    """Inside the batch transaction (step 6). Fields that are None keep their stored value."""
    sent = send_advance(db, shard_id, owner_id, sequence_number=sequence_number, last_ts_ns=last_ts_ns,
                        last_arrival_at=last_arrival_at, caught_up_at=caught_up_at, closed=closed)
    db.sync()
    check_advanced(sent, shard_id)


def check_advanced(sent: Pending, shard_id: str) -> None:
    """After the sync: the checkpoint row was there."""
    if sent.rowcount != 1:
        raise RuntimeError(f"checkpoint row for {shard_id} is missing")


def send_advance(db: TargetDb, shard_id: str, owner_id: str, *, sequence_number: Optional[str],
                 last_ts_ns: Optional[int], last_arrival_at: Optional[datetime], caught_up_at: Optional[datetime],
                 closed: bool) -> Pending:
    """``advance`` without waiting: ``check_advanced`` after the sync."""
    d = db.dialect
    params = (
        sequence_number,
        last_ts_ns,
        to_db_time(last_arrival_at, d) if last_arrival_at else None,
        to_db_time(caught_up_at, d) if caught_up_at else None,
        closed,
        owner_id,
        shard_id,
    )
    return db.send(
        f"UPDATE {d.meta('checkpoint')} SET "
        "sequence_number = COALESCE(%s, sequence_number), "
        "last_ts_ns = COALESCE(%s, last_ts_ns), "
        "last_arrival_at = COALESCE(%s, last_arrival_at), "
        "caught_up_at = COALESCE(%s, caught_up_at), "
        "closed = (closed OR %s), "
        f"lease_owner = %s, committed_at = {d.now}, "
        # A sequence number supersedes a reset position. COALESCE gives the new sequence number
        # on both engines (PostgreSQL SET sees the old row, MySQL the columns already assigned).
        "reset_position = CASE WHEN COALESCE(%s, sequence_number) IS NULL THEN reset_position ELSE NULL END, "
        "reset_at = CASE WHEN COALESCE(%s, sequence_number) IS NULL THEN reset_at ELSE NULL END "
        "WHERE shard_id = %s",
        params[:-1] + (sequence_number, sequence_number, shard_id),
    )


TRIM_HORIZON, AT_TIMESTAMP = "trim-horizon", "at-timestamp"


def start_position(progress: ShardProgress, default: IteratorPosition) -> IteratorPosition:
    """Where a shard without a sequence number starts: its reset position, else the configured one."""
    if progress.reset_position == TRIM_HORIZON:
        return IteratorPosition.trim_horizon()
    if progress.reset_position == AT_TIMESTAMP and progress.reset_at is not None:
        return IteratorPosition.at_timestamp(progress.reset_at)
    return default


def reset(db: TargetDb, shard: ShardInfo, position: str, reset_at: datetime) -> None:
    """``admin checkpoint reset`` (7-6): forget the shard's progress. No commit."""
    d = db.dialect
    table = d.meta("checkpoint")
    values = (shard.shard_id, _parents_param(db, shard.parents), position, to_db_time(reset_at, d))
    if d.is_mysql:
        db.execute(f"INSERT INTO {table} (`shard_id`, `parent_shard_ids`, `reset_position`, `reset_at`, "
                   f"`committed_at`) VALUES (%s, CAST(%s AS JSON), %s, %s, {d.now}) AS new ON DUPLICATE KEY UPDATE "
                   "`sequence_number` = NULL, `last_ts_ns` = NULL, `last_arrival_at` = NULL, `caught_up_at` = NULL, "
                   "`closed` = 0, `lease_owner` = NULL, `parent_shard_ids` = new.`parent_shard_ids`, "
                   "`reset_position` = new.`reset_position`, `reset_at` = new.`reset_at`, "
                   "`committed_at` = new.`committed_at`", values)
    else:
        db.execute(f"INSERT INTO {table} (shard_id, parent_shard_ids, reset_position, reset_at, committed_at) "
                   f"VALUES (%s, %s, %s, %s, {d.now}) ON CONFLICT (shard_id) DO UPDATE SET sequence_number = NULL, "
                   "last_ts_ns = NULL, last_arrival_at = NULL, caught_up_at = NULL, closed = false, "
                   "lease_owner = NULL, parent_shard_ids = EXCLUDED.parent_shard_ids, "
                   "reset_position = EXCLUDED.reset_position, reset_at = EXCLUDED.reset_at, "
                   "committed_at = EXCLUDED.committed_at", values)


def remove_except(db: TargetDb, shard_ids: Iterable[str]) -> int:
    """Delete the rows of shards that are no longer in the stream. No commit."""
    keep = sorted(set(shard_ids))
    table = db.dialect.meta("checkpoint")
    if not keep:
        return db.execute(f"DELETE FROM {table}")
    return db.execute(f"DELETE FROM {table} WHERE shard_id NOT IN ({', '.join(['%s'] * len(keep))})", keep)


@dataclass(frozen=True)
class CheckpointRow:
    shard_id: str
    parent_shard_ids: tuple[str, ...]
    sequence_number: Optional[str]
    last_ts_ns: Optional[int]
    last_arrival_at: Optional[datetime]
    caught_up_at: Optional[datetime]
    closed: bool
    lease_owner: Optional[str]
    committed_at: Optional[datetime]
    reset_position: Optional[str]
    reset_at: Optional[datetime]


def rows(db: TargetDb) -> list[CheckpointRow]:
    """Every checkpoint row, for ``admin checkpoint show`` (7-5)."""
    result = db.fetchall(
        "SELECT shard_id, parent_shard_ids, sequence_number, last_ts_ns, last_arrival_at, caught_up_at, closed, "
        f"lease_owner, committed_at, reset_position, reset_at FROM {db.dialect.meta('checkpoint')} ORDER BY shard_id")
    return [CheckpointRow(r[0], _parents_value(db, r[1]), r[2], int(r[3]) if r[3] is not None else None,
                          as_utc(r[4]), as_utc(r[5]), bool(r[6]), r[7], as_utc(r[8]), r[9], as_utc(r[10]))
            for r in result]
