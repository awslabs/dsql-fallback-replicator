# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Single-instance lease (requirements 3-10 to 3-14, 7-12) and the rollback freeze (18-10).

Every time comparison happens in SQL against the target database clock, never the
local clock, so clock skew between EC2 instances cannot decide who owns the lease.
Every lease UPDATE increments ``heartbeat_seq`` so the row always changes: MySQL
reports an unchanged row as 0 affected rows (design §3.8).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Optional

from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..host import ProcessIdentity, parse_owner_id, pid_alive, readable_owner
from ..runnable import dfr
from ..target.db import TargetDb, as_utc


class LeaseHeldError(ReplicatorError):
    """Another live replicator owns the lease.

    Not a crash: a standby instance is refused every ``RestartSec`` until the owner's lease
    expires (runbook d). Counting these would write the sentinel just before it could take over."""

    counts_as_crash = False


class LeaseLostError(ReplicatorError):
    """This replicator no longer owns the lease."""


class FrozenError(ReplicatorError):
    """``rollback --apply`` froze replication; the target now belongs to the application."""

    default_exit_code = ExitCode.FROZEN


@dataclass(frozen=True)
class LeaseState:
    owner_id: Optional[str]
    instance_id: Optional[str]
    acquired_at: Optional[datetime]
    heartbeat_at: Optional[datetime]
    seconds_since_heartbeat: Optional[float]
    ttl_seconds: int
    heartbeat_seq: int
    frozen_at: Optional[datetime]
    frozen_by: Optional[str]
    frozen_reason: Optional[str]

    @property
    def held(self) -> bool:
        """Owned by someone whose heartbeat is younger than the TTL."""
        if self.owner_id is None or self.seconds_since_heartbeat is None:
            return False
        return self.seconds_since_heartbeat <= self.ttl_seconds


class Decision(Enum):
    TAKE_FREE = "free"
    TAKE_OWN = "already ours"
    TAKE_EXPIRED = "expired"
    TAKE_CRASHED_SAME_HOST = "previous owner on this host is gone"
    REFUSE_HELD = "held"
    REFUSE_FROZEN = "frozen"


def decide(state: LeaseState, me: ProcessIdentity, is_alive: Callable[[int], bool] = pid_alive) -> Decision:
    if state.frozen_at is not None:
        return Decision.REFUSE_FROZEN
    if state.owner_id is None:
        return Decision.TAKE_FREE
    if state.owner_id == me.owner_id:
        return Decision.TAKE_OWN
    if not state.held:
        return Decision.TAKE_EXPIRED
    owner_instance, owner_pid = parse_owner_id(state.owner_id)
    if owner_instance == me.instance_id and owner_pid is not None:
        # Our own PID in someone else's owner id means that process is gone and the PID was reused.
        if owner_pid == me.pid or not is_alive(owner_pid):
            return Decision.TAKE_CRASHED_SAME_HOST
    return Decision.REFUSE_HELD


def read_state(db: TargetDb, *, for_update: bool = False) -> LeaseState:
    d = db.dialect
    row = db.fetchone(
        f"SELECT owner_id, instance_id, acquired_at, heartbeat_at, {d.seconds_since('heartbeat_at')}, "
        f"ttl_seconds, heartbeat_seq, frozen_at, frozen_by, frozen_reason "
        f"FROM {d.meta('lease')} WHERE id = 1{' FOR UPDATE' if for_update else ''}"
    )
    if row is None:
        raise ReplicatorError(
            "the lease row is missing from _dfr_meta.lease",
            why="the state store was created incompletely",
            action="init repairs it",
            commands=(dfr("init"),),
        )
    return LeaseState(
        owner_id=row[0],
        instance_id=row[1],
        acquired_at=as_utc(row[2]),
        heartbeat_at=as_utc(row[3]),
        seconds_since_heartbeat=float(row[4]) if row[4] is not None else None,
        ttl_seconds=int(row[5]),
        heartbeat_seq=int(row[6]),
        frozen_at=as_utc(row[7]),
        frozen_by=row[8],
        frozen_reason=row[9],
    )


def queue_ahead_of_batches(db: TargetDb) -> None:
    """First statement of every transaction that UPDATEs the lease row (PostgreSQL only).

    Batch transactions hold the lease row FOR SHARE (``check_for_batch``). PostgreSQL grants a
    new FOR SHARE at once while only share lockers hold the row, even when an UPDATE already
    waits for it, so overlapping batches can keep a heartbeat, takeover or freeze waiting
    without bound. Table locks are granted in order instead: once this EXCLUSIVE request
    waits, later batches (their FOR SHARE takes ROW SHARE on the table) queue behind it, and it
    is granted as soon as the batches already running have ended. Plain reads (``status``) take
    ACCESS SHARE and are not blocked. InnoDB queues record locks in order and needs nothing.
    """
    if not db.dialect.is_mysql:
        db.execute(f"LOCK TABLE {db.dialect.meta('lease')} IN EXCLUSIVE MODE")


def acquire(
    db: TargetDb,
    me: ProcessIdentity,
    ttl_seconds: int,
    *,
    is_alive: Callable[[int], bool] = pid_alive,
) -> Decision:
    """Take the lease or raise LeaseHeldError / FrozenError. Commits on success."""
    d = db.dialect
    with db.transaction():
        queue_ahead_of_batches(db)
        state = read_state(db, for_update=True)
        decision = decide(state, me, is_alive)
        if decision is Decision.REFUSE_FROZEN:
            raise frozen_error(state)
        if decision is Decision.REFUSE_HELD:
            raise _held_error(state, me)
        db.execute(
            f"UPDATE {d.meta('lease')} SET owner_id = %s, instance_id = %s, acquired_at = {d.now}, "
            f"heartbeat_at = {d.now}, heartbeat_seq = heartbeat_seq + 1, ttl_seconds = %s WHERE id = 1",
            (me.owner_id, me.instance_id, ttl_seconds),
        )
    return decision


def heartbeat(db: TargetDb, owner_id: str) -> None:
    """Renew the lease. Raises LeaseLostError or FrozenError when it is no longer ours."""
    d = db.dialect
    queue_ahead_of_batches(db)
    changed = db.execute(
        f"UPDATE {d.meta('lease')} SET heartbeat_at = {d.now}, heartbeat_seq = heartbeat_seq + 1 "
        "WHERE id = 1 AND owner_id = %s AND frozen_at IS NULL",
        (owner_id,),
    )
    if changed == 1:
        db.commit()
        return
    db.rollback()
    state = read_state(db)
    db.rollback()
    if state.frozen_at is not None:
        raise frozen_error(state)
    raise LeaseLostError(
        "this replicator lost its lease",
        why=f"the lease is now held by {state.owner_id or 'nobody'}",
        action="another replicator may be running against this target: check status before starting replication "
               "again",
        commands=(dfr("status"),),
    )


def check_for_batch(db: TargetDb, owner_id: str) -> None:
    """First locking statement of every batch transaction (requirement 3-14; design §3.8, D12).

    A shared lock on the lease row: takeover and freeze UPDATEs (exclusive) wait for open
    batches and vice versa, while this instance's workers commit in parallel. On PostgreSQL the
    writers queue an exclusive table lock first (``queue_ahead_of_batches``) so a steady stream
    of overlapping batches cannot starve them. On failure the
    transaction is rolled back and LeaseLostError or FrozenError is raised.
    """
    sql, params = batch_lease_statement(db, owner_id)
    if db.fetchone(sql, params) is None:
        raise_not_held(db)


def batch_lease_statement(db: TargetDb, owner_id: str) -> tuple[str, tuple[str]]:
    """The statement of ``check_for_batch``: one row when this owner holds an unfrozen lease."""
    return (f"SELECT 1 FROM {db.dialect.meta('lease')} WHERE id = 1 AND owner_id = %s AND frozen_at IS NULL "
            "FOR SHARE", (owner_id,))


def raise_not_held(db: TargetDb) -> None:
    """``batch_lease_statement`` found no row: roll back and raise FrozenError or LeaseLostError."""
    db.rollback()
    state = read_state(db)
    db.rollback()
    if state.frozen_at is not None:
        raise frozen_error(state)
    raise LeaseLostError(
        "this replicator lost its lease; the batch was not committed",
        why=f"the lease is now held by {state.owner_id or 'nobody'}",
        action="another replicator may be running against this target: check status before starting replication "
               "again",
        commands=(dfr("status"),),
    )


def check_not_frozen(db: TargetDb) -> None:
    """The lease check of a writer that is not the replicator (``admin resync``): the same
    shared lock, so a rollback freeze waits for its open transaction and then stops it, but no
    ownership. Last-writer-wins makes writing next to a running ``run`` safe (design §12)."""
    d = db.dialect
    row = db.fetchone(f"SELECT 1 FROM {d.meta('lease')} WHERE id = 1 AND frozen_at IS NULL FOR SHARE")
    if row is not None:
        return
    db.rollback()
    state = read_state(db)
    db.rollback()
    raise frozen_error(state)


def check_writer(db: TargetDb, owner_id: Optional[str]) -> None:
    if owner_id is None:
        check_not_frozen(db)
    else:
        check_for_batch(db, owner_id)


def release(db: TargetDb, owner_id: str) -> bool:
    """Give the lease up so the next run can start at once. True when it was ours."""
    d = db.dialect
    queue_ahead_of_batches(db)
    changed = db.execute(
        f"UPDATE {d.meta('lease')} SET owner_id = NULL, instance_id = NULL, acquired_at = NULL, "
        "heartbeat_at = NULL, heartbeat_seq = heartbeat_seq + 1 WHERE id = 1 AND owner_id = %s",
        (owner_id,),
    )
    db.commit()
    return changed == 1


def freeze(db: TargetDb, frozen_by: str, reason: str) -> tuple[LeaseState, bool]:
    """``rollback --apply``: hand the target to the application (18-10). Commits.

    The exclusive row lock waits for every open batch (they hold the row FOR SHARE, D12);
    each later batch sees ``frozen_at`` and rolls back, so once this returns no replicator
    write can commit. Returns the state and whether this call froze it (False: it already was;
    the first freeze's time and reason are kept)."""
    d = db.dialect
    queue_ahead_of_batches(db)
    changed = db.execute(
        f"UPDATE {d.meta('lease')} SET frozen_at = {d.now}, frozen_by = %s, frozen_reason = %s, "
        "heartbeat_seq = heartbeat_seq + 1 WHERE id = 1 AND frozen_at IS NULL", (frozen_by, reason))
    db.commit()
    state = read_state(db)
    db.rollback()
    return state, changed == 1


def unfreeze(db: TargetDb, record: Callable[[LeaseState], object]) -> LeaseState:
    """``admin state unfreeze --yes``: returns the state before. ``record`` writes the unfreeze's row
    from that state in the same transaction, without a commit of its own: a Ctrl-C or a lost
    connection never leaves the freeze lifted with no row (the marker of a return to DSQL). Commits."""
    d = db.dialect
    with db.transaction():
        queue_ahead_of_batches(db)
        before = read_state(db, for_update=True)
        db.execute(f"UPDATE {d.meta('lease')} SET frozen_at = NULL, frozen_by = NULL, frozen_reason = NULL, "
                   "heartbeat_seq = heartbeat_seq + 1 WHERE id = 1")
        record(before)
    return before


def frozen_detail(state: LeaseState) -> str:
    """``frozen at 2026-12-02 09:00 UTC by ops: DSQL incident``: when, by whom and why, as a person
    reads a moment (STYLE rule 4; the 2026-12-07 output review, finding F13: never isoformat)."""
    when = f"{as_utc(state.frozen_at).astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC" if state.frozen_at \
        else "an unknown time"
    detail = f"frozen at {when} by {readable_owner(state.frozen_by)}"
    reason = (state.frozen_reason or "").strip().rstrip(".")
    return f"{detail}: {reason}" if reason else detail


def frozen_error(state: LeaseState) -> FrozenError:
    return FrozenError(
        "replication is frozen by rollback",
        why=f"{frozen_detail(state)}; the target now receives the application's writes, which replaying DSQL "
            "changes would overwrite",
        # Not a command: lifting the freeze is part of a new migration (health.ACTIONS["frozen"]).
        action="do not resume replication; to return to DSQL, follow its steps (runbook, Returning to DSQL after "
               "a rollback): they lift the freeze, then rebuild every table",
    )


def _held_error(state: LeaseState, me: ProcessIdentity) -> LeaseHeldError:
    from ..cli.output import format_duration

    owner_instance, owner_pid = parse_owner_id(state.owner_id or "")
    seconds = state.seconds_since_heartbeat
    age = f"{format_duration(seconds)} ago" if seconds is not None else "never"
    # In the operator's words, not "heartbeat" (STYLE, rules that stay; the 2026-12-07 output
    # review): when the owner last showed it is alive, and how long the lease waits for it.
    why = (
        f"owner {readable_owner(state.owner_id)}, last seen {age}; "
        f"its lease expires after {format_duration(state.ttl_seconds)} without a sign of life"
    )
    if owner_instance == me.instance_id and owner_pid is not None:
        why += f"; process {owner_pid} is still running on this host"
    return LeaseHeldError(
        "another replicator holds the lease",
        why=why,
        # STYLE rule 2 (X4): one lowercase fragment.
        action="only one replicator may write to this target: stop the other one, or wait for its lease to "
               "expire if it is gone",
    )
