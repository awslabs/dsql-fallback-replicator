# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Time to data loss and retention-loss detection (requirements 3-7, 8-12-1; design §3.12).

Kinesis does not report a checkpoint that fell out of retention: an ``AFTER_SEQUENCE_NUMBER``
iterator for a trimmed sequence number silently starts at the trim horizon. The replicator
therefore keeps a lower bound on the arrival time of the oldest record it has not applied,
and stops before that bound plus the retention period passes.

All bounds here are lower bounds. Overestimating the time left could hide data loss;
underestimating only warns early.

A longer retention period protects only records that had not expired yet when it was set:
raising the period after an outage does not bring trimmed records back. The replicator
therefore remembers each increase it saw (``RetentionIncrease``: when it first saw the longer
period, and the period before) and gives a record the longer period only if it was still
inside the old one at that moment. Seeing an increase late only makes the bound earlier.
A decrease takes effect at once in Kinesis and here.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Optional, Union

from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..runnable import Command, dfr

if TYPE_CHECKING:
    from .kinesis import IteratorPosition

# Absorbs EC2 clock vs. Kinesis ApproximateArrivalTimestamp differences and the
# approximate (not strictly monotonic) arrival times.
CLOCK_MARGIN = timedelta(seconds=60)

# A shard with no checkpoint starts reading this long before cutover_at (the 2026-12-09 CLI
# benchmark, rank 4). cutover_at is the admin shell's clock (the clone's script pins it), compared
# with Kinesis's arrival times: a clock up to 5 minutes fast still passes SigV4, whose window is 5
# minutes, and run would skip the application's first writes. A larger skew fails every AWS call,
# so it never reaches the host. What is read again before the cut over is the forward tail the
# clone already holds, written again with the same values under LWW ("earlier is safe").
START_MARGIN = timedelta(minutes=5)
MARGIN_TEXT = "5m"                      # START_MARGIN as format_duration writes it
_AT_CUTOVER = "cutover_at "


def first_read_at(cutover_at: datetime) -> datetime:
    """Where a shard with no checkpoint starts with ``baseline.start: at-timestamp``:
    ``START_MARGIN`` before ``cutover_at``. The one place the margin is applied: run's readers and
    run --dry-run's (``initial_position``) and the stream floor (``stream_floor``, so that the
    start judgement's ``start_before`` agrees with where run reads). Never to a reset position
    (``admin checkpoint reset --to``: ``checkpoint.start_position`` takes it as given), and the
    stored cutover_at stays as it is."""
    return cutover_at - START_MARGIN


def initial_position(start: str, cutover_at: Optional[datetime]) -> "IteratorPosition":
    """Where a shard with no checkpoint and no reset position starts: ``AT_TIMESTAMP`` of
    ``first_read_at(cutover_at)`` with ``baseline.start: at-timestamp``, else the trim horizon."""
    from .kinesis import IteratorPosition

    if start == "at-timestamp" and cutover_at is not None:
        return IteratorPosition.at_timestamp(first_read_at(cutover_at))
    return IteratorPosition.trim_horizon()


def with_margin(position: str) -> str:
    """Where run reads from, as a person reads it: the start judgement's ``cutover_at <time>``
    (``startup._position``) as ``5m before cutover_at <time>``; any other position (the
    checkpoints, a reset, the trim horizon) as it is. Already with the margin: as it is."""
    return f"{MARGIN_TEXT} before {position}" if position.startswith(_AT_CUTOVER) else position


@dataclass(frozen=True)
class CutoverDoubt:
    """A cut over time that is likely wrong (``cutover_doubt``): the item's code and text."""

    code: str
    text: str


# The item codes (runbook, "Why replication does not start").
BEFORE_STREAM = "cutover_before_stream"
AHEAD = "cutover_ahead"


def cutover_command() -> Command:
    """``dfr config set baseline.cutover_at='<cut over time>'``: the time to fill in between the
    quotes, given as dfr shows one (2026-12-03 04:59 UTC, spaces and all). dfr cannot know the time
    the clone was made, so the command keeps the placeholder (runnable.OPERATOR_PLACEHOLDERS)."""
    return Command("dfr config set baseline.cutover_at='<cut over time>'")


def cutover_doubt(cutover_at: Optional[datetime], *, stream_created_at: Optional[datetime], now: datetime,
                  declared: bool = True) -> Optional[CutoverDoubt]:
    """``cutover_at`` later than this host's clock plus ``START_MARGIN`` (the replicator would skip
    what is written before it), or, for a declared baseline (``declared``), before the Kinesis
    stream was created (no record holds the changes in between; in snapshot mode the resync loads
    every table anyway). None when neither, or nothing to judge."""
    from ..cli.output import when     # a moment a person reads (STYLE rule 4)

    if cutover_at is None:
        return None
    if cutover_at > now + START_MARGIN:
        return CutoverDoubt(AHEAD, f"cutover_at {when(cutover_at, now)} is later than this host's clock: the "
                            "replicator would skip what is written before it")
    if declared and stream_created_at is not None and cutover_at < stream_created_at:
        return CutoverDoubt(BEFORE_STREAM, f"cutover_at {when(cutover_at, now, ago=False)} is before the Kinesis "
                            f"stream was created ({when(stream_created_at, now, ago=False)}): no record holds the "
                            "changes in between")
    return None


@dataclass(frozen=True)
class ShardProgress:
    """The committed state of one shard (``_dfr_meta.checkpoint``)."""

    shard_id: str
    parent_shard_ids: tuple[str, ...] = ()
    sequence_number: Optional[str] = None
    last_arrival_at: Optional[datetime] = None
    caught_up_at: Optional[datetime] = None
    closed: bool = False                     # fully consumed after a split or merge
    # ``admin checkpoint reset`` (7-6): where the shard starts again while it has no sequence
    # number: "trim-horizon" or "at-timestamp" (``reset_at`` is that time); ``reset_at`` is also
    # the earliest arrival whose loss still counts (trim-horizon: the reset time).
    reset_position: Optional[str] = None
    reset_at: Optional[datetime] = None

    @property
    def consumed(self) -> bool:
        return self.sequence_number is not None or self.caught_up_at is not None


MAX_INCREASES = 20


@dataclass(frozen=True)
class RetentionIncrease:
    at: datetime            # when the replicator first saw the longer period
    before: timedelta       # the period until then


@dataclass(frozen=True)
class Retention:
    """The current period and the increases seen, oldest first."""

    period: timedelta
    increases: tuple[RetentionIncrease, ...] = ()

    def expires_at(self, arrival: datetime) -> datetime:
        """The earliest time a record that arrived at ``arrival`` can be gone."""
        for change in self.increases:
            if arrival + change.before <= change.at:
                return arrival + change.before      # it had expired before the period grew
        return arrival + self.period

    def observe(self, period: timedelta, now: datetime) -> "Retention":
        """The state after reading ``period`` from Kinesis at ``now``."""
        if period > self.period:
            return Retention(period, (self.increases + (RetentionIncrease(now, self.period),))[-MAX_INCREASES:])
        return Retention(period, self.increases)

    def as_cache(self) -> list[dict[str, Any]]:
        return [{"at": c.at.isoformat(), "before_seconds": int(c.before.total_seconds())} for c in self.increases]

    @classmethod
    def from_cache(cls, period: timedelta, increases: Optional[Sequence[Any]]) -> "Retention":
        parsed: list[RetentionIncrease] = []
        for item in increases or ():
            try:
                parsed.append(RetentionIncrease(datetime.fromisoformat(item["at"]),
                                                timedelta(seconds=int(item["before_seconds"]))))
            except (KeyError, TypeError, ValueError):
                continue
        return cls(period, tuple(sorted(parsed, key=lambda c: c.at)))


RetentionLike = Union[Retention, timedelta]


def as_retention(value: RetentionLike) -> Retention:
    return value if isinstance(value, Retention) else Retention(value)


def stream_floor(kinesis_created_at: datetime, cutover_at: Optional[datetime]) -> datetime:
    """No record that matters arrived before this: the stream did not exist, or the baseline holds it.
    With a cut over time, from where a shard with no checkpoint starts (``first_read_at``): run
    reads the margin's records too, so their expiry counts (an earlier floor only warns earlier)."""
    return max(kinesis_created_at, first_read_at(cutover_at)) if cutover_at is not None else kinesis_created_at


def lower_bound(shard: ShardProgress, shards: Mapping[str, ShardProgress], floor: datetime) -> datetime:
    """Every record of ``shard`` not yet applied arrived at or after this time."""
    if shard.consumed:
        times = [t for t in (shard.last_arrival_at, shard.caught_up_at) if t is not None]
        return max(times + [floor]) if times else floor
    # A child shard's records arrived after the split, so after every parent record, and after
    # every moment a parent was read to its tip while still open (its caught_up_at: the response
    # that closes a shard does not set it, ``PollResult.at_tip``). Without caught_up_at, a parent
    # that was idle for longer than the retention period would make its children look expired.
    parent_times = [max(t for t in (p.last_arrival_at, p.caught_up_at) if t is not None)
                    for p in (shards.get(pid) for pid in shard.parent_shard_ids)
                    if p is not None and (p.last_arrival_at is not None or p.caught_up_at is not None)]
    # After a reset the operator has accepted losing what arrived before reset_at (7-6).
    reset = [shard.reset_at] if shard.reset_at is not None else []
    return max(parent_times + reset + [floor])


def headroom(bound: datetime, retention: RetentionLike, now: datetime) -> timedelta:
    """Time left before the oldest unapplied record can expire."""
    return as_retention(retention).expires_at(bound) - now - CLOCK_MARGIN


@dataclass(frozen=True)
class ShardHeadroom:
    shard_id: str
    bound: datetime
    remaining: timedelta


def stream_headroom(shards: Iterable[ShardProgress], floor: datetime, retention: RetentionLike,
                    now: datetime) -> list[ShardHeadroom]:
    """Per-shard headroom, shortest first. Closed, fully consumed shards are left out."""
    by_id = {s.shard_id: s for s in shards}
    result = [
        ShardHeadroom(s.shard_id, b, headroom(b, retention, now))
        for s in by_id.values() if not s.closed
        for b in [lower_bound(s, by_id, floor)]
    ]
    return sorted(result, key=lambda h: h.remaining)


class CheckpointOutOfRetention(ReplicatorError):
    """Records after the checkpoint may have expired from Kinesis (requirement 3-7). Fatal.

    Exit 2, not counted as a crash: a restart reads the same checkpoint and stops again, and
    counted it wrote the sentinel before the operator could reset the shard."""

    default_exit_code = ExitCode.CONFIG_ERROR
    counts_as_crash = False

    def __init__(self, shard_id: Optional[str], bound: datetime, retention: RetentionLike, *,
                 never_consumed: bool = False) -> None:
        kept = as_retention(retention)
        if never_consumed:
            shard = f"shard {shard_id} was never read" if shard_id else "no shard was read yet"
            what = f"{shard} and records older than the retention period may be gone"
            action = ("if the target already holds every change up to a known time (the cut over), set "
                      "baseline.cutover_at to that time and start replication: only later records are needed; "
                      "otherwise read what Kinesis holds, start replication and rebuild the baseline")
        else:
            what = f"shard {shard_id}: changes after the checkpoint may have expired from Kinesis"
            action = ("if the outage was longer than the retention period, reset the shard, start replication and "
                      "rebuild the baseline; if the shard was idle and nothing could have been lost, reset and start it the "
                      "same way, then verify the tables instead of the resync")
        from ..cli.output import when     # a moment a person reads, never isoformat() (STYLE rule 4)

        now = datetime.now(timezone.utc)
        super().__init__(
            what,
            why=f"the oldest unapplied record arrived at or after {when(bound, now, ago=False)} and may have "
                f"expired at {when(kept.expires_at(bound), now, ago=False)} (retention {kept.period}"
                + (", raised after some records had already expired" if kept.increases else "") + "); "
                "Kinesis does not report trimmed records, so the replicator stops instead of "
                "reading on and silently skipping them",
            action=action,
            commands=rebuild_commands(shard_id),
        )
        self.shard_id = shard_id
        self.bound = bound


def rebuild_commands(shard_id: Optional[str]) -> tuple[Command, ...]:
    """Read again what Kinesis holds for ``shard_id`` (every shard when None), start run, then load
    every table from DSQL again: the remedy of a checkpoint past the retention (runbook (g))."""
    which = ("--shard", shard_id) if shard_id else ("--all",)
    return (dfr("admin", "checkpoint", "reset", *which, "--to", "oldest"), dfr("start"),
            dfr("admin", "resync", "--all"))


def check(shard_id: str, bound: datetime, retention: RetentionLike, now: datetime, *,
          never_consumed: bool = False) -> None:
    if headroom(bound, retention, now) <= timedelta(0):
        raise CheckpointOutOfRetention(shard_id, bound, retention, never_consumed=never_consumed)
