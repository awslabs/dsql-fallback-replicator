# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""One shard's read position (requirements 3-2, 3-3, 3-6, 3-7, 3-8; design §3.1, §3.12).

The reader only moves an in-memory position. Durable progress is the checkpoint that the
applier commits with the data (7-1); after a restart the reader starts from it again.

Retention guard: before every iterator request and every ``GetRecords`` the reader checks
that the oldest record it has not read yet cannot have expired. The bound starts at the
committed lower bound (``retention.lower_bound``) and moves forward with every record read
and every response that reaches the end of the shard. Records already read are in memory
and do not depend on Kinesis retention; if the process dies they are read again from the
checkpoint, and the committed bound applies.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from ..apply.backpressure import Backpressure, Level
from ..backoff import Backoff
from ..supervisor import watchdog
from . import retention
from .kinesis import (
    IteratorExpired,
    IteratorPosition,
    KinesisClient,
    KinesisRecord,
    KinesisThrottled,
    KinesisUnavailable,
    ShardNotFound,
)

GET_RECORDS_LIMIT = 10_000
MIN_CALL_INTERVAL = 0.2      # GetRecords allows five calls per second per shard
PAUSE_SECONDS = 1.0


@dataclass(frozen=True)
class PollResult:
    records: tuple[KinesisRecord, ...]
    requested_at: Optional[datetime]        # wall clock just before GetRecords (t_req, design §3.12)
    millis_behind_latest: Optional[int]
    shard_closed: bool = False              # no record will ever follow the last one returned
    paused: bool = False                    # backpressure skipped this poll

    @property
    def at_tip(self) -> bool:
        """Every record that arrived on this shard before ``requested_at`` has been returned.
        Not for the response that closes the shard: a split may have happened before
        ``requested_at``, and its children's records arrive from the split on, so a parent's
        ``caught_up_at`` must stay before the split (``retention.lower_bound``)."""
        return self.requested_at is not None and self.millis_behind_latest == 0 and not self.shard_closed


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class ShardReader:
    def __init__(self, client: KinesisClient, shard_id: str, *, checkpoint: Optional[str],
                 initial: IteratorPosition, bound: datetime,
                 retention_period: Callable[[], "retention.RetentionLike"],
                 limit: int = GET_RECORDS_LIMIT, backpressure: Optional[Backpressure] = None,
                 backoff_base: float = 0.5, backoff_cap: float = 30.0,
                 now: Callable[[], datetime] = _utc_now, sleep: Callable[[float], None] = time.sleep,
                 monotonic: Callable[[], float] = time.monotonic) -> None:
        """``checkpoint``: committed sequence number, or None for a shard never consumed.
        ``initial``: where a never-consumed shard starts (TRIM_HORIZON or AT_TIMESTAMP, 3-3).
        ``bound``: ``retention.lower_bound`` of the committed state."""
        self.client = client
        self.shard_id = shard_id
        self.limit = limit
        self._initial = initial
        self._position = checkpoint
        self._bound = bound
        self._retention = retention_period
        self._backpressure = backpressure
        self._backoff_args = (backoff_base, backoff_cap)
        self._now = now
        self._sleep = sleep
        self._monotonic = monotonic
        self._iterator: Optional[str] = None
        self._closed = False
        self._last_call: Optional[float] = None
        self.wait_reason: Optional[str] = None   # for the watchdog: a known reason for no progress (8-15)
        self.iterator_requests = 0

    @property
    def position(self) -> Optional[str]:
        """Sequence number of the last record read (not necessarily applied)."""
        return self._position

    @property
    def bound(self) -> datetime:
        return self._bound

    @property
    def closed(self) -> bool:
        return self._closed

    def rewind(self, checkpoint: Optional[str], bound: datetime) -> None:
        """Forget buffered progress and read again from a committed checkpoint."""
        self._position = checkpoint
        self._bound = bound
        self._iterator = None
        self._closed = False

    def poll(self) -> PollResult:
        if self._closed:
            return PollResult((), None, 0, shard_closed=True)
        level = self._backpressure.level() if self._backpressure is not None else Level.NORMAL
        if level is Level.PAUSE:
            self._wait("backpressure", PAUSE_SECONDS)
            return PollResult((), None, None, paused=True)
        limit = max(1, self.limit // 2) if level is Level.SLOW else self.limit
        backoff = Backoff(*self._backoff_args)
        while True:
            self._check_retention()
            if self._iterator is None:
                self._iterator = self._acquire(backoff)
            self._pace()
            requested_at = self._now()
            try:
                result = self.client.get_records(self._iterator, limit)
            except IteratorExpired:
                self._iterator = None          # re-issued from the last record read (3-6)
                continue
            except KinesisThrottled:
                self._wait("kinesis-throttled", backoff.next_delay())
                continue
            except KinesisUnavailable:
                self._wait("kinesis-unavailable", backoff.next_delay())
                continue
            except ShardNotFound:
                raise retention.CheckpointOutOfRetention(self.shard_id, self._bound, self._retention()) from None
            self.wait_reason = "backpressure" if level is Level.SLOW else None
            self._iterator = result.next_iterator
            if result.records:
                last = result.records[-1]
                self._position = last.sequence_number
                self._bound = max(self._bound, last.arrival)
            if result.next_iterator is None:
                self._closed = True
            elif result.millis_behind_latest == 0:
                self._bound = max(self._bound, requested_at)
            return PollResult(result.records, requested_at, result.millis_behind_latest, shard_closed=self._closed)

    def _check_retention(self) -> None:
        retention.check(self.shard_id, self._bound, self._retention(), self._now(),
                        never_consumed=self._position is None)

    def _acquire(self, backoff: Backoff) -> str:
        position = IteratorPosition.after(self._position) if self._position is not None else self._initial
        while True:
            try:
                self.iterator_requests += 1
                return self.client.get_shard_iterator(self.shard_id, position)
            except (KinesisThrottled, KinesisUnavailable) as exc:
                self._wait("kinesis-throttled" if isinstance(exc, KinesisThrottled) else "kinesis-unavailable",
                           backoff.next_delay())
                self._check_retention()
            except ShardNotFound:
                # The shard aged out of the stream before it was fully consumed.
                raise retention.CheckpointOutOfRetention(self.shard_id, self._bound, self._retention()) from None

    def _wait(self, reason: str, seconds: float) -> None:
        self.wait_reason = reason
        watchdog.note_wait(reason)
        self._sleep(seconds)

    def _pace(self) -> None:
        now = self._monotonic()
        if self._last_call is not None:
            wait = MIN_CALL_INTERVAL - (now - self._last_call)
            if wait > 0:
                self._sleep(wait)
                now = self._monotonic()
        self._last_call = now
