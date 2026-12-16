# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""In-memory Kinesis stream for tests and fault injection (requirement 16-3; design §15).

It follows the real service where the replicator's correctness depends on it:

- Sequence numbers increase within a shard and are compared as integers.
- ``AFTER_SEQUENCE_NUMBER`` with a sequence number that was already trimmed starts at the
  trim horizon without an error, as the real service does. The reader must detect
  retention loss itself (design §3.12).
- A closed shard returns ``next_iterator = None`` after its last record.
- Iterators expire; reads can be throttled; shards split and merge.

Injected faults: ``throttle(n)``, ``fail(n)`` (unavailable), ``expire_iterators()``,
``expire_iterator_after(n)``, ``trim_before(t)``, ``split``/``merge``, and duplicate or
reordered deliveries through ``put_many``.
"""

from __future__ import annotations

import itertools
import random
import threading
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional

from .aws import KinesisStreamInfo
from .kinesis import (
    GetRecordsResult,
    IteratorExpired,
    IteratorPosition,
    KinesisRecord,
    KinesisThrottled,
    KinesisUnavailable,
    ShardInfo,
    ShardNotFound,
)

FAKE_ARN = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-fake"
_SEQUENCE_BASE = 49_000_000_000_000_000_000_000_000_000_000_000_000_000_000_000_000_000_000


@dataclass
class _Shard:
    info: ShardInfo
    records: list[KinesisRecord] = field(default_factory=list)
    trimmed: int = 0                       # records before this index are past retention
    closed: bool = False


@dataclass
class _Iterator:
    shard_id: str
    position: int                          # index of the next record to return
    reads: int = 0


class FakeKinesis:
    def __init__(self, shard_count: int = 1, *, stream_arn: str = FAKE_ARN, retention_hours: int = 168,
                 created_at: Optional[datetime] = None, now: Optional[Callable[[], datetime]] = None,
                 max_bytes_per_call: int = 10 * 1024 * 1024) -> None:
        self.stream_arn = stream_arn
        self.retention_hours = retention_hours
        self._now = now or (lambda: datetime.now(timezone.utc))
        self.created_at = created_at or self._now()
        self.max_bytes_per_call = max_bytes_per_call
        self.consumers = 0
        self._lock = threading.RLock()
        self._sequence = itertools.count(1)
        self._shard_numbers = itertools.count(0)
        self._iterator_numbers = itertools.count(1)
        self._shards: dict[str, _Shard] = {}
        self._iterators: dict[str, _Iterator] = {}
        self._throttles = 0
        self._failures = 0
        self._expire_after: Optional[int] = None
        self.calls: dict[str, int] = {}
        for _ in range(shard_count):
            self._new_shard(None, None)

    # ------------------------------------------------------------------ setup and faults

    def _new_shard(self, parent: Optional[str], adjacent: Optional[str]) -> str:
        shard_id = f"shardId-{next(self._shard_numbers):012d}"
        start = str(_SEQUENCE_BASE + next(self._sequence))
        self._shards[shard_id] = _Shard(ShardInfo(shard_id, parent, adjacent, start, None))
        return shard_id

    @property
    def shard_ids(self) -> list[str]:
        with self._lock:
            return list(self._shards)

    def open_shard_ids(self) -> list[str]:
        with self._lock:
            return [s for s, shard in self._shards.items() if not shard.closed]

    def put(self, data: bytes, shard_id: Optional[str] = None, *, arrival: Optional[datetime] = None,
            partition_key: str = "pk") -> KinesisRecord:
        with self._lock:
            target = shard_id or self.open_shard_ids()[0]
            shard = self._shards[target]
            if shard.closed:
                raise ValueError(f"{target} is closed")
            record = KinesisRecord(str(_SEQUENCE_BASE + next(self._sequence)), data, arrival or self._now(),
                                   partition_key)
            shard.records.append(record)
            return record

    def put_many(self, payloads: Iterable[bytes], *, rng: Optional[random.Random] = None,
                 duplicate_ratio: float = 0.0, shuffle: bool = False) -> list[KinesisRecord]:
        """Spread payloads over open shards at random, like DSQL's random partition keys.

        ``duplicate_ratio`` re-delivers that share of payloads a second time (at-least-once);
        ``shuffle`` reorders delivery (UNORDERED).
        """
        rng = rng or random.Random(0)
        items = list(payloads)
        items += [p for p in items if rng.random() < duplicate_ratio]
        if shuffle:
            rng.shuffle(items)
        open_ids = self.open_shard_ids()
        return [self.put(p, rng.choice(open_ids), partition_key=str(rng.random())) for p in items]

    def throttle(self, times: int) -> None:
        with self._lock:
            self._throttles += times

    def fail(self, times: int) -> None:
        with self._lock:
            self._failures += times

    def expire_iterators(self) -> None:
        with self._lock:
            self._iterators.clear()

    def expire_iterator_after(self, reads: Optional[int]) -> None:
        """Every iterator expires after this many GetRecords calls (None: never)."""
        with self._lock:
            self._expire_after = reads

    def trim_before(self, moment: datetime) -> int:
        """Drop records that arrived before ``moment``, as retention would. Returns the count."""
        dropped = 0
        with self._lock:
            for shard in self._shards.values():
                while shard.trimmed < len(shard.records) and shard.records[shard.trimmed].arrival < moment:
                    shard.trimmed += 1
                    dropped += 1
        return dropped

    def delete_shard(self, shard_id: str) -> None:
        """A closed shard whose records all passed retention disappears from the stream."""
        with self._lock:
            del self._shards[shard_id]

    def split(self, shard_id: str) -> tuple[str, str]:
        with self._lock:
            self._close(shard_id)
            return self._new_shard(shard_id, None), self._new_shard(shard_id, None)

    def merge(self, shard_id: str, adjacent_id: str) -> str:
        with self._lock:
            self._close(shard_id)
            self._close(adjacent_id)
            return self._new_shard(shard_id, adjacent_id)

    def _close(self, shard_id: str) -> None:
        shard = self._shards[shard_id]
        if shard.closed:
            raise ValueError(f"{shard_id} is already closed")
        shard.closed = True
        ending = shard.records[-1].sequence_number if shard.records else shard.info.starting_sequence
        shard.info = ShardInfo(shard.info.shard_id, shard.info.parent_shard_id,
                               shard.info.adjacent_parent_shard_id, shard.info.starting_sequence, ending)

    def records(self, shard_id: str) -> list[KinesisRecord]:
        with self._lock:
            return list(self._shards[shard_id].records)

    # ------------------------------------------------------------------ KinesisClient

    def _count(self, name: str) -> None:
        self.calls[name] = self.calls.get(name, 0) + 1

    def _inject(self) -> None:
        if self._failures:
            self._failures -= 1
            raise KinesisUnavailable("injected failure")
        if self._throttles:
            self._throttles -= 1
            raise KinesisThrottled("injected throttle")

    def list_shards(self) -> list[ShardInfo]:
        with self._lock:
            self._count("list_shards")
            self._inject()
            return [shard.info for shard in self._shards.values()]

    def get_shard_iterator(self, shard_id: str, position: IteratorPosition) -> str:
        with self._lock:
            self._count("get_shard_iterator")
            self._inject()
            shard = self._shards.get(shard_id)
            if shard is None:
                raise ShardNotFound(f"shard {shard_id} does not exist")
            index = self._start_index(shard, position)
            token = f"it-{next(self._iterator_numbers)}"
            self._iterators[token] = _Iterator(shard_id, index)
            return token

    def _start_index(self, shard: _Shard, position: IteratorPosition) -> int:
        records = shard.records
        if position.kind == "TRIM_HORIZON":
            return shard.trimmed
        if position.kind == "LATEST":
            return len(records)
        if position.kind == "AT_TIMESTAMP":
            assert position.timestamp is not None
            for i in range(shard.trimmed, len(records)):
                if records[i].arrival >= position.timestamp:
                    return i
            return len(records)
        assert position.sequence_number is not None
        wanted = int(position.sequence_number)
        for i in range(len(records)):
            current = int(records[i].sequence_number)
            if (position.kind == "AFTER_SEQUENCE_NUMBER" and current > wanted) or \
                    (position.kind == "AT_SEQUENCE_NUMBER" and current >= wanted):
                return max(i, shard.trimmed)   # trimmed: silently start at the trim horizon
        return len(records)

    def get_records(self, iterator: str, limit: int) -> GetRecordsResult:
        with self._lock:
            self._count("get_records")
            self._inject()
            state = self._iterators.pop(iterator, None)
            if state is None:
                raise IteratorExpired("iterator expired or unknown")
            if self._expire_after is not None and state.reads >= self._expire_after:
                raise IteratorExpired("iterator expired")
            shard = self._shards.get(state.shard_id)
            if shard is None:
                raise ShardNotFound(f"shard {state.shard_id} does not exist")
            start = max(state.position, shard.trimmed)
            batch: list[KinesisRecord] = []
            size = 0
            for record in shard.records[start:start + max(limit, 1)]:
                if batch and size + record.size > self.max_bytes_per_call:
                    break
                batch.append(record)
                size += record.size
            end = start + len(batch)
            at_end = end >= len(shard.records)
            behind = 0
            if not at_end:
                # Never 0 while records remain: 0 means "caught up" to the reader (design §3.12).
                last_seen = batch[-1].arrival if batch else shard.records[start].arrival
                behind = max(1, int((shard.records[-1].arrival - last_seen) / timedelta(milliseconds=1)))
            if shard.closed and at_end:
                children = tuple(s for s, other in self._shards.items() if state.shard_id in other.info.parents)
                return GetRecordsResult(tuple(batch), None, 0, children)
            token = f"it-{next(self._iterator_numbers)}"
            self._iterators[token] = _Iterator(state.shard_id, end, state.reads + 1)
            return GetRecordsResult(tuple(batch), token, behind)

    def describe_stream(self) -> KinesisStreamInfo:
        with self._lock:
            self._count("describe_stream")
            return KinesisStreamInfo(arn=self.stream_arn, status="ACTIVE", created_at=self.created_at,
                                     retention_hours=self.retention_hours, max_record_size_kib=10240,
                                     open_shards=len(self.open_shard_ids()), consumers=self.consumers)

    def list_stream_consumers(self) -> int:
        with self._lock:
            self._count("list_stream_consumers")
            return self.consumers


def payloads(records: Sequence[KinesisRecord]) -> list[bytes]:
    return [r.data for r in records]
