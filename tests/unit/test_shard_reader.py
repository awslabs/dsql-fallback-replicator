# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""ShardReader (task 4.2): resume position, iterator expiry, throttling, retention guard, closing, backpressure."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from dsql_fallback_replicator.apply.backpressure import Backpressure, MemoryGauge
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.source.kinesis import IteratorPosition
from dsql_fallback_replicator.source.retention import CheckpointOutOfRetention
from dsql_fallback_replicator.source.shard_reader import MIN_CALL_INTERVAL, ShardReader

T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)
WEEK = timedelta(hours=168)


class Clock:
    def __init__(self) -> None:
        self.wall = T0
        self.mono = 0.0
        self.sleeps: list[float] = []

    def now(self) -> datetime:
        return self.wall

    def monotonic(self) -> float:
        return self.mono

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.advance(seconds)

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += timedelta(seconds=seconds)


@pytest.fixture
def clock() -> Clock:
    return Clock()


def reader_for(kinesis: FakeKinesis, clock: Clock, *, shard=None, checkpoint=None, initial=None, bound=None,
               **kwargs):
    return ShardReader(kinesis, shard or kinesis.shard_ids[0], checkpoint=checkpoint,
                       initial=initial or IteratorPosition.trim_horizon(), bound=bound or clock.now(),
                       retention_period=lambda: WEEK, now=clock.now, sleep=clock.sleep, monotonic=clock.monotonic,
                       **kwargs)


def test_starts_at_trim_horizon_then_resumes_after_checkpoint(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    shard = kinesis.shard_ids[0]
    records = [kinesis.put(f"r{i}".encode(), shard) for i in range(4)]
    first = reader_for(kinesis, clock).poll()
    assert [r.data for r in first.records] == [b"r0", b"r1", b"r2", b"r3"] and first.at_tip
    resumed = reader_for(kinesis, clock, checkpoint=records[1].sequence_number).poll()
    assert [r.data for r in resumed.records] == [b"r2", b"r3"]


def test_at_timestamp_start(clock: Clock) -> None:
    kinesis = FakeKinesis(1)
    shard = kinesis.shard_ids[0]
    kinesis.put(b"before", shard, arrival=T0 - timedelta(hours=1))
    kinesis.put(b"after", shard, arrival=T0 + timedelta(seconds=1))
    reader = reader_for(kinesis, clock, initial=IteratorPosition.at_timestamp(T0), bound=T0 - timedelta(hours=2))
    assert [r.data for r in reader.poll().records] == [b"after"]


def test_expired_iterator_is_reissued_from_the_last_record_read(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    shard = kinesis.shard_ids[0]
    for i in range(3):
        kinesis.put(f"r{i}".encode(), shard)
    reader = reader_for(kinesis, clock, limit=2)
    assert [r.data for r in reader.poll().records] == [b"r0", b"r1"]
    kinesis.expire_iterators()
    kinesis.put(b"r3", shard)
    assert [r.data for r in reader.poll().records] == [b"r2", b"r3"]   # no duplicates, nothing skipped
    assert reader.iterator_requests == 2


def test_throttling_and_outages_back_off_and_retry(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    kinesis.put(b"a", kinesis.shard_ids[0])
    kinesis.throttle(2)
    kinesis.fail(1)
    reader = reader_for(kinesis, clock)
    result = reader.poll()
    assert [r.data for r in result.records] == [b"a"]
    assert len([s for s in clock.sleeps if s >= 0.25]) == 3     # jittered backoff, base 0.5 s
    assert reader.wait_reason is None


def test_committed_bound_past_retention_stops_before_reading(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    kinesis.put(b"a", kinesis.shard_ids[0])
    reader = reader_for(kinesis, clock, checkpoint=None, bound=T0 - WEEK)
    with pytest.raises(CheckpointOutOfRetention):
        reader.poll()
    assert "get_shard_iterator" not in kinesis.calls


def test_trimmed_checkpoint_is_detected_instead_of_silently_skipped(clock: Clock) -> None:
    """Kinesis would start at the trim horizon; the bound check stops first (3-7)."""
    kinesis = FakeKinesis(1, now=clock.now)
    shard = kinesis.shard_ids[0]
    applied = kinesis.put(b"applied", shard)
    kinesis.put(b"never-read", shard)
    clock.advance(WEEK.total_seconds() + 3600)
    kinesis.put(b"new", shard)
    kinesis.trim_before(T0 + timedelta(hours=1))
    reader = reader_for(kinesis, clock, checkpoint=applied.sequence_number, bound=applied.arrival)
    with pytest.raises(CheckpointOutOfRetention):
        reader.poll()


def test_regular_polling_at_the_tip_keeps_an_idle_shard_healthy(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    reader = reader_for(kinesis, clock, bound=T0)
    for _ in range(10):
        clock.advance(WEEK.total_seconds() / 5)
        result = reader.poll()                 # empty and at the tip: the bound follows t_req
        assert result.at_tip and not result.records
    assert reader.bound > T0 + WEEK


def test_reader_stuck_longer_than_retention_stops_on_its_next_poll(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    shard = kinesis.shard_ids[0]
    kinesis.put(b"a", shard)
    reader = reader_for(kinesis, clock, limit=1)
    kinesis.put(b"b", shard)
    reader.poll()                              # read "a" only; "b" still in Kinesis
    clock.advance(WEEK.total_seconds() + 3600)  # e.g. the target was down and the batch kept retrying
    with pytest.raises(CheckpointOutOfRetention):
        reader.poll()


def test_closed_shard_reports_once_and_stops_calling(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    parent = kinesis.shard_ids[0]
    kinesis.put(b"last", parent)
    kinesis.split(parent)
    reader = reader_for(kinesis, clock)
    result = reader.poll()
    assert [r.data for r in result.records] == [b"last"] and result.shard_closed and reader.closed
    calls = kinesis.calls["get_records"]
    assert reader.poll().shard_closed and kinesis.calls["get_records"] == calls


def test_shard_gone_before_fully_consumed_is_retention_loss(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    shard = kinesis.shard_ids[0]
    kinesis.put(b"a", shard)
    kinesis.split(shard)
    kinesis.delete_shard(shard)
    with pytest.raises(CheckpointOutOfRetention):
        reader_for(kinesis, clock, shard=shard).poll()


def test_calls_are_paced_to_five_per_second(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    reader = reader_for(kinesis, clock)
    reader.poll()
    reader.poll()
    assert clock.sleeps and abs(clock.sleeps[-1] - MIN_CALL_INTERVAL) < 1e-9


def test_backpressure_halves_the_limit_then_pauses(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    shard = kinesis.shard_ids[0]
    for i in range(10):
        kinesis.put(f"r{i}".encode(), shard)
    memory = [0.75]
    gauge = MemoryGauge(100, sampler=lambda: int(memory[0] * 100), min_interval=0, clock=clock.monotonic)
    reader = reader_for(kinesis, clock, limit=8, backpressure=Backpressure(gauge))
    slow = reader.poll()
    assert len(slow.records) == 4 and reader.wait_reason == "backpressure"
    memory[0] = 0.95
    calls = kinesis.calls["get_records"]
    paused = reader.poll()
    assert paused.paused and not paused.records and kinesis.calls["get_records"] == calls
    assert clock.sleeps[-1] == 1.0
    memory[0] = 0.1
    assert len(reader.poll().records) == 6 and reader.wait_reason is None


def test_rewind_reads_again_from_the_committed_checkpoint(clock: Clock) -> None:
    kinesis = FakeKinesis(1, now=clock.now)
    shard = kinesis.shard_ids[0]
    first = kinesis.put(b"a", shard)
    kinesis.put(b"b", shard)
    reader = reader_for(kinesis, clock)
    reader.poll()
    reader.rewind(first.sequence_number, first.arrival)
    assert [r.data for r in reader.poll().records] == [b"b"]
