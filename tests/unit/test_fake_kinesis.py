# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""FakeKinesis itself (task 4.1): it must behave like the service where correctness depends on it."""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

import pytest

from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.source.kinesis import (
    IteratorExpired,
    IteratorPosition,
    KinesisThrottled,
    KinesisUnavailable,
    ShardNotFound,
)

T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)


def read_all(kinesis: FakeKinesis, shard_id: str, position: IteratorPosition, limit: int = 100) -> list[bytes]:
    iterator = kinesis.get_shard_iterator(shard_id, position)
    out: list[bytes] = []
    while iterator:
        result = kinesis.get_records(iterator, limit)
        out += [r.data for r in result.records]
        if not result.records and result.millis_behind_latest == 0:
            break
        iterator = result.next_iterator
    return out


def test_sequence_numbers_increase_and_positions_resume() -> None:
    kinesis = FakeKinesis(1, now=lambda: T0)
    shard = kinesis.shard_ids[0]
    records = [kinesis.put(f"r{i}".encode(), shard) for i in range(5)]
    assert [int(r.sequence_number) for r in records] == sorted(int(r.sequence_number) for r in records)
    assert read_all(kinesis, shard, IteratorPosition.trim_horizon()) == [b"r0", b"r1", b"r2", b"r3", b"r4"]
    assert read_all(kinesis, shard, IteratorPosition.after(records[2].sequence_number)) == [b"r3", b"r4"]


def test_limit_pages_and_millis_behind() -> None:
    kinesis = FakeKinesis(1, now=lambda: T0)
    shard = kinesis.shard_ids[0]
    for i in range(5):
        kinesis.put(f"r{i}".encode(), shard)
    iterator = kinesis.get_shard_iterator(shard, IteratorPosition.trim_horizon())
    first = kinesis.get_records(iterator, 2)
    assert len(first.records) == 2 and first.millis_behind_latest > 0   # never 0 while records remain
    second = kinesis.get_records(first.next_iterator, 10)
    assert len(second.records) == 3 and second.millis_behind_latest == 0


def test_trimmed_checkpoint_silently_starts_at_trim_horizon() -> None:
    """The real service does this; the reader must detect it (design §3.12)."""
    clock = [T0]
    kinesis = FakeKinesis(1, now=lambda: clock[0])
    shard = kinesis.shard_ids[0]
    old = kinesis.put(b"old", shard)
    kinesis.put(b"lost", shard)
    clock[0] = T0 + timedelta(days=8)
    kinesis.put(b"new", shard)
    assert kinesis.trim_before(T0 + timedelta(days=1)) == 2
    assert read_all(kinesis, shard, IteratorPosition.after(old.sequence_number)) == [b"new"]


def test_at_timestamp() -> None:
    kinesis = FakeKinesis(1)
    shard = kinesis.shard_ids[0]
    kinesis.put(b"a", shard, arrival=T0)
    kinesis.put(b"b", shard, arrival=T0 + timedelta(minutes=5))
    assert read_all(kinesis, shard, IteratorPosition.at_timestamp(T0 + timedelta(minutes=1))) == [b"b"]


def test_split_closes_parent_and_reports_children() -> None:
    kinesis = FakeKinesis(1, now=lambda: T0)
    parent = kinesis.shard_ids[0]
    kinesis.put(b"p", parent)
    left, right = kinesis.split(parent)
    shards = {s.shard_id: s for s in kinesis.list_shards()}
    assert not shards[parent].is_open and shards[left].parents == (parent,) and shards[right].is_open
    iterator = kinesis.get_shard_iterator(parent, IteratorPosition.trim_horizon())
    result = kinesis.get_records(iterator, 10)
    assert [r.data for r in result.records] == [b"p"]
    assert result.next_iterator is None and set(result.child_shards) == {left, right}
    with pytest.raises(ValueError):
        kinesis.put(b"x", parent)


def test_merge() -> None:
    kinesis = FakeKinesis(2, now=lambda: T0)
    a, b = kinesis.shard_ids
    child = kinesis.merge(a, b)
    info = {s.shard_id: s for s in kinesis.list_shards()}[child]
    assert info.parents == (a, b)


def test_injected_faults() -> None:
    kinesis = FakeKinesis(1, now=lambda: T0)
    shard = kinesis.shard_ids[0]
    kinesis.put(b"a", shard)
    kinesis.throttle(1)
    with pytest.raises(KinesisThrottled):
        kinesis.get_shard_iterator(shard, IteratorPosition.trim_horizon())
    kinesis.fail(1)
    with pytest.raises(KinesisUnavailable):
        kinesis.list_shards()
    iterator = kinesis.get_shard_iterator(shard, IteratorPosition.trim_horizon())
    kinesis.expire_iterators()
    with pytest.raises(IteratorExpired):
        kinesis.get_records(iterator, 10)
    kinesis.expire_iterator_after(1)
    iterator = kinesis.get_shard_iterator(shard, IteratorPosition.trim_horizon())
    nxt = kinesis.get_records(iterator, 10).next_iterator
    with pytest.raises(IteratorExpired):
        kinesis.get_records(nxt, 10)
    kinesis.delete_shard(shard)
    with pytest.raises(ShardNotFound):
        kinesis.get_shard_iterator(shard, IteratorPosition.trim_horizon())


def test_put_many_duplicates_and_shuffles() -> None:
    kinesis = FakeKinesis(3, now=lambda: T0)
    sent = kinesis.put_many([f"r{i}".encode() for i in range(50)], rng=random.Random(1), duplicate_ratio=0.2,
                            shuffle=True)
    assert len(sent) > 50
    stored = [r.data for s in kinesis.shard_ids for r in kinesis.records(s)]
    assert sorted(stored) == sorted(r.data for r in sent)
    assert len({s for s in kinesis.shard_ids if kinesis.records(s)}) == 3


def test_byte_cap_per_call() -> None:
    kinesis = FakeKinesis(1, now=lambda: T0, max_bytes_per_call=10)
    shard = kinesis.shard_ids[0]
    kinesis.put(b"x" * 8, shard, partition_key="")
    kinesis.put(b"y" * 8, shard, partition_key="")
    iterator = kinesis.get_shard_iterator(shard, IteratorPosition.trim_horizon())
    assert len(kinesis.get_records(iterator, 10).records) == 1
