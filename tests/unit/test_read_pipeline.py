# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Reader + BatchBuilder over FakeKinesis, with an in-memory LWW standing in for the target.

Checks the parts of correctness that task 4 owns: every record is read exactly once per
pass, resharding order holds, duplicates and reordering converge under LWW, and the
ledger sees every record id of every transaction.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

from dsql_fallback_replicator.apply.batch import Batch, BatchBuilder
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.source.kinesis import IteratorPosition
from dsql_fallback_replicator.source.shard_reader import ShardReader

from .cdc_records import change
from .test_batch import PG

T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)


class Target:
    """LWW by (table, pk) with the same rule as the watermark upsert: strictly newer wins."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], tuple[int, str, tuple]] = {}
        self.ledger: dict[str, set[str]] = {}
        self.totals: dict[str, int] = {}
        self.checkpoints: dict[str, str] = {}
        self.closed: set[str] = set()

    def apply(self, batch: Batch) -> None:
        assert batch.stats.balanced
        for row in batch.rows:
            key = (row.table_key, row.pk)
            if key not in self.rows or self.rows[key][0] < row.ts_ns:
                self.rows[key] = (row.ts_ns, row.op, row.values)
        for tx, delta in batch.ledger.items():
            self.ledger.setdefault(tx, set()).update(delta.record_ids)
            self.totals[tx] = delta.total_records
        if batch.last_sequence is not None:
            self.checkpoints[batch.shard_id] = batch.last_sequence
        if batch.closes_shard:
            self.closed.add(batch.shard_id)


def drain(kinesis: FakeKinesis, target: Target, shard_id: str, *, stop_after: int | None = None) -> int:
    clock = [T0]
    reader = ShardReader(kinesis, shard_id, checkpoint=target.checkpoints.get(shard_id),
                         initial=IteratorPosition.trim_horizon(), bound=T0,
                         retention_period=lambda: timedelta(hours=168), limit=7,
                         now=lambda: clock[0], sleep=lambda s: None, monotonic=lambda: 0.0)
    builder = BatchBuilder(shard_id, lambda: PG, EncodePolicy(), max_rows=5, max_wait_seconds=0.0,
                           monotonic=lambda: 0.0)
    applied = 0
    while True:
        result = reader.poll()
        builder.add(result)
        while builder.ready():
            batch = builder.take()
            if batch is None:
                break
            target.apply(batch)
            applied += 1
            if stop_after is not None and applied >= stop_after:
                return applied         # simulated crash: buffered records are lost
        if reader.closed and builder.pending == 0:
            return applied
        if result.at_tip and not result.records and builder.pending == 0:
            return applied


def drain_all(kinesis: FakeKinesis, target: Target, shard_list) -> None:
    """Parents before children (3-4)."""
    shards = {s.shard_id: s for s in shard_list}
    done: set[str] = set()
    while len(done) < len(shards):
        for shard in shards.values():
            if shard.shard_id in done:
                continue
            if all(p in target.closed for p in shard.parents if p in shards):
                drain(kinesis, target, shard.shard_id)
                done.add(shard.shard_id)


def expected_state(changes: list[tuple[int, int, str]]) -> dict[str, tuple[int, str]]:
    latest: dict[str, tuple[int, str]] = {}
    for pk, ts, op in changes:
        key = str(pk)
        if key not in latest or latest[key][0] < ts:
            latest[key] = (ts, op)
    return latest


def test_duplicates_reordering_resharding_and_crash_converge() -> None:
    rng = random.Random(7)
    kinesis = FakeKinesis(2, now=lambda: T0)
    changes: list[tuple[int, int, str]] = []
    payloads = []
    for tx_number in range(120):
        tx = f"tx{tx_number}"
        ts = 1_000 + tx_number * 10 + rng.randrange(5)
        pks = rng.sample(range(25), k=rng.randint(1, 3))
        for pk in pks:
            op = "d" if rng.random() < 0.2 else "u"
            changes.append((pk, ts, op))
            row = {"id": pk} if op == "d" else {"id": pk, "qty": tx_number, "note": tx, "price": "1.00"}
            payloads.append(change("app.orders", op, row, ts, tx=tx, record_id=f"{tx}-{pk}", total=len(pks)))
    first, second = payloads[: len(payloads) // 2], payloads[len(payloads) // 2:]
    kinesis.put_many(first, rng=rng, duplicate_ratio=0.15, shuffle=True)

    target = Target()
    drain(kinesis, target, kinesis.shard_ids[0], stop_after=2)    # crash part way through one shard
    left, right = kinesis.split(kinesis.shard_ids[1])
    kinesis.put_many(second, rng=rng, duplicate_ratio=0.15, shuffle=True)
    shard_list = kinesis.list_shards()
    kinesis.throttle(3)
    kinesis.expire_iterator_after(2)
    drain_all(kinesis, target, shard_list)

    expected = expected_state(changes)
    got = {pk: (ts, "d" if op == "delete" else "u") for (_, pk), (ts, op, _) in target.rows.items()}
    assert got == expected
    assert all(len(target.ledger[tx]) == target.totals[tx] for tx in target.ledger)
    assert len(target.ledger) == 120
    assert {left, right} <= set(target.checkpoints) | target.closed
