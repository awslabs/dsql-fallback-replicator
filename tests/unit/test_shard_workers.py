# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Shard workers grow with the stream (``ShardScheduler``, ``ShardWorkers``).

An on-demand Kinesis stream starts with few shards and splits under load, exactly when the
throughput is needed (4 -> 8 -> 16 on AWS). ``run`` sized its workers once, to the shards open at
start, so with ``concurrency.workers`` above that count the extra workers never started until
``run`` restarted, and each worker took turns over several shards (10,000-record reads), which
also spread the lag between shards.

Real worker threads over FakeKinesis, with an in-memory target (the LWW of test_read_pipeline).
"""

from __future__ import annotations

import copy
import io
import itertools
import json
import threading
import time
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.apply.batch import Batch, BatchBuilder
from dsql_fallback_replicator.apply.replication import Replication, pool_size
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.apply.worker import (RetentionHolder, RunnerContext, ShardScheduler, ShardWorkers,
                                                   Worker)
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.meta import checkpoint
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.source.kinesis import GetRecordsResult, IteratorPosition, ShardInfo
from dsql_fallback_replicator.source.retention import ShardProgress
from dsql_fallback_replicator.supervisor.metrics import RunStats
from dsql_fallback_replicator.supervisor.watchdog import Watchdog
from dsql_fallback_replicator.target.pool import TargetPool, settings_for

from .cdc_records import change
from .conftest import _MINIMAL
from .test_batch import PG
from .test_read_pipeline import Target


class WatchedKinesis(FakeKinesis):
    """FakeKinesis that remembers which threads read each shard, any moment two threads read
    the same shard, and the order of first reads and shard ends. ``hold`` keeps the reads of
    the threads it names waiting until it is cleared; ``held`` names the threads waiting now."""

    def __init__(self, shard_count: int) -> None:
        super().__init__(shard_count)
        self.readers: dict[str, set[str]] = {}
        self.overlaps: list[str] = []
        self.first_read: dict[str, int] = {}
        self.ended: dict[str, int] = {}
        self.hold: set[str] = set()
        self.held: set[str] = set()
        self._watch = threading.Lock()
        self._inside: dict[str, str] = {}
        self._shard_of: dict[str, str] = {}
        self._ticks = itertools.count()

    def get_shard_iterator(self, shard_id: str, position: IteratorPosition) -> str:
        token = super().get_shard_iterator(shard_id, position)
        with self._watch:
            self._shard_of[token] = shard_id
        return token

    def get_records(self, iterator: str, limit: int) -> GetRecordsResult:
        me = threading.current_thread().name
        with self._watch:
            shard = self._shard_of.pop(iterator, None)
            if shard is not None:
                if self._inside.get(shard, me) != me:
                    self.overlaps.append(f"{shard}: {self._inside[shard]} and {me}")
                self._inside[shard] = me
                self.readers.setdefault(shard, set()).add(me)
                self.first_read.setdefault(shard, next(self._ticks))
        try:
            while me in self.hold:
                with self._watch:
                    self.held.add(me)
                time.sleep(0.01)
            result = super().get_records(iterator, limit)
        finally:
            with self._watch:
                self.held.discard(me)
                if shard is not None and self._inside.get(shard) == me:
                    del self._inside[shard]
        with self._watch:
            if shard is not None:
                if result.next_iterator is None:
                    self.ended[shard] = next(self._ticks)
                else:
                    self._shard_of[result.next_iterator] = shard
        return result

    def split_twice(self) -> None:
        """Every open shard into four, as an on-demand stream does under load (2 -> 4 -> 8)."""
        for shard in self.open_shard_ids():
            for child in self.split(shard):
                self.split(child)


class LockedTarget(Target):
    """The in-memory target for several worker threads at once."""

    def __init__(self) -> None:
        super().__init__()
        self.lock = threading.Lock()

    def apply(self, batch: Batch) -> None:
        with self.lock:
            super().apply(batch)

    def record_caught_up(self, shard_id: str, moment: datetime) -> None:
        pass

    def applied(self) -> set[str]:
        with self.lock:
            return set(self.ledger)


class Rig:
    """``ShardWorkers`` as ``run`` starts them: one per open shard, at most ``max_workers``. With
    ``replication``, the workers are the ones that ``Replication`` makes. ``floor``, ``retention``
    and ``caught_up_at`` (of the shards at start) are what the readers' retention bounds use."""

    def __init__(self, kinesis: WatchedKinesis, *, max_workers: int, watch: Optional[Watchdog] = None,
                 replication: Optional[Replication] = None, floor: Optional[datetime] = None,
                 retention: timedelta = timedelta(hours=168), caught_up_at: Optional[datetime] = None,
                 on_growth: Callable[[int], None] = lambda workers: None) -> None:
        self.kinesis = kinesis
        self.out = io.StringIO()
        self.log = configure_logging("INFO", self.out)
        self.target = LockedTarget()
        self.stop = threading.Event()
        self.failures: list[BaseException] = []
        self.growth: list[int] = []
        self.watch = watch or Watchdog(300)
        self._numbers = itertools.count(1)
        progress = {s.shard_id: ShardProgress(s.shard_id, s.parents, caught_up_at=caught_up_at)
                    for s in kinesis.list_shards()}
        workers = max(1, min(sum(1 for p in progress.values() if not p.closed), max_workers))   # Replication.start
        self.scheduler = ShardScheduler(progress, workers)
        ctx = RunnerContext(
            kinesis=kinesis, applier=self.target,  # type: ignore[arg-type]
            builder_factory=lambda shard: BatchBuilder(shard, lambda: PG, EncodePolicy(), max_rows=20,
                                                       max_wait_seconds=0.0),
            floor=floor or datetime.now(timezone.utc) - timedelta(days=1), initial=IteratorPosition.trim_horizon(),
            retention=RetentionHolder(retention), stats=RunStats(), watch=self.watch, log=self.log)
        def before_growth(count: int) -> None:
            self.growth.append(count)
            on_growth(count)

        if replication is None:
            self.workers = ShardWorkers(self.scheduler, ctx, self.stop, self.failures.append,
                                        max_workers=max_workers, idle_sleep=0.01, before_growth=before_growth)
        else:
            replication.scheduler, replication.stop_event, replication.log = self.scheduler, self.stop, self.log
            self.workers = replication.shard_workers = replication._new_shard_workers(ctx)
        self.workers.start(workers)

    def put_everywhere(self, per_shard: int) -> set[str]:
        """Records on every open shard, one transaction each; returns the transaction ids."""
        txs = set()
        for shard in self.kinesis.open_shard_ids():
            for _ in range(per_shard):
                n = next(self._numbers)
                tx = f"tx{n}"
                row = {"id": n, "qty": n % 100, "note": tx, "price": "1.00"}
                self.kinesis.put(change("app.orders", "u", row, 1_000 + n, tx=tx, record_id=f"{tx}-{n}"), shard)
                txs.add(tx)
        return txs

    def wait(self, condition: Callable[[], bool], what: str, timeout: float = 20.0) -> None:
        deadline = time.monotonic() + timeout
        while not condition():
            assert not self.failures, self.failures
            assert time.monotonic() < deadline, f"timed out waiting for {what}"
            time.sleep(0.01)

    def wait_applied(self, txs: set[str]) -> None:
        self.wait(lambda: txs <= self.target.applied(), "the records to be applied")

    def consumed(self, *shards: str) -> bool:
        progress = self.scheduler.progress()
        return all(progress[s].closed for s in shards)

    def events(self, msg: str) -> list[dict[str, Any]]:
        found = [json.loads(line) for line in self.out.getvalue().splitlines()]
        return [{k: v for k, v in e.items() if k not in ("ts", "level", "logger", "msg")}
                for e in found if e["msg"] == msg]

    def shutdown(self) -> None:
        self.stop.set()
        self.workers.join(5)
        assert not any(w.is_alive() for w in self.workers.threads)
        assert not self.failures, self.failures


def watched(watch: Watchdog) -> set[str]:
    with watch._lock:
        return {a.name for a in watch._activities}


def info(shard_id: str, *parents: str) -> ShardInfo:
    return ShardInfo(shard_id, parents[0] if parents else None, parents[1] if len(parents) > 1 else None, "1", None)


def test_a_split_after_start_adds_workers_up_to_the_configured_count() -> None:
    """2 shards at start, ``concurrency.workers: 4``, two splits to 8: 4 workers read them."""
    kinesis = WatchedKinesis(2)
    originals = kinesis.shard_ids
    rig = Rig(kinesis, max_workers=4)
    try:
        assert len(rig.workers) == 2
        rig.wait_applied(rig.put_everywhere(5))
        kinesis.split_twice()
        assert len(kinesis.open_shard_ids()) == 8
        rig.wait(lambda: rig.consumed(*originals), "the parents to be read to their end")
        assert rig.growth == [] and rig.events("workers added") == []

        rig.workers.add_shards(kinesis.list_shards())        # what shard discovery does

        assert len(rig.workers) == 4 and rig.scheduler.workers == 4
        assert rig.growth == [4]                               # the connection pool first
        # The 4 shards between the splits are not read yet; the 8 after them are what stays open.
        assert rig.events("workers added") == [
            {"before": 2, "workers": 4, "stream_open_shards": 8, "max_workers": 4}]
        rig.wait_applied(rig.put_everywhere(5))
        workers = {f"dfr-worker-{i}" for i in range(4)}
        assert set().union(*kinesis.readers.values()) == workers
        leaves = kinesis.open_shard_ids()
        assert set().union(*(kinesis.readers[s] for s in leaves)) == workers   # the added ones read the new shards
        # One reader per shard, never two at once; each child after its parent's end.
        assert kinesis.overlaps == []
        assert {s: len(r) for s, r in kinesis.readers.items()} == {s: 1 for s in kinesis.readers}
        for shard in kinesis.list_shards():
            for parent in shard.parents:
                assert kinesis.first_read[shard.shard_id] > kinesis.ended[parent], (shard.shard_id, parent)
    finally:
        rig.shutdown()


def test_shard_discovery_adds_the_workers_and_their_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    """``Replication.discover``, the supervisor's shard job: the pool grows with the workers,
    a second pass with nothing new changes nothing, and ``stop`` stops the added workers."""
    known: set[str] = set()

    def ensure_shards(db: Any, shards: Any) -> int:
        new = {s.shard_id for s in shards} - known
        known.update(new)
        return len(new)

    monkeypatch.setattr(checkpoint, "ensure_shards", ensure_shards)
    cfg = ReplicatorConfig.model_validate({**copy.deepcopy(_MINIMAL), "concurrency": {"workers": 4}})
    kinesis = WatchedKinesis(2)
    originals = kinesis.shard_ids
    known.update(originals)                                  # run's start wrote them
    replication = Replication(cfg, kinesis=kinesis, open_target=lambda: None,  # type: ignore[arg-type,return-value]
                              owner_id="i-0abc:1:1", log=configure_logging("INFO", io.StringIO()), idle_sleep=0.01)
    pool = replication.pool = TargetPool(lambda: None, settings_for("aurora-postgresql", "fail"),  # type: ignore[arg-type,return-value]
                                         size=pool_size(2))
    pool._open = lambda: SimpleNamespace(rollback=lambda: None, close=lambda: None)  # type: ignore[method-assign,assignment,return-value]
    rig = Rig(kinesis, max_workers=4, watch=replication.watch, replication=replication)
    try:
        assert replication.worker_count == 2
        rig.wait_applied(rig.put_everywhere(5))
        kinesis.split_twice()
        rig.wait(lambda: rig.consumed(*originals), "the parents to be read to their end")

        replication.discover()

        assert replication.worker_count == 4 and pool.size == 6
        assert rig.events("new shards") == [{"count": 12}]
        assert rig.events("workers added") == [
            {"before": 2, "workers": 4, "stream_open_shards": 8, "max_workers": 4}]
        rig.wait_applied(rig.put_everywhere(5))
        assert replication.failure is None
        assert set().union(*(kinesis.readers[s] for s in kinesis.open_shard_ids())) == {
            f"dfr-worker-{i}" for i in range(4)}
        replication.discover()
        assert replication.worker_count == 4 and pool.size == 6 and len(rig.events("workers added")) == 1
        assert len(watched(replication.watch)) == 4
        replication.stop(5)
        assert not any(w.is_alive() for w in rig.workers.threads) and watched(replication.watch) == set()
    finally:
        rig.shutdown()


def test_workers_never_outnumber_the_configured_count_or_the_open_shards() -> None:
    kinesis = WatchedKinesis(1)
    parent = kinesis.shard_ids[0]
    rig = Rig(kinesis, max_workers=4)
    try:
        kinesis.split(parent)
        rig.wait(lambda: rig.consumed(parent), "the parent to be read to its end")
        rig.workers.add_shards(kinesis.list_shards())
        assert len(rig.workers) == 2                          # two open shards, although 4 are allowed
        kinesis.split_twice()                                 # 8 open shards, 4 allowed
        rig.workers.add_shards(kinesis.list_shards())
        assert len(rig.workers) == 4 and rig.scheduler.workers == 4
        rig.wait_applied(rig.put_everywhere(3))
        rig.workers.add_shards(kinesis.list_shards())         # nothing new: no change
        assert len(rig.workers) == 4 and rig.growth == [2, 4]
        assert [(e["before"], e["workers"]) for e in rig.events("workers added")] == [(1, 2), (2, 4)]
        assert kinesis.overlaps == [] and all(len(r) == 1 for r in kinesis.readers.values())
    finally:
        rig.shutdown()


def test_the_scheduler_counts_the_open_shards_of_the_stream() -> None:
    """The count rises to the shards the stream has open (as Kinesis counts them: a parent with a
    child does not count, whether or not it was read to its end), at most ``max_workers``, and never
    falls."""
    scheduler = ShardScheduler({"a": ShardProgress("a", closed=True)}, 1)
    assert scheduler.add([info("a"), info("b", "a"), info("c", "a")], max_workers=4) == (2, 2)
    assert scheduler.add([info(f"d{i}", "b") for i in range(8)], max_workers=4) == (9, 4)
    assert scheduler.add([info("e", "c")]) == (9, 4)            # without max_workers the count stays
    for shard_id in ("b", "c", "e", *(f"d{i}" for i in range(8))):
        scheduler.finished(shard_id, ShardProgress(shard_id, closed=True))
    assert scheduler.add([], max_workers=4) == (0, 4)           # an idle worker stays


def test_parents_still_being_read_do_not_count_and_a_merge_adds_no_worker() -> None:
    """Splits seen while the parents are read (the lag that comes with load): one worker per child,
    not per parent and child, which would leave a worker per parent idle once the parents end. A
    merge closes two shards for one."""
    scheduler = ShardScheduler({"p": ShardProgress("p"), "q": ShardProgress("q")}, 2)
    split = [info("p"), info("q"), info("p1", "p"), info("p2", "p"), info("q1", "q"), info("q2", "q")]
    assert scheduler.add(split, max_workers=8) == (4, 4)
    shards = {s: ShardProgress(s) for s in "abcd"}
    scheduler = ShardScheduler(shards, 4)
    assert scheduler.add([info("m", "a", "b")], max_workers=8) == (3, 4)


def test_the_count_stays_above_every_worker_that_holds_a_shard() -> None:
    """Lowered after threads failed to start, the count keeps every index that holds a shard (none
    should: only a worker's own thread claims for it), so ``claim`` can count their load."""
    scheduler = ShardScheduler({"a": ShardProgress("a"), "b": ShardProgress("b")}, 4)
    assert scheduler.claim(2) == ["a"]
    assert scheduler.limit_workers(1) == 3 and scheduler.claim(0) == ["b"]
    assert scheduler.limit_workers(5) == 3                     # never higher than it was


def test_running_workers_leave_new_shards_to_the_workers_about_to_start() -> None:
    """The count rises with the shards, in one step: ``claim`` balances over the workers about to
    start, so the two running workers cannot take all eight new shards before they do."""
    scheduler = ShardScheduler({"a": ShardProgress("a", closed=True)}, 2)
    scheduler.add([info(f"b{i}", "a") for i in range(8)], max_workers=4)
    loads = {0: len(scheduler.claim(0)), 1: len(scheduler.claim(1))}
    assert loads == {0: 1, 1: 1}
    assert scheduler.claim(0) == [] and scheduler.claim(1) == []     # workers 2 and 3 have none yet
    for worker in (2, 3, 0, 1, 2, 3):
        loads[worker] = loads.get(worker, 0) + len(scheduler.claim(worker))
    assert loads == {0: 2, 1: 2, 2: 2, 3: 2}


def test_running_workers_cannot_take_the_new_shards_before_the_added_ones_start(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Here the two running workers claim right after discovery adds four children, before any
    added worker starts: each takes one, because the count rose in the step that added them, and
    every worker reads a child. The connection pool grows before an added worker starts."""
    order: list[tuple[str, int]] = []
    start = Worker.start

    def recorded_start(worker: Worker) -> None:
        order.append(("start", worker.index))
        start(worker)

    monkeypatch.setattr(Worker, "start", recorded_start)
    kinesis = WatchedKinesis(2)
    originals = kinesis.shard_ids
    rig = Rig(kinesis, max_workers=4, on_growth=lambda count: order.append(("grow", count)))
    try:
        rig.wait_applied(rig.put_everywhere(3))
        for shard in originals:
            kinesis.split(shard)
        rig.wait(lambda: rig.consumed(*originals), "the parents to be read to their end")
        add, claim = rig.scheduler.add, rig.scheduler.claim
        claims: dict[int, int] = {}
        counting = threading.Lock()

        def counted_claim(worker: int) -> list[str]:
            got = claim(worker)
            with counting:
                claims[worker] = claims.get(worker, 0) + 1
            return got

        def add_then_let_the_running_workers_claim(shards: Any, **kwargs: Any) -> tuple[int, int]:
            shards = list(shards)
            known = rig.scheduler.progress()
            result = add(shards, **kwargs)
            if any(s.shard_id not in known for s in shards):
                with counting:
                    seen = dict(claims)
                rig.wait(lambda: all(claims.get(w, 0) > seen.get(w, 0) for w in (0, 1)),
                         "the running workers to claim")
            return result

        monkeypatch.setattr(rig.scheduler, "claim", counted_claim)
        monkeypatch.setattr(rig.scheduler, "add", add_then_let_the_running_workers_claim)
        rig.workers.add_shards(kinesis.list_shards())
        rig.wait_applied(rig.put_everywhere(3))
        children = kinesis.open_shard_ids()
        assert [len(kinesis.readers[c]) for c in children] == [1, 1, 1, 1]
        assert set().union(*(kinesis.readers[c] for c in children)) == {f"dfr-worker-{i}" for i in range(4)}
        assert order == [("start", 0), ("start", 1), ("grow", 4), ("start", 2), ("start", 3)]
    finally:
        rig.shutdown()


def test_a_split_seen_while_the_parents_are_read_adds_a_worker_per_child() -> None:
    """Under load the parents lag, so discovery sees the split before they end. Their children take
    over their workers: 2 shards split in two give 4 workers, not 6 of which 2 idle until run
    restarts."""
    kinesis = WatchedKinesis(2)
    originals = kinesis.shard_ids
    rig = Rig(kinesis, max_workers=8)
    try:
        rig.wait_applied(rig.put_everywhere(3))
        readers = {"dfr-worker-0", "dfr-worker-1"}
        kinesis.hold = readers                                  # the parents are not read to their end
        rig.wait(lambda: kinesis.held == readers, "the reads to wait")
        for shard in originals:
            kinesis.split(shard)
        rig.workers.add_shards(kinesis.list_shards())
        assert not any(rig.scheduler.progress()[s].closed for s in originals)
        assert len(rig.workers) == 4
        assert rig.events("workers added") == [
            {"before": 2, "workers": 4, "stream_open_shards": 4, "max_workers": 8}]
        kinesis.hold = set()
        rig.wait_applied(rig.put_everywhere(3))
        children = kinesis.open_shard_ids()
        assert set().union(*(kinesis.readers[c] for c in children)) == {f"dfr-worker-{i}" for i in range(4)}
        rig.workers.add_shards(kinesis.list_shards())
        assert rig.consumed(*originals) and len(rig.workers) == 4
    finally:
        rig.shutdown()


def test_a_merge_adds_no_worker() -> None:
    """Two shards merged into one, seen before they end: the stream has one shard fewer."""
    kinesis = WatchedKinesis(4)
    a, b = kinesis.shard_ids[:2]
    rig = Rig(kinesis, max_workers=8)
    try:
        rig.wait_applied(rig.put_everywhere(2))
        readers = {f"dfr-worker-{i}" for i in range(4)}
        kinesis.hold = readers
        rig.wait(lambda: kinesis.held == readers, "the reads to wait")
        merged = kinesis.merge(a, b)
        rig.workers.add_shards(kinesis.list_shards())
        assert len(rig.workers) == 4 and rig.scheduler.workers == 4 and rig.events("workers added") == []
        kinesis.hold = set()
        rig.wait_applied(rig.put_everywhere(2))
        assert len(kinesis.readers[merged]) == 1
    finally:
        rig.shutdown()


def stale_stream(kinesis: WatchedKinesis, max_workers: int) -> Rig:
    """A stream older than its retention period, the shards at start read up to now: a reader
    whose bound falls back to the stream floor stops run ("records ... may be gone")."""
    now = datetime.now(timezone.utc)
    return Rig(kinesis, max_workers=max_workers, floor=now - timedelta(days=30), retention=timedelta(hours=24),
               caught_up_at=now)


def test_a_shard_discovery_adds_just_before_a_claim_is_read_with_its_parents(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A worker builds the reader of a shard it claims from the progress at the claim. From a copy
    taken before it, a shard that discovery added just then had no parents: its retention bound
    fell back to the stream floor, and run stopped as if the shard's records had expired."""
    kinesis = WatchedKinesis(1)
    parent = kinesis.shard_ids[0]
    rig = stale_stream(kinesis, 1)
    try:
        rig.wait_applied(rig.put_everywhere(3))
        kinesis.split(parent)
        txs = rig.put_everywhere(3)
        rig.wait(lambda: rig.consumed(parent), "the parent to be read to its end")
        claim, discovered = rig.scheduler.claim, []

        def discovery_lands_first(worker: int) -> list[str]:
            if not discovered:
                discovered.append(rig.scheduler.add(kinesis.list_shards()))
            return claim(worker)

        monkeypatch.setattr(rig.scheduler, "claim", discovery_lands_first)
        rig.wait_applied(txs)
        assert discovered
    finally:
        rig.shutdown()


def test_a_parent_ended_just_before_a_claim_bounds_its_children(monkeypatch: pytest.MonkeyPatch) -> None:
    """The same for a parent that another worker read to its end just before the claim, the case
    added workers are for: idle, they claim the children of the parents others are reading. From a
    copy taken before, the parent (found after start) had no arrival time, and its children's bound
    fell back to the stream floor. Here both other workers wait at their claim until it ends."""
    kinesis = WatchedKinesis(1)
    original = kinesis.shard_ids[0]
    rig = stale_stream(kinesis, 4)
    try:
        txs = rig.put_everywhere(3)
        rig.wait_applied(txs)
        p1, _ = kinesis.split(original)
        txs |= rig.put_everywhere(3)
        kinesis.split(p1)
        txs |= rig.put_everywhere(3)                         # on p1's children and p2
        rig.wait(lambda: rig.consumed(original), "the original to be read to its end")
        claim, finished = rig.scheduler.claim, rig.scheduler.finished
        waiting: set[int] = set()
        guard = threading.Lock()

        def claim_once_p1_ends(worker: int) -> list[str]:
            owner = rig.scheduler._assigned.get(p1)
            if owner is not None and owner != worker:
                with guard:
                    waiting.add(worker)
                rig.wait(lambda: rig.consumed(p1), "p1 to be read to its end")
            return claim(worker)

        def end_p1_once_the_others_wait(shard_id: str, progress: ShardProgress) -> None:
            if shard_id == p1:
                rig.wait(lambda: len(waiting) == len(rig.workers) - 1, "the other workers to wait at their claim")
            finished(shard_id, progress)

        monkeypatch.setattr(rig.scheduler, "claim", claim_once_p1_ends)
        monkeypatch.setattr(rig.scheduler, "finished", end_p1_once_the_others_wait)
        rig.workers.add_shards(kinesis.list_shards())
        assert len(rig.workers) == 3                           # p1's two children and p2
        rig.wait_applied(txs)
        assert len(waiting) == 2
    finally:
        rig.shutdown()


def test_added_workers_are_watched_and_stop_with_run() -> None:
    """An added worker stuck in a Kinesis read is a stall like any other (the watchdog's check is
    per thread), and stopping run stops it."""
    kinesis = WatchedKinesis(1)
    parent = kinesis.shard_ids[0]
    watch = Watchdog(0.3)
    rig = Rig(kinesis, max_workers=3, watch=watch)
    try:
        rig.wait(lambda: watched(watch) == {"dfr-worker-0"}, "the first worker to register")
        kinesis.split(parent)
        rig.wait(lambda: rig.consumed(parent), "the parent to be read to its end")
        kinesis.hold = {"dfr-worker-1"}
        rig.workers.add_shards(kinesis.list_shards())
        assert len(rig.workers) == 2                            # two children
        rig.wait(lambda: watched(watch) == {"dfr-worker-0", "dfr-worker-1"}, "the added worker to register")
        rig.wait(lambda: watch.check() is not None, "the stuck read to be seen")
        stall = watch.check()
        assert stall is not None and stall.thread == "dfr-worker-1" and stall.operation.startswith("read shardId-")
        kinesis.hold = set()
        rig.stop.set()
        rig.workers.add_shards([*kinesis.list_shards(), info("shardId-x", *kinesis.open_shard_ids())])
        assert len(rig.workers) == 2                            # nothing starts once run is stopping
        rig.workers.join(5)
        assert not any(w.is_alive() for w in rig.workers.threads)
        assert watched(watch) == set()
    finally:
        rig.shutdown()


def test_a_worker_that_cannot_start_does_not_hold_back_the_new_shards(monkeypatch: pytest.MonkeyPatch) -> None:
    """Left counted, a worker that never started would keep every running one from taking a
    second shard: the shards beyond one per running worker would wait forever."""
    kinesis = WatchedKinesis(1)
    parent = kinesis.shard_ids[0]
    rig = Rig(kinesis, max_workers=4)
    start, refused = Worker.start, []

    def start_unless_the_fourth(worker: Worker) -> None:
        if worker.index == 3 and not refused:
            refused.append(worker.index)
            raise RuntimeError("can't start new thread")
        start(worker)

    monkeypatch.setattr(Worker, "start", start_unless_the_fourth)
    try:
        kinesis.split_twice()                                   # 2 + 4 not consumed
        rig.wait(lambda: rig.consumed(parent), "the parent to be read to its end")
        with pytest.raises(RuntimeError):
            rig.workers.add_shards(kinesis.list_shards())
        assert len(rig.workers) == 3 and rig.scheduler.workers == 3
        assert [(e["before"], e["workers"]) for e in rig.events("workers added")] == [(1, 3)]
        rig.wait_applied(rig.put_everywhere(4))                 # 4 open shards, 3 workers
        rig.workers.add_shards(kinesis.list_shards())           # the next discovery tries again
        assert len(rig.workers) == 4 and rig.scheduler.workers == 4
        # A shard already doubled up stays so: the retried worker takes only shards that appear later.
        rig.wait_applied(rig.put_everywhere(2))
        assert "dfr-worker-3" not in set().union(*kinesis.readers.values())
        leaf = kinesis.open_shard_ids()[0]
        kinesis.split(leaf)
        rig.wait(lambda: rig.consumed(leaf), "the split shard to be read to its end")
        rig.workers.add_shards(kinesis.list_shards())
        rig.wait_applied(rig.put_everywhere(2))
        assert "dfr-worker-3" in set().union(*kinesis.readers.values())
    finally:
        rig.shutdown()


def test_a_grown_pool_lets_a_waiting_caller_in_at_once() -> None:
    pool = TargetPool(lambda: None, settings_for("aurora-postgresql", "fail"), size=1,  # type: ignore[arg-type,return-value]
                      acquire_timeout=10)
    pool._open = lambda: SimpleNamespace(rollback=lambda: None, close=lambda: None)  # type: ignore[method-assign,assignment,return-value]
    got = threading.Event()

    def second() -> None:
        with pool.connection():
            got.set()

    with pool.connection():
        waiting = threading.Thread(target=second)
        waiting.start()
        assert not got.wait(0.3)                               # the only connection is in use
        pool.grow(2)
        assert got.wait(0.5)                                   # woken, not at its next 1-second check
    waiting.join(5)
    pool.grow(1)
    assert pool.size == 2                                      # never smaller
    pool.close()
