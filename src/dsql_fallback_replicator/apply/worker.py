# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Shard workers (requirements 3-1, 3-4, 9-3; design §1.2, §3.1, §3.11).

One thread per worker. A worker runs its shards round robin: poll, buffer, apply every
ready batch. A shard belongs to exactly one worker at a time, and a child shard starts only
after all its parents are fully consumed. Workers share nothing but the immutable mapping
reference; concurrency on the same primary key is ordered by the watermark row lock.

``run`` starts one worker per shard not fully consumed, at most ``concurrency.workers``. When
resharding opens more shards, ``ShardWorkers.add_shards`` starts more, up to one per shard the
stream has open; a worker is never stopped before ``run`` stops (one without a shard idles).
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Optional

from ..backoff import Backoff
from ..logs import event
from ..meta import checkpoint, fragments
from ..source import retention
from ..source.kinesis import IteratorPosition, KinesisClient, ShardInfo
from ..source.retention import ShardProgress
from ..source.shard_reader import ShardReader
from ..supervisor import watchdog
from ..supervisor.metrics import RunStats
from .applier import Applier, StopRequested
from .backpressure import Backpressure
from .batch import Batch, BatchBuilder, require_known_columns
from .errors import is_connection_loss
from .reassemble import Reassembler

IDLE_SLEEP_SECONDS = 1.0
CAUGHT_UP_INTERVAL_SECONDS = 60.0


class ShardScheduler:
    """Which shard runs on which worker. Thread-safe."""

    def __init__(self, progress: Mapping[str, ShardProgress], workers: int) -> None:
        self._lock = threading.Lock()
        self._progress = dict(progress)
        self._workers = workers
        self._assigned: dict[str, int] = {}

    def add(self, shards: Iterable[ShardInfo], *, max_workers: int = 0) -> tuple[int, int]:
        """Track new shards (resharding). Returns (the stream's open shards, workers).

        With ``max_workers`` the worker count rises to the stream's open shards, at most
        ``max_workers``, in the same step: ``claim`` balances over every index below the count,
        so the running workers cannot take the new shards before the added ones start. The
        count never falls here."""
        with self._lock:
            for shard in shards:
                self._progress.setdefault(shard.shard_id, ShardProgress(shard.shard_id, shard.parents))
            open_shards = self._stream_open_shards()
            self._workers = max(self._workers, min(open_shards, max_workers))
            return open_shards, self._workers

    def _stream_open_shards(self) -> int:
        """The shards the stream has open, as Kinesis counts them: not fully consumed, and no
        tracked shard's parent. A parent still being read does not count, its children do: they
        take over its worker when it ends. Counting both would leave a worker per parent idle until
        ``run`` restarts, and a merge would add one. Caller holds the lock."""
        parents = {p for s in self._progress.values() for p in s.parent_shard_ids}
        return sum(1 for shard_id, s in self._progress.items() if not s.closed and shard_id not in parents)

    @property
    def workers(self) -> int:
        with self._lock:
            return self._workers

    def limit_workers(self, count: int) -> int:
        """Back to ``count`` workers when the threads above it could not start; returns the count
        set. Only a worker's own thread claims for its index, so those indices hold no shard; left
        counted, they would keep every running worker from taking a second shard. Never below an
        index that holds a shard (``claim`` counts the load of every owner)."""
        with self._lock:
            owners = 1 + max(self._assigned.values(), default=-1)
            self._workers = min(self._workers, max(1, count, owners))
            return self._workers

    def progress(self) -> dict[str, ShardProgress]:
        with self._lock:
            return dict(self._progress)

    def finished(self, shard_id: str, progress: ShardProgress) -> None:
        with self._lock:
            self._progress[shard_id] = progress
            self._assigned.pop(shard_id, None)

    def _eligible(self) -> list[str]:
        ready = []
        for shard_id, state in sorted(self._progress.items()):
            if state.closed or shard_id in self._assigned:
                continue
            parents = [self._progress.get(p) for p in state.parent_shard_ids]
            # A parent we never tracked has aged out of the stream: nothing left to wait for.
            if all(p is None or p.closed for p in parents):
                ready.append(shard_id)
        return ready

    def claim(self, worker: int) -> list[str]:
        """New shards for ``worker``: eligible shards go to the least loaded worker."""
        with self._lock:
            claimed = []
            for shard_id in self._eligible():
                load = [0] * self._workers
                for owner in self._assigned.values():
                    load[owner] += 1
                if load[worker] == min(load):
                    self._assigned[shard_id] = worker
                    claimed.append(shard_id)
            return claimed

    @property
    def open_shards(self) -> int:
        with self._lock:
            return sum(1 for s in self._progress.values() if not s.closed)


@dataclass
class RetentionHolder:
    """The stream's retention period and the increases seen (``retention.Retention``),
    refreshed by the supervisor loop."""

    period: timedelta
    increases: tuple[retention.RetentionIncrease, ...] = ()

    def __call__(self) -> retention.Retention:
        return retention.Retention(self.period, self.increases)

    def observe(self, period: timedelta, now: datetime) -> None:
        state = self().observe(period, now)
        self.period, self.increases = state.period, state.increases


@dataclass
class RunnerContext:
    kinesis: KinesisClient
    applier: Applier
    builder_factory: Callable[[str], BatchBuilder]
    floor: datetime
    initial: IteratorPosition
    retention: RetentionHolder
    backpressure: Optional[Backpressure] = None
    refresh_catalog: Optional[Callable[[frozenset[str]], None]] = None
    on_unknown_column: str = "ignore"
    reassembler: Optional[Reassembler] = None
    stats: Optional[RunStats] = None
    watch: Optional[watchdog.Watchdog] = None      # stall detection (8-15)
    log: logging.Logger = field(default_factory=lambda: logging.getLogger("dsql_fallback_replicator"))


class ShardRunner:
    """One shard: poll once, apply what is ready."""

    def __init__(self, shard_id: str, progress: Mapping[str, ShardProgress], ctx: RunnerContext, *,
                 monotonic: Callable[[], float] = time.monotonic) -> None:
        state = progress.get(shard_id, ShardProgress(shard_id))
        self.shard_id = shard_id
        self.ctx = ctx
        self.state = state
        self._monotonic = monotonic
        self.reader = ShardReader(
            ctx.kinesis, shard_id, checkpoint=state.sequence_number,
            initial=checkpoint.start_position(state, ctx.initial),
            bound=retention.lower_bound(state, progress, ctx.floor), retention_period=ctx.retention,
            backpressure=ctx.backpressure)
        self.builder = ctx.builder_factory(shard_id)
        self._last_caught_up = -CAUGHT_UP_INTERVAL_SECONDS
        self.done = False
        self.last_commit_at: Optional[float] = None

    def step(self) -> int:
        """Records received by this poll. Sets ``done`` once the closed shard is fully applied."""
        with watchdog.working(f"read {self.shard_id}"):
            result = self.reader.poll()
        if self.ctx.stats is not None:
            self.ctx.stats.record_poll(self.shard_id, result.millis_behind_latest)
        self.builder.add(result)
        while self.builder.ready():
            batch = self.builder.take()
            if batch is None:
                break
            with watchdog.working(f"apply {self.shard_id}"):
                self._apply(batch)
        tip = self.builder.take_idle_caught_up()
        if tip is not None and self._monotonic() - self._last_caught_up >= CAUGHT_UP_INTERVAL_SECONDS:
            with watchdog.working(f"apply {self.shard_id}"):
                self.ctx.applier.record_caught_up(self.shard_id, tip)
            self._last_caught_up = self._monotonic()
            self.state = replace(self.state, caught_up_at=tip)
        if self.reader.closed and self.builder.pending == 0 and not self.builder.ready():
            self.done = True
        return len(result.records)

    def _apply(self, batch: Batch) -> None:
        if batch.catalog_refresh and self.ctx.refresh_catalog is not None:
            self.ctx.refresh_catalog(batch.catalog_refresh)
            batch = self.builder.rebuild(batch)
        require_known_columns(batch, self.ctx.on_unknown_column)
        self.ctx.applier.apply(batch)
        self.last_commit_at = self._monotonic()
        if self.ctx.reassembler is not None and (batch.fragments or batch.chunked):
            # Right after the commit: the last fragment needs no further Kinesis input (design §3.6).
            self.ctx.reassembler.run(self.shard_id, fragments.touched_chunks(batch))
        s = self.state
        self.state = ShardProgress(
            self.shard_id, s.parent_shard_ids, batch.last_sequence or s.sequence_number,
            batch.last_arrival_at or s.last_arrival_at,
            max(filter(None, [s.caught_up_at, batch.caught_up_at]), default=None), s.closed or batch.closes_shard)
        for note in batch.notes:
            event(self.ctx.log, logging.WARNING, "value note", table=note.table_key, column=note.column,
                  note=note.message)


class Worker(threading.Thread):
    def __init__(self, index: int, scheduler: ShardScheduler, ctx: RunnerContext, stop: threading.Event,
                 on_failure: Callable[[BaseException], None], *, idle_sleep: float = IDLE_SLEEP_SECONDS) -> None:
        super().__init__(name=f"dfr-worker-{index}", daemon=True)
        self.index = index
        self.scheduler = scheduler
        self.ctx = ctx
        self.stop_event = stop
        self.on_failure = on_failure
        self.idle_sleep = idle_sleep
        self.runners: dict[str, ShardRunner] = {}
        self._backoff = Backoff(0.5, 30.0)

    def run(self) -> None:
        activity = None
        if self.ctx.watch is not None:
            activity = self.ctx.watch.add(watchdog.Activity(self.name)).register()
        try:
            while not self.stop_event.is_set():
                claimed = self.scheduler.claim(self.index)
                if claimed:
                    # Copied after the claim: a parent another worker ended, or a shard that discovery
                    # added, just before it is in the copy (the parent's end, the new shard's parents).
                    # Without them the reader's retention bound falls back to the stream floor.
                    progress = self.scheduler.progress()
                    for shard_id in claimed:
                        self.runners[shard_id] = ShardRunner(shard_id, progress, self.ctx)
                received = 0
                for shard_id, runner in list(self.runners.items()):
                    if self.stop_event.is_set():
                        return
                    try:
                        received += runner.step()
                    except Exception as exc:  # noqa: BLE001 - only a lost target is handled here
                        if not is_connection_loss(exc):
                            raise
                        self._read_again(shard_id, runner, exc)
                        continue
                    self._backoff.reset()
                    if runner.done:
                        self.scheduler.finished(shard_id, runner.state)
                        del self.runners[shard_id]
                        if self.ctx.stats is not None:
                            self.ctx.stats.forget_shard(shard_id)
                        event(self.ctx.log, logging.INFO, "shard fully consumed", shard=shard_id)
                if received == 0:
                    self.stop_event.wait(self.idle_sleep)
        except StopRequested:
            return          # run is stopping; the uncommitted batch is read again next time
        except BaseException as exc:  # noqa: BLE001 - reported to the main thread, which stops run
            self.on_failure(exc)
        finally:
            if activity is not None and self.ctx.watch is not None:
                self.ctx.watch.remove(activity)

    def _read_again(self, shard_id: str, runner: ShardRunner, exc: Exception) -> None:
        """The target dropped out outside a batch (an idle shard's checkpoint, a catalog read; D44).
        Records read but not committed are dropped; the shard is read again from its committed
        position after a backoff. The applier itself retries lost connections without a limit."""
        event(self.ctx.log, logging.WARNING, "target unavailable; reading the shard again from its checkpoint",
              shard=shard_id, error=str(exc)[:500])
        progress = {**self.scheduler.progress(), shard_id: runner.state}
        self.runners[shard_id] = ShardRunner(shard_id, progress, self.ctx)
        self.stop_event.wait(self._backoff.next_delay())


class ShardWorkers:
    """The worker threads of ``run``. ``start`` starts the count ``run`` chose (one per shard not
    fully consumed, at most ``max_workers``); ``add_shards`` (resharding) adds workers up to one per
    shard the stream has open, at most ``max_workers``. A worker is never stopped before ``run``
    stops: an idle one costs a thread, and the stream splits again when the load returns.
    Thread-safe: the supervisor adds shards while the main thread may be stopping ``run``.

    ``before_growth(workers)`` runs before added workers start (the connection pool grows to
    match them)."""

    def __init__(self, scheduler: ShardScheduler, ctx: RunnerContext, stop: threading.Event,
                 on_failure: Callable[[BaseException], None], *, max_workers: int,
                 idle_sleep: float = IDLE_SLEEP_SECONDS,
                 before_growth: Callable[[int], None] = lambda workers: None) -> None:
        self.scheduler = scheduler
        self.ctx = ctx
        self.stop_event = stop
        self.on_failure = on_failure
        self.max_workers = max_workers
        self.idle_sleep = idle_sleep
        self._before_growth = before_growth
        self._lock = threading.Lock()
        self._threads: list[Worker] = []

    def __len__(self) -> int:
        with self._lock:
            return len(self._threads)

    @property
    def threads(self) -> list[Worker]:
        with self._lock:
            return list(self._threads)

    def start(self, count: int) -> None:
        with self._lock:
            self._start(count)

    def _start(self, count: int) -> None:
        for index in range(len(self._threads), count):
            worker = Worker(index, self.scheduler, self.ctx, self.stop_event, self.on_failure,
                            idle_sleep=self.idle_sleep)
            worker.start()
            self._threads.append(worker)

    def add_shards(self, shards: Iterable[ShardInfo]) -> None:
        """Track new shards; start workers while the stream's open shards outnumber them, up to
        ``max_workers``. A child waiting for its parent counts, so its worker is running when the
        parent ends. Nothing starts once ``run`` is stopping."""
        with self._lock:
            if self.stop_event.is_set():
                self.scheduler.add(shards)
                return
            before = len(self._threads)
            open_shards, wanted = self.scheduler.add(shards, max_workers=self.max_workers)
            if wanted <= before:
                return
            try:
                self._before_growth(wanted)
                self._start(wanted)
            finally:
                started = len(self._threads)
                if started < wanted:         # a thread could not start: the next discovery tries again
                    kept = self.scheduler.limit_workers(started)
                    if kept > max(1, started):   # not expected: only a worker's own thread claims for it
                        event(self.ctx.log, logging.WARNING, "worker count kept above the running workers",
                              workers=kept, running=started)
                if started > before:
                    event(self.ctx.log, logging.INFO, "workers added", before=before, workers=started,
                          stream_open_shards=open_shards, max_workers=self.max_workers)

    def join(self, timeout: float) -> None:
        """After ``stop`` is set: no worker starts after this takes the list."""
        for worker in self.threads:
            worker.join(timeout)
