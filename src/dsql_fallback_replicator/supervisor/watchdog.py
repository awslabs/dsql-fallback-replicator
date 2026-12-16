# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Detect a ``run`` that is alive but makes no progress (requirement 8-15; design §7).

Every worker thread, the supervisor thread and the main thread register an ``Activity``. A
thread marks the start and end of each unit of work (a Kinesis read, a batch, a supervisor job,
a lease heartbeat) and every known wait inside it (retry backoff, Kinesis throttling,
backpressure pause). A thread of its own checks the activities every few seconds. A thread that
has been inside one unit of work for ``watchdog_seconds`` without a known wait is stuck (a
deadlock, or a network black hole that no timeout turned into an error), and ``run`` exits with
code 1 so systemd restarts it.

The check cannot live on the main thread: a stuck batch transaction holds the shared lock on
the lease row, so the main thread's heartbeat UPDATE waits behind it. The checking thread also
sends systemd's ``WATCHDOG=1``, so systemd restarts the process only if the checking itself stops.

The check is per thread: one healthy worker does not hide a stuck one, whose shards would
otherwise stop without an error. A thread between units of work (idle, sleeping until the next
poll) is never stuck.

Waits are noted through a thread-local, so the shared Applier and ShardReader need no handle:
``note_wait()`` outside a registered thread does nothing.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Optional

_local = threading.local()


class Activity:
    """One thread's progress. Written by its thread, read by the main thread."""

    def __init__(self, name: str, clock: Callable[[], float] = time.monotonic) -> None:
        self.name = name
        self._clock = clock
        self._lock = threading.Lock()
        self._operation: Optional[str] = None
        self._since = clock()
        self._last_wait: Optional[float] = None
        self.wait_reason: Optional[str] = None
        self.last_progress = clock()

    def register(self) -> "Activity":
        """Make this the current thread's activity (call from the thread itself)."""
        _local.activity = self
        return self

    @contextmanager
    def working(self, operation: str) -> Iterator[None]:
        with self._lock:
            self._operation, self._since = operation, self._clock()
        try:
            yield
        finally:
            with self._lock:
                self._operation = None
                self.last_progress = self._clock()

    def waited(self, reason: str) -> None:
        with self._lock:
            self._last_wait = self._clock()
            self.wait_reason = reason

    def stuck_for(self) -> Optional[tuple[str, float]]:
        """(operation, seconds without progress) while inside an operation, else None."""
        with self._lock:
            if self._operation is None:
                return None
            start = self._since if self._last_wait is None else max(self._since, self._last_wait)
            return self._operation, self._clock() - start


def current() -> Optional[Activity]:
    return getattr(_local, "activity", None)


def note_wait(reason: str) -> None:
    """A known reason for no progress (retry backoff, throttling, backpressure)."""
    activity = current()
    if activity is not None:
        activity.waited(reason)


@contextmanager
def working(operation: str) -> Iterator[None]:
    activity = current()
    if activity is None:
        yield
        return
    with activity.working(operation):
        yield


@dataclass(frozen=True)
class Stall:
    thread: str
    operation: str
    seconds: float


class Watchdog:
    def __init__(self, limit_seconds: float) -> None:
        self.limit = limit_seconds
        self._lock = threading.Lock()
        self._activities: list[Activity] = []
        self._thread: Optional[threading.Thread] = None

    def start(self, *, stop: threading.Event, on_stall: Callable[[Stall], None],
              ping: Callable[[], object] = lambda: None) -> None:
        """Check every ``limit / 10`` seconds (at most 5) until ``stop``; ``on_stall`` once."""
        interval = min(5.0, max(0.05, self.limit / 10))

        def loop() -> None:
            while not stop.wait(interval):
                stall = self.check()
                if stall is not None:
                    on_stall(stall)
                    return
                ping()

        self._thread = threading.Thread(target=loop, name="dfr-watchdog", daemon=True)
        self._thread.start()

    def join(self, timeout: float) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    def add(self, activity: Activity) -> Activity:
        with self._lock:
            self._activities.append(activity)
        return activity

    def remove(self, activity: Activity) -> None:
        with self._lock:
            if activity in self._activities:
                self._activities.remove(activity)

    def check(self) -> Optional[Stall]:
        with self._lock:
            activities = list(self._activities)
        worst: Optional[Stall] = None
        for activity in activities:
            state = activity.stuck_for()
            if state is None or state[1] < self.limit:
                continue
            if worst is None or state[1] > worst.seconds:
                worst = Stall(activity.name, state[0], state[1])
        return worst
