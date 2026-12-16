# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read slower instead of running out of memory (requirements 8-10, 9-5; design §7).

Each shard reader asks before every ``GetRecords``: at 70% of the memory budget it halves
``Limit``, at 90% it stops polling for a second. A slow target (long waits for a pooled
connection) has the same effect. Growing lag is better than a process killed for memory.
"""

from __future__ import annotations

import os
import resource
import sys
import threading
import time
from collections.abc import Callable
from enum import Enum
from typing import Optional


class Level(str, Enum):
    NORMAL = "normal"
    SLOW = "slow"        # halve GetRecords Limit
    PAUSE = "pause"      # skip this poll and wait


def current_rss_bytes() -> int:
    """Resident set size of this process."""
    try:
        with open("/proc/self/statm", encoding="ascii") as statm:   # Linux (EC2)
            return int(statm.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError):
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return peak if sys.platform == "darwin" else peak * 1024   # peak RSS: an upper bound elsewhere


class MemoryGauge:
    """RSS as a fraction of the budget, sampled at most every ``min_interval`` seconds."""

    def __init__(self, limit_bytes: int, *, sampler: Callable[[], int] = current_rss_bytes,
                 min_interval: float = 0.5, clock: Callable[[], float] = time.monotonic) -> None:
        if limit_bytes <= 0:
            raise ValueError("limit_bytes must be positive")
        self.limit_bytes = limit_bytes
        self._sampler = sampler
        self._min_interval = min_interval
        self._clock = clock
        self._lock = threading.Lock()
        self._sampled_at: Optional[float] = None
        self._fraction = 0.0

    def fraction(self) -> float:
        with self._lock:
            now = self._clock()
            if self._sampled_at is None or now - self._sampled_at >= self._min_interval:
                self._fraction = self._sampler() / self.limit_bytes
                self._sampled_at = now
            return self._fraction


class Backpressure:
    def __init__(self, gauge: MemoryGauge, *, slow_at: float = 0.7, pause_at: float = 0.9,
                 pool_wait_seconds: Optional[Callable[[], float]] = None, pool_wait_threshold: float = 5.0) -> None:
        if not 0 < slow_at < pause_at <= 1:
            raise ValueError("need 0 < slow_at < pause_at <= 1")
        self.gauge = gauge
        self.slow_at = slow_at
        self.pause_at = pause_at
        self._pool_wait = pool_wait_seconds
        self._pool_threshold = pool_wait_threshold

    def level(self) -> Level:
        memory = self.gauge.fraction()
        wait = self._pool_wait() if self._pool_wait is not None else 0.0
        if memory >= self.pause_at or wait >= 2 * self._pool_threshold:
            return Level.PAUSE
        if memory >= self.slow_at or wait >= self._pool_threshold:
            return Level.SLOW
        return Level.NORMAL
