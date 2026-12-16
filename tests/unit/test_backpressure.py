# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""MemoryGauge and Backpressure levels (task 4.2, requirements 8-10, 9-5)."""

from __future__ import annotations

import pytest

from dsql_fallback_replicator.apply.backpressure import Backpressure, Level, MemoryGauge, current_rss_bytes


def test_levels_at_70_and_90_percent() -> None:
    usage = [0]
    gauge = MemoryGauge(1000, sampler=lambda: usage[0], min_interval=0)
    pressure = Backpressure(gauge)
    for used, level in ((0, Level.NORMAL), (699, Level.NORMAL), (700, Level.SLOW), (899, Level.SLOW),
                        (900, Level.PAUSE), (1500, Level.PAUSE)):
        usage[0] = used
        assert pressure.level() is level, used


def test_samples_are_cached_between_intervals() -> None:
    calls = []
    now = [0.0]
    gauge = MemoryGauge(100, sampler=lambda: calls.append(1) or 50, min_interval=0.5, clock=lambda: now[0])
    gauge.fraction()
    gauge.fraction()
    now[0] = 0.6
    gauge.fraction()
    assert len(calls) == 2


def test_slow_pool_has_the_same_effect() -> None:
    wait = [0.0]
    pressure = Backpressure(MemoryGauge(100, sampler=lambda: 0, min_interval=0), pool_wait_seconds=lambda: wait[0],
                            pool_wait_threshold=5)
    assert pressure.level() is Level.NORMAL
    wait[0] = 5
    assert pressure.level() is Level.SLOW
    wait[0] = 10
    assert pressure.level() is Level.PAUSE


def test_invalid_thresholds() -> None:
    with pytest.raises(ValueError):
        Backpressure(MemoryGauge(1), slow_at=0.9, pause_at=0.7)
    with pytest.raises(ValueError):
        MemoryGauge(0)


def test_rss_is_measured() -> None:
    assert current_rss_bytes() > 1024 * 1024
