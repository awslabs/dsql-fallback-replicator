# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Exponential backoff with jitter: ``min(cap, base * 2**n) * U(0.5, 1.5)`` (requirements 3-8, 8-1)."""

from __future__ import annotations

import random
from typing import Optional


class Backoff:
    def __init__(self, base_seconds: float, cap_seconds: float, rng: Optional[random.Random] = None) -> None:
        if base_seconds <= 0 or cap_seconds < base_seconds:
            raise ValueError("need 0 < base_seconds <= cap_seconds")
        self.base = base_seconds
        self.cap = cap_seconds
        self.attempt = 0
        self._rng = rng or random.Random()

    def next_delay(self) -> float:
        delay = min(self.cap, self.base * (2 ** min(self.attempt, 32))) * self._rng.uniform(0.5, 1.5)
        self.attempt += 1
        return delay

    def reset(self) -> None:
        self.attempt = 0
