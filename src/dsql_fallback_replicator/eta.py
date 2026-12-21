# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""How long a long comparison or copy has left (other6 of the 2026-12-09 CLI benchmark, batch D's
D22): the first verification round (``verify.round_eta_seconds``), a resync
(``resync.eta_seconds``) and ``dfr verify``'s live line.

The rate is the rows done over the active seconds only: the chunk comparisons of a pass, the
copies of a resync's tables, never a pause for lag, a reload or a re-check. An estimate from the
first seconds is wrong by hours, so there is none (``None``, and the JSON key is absent) before
``ACTIVE_SECONDS`` of work and ``ROWS`` rows. A person reads it rounded up to 5 minutes
(``rounded``): ``about 2h 10m left (around 17:40 UTC)``.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from typing import Optional

ACTIVE_SECONDS = 60.0
ROWS = 10_000
ROUND_TO = 300                          # seconds: what a person reads is rounded up to 5 minutes


def seconds_left(done: int, active: float, left: int) -> Optional[int]:
    """``left`` rows at the rate ``done`` rows took in ``active`` seconds; None before
    ``ACTIVE_SECONDS`` and ``ROWS``, or with nothing left."""
    if active < ACTIVE_SECONDS or done < ROWS or left <= 0:
        return None
    return int(math.ceil(left * active / done))


def rounded(seconds: float, to: int = ROUND_TO) -> int:
    """``seconds`` rounded up to ``to`` seconds (``ROUND_TO``, 5 minutes), ``to`` at least."""
    return max(to, int(math.ceil(seconds / to)) * to)


def around(now: datetime, seconds: float) -> datetime:
    """The moment ``seconds`` after ``now``, rounded up to ``ROUND_TO`` on the clock (17:40 UTC)."""
    end = now.astimezone(timezone.utc) + timedelta(seconds=seconds)
    stamp = math.ceil(end.timestamp() / ROUND_TO) * ROUND_TO
    return datetime.fromtimestamp(stamp, timezone.utc)


__all__ = ["ACTIVE_SECONDS", "ROUND_TO", "ROWS", "around", "rounded", "seconds_left"]
