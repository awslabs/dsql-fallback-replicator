# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read a stretch of one shard outside ``run``: ``admin checkpoint replay`` and ``run --dry-run``.

Reads until the shard is closed and fully read, until it is caught up (an empty read at the
tip), or until the caller stops. Never moves a checkpoint. Throttling and expired iterators
are handled like the reader does (3-6, 3-8), more simply: these commands are short and
operator-driven.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from typing import Optional

from .kinesis import (GetRecordsResult, IteratorExpired, IteratorPosition, KinesisClient, KinesisRecord,
                      KinesisThrottled, KinesisUnavailable)

GET_RECORDS_LIMIT = 1000
_RETRIES = 8


def read(client: KinesisClient, shard_id: str, position: IteratorPosition, *,
         should_stop: Callable[[], bool] = lambda: False, pause: float = 0.2,
         sleep: Callable[[float], None] = time.sleep, limit: int = GET_RECORDS_LIMIT,
         on_poll: Optional[Callable[[GetRecordsResult], None]] = None) -> Iterator[KinesisRecord]:
    """Records of ``shard_id`` from ``position`` on. ``pause`` between calls keeps the shard's
    five reads per second for ``run``, which may be reading the same shard."""
    iterator: Optional[str] = _iterator(client, shard_id, position, sleep)
    last: Optional[str] = None
    failures = 0
    while iterator is not None and not should_stop():
        try:
            result = client.get_records(iterator, limit)
        except IteratorExpired:
            iterator = _iterator(client, shard_id, IteratorPosition.after(last) if last else position, sleep)
            continue
        except (KinesisThrottled, KinesisUnavailable):
            failures += 1
            if failures > _RETRIES:
                raise
            sleep(min(30.0, pause * 2 ** failures))
            continue
        failures = 0
        if on_poll is not None:
            on_poll(result)
        for record in result.records:
            last = record.sequence_number
            yield record
        if result.next_iterator is None:
            return                                          # closed and fully read
        if not result.records and (result.millis_behind_latest or 0) == 0:
            return                                          # caught up
        iterator = result.next_iterator
        sleep(pause)


def _iterator(client: KinesisClient, shard_id: str, position: IteratorPosition,
              sleep: Callable[[float], None]) -> str:
    for attempt in range(_RETRIES):
        try:
            return client.get_shard_iterator(shard_id, position)
        except (KinesisThrottled, KinesisUnavailable):
            sleep(min(30.0, 0.5 * 2 ** attempt))
    return client.get_shard_iterator(shard_id, position)
