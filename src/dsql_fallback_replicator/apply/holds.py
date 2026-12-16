# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Retry records held by a non-PK UNIQUE conflict (requirements 20-7~9; design §3.9).

Every few seconds the due holds are rebuilt into one batch from their stored raw records and
applied through the normal path. Holds that block each other (a swap split across two
batches) are in the same batch, so delete-then-insert resolves them together (20-8).

The hold timeout (20-9) is measured in stream time, like fragment and transaction timeouts
(design D22): the record that frees the value may sit on a shard that is hours behind during a
catch-up. A hold times out once every open shard has been read past ``held_since`` plus the
timeout; by then the freeing record, had it been written in time, would have been applied.

A table a resync is reloading (its ``snapshot_progress`` row is not done) is the exception
(D45): the value its holds wait for may be freed only by the resync's delete phase or by a row
it has not copied yet, so their retry has no stream position and none of them times out. The
resync retries them itself at the table's end, and starts their timeout again then.
"""

from __future__ import annotations

import base64
from collections.abc import Callable, Sequence
from dataclasses import fields, replace
from datetime import datetime
from typing import Optional

from ..mapping.model import MappingSet
from ..meta import checkpoint, hold, snapshot_progress
from ..meta.hold import HeldRecord
from ..target.db import TargetDb
from ..target.pool import TargetPool
from .applier import Applier, ApplyResult
from .batch import BufferedRecord, build_batch, detach
from .encoding import EncodePolicy

HOLD_SHARD = "hold"


def _payload(raw: str) -> bytes:
    if raw.startswith("base64:"):
        return base64.b64decode(raw[len("base64:"):])
    return raw.encode("utf-8")


def reloading_tables(db: TargetDb, mappings: MappingSet) -> frozenset[str]:
    """The target tables whose reload is unfinished: a ``snapshot_progress`` row in its delete or
    upsert phase (the rows name DSQL tables; holds name target tables)."""
    keys = {p.table_key for p in snapshot_progress.unfinished(db)}
    return frozenset(m.target_key for k, m in mappings.tables.items() if k in keys)


def merged(results: Sequence[ApplyResult]) -> Optional[ApplyResult]:
    """One result of several retries, every count added up."""
    if not results:
        return None
    if len(results) == 1:
        return results[0]
    values = {}
    for f in fields(ApplyResult):
        items = [getattr(r, f.name) for r in results]
        values[f.name] = any(items) if isinstance(items[0], bool) else sum(items)
    return ApplyResult(**values)


class HoldRetrier:
    def __init__(self, pool: TargetPool, applier: Applier, mappings: Callable[[], MappingSet],
                 policy: EncodePolicy, *, limit: int = 500) -> None:
        self.pool = pool
        self.applier = applier
        self._mappings = mappings
        self._policy = policy
        self._limit = limit

    def run_due(self) -> ApplyResult | None:
        mappings = self._mappings()
        with self.pool.connection() as db:
            due = hold.due(db, self._limit)
            position = checkpoint.stream_position(checkpoint.load_progress(db).values()) if due else None
            reloading = reloading_tables(db, mappings) if due else frozenset()
        if not due:
            return None
        # A table being reloaded is retried without a stream position: none of its holds times out
        # while the resync may still free the value (D45). Every other table as before.
        groups: list[tuple[list[HeldRecord], Optional[datetime]]] = [
            ([h for h in due if h.table_key not in reloading], position),
            ([h for h in due if h.table_key in reloading], None)]
        results = []
        for holds, at in groups:
            if not holds:
                continue
            result = self._retry(holds, mappings, at)
            if result is not None:
                results.append(result)
        return merged(results)

    def _retry(self, due: list[HeldRecord], mappings: MappingSet, position: Optional[datetime]) -> ApplyResult | None:
        # Superseded holds lost to an applied record already (20-10): removed, not rebuilt (a record
        # that would not build any more must not end in the DLQ for that).
        live = [h for h in due if not h.superseded]
        entries = [BufferedRecord(f"hold:{h.id}", h.held_since, _payload(h.raw_json)) for h in live]
        batch = build_batch(HOLD_SHARD, entries, mappings, self._policy)
        # Holds are already past the checkpoint and were counted in tx_ledger when they arrived.
        batch = replace(detach(batch), ledger={})
        try:
            return self.applier.retry_holds(batch, live, stream_position=position,
                                            superseded=[h for h in due if h.superseded])
        except hold.HoldsBusy:
            return None         # a worker is changing one of them: the next round tries again
