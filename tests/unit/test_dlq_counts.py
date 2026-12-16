# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A resync's dead letters are counted by status and rollback, and not toward run's threshold."""

from __future__ import annotations

from typing import Any, Optional

from dsql_fallback_replicator.meta import dlq
from dsql_fallback_replicator.snapshot import snapshot

from .test_snapshot_progress import SqliteDb


def letter(db: Any, shard_id: Optional[str], status: str = "pending") -> None:
    db.execute("INSERT INTO _dfr_meta.dlq (shard_id, raw_json, status) VALUES (%s, %s, %s)", (shard_id, "{}", status))


def test_the_snapshot_shard_is_the_resyncs() -> None:
    assert dlq.SNAPSHOT_SHARD == snapshot.SHARD


def test_run_leaves_a_resyncs_dead_letters_out() -> None:
    db = SqliteDb()
    assert dlq.pending_count(db) == 0
    assert dlq.pending_count(db, include_snapshot=False) == 0
    for shard_id in ("shardId-000000000001", None, "hold", dlq.SNAPSHOT_SHARD, dlq.SNAPSHOT_SHARD):
        letter(db, shard_id)
    letter(db, dlq.SNAPSHOT_SHARD, status="replayed")
    letter(db, "shardId-000000000001", status="replayed")
    assert dlq.pending_count(db) == 5
    assert dlq.pending_count(db, include_snapshot=True) == 5
    assert dlq.pending_count(db, include_snapshot=False) == 3
