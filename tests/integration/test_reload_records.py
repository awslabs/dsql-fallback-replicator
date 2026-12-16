# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The reload records' SQL on PostgreSQL and MySQL: run's published mapping and the refresh
requests, the progress row's delete-first form, the resync record, the trust states and the
dead-letter count without a resync's letters."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from dsql_fallback_replicator.mapping.fingerprint import fingerprints
from dsql_fallback_replicator.meta import dlq, resync_run, run_mapping, schema, snapshot_progress, trust, verify_log
from dsql_fallback_replicator.meta.snapshot_progress import DELETE, DONE, UPSERT
from dsql_fallback_replicator.target.db import TargetDb

from ..unit.test_fingerprint import mappings

pytestmark = pytest.mark.integration

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def ns(at: datetime) -> int:
    return (at - EPOCH) // timedelta(microseconds=1) * 1000


@pytest.fixture
def meta(db: TargetDb) -> TargetDb:
    schema.migrate(db)
    return db


def test_run_mapping_round_trip(meta: TargetDb) -> None:
    db = meta
    current = mappings()
    run_mapping.publish(db, current, owner="host-1:4242")
    db.commit()
    found = run_mapping.published(db)
    assert found is not None and found.owner == "host-1:4242"
    assert dict(found.fingerprints) == fingerprints(current)
    assert run_mapping.pending_request(db) is None
    first = run_mapping.request_refresh(db, by="ssm-user")
    assert run_mapping.pending_request(db) == first
    second = run_mapping.request_refresh(db, by="ops")
    run_mapping.acknowledge(db, first)
    db.commit()
    assert run_mapping.pending_request(db) == second
    run_mapping.acknowledge(db, second)
    db.commit()
    assert run_mapping.pending_request(db) is None
    db.rollback()


def test_the_progress_row_forms(meta: TargetDb) -> None:
    db = meta
    snapshot_progress.start(db, "app.orders", run_id="r1", by="ssm-user", fingerprint="0123abcd0123abcd")
    snapshot_progress.start(db, "app.legacy")
    db.commit()
    progress = snapshot_progress.load(db, "app.orders")
    assert progress is not None and (progress.phase, progress.run_id, progress.legacy) == (DELETE, "r1", False)
    snapshot_progress.advance(db, "app.orders", phase=DELETE, cursor=[["int", "7"]], deleted=2)
    snapshot_progress.advance(db, "app.orders", phase=UPSERT, cursor=["500"], meta=progress, upserted=500)
    snapshot_progress.advance(db, "app.legacy", phase=UPSERT, cursor=["9"], upserted=9)
    db.commit()
    assert [(p.table_key, p.phase) for p in snapshot_progress.unfinished(db)] == [
        ("app.legacy", UPSERT), ("app.orders", UPSERT)]
    snapshot_progress.advance(db, "app.orders", phase=DONE, cursor=None, upserted=1)
    db.commit()
    done = snapshot_progress.load(db, "app.orders")
    assert done is not None and done.completed_at is not None
    assert (done.rows_upserted, done.rows_deleted, done.run_id, done.by, done.fingerprint) == (
        501, 2, "r1", "ssm-user", "0123abcd0123abcd")
    raw = db.fetchone(f"SELECT cursor_json FROM {db.dialect.meta('snapshot_progress')} WHERE table_key = %s",
                      ("app.legacy",))
    assert raw is not None and json.loads(raw[0]) == ["9"]
    legacy = snapshot_progress.load(db, "app.legacy")
    assert legacy is not None and legacy.legacy
    assert snapshot_progress.resume_blockers(legacy, fingerprint="fp", reset_at=None, frozen_at=None,
                                             unfrozen_at=None, now=datetime.now(timezone.utc)) == [
        "it was written by an earlier version"]
    assert [p.table_key for p in snapshot_progress.unfinished(db)] == ["app.legacy"]
    db.rollback()


def test_the_resync_record_and_its_state(meta: TargetDb) -> None:
    db = meta
    run = resync_run.begin(db, run_id="r1", by="ssm-user", tables=["app.a", "app.b"],
                           estimates={"app.a": 10, "app.b": 20}, unit=None)
    assert resync_run.current(db) == run
    snapshot_progress.start(db, "app.a", run_id="r1", by="ssm-user", fingerprint="fp")
    snapshot_progress.advance(db, "app.a", phase=DONE, cursor=None, upserted=10)
    snapshot_progress.start(db, "app.b", run_id="r1", by="ssm-user", fingerprint="fp")
    snapshot_progress.advance(db, "app.b", phase=UPSERT, cursor=["5"], upserted=5)
    db.commit()
    state = resync_run.state(db, now=datetime.now(timezone.utc))
    assert state.running and state.done == ("app.a",)
    assert state.current is not None and state.current.table_key == "app.b"
    block = resync_run.status_block(state)
    assert block["current"] == {"table": "app.b", "phase": UPSERT, "rows": 5, "estimate": 20}
    resync_run.end(db, "r1", result="stopped: interrupted")
    ended = resync_run.state(db, now=datetime.now(timezone.utc))
    assert not ended.running and ended.run is not None and ended.run.result == "stopped: interrupted"
    assert [p.table_key for p in ended.unfinished] == ["app.b"]
    db.rollback()


def test_trust_states(meta: TargetDb) -> None:
    db = meta
    snapshot_progress.start(db, "app.a", run_id="r1", by="ops", fingerprint="fp")
    snapshot_progress.advance(db, "app.a", phase=DONE, cursor=None)
    snapshot_progress.start(db, "app.b", run_id="r1", by="ops", fingerprint="fp")
    db.commit()
    done = snapshot_progress.load(db, "app.a")
    assert done is not None and done.completed_at is not None
    verify_log.record_match(db, "app.a", ns(done.completed_at - timedelta(seconds=5)))
    verify_log.record_match(db, "app.c", ns(datetime.now(timezone.utc)))
    db.commit()
    states = trust.table_states(db, ["app.a", "app.b", "app.c", "app.d"], reset_at=None)
    assert {k: s.state for k, s in states.items()} == {
        "app.a": "not_verified_since_reload", "app.b": "reload_unfinished", "app.c": "verified", "app.d": "never"}
    verify_log.record_match(db, "app.a", ns(done.completed_at + timedelta(seconds=5)))
    db.commit()
    assert trust.table_states(db, ["app.a"], reset_at=None)["app.a"].state == "verified"
    assert trust.summary(trust.table_states(db, ["app.a", "app.b", "app.c"], reset_at=None))["not_loaded"] == 2
    db.rollback()


def test_pending_count_without_a_resyncs_dead_letters(meta: TargetDb) -> None:
    db = meta
    d = db.dialect
    for shard_id in ("shardId-000000000001", None, dlq.SNAPSHOT_SHARD):
        db.execute(f"INSERT INTO {d.meta('dlq')} (shard_id, raw_json, error_class, attempts, received_at) "
                   f"VALUES (%s, %s, %s, 1, {d.now})", (shard_id, "{}", "test"))
    db.commit()
    assert dlq.pending_count(db) == 3
    assert dlq.pending_count(db, include_snapshot=False) == 2
    db.rollback()
