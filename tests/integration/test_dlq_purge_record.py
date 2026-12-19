# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The dead-letter purge record on PostgreSQL and MySQL (the CLI benchmark of 2026-12-09, rank 5;
batch B's D16-D17): ``admin dlq purge`` deletes its pending letters and records them in one
transaction (a record that cannot be written deletes nothing), two purges at once add up (the
record's row is locked), and trust, read by a read-only session as status reads it, says the
table is not verified since the purge until a match as of a later time."""

from __future__ import annotations

import io
import json
import threading
import time
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from dsql_fallback_replicator import readonly
from dsql_fallback_replicator.cli import admin_dlq
from dsql_fallback_replicator.meta import dlq_purge, schema, trust, verify_log
from dsql_fallback_replicator.target.db import TargetDb, as_utc

from .conftest import DbTarget, make_services, open_db

pytestmark = pytest.mark.integration

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
NAMES = admin_dlq.Names({"shop.purged_rows": "app.purged_rows"}, {"shop.purged_rows": ("id",)})


def ns(at: datetime) -> int:
    return (at - EPOCH) // timedelta(microseconds=1) * 1000


def _forget(db: TargetDb) -> None:
    db.execute(f"DELETE FROM {db.dialect.meta('status_cache')} WHERE cache_key = %s", (dlq_purge.KEY,))
    db.execute(f"DELETE FROM {db.dialect.meta('verify_log')} WHERE table_key = %s", ("app.purged_rows",))
    db.commit()


@pytest.fixture
def meta(target: DbTarget, monkeypatch: pytest.MonkeyPatch) -> Iterator[TargetDb]:
    """``_dfr_meta`` migrated, without a purge record (before and after: one left behind would
    leave every table of a later test not verified); no activity line from the command's code."""
    monkeypatch.setenv("DFR_ACTIVITY", "off")
    monkeypatch.setenv("DFR_BY", "alice")
    db = open_db(target)
    schema.migrate(db)
    _forget(db)
    try:
        yield db
    finally:
        db.rollback()
        _forget(db)
        db.close()


def target_now(db: TargetDb) -> datetime:
    """The target's clock (the record's), not this host's."""
    row = db.fetchone(f"SELECT {db.dialect.now}")
    db.rollback()
    moment = as_utc(row[0]) if row else None
    assert moment is not None
    return moment


def letters(db: TargetDb, *rows: tuple[str, str, int]) -> list[int]:
    """Dead letters (target table, status, ts_ns), committed; their ids (a dead letter another
    test left is not one of them)."""
    d = db.dialect
    ids: list[int] = []
    for table_key, status, ts_ns in rows:
        db.execute(f"INSERT INTO {d.meta('dlq')} (shard_id, table_key, pk, ts_ns, raw_json, error_class, attempts, "
                   f"received_at, status) VALUES (%s, %s, %s, %s, %s, %s, 1, {d.now}, %s)",
                   ("shardId-000000000001", table_key, "7", ts_ns, json.dumps({"n": ts_ns}), "test", status))
        row = db.fetchone(f"SELECT max(id) FROM {d.meta('dlq')}")
        assert row is not None
        ids.append(int(row[0]))
    db.commit()
    return ids


def purge(target: DbTarget, *, ids: list[int]) -> str:
    out = io.StringIO()
    admin_dlq.run_purge(target.config(), make_services(target), ids=ids, purge_all=False, replayed=False, yes=True,
                        out=out)
    return out.getvalue()


def test_a_purge_records_its_pending_letters_in_its_own_transaction(meta: TargetDb, target: DbTarget,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(admin_dlq, "table_names", lambda cfg, db: NAMES)
    ids = letters(meta, ("shop.purged_rows", "pending", 30), ("shop.purged_rows", "pending", 10), ("shop.purged_rows", "replayed", 5),
                  ("other.t", "pending", 7))
    before = target_now(meta)
    text = purge(target, ids=ids)
    assert text.startswith("done: 4 dead letters deleted (3 pending")
    found = dlq_purge.read(meta)
    meta.rollback()
    assert sorted(found) == [dlq_purge.EVERY, "app.purged_rows"]
    orders = found["app.purged_rows"]
    assert (orders.by, orders.count, orders.first_ts_ns, orders.last_ts_ns) == ("alice", 2, 10, 30)
    assert before <= orders.at <= target_now(meta)                  # the target's clock
    assert (found[dlq_purge.EVERY].count, found[dlq_purge.EVERY].first_ts_ns) == (1, 7)
    # A second purge adds to it.
    more = letters(meta, ("shop.purged_rows", "pending", 40))
    purge(target, ids=more)
    again = dlq_purge.read(meta)["app.purged_rows"]
    meta.rollback()
    assert (again.count, again.first_ts_ns, again.last_ts_ns) == (3, 10, 40) and again.at >= orders.at


def test_a_record_that_cannot_be_written_deletes_nothing(meta: TargetDb, target: DbTarget,
                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    ids = letters(meta, ("shop.purged_rows", "pending", 30))

    def refused(db: TargetDb, key: str, value: str) -> None:
        raise RuntimeError("the record could not be written")

    monkeypatch.setattr(dlq_purge, "put_status", refused)
    with pytest.raises(RuntimeError):
        purge(target, ids=ids)
    row = meta.fetchone(f"SELECT count(*) FROM {meta.dialect.meta('dlq')} WHERE id = %s", (ids[0],))
    meta.rollback()
    assert row is not None and int(row[0]) == 1
    assert dlq_purge.read(meta) == {}
    meta.rollback()


def test_two_purges_at_once_add_up(meta: TargetDb, target: DbTarget) -> None:
    """The record's row is locked by the first: the second waits for its commit, then adds to it.
    The second's transaction began before the first's purge (as its dead-letter select does): its
    time is still the later one, read after the lock (PostgreSQL's ``now()`` would be its
    transaction's start, before the first's ``at``, and move the table's purge back)."""
    first, second = open_db(target), open_db(target)
    try:
        second.fetchone("SELECT 1")                 # the second's transaction begins first
        time.sleep(0.2)
        mine = dlq_purge.record(first, [("shop.purged_rows", 1)], NAMES.dsql, by="alice")["app.purged_rows"]
        done = threading.Event()
        errors: list[BaseException] = []

        def other() -> None:
            try:
                dlq_purge.record(second, [("shop.purged_rows", 2), ("shop.purged_rows", 3)], NAMES.dsql, by="bob")
                second.commit()
            except BaseException as exc:  # noqa: BLE001 - re-raised below, in the test's thread
                errors.append(exc)
            done.set()

        thread = threading.Thread(target=other)
        thread.start()
        time.sleep(1.0)
        assert not done.is_set()                  # waiting on the first's lock
        first.commit()
        thread.join(30)
        assert done.is_set() and errors == []
    finally:
        first.close()
        second.close()
    found = dlq_purge.read(meta)["app.purged_rows"]
    meta.rollback()
    assert (found.count, found.by, found.first_ts_ns, found.last_ts_ns) == (3, "bob", 1, 3)
    assert found.at > mine.at


def test_trust_read_by_a_read_only_session_names_the_purge(meta: TargetDb, target: DbTarget,
                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(admin_dlq, "table_names", lambda cfg, db: NAMES)
    verify_log.record_match(meta, "app.purged_rows", ns(target_now(meta) - timedelta(minutes=10)))
    meta.commit()
    purge(target, ids=letters(meta, ("shop.purged_rows", "pending", 30)))
    services = make_services(target)                 # its scratch directory first: the mode refuses one
    readonly.enter("status")
    try:
        session: Any = services.open_target(target.config())
        try:
            states = trust.table_states(session, ["app.purged_rows"], reset_at=None)
            summary = trust.summary(states)
            session.rollback()
        finally:
            session.close()
        assert readonly.refusals == []                  # the read wrote nothing
    finally:
        readonly.leave()
        readonly.refusals.clear()
    orders = states["app.purged_rows"]
    purged = orders.purged
    assert orders.state == "not_verified_since_reset" and purged is not None
    assert summary["purge"]["tables"] == ["app.purged_rows"] and summary["purge"]["by"] == "alice"
    # A match as of a DSQL time after the purge clears it.
    verify_log.record_match(meta, "app.purged_rows", ns(purged.at) + 1000)
    meta.commit()
    assert trust.table_states(meta, ["app.purged_rows"], reset_at=None)["app.purged_rows"].state == "verified"
    meta.rollback()
