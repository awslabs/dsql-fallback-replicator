# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Apply path against real databases (tasks 5.1-5.4): sessions, LWW, data SQL, lease check, checkpoint."""

from __future__ import annotations

import threading
import time
from datetime import timedelta
from decimal import Decimal

import mysql.connector
import psycopg
import pytest

from dsql_fallback_replicator.apply import lww
from dsql_fallback_replicator.apply.batch import RowChange
from dsql_fallback_replicator.meta import lease
from dsql_fallback_replicator.target.pool import PoolExhausted, check_session

from ..unit.cdc_records import change, chunked, fragment
from .apply_env import ME, T0, apply_env
from .conftest import DbTarget, open_db

pytestmark = pytest.mark.integration


def order(env, id_: int, ts: int, *, qty: int = 1, op: str = "u", tx: str | None = None) -> bytes:
    row = {"id": id_} if op == "d" else {"id": id_, "qty": qty, "note": f"n{qty}", "price": "1.50",
                                         "placed": 1_762_000_000_000_000}
    return change(f"{env.schema}.orders", op, row, ts, tx=tx or f"tx{ts}", record_id=f"r{id_}")


# --------------------------------------------------------------------------- 5.1 sessions and pool


def test_replication_sessions_are_configured(target: DbTarget) -> None:
    with apply_env(target) as env:
        with env.pool.connection() as db:
            assert check_session(db, env.pool.settings) == []
            if env.engine == "aurora-mysql":
                row = db.fetchone("SELECT @@session.foreign_key_checks, @@session.transaction_isolation, "
                                  "@@session.time_zone")
                assert tuple(row) == (0, "READ-COMMITTED", "+00:00")
            else:
                row = db.fetchone("SELECT current_setting('session_replication_role'), "
                                  "current_setting('idle_in_transaction_session_timeout'), "
                                  "current_setting('statement_timeout')")
                assert tuple(row) == ("replica", "1min", "5min")


def test_changed_session_settings_are_restored_before_the_batch(target: DbTarget) -> None:
    with apply_env(target, pool_size=1) as env:
        with env.pool.connection() as db:
            if env.engine == "aurora-mysql":
                db.execute("SET SESSION foreign_key_checks = 1")
            else:
                db.execute("SET session_replication_role = origin")
            db.commit()
            assert check_session(db, env.pool.settings)
        env.applier.apply(env.batch(order(env, 1, 10)))
        with env.pool.connection() as db:
            assert check_session(db, env.pool.settings) == []
        assert len(env.rows("orders")) == 1


def test_pool_drops_every_connection_after_failover_and_bounds_waiting(target: DbTarget) -> None:
    with apply_env(target, pool_size=1) as env:
        with env.pool.connection():
            pass
        opened = env.pool.connections_opened
        env.pool.discard_all()
        with env.pool.connection():
            pass
        assert env.pool.connections_opened == opened + 1
        env.pool._acquire_timeout = 0.3
        with env.pool.connection():
            with pytest.raises(PoolExhausted):
                with env.pool.connection():
                    pass


def test_broken_connection_is_not_reused(target: DbTarget) -> None:
    with apply_env(target, pool_size=1) as env:
        with pytest.raises((psycopg.OperationalError, mysql.connector.Error)):
            with env.pool.connection() as db:
                db.raw.close()
                db.fetchone("SELECT 1")
        with env.pool.connection() as db:
            assert db.fetchone("SELECT 1")[0] == 1


# --------------------------------------------------------------------------- 5.2 LWW


def wm_row(table_key: str, pk: str, ts: int, op: str = "upsert") -> RowChange:
    return RowChange(table_key, table_key, pk, ts, op, (int(pk),), (), (), "tx", None, 0)  # type: ignore[arg-type]


def test_lww_winner_rules(target: DbTarget) -> None:
    with apply_env(target) as env:
        key = f"{env.schema}.orders"
        with env.pool.connection() as db:
            assert lww.upsert_watermarks(db, [wm_row(key, "1", 100), wm_row(key, "2", 100)]) == {(key, "1"), (key, "2")}
            db.commit()
            rows = [wm_row(key, "1", 200), wm_row(key, "2", 50), wm_row(key, "3", 10)]
            assert lww.upsert_watermarks(db, rows) == {(key, "1"), (key, "3")}       # newer and new win, older loses
            db.commit()
            assert lww.upsert_watermarks(db, [wm_row(key, "1", 200)]) == set()        # redelivery with the same ts
            assert lww.upsert_watermarks(db, [wm_row(key, "1", 300, "delete")]) == {(key, "1")}
            db.commit()
        assert env.watermark("orders", "1") == (300, True)
        assert env.watermark("orders", "2") == (100, False)


@pytest.mark.parametrize("first_ts, second_ts", [(200, 100), (100, 200)])
def test_concurrent_workers_on_one_key_converge_to_the_newest(target: DbTarget, first_ts: int, second_ts: int) -> None:
    """Two shards carry the same key; the row lock orders them, whatever the commit order (16-6)."""
    with apply_env(target, pool_size=2) as env:
        key = f"{env.schema}.orders"
        holding = threading.Event()
        results: dict[str, set] = {}

        def first() -> None:
            with env.pool.connection() as db:
                results["first"] = lww.upsert_watermarks(db, [wm_row(key, "7", first_ts)])
                holding.set()
                time.sleep(0.5)          # the second worker is now blocked on the row lock
                db.commit()

        def second() -> None:
            holding.wait(5)
            with env.pool.connection() as db:
                results["second"] = lww.upsert_watermarks(db, [wm_row(key, "7", second_ts)])
                db.commit()

        threads = [threading.Thread(target=first), threading.Thread(target=second)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        assert env.watermark("orders", "7")[0] == max(first_ts, second_ts)
        assert bool(results["second"]) == (second_ts > first_ts)


def test_random_order_converges_to_the_newest_per_key(target: DbTarget) -> None:
    import random

    rng = random.Random(3)
    with apply_env(target) as env:
        key = f"{env.schema}.orders"
        events = [(str(rng.randrange(20)), rng.randrange(1, 10_000)) for _ in range(300)]
        rng.shuffle(events)
        with env.pool.connection() as db:
            for i in range(0, len(events), 37):
                chunk = {}
                for pk, ts in events[i:i + 37]:
                    chunk[pk] = max(ts, chunk.get(pk, 0))
                lww.upsert_watermarks(db, [wm_row(key, pk, ts) for pk, ts in sorted(chunk.items())])
                db.commit()
        expected: dict[str, int] = {}
        for pk, ts in events:
            expected[pk] = max(ts, expected.get(pk, 0))
        for pk, ts in expected.items():
            assert env.watermark("orders", pk) == (ts, False)


# --------------------------------------------------------------------------- 5.3 data statements


def test_upserts_and_deletes_follow_lww(target: DbTarget) -> None:
    with apply_env(target) as env:
        result = env.applier.apply(env.batch(order(env, 1, 10, qty=1), order(env, 2, 10, qty=2)))
        assert (result.winners, result.upserts) == (2, 2)
        env.applier.apply(env.batch(order(env, 1, 20, qty=5), order(env, 2, 5, qty=9), first_seq=10))
        rows = env.rows("orders")
        assert [(r[0], r[1], r[2], r[3]) for r in rows] == [(1, 5, "n5", Decimal("1.50")), (2, 2, "n2", Decimal("1.50"))]
        env.applier.apply(env.batch(order(env, 1, 30, op="d"), first_seq=20))
        assert [r[0] for r in env.rows("orders")] == [2]
        stale = env.applier.apply(env.batch(order(env, 1, 25, qty=7), first_seq=30))   # older than the tombstone
        assert stale.lww_skipped == 1 and [r[0] for r in env.rows("orders")] == [2]
        env.applier.apply(env.batch(order(env, 1, 40, qty=8), first_seq=40))           # newer: back again
        assert [(r[0], r[1]) for r in env.rows("orders")] == [(1, 8), (2, 2)]


def test_a_zero_key_in_an_auto_increment_column_stays_zero(mysql_target: DbTarget) -> None:
    """MySQL generates the next value for 0 in an AUTO_INCREMENT column unless NO_AUTO_VALUE_ON_ZERO:
    the row would land under another key and each later change would insert another row."""
    with apply_env(mysql_target) as env:
        env.db.execute(f"ALTER TABLE `{env.schema}`.orders MODIFY id BIGINT NOT NULL AUTO_INCREMENT")
        env.db.commit()
        env.applier.apply(env.batch(order(env, 0, 10, qty=1), order(env, 5, 10, qty=5)))
        env.applier.apply(env.batch(order(env, 0, 20, qty=2), first_seq=10))
        assert [(r[0], r[1]) for r in env.rows("orders")] == [(0, 2), (5, 5)]


def test_upsert_wins_against_a_delete_of_the_same_ts_in_either_order(target: DbTarget) -> None:
    """A row moved between DSQL keys that share the target key: delete and insert of one
    transaction arrive in separate batches, in either order; the row must exist (6-7)."""
    with apply_env(target) as env:
        env.applier.apply(env.batch(order(env, 1, 10, qty=1), order(env, 2, 10, qty=1)))
        # id 1: the delete arrives first, then the insert of the same transaction.
        env.applier.apply(env.batch(order(env, 1, 50, op="d", tx="m1"), first_seq=10))
        assert [r[0] for r in env.rows("orders")] == [2]
        moved = env.applier.apply(env.batch(order(env, 1, 50, qty=7, tx="m1"), first_seq=20))
        assert moved.winners == 1
        # id 2: the insert arrives first; the delete of the same transaction must not remove it.
        env.applier.apply(env.batch(order(env, 2, 60, qty=8, tx="m2"), first_seq=30))
        late = env.applier.apply(env.batch(order(env, 2, 60, op="d", tx="m2"), first_seq=40))
        assert late.lww_skipped == 1
        assert [(r[0], r[1]) for r in env.rows("orders")] == [(1, 7), (2, 8)]
        assert env.watermark("orders", "1") == (50, False) and env.watermark("orders", "2") == (60, False)
        # Redeliveries of either record change nothing.
        again = env.applier.apply(env.batch(order(env, 1, 50, op="d", tx="m1"), order(env, 2, 60, qty=9, tx="m2"),
                                            first_seq=50))
        assert again.winners == 0 and [(r[0], r[1]) for r in env.rows("orders")] == [(1, 7), (2, 8)]


def test_composite_keys_and_mysql_unique_path(target: DbTarget) -> None:
    with apply_env(target) as env:
        s = env.schema
        env.applier.apply(env.batch(
            change(f"{s}.pairs", "c", {"a": 1, "b": "x", "v": 1}, 10, record_id="p1"),
            change(f"{s}.pairs", "c", {"a": 1, "b": "y", "v": 2}, 10, record_id="p2"),
            change(f"{s}.users", "c", {"id": 1, "email": "a@x", "name": "A"}, 10, record_id="u1"),
            change(f"{s}.users", "c", {"id": 2, "email": "b@x", "name": "B"}, 10, record_id="u2"),
        ))
        env.applier.apply(env.batch(
            change(f"{s}.pairs", "d", {"a": 1, "b": "x"}, 20, record_id="p3"),
            change(f"{s}.users", "u", {"id": 1, "email": "a@x", "name": "A2"}, 20, record_id="u3"),
            change(f"{s}.users", "c", {"id": 3, "email": "c@x", "name": "C"}, 20, record_id="u4"),
            first_seq=10,
        ))
        assert env.rows("pairs", "a, b") == [(1, "y", 2)]
        assert [r[:3] for r in env.rows("users")] == [(1, "a@x", "A2"), (2, "b@x", "B"), (3, "c@x", "C")]
        users = env.mappings.tables[f"{s}.users"]
        assert users.upsert_strategy == ("separate" if env.engine == "aurora-mysql" else "upsert")


def test_column_missing_from_the_record_keeps_the_target_value(target: DbTarget) -> None:
    with apply_env(target) as env:
        env.applier.apply(env.batch(order(env, 1, 10, qty=3)))
        record = change(f"{env.schema}.orders", "u", {"id": 1, "qty": 4, "note": "z", "placed": None}, 20)
        env.applier.apply(env.batch(record, first_seq=5))   # price absent (dropped in DSQL)
        [(id_, qty, note, price, placed)] = env.rows("orders")
        assert (qty, note, price, placed) == (4, "z", Decimal("1.50"), None)


# --------------------------------------------------------------------------- 5.4 lease check and checkpoint


def test_checkpoint_moves_with_the_batch(target: DbTarget) -> None:
    with apply_env(target) as env:
        tip = T0 + timedelta(minutes=5)
        env.applier.apply(env.batch(order(env, 1, 10), order(env, 2, 11), caught_up_at=tip))
        seq, last_ts, arrival, caught_up, closed, owner = env.checkpoint_row()
        assert (seq, int(last_ts), bool(closed), owner) == ("2", 11, False, ME.owner_id)
        assert arrival.replace(tzinfo=None) == (T0 + timedelta(seconds=2)).replace(tzinfo=None)
        assert caught_up.replace(tzinfo=None) == tip.replace(tzinfo=None)
        env.applier.apply(env.batch(closes_shard=True))
        seq, _, _, caught_up, closed, _ = env.checkpoint_row()
        assert seq == "2" and bool(closed) and caught_up is not None
        later = T0 + timedelta(hours=1)
        env.applier.record_caught_up(env.shard, later)
        assert env.checkpoint_row()[3].replace(tzinfo=None) == later.replace(tzinfo=None)


def test_dead_letters_and_fragments_commit_with_the_checkpoint(target: DbTarget) -> None:
    with apply_env(target) as env:
        batch = env.batch(b"{broken", fragment("c1", 0, "{"), chunked(f"{env.schema}.orders", 9, "c1", 2, 7),
                          order(env, 1, 10))
        result = env.applier.apply(batch)
        assert (result.dlq, result.fragments) == (1, 2)
        d = env.db.dialect
        assert env.db.fetchone(f"SELECT raw_json, error_code, shard_id FROM {d.meta('dlq')}") == \
            ("{broken", "envelope_invalid", env.shard)
        assert sorted(r[0] for r in env.db.fetchall(f"SELECT idx FROM {d.meta('fragment_buffer')}")) == [-1, 0]
        env.db.rollback()
        env.applier.apply(env.batch(fragment("c1", 0, "{"), first_seq=10))     # redelivery is ignored
        assert env.db.fetchone(f"SELECT count(*) FROM {d.meta('fragment_buffer')}")[0] == 2
        env.db.rollback()


def test_lost_or_frozen_lease_stops_the_batch(target: DbTarget) -> None:
    with apply_env(target) as env:
        d = env.db.dialect
        env.db.execute(f"UPDATE {d.meta('lease')} SET owner_id = 'someone-else' WHERE id = 1")
        env.db.commit()
        with pytest.raises(lease.LeaseLostError):
            env.applier.apply(env.batch(order(env, 1, 10)))
        env.db.execute(f"UPDATE {d.meta('lease')} SET owner_id = %s, frozen_at = {d.now} WHERE id = 1", (ME.owner_id,))
        env.db.commit()
        with pytest.raises(lease.FrozenError):
            env.applier.apply(env.batch(order(env, 1, 10)))
        assert env.rows("orders") == [] and env.checkpoint_row()[0] is None


def test_a_postgresql_batch_waits_four_times(target: DbTarget, monkeypatch: pytest.MonkeyPatch) -> None:
    """D73: the replicator's code waits four times: session check, lease and watermarks; data,
    holds and the ledger read; the ledger write, canary and checkpoint; commit. One statement at
    a time it was about eleven. On the wire there are two more: psycopg syncs after BEGIN and
    when the pipeline closes, so a batch takes six round trips."""
    if target.engine == "aurora-mysql":
        pytest.skip("MySQL has no pipeline")
    from dsql_fallback_replicator.target import db as db_module

    trips = {"n": 0}
    sync, run, commit = db_module.TargetDb.sync, db_module.TargetDb._run, db_module.TargetDb.commit

    def counted_sync(self, *a, **k):
        trips["n"] += 1 if self._pipeline is not None and self._pending else 0
        return sync(self, *a, **k)

    def counted_run(self, *a, **k):
        trips["n"] += 1 if self._pipeline is None else 0
        return run(self, *a, **k)

    def counted_commit(self, *a, **k):
        trips["n"] += 1
        return commit(self, *a, **k)

    with apply_env(target, pool_size=1) as env:
        env.applier.apply(env.batch(order(env, 100, 1)))     # the pool's connection and its session settings
        batch = env.batch(*(order(env, i, 10 + i, tx=f"t{i // 2}") for i in range(1, 41)),
                          order(env, 3, 99, op="d", tx="t-del"), first_seq=10)
        monkeypatch.setattr(db_module.TargetDb, "sync", counted_sync)
        monkeypatch.setattr(db_module.TargetDb, "_run", counted_run)
        monkeypatch.setattr(db_module.TargetDb, "commit", counted_commit)
        env.applier.apply(batch)
        monkeypatch.undo()
        assert trips["n"] <= 4, trips
        assert len(env.rows("orders")) == 40 and env.checkpoint_row()[0] is not None


def test_a_lost_lease_takes_no_watermark_lock(target: DbTarget) -> None:
    """D73: on PostgreSQL the watermark upsert travels with the lease check. When the lease is
    another owner's it must insert nothing, so it does not wait on (or deadlock with) that
    owner's open batches."""
    if target.engine == "aurora-mysql":
        pytest.skip("on MySQL the lease is checked before the watermarks are sent")
    with apply_env(target) as env:
        d = env.db.dialect
        env.db.execute(f"UPDATE {d.meta('lease')} SET owner_id = 'someone-else' WHERE id = 1")
        env.db.commit()
        other = open_db(target)        # the new owner's batch, not committed yet
        other.execute(f"INSERT INTO {d.meta('watermark')} (table_key, pk, ts_ns, deleted) VALUES (%s, %s, 5, false)",
                      (f"{env.schema}.orders", "1"))
        outcome: dict[str, BaseException] = {}

        def apply() -> None:
            try:
                env.applier.apply(env.batch(order(env, 1, 10)))
            except BaseException as exc:  # noqa: BLE001 - checked below
                outcome["error"] = exc

        worker = threading.Thread(target=apply)
        started = time.monotonic()
        worker.start()
        worker.join(10)
        waited = time.monotonic() - started
        other.rollback()
        other.close()
        worker.join(10)
        assert isinstance(outcome.get("error"), lease.LeaseLostError), outcome
        assert waited < 5, f"the batch waited {waited:.1f}s on the other owner's watermark lock"


def _set_lock_timeout(db, seconds: int) -> None:
    if db.dialect.is_mysql:
        db.execute(f"SET SESSION innodb_lock_wait_timeout = {seconds}")
    else:
        db.execute(f"SET lock_timeout = '{seconds}s'")


def test_takeover_waits_for_an_open_batch_and_batches_share_the_lock(target: DbTarget) -> None:
    with apply_env(target, pool_size=2) as env:
        with env.pool.connection() as one, env.pool.connection() as two:
            lease.check_for_batch(one, ME.owner_id)
            lease.check_for_batch(two, ME.owner_id)      # shared: the second batch does not wait
            thief = open_db(target)
            try:
                _set_lock_timeout(thief, 1)
                d = thief.dialect
                with pytest.raises((psycopg.errors.LockNotAvailable, mysql.connector.Error)):
                    thief.execute(f"UPDATE {d.meta('lease')} SET owner_id = 'thief' WHERE id = 1")
                thief.rollback()
            finally:
                thief.close()


def test_batch_started_during_an_uncommitted_takeover_sees_the_new_owner(target: DbTarget) -> None:
    with apply_env(target) as env:
        thief = open_db(target)
        try:
            d = thief.dialect
            thief.execute(f"UPDATE {d.meta('lease')} SET owner_id = 'thief', heartbeat_seq = heartbeat_seq + 1 "
                          "WHERE id = 1")
            outcome: dict[str, object] = {}

            def batch() -> None:
                try:
                    env.applier.apply(env.batch(order(env, 1, 10)))
                    outcome["result"] = "committed"
                except lease.LeaseLostError as exc:
                    outcome["result"] = exc

            worker = threading.Thread(target=batch)
            worker.start()
            time.sleep(0.5)
            assert worker.is_alive()          # blocked behind the takeover's lock
            thief.commit()
            worker.join(10)
        finally:
            thief.close()
        assert isinstance(outcome["result"], lease.LeaseLostError)
        assert env.rows("orders") == []


def test_read_only_server_is_refused(mysql_target: DbTarget) -> None:
    """After a failover the old writer turns read-only; a connection to it must not be used (8-13).

    PostgreSQL needs a real replica for pg_is_in_recovery(); that is checked on Aurora (task 15)."""
    from dsql_fallback_replicator.errors import ReplicatorError

    admin = open_db(mysql_target)
    try:
        admin.execute("SET GLOBAL read_only = ON")
        with pytest.raises(ReplicatorError) as caught:
            open_db(mysql_target)
        assert "read-only instance" in caught.value.what
    finally:
        admin.execute("SET GLOBAL read_only = OFF")
        admin.close()
