# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Background jobs and admin commands lock _dfr_meta rows in the order workers do (design D78).

Workers lock tx_ledger rows through the primary key in tx_id order and hold rows through the
unique key in (table_key, pk) order. Each test lets a "worker" connection lock one row, starts the
job, then lets the worker lock a second row that sorts after the first but that the job reached
first in its old order (first_arrival_at index order, hold id order). The job must wait for the
worker without holding anything the worker needs, so neither side dies of a deadlock."""

from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

import pytest

from dsql_fallback_replicator.apply.applier import Applier
from dsql_fallback_replicator.apply.batch import LedgerDelta
from dsql_fallback_replicator.meta import hold, ledger
from dsql_fallback_replicator.supervisor import gc
from dsql_fallback_replicator.target.db import TargetDb, to_db_time
from dsql_fallback_replicator.target.pool import apply_session, settings_for

from .apply_env import ApplyEnv, apply_env
from .conftest import DbTarget, open_db
from .test_failures import _hold_aged_two_hours, seed_users, user, users

pytestmark = pytest.mark.integration

NOW = datetime.now(timezone.utc)


def _open(env: ApplyEnv) -> TargetDb:
    """A connection with the replication session settings (READ COMMITTED), as workers and jobs use."""
    db = open_db(env.target)
    apply_session(db, settings_for(env.engine, "fail"))
    return db


def _ledger_row(db: TargetDb, tx: str, status: str, arrived: datetime) -> None:
    d = db.dialect
    empty = "'[]'" if d.is_mysql else "'{}'::text[]"
    db.execute(f"INSERT INTO {d.meta('tx_ledger')} (tx_id, total_records, received_count, record_ids, table_keys, "
               f"first_seen_at, last_seen_at, first_arrival_at, status) VALUES (%s, 2, 1, {empty}, {empty}, {d.now}, "
               f"{d.now}, %s, %s)", (tx, to_db_time(arrived, d), status))


def _lock_ledger(db: TargetDb, tx: str) -> None:
    """What a worker's send_open does to an existing row (MySQL: ON DUPLICATE KEY locks it too)."""
    db.fetchall(f"SELECT tx_id FROM {db.dialect.meta('tx_ledger')} WHERE tx_id = %s FOR UPDATE", (tx,))


def _race(env: ApplyEnv, first: Callable[[TargetDb], Any], second: Callable[[TargetDb], Any],
          job: Callable[[TargetDb], Any]) -> None:
    worker = _open(env)
    errors: list[BaseException] = []

    def run_job() -> None:
        conn = _open(env)
        try:
            job(conn)
            conn.commit()
        except BaseException as exc:  # noqa: BLE001 - reported by the test
            errors.append(exc)
            conn.rollback()
        finally:
            conn.close()

    try:
        first(worker)
        thread = threading.Thread(target=run_job)
        thread.start()
        time.sleep(0.8)               # the job reaches its first lock and waits for the worker
        second(worker)                # in the old order the job held this row: a deadlock here
        worker.commit()
        thread.join(30)
        assert not thread.is_alive() and not errors, errors
    finally:
        worker.rollback()
        worker.close()


def _statuses(env: ApplyEnv, *txs: str) -> list[str]:
    rows = env.db.fetchall(f"SELECT tx_id, status FROM {env.db.dialect.meta('tx_ledger')} "
                           f"WHERE tx_id IN ({', '.join(['%s'] * len(txs))}) ORDER BY tx_id", list(txs))
    env.db.rollback()
    return [r[1] for r in rows]


def test_ack_all_waits_for_a_worker_instead_of_deadlocking(target: DbTarget) -> None:
    with apply_env(target) as env:
        _ledger_row(env.db, "lo-T9", "incomplete", NOW - timedelta(hours=2))   # arrived first, inserted first
        _ledger_row(env.db, "lo-T1", "incomplete", NOW - timedelta(hours=1))
        env.db.commit()
        _race(env, lambda w: _lock_ledger(w, "lo-T1"), lambda w: _lock_ledger(w, "lo-T9"),
              lambda c: ledger.ack(c, None))
        assert _statuses(env, "lo-T1", "lo-T9") == ["acked", "acked"]


def _complete_rows(db: TargetDb, n: int) -> None:
    """Enough complete rows that MySQL reads the open ones through tx_ledger_status_idx, as in
    production (complete rows stay for the Kinesis retention)."""
    d = db.dialect
    empty = "'[]'" if d.is_mysql else "'{}'::text[]"
    for start in range(0, n, 1000):
        ids = range(start, min(n, start + 1000))
        db.execute(f"INSERT INTO {d.meta('tx_ledger')} (tx_id, total_records, received_count, record_ids, table_keys, "
                   "first_seen_at, last_seen_at, first_arrival_at, status) VALUES "
                   + ", ".join([f"(%s, 1, 1, {empty}, {empty}, {d.now}, {d.now}, {d.now}, 'complete')"] * len(ids)),
                   [f"done-{i:05d}" for i in ids])
    if d.is_mysql:
        db.execute(f"ANALYZE TABLE {d.meta('tx_ledger')}")
    else:
        db.execute(f"ANALYZE {d.meta('tx_ledger')}")


def test_open_transaction_timeout_waits_for_a_worker_instead_of_deadlocking(target: DbTarget) -> None:
    with apply_env(target) as env:
        _complete_rows(env.db, 3000)
        _ledger_row(env.db, "lo-T9", "open", NOW - timedelta(hours=2))
        _ledger_row(env.db, "lo-T1", "open", NOW - timedelta(hours=1))
        env.db.commit()
        timed_out: list[Any] = []
        _race(env, lambda w: _lock_ledger(w, "lo-T1"), lambda w: _lock_ledger(w, "lo-T9"),
              lambda c: timed_out.extend(ledger.timeout_open(c, NOW)))
        assert sorted(r.tx_id for r in timed_out) == ["lo-T1", "lo-T9"]
        assert _statuses(env, "lo-T1", "lo-T9") == ["incomplete", "incomplete"]


def _two_holds(env: ApplyEnv) -> tuple[str, dict[str, hold.HeldRecord]]:
    table = f"{env.schema}.users"
    hold.insert(env.db, [(table, "k2", 10, "{}", "users_email_key")])     # k2 gets the smaller id
    hold.insert(env.db, [(table, "k1", 10, "{}", "users_email_key")])
    env.db.commit()
    env.make_holds_due()
    held = {h.pk: h for h in hold.due(env.db)}
    env.db.rollback()
    assert held["k2"].id < held["k1"].id
    return table, held


def _holds(env: ApplyEnv) -> list[tuple[str, int, int, float]]:
    d = env.db.dialect
    rows = env.db.fetchall(f"SELECT pk, ts_ns, attempts, {d.seconds_since('next_attempt_at')} FROM {d.meta('hold')} "
                           "ORDER BY pk")
    env.db.rollback()
    return [(r[0], int(r[1]), int(r[2]), -float(r[3])) for r in rows]      # seconds until the next attempt


def test_hold_retry_never_waits_for_a_worker(target: DbTarget) -> None:
    """A worker holds newer records of both keys; the retry, settling both (they failed again),
    must not wait on the worker's first key while it holds the other: it backs off at once."""
    with apply_env(target) as env:
        table, held = _two_holds(env)
        worker = _open(env)
        job = _open(env)
        try:
            hold.insert(worker, [(table, "k1", 20, "{}", "users_email_key")])      # the worker holds k1
            started = time.monotonic()
            with pytest.raises(hold.HoldsBusy):
                hold.settle(job, [held["k1"], held["k2"]], [])
            assert time.monotonic() - started < 2           # it did not wait for the worker
            job.rollback()
            hold.insert(worker, [(table, "k2", 20, "{}", "users_email_key")])      # nothing in the way
            worker.commit()
        finally:
            worker.rollback()
            worker.close()
            job.close()
        assert [r[:3] for r in _holds(env)] == [("k1", 20, 0), ("k2", 20, 0)]


def test_settle_keeps_a_newer_record_that_replaced_the_hold(target: DbTarget) -> None:
    """The retry read k1 (ts 10) and k2 (ts 10); meanwhile a worker replaced k1 with a newer
    record (ts 20, same row id). Settling must neither delete nor postpone that newer record."""
    with apply_env(target) as env:
        table, held = _two_holds(env)
        hold.insert(env.db, [(table, "k1", 20, '{"newer": true}', "users_email_key")])
        env.db.commit()
        job = _open(env)
        try:
            hold.settle(job, [held["k2"]], [held["k1"]])      # k1 was applied (or dead-lettered), k2 failed again
            job.commit()
        finally:
            job.close()
        (k1, k2) = _holds(env)
        assert k1[:3] == ("k1", 20, 0)                       # the newer record is still held
        assert k2[:3] == ("k2", 10, 1) and 2 < k2[3] < 9     # postponed: the first retry waits 5 s, both engines


def test_the_retrier_backs_off_while_a_worker_holds_a_hold(target: DbTarget) -> None:
    with apply_env(target) as env:
        table, _ = _two_holds(env)
        worker = _open(env)
        try:
            hold.insert(worker, [(table, "k1", 20, "{}", "users_email_key")])
            assert env.holds().run_due() is None             # nothing settled, nothing waited for
        finally:
            worker.rollback()
            worker.close()
        assert [r[:3] for r in _holds(env)] == [("k1", 10, 0), ("k2", 10, 0)]


@pytest.mark.parametrize("open_missing", [True, False], ids=["worker", "side-writer"])
def test_a_transaction_gc_is_deleting_is_waited_for(target: DbTarget, open_missing: bool) -> None:
    """gc locked a complete row and is about to delete it while a late duplicate of that
    transaction arrives. The worker's INSERT waits for gc and opens the transaction again after
    gc's commit; a side writer (replay) does not open it. Before, the PostgreSQL INSERT did not
    wait for a row gc had only locked and the locking read after it missed the row."""
    with apply_env(target) as env:
        _ledger_row(env.db, "lo-T1", "complete", NOW - timedelta(days=2))
        env.db.commit()
        gc_conn = _open(env)
        errors: list[BaseException] = []

        def late_record() -> None:
            conn = _open(env)
            try:
                ledger.record(conn, {"lo-T1": LedgerDelta(2, NOW, {"r9"}, {"app.orders"})}, open_missing=open_missing)
                conn.commit()
            except BaseException as exc:  # noqa: BLE001 - reported by the test
                errors.append(exc)
                conn.rollback()
            finally:
                conn.close()

        try:
            assert [r.tx_id for r in ledger._lock(gc_conn, ["lo-T1"])] == ["lo-T1"]     # gc's lock
            thread = threading.Thread(target=late_record)
            thread.start()
            time.sleep(0.8)
            gc_conn.execute(f"DELETE FROM {env.db.dialect.meta('tx_ledger')} WHERE tx_id = %s", ("lo-T1",))
            gc_conn.commit()
            thread.join(30)
            assert not thread.is_alive() and not errors, errors
        finally:
            gc_conn.rollback()
            gc_conn.close()
        rows = env.db.fetchall(f"SELECT status, received_count FROM {env.db.dialect.meta('tx_ledger')} "
                               "WHERE tx_id = 'lo-T1'")
        env.db.rollback()
        assert [(r[0], int(r[1])) for r in rows] == ([("open", 1)] if open_missing else [])


def test_a_retry_that_applies_a_hold_does_not_wait_for_a_worker(target: DbTarget) -> None:
    """The retry applies the held record while a worker is replacing that hold with a newer
    record (its transaction is open). The retry backs off at once instead of waiting for the
    worker on the hold row (before: its delete of superseded holds waited)."""
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"), (2, "b@x"))
        assert env.applier.apply(env.batch(user(env, 1, 20, "b@x"), first_seq=10)).held == 1
        env.applier.apply(env.batch(user(env, 2, 21, "z@x"), first_seq=20))     # the owner moves away
        env.make_holds_due()
        [held] = hold.due(env.db)
        env.db.rollback()
        worker = _open(env)
        done: list[Any] = []
        thread = threading.Thread(target=lambda: done.append(env.holds().run_due()))
        try:
            hold.insert(worker, [(held.table_key, held.pk, 30, user(env, 1, 30, "c@x").decode(), "users_email_key")])
            thread.start()
            thread.join(5)
            assert not thread.is_alive() and done == [None]      # backed off, nothing waited for
            worker.commit()
        finally:
            worker.rollback()
            worker.close()
            thread.join(30)
        env.make_holds_due()
        assert env.holds().run_due().winners == 1 and env.count("hold") == 0
        assert users(env)[1][0] == "c@x"


def test_a_timed_out_hold_a_worker_replaced_is_not_dead_lettered(target: DbTarget,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    """The retry read a hold past the hold timeout; a worker then replaced it with a newer record
    of the same key. The old record gets no dead letter and the newer one stays held (before: one
    dead letter per retry round for a key that keeps changing)."""
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"), (2, "b@x"))
        assert env.applier.apply(env.batch(user(env, 1, 20, "b@x"), first_seq=10)).held == 1
        _hold_aged_two_hours(env, stream_read_up_to_now=True)
        stale = hold.due(env.db)
        env.db.rollback()
        [held] = stale
        hold.insert(env.db, [(held.table_key, held.pk, 30, user(env, 1, 30, "b@x").decode(), "users_email_key")])
        env.db.commit()
        monkeypatch.setattr(hold, "due", lambda db, limit=500: stale)    # read before the worker's change
        result = env.holds().run_due()
        assert result is not None and result.dlq == 0 and env.count("dlq") == 0
        assert env.count("hold", "ts_ns = 30") == 1


def test_the_backoff_stays_at_a_minute_after_many_attempts(target: DbTarget) -> None:
    """5 · 2^attempts overflowed a double after 1,023 attempts: an error that stopped the run."""
    with apply_env(target) as env:
        _, held = _two_holds(env)
        env.db.execute(f"UPDATE {env.db.dialect.meta('hold')} SET attempts = 5000")
        env.db.commit()
        job = _open(env)
        try:
            hold.settle(job, [held["k1"]], [])
            job.commit()
        finally:
            job.close()
        k1 = _holds(env)[0]
        assert k1[:3] == ("k1", 10, 5001) and 55 < k1[3] <= 60


def _after_first_lock(db: TargetDb, marker: str, hook: Callable[[], None]) -> None:
    """Run ``hook`` once, right after the first statement of ``db`` containing ``marker``."""
    real = db.fetchall
    fired: list[bool] = []

    def fetchall(sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        rows = real(sql, params)
        if marker in sql and not fired:
            fired.append(True)
            hook()
        return rows

    db.fetchall = fetchall  # type: ignore[method-assign]


def _in_thread(target: Callable[[], None], errors: list[BaseException]) -> threading.Thread:
    def run() -> None:
        try:
            target()
        except BaseException as exc:  # noqa: BLE001 - reported by the test
            errors.append(exc)
    thread = threading.Thread(target=run)
    thread.start()
    return thread


def test_ack_all_of_many_waits_for_nothing_outside_its_rows(target: DbTarget) -> None:
    """ack changes only the rows it locked: an incomplete row outside its set (lo-A000x, timed
    out just after ack read its candidates) that a worker merging late records has locked while
    waiting for one of ack's rows is never waited for. A statement that could read through
    tx_ledger_status_idx (a status condition) would wait for it on MySQL: a deadlock (seen with
    the earlier status-filtered UPDATE at REPEATABLE READ; MySQL's plans here keep to the primary
    key, so this guards the shape of the statement)."""
    with apply_env(target) as env:
        old = NOW - timedelta(hours=3)
        for i in range(300):
            _ledger_row(env.db, f"lo-A{i:03d}", "incomplete", old)
        _ledger_row(env.db, "lo-A000x", "open", old)
        env.db.execute(f"ANALYZE TABLE {env.db.dialect.meta('tx_ledger')}" if env.db.dialect.is_mysql
                       else f"ANALYZE {env.db.dialect.meta('tx_ledger')}")
        env.db.commit()
        job, other, worker = _open(env), _open(env), _open(env)
        errors: list[BaseException] = []
        threads: list[threading.Thread] = []

        def worker_merges() -> None:
            _lock_ledger(worker, "lo-A000x")
            _lock_ledger(worker, "lo-A001")          # one of ack's rows: waits for ack
            worker.commit()

        def meanwhile() -> None:
            other.execute(f"UPDATE {other.dialect.meta('tx_ledger')} SET status = 'incomplete' "
                          "WHERE tx_id = 'lo-A000x'")                  # timeout_open
            other.commit()
            threads.append(_in_thread(worker_merges, errors))
            time.sleep(0.8)

        _after_first_lock(job, "FOR UPDATE", meanwhile)
        try:
            assert ledger.ack(job, None) == 300
            job.commit()
            threads[0].join(30)
            assert not threads[0].is_alive() and not errors, errors
        finally:
            for conn in (job, other, worker):
                conn.rollback()
                conn.close()
        assert _statuses(env, "lo-A000", "lo-A000x") == ["acked", "incomplete"]


def test_settle_deletes_without_waiting_for_a_worker_upserting_the_hold(target: DbTarget) -> None:
    """MySQL keeps hold rows by id and (table_key, pk) in a unique index. The settle read must
    lock the unique-index entry too: otherwise a worker's upsert of a newer record (duplicate
    check on that entry, then the row) took it in between, and settle's DELETE then waited for
    the worker while the worker waited for settle's row lock: a deadlock."""
    with apply_env(target) as env:
        table, _ = _two_holds(env)
        hold.insert(env.db, [(table, f"k{i}", 10, "{}", "users_email_key") for i in range(3, 7)])
        env.db.execute(f"ANALYZE TABLE {env.db.dialect.meta('hold')}" if env.db.dialect.is_mysql
                       else f"ANALYZE {env.db.dialect.meta('hold')}")
        env.db.commit()
        env.make_holds_due()
        due = hold.due(env.db)         # six holds, all in the read: MySQL picks a table scan
        env.db.rollback()
        job, worker = _open(env), _open(env)
        errors: list[BaseException] = []
        threads: list[threading.Thread] = []

        def worker_upserts() -> None:
            hold.insert(worker, [(table, "k1", 20, "{}", "users_email_key")])
            worker.commit()

        def meanwhile() -> None:
            threads.append(_in_thread(worker_upserts, errors))
            time.sleep(0.8)

        _after_first_lock(job, "SKIP LOCKED", meanwhile)
        try:
            assert hold.settle(job, [], due) == set()
            job.commit()
            threads[0].join(30)
            assert not threads[0].is_alive() and not errors, errors
        finally:
            for conn in (job, worker):
                conn.rollback()
                conn.close()
        assert [r[:3] for r in _holds(env)] == [("k1", 20, 0)]       # held again after the delete


# --------------------------------------------------------------------------- watermark GC and holds (D79)


def test_watermark_gc_waits_for_no_worker(target: DbTarget) -> None:
    """MySQL reads the hold and dlq rows of a DELETE's NOT EXISTS subqueries with shared locks,
    even at READ COMMITTED. gc kept k-held (old, still held), then waited for k-hot, an old
    watermark a worker was updating; the worker then upserted the hold of k-held (a newer record
    still in conflict) and waited for gc's shared lock: a deadlock. gc now locks old rows with
    SKIP LOCKED (a row a worker holds gets a newer ts_ns) and reads the others without locks."""
    with apply_env(target) as env:
        d = env.db.dialect
        table = f"{env.schema}.users"
        cutoff = 10 ** 18
        for pk in ("k-held", "k-hot", "k-old"):
            env.db.execute(f"INSERT INTO {d.meta('watermark')} (table_key, pk, ts_ns, deleted) VALUES (%s, %s, %s, %s)",
                           (table, pk, 100, False))
        hold.insert(env.db, [(table, "k-held", 50, "{}", "users_email_key")])
        env.db.commit()
        worker, job = _open(env), _open(env)
        errors: list[BaseException] = []
        steps: list[Any] = []

        def run_gc() -> None:
            steps.append(gc.watermark_step(job, cutoff, None))
            job.commit()

        try:
            worker.execute(f"UPDATE {d.meta('watermark')} SET ts_ns = %s WHERE table_key = %s AND pk = %s",
                           (3 * cutoff, table, "k-hot"))                       # a newer record of k-hot
            thread = _in_thread(run_gc, errors)
            time.sleep(0.8)
            hold.insert(worker, [(table, "k-held", 60, "{}", "users_email_key")])   # newer, still in conflict
            worker.commit()
            thread.join(30)
            assert not thread.is_alive() and not errors, errors
        finally:
            for conn in (worker, job):
                conn.rollback()
                conn.close()
        left = env.db.fetchall(f"SELECT pk FROM {d.meta('watermark')} WHERE table_key = %s ORDER BY pk", (table,))
        env.db.rollback()
        assert steps[0].deleted == 1 and [r[0] for r in left] == ["k-held", "k-hot"]


def test_a_record_applied_over_a_hold_leaves_the_hold_row_alone(target: DbTarget) -> None:
    """A worker's batch locks hold rows in one step, the inserts of its held records in key order.
    Before, a winner also deleted the holds it superseded, in an earlier step of the same
    transaction: two workers each superseding a hold the other was about to hold again locked
    them in opposite orders, a deadlock. The superseded hold now stays, no longer counts as a
    hold, and the retrier removes it at once (it is due)."""
    probe: dict[str, Any] = {}

    def kill(name: str) -> None:
        if name == "before_commit" and probe.get("armed") and "free" not in probe:
            conn = _open(probe["env"])
            try:
                conn.fetchall(f"SELECT id FROM {conn.dialect.meta('hold')} WHERE table_key = %s AND pk = %s "
                              "FOR UPDATE NOWAIT", (f"{probe['env'].schema}.users", probe["pk"]))
                probe["free"] = True
            except Exception as exc:  # noqa: BLE001 - the row is locked by the winner
                probe["free"] = exc
            finally:
                conn.rollback()
                conn.close()

    with apply_env(target, kill_point=kill) as env:
        probe["env"] = env
        seed_users(env, (1, "a@x"), (2, "b@x"))
        assert env.applier.apply(env.batch(user(env, 1, 20, "b@x"), first_seq=10)).held == 1
        [held] = hold.due(env.db) or [hold.HeldRecord(0, "", "", 0, "", None, NOW, 0)]
        env.db.rollback()
        probe.update(armed=True, pk=held.pk or "1")
        env.applier.apply(env.batch(user(env, 1, 30, "q@x"), first_seq=20))    # supersedes the hold
        assert probe["free"] is True, probe["free"]
        assert hold.count(env.db)[0] == 0 and env.count("hold") == 1          # not a hold any more
        assert [h.pk for h in hold.due(env.db)] == [probe["pk"]]              # due at once
        env.db.rollback()
        result = env.holds().run_due()
        assert result is not None and result.winners == 0 and env.count("hold") == 0
        assert users(env)[1][0] == "q@x"


def test_a_newer_record_replacing_a_hold_is_held_from_its_own_arrival(target: DbTarget) -> None:
    """The old hold is discarded (20-10): the newer record's hold time, attempts and next try
    start again, so it does not inherit a timeout that was about to expire."""
    with apply_env(target) as env:
        d = env.db.dialect
        table = f"{env.schema}.users"
        hold.insert(env.db, [(table, "k1", 10, "{}", "users_email_key")])
        old = "UTC_TIMESTAMP(6) - INTERVAL 2 HOUR" if d.is_mysql else "now() - interval '2 hours'"
        env.db.execute(f"UPDATE {d.meta('hold')} SET held_since = {old}, attempts = 3, next_attempt_at = {d.now}")
        hold.insert(env.db, [(table, "k1", 20, '{"newer": true}', "users_email_key")])
        hold.insert(env.db, [(table, "k1", 15, "{}", "users_email_key")])      # older: ignored
        env.db.commit()
        row = env.db.fetchone(f"SELECT ts_ns, raw_json, attempts, {d.seconds_since('held_since')}, "
                              f"{d.seconds_since('next_attempt_at')} FROM {d.meta('hold')}")
        env.db.rollback()
        assert row is not None
        assert (int(row[0]), row[1], int(row[2])) == (20, '{"newer": true}', 0)
        assert float(row[3]) < 60 and 2 < -float(row[4]) <= 5


@pytest.mark.parametrize("watermark, superseded", [
    ((19, False), False), ((20, True), False),       # older, or an applied delete of the same ts_ns: still held
    ((20, False), True), ((21, True), True),         # an applied upsert of the same ts_ns, or anything newer
], ids=["older", "same-ts-delete", "same-ts-upsert", "newer-delete"])
def test_a_hold_is_superseded_by_the_rule_of_last_writer_wins(target: DbTarget, watermark: tuple[int, bool],
                                                               superseded: bool) -> None:
    with apply_env(target) as env:
        d = env.db.dialect
        table = f"{env.schema}.users"
        hold.insert(env.db, [(table, "k1", 20, "{}", "users_email_key")])
        env.db.execute(f"INSERT INTO {d.meta('watermark')} (table_key, pk, ts_ns, deleted) VALUES (%s, %s, %s, %s)",
                       (table, "k1", *watermark))
        env.db.commit()
        assert hold.count(env.db)[0] == (0 if superseded else 1)
        assert [h.pk for h in hold.due(env.db)] == (["k1"] if superseded else [])     # not due yet otherwise
        env.db.rollback()


# MySQL plans a DELETE of most of a small table as a table scan, and a DELETE (unlike an UPDATE)
# then waits for every row another transaction holds, not only the ones it deletes. Each job
# below locked its rows first; the DELETE must stay on them (forced through the primary key).


def _analyze(db: TargetDb, *tables: str) -> None:
    for table in tables:
        db.execute(f"ANALYZE TABLE {db.dialect.meta(table)}" if db.dialect.is_mysql
                   else f"ANALYZE {db.dialect.meta(table)}")


def test_watermark_gc_deletes_only_its_rows_in_a_small_table(target: DbTarget) -> None:
    with apply_env(target) as env:
        d = env.db.dialect
        table = f"{env.schema}.users"
        rows = [(f"a{i:02d}", 3 * 10 ** 18) for i in range(10)] + [(f"k{i:02d}", 100) for i in range(50)]
        env.db.execute(f"INSERT INTO {d.meta('watermark')} (table_key, pk, ts_ns, deleted) VALUES "
                       + ", ".join(["(%s, %s, %s, %s)"] * len(rows)), [v for pk, ts in rows for v in (table, pk, ts, False)])
        _analyze(env.db, "watermark")
        env.db.commit()
        worker, job = _open(env), _open(env)
        errors: list[BaseException] = []
        steps: list[Any] = []

        def run_gc() -> None:
            steps.append(gc.watermark_step(job, 10 ** 18, None))
            job.commit()

        try:
            worker.execute(f"UPDATE {d.meta('watermark')} SET ts_ns = ts_ns + 1 WHERE table_key = %s AND pk = 'a03'",
                           (table,))                                   # a recent key, not gc's
            thread = _in_thread(run_gc, errors)
            time.sleep(0.8)
            try:
                worker.execute(f"UPDATE {d.meta('watermark')} SET ts_ns = %s WHERE table_key = %s AND pk = 'k10'",
                               (4 * 10 ** 18, table))                  # an old one gc locked: waits for gc
                worker.commit()
            except BaseException as exc:  # noqa: BLE001 - reported below
                errors.append(exc)
            thread.join(30)
            assert not thread.is_alive() and not errors, errors
        finally:
            for conn in (worker, job):
                conn.rollback()
                conn.close()
        assert steps[0].deleted == 50


def test_settle_deletes_only_its_holds_in_a_small_table(target: DbTarget) -> None:
    with apply_env(target) as env:
        table = f"{env.schema}.users"
        hold.insert(env.db, [(table, f"k{i:02d}", 10, "{}", "users_email_key") for i in range(1, 61)])
        _analyze(env.db, "hold")
        env.db.commit()
        env.make_holds_due()
        due = hold.due(env.db)
        env.db.rollback()
        job, worker = _open(env), _open(env)
        errors: list[BaseException] = []
        threads: list[threading.Thread] = []

        def meanwhile() -> None:
            hold.insert(worker, [(table, "k55", 20, "{}", "users_email_key")])      # not settle's
            threads.append(_in_thread(lambda: hold.insert(worker, [(table, "k05", 20, "{}", "users_email_key")]),
                                      errors))                                       # settle's: waits
            time.sleep(0.8)

        _after_first_lock(job, "SKIP LOCKED", meanwhile)
        try:
            hold.settle(job, [], due[:50])
            job.commit()
            threads[0].join(30)
            worker.commit()
            assert not threads[0].is_alive() and not errors, errors
        finally:
            for conn in (job, worker):
                conn.rollback()
                conn.close()
        assert [r[:2] for r in _holds(env)] == ([("k05", 20)] + [(f"k{i}", 10) for i in range(51, 55)] + [("k55", 20)]
                                                 + [(f"k{i}", 10) for i in range(56, 61)])


def test_ledger_gc_deletes_only_its_rows_in_a_small_table(target: DbTarget) -> None:
    with apply_env(target) as env:
        for i in range(10):
            _ledger_row(env.db, f"lo-B{i:02d}", "complete", NOW - timedelta(days=30))
        _ledger_row(env.db, "lo-A", "open", NOW)
        _analyze(env.db, "tx_ledger")
        env.db.commit()
        job, worker = _open(env), _open(env)
        errors: list[BaseException] = []
        threads: list[threading.Thread] = []
        def meanwhile() -> None:          # after gc's lock: a worker merging late records of lo-A ...
            _lock_ledger(worker, "lo-A")
            threads.append(_in_thread(lambda: _lock_ledger(worker, "lo-B05"), errors))     # ... and lo-B05
            time.sleep(0.8)

        _after_first_lock(job, "FOR UPDATE", meanwhile)
        try:
            assert ledger.gc(job, NOW - timedelta(days=1)) == 10
            job.commit()
            threads[0].join(30)
            worker.commit()
            assert not threads[0].is_alive() and not errors, errors
        finally:
            for conn in (job, worker):
                conn.rollback()
                conn.close()


def test_a_hold_superseded_during_its_retry_gets_no_dead_letter(target: DbTarget,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    """The retry found the hold still in conflict and past the timeout; before it settled, a
    newer record of the key was applied. The old record is superseded: no dead letter."""
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"), (2, "b@x"))
        assert env.applier.apply(env.batch(user(env, 1, 20, "b@x"), first_seq=10)).held == 1
        _hold_aged_two_hours(env, stream_read_up_to_now=True)
        [held] = hold.due(env.db)
        env.db.rollback()
        real = Applier._isolate
        moved: list[bool] = []

        def isolate(self: Applier, state: Any, rows: Any, last: bool) -> None:
            if last and not rows and not moved:            # the hold was found held; its last piece is next
                other = _open(env)
                try:                                       # meanwhile a newer record moved the watermark
                    other.execute(f"UPDATE {other.dialect.meta('watermark')} SET ts_ns = 30 "
                                  "WHERE table_key = %s AND pk = %s", (held.table_key, held.pk))
                    other.commit()
                    moved.append(True)
                finally:
                    other.close()
            real(self, state, rows, last)

        monkeypatch.setattr(Applier, "_isolate", isolate)
        result = env.holds().run_due()
        assert moved and result is not None and result.dlq == 0
        assert env.count("dlq") == 0 and env.count("hold") == 0


def test_a_superseded_hold_is_removed_without_being_rebuilt(target: DbTarget) -> None:
    """Its stored record would not build any more (here: not JSON); it lost to the watermark
    anyway, so it is removed without a dead letter."""
    with apply_env(target) as env:
        d = env.db.dialect
        table = f"{env.schema}.users"
        hold.insert(env.db, [(table, "1", 20, "not json", "users_email_key")])
        env.db.execute(f"INSERT INTO {d.meta('watermark')} (table_key, pk, ts_ns, deleted) VALUES (%s, %s, %s, %s)",
                       (table, "1", 30, False))
        env.db.commit()
        result = env.holds().run_due()
        assert result is not None and result.dlq == 0 and result.lww_skipped == 1
        assert env.count("dlq") == 0 and env.count("hold") == 0
