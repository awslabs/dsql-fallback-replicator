# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import threading
from collections.abc import Iterator

import pytest

from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.host import ProcessIdentity, readable_owner
from dsql_fallback_replicator.meta import lease, schema
from dsql_fallback_replicator.meta.lease import Decision
from dsql_fallback_replicator.target.db import TargetDb

from .conftest import DbTarget, open_db

pytestmark = pytest.mark.integration

ME = ProcessIdentity("i-0aaaaaaaaaaaaaaaa", 4123, 1_800_000_000)
OTHER = ProcessIdentity("i-0bbbbbbbbbbbbbbbb", 777, 1_800_000_100)
SAME_HOST = ProcessIdentity(ME.instance_id, 999, 1_799_000_000)


@pytest.fixture
def meta(target: DbTarget) -> Iterator[TargetDb]:
    db = open_db(target)
    schema.migrate(db)
    try:
        yield db
    finally:
        db.close()


def age_lease(db: TargetDb, seconds: int) -> None:
    """Move the heartbeat into the past, using the database clock."""
    d = db.dialect
    past = f"UTC_TIMESTAMP(6) - INTERVAL {seconds} SECOND" if d.is_mysql else f"now() - interval '{seconds} seconds'"
    db.execute(f"UPDATE {d.meta('lease')} SET heartbeat_at = {past} WHERE id = 1")
    db.commit()


def test_acquire_heartbeat_release(meta: TargetDb) -> None:
    assert lease.acquire(meta, ME, 60) is Decision.TAKE_FREE
    state = lease.read_state(meta)
    assert state.owner_id == ME.owner_id and state.held and state.ttl_seconds == 60
    lease.heartbeat(meta, ME.owner_id)
    lease.heartbeat(meta, ME.owner_id)  # back to back: must not look like a lost lease (heartbeat_seq)
    assert lease.read_state(meta).heartbeat_seq == state.heartbeat_seq + 2
    assert lease.release(meta, ME.owner_id) is True
    assert lease.read_state(meta).owner_id is None
    assert lease.release(meta, ME.owner_id) is False


def test_live_lease_of_another_instance_is_refused(meta: TargetDb, target: DbTarget) -> None:
    lease.acquire(meta, OTHER, 60)
    other_db = open_db(target)
    try:
        with pytest.raises(lease.LeaseHeldError) as caught:
            lease.acquire(other_db, ME, 60)
        assert readable_owner(OTHER.owner_id) in (caught.value.why or "")
        assert caught.value.exit_code == ExitCode.RUNTIME_ERROR
    finally:
        other_db.close()
    assert lease.read_state(meta).owner_id == OTHER.owner_id  # refusal changed nothing


def test_expired_lease_is_taken_over_and_old_owner_learns_it(meta: TargetDb, target: DbTarget) -> None:
    lease.acquire(meta, OTHER, 60)
    age_lease(meta, 61)
    new_db = open_db(target)
    try:
        assert lease.acquire(new_db, ME, 60) is Decision.TAKE_EXPIRED
    finally:
        new_db.close()
    with pytest.raises(lease.LeaseLostError) as caught:
        lease.heartbeat(meta, OTHER.owner_id)
    assert ME.owner_id in (caught.value.why or "")


def test_crashed_owner_on_same_host_is_replaced_at_once(meta: TargetDb) -> None:
    lease.acquire(meta, SAME_HOST, 60)
    assert lease.acquire(meta, ME, 60, is_alive=lambda pid: False) is Decision.TAKE_CRASHED_SAME_HOST


def test_live_owner_on_same_host_is_not_replaced(meta: TargetDb) -> None:
    lease.acquire(meta, SAME_HOST, 60)
    with pytest.raises(lease.LeaseHeldError) as caught:
        lease.acquire(meta, ME, 60, is_alive=lambda pid: True)
    assert "still running on this host" in (caught.value.why or "")


def test_frozen_lease_refuses_acquire_and_heartbeat(meta: TargetDb) -> None:
    lease.acquire(meta, ME, 60)
    d = meta.dialect
    meta.execute(f"UPDATE {d.meta('lease')} SET frozen_at = {d.now}, frozen_by = 'ops', frozen_reason = 'rollback' WHERE id = 1")
    meta.commit()
    with pytest.raises(lease.FrozenError) as caught:
        lease.heartbeat(meta, ME.owner_id)
    assert caught.value.exit_code == ExitCode.FROZEN
    with pytest.raises(lease.FrozenError):
        lease.acquire(meta, OTHER, 60)


def test_concurrent_acquire_has_exactly_one_winner(meta: TargetDb, target: DbTarget) -> None:
    contenders = [ProcessIdentity(f"i-0{c * 16}", 100 + n, 1) for n, c in enumerate("cdef")]
    connections = [open_db(target) for _ in contenders]
    barrier = threading.Barrier(len(contenders))
    outcomes: list[str] = []
    lock = threading.Lock()

    def attempt(db: TargetDb, me: ProcessIdentity) -> None:
        barrier.wait()
        try:
            lease.acquire(db, me, 60)
            result = "won"
        except lease.LeaseHeldError:
            result = "refused"
        with lock:
            outcomes.append(result)

    threads = [threading.Thread(target=attempt, args=pair) for pair in zip(connections, contenders)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    for connection in connections:
        connection.close()
    assert sorted(outcomes) == ["refused", "refused", "refused", "won"]


def test_takeover_waits_for_an_in_flight_owner_transaction(meta: TargetDb, target: DbTarget) -> None:
    """An expired owner mid-transaction holds the lease row; the taker must wait, not race (D12)."""
    lease.acquire(meta, OTHER, 60)
    age_lease(meta, 61)
    d = meta.dialect
    # The old owner starts a batch: its first write locks the lease row (design §3.3, 0b).
    assert meta.execute(
        f"UPDATE {d.meta('lease')} SET heartbeat_seq = heartbeat_seq + 1 WHERE id = 1 AND owner_id = %s",
        (OTHER.owner_id,),
    ) == 1
    taker = open_db(target)
    done = threading.Event()
    result: list[object] = []

    def take() -> None:
        try:
            result.append(lease.acquire(taker, ME, 60))
        except Exception as exc:  # noqa: BLE001
            result.append(exc)
        done.set()

    thread = threading.Thread(target=take)
    thread.start()
    assert not done.wait(1.0), "takeover did not wait for the owner's open transaction"
    meta.commit()  # the old owner's batch commits
    assert done.wait(10.0)
    thread.join()
    taker.close()
    assert result == [Decision.TAKE_EXPIRED]
    with pytest.raises(lease.LeaseLostError):
        lease.heartbeat(meta, OTHER.owner_id)


def test_heartbeat_is_not_starved_by_overlapping_batches(meta: TargetDb, target: DbTarget) -> None:
    """Workers whose batch transactions overlap keep the lease row share-locked without a gap.
    PostgreSQL grants each new FOR SHARE at once, so a plain UPDATE would wait for as long as
    they keep coming; the heartbeat must still get through within a batch or two."""
    import time

    lease.acquire(meta, ME, 60)
    stop = threading.Event()
    errors: list[BaseException] = []

    def batches() -> None:
        db = open_db(target)
        try:
            while not stop.is_set():
                lease.check_for_batch(db, ME.owner_id)
                time.sleep(0.15)          # the batch's writes
                db.commit()
                time.sleep(0.01)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            db.close()

    workers = [threading.Thread(target=batches) for _ in range(4)]
    for i, worker in enumerate(workers):
        worker.start()
        time.sleep(0.04 * (i + 1))        # staggered: some batch always holds the row
    beat = open_db(target)
    try:
        started = time.monotonic()
        lease.heartbeat(beat, ME.owner_id)
        waited = time.monotonic() - started
    finally:
        stop.set()
        for worker in workers:
            worker.join(10)
        beat.close()
    assert not errors
    assert waited < 5.0, f"heartbeat waited {waited:.1f}s behind the batches"
