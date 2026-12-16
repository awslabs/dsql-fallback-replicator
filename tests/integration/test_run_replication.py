# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``run`` end to end over FakeKinesis (tasks 5.5, 5.6).

Records go into FakeKinesis, ``run`` applies them, the target matches the newest change of
every key. Kill points stop the process just before or just after a commit; the restarted
run must reach the same final state without applying anything twice (7-4, 7-7, 16-6).
"""

from __future__ import annotations

import io
import json
import random
import threading
import time
from collections.abc import Callable
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.apply.applier import SimulatedCrash
from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.cli.run_cmd import run_replicator
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.source.kinesis import GetRecordsResult, IteratorPosition
from dsql_fallback_replicator.supervisor.gc import get_status

from ..unit.cdc_records import change
from dsql_fallback_replicator.target.db import TargetDb

from .apply_env import dsql_ddl, target_ddl
from .conftest import KINESIS_CREATED, DbTarget, FakeDsql, make_services, new_standin, open_db, with_cutover

pytestmark = pytest.mark.integration


class Stream:
    """Generates transactions on ``orders`` and remembers the expected final state."""

    def __init__(self, schema: str, seed: int = 0) -> None:
        self.schema = schema
        self.rng = random.Random(seed)
        self.expected: dict[int, Optional[int]] = {}   # id -> qty, None when deleted
        self.latest_ts: dict[int, int] = {}
        self.ts = 1_000

    def payloads(self, transactions: int, keys: int = 30) -> list[bytes]:
        out = []
        for n in range(transactions):
            self.ts += self.rng.randrange(1, 5)
            tx = f"tx{self.ts}"
            ids = self.rng.sample(range(keys), k=self.rng.randint(1, 3))
            for id_ in ids:
                if self.rng.random() < 0.15:
                    row, op, qty = {"id": id_}, "d", None
                else:
                    qty = self.rng.randrange(1000)
                    row, op = {"id": id_, "qty": qty, "note": tx, "price": "2.25", "placed": None}, "u"
                out.append(change(f"{self.schema}.orders", op, row, self.ts, tx=tx, record_id=f"{tx}-{id_}",
                                  total=len(ids)))
                self.expected[id_] = qty
                self.latest_ts[id_] = self.ts
        return out

    def present(self) -> dict[int, int]:
        return {k: v for k, v in self.expected.items() if v is not None}


STANDINS: dict[str, Callable[[], TargetDb]] = {}


def prepare(target: DbTarget, **config: Any) -> tuple[str, ReplicatorConfig]:
    """Target tables, a DSQL stand-in with the same tables, and a real first init."""
    schema = f"app_{random.Random().randrange(16**8):08x}"
    db = open_db(target)
    try:
        for statement in target_ddl(target.engine, schema):
            db.execute(statement)
        db.commit()
    finally:
        db.close()
    STANDINS[schema] = new_standin(*dsql_ddl(schema))
    cfg = target.config(**config)
    out = io.StringIO()
    services = make_services(target, dsql=FakeDsql(standin=STANDINS[schema]))
    assert run_init(with_cutover(cfg), services, config_label="t.yaml", out=out,
                    options=InitOptions(forward_cdc_stopped=True)) == ExitCode.OK, out.getvalue()
    return schema, cfg


def dsql_of(schema: str) -> Callable[[], TargetDb]:
    return STANDINS[schema]


def drop(target: DbTarget, schema: str) -> None:
    if target.engine == "aurora-mysql":
        db = open_db(target)
        try:
            db.execute(f"DROP DATABASE IF EXISTS `{schema}`")
        finally:
            db.close()


def target_state(target: DbTarget, schema: str) -> dict[int, int]:
    db = open_db(target)
    try:
        q = db.dialect.ident
        rows = db.fetchall(f"SELECT id, qty FROM {q(schema)}.{q('orders')}")
        db.rollback()
        return {int(i): int(qty) for i, qty in rows}
    finally:
        db.close()


def run_until(target: DbTarget, cfg: ReplicatorConfig, kinesis: FakeKinesis, done: Callable[[], bool], *,
              kill_point: Any = None, timeout: float = 30.0,
              job_intervals: Optional[dict[str, float]] = None) -> tuple[Optional[int], Optional[BaseException], str]:
    log_stream = io.StringIO()
    stop = threading.Event()
    outcome: dict[str, Any] = {}

    def body() -> None:
        try:
            outcome["code"] = run_replicator(cfg, make_services(target, kinesis=kinesis, kill_point=kill_point,
                                                                job_intervals=job_intervals),
                                             stop=stop, log=configure_logging("INFO", log_stream),
                                             heartbeat_interval=0.05)
        except BaseException as exc:  # noqa: BLE001
            outcome["error"] = exc

    thread = threading.Thread(target=body)
    thread.start()
    deadline = time.monotonic() + timeout
    while thread.is_alive() and time.monotonic() < deadline:
        if done():
            break
        time.sleep(0.1)
    stop.set()
    thread.join(30)
    assert not thread.is_alive(), "run did not stop"
    return outcome.get("code"), outcome.get("error"), log_stream.getvalue()


def test_run_applies_the_stream_and_stops_cleanly(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
        stream = Stream(schema)
        kinesis.put_many(stream.payloads(80), rng=random.Random(1), duplicate_ratio=0.2, shuffle=True)
        code, error, logs = run_until(target, cfg, kinesis, lambda: target_state(target, schema) == stream.present())
        assert error is None and code == ExitCode.OK, logs
        assert target_state(target, schema) == stream.present()
        assert '"msg": "replication started"' in logs and '"workers": 2' in logs
    finally:
        drop(target, schema)


@pytest.mark.parametrize("point", ["before_commit", "after_commit"])
def test_crash_at_a_commit_boundary_then_restart_converges(target: DbTarget, point: str) -> None:
    schema, cfg = prepare(target, concurrency={"batch_rows": 7})
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        stream = Stream(schema, seed=5)
        kinesis.put_many(stream.payloads(60), rng=random.Random(2), duplicate_ratio=0.1)
        calls = {"n": 0}

        def crash_on_third(name: str) -> None:
            if name == point:
                calls["n"] += 1
                if calls["n"] == 3:
                    raise SimulatedCrash(point)

        code, error, logs = run_until(target, cfg, kinesis, lambda: False, kill_point=crash_on_third, timeout=10)
        assert isinstance(error, SimulatedCrash), (code, error, logs)
        partial = target_state(target, schema)
        assert partial != stream.present()

        code, error, logs = run_until(target, cfg, kinesis, lambda: target_state(target, schema) == stream.present())
        assert error is None and code == ExitCode.OK, logs
        assert target_state(target, schema) == stream.present()
        db = open_db(target)
        try:
            wm = dict(db.fetchall(f"SELECT pk, ts_ns FROM {db.dialect.meta('watermark')} WHERE table_key = %s",
                                  (f"{schema}.orders",)))
            db.rollback()
        finally:
            db.close()
        assert {int(k): int(v) for k, v in wm.items()} == stream.latest_ts
    finally:
        drop(target, schema)


@pytest.mark.parametrize("batch_rows, workers, shards", [(1, 1, 1), (50, 4, 3), (500, 2, 2)])
def test_throughput_settings_do_not_change_the_result(target: DbTarget, batch_rows: int, workers: int,
                                                      shards: int) -> None:
    """Requirement 9-7: batch size, worker count and record order change nothing but speed."""
    schema, cfg = prepare(target, concurrency={"batch_rows": batch_rows, "workers": workers})
    try:
        kinesis = FakeKinesis(shards, created_at=KINESIS_CREATED)
        stream = Stream(schema, seed=11)
        kinesis.put_many(stream.payloads(70, keys=12), rng=random.Random(batch_rows), duplicate_ratio=0.25,
                         shuffle=True)
        code, error, logs = run_until(target, cfg, kinesis, lambda: target_state(target, schema) == stream.present(),
                                      timeout=60)
        assert error is None and code == ExitCode.OK, logs
        assert target_state(target, schema) == stream.present()
    finally:
        drop(target, schema)


def test_resharding_children_wait_for_their_parent(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        stream = Stream(schema, seed=21)
        parent = kinesis.shard_ids[0]
        for payload in stream.payloads(30, keys=5):
            kinesis.put(payload, parent)
        kinesis.split(parent)
        kinesis.put_many(stream.payloads(30, keys=5), rng=random.Random(3))
        code, error, logs = run_until(target, cfg, kinesis, lambda: target_state(target, schema) == stream.present())
        assert error is None and code == ExitCode.OK, logs
        assert target_state(target, schema) == stream.present()
        assert '"msg": "shard fully consumed"' in logs
    finally:
        drop(target, schema)


class ThreadsPerShard(FakeKinesis):
    """FakeKinesis that remembers which threads read each shard. ``split_twice`` is one step for
    shard discovery: it never lists the shards between two of the splits."""

    def __init__(self, shard_count: int) -> None:
        super().__init__(shard_count, created_at=KINESIS_CREATED)
        self.readers: dict[str, set[str]] = {}
        self._shard_of: dict[str, str] = {}
        self._seen = threading.Lock()

    def get_shard_iterator(self, shard_id: str, position: IteratorPosition) -> str:
        token = super().get_shard_iterator(shard_id, position)
        with self._seen:
            self._shard_of[token] = shard_id
        return token

    def get_records(self, iterator: str, limit: int) -> GetRecordsResult:
        result = super().get_records(iterator, limit)
        with self._seen:
            shard = self._shard_of.pop(iterator, None)
            if shard is not None:
                self.readers.setdefault(shard, set()).add(threading.current_thread().name)
                if result.next_iterator is not None:
                    self._shard_of[result.next_iterator] = shard
        return result

    def split_twice(self) -> None:
        with self._lock:
            for shard in self.open_shard_ids():
                for child in self.split(shard):
                    self.split(child)


def run_status(target: DbTarget) -> dict[str, Any]:
    db = open_db(target)
    try:
        doc = get_status(db, "run") or {}
        db.rollback()
        return doc
    finally:
        db.close()


def logged(logs: str, msg: str) -> list[dict[str, Any]]:
    return [e for e in map(json.loads, logs.splitlines()) if e["msg"] == msg]


def test_resharding_adds_workers_up_to_concurrency_workers(target: DbTarget) -> None:
    """An on-demand stream starts with few shards and splits under load. run sized its workers
    once, at start: with 2 shards then and ``concurrency.workers: 4``, the 8 shards after two
    splits were read by 2 workers until run restarted."""
    schema, cfg = prepare(target, concurrency={"workers": 4})
    try:
        kinesis = ThreadsPerShard(2)
        stream = Stream(schema, seed=31)
        kinesis.put_many(stream.payloads(20, keys=12), rng=random.Random(4))
        split = [False]

        def done() -> bool:
            if not split[0]:
                if target_state(target, schema) == stream.present():
                    kinesis.split_twice()                            # 2 -> 4 -> 8, under load
                    kinesis.put_many(stream.payloads(60, keys=12), rng=random.Random(5))
                    split[0] = True
                return False
            return (target_state(target, schema) == stream.present()
                    and (run_status(target).get("process") or {}).get("workers") == 4)

        code, error, logs = run_until(target, cfg, kinesis, done, timeout=30,
                                      job_intervals={"shards": 0.2, "status": 0.5})
        assert error is None and code == ExitCode.OK, logs
        assert split[0] and target_state(target, schema) == stream.present()
        [started] = logged(logs, "replication started")
        assert started["workers"] == 2 and started["max_workers"] == 4
        [added] = logged(logs, "workers added")
        assert (added["before"], added["workers"], added["stream_open_shards"], added["max_workers"]) == (2, 4, 8, 4)
        assert set().union(*kinesis.readers.values()) == {f"dfr-worker-{i}" for i in range(4)}
        assert all(len(threads) == 1 for threads in kinesis.readers.values()), kinesis.readers
        assert any(e.get("workers") == 4 for e in logged(logs, "alive"))
    finally:
        drop(target, schema)


def users_state(target: DbTarget, schema: str) -> dict[int, str]:
    db = open_db(target)
    try:
        q = db.dialect.ident
        rows = db.fetchall(f"SELECT id, email FROM {q(schema)}.{q('users')}")
        db.rollback()
        return {int(i): e for i, e in rows}
    finally:
        db.close()


def test_run_resolves_a_cross_batch_unique_conflict_through_the_hold(target: DbTarget) -> None:
    """Two transactions swap e-mails; one record per batch, so the first must wait as a hold (20-6b, 20-7)."""
    schema, cfg = prepare(target, concurrency={"batch_rows": 1})
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        shard = kinesis.shard_ids[0]
        table = f"{schema}.users"
        for payload in (
            change(table, "c", {"id": 1, "email": "a@x", "name": "A"}, 10, tx="t1", record_id="1", total=2),
            change(table, "c", {"id": 2, "email": "b@x", "name": "B"}, 10, tx="t1", record_id="2", total=2),
            # UNORDERED delivery: 2 takes a@x before 1 has given it up
            change(table, "u", {"id": 2, "email": "a@x", "name": "B"}, 25, tx="t3", record_id="2"),
            change(table, "u", {"id": 1, "email": "c@x", "name": "A"}, 20, tx="t2", record_id="1"),
        ):
            kinesis.put(payload, shard)
        expected = {1: "c@x", 2: "a@x"}
        code, error, logs = run_until(target, cfg, kinesis, lambda: users_state(target, schema) == expected,
                                      timeout=40)
        assert error is None and code == ExitCode.OK, logs
        assert users_state(target, schema) == expected
        assert '"msg": "holds retried"' in logs
        db = open_db(target)
        try:
            assert db.fetchone(f"SELECT count(*) FROM {db.dialect.meta('hold')}")[0] == 0
            db.rollback()
        finally:
            db.close()
    finally:
        drop(target, schema)


def test_run_refuses_to_start_over_a_full_dead_letter_queue(target: DbTarget) -> None:
    schema, cfg = prepare(target, policy={"dlq_threshold": {"count": 2}})
    try:
        db = open_db(target)
        try:
            d = db.dialect
            for _ in range(2):
                db.execute(f"INSERT INTO {d.meta('dlq')} (raw_json, error_class, attempts, received_at) "
                           f"VALUES ('{{}}', 'permanent', 1, {d.now})")
            db.commit()
        finally:
            db.close()
        code, error, logs = run_until(target, cfg, FakeKinesis(1, created_at=KINESIS_CREATED), lambda: False,
                                      timeout=5)
        assert error is not None and "dead-letter records are pending" in error.what
    finally:
        drop(target, schema)



def _published(target: DbTarget) -> Any:
    from dsql_fallback_replicator.meta import run_mapping

    db = open_db(target)
    try:
        return run_mapping.published(db)
    finally:
        db.rollback()
        db.close()


def test_run_publishes_its_mapping_once_it_holds_the_lease(target: DbTarget) -> None:
    """D42: what a resync compares its own mapping with."""
    from dsql_fallback_replicator.apply.replication import load_catalogs
    from dsql_fallback_replicator.mapping.fingerprint import fingerprints

    schema, cfg = prepare(target)
    try:
        assert _published(target) is None
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        code, error, logs = run_until(target, cfg, kinesis, lambda: _published(target) is not None, timeout=15)
        assert error is None and code == ExitCode.OK, logs
        found = _published(target)
        db = open_db(target)
        try:
            expected = fingerprints(load_catalogs(cfg, db).mappings)
        finally:
            db.rollback()
            db.close()
        assert found is not None and "i-0aaaaaaaaaaaaaaaa" in found.owner
        assert dict(found.fingerprints) == expected and f"{schema}.orders" in expected
    finally:
        drop(target, schema)


def test_a_resync_s_dead_letters_do_not_stop_run_at_its_start(target: DbTarget) -> None:
    """D45: the resync reports its own; run's policy.dlq_threshold counts run's."""
    schema, cfg = prepare(target, policy={"dlq_threshold": {"count": 2}})
    try:
        db = open_db(target)
        try:
            d = db.dialect
            for _ in range(3):
                db.execute(f"INSERT INTO {d.meta('dlq')} (shard_id, raw_json, error_class, attempts, received_at) "
                           f"VALUES ('snapshot', '{{}}', 'permanent', 1, {d.now})")
            db.commit()
        finally:
            db.close()
        code, error, logs = run_until(target, cfg, FakeKinesis(1, created_at=KINESIS_CREATED),
                                      lambda: _published(target) is not None, timeout=15)
        assert error is None and code == ExitCode.OK, logs
        assert '"msg": "replication started"' in logs
    finally:
        drop(target, schema)
