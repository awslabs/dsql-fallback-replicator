# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Fragment reassembly against real databases (task 7.1; requirements 4-2~6, design §3.6)."""

from __future__ import annotations

import json
import random
import threading
import time
from datetime import timedelta
from decimal import Decimal
from typing import Any

import pytest

from dsql_fallback_replicator.apply.applier import Applier, RetryPolicy
from dsql_fallback_replicator.apply.batch import BatchBuilder
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.apply.reassemble import Reassembler
from dsql_fallback_replicator.apply.worker import RetentionHolder, RunnerContext, ShardRunner
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import fragments
from dsql_fallback_replicator.record.reassembly import checksum
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.source.kinesis import IteratorPosition

from ..unit.cdc_records import chunked, fragment
from .apply_env import ME, T0, ApplyEnv, apply_env
from .conftest import KINESIS_CREATED, DbTarget, open_db
from .test_run_replication import Stream, drop, prepare, run_until, target_state

pytestmark = pytest.mark.integration

WARN = timedelta(minutes=10)
GIVE_UP = timedelta(hours=24)


class Big:
    """One oversized ``orders`` row split into fragments."""

    def __init__(self, schema: str, chunk: str, id_: int, *, ts: int = 100, parts: int = 3, tx: str = "tbig",
                 corrupt: bool = False) -> None:
        self.row = {"id": id_, "qty": 41, "note": "x" * 4000 + "한글" * 500, "price": "3.10", "placed": None}
        self.image = json.dumps(self.row, ensure_ascii=False)
        size = -(-len(self.image) // parts)
        self.texts = [self.image[i * size:(i + 1) * size] for i in range(parts)]
        crc = checksum(self.image) ^ (1 if corrupt else 0)
        self.chunk, self.tx = chunk, tx
        self.main = chunked(f"{schema}.orders", ts, chunk, parts, crc, tx=tx)
        self.fragments = [fragment(chunk, i, text) for i, text in enumerate(self.texts)]

    @property
    def expected(self) -> tuple[Any, ...]:
        return (self.row["id"], self.row["qty"], self.row["note"], Decimal("3.10"), None)


def reassembler(env: ApplyEnv, applier: Applier | None = None) -> Reassembler:
    return Reassembler(env.pool, applier or env.applier, lambda: env.mappings, EncodePolicy())


def apply_then_reassemble(env: ApplyEnv, *payloads: bytes, first_seq: int) -> Any:
    batch = env.batch(*payloads, first_seq=first_seq)
    env.applier.apply(batch)
    return reassembler(env).run(env.shard, fragments.touched_chunks(batch))


def buffer(env: ApplyEnv) -> list[tuple[str, int]]:
    rows = env.db.fetchall(f"SELECT chunk_id, idx FROM {env.db.dialect.meta('fragment_buffer')} ORDER BY chunk_id, idx")
    env.db.rollback()
    return [(r[0], int(r[1])) for r in rows]


def ledger_row(env: ApplyEnv, tx: str) -> tuple[Any, ...] | None:
    row = env.db.fetchone(f"SELECT received_count, total_records, status FROM {env.db.dialect.meta('tx_ledger')} "
                          "WHERE tx_id = %s", (tx,))
    env.db.rollback()
    return row


@pytest.mark.parametrize("order", ["fragments-first", "main-first", "mixed"])
def test_record_is_applied_once_every_piece_arrived(target: DbTarget, order: str) -> None:
    with apply_env(target) as env:
        big = Big(env.schema, f"c-{order}", 7)
        f0, f1, f2 = big.fragments
        if order == "fragments-first":
            assert apply_then_reassemble(env, f2, f0, f1, first_seq=1).applied == 0
            report = apply_then_reassemble(env, big.main, first_seq=10)
        elif order == "main-first":
            assert apply_then_reassemble(env, big.main, first_seq=1).waiting == 1
            assert apply_then_reassemble(env, f1, f0, first_seq=10).waiting == 1
            assert env.rows("orders") == []
            report = apply_then_reassemble(env, f2, f1, first_seq=20)      # f1 again: a duplicate delivery
        else:
            report = apply_then_reassemble(env, f2, big.main, f0, f0, f1, first_seq=1)
        assert report.applied == 1 and report.waiting == 0
        assert env.rows("orders") == [big.expected]
        assert buffer(env) == [(big.chunk, fragments.CONSUMED_INDEX)]
        assert ledger_row(env, big.tx) == (1, 1, "complete")       # counted when reassembled (19-2)
        assert env.watermark("orders", "7") == (100, False)
        sequence = env.checkpoint_row()[0]
        assert sequence is not None and not sequence.startswith("chunk:")


def test_crc_mismatch_dead_letters_the_record_and_keeps_its_fragments(target: DbTarget) -> None:
    with apply_env(target) as env:
        big = Big(env.schema, "c-crc", 8, corrupt=True)
        report = apply_then_reassemble(env, big.main, *big.fragments, first_seq=1)
        assert report.crc_failed == 1 and report.applied == 0
        assert env.rows("orders") == []
        d = env.db.dialect
        assert env.db.fetchall(f"SELECT error_class, error_code, raw_json, sequence_number, table_key "
                               f"FROM {d.meta('dlq')}") == [
            ("permanent", "crc32c_mismatch", big.main.decode(), None, f"{env.schema}.orders")]
        env.db.rollback()
        assert buffer(env) == [(big.chunk, 0), (big.chunk, 1), (big.chunk, 2)]      # kept (4-4)
        assert ledger_row(env, big.tx) is None
        # The kept fragments are dropped with the other orphans once the stream moved on far enough.
        r = reassembler(env)
        assert r.expire(T0 + timedelta(hours=23), warn_after=WARN, give_up_after=GIVE_UP,
                        markers_before=T0).orphan_fragments == 0
        assert r.expire(T0 + timedelta(hours=25), warn_after=WARN, give_up_after=GIVE_UP,
                        markers_before=T0).orphan_fragments == 3
        assert buffer(env) == []


def test_an_image_larger_than_any_dsql_row_is_dead_lettered_unread(target: DbTarget,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the size is read; the fragments are not loaded (a forged record would exhaust memory)."""
    from dsql_fallback_replicator.apply import reassemble as reassemble_mod

    monkeypatch.setattr(reassemble_mod, "MAX_IMAGE_BYTES", 1000)
    loaded: list[str] = []
    real = fragments.fragment_texts
    monkeypatch.setattr(fragments, "fragment_texts", lambda db, chunk, total: loaded.append(chunk) or real(db, chunk, total))
    with apply_env(target) as env:
        big = Big(env.schema, "c-huge", 9)
        report = apply_then_reassemble(env, big.main, *big.fragments, first_seq=1)
        assert report.applied == 0 and env.rows("orders") == [] and loaded == []
        d = env.db.dialect
        assert env.db.fetchall(f"SELECT error_class, error_code FROM {d.meta('dlq')}") == [
            ("permanent", "image_too_large")]
        env.db.rollback()

def test_duplicate_of_a_processed_record_is_dropped(target: DbTarget) -> None:
    with apply_env(target) as env:
        big = Big(env.schema, "c-dup", 9)
        assert apply_then_reassemble(env, big.main, *big.fragments, first_seq=1).applied == 1
        # The main record alone again (a Kinesis-level duplicate): its fragments are long gone.
        report = apply_then_reassemble(env, big.main, first_seq=10)
        assert report.duplicates == 1 and report.waiting == 0
        # The whole record again: dropped too, without a second ledger count.
        report = apply_then_reassemble(env, *big.fragments, big.main, first_seq=20)
        assert report.duplicates == 1
        assert buffer(env) == [(big.chunk, fragments.CONSUMED_INDEX), (big.chunk, 0), (big.chunk, 1), (big.chunk, 2)]
        expiry = reassembler(env).expire(T0 + timedelta(hours=30), warn_after=WARN, give_up_after=GIVE_UP,
                                         markers_before=T0)
        assert expiry.dead_lettered == [] and expiry.orphan_fragments == 3
        assert env.count("dlq") == 0
        assert ledger_row(env, big.tx) == (1, 1, "complete")
        assert env.rows("orders") == [big.expected]


def test_two_workers_completing_the_same_record_apply_it_once(target: DbTarget) -> None:
    with apply_env(target, pool_size=4) as env:
        big = Big(env.schema, "c-race", 10)
        env.applier.apply(env.batch(big.main, *big.fragments, first_seq=1))     # stored, not yet reassembled
        a_ready, go = threading.Event(), threading.Event()

        def hold_commit(name: str) -> None:
            if name == "before_commit":
                a_ready.set()
                assert go.wait(20)

        applier_a = Applier(env.pool, ME.owner_id, lambda: env.mappings, kill_point=hold_commit,
                            retry=RetryPolicy(0.01, 0.05, 3))
        results: dict[str, Any] = {}
        thread_a = threading.Thread(target=lambda: results.setdefault("a", reassembler(env, applier_a).run(
            env.shard, [big.chunk])))
        thread_b = threading.Thread(target=lambda: results.setdefault("b", reassembler(env).run(
            env.shard, [big.chunk])))
        thread_a.start()
        assert a_ready.wait(20)
        thread_b.start()
        time.sleep(0.5)
        assert thread_b.is_alive()          # waiting on A's claim of the buffer rows
        go.set()
        thread_a.join(20)
        thread_b.join(20)
        assert results["a"].applied == 1 and results["b"].raced == 1 and results["b"].applied == 0
        assert env.rows("orders") == [big.expected]
        assert ledger_row(env, big.tx) == (1, 1, "complete")
        assert buffer(env) == [(big.chunk, fragments.CONSUMED_INDEX)]


def test_scan_applies_a_record_left_complete_by_a_crash(target: DbTarget) -> None:
    """The buffer is in the target database: a new process finds the complete record (4-6)."""
    with apply_env(target) as env:
        big = Big(env.schema, "c-scan", 11)
        waiting = Big(env.schema, "c-wait", 12, tx="twait")
        env.applier.apply(env.batch(big.main, *big.fragments, waiting.main, first_seq=1))
        report = reassembler(env).scan()
        assert (report.applied, report.waiting) == (1, 1)
        assert env.rows("orders") == [big.expected]


def test_last_fragment_is_applied_without_further_kinesis_input(target: DbTarget) -> None:
    with apply_env(target) as env:
        big = Big(env.schema, "c-tip", 13)
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        shard = kinesis.shard_ids[0]
        assert shard == env.shard
        ctx = RunnerContext(
            kinesis=kinesis, applier=env.applier,
            # No batch wait: the step that reads the last fragment also commits it.
            builder_factory=lambda s: BatchBuilder(s, lambda: env.mappings, EncodePolicy(), max_wait_seconds=0),
            floor=KINESIS_CREATED, initial=IteratorPosition.trim_horizon(), retention=RetentionHolder(timedelta(days=7)),
            reassembler=reassembler(env))
        runner = ShardRunner(shard, {}, ctx)
        for payload in (big.main, *big.fragments[:2]):
            kinesis.put(payload, shard)
        while runner.step():
            time.sleep(0.002)
        assert env.rows("orders") == []
        kinesis.put(big.fragments[2], shard)
        assert runner.step() == 1
        assert env.rows("orders") == [big.expected]        # in the same step, no further poll


def test_timeouts_count_stream_time(target: DbTarget) -> None:
    with apply_env(target) as env:
        big = Big(env.schema, "c-late", 14)
        env.applier.apply(env.batch(big.main, big.fragments[0], first_seq=1))    # arrivals T0+1s, T0+2s
        r = reassembler(env)

        def expire(position: Any) -> Any:
            return r.expire(position, warn_after=WARN, give_up_after=GIVE_UP, markers_before=T0)

        # A shard that has not been read at all may hold the missing fragments: no timeout.
        assert expire(None).warned == [] and expire(None).dead_lettered == []
        assert expire(T0 + timedelta(minutes=5)).warned == []
        assert expire(T0 + timedelta(minutes=11)).warned == [big.chunk]
        assert env.count("dlq") == 0 and env.rows("orders") == []
        report = expire(T0 + timedelta(hours=25))
        assert report.dead_lettered == [big.chunk] and report.orphan_fragments == 1
        d = env.db.dialect
        assert env.db.fetchone(f"SELECT error_class, error_code, raw_json FROM {d.meta('dlq')}") == \
            ("fragment_timeout", "fragments_missing", big.main.decode())
        env.db.rollback()
        assert buffer(env) == []


def test_consumed_markers_are_dropped_after_the_kinesis_retention(target: DbTarget) -> None:
    with apply_env(target) as env:
        big = Big(env.schema, "c-mark", 15)
        apply_then_reassemble(env, big.main, *big.fragments, first_seq=1)       # main arrived T0+1s
        r = reassembler(env)
        assert r.expire(None, warn_after=WARN, give_up_after=GIVE_UP, markers_before=T0).markers == 0
        assert buffer(env) == [(big.chunk, fragments.CONSUMED_INDEX)]
        assert r.expire(None, warn_after=WARN, give_up_after=GIVE_UP,
                        markers_before=T0 + timedelta(seconds=2)).markers == 1
        assert buffer(env) == []


def test_run_reassembles_across_shards_and_restarts(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
        stream = Stream(schema, seed=31)
        big = Big(schema, "c-run", 1000, tx="trun")
        first, second = kinesis.shard_ids
        kinesis.put_many(stream.payloads(20), rng=random.Random(4))
        kinesis.put(big.fragments[1], first)
        kinesis.put(big.main, second)
        kinesis.put(big.fragments[0], second)

        def buffered() -> int:
            db = open_db(target)
            try:
                count = db.fetchone(f"SELECT count(*) FROM {db.dialect.meta('fragment_buffer')}")[0]
                db.rollback()
                return int(count)
            finally:
                db.close()

        code, error, logs = run_until(target, cfg, kinesis, lambda: buffered() == 3 and
                                      target_state(target, schema) == stream.present())
        assert error is None and code == ExitCode.OK, logs
        assert buffered() == 3          # main + two fragments survive the restart (4-6)

        kinesis.put(big.fragments[2], first)
        expected = {**stream.present(), 1000: 41}
        code, error, logs = run_until(target, cfg, kinesis, lambda: target_state(target, schema) == expected)
        assert error is None and code == ExitCode.OK, logs
        assert target_state(target, schema) == expected
        assert '"msg": "chunked record reassembled"' in logs
        db = open_db(target)
        try:
            d = db.dialect
            assert db.fetchall(f"SELECT idx FROM {d.meta('fragment_buffer')}") == [(fragments.CONSUMED_INDEX,)]
            assert db.fetchone(f"SELECT status FROM {d.meta('tx_ledger')} WHERE tx_id = 'trun'") == ("complete",)
            db.rollback()
        finally:
            db.close()
    finally:
        drop(target, schema)


def test_a_worker_storing_a_duplicate_piece_and_a_reassembly_lock_in_one_order(target: DbTarget,
                                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    """A reassembly claims its chunk (deletes the buffer rows) and then takes the watermark of its
    key. A worker whose batch carries a change of that key and a duplicate piece of that chunk took
    the watermark first and stored the piece last, so it waited on the claim's deleted row while
    the claim waited on its watermark: a deadlock (retried, counted). The worker now stores the
    pieces before the watermarks, the order of a claim."""
    from dsql_fallback_replicator.apply import applier as applier_module
    from dsql_fallback_replicator.apply import lww

    from ..unit.cdc_records import change

    with apply_env(target, pool_size=4) as env:
        big = Big(env.schema, "c-order", 10)
        env.applier.apply(env.batch(big.main, *big.fragments, first_seq=1))     # stored, not yet reassembled
        codes: list[str] = []
        real_classify = applier_module.classify

        def recording_classify(exc: BaseException) -> Any:
            found = real_classify(exc)
            codes.append(found.code)
            return found

        monkeypatch.setattr(applier_module, "classify", recording_classify)
        holding, go = threading.Event(), threading.Event()
        real_send = lww.send_watermarks

        def pausing_send(*args: Any, **kwargs: Any) -> Any:
            sent = real_send(*args, **kwargs)
            if threading.current_thread().name == "worker" and not holding.is_set():
                holding.set()                     # the worker holds the watermark of id 10 now
                assert go.wait(20)
            return sent

        monkeypatch.setattr(lww, "send_watermarks", pausing_send)
        update = change(f"{env.schema}.orders", "u", {"id": 10, "qty": 7, "note": "n", "price": "1.00", "placed": None},
                        50, tx="tw", record_id="w10")
        worker_batch = env.batch(update, big.fragments[0], first_seq=10)       # the change and a duplicate piece
        errors: list[BaseException] = []

        def run(fn: Any) -> None:
            try:
                fn()
            except BaseException as exc:  # noqa: BLE001 - reported below
                errors.append(exc)

        worker = threading.Thread(target=run, args=(lambda: env.applier.apply(worker_batch),), name="worker")
        claimer = threading.Thread(target=run, args=(lambda: reassembler(env).run(env.shard, [big.chunk]),),
                                   name="claimer")
        worker.start()
        assert holding.wait(20)
        claimer.start()
        time.sleep(0.8)                           # the claim deleted the buffer rows and waits for the watermark
        go.set()
        worker.join(30)
        claimer.join(30)
        assert not worker.is_alive() and not claimer.is_alive() and not errors, errors
        assert not [c for c in codes if c in ("pg:40P01", "mysql:1213")], codes
        assert env.rows("orders") == [big.expected]                             # the big record (ts 100) wins
