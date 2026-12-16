# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Appendix A, the source side: Kinesis retention, throttling, resharding and iterators, DSQL and
its CDC stream, chunked records, catalog drift, replaced streams and the start-up declarations."""

from __future__ import annotations

import io
import json
import random
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from dsql_fallback_replicator.apply import replication as replication_mod
from dsql_fallback_replicator.apply import worker as worker_mod
from dsql_fallback_replicator.apply.applier import Applier
from dsql_fallback_replicator.apply.backpressure import MemoryGauge
from dsql_fallback_replicator.cli import admin_checkpoint, admin_mapping
from dsql_fallback_replicator.cli.admin_tables import run_snapshot
from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import checkpoint, fragments, init_record
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.source.retention import CheckpointOutOfRetention
from dsql_fallback_replicator.source.shard_reader import GET_RECORDS_LIMIT

from ..integration.conftest import CDC_STREAM_ID, FakeAws, FakeDsql, FakeSns
from ..integration.test_reassembly import Big
from ..integration.test_run_replication import Stream
from ..unit.cdc_records import change
from .harness import FAST, KINESIS_CREATED, Scenario, order

pytestmark = pytest.mark.integration


class Recording(FakeKinesis):
    """FakeKinesis that remembers which shards were opened and the Limit of every read."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.opened: list[str] = []
        self.limits: list[int] = []

    def get_shard_iterator(self, shard_id: str, position: Any) -> str:
        self.opened.append(shard_id)
        return super().get_shard_iterator(shard_id, position)

    def get_records(self, iterator: str, limit: int) -> Any:
        self.limits.append(limit)
        return super().get_records(iterator, limit)


def snapshot(s: Scenario, table: str = "orders") -> str:
    out = io.StringIO()
    assert run_snapshot(s.cfg, s.services(), tables=f"{s.schema}.{table}", chunk_rows=100, restart=False,
                        out=out, yes=True) == ExitCode.OK, out.getvalue()
    return out.getvalue()


def seed_dsql(s: Scenario, rows: dict[int, int]) -> None:
    s.dsql_sql(f'DELETE FROM "{s.schema}".orders', *(
        f"INSERT INTO \"{s.schema}\".orders (id, qty, note, price) VALUES ({k}, {v}, 'dsql', 1.00)"
        for k, v in rows.items()))


def test_a05_outage_longer_than_the_retention_stops_then_the_baseline_is_rebuilt(scenario: Any) -> None:
    """A5: the target was down for longer than the Kinesis retention period.

    Requirements: 3-7, 8-17(g), 12

    The last commit was 200 hours ago and Kinesis keeps 168: the records after the checkpoint are
    gone, and Kinesis would silently start at the trim horizon. run computes that the oldest
    unapplied record may have expired and stops before reading on, naming the reset and the
    snapshot. The runbook's recovery (reset to the trim horizon, snapshot from DSQL) brings the
    target back to DSQL's state, and run continues from there.
    """
    now = datetime.now(timezone.utc)
    old = (now - timedelta(hours=300)).replace(microsecond=0)
    aws = FakeAws()
    aws.kinesis = replace(aws.kinesis, created_at=old)
    # The first init ran when the stream was young: today init's start check would refuse a cutover_at
    # this old. So init with a recent one, then run with the configuration as it has been all along.
    s: Scenario = scenario(aws=aws, baseline={"cutover_at": (now - timedelta(hours=1)).isoformat()})
    s.cfg = s.cfg.model_copy(update={"baseline": s.cfg.baseline.model_copy(update={"cutover_at": old})})
    # init records the configuration it checked (D4): the record as that first init wrote it, with the
    # configuration run has had all along.
    db = s.db()
    try:
        init_record.record_outcome(db, passed=True, started=False, reset=None, cfg=s.cfg)
    finally:
        db.close()
    kinesis = FakeKinesis(1, created_at=old)
    first = kinesis.put(order(s.schema, 1, 1, 100), arrival=now - timedelta(hours=200))
    kinesis.put(order(s.schema, 2, 2, 110), arrival=now - timedelta(hours=199))
    kinesis.put(order(s.schema, 3, 3, 120), arrival=now - timedelta(hours=198))
    kinesis.put(order(s.schema, 4, 4, 130))
    kinesis.put(order(s.schema, 5, 5, 140))
    db = s.db()
    try:
        checkpoint.ensure_shards(db, kinesis.list_shards())
        db.execute(f"UPDATE {s.meta('checkpoint')} SET sequence_number = %s, last_arrival_at = %s",
                   (first.sequence_number, (now - timedelta(hours=200)).replace(tzinfo=None) if s.mysql
                    else now - timedelta(hours=200)))
        db.commit()
    finally:
        db.close()
    assert kinesis.trim_before(now - timedelta(hours=168)) == 3

    outcome = s.run(kinesis, timeout=5)
    assert isinstance(outcome.error, CheckpointOutOfRetention), outcome
    # The commands are in the commands field (w1-startup, 1b).
    texts = [c.text for c in getattr(outcome.error, "commands", ())]
    assert any("admin checkpoint reset" in t for t in texts) and "dfr admin resync --all" in texts
    assert s.orders() == {}                                   # it did not read on past the gap

    truth = {1: 10, 2: 20, 3: 30, 4: 40, 5: 50, 6: 60}        # DSQL's current rows
    seed_dsql(s, truth)
    out = io.StringIO()
    assert admin_checkpoint.run_reset(s.cfg, s.services(kinesis), shards=[], all_shards=True, to="trim-horizon",
                                      to_timestamp=None, yes=True, acknowledge_stream_replaced=False,
                                      out=out) == ExitCode.OK, out.getvalue()
    snapshot(s)
    outcome = s.run(kinesis, lambda: all(r.sequence_number for r in s.checkpoints().values()))
    assert outcome.ok, outcome.logs[-3000:]
    assert s.orders() == truth                                # older records lose to the snapshot (LWW)


def test_a06_dsql_down_keeps_replicating_from_the_cache(scenario: Any) -> None:
    """A6: the source DSQL is down.

    Requirements: 8-8, 17-6, 17-7

    DSQL refuses connections and GetStream fails. run keeps decoding with the cached catalog (even
    a record with a column the cache does not know, whose catalog refresh fails), applies what
    Kinesis delivers, and only warns: the canary write and the stream check fail without stopping
    anything.
    """
    s: Scenario = scenario()
    dsql = FakeDsql(standin=s.dsql)
    dsql.fail = "connection refused"

    def unreachable(cluster_id: str, stream_id: str) -> Any:
        raise ReplicatorError("cannot read DSQL CDC stream", why="endpoint timeout")

    s.aws.cdc_stream = unreachable  # type: ignore[method-assign]
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=19)
    kinesis.put_many(stream.payloads(15))
    kinesis.put(change(f"{s.schema}.orders", "u", {"id": 500, "qty": 5, "note": "n", "price": "1.00", "placed": None,
                                                    "channel": "web"}, 10_000, tx="tnew", record_id="tnew"))
    expected = {**stream.present(), 500: 5}

    def done() -> bool:
        doc = s.status()
        return s.orders() == expected and doc is not None and doc["stream"]["check_error"] is not None

    outcome = s.run(kinesis, done, dsql=dsql)
    assert outcome.ok, outcome.logs[-3000:]
    assert s.orders() == expected
    assert '"msg": "DSQL catalog refresh failed; using the cached catalog"' in outcome.logs
    assert '"msg": "CDC stream status unavailable; replication continues"' in outcome.logs
    assert '"msg": "canary write failed; replication continues"' in outcome.logs

    # An init re-run during the outage (an upgrade, a config change) fails its DSQL items, yet run starts.
    out = io.StringIO()
    assert run_init(s.cfg, s.services(dsql=dsql), config_label="t.yaml", out=out) != ExitCode.OK
    assert "cannot connect to Aurora DSQL" in out.getvalue()
    kinesis.put(order(s.schema, 501, 1, 20_000))
    outcome = s.run(kinesis, lambda: s.orders().get(501) == 1, dsql=dsql)
    assert outcome.ok, outcome.logs[-3000:]


def test_a07_a_burst_after_dsql_recovers_is_absorbed_by_backpressure(scenario: Any,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """A7: a burst right after DSQL recovers (a week of held-back changes at once).

    Requirements: 8-10, 9-5

    The process memory gauge reads 95% of the budget while a large burst waits in Kinesis: readers
    stop polling (and the watchdog does not count the pause as a stall). At 75% they read with half
    the GetRecords Limit, below 70% with the full Limit. Every record is applied once memory allows.
    """
    level = {"fraction": 0.95}

    def gauge(limit: int) -> MemoryGauge:
        return MemoryGauge(limit, sampler=lambda: int(limit * level["fraction"]), min_interval=0)

    monkeypatch.setattr(replication_mod, "MemoryGauge", gauge)
    s: Scenario = scenario()
    cfg = s.cfg.model_copy(update={"concurrency": s.cfg.concurrency.model_copy(update={"watchdog_seconds": 3})})
    kinesis = Recording(2, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=23)
    kinesis.put_many(stream.payloads(400, keys=200), rng=random.Random(5))
    phase: dict[str, Any] = {"n": 0, "at": time.monotonic()}

    def done() -> bool:
        if phase["n"] == 0 and time.monotonic() - phase["at"] > 2.5:
            phase["paused_reads"] = len(kinesis.limits)
            phase["paused_rows"] = len(s.orders())
            level["fraction"] = 0.75
            phase.update(n=1, at=time.monotonic())
        elif phase["n"] == 1 and kinesis.limits:
            level["fraction"] = 0.10
            phase.update(n=2, slow=list(kinesis.limits))
            kinesis.put_many(stream.payloads(50, keys=200), rng=random.Random(6))
        elif phase["n"] == 2:
            return s.orders() == stream.present()
        return False

    outcome = s.run(kinesis, done, cfg=cfg, timeout=40)
    assert outcome.ok, outcome.logs[-3000:]
    assert phase["paused_reads"] == 0 and phase["paused_rows"] == 0
    assert set(phase["slow"]) == {GET_RECORDS_LIMIT // 2}
    assert GET_RECORDS_LIMIT in kinesis.limits[len(phase["slow"]):]
    assert '"msg": "progress stalled' not in outcome.logs
    assert s.orders() == stream.present()


def test_a08_impaired_cdc_stream_warns_and_replication_continues(scenario: Any) -> None:
    """A8: the CDC stream is IMPAIRED.

    Requirements: 8-8

    GetStream reports IMPAIRED with statusReason.error. run logs a warning with that error, the
    verdict turns DEGRADED (stream_impaired), and records keep being applied: DSQL retries the
    failing delivery by itself.
    """
    s: Scenario = scenario()
    s.aws.cdc = replace(s.aws.cdc, status="IMPAIRED", error="KINESIS_THROUGHPUT_EXCEEDED")
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=29)
    kinesis.put_many(stream.payloads(15))
    outcome = s.run(kinesis, lambda: s.orders() == stream.present() and "stream_impaired" in s.reasons())
    assert outcome.ok, outcome.logs[-3000:]
    # A log line has its ts and logger before the event's fields (wave 1a's logs.py): read it as JSON.
    impaired = [json.loads(line) for line in outcome.logs.splitlines()
                if '"msg": "CDC stream is IMPAIRED: DSQL retries the failing record"' in line]
    assert impaired and impaired[0]["error"] == "KINESIS_THROUGHPUT_EXCEEDED"


def test_a09_failed_cdc_stream_is_drained_then_run_stops(scenario: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """A9: the CDC stream is FAILED.

    Requirements: 8-8, 8-17(f), 12

    run applies everything Kinesis still holds, then stops with exit code 2 (systemd does not
    restart it, nor count it as a crash) and says that a new CDC stream and a resync are needed.
    SNS gets the failure.
    """
    monkeypatch.setattr(worker_mod, "CAUGHT_UP_INTERVAL_SECONDS", 0.1)
    s: Scenario = scenario()
    s.aws.cdc = replace(s.aws.cdc, status="FAILED", error="KINESIS_STREAM_NOT_FOUND")
    kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=31)
    kinesis.put_many(stream.payloads(30), rng=random.Random(7))
    sns = FakeSns()
    outcome = s.run(kinesis, timeout=30, sns=sns)
    assert isinstance(outcome.error, ReplicatorError) and outcome.error.exit_code == ExitCode.CONFIG_ERROR, outcome
    assert "every record it delivered has been applied" in outcome.error.what
    assert "create a new CDC stream" in (outcome.error.action or "") and "admin resync --all " in \
        outcome.error.action
    assert s.orders() == stream.present()
    assert f"dfr {CDC_STREAM_ID}: CDC stream FAILED" in [subject for subject, _ in sns.messages]


def test_a10_kinesis_throttling_and_errors_back_off(scenario: Any) -> None:
    """A10: Kinesis throttles reads (ProvisionedThroughputExceeded) or fails for a while.

    Requirements: 3-8

    Throttled and failed GetShardIterator/GetRecords calls are retried with jittered backoff;
    nothing stops and every record is applied.
    """
    s: Scenario = scenario()
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=37)
    kinesis.put_many(stream.payloads(15))
    kinesis.throttle(2)
    phase = {"n": 0}

    def done() -> bool:
        if phase["n"] == 0 and s.orders() == stream.present():
            kinesis.fail(2)
            kinesis.put_many(stream.payloads(15))
            phase["n"] = 1
        return phase["n"] == 1 and s.orders() == stream.present()

    outcome = s.run(kinesis, done)
    assert outcome.ok, outcome.logs[-3000:]
    assert kinesis._throttles == 0 and kinesis._failures == 0       # every injected error was hit
    assert s.orders() == stream.present()


def test_a11_resharding_finishes_parents_first_and_records_the_lineage(scenario: Any) -> None:
    """A11: Kinesis resharding (a split before run, a merge while it runs).

    Requirements: 3-4, 3-5, 7-9

    Children start only after their parents are fully consumed, new shards are found while
    running, and the checkpoint rows keep each child's parents. After a restart the closed
    shards are not read again.
    """
    s: Scenario = scenario()
    kinesis = Recording(2, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=41)
    left, right = kinesis.shard_ids
    for payload in stream.payloads(20, keys=8):
        kinesis.put(payload, left)
    first, second = kinesis.split(left)
    kinesis.put_many(stream.payloads(20, keys=8), rng=random.Random(8))
    phase: dict[str, Any] = {"n": 0}

    def done() -> bool:
        if phase["n"] == 0 and s.orders() == stream.present():
            phase["merged"] = kinesis.merge(second, right)
            kinesis.put_many(stream.payloads(20, keys=8), rng=random.Random(9))
            phase["n"] = 1
        elif phase["n"] == 1:
            rows = s.checkpoints()
            return s.orders() == stream.present() and rows.get(phase["merged"]) is not None \
                and rows[phase["merged"]].sequence_number is not None
        return False

    outcome = s.run(kinesis, done, timeout=40)
    assert outcome.ok, outcome.logs[-3000:]
    rows = s.checkpoints()
    merged = phase["merged"]
    assert rows[left].closed and rows[second].closed and rows[right].closed
    assert rows[first].parent_shard_ids == (left,) and rows[second].parent_shard_ids == (left,)
    assert set(rows[merged].parent_shard_ids) == {second, right}
    assert '"msg": "new shards"' in outcome.logs

    kinesis.opened.clear()
    kinesis.put_many(stream.payloads(5, keys=8), rng=random.Random(10))
    outcome = s.run(kinesis, lambda: s.orders() == stream.present())
    assert outcome.ok, outcome.logs[-3000:]
    assert not {left, second, right} & set(kinesis.opened), kinesis.opened


def test_a12_expired_iterators_are_issued_again_from_the_last_record(scenario: Any) -> None:
    """A12: shard iterators expire.

    Requirements: 3-6

    Every iterator expires after one read, and once all of them are dropped at once. run asks for
    a new iterator after the last record it read: nothing is skipped and nothing is counted twice.
    """
    s: Scenario = scenario(concurrency={"batch_rows": 3})
    kinesis = FakeKinesis(2, created_at=KINESIS_CREATED, max_bytes_per_call=1500)
    kinesis.expire_iterator_after(1)
    stream = Stream(s.schema, seed=43)
    kinesis.put_many(stream.payloads(30), rng=random.Random(11))
    phase = {"n": 0}

    def done() -> bool:
        if phase["n"] == 0 and s.orders() == stream.present():
            kinesis.expire_iterators()
            kinesis.put_many(stream.payloads(30), rng=random.Random(12))
            phase["n"] = 1
        return phase["n"] == 1 and s.orders() == stream.present()

    outcome = s.run(kinesis, done)
    assert outcome.ok, outcome.logs[-3000:]
    assert kinesis.calls["get_shard_iterator"] > 10
    assert s.count("tx_ledger", "status <> 'complete' OR received_count <> total_records") == 0


def buffered(s: Scenario, chunk: str) -> list[int]:
    return sorted(int(r[0]) for r in s.rows(f"SELECT idx FROM {s.meta('fragment_buffer')} WHERE chunk_id = %s",
                                            (chunk,)))


def test_a17_incomplete_chunked_record_waits_rejoins_or_times_out(scenario: Any) -> None:
    """A17: a chunked record's fragments do not all arrive.

    Requirements: 4-5, 4-6

    The fragments that arrived survive a restart; when the missing one is delivered again later
    the record is put together and applied. A record whose fragments are still missing a day of
    stream time after it arrived is logged and dead-lettered (fragment_timeout).
    """
    s: Scenario = scenario()
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    joined = Big(s.schema, "c-join", 1000, tx="tjoin")
    kinesis.put(joined.main)
    kinesis.put(joined.fragments[0])
    kinesis.put(joined.fragments[1])
    kinesis.put(order(s.schema, 1, 1, 100))
    outcome = s.run(kinesis, lambda: buffered(s, "c-join") == [fragments.MAIN_INDEX, 0, 1] and s.orders() == {1: 1})
    assert outcome.ok, outcome.logs[-3000:]
    assert 1000 not in s.orders()

    kinesis.put(joined.fragments[2])               # delivered again, later
    outcome = s.run(kinesis, lambda: s.orders().get(1000) == 41)
    assert outcome.ok and '"msg": "chunked record reassembled"' in outcome.logs, outcome.logs[-3000:]
    assert buffered(s, "c-join") == [fragments.CONSUMED_INDEX]

    now = datetime.now(timezone.utc)
    late = Big(s.schema, "c-late", 2000, tx="tlate")
    waiting = Big(s.schema, "c-wait", 2500, tx="twait")
    kinesis.put(late.main, arrival=now - timedelta(hours=30))
    kinesis.put(late.fragments[0], arrival=now - timedelta(hours=30))
    kinesis.put(waiting.main, arrival=now - timedelta(minutes=20))
    kinesis.put(order(s.schema, 2, 2, 200))          # the stream moved on: a day after one, 20 min after the other
    outcome = s.run(kinesis, lambda: s.count("dlq", "error_class = 'fragment_timeout'") == 1 and
                    '"msg": "chunked record still waiting for fragments"' in log.getvalue(),
                    log_stream=(log := io.StringIO()), job_intervals={**FAST, "fragments": 0.3})
    assert outcome.ok, log.getvalue()[-3000:]
    assert '"msg": "chunked record dead-lettered: fragments missing"' in log.getvalue()
    assert buffered(s, "c-wait") == [fragments.MAIN_INDEX]          # still waiting, not given up
    assert s.scalar(f"SELECT raw_json FROM {s.meta('dlq')} WHERE error_class = 'fragment_timeout'") == \
        late.main.decode()
    assert 2000 not in s.orders() and s.orders()[2] == 2


def test_a18_crc_mismatch_dead_letters_the_record_and_keeps_its_fragments(scenario: Any) -> None:
    """A18: a reassembled record fails its CRC32C check.

    Requirements: 4-4

    The record goes to the DLQ (crc32c_mismatch) and its fragments stay buffered; the records
    around it are applied.
    """
    s: Scenario = scenario()
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    bad = Big(s.schema, "c-crc", 3000, corrupt=True, tx="tcrc")
    kinesis.put(order(s.schema, 1, 1, 100))
    kinesis.put(bad.main)
    for piece in bad.fragments:
        kinesis.put(piece)
    kinesis.put(order(s.schema, 2, 2, 200))
    outcome = s.run(kinesis, lambda: s.count("dlq") == 1 and s.orders() == {1: 1, 2: 2})
    assert outcome.ok, outcome.logs[-3000:]
    assert s.count("dlq", "error_code = 'crc32c_mismatch' AND error_class = 'permanent'") == 1
    assert buffered(s, "c-crc") == [0, 1, 2]
    assert 3000 not in s.orders()


def test_a19_dsql_ddl_is_picked_up_from_the_catalog(scenario: Any) -> None:
    """A19: a DSQL table gains a column and loses another.

    Requirements: 6-9, 6-10, 17-8, 17-9

    Records with a column the cached catalog does not know make run re-read the DSQL catalog at
    once; with the column added on the target too, its values are applied. After DSQL drops a
    column, records no longer carry it: updates keep the target's value and inserts get NULL.
    """
    s: Scenario = scenario()
    s.dsql_sql(f'ALTER TABLE "{s.schema}".orders ADD COLUMN channel text')
    s.sql(f"ALTER TABLE {s.q()} ADD COLUMN channel {'VARCHAR(20)' if s.mysql else 'text'}")
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    table = f"{s.schema}.orders"
    row = {"id": 1, "qty": 1, "note": "first", "price": "1.00", "placed": None}
    kinesis.put(change(table, "c", {**row, "channel": "web"}, 100, tx="t1", record_id="t1"))
    phase = {"n": 0}

    def channels() -> dict[int, Any]:
        return dict(s.rows(f"SELECT id, channel FROM {s.q()}"))

    def done() -> bool:
        if phase["n"] == 0 and channels() == {1: "web"}:
            s.dsql_sql(f'ALTER TABLE "{s.schema}".orders DROP COLUMN note')
            without_note = {k: v for k, v in row.items() if k != "note"}
            kinesis.put(change(table, "u", {**without_note, "qty": 2, "channel": "app"}, 200, tx="t2", record_id="t2"))
            kinesis.put(change(table, "c", {**without_note, "id": 2, "channel": "app"}, 210, tx="t3", record_id="t3"))
            phase["n"] = 1
        return phase["n"] == 1 and s.orders() == {1: 2, 2: 1}

    outcome = s.run(kinesis, done)
    assert outcome.ok, outcome.logs[-3000:]
    assert '"msg": "catalog changed"' in outcome.logs
    assert dict(s.rows(f"SELECT id, note FROM {s.q()}")) == {1: "first", 2: None}
    assert channels() == {1: "app", 2: "app"}
    assert s.count("dlq") == 0


def test_a27_large_records_are_applied_alone_under_the_byte_limit(scenario: Any,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    """A27: many records close to the 10 MiB Kinesis limit arrive back to back.

    Requirements: 9-3-1, 9-5

    concurrency.batch_bytes caps a batch; a record larger than the cap is applied alone in a batch
    of its own instead of being split or rejected. (Records of 1.5 MiB against a 1 MiB cap stand in
    for 9 MiB against the 16 MiB default.) Small records around them are still batched together.
    """
    big_rows: list[int] = []
    real_apply = Applier.apply
    big_keys = {str(900 + i) for i in range(12)}

    def recording_apply(self: Applier, batch: Any) -> Any:
        big_rows.append(sum(1 for r in batch.rows if r.pk in big_keys))
        return real_apply(self, batch)

    monkeypatch.setattr(Applier, "apply", recording_apply)
    s: Scenario = scenario(concurrency={"batch_bytes": 1024 * 1024})
    if s.mysql:
        s.sql(f"ALTER TABLE {s.q()} MODIFY note LONGTEXT")
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    large = "x" * (1536 * 1024)
    expected: dict[int, int] = {}
    for i in range(12):
        kinesis.put(order(s.schema, 900 + i, i, 1000 + i, note=large))
        expected[900 + i] = i
        for j in range(3):
            kinesis.put(order(s.schema, i * 10 + j, j, 1000 + i))
            expected[i * 10 + j] = j
    outcome = s.run(kinesis, lambda: s.orders() == expected, timeout=60)
    assert outcome.ok, outcome.logs[-3000:]
    assert max(big_rows) == 1 and sum(big_rows) == 12
    assert {int(k): int(v) for k, v in s.rows(f"SELECT id, length(note) FROM {s.q()} WHERE id >= 900")} == \
        {900 + i: len(large) for i in range(12)}


def test_a29_a_replaced_kinesis_stream_is_refused_until_acknowledged(scenario: Any) -> None:
    """A29: the Kinesis stream was deleted and created again under the same name.

    Requirements: 7-13

    The ARN is the same but the creation time is not. run refuses to start ("stream replaced")
    instead of reading the new stream from checkpoints of the old one. The operator acknowledges
    with ``admin checkpoint reset --all --accept-stream-replaced`` and fills the gap with a
    snapshot; run then applies the new stream.
    """
    s: Scenario = scenario()
    old = FakeKinesis(1, created_at=KINESIS_CREATED)
    old.put(order(s.schema, 1, 1, 100))
    assert s.run(old, lambda: s.orders() == {1: 1}).ok

    recreated = KINESIS_CREATED + timedelta(minutes=30)
    s.aws.kinesis = replace(s.aws.kinesis, created_at=recreated)
    new = FakeKinesis(1, created_at=recreated)
    new.put(order(s.schema, 3, 3, 2_000_000_000_000_000_000))
    outcome = s.run(new, timeout=5)
    assert isinstance(outcome.error, ReplicatorError), outcome
    assert outcome.error.what == "the CDC or Kinesis stream was replaced since init"
    assert s.orders() == {1: 1}

    out = io.StringIO()
    assert admin_checkpoint.run_reset(s.cfg, s.services(new), shards=[], all_shards=True, to="trim-horizon",
                                      to_timestamp=None, yes=True, acknowledge_stream_replaced=True,
                                      out=out) == ExitCode.OK, out.getvalue()
    seed_dsql(s, {1: 1, 2: 2})                    # what DSQL holds; row 2 changed during the gap
    snapshot(s)
    outcome = s.run(new, lambda: s.orders() == {1: 1, 2: 2, 3: 3})
    assert outcome.ok, outcome.logs[-3000:]


def test_a44_a_configuration_for_another_dsql_cluster_is_refused(scenario: Any) -> None:
    """A44: the configuration points to a different DSQL cluster.

    Requirements: 17-11-3

    The cached catalog (and the recorded stream identity) belong to the cluster init saw. run
    refuses to start before applying anything.
    """
    s: Scenario = scenario()
    other = s.cfg.model_copy(update={"source": s.cfg.source.model_copy(update={"cluster_id": "zzzzotherclusterzzzz"})})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(order(s.schema, 1, 1, 100))
    outcome = s.run(kinesis, cfg=other, timeout=5)
    assert isinstance(outcome.error, ReplicatorError), outcome
    assert "cluster" in f"{outcome.error.what} {outcome.error.why}", outcome.error
    assert s.orders() == {}


def test_a47_a_new_dsql_table_degrades_until_it_is_added(scenario: Any) -> None:
    """A47: after the cut over the application creates a new table in DSQL.

    Requirements: 17-11-4

    Records of a table the target does not have are counted, not applied, and the verdict turns
    DEGRADED (unmapped_new: a rollback would lose them). The runbook's fix: create the table on the
    target, ``admin mapping refresh``, ``admin resync`` for the rows so far. The running run picks
    up the mapping by itself and applies the table's later changes.
    """
    s: Scenario = scenario()
    s.dsql_sql(f'CREATE TABLE "{s.schema}".events (id bigint PRIMARY KEY, body text)',
               f"INSERT INTO \"{s.schema}\".events VALUES (1, 'one')")
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    table = f"{s.schema}.events"
    kinesis.put(change(table, "c", {"id": 1, "body": "one"}, 100, tx="e1", record_id="e1"))
    kinesis.put(order(s.schema, 1, 1, 100))
    phase: dict[str, Any] = {"n": 0}

    def events() -> dict[int, str]:
        return dict(s.rows(f"SELECT id, body FROM {s.q('events')}"))

    def done() -> bool:
        if phase["n"] == 0 and "unmapped_new" in s.reasons():
            phase["reason"] = next(r for r in s.status()["verdict"]["reasons"] if r["code"] == "unmapped_new")
            s.sql(f"CREATE TABLE {s.q('events')} (id BIGINT PRIMARY KEY, body TEXT)")
            out = io.StringIO()
            assert admin_mapping.run_refresh(s.cfg, s.services(), out=out) == ExitCode.OK, out.getvalue()
            phase["refresh"] = out.getvalue()
            snapshot(s, "events")
            phase["n"] = 1
        elif phase["n"] == 1 and events() == {1: "one"}:
            kinesis.put(change(table, "u", {"id": 1, "body": "uno"}, 2_000_000_000_000_000_000, tx="e2",
                               record_id="e2"))
            phase["n"] = 2
        return phase["n"] == 2 and events() == {1: "uno"}

    outcome = s.run(kinesis, done, timeout=40, job_intervals={**FAST, "catalog": 0.5})
    assert outcome.ok, (phase, outcome.logs[-3000:])
    assert "rollback would lose" in phase["reason"]["message"], phase["reason"]
    # The refresh lists the table, unless run's own catalog job (every 0.5 s here) saw the new
    # target table first; either way the table is mapped now.
    # (the default screen then says "nothing changed"; "· 0 new" is the --verbose screen's).
    assert (table in phase["refresh"] or "· 0 new" in phase["refresh"]
            or "nothing changed" in phase["refresh"]), phase["refresh"]
    assert "unmapped_new" not in s.reasons()


def test_a48_init_requires_the_forward_cdc_declaration(scenario: Any) -> None:
    """A48: the replicator is started while the forward CDC (Aurora to DSQL) may still be running.

    Requirements: 2-4-3

    The replicator cannot see the forward CDC. The first ``init`` fails unless the operator declares
    ``--confirm-migration-complete``, and run does not start on a target whose init has not passed (D47).
    With the declaration init succeeds and run can start.
    """
    s: Scenario = scenario(init=False)
    out = io.StringIO()
    assert run_init(s.cfg, s.services(), config_label="t.yaml", out=out) != ExitCode.OK
    assert "--confirm-migration-complete" in out.getvalue(), out.getvalue()
    outcome = s.run(FakeKinesis(1, created_at=KINESIS_CREATED), timeout=5)
    assert isinstance(outcome.error, ReplicatorError), outcome
    # The failed init wrote nothing (S14, R3): not even _dfr_meta, so run refuses on that.
    assert outcome.error.what == "_dfr_meta does not exist on the target", outcome.error
    out = io.StringIO()
    assert run_init(s.cfg, s.services(), config_label="t.yaml", out=out,
                    options=InitOptions(forward_cdc_stopped=True)) == ExitCode.OK, out.getvalue()
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(order(s.schema, 1, 1, 100))
    assert s.run(kinesis, lambda: s.orders() == {1: 1}).ok
