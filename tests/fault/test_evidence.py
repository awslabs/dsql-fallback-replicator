# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Appendix A, failures only the evidence can show: broken observation paths, a lost record, a
silent stall, and values that differ from DSQL."""

from __future__ import annotations

import io
import json
import time
from typing import Any

import pytest

from dsql_fallback_replicator.cli import admin_checkpoint
from dsql_fallback_replicator.cli.admin_tables import run_snapshot
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import verify_log
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.supervisor.verify import ContinuousVerifier

from ..integration.conftest import FakeCloudWatch, FakeDsql, FakeSns
from ..integration.test_supervisor_run import canary_payload, installed_long_ago
from .harness import FAST, KINESIS_CREATED, Scenario, order

pytestmark = pytest.mark.integration


class BrokenSns(FakeSns):
    def __init__(self) -> None:
        super().__init__()
        self.attempts = 0

    def publish(self, subject: str, message: str) -> None:
        self.attempts += 1
        raise RuntimeError("sns unavailable")


def test_a30_cloudwatch_and_sns_outages_never_block_replication(scenario: Any) -> None:
    """A30: CloudWatch and SNS fail.

    Requirements: 8-16

    Every PutMetricData and Publish call fails, including the notification for a verdict change
    (READY, then a dead letter makes run DEGRADED). Replication carries on; the failures are
    counted and logged on their own path.
    """
    s: Scenario = scenario()
    installed_long_ago(s.target)              # table warnings no longer degrade: run can be READY
    s.sql(f"ALTER TABLE {s.q()} ADD CONSTRAINT qty_rule CHECK (qty >= 0)")
    cloudwatch, sns = FakeCloudWatch(), BrokenSns()
    cloudwatch.fail = True
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    dsql = FakeDsql(on_write=lambda seq, moment: kinesis.put(canary_payload(seq, moment)), standin=s.dsql)
    for pk in range(1, 6):
        kinesis.put(order(s.schema, pk, pk, 100 + pk))
    expected = {pk: pk for pk in range(1, 6)}
    phase = {"n": 0}

    def done() -> bool:
        doc = s.status()
        if phase["n"] == 0 and doc is not None and doc["verdict"]["state"] == "READY":
            kinesis.put(order(s.schema, 6, -1, 200))          # one dead letter: DEGRADED, notified
            phase["n"] = 1
        return phase["n"] == 1 and s.orders() == expected and "dlq_pending" in s.reasons() and sns.attempts > 0

    log = io.StringIO()
    outcome = s.run(kinesis, done, cloudwatch=cloudwatch, sns=sns, dsql=dsql, log_stream=log, log_level="DEBUG",
                    timeout=40)
    assert outcome.ok, log.getvalue()[-3000:]
    assert phase["n"] == 1 and sns.attempts > 0
    assert s.orders() == expected
    assert '"msg": "metrics publish failed"' in log.getvalue()
    assert '"msg": "SNS notification failed"' in log.getvalue()


def test_a32_a_lost_record_is_detected_and_replayed_from_kinesis(scenario: Any) -> None:
    """A32: a record is lost (by Kinesis or by a replicator bug).

    Requirements: 19-3, 19-9, 19-16, 12-6

    A transaction of three records is applied without its middle one (the checkpoint skipped it).
    Once stream time passes evidence.ledger_open_timeout_seconds the ledger marks the transaction
    incomplete: the verdict is BROKEN (incomplete_tx) and the IncompleteTransactions metric is 1.
    ``admin checkpoint replay`` reads the range from Kinesis again, applies the missing record
    (LWW skips the others) and completes the transaction.
    """
    s: Scenario = scenario()
    cfg = s.cfg.model_copy(update={"evidence": s.cfg.evidence.model_copy(update={"ledger_open_timeout_seconds": 1})})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    shard = kinesis.shard_ids[0]
    first = kinesis.put(order(s.schema, 1, 1, 100, tx="big", total=3))
    assert s.run(kinesis, lambda: s.orders() == {1: 1}, cfg=cfg).ok
    lost = kinesis.put(order(s.schema, 2, 2, 100, tx="big", total=3))
    s.sql(f"UPDATE {s.meta('checkpoint')} SET sequence_number = %s", params=(lost.sequence_number,))  # the bug
    time.sleep(1.2)
    last = kinesis.put(order(s.schema, 3, 3, 100, tx="big", total=3))
    cloudwatch = FakeCloudWatch()
    outcome = s.run(kinesis, lambda: "incomplete_tx" in s.reasons() and cloudwatch.latest("IncompleteTransactions"),
                    cfg=cfg, cloudwatch=cloudwatch, job_intervals={**FAST, "ledger": 0.3})
    assert outcome.ok, outcome.logs[-3000:]
    assert s.orders() == {1: 1, 3: 3}
    assert s.scalar(f"SELECT status FROM {s.meta('tx_ledger')} WHERE tx_id = 'big'") == "incomplete"
    assert cloudwatch.latest("IncompleteTransactions") == 1.0

    out = io.StringIO()
    assert admin_checkpoint.run_replay(cfg, s.services(kinesis), shard=shard, from_seq=first.sequence_number,
                                       to_seq=last.sequence_number, table=None, pk=[], since=None, out=out,
                                       as_json=True) == ExitCode.OK
    report = json.loads(out.getvalue())
    assert (report["read"], report["applied"], report["lww_skipped"]) == (3, 1, 2), report
    assert s.orders() == {1: 1, 2: 2, 3: 3}
    assert s.scalar(f"SELECT status FROM {s.meta('tx_ledger')} WHERE tx_id = 'big'") == "complete"


def test_a33_a_silent_stall_is_caught_by_the_canary(scenario: Any) -> None:
    """A33: replication stops silently (no records arrive, yet nothing reports an error).

    Requirements: 19-7

    The canary keeps writing to DSQL but its CDC records stop reaching Kinesis. Kinesis and the
    target look healthy; after evidence.canary_stall_seconds the verdict is BROKEN
    (canary_stalled) and CanaryStalled is 1. When delivery resumes the reason clears.
    """
    s: Scenario = scenario()
    cfg = s.cfg.model_copy(update={"evidence": s.cfg.evidence.model_copy(update={"canary_stall_seconds": 2})})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    flowing = {"on": True}

    def deliver(seq: int, moment: Any) -> None:
        if flowing["on"]:
            kinesis.put(canary_payload(seq, moment))

    dsql = FakeDsql(on_write=deliver, standin=s.dsql)
    cloudwatch = FakeCloudWatch()
    phase: dict[str, Any] = {"n": 0}

    def done() -> bool:
        reasons = s.reasons()
        if phase["n"] == 0 and (s.scalar(f"SELECT seq FROM {s.meta('canary')} WHERE id = 1") or 0) >= 2:
            flowing["on"] = False
            phase["n"] = 1
        elif phase["n"] == 1 and "canary_stalled" in reasons and cloudwatch.latest("CanaryStalled") == 1.0:
            phase["broken"] = s.status()["verdict"]["state"]
            flowing["on"] = True
            phase["n"] = 2
        elif phase["n"] == 2:
            return "canary_stalled" not in reasons and cloudwatch.latest("CanaryStalled") == 0.0
        return False

    outcome = s.run(done=done, cfg=cfg, timeout=40, services=s.services(kinesis, dsql=dsql, cloudwatch=cloudwatch))
    assert outcome.ok, (phase, outcome.logs[-3000:])
    assert phase["broken"] == "BROKEN"


def test_a34_values_that_differ_from_dsql_are_reported(scenario: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """A34: a target value differs from DSQL (a conversion bug, a manual write).

    Requirements: 19-13

    Continuous verification compares checksums of every table in chunks. A row changed on the
    target behind the replicator's back is found: once the re-check (D94) shows replication did not
    touch it since, the verify log records the mismatch with its key, the verdict is DEGRADED
    (verify_mismatch), and replication keeps applying. Once the row is right again, the next round
    clears the mismatch.
    """
    # The re-check's minutes, shortened; the verifier runs in run's process here (isolation: thread).
    monkeypatch.setattr(ContinuousVerifier, "RECHECK_DELAY_SECONDS", 1.0)
    monkeypatch.setattr(ContinuousVerifier, "RECHECK_POLL_SECONDS", 0.1)
    s: Scenario = scenario()
    assert s.cfg.verify.isolation == "thread"
    cfg = s.cfg.model_copy(update={"verify": s.cfg.verify.model_copy(update={"interval_seconds": 1})})
    s.dsql_sql(*(f"INSERT INTO \"{s.schema}\".orders (id, qty, note, price) VALUES ({i}, {i}, 'n', 1.00)"
                 for i in range(1, 6)))
    out = io.StringIO()
    assert run_snapshot(cfg, s.services(), tables=f"{s.schema}.orders", chunk_rows=100, restart=False,
                        out=out, yes=True) == ExitCode.OK, out.getvalue()
    s.sql(f"UPDATE {s.q()} SET qty = 999 WHERE id = 3")           # behind the replicator's back
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    dsql = FakeDsql(on_write=lambda seq, moment: kinesis.put(canary_payload(seq, moment)), standin=s.dsql)
    table = f"{s.schema}.orders"
    phase: dict[str, Any] = {"n": 0}

    def entry() -> Any:
        db = s.db()
        try:
            return verify_log.entries(db).get(table)
        finally:
            db.close()

    def done() -> bool:
        current = entry()
        if phase["n"] == 0 and current is not None and current.mismatching and "verify_mismatch" in s.reasons():
            phase["detail"] = current.mismatch_detail
            ts = time.time_ns()
            s.dsql_sql(f"INSERT INTO \"{s.schema}\".orders (id, qty, note, price) VALUES (6, 6, 'tx{ts}-6', 1.00)")
            kinesis.put(order(s.schema, 6, 6, ts))                     # replication keeps going
            s.sql(f"UPDATE {s.q()} SET qty = 3 WHERE id = 3")           # the row is right again
            phase["n"] = 1
        elif phase["n"] == 1:
            return 6 in s.orders() and current is not None and not current.mismatching
        return False

    outcome = s.run(kinesis, done, cfg=cfg, dsql=dsql, timeout=60)
    assert outcome.ok, (phase, outcome.logs[-3000:])
    assert "3" in json.dumps(phase["detail"]), phase["detail"]
