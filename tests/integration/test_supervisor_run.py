# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The supervisor inside ``run`` (task 8): canary, status_cache and verdict, CloudWatch and SNS,
CDC stream failure, shard discovery, the watchdog, init's canary table."""

from __future__ import annotations

import io
import json
import random
import threading
import time
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.apply import worker as worker_mod
from dsql_fallback_replicator.cli import status_cmd
from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.cli.run_cmd import run_replicator
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.runnable import HOST_CONFIG
from dsql_fallback_replicator.meta import cutback_log
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.supervisor import canary

from ..unit.cdc_records import change
from .apply_env import apply_env
from .conftest import (
    CDC_STREAM_ID,
    KINESIS_CREATED,
    DbTarget,
    FakeAws,
    FakeCloudWatch,
    FakeDsql,
    FakeSns,
    make_services,
    mark_verified,
    new_standin,
    open_db,
    with_cutover,
)
from .test_run_replication import Stream, drop, prepare, target_state

pytestmark = pytest.mark.integration

FAST = {"canary": 0.2, "status": 0.3, "stream": 0.3, "shards": 0.3}


def canary_payload(seq: int, moment: datetime) -> bytes:
    micros = int(moment.timestamp() * 1_000_000)
    return change("dfr._dfr_canary", "u", {"id": 1, "seq": seq, "written_at": micros}, micros * 1000,
                  tx=f"canary{seq}", record_id=f"canary{seq}")


def run_with(cfg: ReplicatorConfig, services: Services, done: Callable[[], bool], *,
             timeout: float = 30.0) -> tuple[Optional[int], Optional[BaseException], str]:
    log_stream = io.StringIO()
    stop = threading.Event()
    outcome: dict[str, Any] = {}

    def body() -> None:
        try:
            outcome["code"] = run_replicator(cfg, services, stop=stop, log=configure_logging("INFO", log_stream),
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
    thread.join(40)
    assert not thread.is_alive(), "run did not stop"
    return outcome.get("code"), outcome.get("error"), log_stream.getvalue()


def status_doc(target: DbTarget) -> Optional[dict[str, Any]]:
    db = open_db(target)
    try:
        row = db.fetchone(f"SELECT value_json FROM {db.dialect.meta('status_cache')} WHERE cache_key = 'run'")
        db.rollback()
        return json.loads(row[0]) if row else None
    finally:
        db.close()


def canary_row(target: DbTarget) -> Optional[tuple[Any, ...]]:
    db = open_db(target)
    try:
        row = db.fetchone(f"SELECT seq, written_at, applied_at FROM {db.dialect.meta('canary')}")
        db.rollback()
        return row
    finally:
        db.close()


def installed_long_ago(target: DbTarget, *, verified: bool = True) -> None:
    """A fallback set up 40 days ago and looked after since: table warnings degrade only in the
    first month, and a table still not verified a day after the first init is verify_stale
    (``verified``: every table matched)."""
    db = open_db(target)
    try:
        d = db.dialect
        interval = "INTERVAL 40 DAY" if d.is_mysql else "interval '40 days'"
        db.execute(f"UPDATE {d.meta('meta_version')} SET installed_at = installed_at - {interval}")
        db.commit()
        cutback_log.record(db, cutback_log.DRY_RUN, {})     # rehearsed recently: no dry-run reminder (18-17)
    finally:
        db.close()
    if verified:
        mark_verified(target)


def test_canary_status_metrics_and_notifications(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
        dsql = FakeDsql(on_write=lambda seq, moment: kinesis.put(canary_payload(seq, moment)))
        cloudwatch, sns = FakeCloudWatch(), FakeSns()
        stream = Stream(schema, seed=41)
        kinesis.put_many(stream.payloads(20), rng=random.Random(5))
        services = make_services(target, kinesis=kinesis, dsql=dsql, cloudwatch=cloudwatch, sns=sns,
                                 job_intervals=FAST)
        installed_long_ago(target)      # table warnings degrade only in the first month
        seen: dict[str, Any] = {}

        def done() -> bool:
            doc = status_doc(target)
            if doc is None:
                return False
            if "ready" not in seen:
                row = canary_row(target)
                if (doc["verdict"]["state"] == "READY" and row and row[0] >= 3
                        and doc["lag"]["canary_seconds"] is not None):
                    seen["ready"] = doc
                    kinesis.put(b"{broken", kinesis.shard_ids[0])      # one dead letter: DEGRADED (dlq_pending)
                return False
            if doc["verdict"]["state"] == "DEGRADED":
                seen["degraded"] = doc
            return "degraded" in seen and any("DEGRADED" in s for s, _ in sns.messages)

        code, error, logs = run_with(cfg, services, done)
        assert error is None and code == ExitCode.OK, logs
        ready = seen["ready"]
        assert target_state(target, schema) == stream.present()
        assert ready["lag"]["canary_stalled"] is False and ready["lag"]["canary_writer_ok"] is True
        assert ready["invariants"]["record_balance_ok"] is True and ready["stream"]["status"] == "ACTIVE"
        assert ready["shards"] == {"total": 2, "active": 2, "closed": 0}
        assert ready["headroom"]["seconds"] > 0 and ready["retention"]["hours"] == 168
        degraded = seen["degraded"]
        assert [r["code"] for r in degraded["verdict"]["reasons"]] == ["dlq_pending"]
        assert cloudwatch.latest("Alive") == 1.0 and cloudwatch.latest("RecordBalance") == 0.0
        assert cloudwatch.latest("CanaryLagSeconds") is not None and cloudwatch.latest("DlqPending") == 1.0
        assert cloudwatch.calls[0][0] == "DsqlFallbackReplicator"
        assert all(d["Dimensions"] == [{"Name": "CdcStream", "Value": CDC_STREAM_ID}] for d in cloudwatch.calls[0][1])
        assert '"msg": "alive"' in logs and '"msg": "verdict"' in logs
    finally:
        drop(target, schema)


def test_tables_never_verified_degrade_runs_verdict_long_after_init_with_verification_off(target: DbTarget) -> None:
    """With verify.enabled: false no round ever starts, so the grace counted from nothing: run's
    verdict (its metrics and SNS) and status said READY a month after the first init, while
    rollback --apply refuses every table that never matched DSQL."""
    schema, cfg = prepare(target, verify={"enabled": False})
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        dsql = FakeDsql(on_write=lambda seq, moment: kinesis.put(canary_payload(seq, moment)))
        stream = Stream(schema, seed=53)
        kinesis.put_many(stream.payloads(10), rng=random.Random(9))
        services = make_services(target, kinesis=kinesis, dsql=dsql, job_intervals=FAST)
        installed_long_ago(target, verified=False)

        def codes() -> list[str]:
            doc = status_doc(target)
            return [r["code"] for r in doc["verdict"]["reasons"]] if doc is not None else ["none yet"]

        code, error, logs = run_with(cfg, services, lambda: codes() == ["verify_stale"])
        assert error is None and code == ExitCode.OK, logs
        doc = status_doc(target)
        assert doc is not None and doc["verdict"]["state"] == "DEGRADED", doc and doc["verdict"]
        [reason] = doc["verdict"]["reasons"]
        tables = doc["verify"]["tables"]
        assert reason["message"].startswith(f"{tables} {'table' if tables == 1 else 'tables'} not verified yet "
                                            "(first init 40d")
        assert reason["message"].endswith("; continuous verification is off")
    finally:
        drop(target, schema)


def _rehearsals(target: DbTarget, *rows: tuple[str, int]) -> None:
    """cutback_log holds only ``rows``: (kind, days ago), each finished that long ago (and an hour:
    the database's clock may be a little ahead of this one)."""
    db = open_db(target)
    try:
        d = db.dialect
        db.execute(f"DELETE FROM {d.meta('cutback_log')}")
        db.commit()
        for kind, days in rows:
            entry = cutback_log.record(db, kind, {})
            hours = days * 24 + 1
            interval = f"INTERVAL {hours} HOUR" if d.is_mysql else f"interval '{hours} hours'"
            db.execute(f"UPDATE {d.meta('cutback_log')} SET started_at = started_at - {interval}, "
                       f"finished_at = finished_at - {interval} WHERE id = %s", (entry,))
            db.commit()
    finally:
        db.close()


def _status(target: DbTarget, cfg: ReplicatorConfig) -> status_cmd.StatusReport:
    db = open_db(target)
    try:
        return status_cmd.collect(cfg, db, config_label=HOST_CONFIG)
    finally:
        db.close()


def test_the_dry_run_reminder_counts_from_the_last_dry_run_or_the_first_init(target: DbTarget) -> None:
    """S45 (D39), read from cutback_log as status and run read it: no rollback dry run for more
    than rollback.dry_run_reminder_days (30) is the note dry_run_overdue, with dfr rollback
    --dry-run; never a dry run counts from the first init; a drill row an earlier version wrote
    counts as a dry run."""
    schema, cfg = prepare(target)
    try:
        installed_long_ago(target)                          # the first init 40 days ago
        for rows, days, never in (((), 40, True), ((("dry_run", 31),), 31, False)):
            _rehearsals(target, *rows)
            report = _status(target, cfg)
            assert report.doc["dry_run"] == {**report.doc["dry_run"], "days_ago": days, "never": never}
            [reason] = [r for r in report.assessment.reasons if r.code == "dry_run_overdue"]
            assert reason.message == f"no rollback dry run for {days} days"
            commands = status_cmd.commands_for("dry_run_overdue", report.doc)
            assert [c.text for c in commands] == ["dfr rollback --dry-run"]
            document = status_cmd.to_json(report)
            assert "drill" not in document and document["dry_run"]["days_ago"] == days
        # An old drill row (an earlier version's), or a dry run, within the 30 days: no note.
        for kind in ("drill", "dry_run"):
            _rehearsals(target, ("dry_run", 45), (kind, 2))
            report = _status(target, cfg)
            assert report.doc["dry_run"]["days_ago"] == 2 and not report.doc["dry_run"]["never"], kind
            assert "dry_run_overdue" not in report.assessment.codes, kind
        # run's own document (its verdict, its notices) reads the same rows.
        _rehearsals(target, ("drill", 50), ("dry_run", 31))
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        dsql = FakeDsql(on_write=lambda seq, moment: kinesis.put(canary_payload(seq, moment)))
        services = make_services(target, kinesis=kinesis, dsql=dsql, job_intervals=FAST)
        code, error, logs = run_with(cfg, services, lambda: (status_doc(target) or {}).get("dry_run") is not None)
        assert error is None and code == ExitCode.OK, logs[-2000:]
        doc = status_doc(target)
        assert doc is not None and "drill" not in doc and doc["dry_run"]["days_ago"] == 31
        assert {"code": "dry_run_overdue", "verdict": "READY", "message": "no rollback dry run for 31 days"} in [
            {key: r[key] for key in ("code", "verdict", "message")} for r in doc["verdict"]["reasons"]]
    finally:
        drop(target, schema)


def test_cloudwatch_and_dsql_outages_do_not_touch_replication(target: DbTarget) -> None:
    """8-16 and 19-6: observation and the canary may fail; data keeps flowing."""
    schema, cfg = prepare(target)
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        dsql = FakeDsql()
        dsql.fail = "connection refused"
        cloudwatch = FakeCloudWatch()
        cloudwatch.fail = True
        stream = Stream(schema, seed=43)
        kinesis.put_many(stream.payloads(30), rng=random.Random(6))
        services = make_services(target, kinesis=kinesis, dsql=dsql, cloudwatch=cloudwatch, job_intervals=FAST)

        def done() -> bool:
            doc = status_doc(target)
            return target_state(target, schema) == stream.present() and doc is not None \
                and doc["lag"]["canary_writer_ok"] is False

        code, error, logs = run_with(cfg, services, done)
        assert error is None and code == ExitCode.OK, logs
        doc = status_doc(target)
        assert doc is not None and "canary_writer" in [r["code"] for r in doc["verdict"]["reasons"]]
        assert '"msg": "canary write failed; replication continues"' in logs
    finally:
        drop(target, schema)


def test_failed_cdc_stream_is_drained_then_run_stops(target: DbTarget, monkeypatch: pytest.MonkeyPatch) -> None:
    """8-8: apply what Kinesis holds, then stop with a code systemd does not restart."""
    monkeypatch.setattr(worker_mod, "CAUGHT_UP_INTERVAL_SECONDS", 0.1)
    schema, cfg = prepare(target)
    try:
        kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
        stream = Stream(schema, seed=47)
        kinesis.put_many(stream.payloads(40), rng=random.Random(7))
        aws = FakeAws()
        aws.cdc = aws.cdc.__class__(**{**aws.cdc.__dict__, "status": "FAILED", "error": "KINESIS_STREAM_NOT_FOUND"})
        sns = FakeSns()
        services = make_services(target, kinesis=kinesis, aws=aws, sns=sns, job_intervals=FAST)
        code, error, logs = run_with(cfg, services, lambda: False, timeout=30)
        assert isinstance(error, ReplicatorError) and error.exit_code == ExitCode.CONFIG_ERROR, (code, error, logs)
        assert "every record it delivered has been applied" in error.what
        assert target_state(target, schema) == stream.present()
        assert [s for s, _ in sns.messages][:1] == [f"dfr {CDC_STREAM_ID}: CDC stream FAILED"]
        assert any(s.endswith("replication stopped (not restarted)") for s, _ in sns.messages)
    finally:
        drop(target, schema)


def test_new_shards_are_discovered_while_running(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        stream = Stream(schema, seed=53)
        parent = kinesis.shard_ids[0]
        for payload in stream.payloads(15, keys=6):
            kinesis.put(payload, parent)
        services = make_services(target, kinesis=kinesis, job_intervals=FAST)
        state = {"split": False}

        def done() -> bool:
            if not state["split"]:
                if target_state(target, schema) == stream.present():
                    kinesis.split(parent)
                    kinesis.put_many(stream.payloads(15, keys=6), rng=random.Random(8))
                    state["split"] = True
                return False
            return target_state(target, schema) == stream.present()

        code, error, logs = run_with(cfg, services, done)
        assert error is None and code == ExitCode.OK, logs
        assert state["split"] and target_state(target, schema) == stream.present()
        assert '"msg": "new shards"' in logs and '"msg": "shard fully consumed"' in logs
    finally:
        drop(target, schema)


def test_watchdog_exits_a_stalled_run(target: DbTarget) -> None:
    """8-15: a batch stuck inside the target (here: a kill point that never returns) ends run."""
    schema, cfg = prepare(target)
    cfg = cfg.model_copy(update={"concurrency": cfg.concurrency.model_copy(update={"watchdog_seconds": 1})})
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        kinesis.put_many(Stream(schema, seed=59).payloads(5))
        release = threading.Event()
        exits: list[int] = []
        fatal_counts: list[int] = []

        def hang(name: str) -> None:
            if name == "before_commit":
                release.wait(30)

        def hard_exit(code: int) -> None:     # os._exit in production; here: let the test stop run
            exits.append(code)
            fatal_counts.append(services.sentinel(cfg).consecutive_fatal)    # counted before the exit (8-11)
            release.set()

        services = make_services(target, kinesis=kinesis, kill_point=hang, job_intervals=FAST)
        services.hard_exit = hard_exit
        started = time.monotonic()
        code, error, logs = run_with(cfg, services, lambda: bool(exits), timeout=20)
        assert exits == [1], (code, error, logs[-2000:])
        assert time.monotonic() - started < 15
        assert '"msg": "progress stalled: the replicator exits now"' in logs
        assert '"operation": "apply shardId-000000000000"' in logs
        assert fatal_counts == [1]
    finally:
        drop(target, schema)


def test_init_creates_the_dsql_canary_table(target: DbTarget) -> None:
    dsql = FakeDsql(standin=new_standin())
    out = io.StringIO()
    first = InitOptions(forward_cdc_stopped=True)
    # --verbose: passed checks and notes are not on the default screen (D34)
    assert run_init(with_cutover(target.config()), make_services(target, dsql=dsql), config_label="t.yaml", out=out,
                    options=first, verbose=True) == ExitCode.OK, out.getvalue()
    assert dsql.table and "dfr._dfr_canary created" in out.getvalue()
    out = io.StringIO()
    run_init(with_cutover(target.config()), make_services(target, dsql=dsql), config_label="t.yaml", out=out,
             options=first, verbose=True)
    assert "dfr._dfr_canary ready" in out.getvalue()

    broken = FakeDsql()
    broken.fail = "permission denied for schema dfr"
    out = io.StringIO()
    assert run_init(with_cutover(target.config()), make_services(target, dsql=broken), config_label="t.yaml",
                    out=out) == ExitCode.RUNTIME_ERROR
    assert "cannot connect to Aurora DSQL" in out.getvalue()


def test_out_of_order_canaries_never_move_the_row_back(target: DbTarget) -> None:
    with apply_env(target) as env:
        base = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
        env.applier.apply(env.batch(canary_payload(5, base.replace(second=5)), canary_payload(4, base), first_seq=1))
        result = env.applier.apply(env.batch(canary_payload(3, base), first_seq=10))
        assert result.canary is False
        row = canary.read(env.db)
        env.db.rollback()
        assert row is not None and row.seq == 5 and row.written_at == base.replace(second=5)
        assert env.applier.apply(env.batch(canary_payload(6, base.replace(second=6)), first_seq=20)).canary is True
        assert canary.read(env.db).seq == 6     # type: ignore[union-attr]
        env.db.rollback()


def test_impaired_and_unreachable_cdc_stream_only_warn(target: DbTarget) -> None:
    """8-8: IMPAIRED is reported and degrades the verdict; a failing GetStream only warns."""
    schema, cfg = prepare(target)
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        stream = Stream(schema, seed=61)
        kinesis.put_many(stream.payloads(10))
        aws = FakeAws()
        healthy_cdc = aws.cdc
        aws.cdc = healthy_cdc.__class__(**{**healthy_cdc.__dict__, "status": "IMPAIRED",
                                           "error": "KINESIS_THROUGHPUT_EXCEEDED"})
        original = aws.cdc_stream
        phase = {"n": 0}

        def cdc_stream(cluster_id: str, stream_id: str) -> Any:
            if phase["n"] == 1:
                raise ReplicatorError("cannot read DSQL CDC stream", why="endpoint timeout")
            return original(cluster_id, stream_id)

        aws.cdc_stream = cdc_stream  # type: ignore[method-assign]
        services = make_services(target, kinesis=kinesis, aws=aws, job_intervals=FAST)

        def done() -> bool:
            doc = status_doc(target)
            if doc is None:
                return False
            codes = [r["code"] for r in doc["verdict"]["reasons"]]
            if phase["n"] == 0 and "stream_impaired" in codes:
                phase["n"] = 1                          # DSQL control plane unreachable
            elif phase["n"] == 1 and doc["stream"]["check_error"]:
                aws.cdc = healthy_cdc
                phase["n"] = 2                          # recovered
            elif phase["n"] == 2 and doc["stream"]["status"] == "ACTIVE" and not doc["stream"]["check_error"]:
                return target_state(target, schema) == stream.present()
            return False

        code, error, logs = run_with(cfg, services, done)
        assert error is None and code == ExitCode.OK, logs[-3000:]
        assert phase["n"] == 2
        assert '"msg": "CDC stream is IMPAIRED: DSQL retries the failing record"' in logs
        assert '"msg": "CDC stream status unavailable; replication continues"' in logs
        changed = [e for e in map(json.loads, logs.splitlines()) if e["msg"] == "CDC stream status changed"]
        assert {"status": "ACTIVE", "before": "IMPAIRED"}.items() <= changed[-1].items()
    finally:
        drop(target, schema)
