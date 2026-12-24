# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Supervisor pieces without databases: watchdog, verdict, statistics, observation isolation,
catalog diff, canary stall logic, job isolation (task 8)."""

from __future__ import annotations

import io
import json
import logging
import threading
from dataclasses import dataclass, field
from types import SimpleNamespace
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.apply.worker import RetentionHolder
from dsql_fallback_replicator.config.model import ConcurrencyConfig, MappingConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.model import Classification
from dsql_fallback_replicator.record.envelope import parse_record
from dsql_fallback_replicator.source.retention import ShardProgress
from dsql_fallback_replicator.supervisor import canary, gc, watchdog
from dsql_fallback_replicator.supervisor import jobs as jobs_mod
from dsql_fallback_replicator.supervisor.catalog_refresh import diff_catalogs, enforce_infeasible_policy
from dsql_fallback_replicator.supervisor.health import (ACTIONS, StreamHealth, Thresholds, Verdict,
                                                        current_shard_lags, evaluate)
from dsql_fallback_replicator.supervisor.jobs import RunJobs
from dsql_fallback_replicator.supervisor.metrics import (
    CLOUDWATCH_BATCH,
    CloudWatchSink,
    MetricsPublisher,
    NotificationQueue,
    RunStats,
    SnsNotifier,
    metric_values,
    page,
    sns_subject,
)
from dsql_fallback_replicator.supervisor.supervisor import Job, StopJobs, Supervisor

from .catalog_builders import col, snapshot, table
from .cdc_records import change
from .test_batch import PG
from .runnable_checks import problems_in
from .test_status import CFG as STATUS_CFG

NOW = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)


class Clock:
    def __init__(self, start: float = 1000.0) -> None:
        self.t = start

    def __call__(self) -> float:
        return self.t


def quiet_log() -> logging.Logger:
    return configure_logging("DEBUG", io.StringIO())


# --------------------------------------------------------------------------- watchdog


def test_a_thread_inside_one_operation_too_long_is_stalled() -> None:
    clock = Clock()
    dog = watchdog.Watchdog(300)
    worker = dog.add(watchdog.Activity("dfr-worker-0", clock))
    with worker.working("apply shard-1"):
        clock.t += 299
        assert dog.check() is None
        clock.t += 2
        stall = dog.check()
        assert stall is not None and (stall.thread, stall.operation) == ("dfr-worker-0", "apply shard-1")
    assert dog.check() is None          # finished: progress


def test_known_waits_and_idle_time_are_not_stalls() -> None:
    clock = Clock()
    dog = watchdog.Watchdog(300)
    worker = dog.add(watchdog.Activity("w", clock))
    clock.t += 10_000                   # idle between operations
    assert dog.check() is None
    with worker.working("apply"):
        for _ in range(10):
            clock.t += 200
            worker.waited("retry backoff")   # target down for a long time: retrying is progress enough
            assert dog.check() is None
        clock.t += 301
        assert dog.check() is not None


def test_note_wait_reaches_the_current_threads_activity_only() -> None:
    clock = Clock()
    dog = watchdog.Watchdog(60)
    mine = dog.add(watchdog.Activity("main", clock)).register()
    other = dog.add(watchdog.Activity("other", clock))
    with mine.working("job"), other.working("job"):
        clock.t += 100
        watchdog.note_wait("backpressure")
        stall = dog.check()
        assert stall is not None and stall.thread == "other"

    def elsewhere() -> None:
        watchdog.note_wait("nothing registered here")   # must not fail

    t = threading.Thread(target=elsewhere)
    t.start()
    t.join()


# --------------------------------------------------------------------------- verdict


def healthy(**changes: Any) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "process": {"alive": True}, "frozen_at": None,
        "lag": {"canary_seconds": 1.2, "canary_stalled": False, "canary_writer_ok": True},
        "counts": {"hold": 0, "dlq_pending": 0, "incomplete_tx": 0},
        "tables": {"ok": 3, "warnings": 0, "infeasible": 0, "excluded": 0, "unmapped_new": 0},
        "stream": {"status": "ACTIVE"}, "invariants": {"record_balance_ok": True, "lww_skip_ratio_anomaly": False},
        "aurora": {"inactive_slots": []}, "sentinel": False, "verify": None, "dry_run": None,
    }
    for path, value in changes.items():
        target = doc
        parts = path.split("__")
        for part in parts[:-1]:
            if target.get(part) is None:
                target[part] = {}
            target = target[part]
        target[parts[-1]] = value
    return doc


RETENTION = timedelta(hours=168)


def test_healthy_is_ready() -> None:
    result = evaluate(healthy(), now=NOW, headroom=RETENTION * 0.9, retention=RETENTION)
    assert result.verdict is Verdict.READY and result.reasons == ()


@pytest.mark.parametrize(("change", "code"), [
    ({"process__alive": False}, "process_down"),
    ({"sentinel": True}, "sentinel"),
    ({"stream__status": "FAILED"}, "stream_failed"),
    ({"counts__incomplete_tx": 2}, "incomplete_tx"),
    ({"counts__dlq_pending": 10}, "dlq_threshold"),
    ({"lag__canary_stalled": True}, "canary_stalled"),
    ({"invariants__record_balance_ok": False}, "record_balance"),
    ({"tables__infeasible": 1}, "infeasible"),
    # status's own block (D5): rollback --apply refuses another cluster even with --force.
    ({"target__state": "other", "target__text": "not the cluster the first init recorded"}, "target_changed"),
])
def test_broken_conditions(change: dict[str, Any], code: str) -> None:
    result = evaluate(healthy(**change), now=NOW)
    assert result.verdict is Verdict.BROKEN and result.reasons[0].code == code


@pytest.mark.parametrize(("change", "broken"), [
    # Rows applied in the last minute and a shard behind: the canary waits in the backlog (D71).
    ({"throughput__rows_1m": 120_000, "lag__max_millis_behind": 400_000}, False),
    ({"throughput__rows_1m": 0, "lag__max_millis_behind": 400_000}, True),          # nothing applied
    ({"throughput__rows_1m": 120_000, "lag__max_millis_behind": 0}, True),          # shards current
    ({"throughput__rows_1m": 120_000}, True),                                       # no shard read yet
])
def test_a_canary_missing_behind_a_backlog_is_lag_not_a_stall(change: dict[str, Any], broken: bool) -> None:
    """Seen in every Seoul E2E drain: a backlog over canary_stall_seconds made the verdict BROKEN
    ("changes are not flowing") while 120k rows a minute were applied."""
    doc = healthy(lag__canary_stalled=True, lag__canary_seconds=420.0, **change)
    result = evaluate(doc, now=NOW)
    assert ("canary_stalled" in result.codes) is broken
    assert "canary_lag" in result.codes
    if not broken:
        assert result.verdict is Verdict.DEGRADED and "shard_behind" in result.codes


@pytest.mark.parametrize(("change", "code"), [
    ({"lag__canary_seconds": 9.0}, "canary_lag"),
    ({"lag__canary_writer_ok": False}, "canary_writer"),
    ({"counts__hold": 1}, "hold"),
    ({"counts__dlq_pending": 1}, "dlq_pending"),
    ({"tables__unmapped_new": 2}, "unmapped_new"),
    ({"stream__status": "IMPAIRED"}, "stream_impaired"),
    ({"invariants__lww_skip_ratio_anomaly": True}, "lww_anomaly"),
    ({"aurora__inactive_slots": ["dbz"]}, "inactive_slots"),
    ({"verify__failing_tables": {"app.c": "cannot read app.c from DSQL"}}, "verify_failing"),
    # D91: its extra rows cannot be searched; said as such, not as a mismatch.
    ({"verify__extra_rows_not_checked": {"app.c": "code: DSQL text key stored in a fixed-length bpchar column"}},
     "verify_incomplete"),
    # One the server cannot name: rollback --apply refuses it until --force (P1), so not READY.
    ({"target__state": "unknown"}, "target_unsure"),
])
def test_degraded_conditions(change: dict[str, Any], code: str) -> None:
    result = evaluate(healthy(**change), now=NOW)
    assert result.verdict is Verdict.DEGRADED and [r.code for r in result.reasons] == [code]


def test_the_target_identity_says_its_text_and_other_states_keep_ready() -> None:
    """status adds ``target`` (the comparison rollback --apply makes); run's document has none."""
    [reason] = evaluate(healthy(target__state="unknown", target__text="cannot tell: recorded db (db-1), now db-9"),
                        now=NOW).reasons
    assert reason.message == "cannot tell: recorded db (db-1), now db-9"
    for state in ("same", "unrecorded", None):
        assert evaluate(healthy(target__state=state), now=NOW).verdict is Verdict.READY, state
    assert "target" not in healthy()


def test_a_failed_cdc_stream_names_the_admin_shell_command() -> None:
    """The steps after a FAILED CDC stream name the stream script as status prints it for
    stream_failed (S24), not "the script dfr setup prints"."""
    steps = jobs_mod.STREAM_FAILED_STEPS
    assert "in the admin shell, cd ~/dfr-setup && ./dfr-run stream (it passes over the failed stream" in steps
    assert "dfr setup prints" not in steps and "run the script" not in steps
    assert "dfr admin checkpoint reset --all --to oldest --accept-stream-replaced, then dfr start" in steps
    assert problems_in(steps, tolerate=()) == []
    sent: list[tuple[str, str]] = []
    run = SimpleNamespace(cfg=STATUS_CFG, log=quiet_log(), notify=lambda s, m: sent.append((s, m)))
    jobs = RunJobs(run)  # type: ignore[arg-type]
    jobs._last_cdc_status = "ACTIVE"
    jobs._stream_transition("FAILED", "KINESIS_STREAM_NOT_FOUND")
    [(subject, body)] = sent
    assert subject == "CDC stream FAILED" and body.endswith(steps)


def test_tables_verify_cannot_search_are_counted_beyond_the_20_named() -> None:
    named = {f"app.t{i:02}": "why" for i in range(20)}
    [reason] = evaluate(healthy(verify__extra_rows_not_checked=named, verify__extra_rows_not_checked_count=25),
                        now=NOW).reasons
    # Counted as output.count does, no "(s)" (STYLE rule 3; the 2026-12-07 output review, X15).
    assert reason.message.startswith("25 tables cannot be searched for target rows DSQL lacks")


def test_headroom_thresholds() -> None:
    def verdict(fraction: float) -> tuple[Verdict, tuple[str, ...]]:
        result = evaluate(healthy(), now=NOW, headroom=RETENTION * fraction, retention=RETENTION)
        return result.verdict, result.codes

    assert verdict(0.6) == (Verdict.READY, ())
    assert verdict(0.4) == (Verdict.DEGRADED, ("headroom_low",))
    assert verdict(0.05) == (Verdict.BROKEN, ("headroom_critical",))
    assert verdict(-0.01) == (Verdict.BROKEN, ("headroom_expired",))


def test_a_frozen_target_is_reported_alone_with_what_was_left_at_the_freeze() -> None:
    """D95: the target belongs to the application. Every other rule is about replication, and its
    action (start replication, snapshot, a rollback dry run, replay dead letters) is refused there or would replay DSQL
    over the application's writes. Records left unapplied at the freeze are named in the reason."""
    doc = healthy(frozen_at="2026-11-01T11:00:00+00:00", frozen_by="dba@i-0abc:4123:1", frozen_reason="DSQL incident 7",
                  counts__hold=2, counts__dlq_pending=1, sentinel=True, process__alive=False, dry_run__days_ago=40)
    result = evaluate(doc, now=NOW, headroom=timedelta(0), retention=timedelta(days=7))
    assert result.verdict is Verdict.FROZEN and result.codes == ("frozen",)
    # The owner as a person reads it (user, host, pid); the raw id with its start time is in --json.
    assert result.reasons[0].message == (
        "the target belongs to the application; do not start replication (frozen by dba on i-0abc (pid 4123); "
        "reason: DSQL incident 7); left at the freeze: 2 holds, 1 dead letter, listed with --verbose")
    plain = evaluate(healthy(frozen_at="2026-11-01T11:00:00+00:00"), now=NOW)
    assert [r.message for r in plain.reasons] == ["the target belongs to the application; do not start replication"]


def test_a_cutback_that_stopped_after_the_freeze_comes_first() -> None:
    """The freeze is the first step of rollback --apply (D37): an apply without finished_at may
    have left sequences or triggers undone, and finishing it is the one thing still to do."""
    frozen = {"frozen_at": "2026-11-01T11:00:00+00:00"}
    unfinished = evaluate(healthy(**frozen, cutback={"started_at": "2026-11-01T11:00:00+00:00", "finished_at": None}),
                          now=NOW)
    assert unfinished.verdict is Verdict.FROZEN and unfinished.codes == ("cutback_unfinished", "frozen")
    finished = evaluate(healthy(**frozen, cutback={"started_at": "2026-11-01T11:00:00+00:00",
                                                   "finished_at": "2026-11-01T11:00:05+00:00"}), now=NOW)
    assert finished.codes == ("frozen",)
    assert evaluate(healthy(**frozen, cutback=None), now=NOW).codes == ("frozen",)     # none recorded


def test_rule_order_puts_the_sentinel_before_process_down() -> None:
    """With the sentinel there, process_down's action (start the service) exits 3 at once: the
    sentinel's own steps come first. process_down stays a reason."""
    result = evaluate(healthy(sentinel=True, process__alive=False, counts__incomplete_tx=1), now=NOW)
    assert result.codes == ("sentinel", "process_down", "incomplete_tx")
    detailed = evaluate(healthy(sentinel=True, sentinel_detail="3 consecutive fatal exits, the last at 2026-11-01 "
                                                               "11:58:00 UTC: KeyError: 'x'"), now=NOW)
    # No "(sentinel)": the [sentinel] code ends the reason on the screen (S7, the 2026-12-07 output review).
    assert detailed.reasons[0].message == ("the replicator refuses to start: 3 consecutive fatal exits, the last "
                                           "at 2026-11-01 11:58:00 UTC: KeyError: 'x'")
    # Not readable by this user: no time above the action, so it says who can read it.
    assert evaluate(healthy(sentinel=True), now=NOW).reasons[0].message == (
        "the replicator refuses to start after repeated fatal errors; dfr status, as the service user, shows "
        "when and why")
    # A word longer than half a line is cut: status keeps to 80 columns.
    long = evaluate(healthy(sentinel=True, sentinel_detail="3 fatal exits: OSError: /var/lib/" + "x" * 60), now=NOW)
    assert max(map(len, long.reasons[0].message.split())) == 40 and long.reasons[0].message.endswith("…")


def test_tables_not_verified_yet_count_from_the_first_round_or_else_the_first_init() -> None:
    """The first round's start, which run carries across restarts (``RunJobs.restore_counters``);
    the first init, which _dfr_meta keeps, while no round has started (verification off, or held
    back by lag). Until those 24 hours are over they are ``not_verified``: the rollback refuses
    them, and run tells no one (``Assessment.told``)."""
    unverified = {"verify__unverified": 3, "verify__tables": 5}
    # Init passed three days before the first run (failed items fixed meanwhile): the round's
    # grace, not told from run's first minute for the hours the round takes.
    started = healthy(**unverified, verify__first_round_started_at=(NOW - timedelta(hours=2)).isoformat())
    young = evaluate(started, now=NOW, first_run_at=NOW - timedelta(days=3))
    assert young.codes == ("not_verified",) and young.told.codes == () and young.told.verdict is Verdict.READY
    old_round = healthy(**unverified, verify__first_round_started_at=(NOW - timedelta(hours=25)).isoformat())
    [reason] = evaluate(old_round, now=NOW, first_run_at=NOW - timedelta(days=40)).reasons
    # The anchor's age, not the tables': one added last week is not "40 days" unverified.
    assert (reason.code, reason.message) == ("verify_stale", "3 tables not verified yet (verification started "
                                                             "1d 1h ago)")
    no_round = healthy(**unverified)
    assert [r.message for r in evaluate(no_round, now=NOW, first_run_at=NOW - timedelta(hours=30)).reasons] == [
        "3 tables not verified yet (first init 1d 6h ago)"]
    assert evaluate(no_round, now=NOW, first_run_at=NOW - timedelta(hours=3)).codes == ("not_verified",)
    off = healthy(**unverified, verify__enabled=False)
    # Durations as format_duration writes them: "2d", not "2d 0h" (STYLE rule 4).
    assert [r.message for r in evaluate(off, now=NOW, first_run_at=NOW - timedelta(days=2)).reasons] == [
        "3 tables not verified yet (first init 2d ago); continuous verification is off"]


def test_a_failing_canary_writer_says_what_the_decision_rests_on() -> None:
    doc = healthy(lag__canary_writer_ok=False, lag__canary_writer_error="x" * 80, lag__max_millis_behind=2500)
    [reason] = evaluate(doc, now=NOW).reasons
    assert reason.message == (f"the canary cannot be written to DSQL ({'x' * 59}…): lag not measured (last 1.2s); "
                              "the furthest shard is 2.5s behind")
    bare = healthy(lag__canary_writer_ok=False, lag__canary_seconds=None)
    assert evaluate(bare, now=NOW).reasons[0].message == ("the canary cannot be written to DSQL: lag not measured; "
                                                          "no shard lag is known")
    # replication down: the document's shard figure is the replicator's last one, not the lag now.
    down = healthy(lag__canary_writer_ok=False, lag__max_millis_behind=0, process__alive=False)
    [message] = [r.message for r in evaluate(down, now=NOW).reasons if r.code == "canary_writer"]
    assert message == ("the canary cannot be written to DSQL: lag not measured (last 1.2s); replication is not "
                       "running, so no shard lag is current")


def test_within_degraded_what_a_rollback_would_lose_comes_first() -> None:
    doc = healthy(counts__hold=1, lag__canary_seconds=9.0, tables__unmapped_new=1, verify__mismatching=1,
                  verify__mismatching_tables=["app.orders"], invariants__lww_skip_ratio_anomaly=True)
    assert evaluate(doc, now=NOW).codes == ("verify_mismatch", "unmapped_new", "canary_lag", "hold", "lww_anomaly")
    assert evaluate(doc, now=NOW).reasons[0].message == (
        "1 table differed from DSQL at its last verification: app.orders")


def test_table_warnings_and_an_overdue_dry_run_are_notes_that_keep_ready() -> None:
    """As DEGRADED they kept every fallback whose target is narrower than DSQL somewhere from READY
    for a month, and the team learned to read DEGRADED as normal."""
    doc = healthy(tables__warnings=2)
    early = evaluate(doc, now=NOW, first_run_at=NOW - timedelta(days=3))
    assert early.verdict is Verdict.READY and early.codes == ("table_warnings",)
    assert early.reasons[0].verdict is Verdict.READY
    assert evaluate(doc, now=NOW, first_run_at=NOW - timedelta(days=40)).codes == ()
    dry_run = evaluate(healthy(dry_run__days_ago=31), now=NOW)
    assert dry_run.verdict is Verdict.READY and dry_run.codes == ("dry_run_overdue",)
    assert dry_run.reasons[0].message == "no rollback dry run for 31 days"
    assert evaluate(healthy(dry_run__days_ago=30), now=NOW).codes == ()          # 30 is not past 30
    assert evaluate(healthy(dry_run__days_ago=31), now=NOW, thresholds=Thresholds(dry_run_days=40)).codes == ()
    # A real reason comes first and decides; the note is listed after it.
    both = evaluate(healthy(dry_run__days_ago=31, counts__hold=1), now=NOW)
    assert both.verdict is Verdict.DEGRADED and both.codes == ("hold", "dry_run_overdue")


def test_dlq_threshold_follows_the_configuration() -> None:
    assert evaluate(healthy(counts__dlq_pending=3), now=NOW, thresholds=Thresholds(dlq_count=3)).codes == \
        ("dlq_threshold",)


# --------------------------------------------------------------------------- statistics


@dataclass
class FakeStats:
    received: int = 0
    bytes: int = 0
    dup_skipped: int = 0
    dlq: int = 0
    fragments: int = 0
    chunked: int = 0
    canary: int = 0
    ledger_untracked: int = 0
    unmapped: dict[str, int] = field(default_factory=dict)
    skipped: dict[str, int] = field(default_factory=dict)


@dataclass
class FakeBatch:
    stats: FakeStats
    detached: bool = False
    rows: tuple[Any, ...] = ()
    reduced: tuple[Any, ...] = ()
    last_ts_ns: Optional[int] = None


@dataclass
class FakeResult:
    rows: int = 0
    winners: int = 0
    lww_skipped: int = 0
    held: int = 0
    dlq_rows: int = 0
    pieces: int = 1
    ledger_completed: int = 0


def test_record_balance_counts_every_outcome_once() -> None:
    stats = RunStats(Clock())
    batch = FakeBatch(FakeStats(received=20, dup_skipped=2, dlq=1, fragments=3, chunked=1, canary=1,
                                unmapped={"a.x": 1}, skipped={"a.y": 1}), last_ts_ns=5_000_000_000)
    stats.record_batch(batch, FakeResult(rows=10, winners=6, lww_skipped=2, held=1, dlq_rows=1), 0.2)
    assert stats.snapshot().record_balance == 0
    # A reassembled record arrives later as a detached batch: already counted as "chunked".
    stats.record_batch(FakeBatch(FakeStats(), detached=True), FakeResult(rows=1, winners=1), 0.1)
    snap = stats.snapshot()
    assert snap.record_balance == 0 and snap.totals["detached_applied"] == 1
    # A record that vanished between receipt and outcome breaks the balance.
    stats.record_batch(FakeBatch(FakeStats(received=2)), FakeResult(rows=1, winners=1), 0.1)
    assert stats.snapshot().record_balance == 1


def test_lww_skip_ratio_anomaly() -> None:
    clock = Clock(0)
    stats = RunStats(clock)
    for minute in range(10):
        clock.t = minute * 60 + 1
        stats.record_batch(FakeBatch(FakeStats(received=200)), FakeResult(rows=200, winners=196, lww_skipped=4), 0)
    clock.t = 10 * 60 + 1
    stats.record_batch(FakeBatch(FakeStats(received=200)), FakeResult(rows=200, winners=100, lww_skipped=100), 0)
    clock.t = 11 * 60 + 1
    assert stats.snapshot().lww_skip_ratio_anomaly is True
    clock.t = 12 * 60 + 1               # a quiet minute: nothing to judge
    assert stats.snapshot().lww_skip_ratio_anomaly is False


def test_small_minutes_never_raise_the_anomaly() -> None:
    clock = Clock(0)
    stats = RunStats(clock)
    clock.t = 1
    stats.record_batch(FakeBatch(FakeStats(received=200)), FakeResult(rows=200, winners=200), 0)
    clock.t = 61
    stats.record_batch(FakeBatch(FakeStats(received=10)), FakeResult(rows=10, winners=0, lww_skipped=10), 0)
    clock.t = 121
    assert stats.snapshot().lww_skip_ratio_anomaly is False


def test_shard_lag_is_the_maximum_of_open_shards() -> None:
    stats = RunStats(Clock())
    stats.record_poll("a", 1200)
    stats.record_poll("b", 300)
    stats.record_poll("c", None)
    assert stats.max_millis_behind == 1200
    stats.forget_shard("a")
    assert stats.max_millis_behind == 300


# --------------------------------------------------------------------------- observation isolation


class FailingSink:
    def __init__(self) -> None:
        self.calls = 0

    def put_metric_data(self, namespace: str, data: Any) -> None:
        self.calls += 1
        raise RuntimeError("throttled")


def test_metric_failures_never_raise_and_back_off() -> None:
    clock = Clock()
    sink = FailingSink()
    out = io.StringIO()
    publisher = MetricsPublisher(sink, "Ns", {"CdcStream": "s"}, configure_logging("INFO", out), clock)
    assert publisher.publish({"Alive": (1, "Count")}) is False
    assert publisher.publish({"Alive": (1, "Count")}) is False      # backing off: not even tried
    assert sink.calls == 1
    for _ in range(12):
        clock.t += 700
        publisher.publish({"Alive": (1, "Count")})
    assert sink.calls == 13 and '"msg": "metrics publish failing"' in out.getvalue()


def test_cloudwatch_requests_hold_at_most_1000_metrics() -> None:
    class Client:
        def __init__(self) -> None:
            self.sizes: list[int] = []

        def put_metric_data(self, Namespace: str, MetricData: list[Any]) -> None:  # noqa: N803 - boto3 names
            self.sizes.append(len(MetricData))

    client = Client()
    CloudWatchSink(client).put_metric_data("Ns", [{"MetricName": str(i)} for i in range(2 * CLOUDWATCH_BATCH + 5)])
    assert client.sizes == [1000, 1000, 5]


def test_notifications_are_kept_until_sent() -> None:
    clock = Clock()

    class Flaky:
        def __init__(self) -> None:
            self.fail = True
            self.sent: list[str] = []

        def publish(self, subject: str, message: str) -> None:
            if self.fail:
                raise RuntimeError("sns down")
            self.sent.append(subject)

    sns = Flaky()
    queue = NotificationQueue(sns, quiet_log(), limit=2, clock=clock)
    for subject in ("a", "b", "c"):
        queue.send(subject, "m")
    assert queue.pending == 2 and queue.dropped == 1
    sns.fail = False
    clock.t += 1000
    queue.flush()
    assert sns.sent == ["b", "c"] and queue.pending == 0


def test_metric_values_leave_out_unknown_values() -> None:
    snap = RunStats(Clock()).snapshot()
    values = metric_values(snap, {"CanaryLagSeconds": None, "DlqPending": 2.0}, NOW)
    assert "CanaryLagSeconds" not in values and values["DlqPending"] == (2.0, "Count")
    assert values["Alive"] == (1, "Count") and "EndToEndLagSeconds" not in values


# --------------------------------------------------------------------------- catalog diff and policy


def test_catalog_diff_names_each_change() -> None:
    old = snapshot("dsql", "aurora-dsql", table("app.orders", [col("id", "int8", nullable=False), col("qty", "int4")],
                                                ("id",)))
    new = snapshot("dsql", "aurora-dsql",
                   table("app.orders", [col("id", "int8", nullable=False), col("qty", "int8"), col("note", "text")],
                         ("id",)),
                   table("app.events", [col("id", "int8", nullable=False)], ("id",)))
    assert diff_catalogs(old, new) == [
        "dsql app.events: table added",
        "dsql app.orders: column note added (text)",
        "dsql app.orders: column qty type int4 -> int8",
    ]
    assert diff_catalogs(old, new, ["app.orders"])[0].startswith("dsql app.orders")
    assert diff_catalogs(new, old)[0] == "dsql app.events: table dropped"


def test_infeasible_policy() -> None:
    dsql = snapshot("dsql", "aurora-dsql", table("app.orders", [col("id", "uuid", nullable=False)], ("id",)))
    target = snapshot("target", "aurora-postgresql", table("app.orders", [col("id", "int8", nullable=False)], ("id",)))
    mappings = derive_mappings(dsql, target, MappingConfig(), "aurora-postgresql")
    assert mappings.tables["app.orders"].classification is Classification.INFEASIBLE
    with pytest.raises(ReplicatorError, match="cannot be replicated"):
        enforce_infeasible_policy(mappings, "fail")
    excluded, newly = enforce_infeasible_policy(mappings, "exclude-table")
    assert excluded.tables["app.orders"].classification is Classification.EXCLUDED
    assert [m.source_key for m in newly] == ["app.orders"]
    assert enforce_infeasible_policy(mappings, "exclude-table", already_excluded=["app.orders"])[1] == []


# --------------------------------------------------------------------------- canary


def canary_record(seq: int, written_us: int, *, op: str = "u", id_: int = 1) -> Any:
    record = parse_record(change("dfr._dfr_canary", op, {"id": id_, "seq": seq, "written_at": written_us}, seq,
                                 tx=f"c{seq}"))
    return record


def test_newest_canary_value_wins_regardless_of_order() -> None:
    base = int(NOW.timestamp() * 1_000_000)
    value = canary.newest([canary_record(7, base + 7), canary_record(9, base + 9), canary_record(8, base + 8),
                           canary_record(20, base, id_=2)])
    assert value is not None and value.seq == 9
    assert value.written_at == NOW + timedelta(microseconds=9)


class CanaryClock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> datetime:
        return self.now


class FakeConn:
    def __init__(self) -> None:
        self.fail = False
        self.updates = 0

    def execute(self, sql: str, params: Any = ()) -> int:
        if self.fail:
            raise ReplicatorError("dsql unreachable")
        self.updates += 1
        return 1

    def commit(self) -> None: ...

    def close(self) -> None: ...


def make_canary(applied: list[Optional[canary.Applied]], conn: FakeConn, clock: CanaryClock) -> canary.Canary:
    return canary.Canary(schema="dfr", open_dsql=lambda: conn, read_applied=lambda: applied[0], enabled=True,
                         stall_seconds=300, log=quiet_log(), now=clock)  # type: ignore[arg-type,return-value]


def test_canary_stalls_only_when_a_successful_write_does_not_arrive() -> None:
    clock, conn = CanaryClock(), FakeConn()
    applied: list[Optional[canary.Applied]] = [None]
    c = make_canary(applied, conn, clock)
    c.write()
    assert c.check().stalled is False
    clock.now += timedelta(seconds=301)
    state = c.check()
    assert state.stalled is True and state.writer_ok is True
    # The write arrives: written_at about the write start time, applied a bit later.
    applied[0] = canary.Applied(1, NOW + timedelta(milliseconds=30), NOW + timedelta(seconds=2))
    state = c.check()
    assert state.stalled is False and state.lag_seconds == pytest.approx(1.97)


def test_a_canary_in_a_backlog_is_logged_as_delayed_and_a_real_stall_as_an_error() -> None:
    out = io.StringIO()
    log = configure_logging("INFO", out)
    clock, conn, backlog = CanaryClock(), FakeConn(), {"on": True}
    applied: list[Optional[canary.Applied]] = [None]
    c = canary.Canary(schema="dfr", open_dsql=lambda: conn,  # type: ignore[arg-type]
                      read_applied=lambda: applied[0],  # type: ignore[arg-type,return-value]
                      enabled=True, stall_seconds=300, log=log, now=clock, in_backlog=lambda: backlog["on"])
    c.write()
    clock.now += timedelta(seconds=301)
    assert c.check().stalled is True
    assert '"level": "WARNING", "msg": "canary delayed' in out.getvalue()
    assert "canary stalled" not in out.getvalue()
    backlog["on"] = False                           # nothing applied any more: a real stall
    c.check()
    assert '"level": "ERROR", "msg": "canary stalled' in out.getvalue()
    applied[0] = canary.Applied(1, NOW + timedelta(milliseconds=30), NOW + timedelta(seconds=302))
    assert c.check().stalled is False and "canary flowing again" in out.getvalue()


def test_a_failing_canary_writer_is_not_a_stall() -> None:
    clock, conn = CanaryClock(), FakeConn()
    applied: list[Optional[canary.Applied]] = [canary.Applied(1, NOW, NOW + timedelta(seconds=1))]
    c = make_canary(applied, conn, clock)
    conn.fail = True
    for _ in range(40):
        c.write()
        clock.now += timedelta(seconds=10)
    state = c.check()
    assert state.stalled is False and state.writer_ok is False and state.writer_error == "dsql unreachable"


# --------------------------------------------------------------------------- supervisor isolation and GC math


def test_job_failures_are_isolated_and_fatal_errors_stop_run() -> None:
    out = io.StringIO()
    log = configure_logging("INFO", out)
    fatal: list[BaseException] = []
    sup = Supervisor([], stop=threading.Event(), on_fatal=fatal.append, log=log)

    def broken() -> None:
        raise ValueError("boom")

    def lease_gone() -> None:
        raise ReplicatorError("lease lost")

    def stopping() -> None:
        raise StopJobs()

    job = Job("flaky", 1, broken)
    assert sup.run_job(job) is True and job.failures == 1 and fatal == []
    assert '"msg": "flaky job failed"' in out.getvalue()
    assert sup.run_job(Job("lease", 1, lease_gone)) is False and isinstance(fatal[0], ReplicatorError)
    assert sup.run_job(Job("stop", 1, stopping)) is False and len(fatal) == 1


def test_watermark_cutoff_is_retention_plus_a_week_plus_a_day() -> None:
    cutoff = gc.cutoff_ns(NOW, timedelta(hours=168))
    assert cutoff == int((NOW - timedelta(days=15)).timestamp()) * 1_000_000_000


def test_status_values_are_json() -> None:
    assert json.loads(json.dumps(gc.AuroraCheck(inactive_slots=["x"]).as_cache()))["inactive_slots"] == ["x"]


def test_cleanup_pauses_while_replication_is_behind() -> None:
    """9-9: GC yields the target to the apply path while a shard lags."""
    out = io.StringIO()
    stats = RunStats(Clock())
    run = SimpleNamespace(cfg=SimpleNamespace(concurrency=ConcurrencyConfig(background_pause_lag_seconds=300)),
                          log=configure_logging("INFO", out), stats=stats, stop_event=threading.Event())
    jobs = RunJobs(run)  # type: ignore[arg-type]
    stats.record_poll("s", 299_000)
    assert jobs._lagging() is False
    stats.record_poll("s", 300_000)
    assert jobs._lagging() is True and '"msg": "background cleanup paused: replication is behind"' in out.getvalue()
    assert jobs._gc(lambda db: 10_000) == 0          # not a single round while behind
    stats.record_poll("s", 0)
    assert jobs._lagging() is False and '"msg": "background cleanup resumed"' in out.getvalue()


# --------------------------------------------------------------------------- the status document's shard lag


def rows(*shards: ShardProgress) -> dict[str, ShardProgress]:
    return {s.shard_id: s for s in shards}


def test_a_shard_at_the_tip_after_the_figures_were_taken_is_current() -> None:
    later, earlier = NOW + timedelta(seconds=5), NOW - timedelta(seconds=5)
    found = rows(ShardProgress("a", caught_up_at=later), ShardProgress("b", caught_up_at=earlier),
                 ShardProgress("c"), ShardProgress("d", caught_up_at=NOW))
    figures = {"a": 213_000, "b": 213_000, "c": 9_000, "d": 7_000}
    assert current_shard_lags(figures, NOW, found) == {"a": 0, "b": 213_000, "c": 9_000, "d": 7_000}
    assert current_shard_lags(figures, None, found) == figures         # no time: nothing is newer


def test_closed_shards_pass_their_figure_to_children_not_measured_yet() -> None:
    """A split (p -> c1, c2), a merge of two closed parents (m1, m2 -> mc) and a child of a
    child that was itself read to its end (p -> c2 -> g)."""
    found = rows(ShardProgress("p", closed=True), ShardProgress("c1", ("p",)), ShardProgress("c2", ("p",), closed=True),
                 ShardProgress("g", ("c2",)), ShardProgress("m1", closed=True), ShardProgress("m2", closed=True),
                 ShardProgress("mc", ("m1", "m2")))
    figures = {"p": 50_000, "c1": 0, "m1": 4_000, "m2": 9_000}
    assert current_shard_lags(figures, NOW, found) == {"c1": 0, "g": 50_000, "mc": 9_000}


def test_a_closed_shard_whose_children_are_not_discovered_yet_keeps_its_figure() -> None:
    """``discover`` adds a split's children to the checkpoint within a minute: until then the
    records after the split are visible nowhere else, so the closed parent's figure counts."""
    found = rows(ShardProgress("p", closed=True), ShardProgress("q"))
    assert current_shard_lags({"p": 50_000, "q": 0}, NOW, found) == {"p": 50_000, "q": 0}
    found = rows(ShardProgress("p", closed=True), ShardProgress("q"), ShardProgress("c", ("p",)))
    assert current_shard_lags({"p": 50_000, "q": 0}, NOW, found) == {"q": 0, "c": 50_000}


def test_long_reshard_histories_take_linear_time() -> None:
    """Split-then-merge diamonds share ancestors, and every generation is one more parent: 40
    diamonds would be 2**40 paths walked one by one, and 5,000 generations deeper than Python's
    recursion limit."""
    import time as time_mod

    found = rows(ShardProgress("s0", closed=True))
    for i in range(1, 41):
        found.update(rows(ShardProgress(f"a{i}", (f"s{i - 1}",), closed=True),
                          ShardProgress(f"b{i}", (f"s{i - 1}",), closed=True),
                          ShardProgress(f"s{i}", (f"a{i}", f"b{i}"), closed=i < 40)))
    started = time_mod.monotonic()
    assert current_shard_lags({"s0": 7_000}, NOW, found) == {"s40": 7_000}
    chain = rows(ShardProgress("g0", closed=True),
                 *[ShardProgress(f"g{i}", (f"g{i - 1}",), closed=i < 5000) for i in range(1, 5001)])
    assert current_shard_lags({"g0": 3_000}, NOW, chain) == {"g5000": 3_000}
    assert time_mod.monotonic() - started < 2


def test_children_waiting_for_an_open_parent_and_unknown_shards() -> None:
    """A child of an open parent is not read yet: the parent's own figure counts. A shard the
    checkpoint does not list keeps its figure; one with neither a figure nor a closed parent has none."""
    found = rows(ShardProgress("p"), ShardProgress("c", ("p",)), ShardProgress("idle"))
    assert current_shard_lags({"p": 30_000, "x": 1_000}, NOW, found) == {"p": 30_000, "x": 1_000}
    assert current_shard_lags({}, NOW, {}) == {}


@dataclass
class RecordingSink:
    data: list[Any] = field(default_factory=list)

    def put_metric_data(self, namespace: str, data: Any) -> None:
        self.data.extend(data)

    def value(self, name: str) -> float:
        return next(d["Value"] for d in self.data if d["MetricName"] == name)


def status_jobs(stats: RunStats, progress: dict[str, ShardProgress], *,
                while_reading: Any = lambda: None) -> tuple[RunJobs, RecordingSink, io.StringIO]:
    """``RunJobs`` of a run without a database: the read of the counts calls ``while_reading``
    (what the workers do meanwhile) and finds ``progress`` in the checkpoint table. Also returns
    the sink of the CloudWatch metrics and the log."""
    out = io.StringIO()
    log, sink = configure_logging("DEBUG", out), RecordingSink()
    run = SimpleNamespace(
        cfg=STATUS_CFG, log=log, stats=stats, mappings=PG, retention=RetentionHolder(timedelta(hours=168)),
        floor=datetime.now(timezone.utc) - timedelta(days=1), canary=None, started_at=NOW, owner_id="i-0abc:1:1",
        health=StreamHealth(), first_run_at=None, job_summary=lambda: {}, verifier=None, notify=lambda s, m: None,
        worker_count=2, publisher=MetricsPublisher(sink, "dfr", {"CdcStream": "str-1"}, log),
        notifications=NotificationQueue(None, log))
    jobs = RunJobs(run)  # type: ignore[arg-type]

    def read(fn: Any) -> dict[str, Any]:
        while_reading()
        return {"hold": 0, "hold_oldest_seconds": None, "dlq_pending": 0, "incomplete_tx": 0, "open_tx": 0,
                "chunked_waiting": 0, "progress": progress, "last_dry_run_at": None, "verify": {"mismatching": 0}}

    jobs._read = read  # type: ignore[method-assign]
    return jobs, sink, out


def alive_event(out: io.StringIO) -> dict[str, Any]:
    return next(json.loads(line) for line in out.getvalue().splitlines() if '"msg": "alive"' in line)


def test_the_status_document_and_the_heartbeat_give_the_worker_count() -> None:
    """run adds workers when the stream splits: the count of the moment is in ``status --json``
    and in the 60-second heartbeat."""
    jobs, _, out = status_jobs(RunStats(Clock()), {"a": ShardProgress("a")})
    doc = jobs.status_document()
    assert doc["process"]["workers"] == 2 and alive_event(out)["workers"] == 2


def test_the_status_document_has_the_lag_of_the_moment_it_is_written() -> None:
    """The counts read before the document is written takes seconds on a busy target. A shard
    that reached the tip meanwhile is current in the document and in CloudWatch, and the
    maximum agrees with the per-shard figures."""
    stats = RunStats(Clock())
    stats.record_poll("a", 213_000)
    jobs, sink, out = status_jobs(stats, {"a": ShardProgress("a")}, while_reading=lambda: stats.record_poll("a", 0))
    doc = jobs.status_document()
    assert doc["lag"]["max_millis_behind"] == 0 and doc["lag"]["shard_millis_behind"] == {"a": 0}
    assert sink.value("MillisBehindLatest") == 0 and alive_event(out)["max_millis_behind"] == 0
    assert "shard_behind" not in [r["code"] for r in doc["verdict"]["reasons"]]


def test_the_first_round_start_survives_a_restart_of_run_and_of_its_verify_process() -> None:
    """The grace of tables not verified yet counts from it (``verify_stale``): in run's memory
    only, a restart started the grace over, so a table could stay READY for ever."""
    jobs, _, _ = status_jobs(RunStats(Clock()), {"a": ShardProgress("a")})
    before = (NOW - timedelta(days=2)).isoformat()
    jobs.restore_counters({"verify": {"first_round_started_at": before}})
    assert jobs.status_document()["verify"]["first_round_started_at"] == before       # none started yet
    later = jobs._read

    def restarted(fn: Any) -> dict[str, Any]:
        found = later(fn)
        found["verify"] = {"mismatching": 0, "first_round_started_at": NOW.isoformat()}   # the new process's
        return found

    jobs._read = restarted  # type: ignore[method-assign]
    assert jobs.status_document()["verify"]["first_round_started_at"] == before
    fresh, _, _ = status_jobs(RunStats(Clock()), {"a": ShardProgress("a")})
    fresh.restore_counters({"verify": {"first_round_started_at": "not a time"}})
    assert fresh.status_document()["verify"]["first_round_started_at"] is None


def test_a_closed_shard_does_not_count_in_the_status_document() -> None:
    """The closing batch of ``p`` is committed (the checkpoint says closed) while its worker has
    not dropped it from the statistics yet; its child ``c`` is already being read."""
    stats = RunStats(Clock())
    stats.record_poll("p", 50_000)
    stats.record_poll("c", 0)
    progress = {"p": ShardProgress("p", closed=True), "c": ShardProgress("c", ("p",))}
    jobs, sink, out = status_jobs(stats, progress)
    doc = jobs.status_document()
    assert doc["lag"]["shard_millis_behind"] == {"c": 0} and doc["lag"]["max_millis_behind"] == 0
    assert sink.value("MillisBehindLatest") == 0 and alive_event(out)["max_millis_behind"] == 0


def test_updated_at_is_no_earlier_than_the_figures(monkeypatch: pytest.MonkeyPatch) -> None:
    """``status`` zeroes a figure when a shard's ``caught_up_at`` is after ``updated_at``: the
    time is taken after the counters, never before a figure it could then hide."""
    ticks = iter([NOW + timedelta(seconds=i) for i in range(100)])
    monkeypatch.setattr(jobs_mod, "_now", lambda: next(ticks))
    stats = RunStats(Clock())
    stats.record_poll("a", 9_000)
    read_at: list[datetime] = []
    jobs, _, _ = status_jobs(stats, {"a": ShardProgress("a")},
                             while_reading=lambda: read_at.append(jobs_mod._now()))
    doc = jobs.status_document()
    assert datetime.fromisoformat(doc["updated_at"]) > read_at[0]


def test_the_document_records_the_canary_judgement_of_its_moment() -> None:
    """``lag.canary_in_backlog`` is the D71 rule applied to the document's own figures, so
    ``status`` can bring the shard lag up to date without turning a canary waiting in the backlog
    into ``canary_stalled``."""
    stats = RunStats(Clock())
    stats.record_poll("a", 213_000)
    doc = status_jobs(stats, {"a": ShardProgress("a")})[0].status_document()
    assert doc["lag"]["canary_in_backlog"] is False          # nothing applied in the last minute


# --------------------------------------------------------------------------- what pages, and what a page says


def test_columns_not_replicated_are_published_as_a_metric() -> None:
    """The verdict names them, and a metric counts them for the operator's own monitoring:
    app.items has a DSQL column (tenant) the target lacks, which a rollback would lose."""
    jobs, sink, _ = status_jobs(RunStats(Clock()), {"a": ShardProgress("a")})
    doc = jobs.status_document()
    assert doc["tables"]["columns_not_replicated"] == {"app.items": ["tenant"]}
    assert sink.value("ColumnsNotReplicated") == 1 and sink.value("UnmappedNewTables") == 0


def transitions(*assessments: Any) -> list[tuple[str, str]]:
    """The notifications ``run`` sends as its verdict goes through ``assessments``."""
    sent: list[tuple[str, str]] = []
    run = SimpleNamespace(cfg=STATUS_CFG, log=quiet_log(), notify=lambda s, m: sent.append((s, m)))
    jobs = RunJobs(run)  # type: ignore[arg-type]
    for assessment in assessments:
        jobs._transition(assessment)
    return sent


def assess(**changes: Any) -> Any:
    """The verdict of a healthy run that has never had a rollback dry run, with ``changes``."""
    return evaluate(healthy(dry_run={"days_ago": 45, "never": True}, **changes), now=NOW)


def test_data_a_rollback_would_lose_notifies_although_the_verdict_stays_degraded() -> None:
    """The verdict can stay DEGRADED for long (a hold that will not clear). A difference found by
    verification, or a DSQL table or column the target does not get, then changed nothing a
    notification waited for."""
    held = assess(counts__hold=1)
    assert held.verdict is Verdict.DEGRADED and held.codes == ("hold", "dry_run_overdue")
    drift = assess(counts__hold=1, verify__mismatching=2, tables__unmapped_new=1)
    assert drift.verdict is Verdict.DEGRADED
    [(subject, body)] = transitions(held, drift)
    assert subject == "replication DEGRADED: verify_mismatch, unmapped_new"
    assert body.startswith("A rollback now would lose data (verify_mismatch, unmapped_new); the verdict stays "
                           "DEGRADED.\n")
    # Each reason with its code, then next: with its note and its commands, as status prints them.
    lines = body.splitlines()
    at = lines.index("- 2 tables differed from DSQL at their last verification [verify_mismatch]")
    assert lines[at + 1:at + 3] == [f"  next: [host] {ACTIONS['verify_mismatch']}:",
                                    '    dfr verify --tables "<table>"']     # the document names them in run
    assert f"  next: [host] {ACTIONS['dry_run_overdue']}:" in lines and "    dfr rollback --dry-run" in lines
    assert "- no rollback dry run for 45 days [dry_run_overdue]" in lines and "drill" not in body
    assert "→" not in body and "action:" not in body
    # Once known, or for reasons that lose nothing, there is nothing new to say.
    assert transitions(drift, assess(counts__hold=1, verify__mismatching=3, tables__unmapped_new=1)) == []
    assert transitions(held, assess(counts__hold=2)) == []


def test_a_verdict_change_lists_each_reason_with_what_to_do() -> None:
    [(subject, body)] = transitions(evaluate(healthy(), now=NOW, first_run_at=NOW), assess(counts__dlq_pending=12))
    assert subject == "replication BROKEN"
    lines = body.splitlines()
    assert lines[:4] == ["Verdict changed from READY to BROKEN.",
                         "- 12 dead-letter records are pending [dlq_threshold]",
                         f"  next: [host] {ACTIONS['dlq_threshold']}:", "    dfr admin dlq"]
    from .runnable_checks import rendered_problems

    assert rendered_problems("\n".join(line[2:] if line.startswith("  next:") else line for line in lines)) == []


def test_a_page_names_its_fallback() -> None:
    """Two fallbacks on one SNS topic used to send the same "dsql-fallback-replicator:
    replication BROKEN". SNS refuses a subject that is not ASCII or is 100 characters or more."""
    subject, body = page(STATUS_CFG, "i-0abc123def4567890:4242:1800000000", "replication BROKEN", "Verdict changed.")
    assert subject == "dfr str-1: replication BROKEN"
    lines = body.splitlines()
    assert lines[0] == ("the replicator on i-0abc123def4567890: DSQL cluster abc (CDC stream str-1) into "
                        "aurora-postgresql db.cluster-x.ap-northeast-2.rds.amazonaws.com:5432/app")
    assert "Verdict changed." in lines and lines[-1] == "Details: dfr status on i-0abc123def4567890"
    assert sns_subject("dfr str-1: lag → 5s\n" + "x" * 200) == ("dfr str-1: lag ? 5s?" + "x" * 200)[:99]


def test_run_sends_its_notifications_as_pages() -> None:
    """Every notification the replicator sends (verdict changes, a failed CDC stream, replication
    stopping) goes through Replication.notify: it is what names the fallback."""
    from dsql_fallback_replicator.apply.replication import Replication

    sent: list[tuple[str, str]] = []
    run = SimpleNamespace(cfg=STATUS_CFG, owner_id="i-0abc123def4567890:4242:1800000000",
                          notifications=SimpleNamespace(send=lambda subject, body: sent.append((subject, body))))
    Replication.notify(run, "replication stopped",  # type: ignore[arg-type]
                       "the replicator on i-0abc123def4567890 stopped: lease lost")
    [(subject, body)] = sent
    assert subject == "dfr str-1: replication stopped"
    lines = body.splitlines()
    assert lines[0].startswith("the replicator on i-0abc123def4567890: DSQL cluster abc (CDC stream str-1) into ")
    assert "the replicator on i-0abc123def4567890 stopped: lease lost" in lines
    assert lines[-1] == "Details: dfr status on i-0abc123def4567890"


def test_sns_gets_the_subject_it_accepts() -> None:
    sent: list[dict[str, Any]] = []
    client = SimpleNamespace(publish=lambda **kwargs: sent.append(kwargs))
    SnsNotifier(client, "arn:aws:sns:ap-northeast-2:111122223333:dfr").publish("dfr s: x → y", "a → b")
    assert sent[0]["Subject"] == "dfr s: x ? y" and sent[0]["Message"] == "a → b"
