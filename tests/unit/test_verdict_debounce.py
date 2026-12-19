# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""run's notices of a verdict change, debounced (D18, F62): a hold counts only from two minutes
old, DEGRADED is told on its second evaluation in a row a minute apart, BROKEN at once, and a
recovery only to subscribers who were told of the worse verdict."""

from __future__ import annotations

import io
import json
from datetime import datetime, timedelta, timezone
from typing import Any

from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.supervisor.health import Assessment, Verdict, evaluate
from dsql_fallback_replicator.supervisor.jobs import DEGRADED_NOTICE_AFTER, RunJobs

NOW = datetime(2026, 12, 2, 5, 12, tzinfo=timezone.utc)
CFG = ReplicatorConfig.model_validate({
    "source": {"cluster_id": "abc", "cdc_stream_id": "str-1",
               "kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr"},
    "target": {"engine": "aurora-postgresql", "host": "db.cluster-x.ap-northeast-2.rds.amazonaws.com",
               "database": "app",
               "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-AbCdEf"}},
})


def doc(**counts: Any) -> dict[str, Any]:
    return {"process": {"alive": True}, "frozen_at": None,
            "lag": {"canary_seconds": 1.2, "canary_stalled": False, "canary_writer_ok": True},
            "counts": {"hold": 0, "dlq_pending": 0, "incomplete_tx": 0, **counts},
            "tables": {"ok": 3, "warnings": 0, "infeasible": 0, "excluded": 0, "unmapped_new": 0},
            "stream": {"status": "ACTIVE"}, "invariants": {"record_balance_ok": True, "lww_skip_ratio_anomaly": False},
            "aurora": {"inactive_slots": []}, "sentinel": False, "verify": None, "dry_run": None}


READY = evaluate(doc(), now=NOW)
DEGRADED = evaluate(doc(hold=2, hold_oldest_seconds=300), now=NOW)
BROKEN = evaluate(doc(dlq_pending=50), now=NOW)


class Run:
    """What RunJobs needs of run to notify: the notices it sends, and the log."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []
        self.out = io.StringIO()
        self.cfg, self.log = CFG, configure_logging("INFO", self.out)

    def notify(self, subject: str, message: str) -> None:
        self.sent.append((subject, message))


def told(*steps: tuple[Assessment, float]) -> tuple[list[str], Run]:
    """The subjects run sends as the verdict goes through ``steps`` (assessment, seconds after NOW)."""
    run = Run()
    jobs = RunJobs(run)  # type: ignore[arg-type]
    for assessment, seconds in steps:
        jobs._transition(assessment, now=NOW + timedelta(seconds=seconds))
    return [subject for subject, _ in run.sent], run


def test_a_hold_counts_only_from_two_minutes_old() -> None:
    assert evaluate(doc(hold=3, hold_oldest_seconds=119.9), now=NOW).codes == ()
    assert evaluate(doc(hold=3, hold_oldest_seconds=120), now=NOW).codes == ("hold",)
    assert evaluate(doc(hold=3), now=NOW).codes == ("hold",)          # an age not known counts


def test_degraded_is_told_on_its_second_evaluation_a_minute_apart() -> None:
    assert told((READY, 0), (DEGRADED, 60))[0] == []                         # once: a hold that clears in a minute
    assert told((READY, 0), (DEGRADED, 60), (READY, 120))[0] == []           # and never told it recovered
    assert told((READY, 0), (DEGRADED, 60), (DEGRADED, 120))[0] == ["replication DEGRADED"]
    # Two evaluations closer together than the status job's minute (a test's short intervals) wait.
    soon = DEGRADED_NOTICE_AFTER.total_seconds() - 1
    assert told((READY, 0), (DEGRADED, 60), (DEGRADED, 60 + soon))[0] == []
    assert told((READY, 0), (DEGRADED, 60), (DEGRADED, 60 + soon), (DEGRADED, 120))[0] == ["replication DEGRADED"]
    # A worse one in between counts as the second: DEGRADED, then BROKEN at once.
    assert told((READY, 0), (DEGRADED, 60), (BROKEN, 61))[0] == ["replication BROKEN"]


def test_broken_is_told_at_once_and_recovery_only_after_a_notice() -> None:
    subjects, run = told((READY, 0), (BROKEN, 60), (READY, 120))
    assert subjects == ["replication BROKEN", "replication READY"]
    assert run.sent[1][1].splitlines()[0] == "Verdict changed from BROKEN to READY."
    # run started BROKEN (the baseline): nobody was told, so the recovery is no news either.
    assert told((BROKEN, 0), (READY, 60))[0] == []
    # Told DEGRADED, then BROKEN, then DEGRADED again: each change after a notice is told.
    subjects, _ = told((READY, 0), (DEGRADED, 60), (DEGRADED, 120), (BROKEN, 180), (DEGRADED, 240))
    assert subjects == ["replication DEGRADED", "replication BROKEN", "replication DEGRADED"]


def test_the_verdict_event_carries_the_codes() -> None:
    _, run = told((READY, 0), (DEGRADED, 60))
    events = [json.loads(line) for line in run.out.getvalue().splitlines() if '"msg": "verdict"' in line]
    assert [e["codes"] for e in events] == [[], ["hold"]]
    assert events[1]["verdict"] == "DEGRADED" and events[1]["before"] == "READY"


def test_a_notice_lists_codes_and_commands_on_lines_of_their_own() -> None:
    _, run = told((READY, 0), (BROKEN, 60))
    [(subject, body)] = run.sent
    assert subject == "replication BROKEN" and body.splitlines() == [
        "Verdict changed from READY to BROKEN.",
        "- 50 dead-letter records are pending [dlq_threshold]",
        "  next: [host] see the dead letters:",            # tagged (the 2026-12-18 skeleton)
        "    dfr admin dlq"]
    assert BROKEN.verdict is Verdict.BROKEN


def test_the_minute_is_the_status_job_s_interval() -> None:
    """Tests run the status job every fraction of a second: the second evaluation is still the
    one that tells."""
    run = Run()
    jobs = RunJobs(run)  # type: ignore[arg-type]
    jobs.jobs({"status": 0.3})
    for assessment, seconds in ((READY, 0), (DEGRADED, 0.3), (DEGRADED, 0.6)):
        jobs._transition(assessment, now=NOW + timedelta(seconds=seconds))
    assert [subject for subject, _ in run.sent] == ["replication DEGRADED"]
    assert DEGRADED_NOTICE_AFTER == timedelta(seconds=54)
