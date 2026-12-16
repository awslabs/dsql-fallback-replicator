# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Batch F's review (F-2, F-04, F-UX-03): on a database others use (target.existing) the inactive
replication slots are its owner's. Not the status screen only: run's SNS and log notices, its
WARNING event of the slots and ``status --json`` give no slot-drop command and no write shell
either (STYLE rule 46, NC-40); in clone mode they keep the drop as before."""

from __future__ import annotations

import io
import json
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from dsql_fallback_replicator.cli.status_cmd import to_json
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.supervisor import gc
from dsql_fallback_replicator.supervisor.health import evaluate
from dsql_fallback_replicator.supervisor.jobs import RunJobs, notice_lines

from . import test_status as status

NOW = datetime(2026, 12, 2, 5, 12, tzinfo=timezone.utc)
SOURCE = {"cluster_id": "abc", "cdc_stream_id": "str-1",
          "kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr"}
SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-AbCdEf"
CLONE = ReplicatorConfig.model_validate({
    "source": SOURCE,
    "target": {"engine": "aurora-postgresql", "host": "db.cluster-x.ap-northeast-2.rds.amazonaws.com",
               "database": "app", "credentials": {"secret_arn": SECRET}}})
EXISTING = ReplicatorConfig.model_validate({
    "source": SOURCE, "baseline": {"mode": "snapshot"},
    "target": {"engine": "aurora-postgresql", "host": "reporting-db.cluster-x.ap-northeast-2.rds.amazonaws.com",
               "database": "app", "existing": "reporting-db", "credentials": {"secret_arn": SECRET}}})
SLOTS = ["old_dms_slot", "dfr_slot"]
DROP = "pg_drop_replication_slot"


def doc(**changes: Any) -> dict[str, Any]:
    base = {"process": {"alive": True}, "frozen_at": None,
            "lag": {"canary_seconds": 1.2, "canary_stalled": False, "canary_writer_ok": True},
            "counts": {"hold": 0, "dlq_pending": 0, "incomplete_tx": 0},
            "tables": {"ok": 3, "warnings": 0, "infeasible": 0, "excluded": 0, "unmapped_new": 0},
            "stream": {"status": "ACTIVE"}, "invariants": {"record_balance_ok": True, "lww_skip_ratio_anomaly": False},
            "aurora": {"inactive_slots": list(SLOTS)}, "sentinel": False, "verify": None, "dry_run": None}
    base.update(changes)
    return base


class Run:
    """What RunJobs needs of run: its configuration, the notices it sends, and the log."""

    def __init__(self, cfg: ReplicatorConfig) -> None:
        self.sent: list[tuple[str, str]] = []
        self.out = io.StringIO()
        self.cfg, self.log = cfg, configure_logging("INFO", self.out)

    def notify(self, subject: str, message: str) -> None:
        self.sent.append((subject, message))


def _notices(cfg: ReplicatorConfig) -> str:
    """The notice run sends when the slots make the verdict DEGRADED (its second evaluation)."""
    run = Run(cfg)
    jobs = RunJobs(run)  # type: ignore[arg-type]
    ready, slots = evaluate(doc(aurora={"inactive_slots": []}), now=NOW), evaluate(doc(), now=NOW)
    assert "inactive_slots" in slots.codes
    for assessment, seconds in ((ready, 0), (slots, 60), (slots, 120)):
        jobs._transition(assessment, now=NOW + timedelta(seconds=seconds))
    assert run.sent, "no notice was sent"
    return "\n".join(body for _, body in run.sent)


def test_run_s_notice_on_a_database_others_use_names_its_owner_and_drops_nothing() -> None:
    text = _notices(EXISTING)
    assert DROP not in text and "--write" not in text, text
    assert "they keep WAL on reporting-db: ask its owner whether each is still used" in text, text


def test_run_s_notice_on_the_clone_keeps_the_drop() -> None:
    text = _notices(CLONE)
    assert f"dfr shell target --write -c \"SELECT {DROP}('<name>')\"" in text, text      # no document here


@pytest.mark.parametrize("cfg, dropped", [(EXISTING, False), (CLONE, True)])
def test_notice_lines_takes_the_owner_s_words_when_told_the_database(cfg: ReplicatorConfig, dropped: bool) -> None:
    existing = cfg.target.existing
    lines = "\n".join(notice_lines(evaluate(doc(), now=NOW), doc(), existing=existing))
    assert (DROP in lines) is dropped and ("--write" in lines) is dropped, lines


@pytest.mark.parametrize("cfg, dropped", [(EXISTING, False), (CLONE, True)])
def test_the_slots_warning_event_drops_nothing_on_a_database_others_use(
        cfg: ReplicatorConfig, dropped: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    run = Run(cfg)
    jobs = RunJobs(run)  # type: ignore[arg-type]
    monkeypatch.setattr(jobs, "_read", lambda fn: gc.AuroraCheck(inactive_slots=list(SLOTS)))
    jobs.job_aurora()
    [event] = [json.loads(line) for line in run.out.getvalue().splitlines() if "inactive replication slots" in line]
    assert (DROP in event["action"]) is dropped, event
    if not dropped:
        assert event["action"] == "they keep WAL on reporting-db: ask its owner whether each is still used"


@pytest.mark.parametrize("cfg, dropped", [(EXISTING, False), (CLONE, True)])
def test_status_json_drops_nothing_on_a_database_others_use(cfg: ReplicatorConfig, dropped: bool) -> None:
    cache = status._with(aurora__inactive_slots=list(SLOTS))
    result = status.report(cfg=cfg, cache=cache)
    [reason] = [r for r in to_json(result)["reasons"] if r["code"] == "inactive_slots"]
    text = json.dumps(reason)
    assert (DROP in text) is dropped and ("--write" in text) is dropped, text
    if not dropped:
        assert reason["commands"] == [] and reason["note"].startswith("they keep WAL on reporting-db")
