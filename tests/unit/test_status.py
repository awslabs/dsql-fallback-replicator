# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``status`` without a database: verdict assembly, time to data loss, layout, JSON (task 9.1)."""

from __future__ import annotations

import copy
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli.status_cmd import (
    ACTIONS,
    STATUS_SCHEMA_VERSION,
    WIDTH,
    Inputs,
    assemble,
    render,
    to_json,
)
from dsql_fallback_replicator.supervisor.health import COMMANDS, action_for, commands_for

from .runnable_checks import problems, problems_in, rendered_problems
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.exit_codes import StatusExitCode
from dsql_fallback_replicator.meta import verify_log
from dsql_fallback_replicator.meta.lease import LeaseState
from dsql_fallback_replicator.runnable import HOST_CONFIG
from dsql_fallback_replicator.source.retention import ShardProgress
from dsql_fallback_replicator.supervisor import verify as verify_mod
from dsql_fallback_replicator.supervisor.health import Verdict

NOW = datetime(2026, 11, 1, 14, 32, 10, tzinfo=timezone.utc)
CREATED = NOW - timedelta(days=30)
LABEL = HOST_CONFIG          # the service's configuration: no title by default (D34)
CFG = ReplicatorConfig.model_validate({
    "source": {"cluster_id": "abc", "cdc_stream_id": "str-1",
               "kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr"},
    "target": {"engine": "aurora-postgresql", "host": "db.cluster-x.ap-northeast-2.rds.amazonaws.com",
               "database": "app",
               "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr"}},
})
TOPIC = "arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts"
NOTIFIED = CFG.model_copy(update={"observability": CFG.observability.model_copy(update={"sns_topic_arn": TOPIC})})
VERIFIED = {"enabled": True, "tables": 45, "verified": 45, "unverified": 0, "mismatching": 0,
            "oldest_last_match_at": (NOW - timedelta(hours=3)).isoformat(), "oldest_table": "app.orders"}

CACHE: dict[str, Any] = {
    "version": 1, "updated_at": (NOW - timedelta(seconds=12)).isoformat(),
    "process": {"alive": True, "pid": 4123, "started_at": (NOW - timedelta(days=3, hours=2)).isoformat(),
                "lease_owner": "i-0abc:4123:1", "replicator_version": "0.1.0"},
    "lag": {"canary_enabled": True, "canary_seconds": 1.8, "canary_stalled": False, "canary_writer_ok": True,
            "max_millis_behind": 1200, "last_applied_at": (NOW - timedelta(seconds=4)).isoformat(),
            "shard_millis_behind": {"shardId-000000000001": 1200}},
    "throughput": {"received_1m": 1300, "rows_1m": 1204, "rows_1h": 61330},
    "counts": {"chunked_waiting": 0},
    "tables": {"ok": 45, "warnings": 0, "infeasible": 0, "excluded": 1, "unmapped_new": 0, "unmapped_new_tables": [],
               "listed": [{"table": "app.audit", "classification": "excluded", "target": None, "reasons": [],
                           "warnings": []}]},
    "verify": VERIFIED,          # the replicator's document always has the block
    "stream": {"status": "ACTIVE", "error": None},
    "retention": {"hours": 168},
    "ledger": {"untracked_records": 0},
    "invariants": {"record_balance_ok": True, "record_balance": 0, "lww_skip_ratio_anomaly": False},
    "aurora": {"inactive_slots": []},
    "dry_run": None, "sentinel": False, "jobs": {"canary": {"runs": 10, "failures": 0, "last_error": None}},
}


FROZEN_AT = NOW - timedelta(minutes=1)


def lease_state(*, alive: bool = True, frozen: bool = False, age: float = 5.0) -> LeaseState:
    return LeaseState("i-0abc:4123:1", "i-0abc", NOW - timedelta(days=3), NOW - timedelta(seconds=age),
                      age if alive else 3600.0, 60, 100, FROZEN_AT if frozen else None,
                      "rollback" if frozen else None, "rollback --apply" if frozen else None)


def shards(last_arrival: datetime = NOW - timedelta(seconds=2),
           parent_arrival: datetime = NOW - timedelta(seconds=5)) -> dict[str, ShardProgress]:
    return {
        "shardId-000000000000": ShardProgress("shardId-000000000000", (), "49", parent_arrival, None, True),
        "shardId-000000000001": ShardProgress("shardId-000000000001", ("shardId-000000000000",), "50", last_arrival,
                                              None, False),
        "shardId-000000000002": ShardProgress("shardId-000000000002", ("shardId-000000000000",), None, None, None,
                                              False),
    }


def inputs(*, cache: Optional[dict[str, Any]] = CACHE, alive: bool = True, frozen: bool = False, holds: int = 0,
           dlq_pending: int = 0, incomplete: int = 0, sentinel: bool = False,
           progress: Optional[dict[str, ShardProgress]] = None, cache_age: float = 12.0,
           last_dry_run_at: Optional[datetime] = NOW - timedelta(days=3), details: Optional[dict[str, Any]] = None,
           applied: Optional[tuple[datetime, Optional[datetime]]] = None) -> Inputs:
    """``applied``: the newest rollback apply (started, finished); by default on a frozen target
    one that started at the freeze and finished 5 seconds later."""
    if frozen and applied is None:
        applied = (FROZEN_AT, FROZEN_AT + timedelta(seconds=5))
    return Inputs(lease_state(alive=alive, frozen=frozen), copy.deepcopy(cache) if cache else None, cache_age,
                  progress if progress is not None else shards(), CREATED, NOW - timedelta(days=60), holds,
                  130.0 if holds else None, dlq_pending, {"open": 0, "complete": 9, "incomplete": incomplete,
                                                          "acked": 0}, sentinel, details or {},
                  last_dry_run_at=last_dry_run_at, last_apply=applied)


def report(now: datetime = NOW, cfg: ReplicatorConfig = CFG, **kwargs: Any) -> Any:
    return assemble(cfg, inputs(**kwargs), config_label=LABEL, now=now)


def test_ready_layout() -> None:
    """The 2026-12-18 redesign: READY with every table verified is line 1 alone, with or without
    an SNS topic (G07-status-ready-safe); --verbose adds the figure rows under a blank line,
    and no next: as nothing is to be done."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    assert render(report(cache=cache, cfg=NOTIFIED)).splitlines() == [
        "READY  replication is current; every table matches DSQL"]
    assert render(report(cache=cache)).splitlines() == [
        "READY  replication is current; every table matches DSQL"]
    text = render(report(cache=cache), verbose=True)
    assert text.splitlines()[:17] == [
        "READY  replication is current; every table matches DSQL",
        "",
        # Moments as output.when writes them, today's at the minute (STYLE rule 4); the Kinesis
        # retention in hours, its AWS and configuration unit.
        "  Lag                 1.8s · last change applied 14:32 UTC (4s ago)",
        "  Changes applied     61,330 in the last hour",
        "  Not applied yet     0 held · 0 dead letters · 0 incomplete transactions",
        "  Tables              45 replicated · 1 excluded",
        "  Last verified       45 of 45 tables verified",
        "                      · oldest match 11:32 UTC (3h ago): app.orders",
        "  CDC stream          ACTIVE",
        "  Service             pid 4123 · up 3d 2h",
        "  Safety margin       6d 23h until unapplied changes expire (retention 168h)",
        "  Notices             no SNS topic: nobody is told when the verdict changes",
        "  Updated             14:31 UTC (12s ago)",
        "",
        "  Kinesis shards (2 of 3 active):",               # a heading ends in a colon (V2-05)
        "    shardId-000000000000  closed (fully consumed)",
        "                          last record 14:32 UTC (5s ago)",
    ]
    assert "next:" not in text
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    assert "  Notices             verdict changes go to dfr-alerts (ap-northeast-2)" in render(
        report(cache=cache, cfg=NOTIFIED), verbose=True).splitlines()


def test_a_rehearsal_s_configuration_is_named_by_default() -> None:
    """D34: the title is shown without --verbose when the configuration is not the service's,
    and counts in the 30 lines; the service's own has none (canonical 1)."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    rehearsal = assemble(NOTIFIED, inputs(cache=cache), config_label="rehearsal.yaml", now=NOW)
    assert render(rehearsal).splitlines() == [
        "dfr 0.1.0 status: rehearsal.yaml",
        "READY  replication is current; every table matches DSQL"]
    assert render(report(cache=cache, cfg=NOTIFIED)).splitlines()[0].startswith("READY  ")


def test_no_sns_topic_is_a_note_not_a_reason() -> None:
    """D48: nothing alerts when run or the host stops, and without a topic nobody is told of a
    verdict change either. A note: no code, no change to the verdict or the exit code."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    without, with_topic = report(cache=cache), report(cache=cache, cfg=NOTIFIED)
    assert without.assessment == with_topic.assessment and without.exit_code == 0
    assert to_json(without)["notifications"] == {"sns_topic_arn": None}
    assert to_json(with_topic)["notifications"] == {"sns_topic_arn": TOPIC}
    # Never on a default screen (the 2026-12-18 redesign: only what blocks); --verbose's Notices
    # row keeps it, on every verdict.
    for other in (without, report(holds=1), report(alive=False), report(frozen=True)):
        assert "SNS" not in render(other) and "notices" not in render(other)
    assert "  Notices             no SNS topic: nobody is told when the verdict changes" in render(
        report(holds=1), verbose=True).splitlines()
    assert "Notices" in render(with_topic, verbose=True)


def test_a_run_document_without_its_time_shows_a_dash() -> None:
    """run has always written updated_at (since status_cache came in, 1de8511), so only a
    malformed document has none. It shows "-", as "Last applied" does, not the word None."""
    cache = copy.deepcopy(CACHE)
    del cache["updated_at"]
    text = render(report(cache=cache), verbose=True)
    assert "  Updated             -" in text.splitlines() and "None" not in text


def test_degraded_lists_reasons_with_commands_on_lines_of_their_own() -> None:
    """The 2026-12-18 redesign: line 1 is the first reason, a ✗ row each for the others (no label,
    no [code], no → note), and one next: with its command at indent 4 (D108). --verbose has the
    same rows, then the figures under a Reasons row of every code."""
    text = render(report(holds=3, dlq_pending=1))
    assert text.splitlines() == [
        "DEGRADED  3 records wait on a UNIQUE conflict",
        "  ✗ 1 dead-letter record is pending",
        "",
        "next: [host] see the holds:",
        "    dfr status --verbose",
    ]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    verbose = render(report(holds=3, dlq_pending=1), verbose=True)
    # Each count whole on a line: a wrap breaks only at the " · " (S8, the 2026-12-07 output review).
    assert ("  Not applied yet     3 held (oldest 2m 10s) · 1 dead letter ·\n"
            "                      0 incomplete transactions\n") in verbose
    assert verbose.splitlines()[:4] == [*text.splitlines()[:3], "  Reasons             hold · dlq_pending"]
    assert verbose.splitlines()[-3:] == text.splitlines()[-3:]          # next: last


def test_a_hold_younger_than_two_minutes_is_not_a_reason() -> None:
    """D18: a value on its way to being freed held a record for seconds, and the verdict and run's
    notices flapped with it. The count stays on the --verbose row."""
    from dataclasses import replace as dc_replace

    young = assemble(CFG, dc_replace(inputs(holds=2), hold_oldest_seconds=119.0), config_label="p", now=NOW)
    assert young.assessment.codes == ()
    assert "2 held (oldest 1m 59s)" in render(young, verbose=True)
    old = assemble(CFG, dc_replace(inputs(holds=2), hold_oldest_seconds=120.0), config_label="p", now=NOW)
    assert old.assessment.codes == ("hold",)


def test_the_hold_action_does_not_promise_that_every_hold_resolves() -> None:
    """A hold clears only when a later change frees the value. When DSQL lacks a UNIQUE
    constraint the target has and accepted a duplicate, no change on its way frees it, and after the
    hold timeout the record is a dead letter. The action says how long to wait and where a hold
    that stays is explained: --verbose's holds say what it is and the setting that ends it (V2-10 c
    of the 2026-12-09 visual style v2: a note of at most 2 lines, the explanation where it is read)."""
    from dsql_fallback_replicator.cli.status_cmd import _HOLD_GUIDANCE

    action = ACTIONS["hold"]
    assert "other record arrives" not in action
    assert action == "wait a few minutes; for one that stays, see the holds" and [
        c.text for c in COMMANDS["hold"]] == ["dfr status --verbose"]
    assert "usually a value DSQL accepted twice" in _HOLD_GUIDANCE and "policy.hold_timeout_seconds" in _HOLD_GUIDANCE


def test_verbose_holds_name_their_constraint_and_what_to_do() -> None:
    """The constraint is what the operator looks up to find the other row; the lines under the
    list say when a hold will not clear by itself and what to do then."""
    from dataclasses import replace as dc_replace

    details = {"holds": [
        {"table": "app.users", "pk": "42", "held_since": (NOW - timedelta(minutes=40)).isoformat(),
         "constraint": "users_email_key"},
        {"table": "app.users", "pk": "43", "held_since": (NOW - timedelta(minutes=2)).isoformat(),
         "constraint": None},
    ]}
    result = assemble(CFG, dc_replace(inputs(holds=2), details=details), config_label="p", now=NOW)
    lines = render(result, verbose=True).splitlines()
    start = lines.index("  Oldest holds:")
    # The note is a lowercase fragment with no final period (STYLE rule 2), its citation whole.
    assert lines[start + 1:start + 9] == [
        "    app.users pk=42 on users_email_key since 13:52 UTC (40m ago)",
        "    app.users pk=43 since 14:30 UTC (2m ago)",            # a constraint name not found in the error
        "      → one older than a few minutes with no lag is usually a value DSQL",
        "        accepted twice (it lacks the constraint, or the target's collation",
        "        equates the values), or the change that frees it is a dead letter:",
        "        fix the data in DSQL or review the target constraint; after",
        "        policy.hold_timeout_seconds the hold is a dead letter",
        "        (runbook, Holds); keys show 30 characters",
    ]
    assert WIDTH == 76 and all(len(line) <= WIDTH for line in lines)
    assert "Oldest holds" not in render(report(), verbose=True)


def test_without_run_the_first_reason_says_so() -> None:
    result = report(alive=False)
    assert result.assessment.verdict is Verdict.BROKEN and result.exit_code == StatusExitCode.BROKEN
    # One next: dfr start; the log is the next screen's (dfr start's own end says where to look).
    assert render(result).splitlines() == ["BROKEN  replication is not running",
                                           "",
                                           "next: [host] start replication:",
                                           "    dfr start"]
    assert "  Service             not running (1h)" in render(result, verbose=True).splitlines()


def test_status_before_run_ever_ran() -> None:
    result = report(cache=None, alive=False, progress={})
    text = render(result, verbose=True)
    assert result.assessment.codes == ("process_down",)
    assert "unknown (Kinesis retention not read yet)" in text
    assert "not yet (the replicator has not written its status)" in text


def test_frozen_wins_and_exits_4() -> None:
    """D95: the freeze is said with its time; nothing else is a reason. Before, run's health rules
    kept going: "run is not running → systemctl start", a countdown to data loss, then admin resync
    and a rollback rehearsal, all refused on a frozen target."""
    result = report(frozen=True, holds=1)
    assert result.assessment.verdict is Verdict.FROZEN and result.exit_code == 4
    text = render(result)
    # What the freeze left unapplied is a ! row (the application on the target lacks it); the
    # return to DSQL is help's to explain (FE5), from its precondition.
    assert text.splitlines() == [
        "FROZEN  rollback completed at 14:31 UTC (55s ago)",
        "  ! left at the freeze: 1 hold, listed with --verbose",
        "",
        "next: [host] once the application is back on DSQL, read how to return:",
        "    dfr help frozen"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    lines = render(result, verbose=True).splitlines()
    assert "  Reasons             frozen" in lines
    # run's last document is from before the freeze: its lag and throughput are not current.
    assert ["  Lag                 n/a (frozen) · last change applied 14:32 UTC (4s ago)"] == lines[lines.index(
        next(line for line in lines if line.startswith("  Lag "))):][:1]
    at = lines.index("  Left at the freeze  1 held (oldest 2m 10s) · 0 dead letters ·")
    assert lines[at + 1] == "                      0 incomplete transactions"
    # Nothing replicates any more: no throughput, verification or data-loss lines to act on.
    assert not [line for line in lines if line.startswith(("  Changes applied", "  Last verified",
                                                            "  Safety margin", "  Notices"))]
    assert all(len(line) <= WIDTH for line in lines)
    # Forty days on, with run long gone, the data-loss horizon passed and no dry run: still only the freeze.
    later = report(now=NOW + timedelta(days=40), frozen=True, alive=False, last_dry_run_at=None,
                   progress=shards(last_arrival=NOW - timedelta(days=3), parent_arrival=NOW - timedelta(days=4)))
    assert later.assessment.codes == ("frozen",) and later.exit_code == 4
    assert render(later).splitlines()[0] == "FROZEN  rollback completed at 2026-11-01 14:31 UTC (40d 55s ago)"
    text = render(later, verbose=True)
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    assert "systemctl" not in text and "snapshot" not in text and "--dry-run" not in text and "EXPIRED" not in text
    document = to_json(later)
    assert document["headroom"]["seconds"] < 0                    # the JSON keeps the figures
    assert (document["frozen_by"], document["frozen_reason"]) == ("rollback", "rollback --apply")    # added: who


def test_a_cutback_that_stopped_after_the_freeze_is_not_completed() -> None:
    """The freeze is the first step of rollback --apply (D37). When the sequence or trigger step
    failed, status said "cutback completed" all the same, and the runbook says to point the
    application at the target when it does: its first inserts then collide on keys."""
    result = report(frozen=True, applied=(FROZEN_AT, None))
    assert result.assessment.codes == ("cutback_unfinished", "frozen") and result.exit_code == 4
    assert render(result).splitlines() == [
        "FROZEN  rollback not finished; frozen at 14:31 UTC (1m ago)",
        "  ✗ rollback --apply has not finished: sequences or triggers may not be",
        "    ready for the application's writes",
        "",
        "next: [host] finish the rollback before the application writes:",
        "    dfr rollback",
    ]
    document = to_json(result)
    assert document["cutback"] == {"started_at": FROZEN_AT.isoformat(), "finished_at": None}
    assert [r["code"] for r in document["reasons"]] == ["cutback_unfinished", "frozen"]
    # Finished by a later rollback --apply: completed, at the time it finished.
    done = report(frozen=True, applied=(NOW - timedelta(seconds=20), NOW - timedelta(seconds=10)))
    assert render(done).splitlines()[0] == "FROZEN  rollback completed at 14:32 UTC (10s ago)"
    assert to_json(done)["cutback"]["finished_at"] == (NOW - timedelta(seconds=10)).isoformat()
    assert to_json(report())["cutback"] is None                       # not frozen: not read


def test_status_verbose_on_a_frozen_target_has_no_countdown_and_no_hold_advice() -> None:
    """The freeze points to status --verbose for what it left. That view still counted down to
    data loss per shard ("loss in 11h 58m") and said a hold becomes a dead letter after the
    timeout and to fix the data in DSQL: nothing applies or dead-letters a hold any more."""
    details = {"holds": [{"table": "app.orders", "pk": "[7]", "held_since": (NOW - timedelta(days=6)).isoformat(),
                          "constraint": "uq_orders_ref"}], "dlq_by_table": [], "incomplete_tx": []}
    progress = shards(last_arrival=NOW - timedelta(days=6, hours=12), parent_arrival=NOW - timedelta(days=6, hours=13))
    text = render(report(frozen=True, holds=1, details=details, progress=progress), verbose=True)
    lines = text.splitlines()
    assert "loss in" not in text and "hold_timeout_seconds" not in text and "fix the data in DSQL" not in text
    assert "      → left at the freeze, no change applies them any more: review these" in lines
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    # Not frozen, the advice is there as before; the time left is the Safety margin row's alone
    # (the hands-on re-test, Q-65: each shard's "loss in" said the same figure again).
    text = render(report(holds=1, details=details, progress=progress), verbose=True)
    assert "loss in" not in text and "hold_timeout_seconds" in text
    assert any(line.startswith("  Safety margin       ") and "until unapplied changes expire" in line
               for line in text.splitlines())


def test_at_most_five_reasons_unless_verbose() -> None:
    """Line 1 says the first reason; at most five ✗ rows follow by default, each on one line (the
    message up to the clause that explains); --verbose has every row whole and every code."""
    cache = copy.deepcopy(CACHE)
    cache["stream"]["status"] = "IMPAIRED"
    cache["lag"]["canary_seconds"] = 30.0
    cache["tables"]["unmapped_new"] = 1
    cache["invariants"]["lww_skip_ratio_anomaly"] = True
    result = report(cache=cache, holds=1, dlq_pending=1)
    assert len(result.assessment.reasons) == 6
    lines = render(result).splitlines()
    assert lines[:6] == [
        "DEGRADED  1 table exists in DSQL but is not replicated",
        "  ✗ rollback would lose it",                  # what line 1 left off, not the message again
        "  ✗ replication lag is at least 30.0s, above 5s",
        "  ✗ 1 record waits on a UNIQUE conflict",
        "  ✗ 1 dead-letter record is pending",
        "  ✗ the CDC stream is IMPAIRED (no reason)",
    ]
    assert lines[6] == "" and lines[7].startswith("next: ") and "More" not in "\n".join(lines)
    verbose = render(result, verbose=True)
    assert sum(1 for line in verbose.splitlines() if line.startswith("  ✗ ")) == 6
    assert ("  Reasons             unmapped_new · canary_lag · hold · dlq_pending ·\n"
            "                      stream_impaired · lww_anomaly\n") in verbose


def test_sentinel_and_ledger_untracked_lines() -> None:
    cache = copy.deepcopy(CACHE)
    cache["ledger"]["untracked_records"] = 12
    result = report(cache=cache, sentinel=True)
    assert result.assessment.codes == ("sentinel",)
    assert "  Transactions        no completeness evidence: stream predates envelope 1.1" in render(
        result, verbose=True).splitlines()


def test_time_to_data_loss_shrinks_while_run_is_stopped() -> None:
    """Shard 1 was consumed (bound = its last arrival); shard 2 has only a closed parent
    (bound = the parent's last arrival); the closed parent is left out."""
    stopped = NOW - timedelta(days=3)
    progress = shards(last_arrival=stopped, parent_arrival=NOW - timedelta(days=4))
    first = report(alive=False, progress=progress)
    later = report(now=NOW + timedelta(days=2, hours=12), alive=False, progress=progress)
    by_shard = {h.shard_id: h for h in first.headroom}
    assert set(by_shard) == {"shardId-000000000001", "shardId-000000000002"}
    parent_arrival = progress["shardId-000000000000"].last_arrival_at
    assert by_shard["shardId-000000000002"].bound == parent_arrival
    assert first.headroom[0].shard_id == "shardId-000000000002"     # the parent's last record is older
    assert first.headroom[0].remaining == timedelta(days=3) - timedelta(seconds=60)   # 7d - 4d - clock margin
    assert later.headroom[0].remaining == first.headroom[0].remaining - timedelta(days=2, hours=12)
    assert "headroom_low" in first.assessment.codes and "headroom_critical" in later.assessment.codes
    expired = report(now=NOW + timedelta(days=6), alive=False, progress=progress)
    assert "headroom_expired" in expired.assessment.codes
    assert "EXPIRED" in render(expired, verbose=True)
    # The reset, the start (run stopped with exit 2) and the resync, each on a line of its own.
    assert [c.text for c in commands_for("headroom_expired", expired.doc)] == [
        "dfr admin checkpoint reset --all --to oldest", "dfr start", "dfr admin resync --all"]
    assert "    dfr admin checkpoint reset --all --to oldest" in render(expired).splitlines()     # it asks (S4)


def test_stale_status_document_degrades_while_run_is_alive() -> None:
    assert report(cache_age=400).assessment.codes == ("status_stale",)
    assert report(cache_age=400, alive=False).assessment.codes == ("process_down",)


def test_verbose_shows_shards_tables_and_failing_jobs() -> None:
    cache = copy.deepcopy(CACHE)
    cache["jobs"]["catalog"] = {"runs": 3, "failures": 2, "last_error": "DSQL timeout"}
    text = render(report(cache=cache), verbose=True)
    assert "    shardId-000000000000  closed (fully consumed)" in text
    assert "    shardId-000000000001  behind 1.2s · last record 14:32 UTC (2s ago)" in text
    # CFG names no rule that leaves app.audit out: run's mapping did, under a configuration since changed.
    assert "    1 excluded on purpose (mapping.exclude_tables, include_schemas):\n      app.audit" in text
    assert "    catalog       2 failures · DSQL timeout" in text           # no "(s)" (X15)


def test_a_table_with_warnings_only_is_one_line_with_their_count() -> None:
    """The hands-on re-test, Q-64: the first of three warnings under the table read as its only
    one. A table with warnings only says how many, and dfr status --tables --verbose lists them
    (the table_warnings note points there); an infeasible table keeps its reason."""
    cache = copy.deepcopy(CACHE)
    cache["tables"]["listed"] = [
        {"table": "app.inventory", "classification": "ok-with-warnings", "target": "app.inventory", "reasons": [],
         "warnings": ["column a: first note", "column b: second note", "column c: third note"]},
        {"table": "app.categories", "classification": "ok-with-warnings", "target": "app.categories",
         "reasons": [], "warnings": ["column a: first note"]},
        {"table": "app.bad", "classification": "infeasible", "target": None, "reasons": ["no key"], "warnings": []}]
    text = render(report(cache=cache), verbose=True)
    lines = text.splitlines()
    at = lines.index("  Tables that are not plainly ok:")
    assert lines[at + 1:at + 5] == ["    app.inventory                   3 warnings",
                                    "    app.categories                  1 warning",
                                    "    app.bad                         infeasible",
                                    "      no key"]
    assert " note" not in text
    assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_the_list_counts_and_names_tables_as_the_screen_it_points_at_does() -> None:
    """The review's F2, F6 and F9: a note shared by columns counts once, as dfr status --tables
    --verbose shows it; a new table is ``new``, the Tables row's word. The list names no command
    (the 2026-12-18 redesign: one next: per screen, the list's commands are the tables screen's)."""
    cache = copy.deepcopy(CACHE)
    cache["tables"]["warnings"] = 1
    cache["tables"]["listed"] = [
        {"table": "app.orders", "classification": "ok-with-warnings", "target": "app.orders", "reasons": [],
         "warnings": ["column a: keeps 0 fractional digits", "column b: keeps 0 fractional digits",
                      "column id: values out of range are rejected"]},
        {"table": "app.coupons", "classification": "unmapped-new", "target": None, "reasons": ["no target table"],
         "warnings": []}]
    for days, noted in ((60, False), (2, True)):
        result = _installed(days * 24, cache=cache)
        assert ("table_warnings" in result.assessment.codes) is noted
        text = render(result, verbose=True)
        lines = text.splitlines()
        at = lines.index("  Tables that are not plainly ok:")
        assert lines[at + 1:at + 4] == ["    app.orders                      2 warnings",
                                        "    app.coupons                     new",
                                        "      no target table"]
        assert "dfr status --tables" not in text
        assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_the_tables_left_out_on_purpose_name_the_rule_that_applies() -> None:
    """The hands-on re-test, P-12 (2): ``(mapping.exclude_tables, include_schemas)`` for 29
    tables that include_schemas alone left out. A table in mapping.exclude_tables is that rule's,
    one in a schema include_schemas leaves out that rule's, by schema (the review's F5). One the
    configuration status reads leaves out by neither (edited since run derived its mapping:
    config_not_applied) keeps both, never a rule that does not apply (the review's B4-S2)."""
    cache = copy.deepcopy(CACHE)
    cache["tables"]["listed"] = [{"table": t, "classification": "excluded", "target": None, "reasons": [],
                                  "warnings": []} for t in ("app.a", "app.b", "other.c", "other.d")]
    cfg = CFG.model_copy(update={"mapping": CFG.mapping.model_copy(update={"exclude_tables": ["app.a"],
                                                                           "include_schemas": ["app"]})})
    text = render(report(cache=cache, cfg=cfg), verbose=True)
    lines = text.splitlines()
    at = lines.index("    1 excluded on purpose (mapping.exclude_tables): app.a")
    assert lines[at:at + 3] == ["    1 excluded on purpose (mapping.exclude_tables): app.a",
                                "    2 excluded on purpose (mapping.include_schemas): other (2 tables)",
                                "    1 excluded on purpose (mapping.exclude_tables, include_schemas): app.b"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_json_is_versioned_and_complete() -> None:
    result = report(holds=2)
    document = json.loads(json.dumps(to_json(result), default=str))
    assert document["schema_version"] == STATUS_SCHEMA_VERSION
    assert document["verdict"] == "DEGRADED" and document["exit_code"] == 1
    assert document["reasons"] == [{"verdict": "DEGRADED", "code": "hold",
                                    "message": "2 records wait on a UNIQUE conflict", "action": ACTIONS["hold"],
                                    "note": ACTIONS["hold"],
                                    "commands": [{"text": "dfr status --verbose", "where": "host"}]}]
    assert document["headline"] == "replication running; check 1 item before a rollback"
    assert set(document) >= {"replicator_build", "resync", "return_to_dsql", "baseline", "configuration",
                             "notifications", "service", "last_run"}
    assert document["config"] == LABEL            # the label, as before
    assert [s["shard_id"] for s in document["shards"]["list"]] == sorted(shards())
    assert document["shards"]["list"][0]["headroom_seconds"] is None        # closed shards have none
    assert document["headroom"]["shard"] == "shardId-000000000002"     # bounded by its parent's last record
    for key in ("process", "lag", "counts", "tables", "stream", "retention", "invariants", "cache"):
        assert key in document


@pytest.mark.parametrize("code", sorted({"frozen", "process_down", "sentinel", "stream_failed", "incomplete_tx",
                                         "dlq_threshold", "canary_stalled", "record_balance", "infeasible",
                                         "headroom_expired", "headroom_critical", "canary_lag", "canary_writer",
                                         "hold", "dlq_pending", "unmapped_new", "stream_impaired", "verify_mismatch",
                                         "verify_stale", "dry_run_overdue", "table_warnings", "lww_anomaly",
                                         "inactive_slots", "headroom_low", "status_stale", "canary_unmeasured",
                                         "shard_behind", "verify_failing", "verify_incomplete"}))
def test_every_reason_has_an_action(code: str) -> None:
    assert ACTIONS[code]


def test_the_table_warnings_note_points_at_the_screen_that_lists_them() -> None:
    """The hands-on re-test, P-9: ``→ see them: dfr status --tables`` led to the tables that need a
    look, which leave out tables with warnings only: it found nothing. ``--verbose`` lists every
    table with its warnings."""
    assert [c.text for c in COMMANDS["table_warnings"]] == ["dfr status --tables --verbose"]
    assert [c.text for c in commands_for("table_warnings", {"tables": {"warnings": 6}})] == [
        "dfr status --tables --verbose"]


def test_the_table_warnings_note_is_one_line_with_its_tag() -> None:
    """The hands-on re-test, Q-56, then the 2026-12-18 redesign: table warnings are never a row
    (conventions §2), so a READY with them is line 1 alone, in a watch too; --verbose's Reasons
    row names the note."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    cache["tables"]["warnings"] = 6
    result = _installed(72, cache=cache)
    assert "table_warnings" in result.assessment.codes
    for watch in (False, True):
        assert render(result, watch=watch).splitlines() == [
            "READY  replication is current; every table matches DSQL"], watch
    verbose = render(result, verbose=True)
    assert "  Reasons             table_warnings (a note)" in verbose.splitlines()
    assert "listed for 30 days" not in verbose


def test_every_reasons_commands_run_as_printed() -> None:
    """D108: each reason's commands, filled in from a document that names tables and slots, parse
    as the wrapper passes them; a note names none inline."""
    doc = {"tables": {"unmapped_new_tables": ["app.new"], "columns_not_replicated": {"app.orders": ["note"]}},
           "verify": {"mismatching_tables": ["app.a"], "failing_tables": {"app.b": "boom"}},
           "aurora": {"inactive_slots": ["dfr_slot", "bad'name"]},
           "resync": {"unfinished": [{"table": "app.orders", "phase": "upsert"}]},
           "config": {"changed": ["mapping"]},
           "sentinel_detail": "3 consecutive fatal exits, the last at 2026-11-27 10:00:00 UTC: boom"}
    assert set(COMMANDS) == set(ACTIONS)
    for code in ACTIONS:
        # Strict: no tolerance line of tests/unit/d108 (S4, S7, S40 and S44 hold for every reason).
        assert problems(commands_for(code, doc), tolerate=()) == [], code
        assert problems_in(action_for(code, doc) or "", tolerate=()) == [], code
        assert "<" not in " ".join(c.text for c in commands_for(code, doc) if "<why you" not in c.text), code
    assert [c.text for c in commands_for("inactive_slots", doc)] == [
        'dfr shell target --write -c "SELECT pg_drop_replication_slot(\'dfr_slot\')"']
    assert [c.text for c in commands_for("sentinel", doc)][0] == "dfr logs --since '2026-11-27 10:00:00 UTC'"
    assert [c.text for c in commands_for("unmapped_new", doc)] == ["dfr admin mapping refresh",
                                                                   "dfr admin resync --tables app.new"]
    assert [c.where for c in commands_for("stream_failed", doc)][:2] == ["admin shell", "host"]
    assert commands_for("stream_failed", doc)[0].text == "cd ~/dfr-setup && ./dfr-run stream"   # S24


def test_the_dry_run_reminder_counts_from_the_first_init_when_there_was_none() -> None:
    """S45 (D39): no rollback dry run for more than rollback.dry_run_reminder_days, counted from
    the last one or, when there is none, from the first init; its command is the dry run."""
    never = report(last_dry_run_at=None)                      # installed 60 days ago (inputs())
    reason = next(r for r in never.assessment.reasons if r.code == "dry_run_overdue")
    assert (reason.verdict, reason.message) == (Verdict.READY, "no rollback dry run for 60 days")
    assert never.doc["dry_run"] == {"last_at": None, "days_ago": 60, "never": True} and "drill" not in never.doc
    old = report(last_dry_run_at=NOW - timedelta(days=31))
    assert [r.message for r in old.assessment.reasons if r.code == "dry_run_overdue"] == [
        "no rollback dry run for 31 days"]
    assert [c.text for c in commands_for("dry_run_overdue", old.doc)] == ["dfr rollback --dry-run"]
    assert "dry_run_overdue" not in [r.code for r in report().assessment.reasons]
    thirty = report(last_dry_run_at=NOW - timedelta(days=30))
    assert "dry_run_overdue" not in [r.code for r in thirty.assessment.reasons]
    # A note: next: only once nothing else is to be done (every table verified), with the days.
    verified = copy.deepcopy(CACHE)
    verified["verify"] = copy.deepcopy(VERIFIED)
    text = render(report(cache=verified, last_dry_run_at=NOW - timedelta(days=31)))
    assert text.splitlines() == ["READY  replication is current; every table matches DSQL",
                                 "",
                                 "next: [host] rehearse the rollback (none for 31 days):",
                                 "    dfr rollback --dry-run"]
    unverified = {**CACHE, "verify": copy.deepcopy(ROUND)}
    waiting = render(report(cache=unverified, last_dry_run_at=NOW - timedelta(days=31)))
    assert waiting.splitlines()[-1] == "    dfr status --wait" and "drill" not in text
    # The configuration's days decide (rollback.dry_run_reminder_days).
    strict = CFG.model_copy(update={"rollback": CFG.rollback.model_copy(update={"dry_run_reminder_days": 7})})
    eight = assemble(strict, inputs(last_dry_run_at=NOW - timedelta(days=8)), config_label=LABEL, now=NOW)
    assert [r.message for r in eight.assessment.reasons if r.code == "dry_run_overdue"] == [
        "no rollback dry run for 8 days"]


def test_the_status_document_has_the_dry_run_block_and_no_drill() -> None:
    """S45: the block is dry_run (last_at, days_ago, never); the drill block is gone."""
    document = json.loads(json.dumps(to_json(report(last_dry_run_at=NOW - timedelta(days=3))), default=str))
    assert document["dry_run"] == {"last_at": (NOW - timedelta(days=3)).isoformat(), "days_ago": 3, "never": False}
    assert "drill" not in document and "drill" not in json.dumps(document)
    assert all("drill" not in reason["code"] for reason in to_json(report(last_dry_run_at=None))["reasons"])


# --------------------------------------------------------------------------- lag and liveness rules


def last_verified(text: str) -> str:
    """The ``Last verified`` row of --verbose, its continuation lines joined: it is wrapped at 80 columns."""
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("  Last verified"))
    rows = [lines[start]]
    for line in lines[start + 1:]:
        if not line.startswith(" " * 22):
            break
        rows.append(line)
    return " ".join(" ".join(rows).split())


def _with(**changes: Any) -> dict[str, Any]:
    doc = copy.deepcopy(CACHE)
    for path, value in changes.items():
        section, key = path.split("__")
        doc[section][key] = value
    return doc


def test_live_canary_row_bounds_the_lag_between_status_updates() -> None:
    """The cached lag (1.8s) is up to a minute old; a canary written 40s ago that is still the
    newest one means the next one, due 10s after it, is already 30s late."""
    from dataclasses import replace as dc_replace

    from dsql_fallback_replicator.supervisor.canary import Live

    fresh = assemble(CFG, dc_replace(inputs(), canary=Live(1.5, 3.0)), config_label="p", now=NOW)
    assert fresh.doc["lag"]["canary_seconds"] == 1.5 and fresh.assessment.verdict is Verdict.READY
    late = assemble(CFG, dc_replace(inputs(), canary=Live(1.5, 40.0)), config_label="p", now=NOW)
    assert late.doc["lag"]["canary_seconds"] == 30.0
    assert late.assessment.codes == ("canary_lag",)
    # A failing writer writes no new canaries, so the age says nothing: the cached value stays.
    failing = assemble(CFG, dc_replace(inputs(cache=_with(lag__canary_writer_ok=False)), canary=Live(1.5, 400.0)),
                       config_label="p", now=NOW)
    assert failing.doc["lag"]["canary_seconds"] == 1.8 and "canary_lag" not in failing.assessment.codes


def test_no_canary_yet_is_not_ready() -> None:
    assert report(cache=_with(lag__canary_seconds=None)).assessment.codes == ("canary_unmeasured",)
    assert "canary_unmeasured" not in report(cache=_with(lag__canary_seconds=None, lag__canary_enabled=False)
                                             ).assessment.codes


def test_a_shard_far_behind_degrades_even_when_the_canary_is_current() -> None:
    assert report(cache=_with(lag__max_millis_behind=12_000)).assessment.codes == ("shard_behind",)
    assert report(cache=_with(lag__max_millis_behind=4_000)).assessment.verdict is Verdict.READY


@pytest.mark.parametrize("status", ["FAILED", "DELETING", "DELETED"])
def test_a_cdc_stream_that_delivers_nothing_more_is_broken(status: str) -> None:
    result = report(cache=_with(stream__status=status))
    assert result.assessment.verdict is Verdict.BROKEN and "stream_failed" in result.assessment.codes


def test_run_alive_without_any_status_document_goes_stale() -> None:
    result = report(cache=None)        # the lease was taken 3 days ago (lease_state)
    assert "status_stale" in result.assessment.codes


def test_dsql_columns_without_a_target_column_degrade_without_a_grace_period() -> None:
    doc = _with(tables__columns_not_replicated={"app.orders": ["nickname", "tier"]})
    result = report(cache=doc)
    assert result.assessment.codes == ("columns_not_replicated",)
    # Counted as output.count does, no "(s)" (STYLE rule 3; the 2026-12-07 output review, X15).
    assert "2 DSQL columns in 1 table have no target column" in result.assessment.reasons[0].message
    assert action_for("columns_not_replicated", result.doc) == (
        "add the columns to the target, then have the replicator take the new mapping and reload the table")


@pytest.mark.parametrize("changes, code, message, note", [
    ({"tables__unmapped_new": 2, "tables__unmapped_new_tables": ["app.a", "app.b"]}, "unmapped_new",
     "2 tables exist in DSQL but are not replicated — rollback would lose them",
     "create them on the target, then have the replicator take the new mapping and load the tables"),
    ({"tables__unmapped_new": 1, "tables__unmapped_new_tables": ["app.a"]}, "unmapped_new",
     "1 table exists in DSQL but is not replicated — rollback would lose it",
     "create it on the target, then have the replicator take the new mapping and load the table"),
    ({"aurora__inactive_slots": ["slot1"]}, "inactive_slots", "an inactive replication slot retains WAL: slot1",
     "it keeps WAL on the target: drop it once the forward CDC is gone"),
    ({"aurora__inactive_slots": ["slot1", "slot2"]}, "inactive_slots",
     "inactive replication slots retain WAL: slot1, slot2",
     "they keep WAL on the target: drop each once the forward CDC is gone"),
    ({"tables__columns_not_replicated": {"app.a": ["x"]}}, "columns_not_replicated",
     "1 DSQL column in 1 table has no target column (e.g. app.a: x) — rollback would lose its values",
     "add the column to the target, then have the replicator take the new mapping and reload the table"),
    ({"tables__columns_not_replicated": {"app.a": ["x"], "app.b": ["y"]}}, "columns_not_replicated",
     "2 DSQL columns in 2 tables have no target column (e.g. app.a: x) — rollback would lose their values",
     "add the columns to the target, then have the replicator take the new mapping and reload the tables"),
])
def test_a_note_agrees_with_the_count_of_its_reason(changes: dict[str, Any], code: str, message: str,
                                                    note: str) -> None:
    """X15 (the 2026-12-07 output review): the messages counted, but the notes under them did not
    follow: "2 tables exist in DSQL but are not replicated" was followed by "create it on the
    target ... and load the table", one slot by "they keep WAL"."""
    result = report(cache=_with(**changes))
    [reason] = [r for r in result.assessment.reasons if r.code == code]
    assert (reason.message, action_for(code, result.doc)) == (message, note)
    # The note is the JSON's (and SNS's); the screen has the message, line 1 up to the clause that
    # explains and that clause on its row, and one next: (the 2026-12-18 redesign).
    lines = render(result).splitlines()
    first = lines[0].removeprefix("DEGRADED  ")
    assert message.startswith(first) and lines[1].startswith(("  ✗ ", "")) and lines[-2].startswith("next: [host] ")
    assert to_json(result)["reasons"][0]["action"] == note


def test_verify_s_notes_agree_with_the_tables_they_name() -> None:
    """verify_failing's "run it for this table" over a command that names two, and
    verify_incomplete's "its target key" under "2 tables" (X15)."""
    one = {"verify": {"enabled": True, "failing_tables": {"app.b": "permission denied"}}}
    two = {"verify": {"enabled": True, "failing_tables": {"app.b": "denied", "app.c": "denied"}}}
    assert action_for("verify_failing", one) == ACTIONS["verify_failing"]
    assert action_for("verify_failing", two) == (
        "run it for these tables to see each whole error; fix those, then run it again")
    assert action_for("verify_incomplete", {"verify": {"extra_rows_not_checked_count": 2}}).startswith(
        "make their target keys map back to DSQL keys")
    # A document without the figures (an older run's) keeps the note as it was.
    assert action_for("verify_failing", {}) == ACTIONS["verify_failing"]


def test_a_verification_process_that_is_down_is_shown() -> None:
    """D69: the child that compares rows died; run starts it again, status says so meanwhile."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {"process": {"pid": 4200, "alive": False, "restarts": 2, "last_exit_code": -9}}
    line = last_verified(render(report(cache=cache), verbose=True))
    assert "verify process down (2 restarts, exit -9)" in line
    cache["verify"]["process"]["alive"] = True
    assert "process down" not in render(report(cache=cache))


def test_a_round_in_progress_shows_the_tables_left() -> None:
    """D70: a round paused while replication is behind goes on later; status shows how far it is."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {"tables": 19, "round_tables_left": 14}
    line = last_verified(render(report(cache=cache), verbose=True))
    assert "round: 14 of 19 left" in line
    cache["verify"]["round_tables_left"] = None
    assert "round:" not in render(report(cache=cache))


def test_a_table_waiting_for_its_recheck_is_shown() -> None:
    """Continuous verification waits minutes before it looks at a table's differences again: the
    round is not stuck, and status says which table waits and until when."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {"tables": 19, "rechecking": {"table": "app.order_items", "keys": 5801,
                                                    "recheck_at": (NOW + timedelta(minutes=4)).isoformat()}}
    line = last_verified(render(report(cache=cache), verbose=True))
    assert "re-checking app.order_items (5,801 keys) in 4m" in line
    cache["verify"]["rechecking"]["recheck_at"] = (NOW - timedelta(seconds=5)).isoformat()      # due: under way
    assert "re-checking app.order_items (5,801 keys) now" in last_verified(render(report(cache=cache), verbose=True))
    cache["verify"]["rechecking"]["keys"] = 1      # one differing key, the most common recheck (C3)
    assert "re-checking app.order_items (1 key) now" in last_verified(render(report(cache=cache), verbose=True))
    cache["verify"]["rechecking"] = None
    assert "re-checking" not in render(report(cache=cache))


def test_the_table_being_re_checked_is_not_also_being_verified() -> None:
    """The hands-on re-test, P-12 (1): ``verifying app.orders (572 of about 500 rows)`` and
    ``re-checking app.orders (572 keys)`` side by side, from a document that still named the
    table whose pass had ended. The re-check names it; another table's pass, which a re-check can
    stop between two chunks, is still said. More rows than the estimate drop the estimate, which
    was wrong."""
    from dsql_fallback_replicator.meta.trust import VERIFY_CURRENT

    cache = copy.deepcopy(CACHE)
    recheck = {"table": "app.orders", "keys": 572, "recheck_at": (NOW + timedelta(minutes=3)).isoformat()}
    cache["verify"] = {"tables": 7, "rechecking": recheck,
                       VERIFY_CURRENT: {"table": "app.orders", "rows": 572, "estimate": 500}}
    line = last_verified(render(report(cache=cache), verbose=True))
    assert "verifying" not in line and "re-checking app.orders (572 keys) in 3m" in line
    cache["verify"] = {"tables": 7, "rechecking": recheck, "current_table": "app.orders"}
    assert "verifying" not in last_verified(render(report(cache=cache), verbose=True))
    cache["verify"] = {"tables": 7, "rechecking": recheck,
                       VERIFY_CURRENT: {"table": "app.items", "rows": 572, "estimate": 400}}
    line = last_verified(render(report(cache=cache), verbose=True))
    assert "verifying app.items (572 rows)" in line and "re-checking app.orders" in line
    cache["verify"] = {"tables": 7, VERIFY_CURRENT: {"table": "app.items", "rows": 300, "estimate": 400}}
    assert "verifying app.items (300 of about 400 rows)" in last_verified(render(report(cache=cache), verbose=True))


def test_a_round_waiting_for_several_re_checks_counts_them() -> None:
    """The retest of 2026-12-23: the round now sets the tables that differ aside and re-checks
    them together after one delay. --verbose counts them (``tables``) and they stay in the
    never-verified list, each named once (P-12). One table, or a document from before ``tables``
    (an older run), reads as before: the table and its keys, not listed again."""
    from dsql_fallback_replicator.cli.output import cells

    names = [f"app.t{i}" for i in range(2, 8)]

    def verbose(tables: Optional[int]) -> list[str]:
        cache = copy.deepcopy(CACHE)
        recheck = {"table": "app.t7", "keys": 20, "recheck_at": (NOW + timedelta(minutes=2, seconds=18)).isoformat(),
                   **({"tables": tables} if tables is not None else {})}
        cache["verify"] = {**copy.deepcopy(ROUND), "tables": 7, "verified": 1, "unverified": 6, "round_tables_left": 6,
                           "oldest_last_match_at": (NOW - timedelta(minutes=3)).isoformat(), "oldest_table": "app.t1",
                           "first_round_started_at": (NOW - timedelta(minutes=4)).isoformat(),
                           "unverified_tables": names, "by_state": {"verified": 1, "never": 6}, "rechecking": recheck}
        lines = render(_installed(2, cache=cache), verbose=True).splitlines()
        assert all(cells(line) <= 76 for line in lines), lines
        start = next(i for i, line in enumerate(lines) if line.startswith("  Last verified"))
        return lines[start:start + 5]

    assert verbose(6) == [
        "  Last verified       1 of 7 tables verified",
        "                      · oldest match 14:29 UTC (3m ago): app.t1",
        "                      · re-checking 6 tables in 2m 18s",
        "                      · never verified: app.t2, app.t3, app.t4, app.t5,",
        "                        app.t6, app.t7"]
    alone = [
        "  Last verified       1 of 7 tables verified",
        "                      · oldest match 14:29 UTC (3m ago): app.t1",
        "                      · re-checking app.t7 (20 keys) in 2m 18s",
        "                      · never verified: app.t2, app.t3, app.t4,",
        "                        app.t5, app.t6"]
    assert verbose(1) == alone and verbose(None) == alone


def test_the_tables_that_differ_are_not_listed_again_as_not_verified() -> None:
    """The hands-on re-test, P-12 (3): two states (differs, never) made the list ``not verified``
    and named again the tables ``2 differ now`` counts and the verify_mismatch item names. With
    the whole list of those tables, they leave the list, the state left gives its words and
    ``… and N more`` counts the rest; a list that is not whole leaves the names as they were."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {"enabled": True, "tables": 7, "verified": 1, "unverified": 6, "mismatching": 2,
                       "mismatching_tables": ["app.b", "app.c"], "by_state": {"verified": 1, "differs": 2, "never": 4},
                       "unverified_tables": ["app.b", "app.c", "app.d", "app.e"]}
    line = last_verified(render(report(cache=cache), verbose=True))
    assert line == ("Last verified 1 of 7 tables verified · 2 differ: app.b, app.c · never verified: app.d, "
                    "app.e … and 2 more")
    # Not the whole list (20 named of 25): the 20 are named once, with how many more differ.
    many = [f"app.t{n:02}" for n in range(30)]
    cache["verify"] = {"enabled": True, "tables": 31, "verified": 1, "unverified": 30, "mismatching": 25,
                       "mismatching_tables": many[:20], "by_state": {"verified": 1, "differs": 25, "never": 5},
                       "unverified_tables": many[:20]}
    line = last_verified(render(report(cache=cache), verbose=True))
    assert line.endswith("· 25 differ: " + ", ".join(many[:20]) + " … and 5 more · never verified: 5 other tables")
    # The tables that differ fill the 20 names: the 5 never verified are still counted (the
    # review's B4-S1: those went unnamed and uncounted).
    cache["verify"] = {"enabled": True, "tables": 26, "verified": 1, "unverified": 25, "mismatching": 20,
                       "mismatching_tables": many[:20], "by_state": {"verified": 1, "differs": 20, "never": 5},
                       "unverified_tables": many[:20]}
    line = last_verified(render(report(cache=cache), verbose=True))
    assert line.endswith("· 20 differ: " + ", ".join(many[:20]) + " · never verified: 5 other tables")
    assert line.count("app.t00") == 1
    # Every table not verified differs: the differ part says them all, and no list follows.
    cache["verify"] = {"enabled": True, "tables": 3, "verified": 1, "unverified": 2, "mismatching": 2,
                       "mismatching_tables": ["app.b", "app.c"], "by_state": {"verified": 1, "differs": 2},
                       "unverified_tables": ["app.b", "app.c"]}
    line = last_verified(render(report(cache=cache), verbose=True))
    assert line == "Last verified 1 of 3 tables verified · 2 differ: app.b, app.c"


def test_a_table_whose_extra_rows_cannot_be_searched_is_explained_not_called_a_mismatch(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """D91: verify cannot look its target keys up in DSQL, so it is never verified; each pass used
    to record an empty mismatch, which status showed as "failed verification". One an earlier
    version left in verify_log is not counted either."""
    why = "code: DSQL text key stored in a fixed-length bpchar column"
    matched = verify_log.Entry("", NOW - timedelta(hours=1), 10, None, None)
    found = {f"app.t{i:02}": matched for i in range(18)}
    found["app.codes"] = verify_log.Entry("app.codes", None, None, NOW - timedelta(minutes=5),
                                          {"missing": 0, "different": 0, "extra": 0, "samples": []})
    monkeypatch.setattr(verify_mod.verify_log, "entries", lambda db, keys: found)
    state = {"extra_rows_not_checked": {"app.codes": why}, "extra_rows_not_checked_count": 1}
    cache = copy.deepcopy(CACHE)
    cache["verify"] = verify_mod.summary(None, [*found, "app.new"],  # type: ignore[arg-type]
                                         SimpleNamespace(state=lambda: state),
                                         enabled=True)
    result = report(cache=cache)
    # Installed 60 days ago: the two tables never matched also count as not verified for a day.
    assert result.assessment.codes == ("verify_incomplete", "verify_stale")
    assert result.assessment.reasons[0].message == (
        "1 table cannot be searched for target rows DSQL lacks, so verify records no match for them, e.g. "
        f"app.codes: {why}")
    text = render(result, verbose=True)
    assert "18 of 20 tables verified" in last_verified(text)
    assert "1 cannot be searched for extra rows" in last_verified(text)
    assert "failed verification" not in text and cache["verify"]["mismatching"] == 0
    assert to_json(result)["verify"]["extra_rows_not_checked"] == {"app.codes": why}


# --------------------------------------------------------------------------- shard lag between status documents

SHARD_0, SHARD_1, SHARD_2 = "shardId-000000000000", "shardId-000000000001", "shardId-000000000002"


def _lag_cache(age: float, figures: dict[str, int]) -> dict[str, Any]:
    """A document written ``age`` seconds ago whose readers last saw ``figures``."""
    cache = copy.deepcopy(CACHE)
    cache["updated_at"] = (NOW - timedelta(seconds=age)).isoformat()
    cache["lag"].update(max_millis_behind=max(figures.values(), default=None), shard_millis_behind=figures)
    return cache


def _caught_up(shard_id: str, seconds_ago: float) -> dict[str, ShardProgress]:
    """``shards()`` with ``shard_id`` committed at the stream tip ``seconds_ago``."""
    from dataclasses import replace as dc_replace

    progress = shards()
    return {**progress, shard_id: dc_replace(progress[shard_id], caught_up_at=NOW - timedelta(seconds=seconds_ago))}


def test_a_canary_that_waited_in_the_backlog_of_a_drain_that_ended_is_not_stalled() -> None:
    """D71 at the end of a drain: the document of 50 s ago had the canary missing while a shard
    was 213 s behind and rows were applied, so the canary waited in the backlog. The shard is
    current now; the canary flag is still that document's, so it is judged with that document's
    figures: not stalled (the next document judges it again). Judged stalled then, it still is."""
    cache = _lag_cache(50, {SHARD_1: 213_000})
    cache["lag"]["canary_stalled"] = True
    result = report(cache=cache, cache_age=50, progress=_caught_up(SHARD_1, 45))
    assert result.doc["lag"]["max_millis_behind"] == 0 and result.doc["lag"]["canary_in_backlog"] is True
    assert "canary_stalled" not in [r.code for r in result.assessment.reasons]
    assert result.assessment.verdict is not Verdict.BROKEN
    cache["lag"]["canary_in_backlog"] = False                # what run recorded then
    result = report(cache=cache, cache_age=50, progress=_caught_up(SHARD_1, 45))
    assert "canary_stalled" in [r.code for r in result.assessment.reasons]


def test_a_shard_caught_up_after_the_document_is_current() -> None:
    """Seen on AWS after a drain: the document of 50 s ago still said 213 s behind while every
    record was applied. The batch that reached the tip has committed ``caught_up_at`` since."""
    result = report(cache=_lag_cache(50, {SHARD_1: 213_000}), cache_age=50, progress=_caught_up(SHARD_1, 45))
    assert result.doc["lag"]["max_millis_behind"] == 0
    assert result.assessment.verdict is Verdict.READY
    assert "    shardId-000000000001  behind 0.0s" in render(result, verbose=True)
    assert to_json(result)["shards"]["list"][1]["millis_behind"] == 0


def test_a_shard_caught_up_only_before_the_document_is_still_behind() -> None:
    result = report(cache=_lag_cache(50, {SHARD_1: 213_000}), cache_age=50, progress=_caught_up(SHARD_1, 55))
    assert result.doc["lag"]["max_millis_behind"] == 213_000
    assert result.assessment.codes == ("shard_behind",)


def test_a_closed_parent_does_not_count_once_its_children_are_current() -> None:
    """After resharding: the parent was read to its end after the document was written; one
    child was current then and the other has caught up since."""
    result = report(cache=_lag_cache(50, {SHARD_0: 50_000, SHARD_1: 0}), cache_age=50,
                    progress=_caught_up(SHARD_2, 30))
    assert result.doc["lag"]["shard_millis_behind"] == {SHARD_1: 0, SHARD_2: 0}
    assert result.doc["lag"]["max_millis_behind"] == 0
    assert result.assessment.verdict is Verdict.READY
    assert to_json(result)["shards"]["list"][0]["millis_behind"] is None


def test_the_backlog_of_a_closed_parent_stays_on_a_child_not_read_yet() -> None:
    """The parent's records are applied, but those that arrived after the split are in a child
    no reader had reached when the document was written: that backlog is not hidden."""
    result = report(cache=_lag_cache(50, {SHARD_0: 50_000, SHARD_1: 0}), cache_age=50)
    assert result.doc["lag"]["shard_millis_behind"] == {SHARD_1: 0, SHARD_2: 50_000}
    assert result.assessment.codes == ("shard_behind",)
    assert "    shardId-000000000002  behind 50.0s" in render(result, verbose=True)
    listed = {s["shard_id"]: s["millis_behind"] for s in to_json(result)["shards"]["list"]}
    assert listed == {SHARD_0: None, SHARD_1: 0, SHARD_2: 50_000}


# --------------------------------------------------------------------------- the states that matter

ROUND = {"enabled": True, "tables": 46, "verified": 3, "unverified": 43, "mismatching": 0, "mismatching_tables": [],
         "oldest_last_match_at": (NOW - timedelta(minutes=34)).isoformat(), "oldest_table": "app.orders",
         "first_round_started_at": (NOW - timedelta(hours=2)).isoformat(), "round_tables_left": 43}


def _installed(hours: float, **kwargs: Any) -> Any:
    """``report`` of a fallback whose first init was ``hours`` ago."""
    from dataclasses import replace as dc_replace

    return assemble(CFG, dc_replace(inputs(**kwargs), installed_at=NOW - timedelta(hours=hours)),
                    config_label=LABEL, now=NOW)


def test_ready_with_tables_never_verified_does_not_say_safe_to_roll_back() -> None:
    """Two hours into the first round, 43 of 46 tables unverified: rollback refuses every one of
    them, so status is not READY (the live test of 2026-12-25: READY, exit 0, two seconds before
    the dry run's ``6 tables are not verified yet``). Line 1 is the round's progress, and waiting for
    it is the next step (decision 2 of the 2026-12-18 redesign)."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(ROUND)
    result = _installed(2, cache=cache)
    assert result.assessment.verdict is Verdict.DEGRADED and result.exit_code == StatusExitCode.DEGRADED
    assert render(result).splitlines() == ["DEGRADED  not ready to roll back yet: comparing tables (3 of 46 done)",
                                           "",
                                           "next: [host] wait until every table is compared:",
                                           "    dfr status --wait"]
    document = to_json(result)
    assert document["verdict"] == "DEGRADED" and document["exit_code"] == 1
    [reason] = document["reasons"]
    assert (reason["code"], reason["message"]) == ("not_verified", "43 of 46 tables not verified yet")
    assert [c["text"] for c in reason["commands"]] == ["dfr status --wait"]
    assert document["headline"] == ("replication is current; 43 of 46 tables not verified yet: a rollback refuses "
                                    "them until they match")
    cache["verify"].update(verified=46, unverified=0, round_tables_left=None)
    assert render(_installed(2, cache=cache)).splitlines() == [
        "READY  replication is current; every table matches DSQL"]
    # Without a verification figure at all, not safe either (H20).
    bare = {**CACHE, "verify": None}
    assert render(report(cache=bare)).splitlines() == ["DEGRADED  not ready to roll back yet: comparing tables",
                                             "",
                                             "next: [host] wait until every table is compared:",
                                             "    dfr status --wait"]
    # That document has no verify block: whether verification is on is the configuration's word.
    no_verify = CFG.model_copy(update={"verify": CFG.verify.model_copy(update={"enabled": False})})
    assert render(report(cache=bare, cfg=no_verify)).splitlines() == [
        "DEGRADED  no table verified yet",
        "",
        "next: [host] verify them while DSQL is up (verification is off):",
        "    dfr verify"]
    # Verification off: nothing compares them, so the step is verify itself.
    off = copy.deepcopy(cache)
    off["verify"].update(enabled=False, verified=3, unverified=43)
    assert render(_installed(2, cache=off)).splitlines() == [
        "DEGRADED  43 of 46 tables not verified yet",
        "",
        "next: [host] verify them while DSQL is up (verification is off):",
        "    dfr verify"]


def test_the_first_round_s_next_line_says_how_long_it_has_left() -> None:
    """other6 (batch D's D22): run writes ``round_eta_seconds`` once the round has 60 active seconds
    and 10,000 rows; status takes off the time since the document was written (12 seconds here)
    and rounds up to 5 minutes. Line 1 says it when it fits 76 cells (G07), --verbose's Last
    verified row always; no figure, or one that ran out: the progress alone."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {**copy.deepcopy(ROUND), "tables": 7, "verified": 1, "unverified": 6, "round_tables_left": 6,
                       "round_eta_seconds": 300}
    result = _installed(2, cache=cache)
    # No room for it beside "not ready to roll back yet": the verbose row and the wait's line have it.
    assert render(result).splitlines()[0] == (
        "DEGRADED  not ready to roll back yet: comparing tables (1 of 7 done)")
    assert "about 5m left in the round" in " ".join(render(result, verbose=True).split())
    assert to_json(result)["verify"]["round_eta_seconds"] == 300
    cache["verify"].update(mismatching=1, mismatching_tables=["app.a"], by_state={"verified": 1, "differs": 1, "never": 5})
    assert render(_installed(2, cache=cache)).splitlines()[0] == (
        "DEGRADED  comparing tables (2 of 7 done, 1 differs, about 5m left)")
    cache["verify"]["round_eta_seconds"] = 10                        # written 12 seconds ago: run out
    assert render(_installed(2, cache=cache)).splitlines()[0] == (
        "DEGRADED  comparing tables (2 of 7 done, 1 differs)")
    del cache["verify"]["round_eta_seconds"]
    ran = _installed(2, cache=cache)
    assert "left" not in render(ran) and "round_eta_seconds" not in to_json(ran)["verify"]


def test_tables_not_verified_yet_stay_stale_with_verification_off_and_wait_for_the_first_round() -> None:
    """With verification off there was no first round, so nothing ever verified stayed READY:
    the grace then counts from the first init, kept in _dfr_meta. With a round known it counts
    from that round, which run carries across restarts: init can pass days before the first run."""
    started = copy.deepcopy(CACHE)
    started["verify"] = dict(ROUND)                     # the first round started 2 hours ago
    assert _installed(72, cache=started).assessment.codes == ("not_verified",)
    started["verify"]["first_round_started_at"] = (NOW - timedelta(hours=26)).isoformat()
    [reason] = _installed(72, cache=started).assessment.reasons
    assert reason.code == "verify_stale" and reason.message == ("43 tables not verified yet (verification started "
                                                                "1d 2h ago)")
    off = copy.deepcopy(CACHE)
    off["verify"] = {**ROUND, "enabled": False, "verified": 0, "unverified": 46, "oldest_last_match_at": None,
                     "oldest_table": None, "first_round_started_at": None, "round_tables_left": None}
    result = _installed(30, cache=off)
    assert [r.message for r in result.assessment.reasons] == [
        "46 tables not verified yet (first init 1d 6h ago); continuous verification is off"]
    assert [c.text for c in COMMANDS["verify_stale"]] == ["dfr verify"] and "while DSQL is up" in ACTIONS[
        "verify_stale"]
    # Not stale from the first minute: within a day of the first init it is only not verified yet.
    young = _installed(2, cache=off)
    assert young.assessment.codes == ("not_verified",)
    assert [c.text for c in commands_for("not_verified", young.doc)] == ["dfr verify"]      # nothing to wait for
    assert action_for("not_verified", young.doc) == "verify them while DSQL is up"
    # Every table matched by verify two days ago, verification off: stale, and says why.
    off["verify"].update(verified=46, unverified=0, oldest_last_match_at=(NOW - timedelta(days=2)).isoformat(),
                         oldest_table="app.orders")
    [reason] = _installed(30, cache=off).assessment.reasons
    assert reason.message.endswith("; continuous verification is off")


def test_a_sentinel_comes_first_with_its_cause_and_the_steps_that_work() -> None:
    """Every sentinel incident started with "systemctl start dsql-fallback-replicator", which exits 3
    at once while the sentinel is there. The 2026-12-18 redesign: one cause, one row (the error
    that stopped it), and next: the log from the last fatal exit on; dfr start is the next screen's
    (its start clears the stop, after showing the last error)."""
    from dataclasses import replace as dc_replace

    detail = ("5 consecutive fatal exits, the last at 2026-11-01 14:02:11 UTC: FatalApplyError: the target "
              "rejected a batch: mysql:1142 — INSERT command denied to user 'dfr_run'@'10.0.1.5' for table 'orders'")
    result = assemble(CFG, dc_replace(inputs(alive=False, sentinel=True), sentinel_detail=detail),
                      config_label=LABEL, now=NOW)
    assert result.assessment.codes == ("sentinel", "process_down")      # both stay in --json
    text = render(result)
    assert text.splitlines() == [
        "BROKEN  replication is not running: it stopped after repeated errors",
        "  ✗ the replicator refuses to start: 5 consecutive fatal exits, the last at",
        "    2026-11-01 14:02:11 UTC: FatalApplyError: the target rejected a batch:",
        "    mysql:1142 — INSERT command denied to user 'dfr_run'@'10.0.1.5' for",
        "    table 'orders'",
        "",
        "next: [host] read the error that stopped replication:",
        "    dfr logs --since '2026-11-01 14:02:11 UTC'"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    verbose = render(result, verbose=True).splitlines()
    assert verbose[:5] == text.splitlines()[:5] and "  Reasons             sentinel · process_down" in verbose
    assert verbose[-2:] == text.splitlines()[-2:]
    document = to_json(result)
    assert document["sentinel"] is True and document["sentinel_detail"] == detail
    assert [r["code"] for r in document["reasons"]] == ["sentinel", "process_down"]
    assert to_json(report())["sentinel_detail"] is None


def test_during_a_dsql_outage_lag_is_not_shown_as_measured() -> None:
    """The cached 1.8s is the last value before the canary writes failed; the reason pointed only
    at IAM although a DSQL outage is the usual cause, and dropped the error."""
    cache = _with(lag__canary_writer_ok=False, lag__max_millis_behind=0,
                  lag__canary_writer_error="OperationalError: connection to server at abc.dsql.ap-northeast-2.on.aws "
                                           "failed: timeout expired")
    cache["lag"]["shard_millis_behind"] = {"shardId-000000000001": 0}
    result = report(cache=cache)
    [reason] = result.assessment.reasons
    assert reason.code == "canary_writer"
    assert reason.message == ("the canary cannot be written to DSQL (OperationalError: connection to server at "
                              "abc.dsql.ap-north…): lag not measured (last 1.8s); the furthest shard is 0.0s behind")
    # SNS notices have no --verbose: the citation is what they keep; the screen has none.
    assert ACTIONS["canary_writer"] == "expected while DSQL is down: decide on the shard lag (runbook, Canary writer)"
    assert [c.text for c in COMMANDS["canary_writer"]] == ["dfr status --verbose"]
    assert render(result).splitlines() == [
        "DEGRADED  the canary cannot be written to DSQL",
        "  ✗ lag not measured (last 1.8s); the furthest shard is 0.0s behind",
        "",
        "next: [host] decide on the shard lag while DSQL is down:",
        "    dfr status --verbose"]
    text = render(result, verbose=True)
    assert "  Lag                 not measured · last change applied 14:32 UTC (4s ago)" in text.splitlines()
    assert "runbook" not in text and all(len(line) <= WIDTH for line in text.splitlines())
    assert result.doc["lag"]["canary_seconds"] == 1.8                    # the JSON keeps the figure


def test_a_mismatch_names_its_tables_and_comes_first() -> None:
    """With lag, holds, a dead letter and an IMPAIRED stream, the mismatch was the sixth reason,
    under "… 1 more", and its tables were named only in --json. It is line 1 now, its tables the
    first ✗ row, and next: help's explanation of how to decide (no command clears it)."""
    cache = copy.deepcopy(CACHE)
    cache["stream"]["status"] = "IMPAIRED"
    cache["lag"]["canary_seconds"] = 30.0
    cache["invariants"]["lww_skip_ratio_anomaly"] = True
    cache["verify"] = {**ROUND, "verified": 46, "unverified": 0, "round_tables_left": None, "mismatching": 4,
                       "mismatching_tables": ["app.orders", "app.payments", "app.refunds", "app.users"]}
    result = report(cache=cache, holds=1, dlq_pending=1)
    assert result.assessment.codes[0] == "verify_mismatch" and len(result.assessment.reasons) == 6
    assert result.assessment.reasons[0].message == (
        "4 tables differed from DSQL at their last verification: app.orders, app.payments, app.refunds, …")
    assert render(result).splitlines() == [
        "DEGRADED  4 of 46 tables differ from DSQL",
        "  ✗ app.orders, app.payments, app.refunds and app.users",
        "  ✗ replication lag is at least 30.0s, above 5s",
        "  ✗ 1 record waits on a UNIQUE conflict",
        "  ✗ 1 dead-letter record is pending",
        "  ✗ the CDC stream is IMPAIRED (no reason)",
        "",
        "next: [host] read what to do:",
        "    dfr help verify_mismatch"]
    assert "46 of 46 tables verified · oldest match 13:58 UTC (34m ago): app.orders · 4 differ: app.orders, " \
           "app.payments, app.refunds, app.users" in last_verified(render(result, verbose=True))


NEVER_WROTE_TABLES = ["ecommerce.inventory", "ecommerce.order_items", "ecommerce.orders", "ecommerce.products",
                      "ecommerce.users"]


def _never_wrote_cache(**changes: Any) -> dict[str, Any]:
    """Every table compared, 5 of 7 differ, each only outside its watermarks (verify.summary's
    ``mismatching_unwritten``, canonical 4)."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {**ROUND, "tables": 7, "verified": 7, "unverified": 0, "round_tables_left": None,
                       "mismatching": 5, "mismatching_unwritten": 5, "mismatching_tables": NEVER_WROTE_TABLES,
                       **changes}
    return cache


def _first_init(cache: dict[str, Any], at: datetime, **kwargs: Any) -> Any:
    """status's report with the first init (``meta_version.installed_at``) passed ``at``."""
    from dataclasses import replace

    return assemble(CFG, replace(inputs(cache=cache, **kwargs), installed_at=at), config_label=LABEL, now=NOW)


def test_a_mismatch_only_in_rows_replication_never_wrote_says_so_and_how_to_decide() -> None:
    """Canonical 4 on status (walkthrough steps 14 and 16): every difference outside the
    watermarks, the first init inside verify's WATERMARK_HORIZON and nothing held. Line 1 and the
    step are verify's own words (verify_cmd.NEVER_WROTE, DECIDE, DECIDE_HELP); the key is the
    screen's alone, the document keeps its schema."""
    from dsql_fallback_replicator.cli.verify_cmd import DECIDE, DECIDE_HELP, NEVER_WROTE, WATERMARK_HORIZON

    result = _first_init(_never_wrote_cache(), NOW - timedelta(hours=1))
    assert render(result).splitlines() == [
        "DEGRADED  5 tables differ from DSQL, only in rows replication never wrote",
        "  ✗ ecommerce.inventory, ecommerce.order_items, ecommerce.orders and 2 more",
        "",
        "next: [host] decide which side is right; read how:",
        "    dfr help verify_mismatch"]
    assert NEVER_WROTE in render(result).splitlines()[0]
    assert f"next: [host] {DECIDE}:" in render(result).splitlines() and DECIDE_HELP.text == "dfr help verify_mismatch"
    assert result.exit_code == int(StatusExitCode.DEGRADED)
    assert rendered_problems(render(result), strict_width=True) == []
    assert "mismatching_unwritten" not in json.dumps(to_json(result))
    plain = ["DEGRADED  5 of 7 tables differ from DSQL",
             "  ✗ ecommerce.inventory, ecommerce.order_items, ecommerce.orders and 2 more",
             "",
             "next: [host] read what to do:",
             "    dfr help verify_mismatch"]
    # It cannot be claimed: an old record without the key, a table that differs on a row
    # replication wrote, the first init older than the horizon (watermark GC), or a hold.
    old = _never_wrote_cache()
    del old["verify"]["mismatching_unwritten"]
    assert render(_first_init(old, NOW - timedelta(hours=1))).splitlines() == plain
    assert render(_first_init(_never_wrote_cache(mismatching_unwritten=4), NOW - timedelta(hours=1))).splitlines() \
        == plain
    assert render(_first_init(_never_wrote_cache(), NOW - WATERMARK_HORIZON - timedelta(minutes=1))).splitlines() \
        == plain
    held = render(_first_init(_never_wrote_cache(), NOW - timedelta(hours=1), holds=1)).splitlines()
    assert held[0] == plain[0] and held[-2:] == plain[-2:], held


def test_degraded_reasons_that_change_what_a_rollback_brings_back_come_first() -> None:
    cache = copy.deepcopy(CACHE)
    cache["tables"]["unmapped_new"] = 1
    cache["tables"]["columns_not_replicated"] = {"app.orders": ["nickname"]}
    cache["verify"] = {**ROUND, "verified": 46, "unverified": 0, "round_tables_left": None, "mismatching": 1,
                       "mismatching_tables": ["app.orders"], "failing_tables": {"app.c": "cannot read app.c"}}
    result = report(cache=cache, holds=1)
    assert result.assessment.codes == ("verify_mismatch", "verify_failing", "columns_not_replicated", "unmapped_new",
                                       "hold")
    # BROKEN still before all of them.
    assert report(cache=cache, holds=1, incomplete=1).assessment.codes[0] == "incomplete_tx"


def test_every_reason_shows_its_code_dimmed_and_the_json_action_has_none() -> None:
    """The runbook's and the guide's tables are keyed by code: --verbose's Reasons row names every
    code (G07), the default screen none (decision 1); line 1 is painted by its verdict."""
    result = report(cache=_with(lag__canary_seconds=None))
    assert render(result).splitlines() == [
        "DEGRADED  no canary has reached the target yet: lag is not measured",
        "",
        "next: [host] wait for the first canary:",
        "    dfr status --wait"]
    assert "  Reasons             canary_unmeasured" in render(result, verbose=True).splitlines()
    colored = render(result, color=True).splitlines()
    assert colored[0] == "\x1b[33mDEGRADED\x1b[0m  no canary has reached the target yet: lag is not measured"
    assert "[canary_unmeasured]" not in render(result, color=True)
    assert to_json(result)["reasons"][0]["action"] == ACTIONS["canary_unmeasured"]
    assert to_json(result)["reasons"][0]["commands"] == []


def test_the_last_verified_row_keeps_to_two_lines_of_80_columns() -> None:
    """It was one line of a hundred columns and more; wrapped whole it took five. Each part is a
    line of its own under the first, what cutback's check rests on first; the rows are --verbose's."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {**ROUND, "mismatching": 2, "mismatching_tables": ["app.a", "app.b"], "round_tables_left": 9,
                       "extra_rows_not_checked": {"app.codes": "why"}, "extra_rows_not_checked_count": 1,
                       "rechecking": {"table": "app.order_items", "keys": 5801,
                                      "recheck_at": (NOW + timedelta(minutes=4)).isoformat()},
                       "process": {"pid": 1, "alive": False, "restarts": 2, "last_exit_code": -9}}
    text = render(report(cache=cache), verbose=True)
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("  Last verified"))
    assert lines[start:start + 7] == [
        "  Last verified       3 of 46 tables verified · 2 differ: app.a, app.b",
        "                      · oldest match 13:58 UTC (34m ago): app.orders",
        "                      · verify process down (2 restarts, exit -9)",
        "                      · round: 9 of 46 left",
        "                      · re-checking app.order_items (5,801 keys) in 4m",
        "                      · 1 cannot be searched for extra rows",
        "  CDC stream          ACTIVE"]
    assert all(len(line) <= WIDTH for line in lines), text
    assert "Last verified" not in render(report(cache=cache))          # the rows are --verbose's (D34)
    # A time is never cut from its zone when a part wraps on its own.
    from dsql_fallback_replicator.cli.status_cmd import _packed

    for time in ("14:32:10 UTC (in 4m)", "2026-10-30 09:15 UTC (2d 5h ago)"):
        for filler in range(36, 50):          # the break falls at each of its spaces in turn
            wrapped = _packed("Last verified", ["x" * 50, f"{'y' * filler} {time} and more"])
            assert any(time in line for line in wrapped), wrapped


def test_a_later_part_that_wraps_goes_on_under_its_own_text() -> None:
    """The hands-on re-test, Q-66: a later part's next line began under its ``·`` and read as a
    part of its own. It goes on two cells in, under the text after ``· ``; the first part's under
    the row's text, as every row's."""
    from dsql_fallback_replicator.cli.status_cmd import _packed

    names = ", ".join(f"ecommerce.table_{n}" for n in range(5))
    lines = _packed("Last verified", [f"1 of 7 tables verified {'w ' * 30}end", f"never verified: {names}"])
    second = next(i for i, line in enumerate(lines) if line.startswith(" " * 22 + "· never"))
    assert lines[1].startswith(" " * 22) and not lines[1].startswith(" " * 23)      # the first part's
    assert lines[second + 1].startswith(" " * 24 + "ecommerce.") and all(len(line) <= WIDTH for line in lines)


# --------------------------------------------------------------------------- one screen (21-4)


OUTAGE_ERROR = ('OperationalError: connection to server at "abc.dsql.ap-northeast-2.on.aws" (10.0.0.1), port 5432 '
                "failed: timeout expired")


def _screens() -> dict[str, Any]:
    """The states where a screen got long: the reasons' messages and codes added up to 33 and 35
    lines, the verdict scrolled off while status --watch ran during the rollback decision."""
    from dataclasses import replace as dc_replace

    outage = copy.deepcopy(CACHE)
    outage["lag"].update(canary_writer_ok=False, max_millis_behind=95_000, canary_writer_error=OUTAGE_ERROR)
    outage["stream"].update(status="IMPAIRED", error="The stream is impaired because the source cluster is unavailable")
    outage["verify"] = {**ROUND, "verified": 46, "unverified": 0, "round_tables_left": None, "mismatching": 2,
                        "mismatching_tables": ["app.orders", "app.payments"],
                        "rechecking": {"table": "app.order_items", "keys": 5801, "recheck_at": NOW.isoformat()},
                        "process": {"pid": 1, "alive": False, "restarts": 2, "last_exit_code": 1}}
    heavy = copy.deepcopy(CACHE)
    heavy["lag"].update(canary_writer_ok=False, max_millis_behind=1_234_567, canary_writer_error=OUTAGE_ERROR)
    heavy["tables"].update(unmapped_new=3, unmapped_new_tables=["app.new_one", "app.new_two", "app.new_three"],
                           columns_not_replicated={"app.orders_archive_2025": ["nickname_long_column",
                                                                               "another_long_column", "third"]})
    heavy["verify"] = {**ROUND, "verified": 40, "unverified": 6, "mismatching": 4,
                       "mismatching_tables": ["app.orders_with_long_name", "app.payments_history", "app.refunds",
                                              "app.users"],
                       "failing_tables": {"app.customer_addresses": "psycopg.errors.QueryCanceled: canceling statement "
                                          "due to statement timeout while reading app.customer_addresses"}}
    detail = ("5 consecutive fatal exits, the last at 2026-11-01 14:02:11 UTC: OSError: [Errno 13] Permission denied: "
              "'/var/lib/dsql-fallback-replicator/spool/shardId-000000000007/batch-000123.json' — while writing")
    # Long table names in every reason that names tables, and the notices line under them: the
    # commands named twenty tables in one word of 600 columns, and the notices line was not
    # counted in the 30 lines.
    names = [f"app.table_with_long_name_{n}" for n in range(6)]
    tables = copy.deepcopy(CACHE)
    tables["tables"].update(unmapped_new=6, unmapped_new_tables=names,
                            columns_not_replicated={f"app.t{n}": ["c1", "c2"] for n in range(6)})
    tables["verify"] = {"tables": 45, "unverified": 0, "mismatching": 6, "mismatching_tables": names,
                        "failing_tables": {name: "psycopg.errors.QueryCanceled: canceling statement due to timeout"
                                           for name in names}}
    return {"outage": report(cache=outage, holds=2, dlq_pending=1),
            "tables": report(cache=tables, dlq_pending=6),
            "heavy": report(cache=heavy, holds=2, dlq_pending=1),
            "sentinel": assemble(CFG, dc_replace(inputs(alive=False, sentinel=True, incomplete=1, dlq_pending=300),
                                                 sentinel_detail=detail), config_label=LABEL, now=NOW)}


@pytest.mark.parametrize("name", ["outage", "heavy", "sentinel", "tables"])
def test_a_long_state_still_fits_one_screen(name: str) -> None:
    """The 2026-12-18 redesign: line 1 says the most severe reason, a ✗ row each for the others
    (five at most, one line each but the cause of a stop), one next:; no [code], no More:.
    --verbose has every row whole and every code on its Reasons row."""
    result = _screens()[name]
    lines = render(result).splitlines()
    assert len(lines) <= 30 and all(len(line) <= WIDTH for line in lines), "\n".join(lines)
    assert lines[0].startswith(f"{result.assessment.verdict.value}  ")
    assert sum(1 for line in lines if line.startswith("  ✗ ")) <= 5
    assert lines[-3] == "" and lines[-2].startswith("next: [host] ")
    assert not [line for line in lines if line.startswith("More:") or line.rstrip().endswith("]")]
    assert rendered_problems("\n".join(lines), strict_width=True, tolerate=()) == []
    verbose = render(result, verbose=True)
    reasons = " ".join(verbose.split()).split("Reasons ", 1)[1]
    assert all(r.code in reasons for r in result.assessment.reasons)
    # --verbose too: every line within 76 columns (S27), every command as printed (S4).
    assert rendered_problems(verbose, strict_width=True, tolerate=()) == [], verbose


def test_every_reason_s_screen_fits_76_columns_and_names_no_old_command() -> None:
    """S27 and §8.5: each reason's next: as status prints it, its commands filled in from a
    document that names tables, slots and the sentinel's time; the label fits one line with its
    tag, and no reason prints dfr restart, an old name, --yes or rollback --drill."""
    from dsql_fallback_replicator.cli.output import next_block
    from dsql_fallback_replicator.cli.status_cmd import _reason_step

    doc = {"tables": {"unmapped_new_tables": ["app.new"], "columns_not_replicated": {"app.orders": ["note"]}},
           "verify": {"mismatching_tables": ["app.a"], "failing_tables": {"app.b": "boom"}},
           "aurora": {"inactive_slots": ["dfr_slot"]},
           "resync": {"unfinished": [{"table": "app.orders", "phase": "upsert"}]},
           "config": {"changed": ["mapping"]}, "process": {"alive": True},
           "sentinel_detail": "3 consecutive fatal exits, the last at 2026-11-27 10:00:00 UTC: boom"}
    base = report()
    for code in ACTIONS:
        label, command = _reason_step(SimpleNamespace(doc=doc, existing=base.existing), code)  # type: ignore[arg-type]
        lines = next_block(label, command)
        assert lines[0].startswith("next: [") and lines[0].endswith(":") and len(lines[0]) <= WIDTH, (code, lines)
        text = "\n".join(lines)
        assert rendered_problems(text, strict_width=True, tolerate=()) == [], (code, text)
        printed = " ".join(c.text for c in commands_for(code, doc))
        assert "dfr restart" not in printed and "--yes" not in printed and "--drill" not in printed, code
        assert "dfr tables" not in printed and "dlq list" not in printed and "transactions show" not in printed
        assert "runbook" not in label and "then" not in label.split(), (code, label)


def test_the_tables_rows_keep_their_classification_aligned_within_76_columns() -> None:
    """S27: the rows are aligned on the longest name that leaves room for the longest
    classification (ok-with-warnings, 16 characters); a longer name puts its classification on a
    line of its own, and a short name keeps it on its line."""
    long, longer = "app." + "l" * 54, "app." + "m" * 66
    cache = copy.deepcopy(CACHE)
    cache["tables"]["listed"] = [
        {"table": "app.a", "classification": "ok-with-warnings", "target": "app.a", "reasons": [], "warnings": []},
        {"table": long, "classification": "infeasible", "target": None, "reasons": [], "warnings": []},
        {"table": longer, "classification": "ok-with-warnings", "target": longer, "reasons": [], "warnings": []}]
    lines = render(report(cache=cache), verbose=True).splitlines()
    start = lines.index("  Tables that are not plainly ok:")
    assert lines[start + 1:start + 5] == [
        f"    {'app.a':<32}ok-with-warnings",
        f"    {long}  infeasible",
        f"    {longer}",
        "      ok-with-warnings"]
    assert all(len(line) <= WIDTH for line in lines)


def test_watch_screens_fit_76_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    """--watch: the screen, the line under it, every refresh."""
    import io as io_mod

    from dsql_fallback_replicator.cli import status_cmd

    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    for result in (report(cache=cache), report(holds=3, dlq_pending=1), report(alive=False, sentinel=True),
                   report(frozen=True, holds=1)):
        out = io_mod.StringIO()
        monkeypatch.setattr(status_cmd, "_once", lambda *args, result=result, **kwargs: result)
        for verbose in (False, True):
            code = status_cmd.run_status(CFG, SimpleNamespace(),  # type: ignore[arg-type]
                                         config_label=LABEL, out=out, watch=2.0, verbose=verbose,
                                         clear_screen=True, sleep=lambda seconds: None, iterations=2)
            assert code == result.exit_code
        text = out.getvalue()
        for escape in (status_cmd.HOME, status_cmd.ERASE_LINE, status_cmd.ERASE_DOWN):    # redrawn in place (V2-14)
            text = text.replace(escape, "")
        # S18 (the 2026-12-07 output review): when the screen was read, then the interval, then
        # the way out. The read keeps its seconds: a screen that refreshes every 2s is told apart.
        footers = [line for line in text.splitlines() if line.startswith("  read ")]
        assert len(footers) == 4 and all(line.endswith(" UTC · refreshes every 2s · Ctrl-C to exit")
                                         for line in footers), footers
        assert rendered_problems(text, strict_width=True, tolerate=()) == [], text


def test_a_long_list_of_tables_is_split_over_tables_options_that_fit_the_line() -> None:
    """Twenty names of 30 characters were one word of 600 columns; each --tables list now fits a
    command's continuation line, and every name is still in the command."""
    from dsql_fallback_replicator.runnable import wrap_command

    names = [f"app.table_with_long_name_{n}" for n in range(25)]
    doc = {"verify": {"mismatching_tables": names}, "resync": {"unfinished": [{"table": n} for n in names]}}
    for code in ("verify_mismatch", "resync_unfinished"):
        [command] = commands_for(code, doc)
        assert problems((command,)) == [] and all(len(line) <= 76 for line in wrap_command(command.text))
        listed = [word for word in command.text.split() if word.startswith("app.")]
        assert ",".join(listed).split(",") == names[:20]
    assert [c.text for c in commands_for("verify_mismatch", {"verify": {"mismatching_tables": ["app.a", "app.b"]}})
            ] == ["dfr verify --tables app.a,app.b"]


def test_the_code_ends_the_reason_and_the_command_has_a_line_of_its_own() -> None:
    """The reason alone on line 1, its wait on next: with the command at indent 4 (D108)."""
    assert render(report(cache=_with(lag__max_millis_behind=95_000))).splitlines() == [
        "DEGRADED  a shard is 1m 35s behind the stream tip",
        "",
        "next: [host] wait until the shard catches up:",
        "    dfr status --wait"]


def test_shard_lag_is_not_shown_as_current_while_run_is_down() -> None:
    """The runbook decides a rollback during a DSQL outage on every open shard showing behind 0.0s;
    with replication down that figure is the replicator's last, from before it stopped."""
    text = render(report(alive=False), verbose=True)
    assert "    shardId-000000000001  not measured (replication down)" in text.splitlines()
    assert "behind 0.0s" not in text and "behind 1.2s" not in text


def test_the_lag_and_changes_rows_are_not_run_s_last_figures_while_it_is_down() -> None:
    """S4 (the 2026-12-07 output review): with replication stopped an hour ago the Lag row, what a
    rollback now could lose, still read the replicator's last canary (1.8s), and Changes applied
    showed 1,204 changes "in the last minute": the shard rows on the same screen said "not measured
    (run down)". --json keeps the figures; while replication is on the rows stay as they are."""
    cache = copy.deepcopy(CACHE)
    cache["updated_at"] = (NOW - timedelta(hours=1)).isoformat()
    cache["lag"]["last_applied_at"] = (NOW - timedelta(hours=1, seconds=3)).isoformat()
    result = report(cache=cache, alive=False)
    lines = render(result, verbose=True).splitlines()
    lag = next(i for i, line in enumerate(lines) if line.startswith("  Lag "))
    assert lines[lag:lag + 4] == [
        "  Lag                 not measured (replication down) · last change applied",
        "                      13:32 UTC (1h 3s ago)",
        # "(to 13:32 UTC)" whole: "(to" ended a line and the time began the next.
        "  Changes applied     none since replication stopped; 61,330 in its last",
        "                      hour (to 13:32 UTC)"]
    assert result.doc["lag"]["canary_seconds"] == 1.8 and to_json(result)["lag"]["canary_seconds"] == 1.8
    assert "  Changes applied     61,330 in the last hour" in render(report(), verbose=True).splitlines()
    # A frozen target says n/a (frozen) with replication down too: the freeze stopped it.
    assert "  Lag                 n/a (frozen)" in render(report(frozen=True, alive=False), verbose=True)


def test_a_failed_cdc_stream_says_which_commands_run_where() -> None:
    """S3 (the 2026-12-07 output review), then the 2026-12-18 redesign: one next:, the first
    step, with its place ([admin shell]); the steps after it are the next screens' (the stream
    script's end says them)."""
    result = report(cache=_with(stream__status="FAILED"))
    text = render(result)
    assert text.splitlines() == [
        "BROKEN  the CDC stream is FAILED (no reason given)",
        "",
        "next: [admin shell] create a new CDC stream:",
        "    cd ~/dfr-setup && ./dfr-run stream"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    assert "in the admin shell" not in ACTIONS["stream_failed"]


def test_vague_notes_name_what_to_read() -> None:
    """S17 (the 2026-12-07 output review): lww_anomaly's note was a question ("was a range
    replayed?") over a command that shows nothing about it (status --verbose), and verify_failing's
    ("this shows the error") did not say what to do with what it shows."""
    result = report(cache=_with(invariants__lww_skip_ratio_anomaly=True))
    assert result.assessment.reasons[0].message == (
        "more records than usual were skipped as older than the target's row (LWW skip ratio)")
    assert [c.text for c in COMMANDS["lww_anomaly"]] == ["dfr logs --activity"]
    assert ACTIONS["lww_anomaly"].startswith("expected after a checkpoint reset or replay; else look for another")
    assert ACTIONS["verify_failing"] == "run it for this table to see the whole error; fix that, then run it again"
    assert rendered_problems(render(result), strict_width=True, tolerate=()) == []


def test_a_sentinel_cut_inside_a_character_does_not_make_status_unavailable(tmp_path: Any) -> None:
    """The em dash of the sentinel line is three bytes: a line cut inside it failed to decode, and
    status (and cutback's first look) ended "status could not be determined"."""
    from dsql_fallback_replicator.sentinel import Sentinel, SentinelError

    sentinel = Sentinel(tmp_path, "inst", limit=1)
    sentinel.sentinel_path.write_bytes("5 consecutive fatal exits: X: what — why".encode("utf-8")[:-6])
    assert sentinel.detail() is not None and sentinel.detail().startswith("5 consecutive fatal exits: X: what ")
    with pytest.raises(SentinelError) as refused:
        sentinel.check()
    assert "5 consecutive fatal exits" in (refused.value.why or "")


def test_the_notices_line_wraps_the_same_with_color() -> None:
    """F8 of the review of 2026-12-08: a row is wrapped plain, then painted: its color's bytes
    once counted toward the width. No notices line on the default screen any more (conventions
    §2); the Notices row of --verbose wraps the same with color."""
    from dsql_fallback_replicator.config.digest import all_digests
    from dsql_fallback_replicator.cli.output import plain

    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    cache["config"] = {"digests": {**all_digests(CFG), "mapping": "0000000000000000"}, "loaded_at": None,
                       "files": []}
    result = report(cache=cache)
    assert "SNS" not in render(result)
    for verbose in (False, True):
        assert plain(render(result, color=True, verbose=verbose)) == render(result, verbose=verbose)
    assert "  Notices             no SNS topic: nobody is told when the verdict changes" in render(
        result, verbose=True).splitlines()


def test_a_configuration_run_has_not_loaded_yet_is_a_note_with_what_applies_it() -> None:
    """D21: status compares the digests run recorded when it loaded the files with its own load.
    A note: READY stays, and its next: is the restart once nothing else is to be done (G07: no
    reassurance in the label, dfr start's own preview says what it changes)."""
    from dsql_fallback_replicator.config.digest import all_digests

    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    cache["config"] = {"digests": {**all_digests(NOTIFIED), "mapping": "0000000000000000"}, "loaded_at": None,
                       "files": []}
    result = report(cache=cache, cfg=NOTIFIED)
    assert result.assessment.codes == ("config_not_applied",) and result.exit_code == 0     # a note: still READY
    text = render(result)
    assert text.splitlines() == [
        "READY  replication is current; every table matches DSQL",
        "",
        "next: [host] restart replication to apply the changed configuration:",
        "    dfr start"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    assert to_json(result)["configuration"]["changed"] == ["mapping"]
    cache["config"]["digests"].update(mapping=all_digests(NOTIFIED)["mapping"], concurrency="0000000000000000")
    other = report(cache=cache, cfg=NOTIFIED)
    assert [c.text for c in commands_for("config_not_applied", other.doc)] == ["dfr start"]       # S8, S29
    # Unchanged, or run not running (it reads the files when it starts): nothing to say.
    cache["config"]["digests"] = all_digests(NOTIFIED)
    assert report(cache=cache, cfg=NOTIFIED).assessment.codes == ()
    cache["config"]["digests"]["mapping"] = "0000000000000000"
    assert "config_not_applied" not in report(cache=cache, cfg=NOTIFIED, alive=False).assessment.codes
