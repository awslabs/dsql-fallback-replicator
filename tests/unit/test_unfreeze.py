# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``admin state unfreeze --yes --reason TEXT`` (§3.11): it records who lifted the freeze and why,
and its next step is the one recipe back to DSQL with the unfreeze's time filled in; the
marker it leaves is the one run's start plan and status read. ``admin state reset`` on a frozen
target names the frozen half of that recipe."""

from __future__ import annotations

import io
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import admin_meta
from dsql_fallback_replicator.cli.output import copy_marker
from dsql_fallback_replicator.cli.report import render_json, render_text
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import markers
from dsql_fallback_replicator.meta.lease import LeaseState
from dsql_fallback_replicator.runnable import Command, return_to_dsql_steps

from .runnable_checks import problems, rendered_problems
from .test_frozen_target import FakeDb, Target, config, lease
from .test_markers import T0, LogDb

FROZEN = LeaseState(None, None, None, None, None, 60, 100, T0 - timedelta(days=2), "dba@i-0abc:1:2",
                    "DSQL incident INC-1")


class Db(LogDb):
    """``cutback_log`` in memory, as the unfreeze writes and the marker reads it."""

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        pass


def unfreeze(monkeypatch: pytest.MonkeyPatch, *, yes: bool = True, reason: Any = "DSQL is back",
             state: LeaseState = FROZEN) -> tuple[int, str, Db]:
    db = Db()
    monkeypatch.setattr(admin_meta.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_meta.lease, "read_state", lambda db, **_: state)
    monkeypatch.setattr(admin_meta.lease, "unfreeze", lambda db, record: (record(state), state)[1])
    monkeypatch.setenv("DFR_BY", "ssm-user")
    services = SimpleNamespace(open_target=lambda cfg, admin=False: db, identity=SimpleNamespace(owner_id="i-0abc:1:2"))
    out = io.StringIO()
    code = admin_meta.run_unfreeze(config(), services, yes=yes, out=out, reason=reason)  # type: ignore[arg-type]
    return code, out.getvalue(), db


def test_the_unfreeze_records_who_and_why(monkeypatch: pytest.MonkeyPatch) -> None:
    code, _, db = unfreeze(monkeypatch)
    assert code == ExitCode.OK
    [row] = db.rows
    assert row["kind"] == "unfreeze"
    recorded = json.loads(row["report_json"])
    assert (recorded["reason"], recorded["unfrozen_by"]) == ("DSQL is back", "ssm-user")
    assert (recorded["frozen_by"], recorded["frozen_reason"]) == ("dba@i-0abc:1:2", "DSQL incident INC-1")
    # The marker run's start plan and status read: the time, who and why.
    marker = markers.return_to_dsql(db)  # type: ignore[arg-type]
    assert marker == markers.ReturnToDsql(unfrozen_at=row["started_at"], by="ssm-user", reason="DSQL is back")


@pytest.mark.parametrize("cut", [False, True])
def test_the_freeze_is_lifted_and_recorded_in_one_transaction(monkeypatch: pytest.MonkeyPatch, cut: bool) -> None:
    """Lifted in one commit and recorded in another, a Ctrl-C between them left the freeze lifted with
    no row: no marker of the return to DSQL, so no resync was asked for."""
    from dsql_fallback_replicator.meta import lease as real
    from dsql_fallback_replicator.target.db import TargetDb

    did: list[str] = []

    class Session(LogDb):
        transaction = TargetDb.transaction

        def execute(self, sql: str, params: Any = ()) -> int:
            did.append("lifted")
            return 1

        def fetchone(self, sql: str, params: Any = ()) -> Any:
            if cut:
                raise KeyboardInterrupt
            did.append("recorded")
            return super().fetchone(sql, params)

        def commit(self) -> None:
            did.append("commit")

        def rollback(self) -> None:
            did.append("rollback")

    monkeypatch.setattr(real, "queue_ahead_of_batches", lambda db: None)
    monkeypatch.setattr(real, "read_state", lambda db, **_: FROZEN)

    db: Any = Session()

    def lift() -> None:
        real.unfreeze(db, lambda before: admin_meta.cutback_log.record(db, "unfreeze", {}, commit=False))

    if cut:
        with pytest.raises(KeyboardInterrupt):
            lift()
        assert did == ["lifted", "rollback"]
    else:
        lift()
        assert did == ["lifted", "recorded", "commit"]


def test_the_next_step_is_the_recipe_with_the_time_filled_in(monkeypatch: pytest.MonkeyPatch) -> None:
    activity.reset()
    _, text, db = unfreeze(monkeypatch)
    # print_report records line 1 as the command's (the record's `said:`), once.
    assert activity.said_text() == "done: unfrozen; replication may resume only after a resync from DSQL"
    activity.reset()
    at = db.rows[0]["started_at"].astimezone(timezone.utc)
    assert at == T0 + timedelta(minutes=1)
    # The screen: line 1 the state with its lead (conventions §1), one next:, the recipe's first
    # step, its label on one line without the guide's citation (2026-12-18 defaults: no then: on a
    # default screen).
    assert text == admin_meta.UNFREEZE_WARNING + "\n" + (
        "done: unfrozen; replication may resume only after a resync from DSQL\n"
        "\n"                                            # one blank line before next: (R-D)
        "next: [host] rebuild the target from DSQL, starting with its baseline:\n"
        f"{copy_marker(2, indent=2)}\n"                # a block to copy, its wrapped line counted (R-A)
        "    dfr config set baseline.mode=snapshot baseline.start=at-timestamp \\\n"
        f"      baseline.cutover_at={at:%Y-%m-%dT%H:%M:%SZ}\n"
        f"{copy_marker(None, indent=2)}\n")
    assert rendered_problems(text) == []
    # The full rendering (the log, --verbose): each step asks, so each is a block of its own, the
    # next under then: with what it does (output.steps, step_note): pasted as one block, each line
    # was the answer to the question of the one before it.
    report = admin_meta.unfreeze_report(at, config_label="")
    text = render_text(report, verbose=True)
    assert text.endswith("then: check and prepare the target:\n"
                         "    dfr init\n"
                         "then: start replication:\n"
                         "    dfr start\n"
                         "then: load every table from DSQL:\n"
                         "    dfr admin resync --all\n"
                         "then: compare with DSQL:\n"
                         "    dfr verify")
    # --json keeps the verdict (no lead) and the note with the guide's section.
    assert render_json(report)["verdict"] == "unfrozen: replication may resume only after a resync from DSQL"
    assert text.startswith("done: unfrozen; replication may resume only after a resync from DSQL\n")
    assert render_json(report)["next"]["note"] == ("rebuild the target from DSQL, in this order (runbook, Returning "
                                                   "to DSQL after a rollback)")
    # One recipe (F80): the same commands as runnable's, the time the marker's.
    assert f"baseline.cutover_at={at:%Y-%m-%dT%H:%M:%SZ}" in return_to_dsql_steps(
        unfrozen_at=f"{at:%Y-%m-%dT%H:%M:%SZ}")[0].text
    # Nothing was paused at the rollback (D48): every then: is a step of the recipe, none a resume.
    assert [line for line in text.splitlines() if line.startswith("then:")] == [
        "then: check and prepare the target:", "then: start replication:", "then: load every table from DSQL:",
        "then: compare with DSQL:"]


def test_the_warning_names_no_command_between_backticks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without --yes and a terminal: the warning, then a preview whose command has --reason too
    (D14), exit 2 as every write that only previewed (S5's 0 removed: the benchmark review of
    2026-12-09, rank 10)."""
    assert "`" not in admin_meta.UNFREEZE_WARNING
    code, text, db = unfreeze(monkeypatch, yes=False, reason=None)
    assert code == ExitCode.CONFIG_ERROR and db.rows == []
    assert text.startswith(admin_meta.UNFREEZE_WARNING + "\ndry run: nothing changed (no terminal to ask in)\n"
                           "admin state unfreeze would ")
    # The target named, its AWS place whole (qw11 of the 2026-12-09 CLI benchmark).
    # The dry run's next: gives its question's offer alone (no ", confirmed": the shared skeleton).
    assert text.endswith('next: [host] lift the freeze:\n'
                         '    dfr admin state unfreeze --yes --reason "<why you unfreeze>"\n')
    # The target on the preview's line; next: one line, as its question (at most 70 cells).
    assert "lift the freeze on db\n(ap-northeast-2, account 111122223333): replication could start again\n" in text
    assert rendered_problems(text) == []
    assert problems([Command(text.splitlines()[-1].strip(), confirmed=True)], tolerate=()) == []


def test_an_unfrozen_target_is_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    state = LeaseState(None, None, None, None, None, 60, 100, None, None, None)
    code, text, db = unfreeze(monkeypatch, state=state)
    assert code == ExitCode.OK and db.rows == []
    assert text == "nothing to do: replication is not frozen\n"


@pytest.mark.parametrize("frozen", [True, False])
def test_reset_names_the_next_step_of_the_recipe(monkeypatch: pytest.MonkeyPatch, frozen: bool) -> None:
    """On a frozen target the reset is the first half of the frozen recipe; the unfreeze is next.
    Otherwise a first init."""
    monkeypatch.setattr(admin_meta.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_meta.lease, "read_state", lambda db, **_: lease(frozen=frozen))
    monkeypatch.setattr(admin_meta.lease, "queue_ahead_of_batches", lambda db: None)
    target = Target()
    services = SimpleNamespace(open_target=lambda cfg, admin=False: FakeDb(target))
    out = io.StringIO()
    assert admin_meta.run_reset(config(), services, yes=True, out=out) == ExitCode.OK  # type: ignore[arg-type]
    lines = out.getvalue().splitlines()
    assert lines[0] == "done: the replication state is empty"         # a lead, no command name
    if frozen:
        frozen_half = return_to_dsql_steps(unfrozen_at=None)
        assert frozen_half[0].text == "dfr admin state reset"           # this command, done
        assert lines[-2:] == ["next: [host] lift the freeze, which prints the way back to DSQL:",
                              "    " + frozen_half[1].text]
    else:
        assert lines[-2:] == ["next: [host] a first init again, with the baseline check:",
                              "    dfr init --confirm-migration-complete"]
    assert rendered_problems(out.getvalue()) == []
    assert problems([Command(lines[-1].strip())]) == []


def test_the_unfreeze_time_is_written_in_utc_as_config_set_takes_it() -> None:
    report = admin_meta.unfreeze_report(datetime(2026, 12, 5, 19, 0, 7, 123456, tzinfo=timezone(timedelta(hours=9))),
                                        config_label="")
    assert report.next[0].text.endswith("baseline.cutover_at=2026-12-05T10:00:07Z")
