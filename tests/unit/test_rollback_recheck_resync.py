# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Rollback's look right before the freeze reads the resync again (the CLI benchmark of
2026-12-09, rank 2, part 1).

The resync was read once, at the first look. A ``dfr admin resync`` a colleague started during
the orphan scan, the --verify offer or the typed questions was frozen mid-table: what the resync
check itself calls "a rollback now freezes a half-reloaded table". The look right before the
freeze now compares the newest resync with the first look's (``_Quick.resync_started_since``):
one started since (a newer record: another run id, or the interrupted run taken over, which
keeps its id and begins again), or the interrupted one found running again, refuses with who
started it and when, even with --force. --force accepts the resync the first look found
running, still running at the freeze or ended since; never a new one.
"""

from __future__ import annotations

import dataclasses
import json
from datetime import timedelta
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import cutback_cmd
from dsql_fallback_replicator.meta.resync_run import ResyncRun, ResyncState
from dsql_fallback_replicator.meta.snapshot_progress import Progress

from .test_cutback_output import (NOW, RESYNC_AT, RESYNC_UNIT, Scenario, at, checks, cutback, flat, reloaded,
                                  resync_started, run_stopped, screen_problems)
from .test_rollback_terminal import FORCE, REASON, ROLLBACK, terminal

REASON_TEXT = "DSQL incident INC-1"
REFUSED = "refused: 1 check got worse during the checks"
# The row of the check right before the freeze (its detail, with who and when, in --json and the log).
STARTED_ROW = "  ✗ a resync started since the checks: it is running"
WHY = "a rollback now freezes a half-reloaded table"
STARTED = f"a resync started since the checks: by bob at {at(RESYNC_AT)}"
# The first look's resync, kim's: reloading app.items when it looked.
KIMS_AT = NOW - timedelta(minutes=12)
KIMS = ResyncRun("r1", "kim", KIMS_AT, ("app.items",), {"app.items": 4_000_000}, RESYNC_UNIT, None, None)
KIMS_ROW = reloaded("app.items", 0.15, done=False, run_id="r1")
KIMS_RELOAD = ("a resync is reloading app.items (upsert phase, 1.2 M of about 4.0 M rows): a rollback now "
               "freezes a half-reloaded table")


def resync_check(document: dict[str, Any]) -> dict[str, Any]:
    """The --json document's resync check made right before the freeze."""
    [check] = [c for c in document["checks"] if c["label"] == "resync" and c["detail"].startswith("now: ")]
    return check


def interrupted(**kwargs: Any) -> tuple[ResyncRun, Progress]:
    """kim's resync of app.orders, interrupted 2 hours ago with app.orders half-reloaded."""
    run = ResyncRun("r1", "kim", NOW - timedelta(hours=2), ("app.orders",), {"app.orders": 4_000_000}, RESYNC_UNIT,
                    None, None)
    return dataclasses.replace(run, **kwargs), reloaded("app.orders", 2, done=False, run_id="r1")


# --------------------------------------------------------------------------- a resync started since the checks


@pytest.mark.parametrize("force", [False, True])
def test_a_resync_started_between_the_look_and_the_freeze_refuses(monkeypatch: pytest.MonkeyPatch,
                                                                   force: bool) -> None:
    """No resync at the first look; bob's reloads app.orders right before the freeze. Nothing is
    frozen, with --force or without: --force accepted what the checks found, and they found none.
    The item says who started it and when, and to wait for it; next: check again."""
    s = resync_started()
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=force, reason=REASON_TEXT)
    document = json.loads(raw)
    assert code == 1 and s.freezes == 0 and s.applies == []
    assert document["refused"] and not document["would_apply"] and document["actions"] == []
    assert checks(document, "resync") == [("fail", f"now: {STARTED}, reloading app.orders; {WHY}")]
    check = resync_check(document)
    # The wait that ends by itself at READY (batch B's review, B-C4), not --watch.
    assert check["action"] == "wait for it to end" and check["commands"] == ["dfr status --wait --timeout 24h"]
    assert [c["text"] for c in document["next"]["commands"]] == ["dfr rollback"]

    s = resync_started()
    code, text = cutback(monkeypatch, s, "apply", force=force, reason=REASON_TEXT)
    assert code == 1 and s.freezes == 0
    assert text == (f"{REFUSED}\n{STARTED_ROW}\n"
                    "\n"
                    "next: [host] check again, and decide on what it finds now:\n"
                    "    dfr rollback\n")
    assert "--force" not in text and screen_problems(text) == []
    _, verbose = cutback(monkeypatch, resync_started(), "apply", force=force, reason=REASON_TEXT, verbose=True)
    assert f"✗ resync now: {STARTED}, reloading app.orders; {WHY}" in flat(verbose)


def test_a_resync_that_started_and_ended_between_the_looks_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    """Started after the first look and done by the freeze: the checks and the trust report are
    from before its reload (the table was verified then). Refused, with --force or without, after
    no resync or after an older one that had ended; no remedy of its own: check again."""
    older = ResyncRun("r0", "kim", NOW - timedelta(hours=30), ("app.orders",), {}, RESYNC_UNIT,
                      NOW - timedelta(hours=29), "done")
    for first, rows in ((None, ()), (older, (reloaded("app.orders", 30, run_id="r0"),))):
        for force in (False, True):
            s = resync_started(running=False, first=first, first_rows=rows)
            code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=force, reason=REASON_TEXT)
            document = json.loads(raw)
            assert code == 1 and s.freezes == 0 and document["refused"]
            ended = at(NOW - timedelta(minutes=1))
            assert checks(document, "resync") == [
                ("fail", f"now: {STARTED}, on app.orders, and ended at {ended}; the checks are from before its "
                         "reload")]
            check = resync_check(document)
            assert check["action"] is None and check["commands"] == []


# --------------------------------------------------------------------------- what --force accepts


def test_force_accepts_the_resync_the_first_look_found_running(monkeypatch: pytest.MonkeyPatch) -> None:
    """kim's resync runs at the first look (a failed check) and right before the freeze, or has
    ended by then: --force accepted it, and the rollback goes on. Without --force it is refused
    at the first look, as before."""
    ended = dataclasses.replace(KIMS, finished_at=NOW - timedelta(minutes=1), result="done")
    done = dataclasses.replace(KIMS_ROW, phase="done", completed_at=NOW - timedelta(minutes=1))
    for later in (None, (KIMS, True, [KIMS_ROW]), (ended, False, [done])):
        s = Scenario(resync=KIMS, resync_running=True, progress=[KIMS_ROW], resync_later=later)
        code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=True, reason=REASON_TEXT)
        document = json.loads(raw)
        assert code == 0 and s.freezes == 1 and document["forced"] and not document["refused"], later
        assert checks(document, "resync") == [("fail", KIMS_RELOAD)]
    s = Scenario(resync=KIMS, resync_running=True, progress=[KIMS_ROW])
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, reason=REASON_TEXT)
    assert code == 1 and s.freezes == 0 and json.loads(raw)["refused"]


def test_force_refuses_a_resync_started_after_the_one_it_accepted(monkeypatch: pytest.MonkeyPatch) -> None:
    """kim's resync runs at the first look and --force accepts it; bob's replaced it right before
    the freeze (another run id). Refused: the first look's item shows as accepted, the new one
    below it, with bob and the time."""
    s = resync_started(first=KIMS, first_running=True, first_rows=(KIMS_ROW,))
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=True, reason=REASON_TEXT)
    document = json.loads(raw)
    assert code == 1 and s.freezes == 0 and document["refused"] and not document["would_apply"]
    assert checks(document, "resync") == [("fail", KIMS_RELOAD),
                                          ("fail", f"now: {STARTED}, reloading app.orders; {WHY}")]
    s = resync_started(first=KIMS, first_running=True, first_rows=(KIMS_ROW,))
    _, text = cutback(monkeypatch, s, "apply", force=True, reason=REASON_TEXT)
    assert text.splitlines()[:2] == [REFUSED, STARTED_ROW]
    assert screen_problems(text) == []
    # The full rendering shows the first look's item as accepted, the new one below it.
    s = resync_started(first=KIMS, first_running=True, first_rows=(KIMS_ROW,))
    _, verbose = cutback(monkeypatch, s, "apply", force=True, reason=REASON_TEXT, verbose=True)
    shown = flat(verbose)
    assert f"! resync {KIMS_RELOAD} (accepted with --force) ✗ resync now: {STARTED}, reloading app.orders" in shown


def test_the_interrupted_resync_taken_over_since_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    """kim's interrupted resync (a failed check --force accepts) taken over by bob after the first
    look: the same run id, begun again. It reloads the table the check said was left half-done,
    which --force accepted as it was, not reloaded under the freeze."""
    run, row = interrupted()
    taken = dataclasses.replace(run, by="bob", started_at=RESYNC_AT)
    moved = dataclasses.replace(row, updated_at=NOW - timedelta(seconds=10))
    s = Scenario(resync=run, progress=[row], resync_later=(taken, True, [moved]))
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=True, reason=REASON_TEXT)
    document = json.loads(raw)
    assert code == 1 and s.freezes == 0 and document["refused"]
    assert resync_check(document)["detail"] == f"now: {STARTED}, reloading app.orders; {WHY}"


def test_the_interrupted_resync_found_running_again_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first look found kim's resync not running (its row had not moved for 5 minutes, or its
    unit was not active), and it runs right before the freeze: the same record. --force accepted a
    stopped resync, not one that writes under the freeze."""
    run, row = interrupted()
    moved = dataclasses.replace(row, updated_at=NOW - timedelta(seconds=10))
    s = Scenario(resync=run, progress=[row], resync_later=(run, True, [moved]))
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=True, reason=REASON_TEXT)
    document = json.loads(raw)
    assert code == 1 and s.freezes == 0 and document["refused"]
    assert resync_check(document)["detail"] == (
        f"now: the interrupted resync the checks found runs again: started by kim at "
        f"{at(NOW - timedelta(hours=2))}, reloading app.orders; {WHY}")


def test_a_resync_that_ended_before_the_first_look_does_not_refuse(monkeypatch: pytest.MonkeyPatch) -> None:
    """The same finished record at both looks: nothing started since, and no --force is needed
    (its reload is older than every match)."""
    older = ResyncRun("r0", "kim", NOW - timedelta(hours=30), ("app.orders",), {}, RESYNC_UNIT,
                      NOW - timedelta(hours=29), "done")
    s = Scenario(resync=older, progress=[reloaded("app.orders", 30, run_id="r0")])
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, reason=REASON_TEXT)
    assert code == 0 and s.freezes == 1 and not json.loads(raw)["refused"]


# --------------------------------------------------------------------------- the terminal's questions


def test_a_resync_started_during_the_questions_refuses_the_terminal_rollback(monkeypatch: pytest.MonkeyPatch) -> None:
    """dfr rollback in a terminal: the checks pass, the reason and the word are typed, and bob's
    resync began meanwhile. The look right before the freeze refuses it."""
    s = resync_started()
    code, text = terminal(monkeypatch, s, f"{REASON_TEXT}\nrollback\n")
    assert code == 1 and s.freezes == 0 and s.applies == []
    after = text.split(REASON + ROLLBACK, 1)[1]
    assert after.splitlines()[:2] == [REFUSED, STARTED_ROW]


def test_force_typed_for_one_resync_does_not_accept_the_next(monkeypatch: pytest.MonkeyPatch) -> None:
    """force typed for kim's running resync; bob's replaced it while the questions were asked."""
    s = resync_started(first=KIMS, first_running=True, first_rows=(KIMS_ROW,))
    code, text = terminal(monkeypatch, s, f"{REASON_TEXT}\nforce\n")
    assert code == 1 and s.freezes == 0
    assert "  ✗ a resync is running: a rollback now freezes a half-reloaded table\n\n" + REASON + FORCE in text
    after = text.split(FORCE, 1)[1]
    assert after.splitlines()[:2] == [REFUSED, STARTED_ROW] and ROLLBACK not in text


# --------------------------------------------------------------------------- the comparison and the reads


def state(run: Optional[ResyncRun], running: bool = False) -> ResyncState:
    return ResyncState(run, running, (), None, ())


R1 = ResyncRun("r1", "kim", NOW - timedelta(minutes=12), ("app.orders",), {}, RESYNC_UNIT, None, None)
R1_ENDED = dataclasses.replace(R1, finished_at=NOW - timedelta(minutes=2), result="done")
R1_TAKEN = dataclasses.replace(R1, by="bob", started_at=NOW - timedelta(minutes=3))
R2 = dataclasses.replace(R1, run_id="r2", by="bob", started_at=NOW - timedelta(minutes=4))


@pytest.mark.parametrize(("first", "now", "worse"), [
    (None, None, False),                                    # not read (a frozen target's zeros)
    (state(None), state(None), False),                      # no resync ever
    (state(None), state(R1, True), True),                   # one started since, running
    (state(None), state(R1_ENDED), True),                   # one started and ended since
    (state(R1, True), state(R1, True), False),              # the one --force accepted, still running
    (state(R1, True), state(R1_ENDED), False),              # it ended since
    (state(R1, True), state(R1), False),                    # it was killed since: its tables stay as accepted
    (state(R1_ENDED), state(R1_ENDED), False),
    (state(R1_ENDED), state(R2, True), True),               # a newer run id
    (state(R1, True), state(R2, True), True),               # a newer run id, after the one accepted
    (state(R1), state(R1, True), True),                     # the interrupted one runs again
    (state(R1), state(R1_TAKEN, True), True),               # taken over: the same id, begun again
    (state(R1), state(R1_TAKEN), True),                     # taken over and ended or killed since
    (state(R1, True), state(None), False),                  # the record is gone: nothing newer
    (None, state(R1, True), True),                          # nothing read at first, a resync now
])
def test_the_resync_is_compared_by_its_record_and_whether_it_runs(first: Optional[ResyncState],
                                                                  now: Optional[ResyncState], worse: bool) -> None:
    before = cutback_cmd._Quick(None, 0, 0, 0, resync=first)
    later = cutback_cmd._Quick(None, 0, 0, 0, resync=now)
    assert later.resync_started_since(before) is worse
    assert later.worse_than(before) == ({"resync"} if worse else set())


@pytest.mark.parametrize(("mode", "frozen", "reads"), [("dry-run", False, 1), ("apply", False, 2),
                                                       ("apply", True, 1)])
def test_apply_reads_the_resync_again_right_before_the_freeze(monkeypatch: pytest.MonkeyPatch, mode: str,
                                                              frozen: bool, reads: int) -> None:
    """The first look reads it once (the resync check and the trust report); --apply once more
    right before the freeze, with systemd asked again for a unit's resync. A frozen target is not
    looked at again."""
    calls: list[Any] = []
    real = cutback_cmd._resync_state

    def counted(db: Any, now: Any) -> ResyncState:
        calls.append(now)
        return real(db, now)

    monkeypatch.setattr(cutback_cmd, "_resync_state", counted)
    code, _ = cutback(monkeypatch, Scenario(frozen=frozen), mode, reason=REASON_TEXT)
    assert code == 0 and len(calls) == reads


def test_the_refusal_s_document_keeps_its_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """--json: the same keys as any refusal right before the freeze; the resync block is the first
    look's, as the lag and writes blocks are (the check right before the freeze says what changed)."""
    _, raw = cutback(monkeypatch, resync_started(), "apply", as_json=True, force=True)
    document = json.loads(raw)
    _, other = cutback(monkeypatch, run_stopped(), "apply", as_json=True, force=True)
    assert set(document) == set(json.loads(other))
    assert document["resync"]["run_id"] is None and not document["resync"]["running"]
