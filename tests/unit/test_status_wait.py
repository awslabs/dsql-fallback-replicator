# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Status and the commands in progress, and ``dfr status --wait`` (rank 2 (2) and rank 6 of the
2026-12-09 CLI benchmark; D8 and D13 of batch B): a ``·`` row for a command its lock proves, a
``!`` row for one left over (for a day after its start, the JSON always), the JSON's
``in_progress`` only when there is one; the wait ending once every table has a verification
result (decision 2 of 2026-12-18: READY 0, DEGRADED 1 when a table differs) or at FROZEN (4), at
its timeout with the verdict's code and nothing on stderr, one screen or one JSON document, the
live line only on a terminal; its usage errors (exit 3, as status's every one), and which of the
waits holds the terminal. Every time is test_status's NOW, given to each screen."""

from __future__ import annotations

import dataclasses
import io
import json
import re
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from dsql_fallback_replicator.cli import commands, status_cmd, surface
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.status_cmd import in_progress_items, render, to_json
from dsql_fallback_replicator.errors import ConfigError, TargetUnavailable
from dsql_fallback_replicator.exit_codes import StatusExitCode
from dsql_fallback_replicator.meta import operation

from .runnable_checks import rendered_problems
from .test_status import CACHE, CFG, LABEL, NOTIFIED, NOW, VERIFIED, inputs, report

VERIFIED_CACHE = {**CACHE, "verify": VERIFIED}          # READY's short screen (test_status's layout)
# The first verification round, an hour in: 40 of 45 tables verified (not stale yet).
FIRST_ROUND = {"verified": 40, "unverified": 5, "first_round_started_at": (NOW - timedelta(hours=1)).isoformat()}

ROLLBACK = operation.InProgress("rollback", command="rollback", by="alice", pid=4242, host="ip-10-0-1-5", session=7,
                                phase="at its questions", since=NOW - timedelta(minutes=3))
LEFT = operation.InProgress("resync", command="admin resync --all", by="carol", pid=99, host="ip-10-0-1-5",
                            session=8, phase="reloading", since=NOW - timedelta(hours=1), stale=True)


def with_entries(*entries: operation.InProgress, cfg: Any = NOTIFIED, now: Any = NOW, **kwargs: Any) -> Any:
    found = dataclasses.replace(inputs(**{"cache": VERIFIED_CACHE, **kwargs}), in_progress=list(entries))
    return status_cmd.assemble(cfg, found, config_label=LABEL, now=now)


# --------------------------------------------------------------------------- in progress (D8)


def test_a_command_in_progress_and_one_left_over_show_under_the_verdict() -> None:
    """A ``!`` row each (conventions §2: what changes what you do next): a rollback, resync or
    teardown is refused while one runs, and one left over may have changed something."""
    text = render(with_entries(ROLLBACK, LEFT))
    assert text.splitlines() == [
        "READY  replication is current; every table matches DSQL",
        "  ! dfr rollback by alice since 14:29 UTC, at its questions",
        # One line (conventions §2), as bare dfr says it (G02): "it may have changed something"
        # (B-UX-9: reloading changes tables) only when it fits; --verbose's Left over row has it.
        "  ! dfr admin resync by carol ended without finishing (13:32 UTC)"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    # None: the screen as before.
    assert render(with_entries()).splitlines() == ["READY  replication is current; every table matches DSQL"]


def test_a_row_left_over_shows_for_a_day_and_stays_in_the_json() -> None:
    later = LEFT.since + operation.LEFT_OVER          # type: ignore[operator]
    found = with_entries(LEFT, now=later)
    assert "left over" not in render(found)
    assert to_json(found)["in_progress"] == [LEFT.as_json()] and to_json(found)["in_progress"][0]["stale"] is True
    assert in_progress_items(found.doc, later - timedelta(seconds=1)) == [
        ("!", "left over", LEFT.text(later - timedelta(seconds=1)))]


def test_the_json_has_in_progress_only_when_there_is_one() -> None:
    document = to_json(with_entries(ROLLBACK))
    assert document["in_progress"] == [{"kind": "rollback", "command": "rollback", "by": "alice",
                                         "since": ROLLBACK.since.isoformat(),   # type: ignore[union-attr]
                                         "phase": "at its questions", "pid": 4242, "host": "ip-10-0-1-5",
                                         "stale": False}]
    assert "in_progress" not in to_json(with_entries())
    # What dfr's screen reads back from it is the same entry.
    assert operation.entries(json.loads(json.dumps(document))["in_progress"])[0].text(NOW) == ROLLBACK.text(NOW)


def test_verbose_has_a_row_for_each() -> None:
    text = render(with_entries(ROLLBACK, LEFT), verbose=True)
    lines = text.splitlines()
    at = lines.index("  In progress         dfr rollback by alice since 14:29 UTC, at its")
    assert lines[at:at + 6] == [
        "  In progress         dfr rollback by alice since 14:29 UTC, at its",
        "                      questions; a rollback, resync or teardown is refused",
        "                      until it ends",
        "  Left over           dfr admin resync by carol (13:32 UTC) ended without",
        "                      finishing; it was reloading and may have changed",
        "                      something (this screen shows what is left)"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_a_resync_the_resync_row_shows_running_is_not_said_twice() -> None:
    running = operation.InProgress("resync", command="admin resync", by="carol", session=8, phase="reloading",
                                   since=NOW - timedelta(minutes=1))
    doc = {"in_progress": [running.as_json()], "resync": {"running": True}}
    assert in_progress_items(doc, NOW) == []
    assert in_progress_items({**doc, "resync": {"running": False}}, NOW) == [
        ("·", "in progress", "dfr admin resync by carol since 14:31 UTC, reloading; a resync is refused until it "
                             "ends")]
    # One whose details are not written yet: the lock alone.
    pending = operation.InProgress("teardown", session=9, written=False)
    assert in_progress_items({"in_progress": [pending.as_json()]}, NOW) == [
        ("·", "in progress", "dfr teardown (its details are not written yet); a rollback, resync or teardown is "
                             "refused until it ends")]


TEARDOWN = operation.InProgress("teardown", command="teardown", by="ssm-user", pid=4242, host="ip-10-0-1-5",
                                session=7, phase="stopping replication", since=NOW - timedelta(minutes=1))


@pytest.mark.parametrize("alive", [True, False])
def test_a_teardown_that_runs_is_the_state_and_its_one_step_is_to_let_it_finish(alive: bool) -> None:
    """As bare dfr says it (next_cmd._teardown_running, problem 63): a teardown past its question
    takes the fallback down, so line 1 says it runs (its verdict word stays, and its exit code),
    with no row of its own and no step of replication's: run stopped by it read ``next: start
    replication: dfr start`` (the second review of the 2026-12-19 fixes), which a teardown's lock
    does not refuse. A watch's frame has no next:. One whose row is not written yet: the same."""
    found = with_entries(TEARDOWN, alive=alive, **({} if alive else {"cache_age": 400}))
    word = "READY" if alive else "BROKEN"
    assert render(found).splitlines() == [
        f"{word}  dfr teardown by ssm-user is running (since 14:31 UTC)",
        "",
        "next: [host] let it finish; see when it ends:",
        "    dfr status"]
    assert render(found, watch=True).splitlines() == [f"{word}  dfr teardown by ssm-user is running (since 14:31 UTC)"]
    assert "dfr start" not in render(found, verbose=True)
    pending = with_entries(operation.InProgress("teardown", session=9, written=False), alive=False, cache_age=400)
    assert render(pending).splitlines()[:1] == ["BROKEN  dfr teardown is running"]
    assert render(pending).splitlines()[-1] == "    dfr status"


def test_a_teardown_at_its_question_holds_back_a_step_that_acts() -> None:
    """At its question, a step that acts waits for its operator, as bare dfr's let_it_finish: its
    row is a ✗ and next: sees where it stands; a look (``dfr status …``) is not held back."""
    asking = dataclasses.replace(TEARDOWN, phase="at its question")
    assert render(with_entries(asking, alive=False, cache_age=400)).splitlines() == [
        "BROKEN  replication is not running",
        "  ✗ dfr teardown by ssm-user since 14:31 UTC, at its question",
        "",
        "next: [host] once ssm-user answers or ends it, see where it stands:",
        "    dfr status"]
    assert render(with_entries(asking, holds=3)).splitlines() == [
        "DEGRADED  3 records wait on a UNIQUE conflict",
        "  ! dfr teardown by ssm-user since 14:31 UTC, at its question",
        "",
        "next: [host] see the holds:",
        "    dfr status --verbose"]


def test_a_reason_and_a_command_in_progress_share_the_label_column() -> None:
    """The reason is line 1, the command in progress a ``!`` row under it, then the reason's next:."""
    assert render(with_entries(ROLLBACK, holds=3)).splitlines() == [
        "DEGRADED  3 records wait on a UNIQUE conflict",
        "  ! dfr rollback by alice since 14:29 UTC, at its questions",
        "",
        "next: [host] see the holds:",
        "    dfr status --verbose"]


# --------------------------------------------------------------------------- status --wait (D13)


class Ticks:
    """The wait's clock, which its ``sleep`` alone moves on."""

    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def degraded() -> Any:
    return report(holds=3, cfg=NOTIFIED)


def ready() -> Any:
    return report(cfg=NOTIFIED, cache=VERIFIED_CACHE)


def wait(monkeypatch: pytest.MonkeyPatch, looks: list[Any], *, timeout: float = 1800.0, as_json: bool = False,
         err: Any = None) -> tuple[int, str, str, Ticks]:
    """``status --wait``: each look the next of ``looks`` (an exception raised), the last again."""
    seen = list(looks)

    def once(*args: Any, **kwargs: Any) -> Any:
        found = seen.pop(0) if len(seen) > 1 else seen[0]
        if isinstance(found, BaseException):
            raise found
        return found

    monkeypatch.setattr(status_cmd, "_once", once)
    monkeypatch.setenv("TERM", "xterm")
    out, err = io.StringIO(), err if err is not None else io.StringIO()
    ticks = Ticks()
    code = status_cmd.run_status(CFG, SimpleNamespace(), config_label=LABEL, out=out,  # type: ignore[arg-type]
                                 as_json=as_json, wait=timeout, err=err, sleep=ticks.sleep, ticks=ticks,
                                 now=lambda: NOW)
    return code, out.getvalue(), err.getvalue(), ticks


def test_the_wait_ends_at_ready_with_one_screen(monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, err, ticks = wait(monkeypatch, [degraded(), degraded(), ready()])
    assert code == 0 and ticks.slept == [10.0, 10.0] and err == ""
    assert out == render(ready()) + "\n" and out.count("READY  ") == 1 and "DEGRADED" not in out


def test_frozen_ends_the_wait_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    frozen = report(frozen=True, cfg=NOTIFIED)
    code, out, err, ticks = wait(monkeypatch, [frozen])
    assert code == int(StatusExitCode.FROZEN) == 4 and ticks.slept == [] and err == ""
    assert out.startswith("FROZEN")


def test_the_timeout_ends_on_the_last_verdict_with_its_code_and_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    """At the limit the screen of that moment, with its code; nothing on stderr (G07): a wait
    for the verification says to wait again (G07-status-wait-limit)."""
    code, out, err, ticks = wait(monkeypatch, [degraded()], timeout=30.0)
    assert code == degraded().exit_code == int(StatusExitCode.DEGRADED) and ticks.slept == [10.0, 10.0, 10.0]
    assert out == render(degraded(), waited_out=True) + "\n" and err == ""
    verifying = report(cfg=NOTIFIED, cache={**CACHE, "verify": {**VERIFIED, **FIRST_ROUND}})
    code, out, err, _ = wait(monkeypatch, [verifying], timeout=30.0)
    assert code == int(StatusExitCode.DEGRADED) and err == "" and out.splitlines() == [
        "DEGRADED  not ready to roll back yet: comparing tables (40 of 45 done)",
        "",
        "next: [host] wait again until every table is compared:",
        "    dfr status --wait"]


def test_the_json_is_one_document(monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, _, _ = wait(monkeypatch, [degraded(), ready()], as_json=True)
    document = json.loads(out)
    assert code == 0 and document["verdict"] == "READY"
    code, out, err, _ = wait(monkeypatch, [degraded()], timeout=10.0, as_json=True)
    assert json.loads(out)["verdict"] == "DEGRADED" and err == ""


def test_a_verdict_no_wait_heals_ends_the_wait_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Batch B's review, B-UX-8: a failed resync or run stopped after a fatal error does not change
    unless a person acts. The wait ends at its first look with the verdict's code and its screen
    (with its next:); a reason that may heal keeps it going, and run down without the sentinel is
    waited for (systemd may start it again)."""
    from . import test_status_reloads as reloads

    failed = reloads.report(reloads={"trust": reloads.trust(), "resync": reloads.resync(unfinished=reloads.INTERRUPTED)})
    assert status_cmd.needs_action(failed) == ("resync_unfinished",)
    code, out, err, ticks = wait(monkeypatch, [failed, ready()])
    assert code == failed.exit_code == int(StatusExitCode.BROKEN) and ticks.slept == []
    assert out == render(failed) + "\n" and "    dfr admin resync --tables app.orders\n" in out and err == ""
    stopped = report(sentinel=True, alive=False, holds=3, cfg=NOTIFIED)
    assert status_cmd.needs_action(stopped) == ("sentinel",)
    code, _, err, ticks = wait(monkeypatch, [stopped, ready()], as_json=True)
    assert code == 2 and ticks.slept == [] and err == ""
    for heals in (degraded(), report(alive=False, cfg=NOTIFIED)):
        assert status_cmd.needs_action(heals) == ()
        code, _, err, ticks = wait(monkeypatch, [heals, ready()])
        assert code == 0 and ticks.slept == [10.0] and err == ""


def test_a_target_that_does_not_answer_is_waited_for(monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, _, ticks = wait(monkeypatch, [TargetUnavailable("the target does not answer"), ready()])
    assert code == 0 and ticks.slept == [10.0] and out.startswith("READY")


def test_the_live_line_is_the_terminal_s_only(monkeypatch: pytest.MonkeyPatch) -> None:
    """What the wait waits on, how long it has waited, and that a Ctrl-C is safe (G07-status-
    wait-live); erased before the screen, which goes to stdout alone."""
    err = Terminal()
    code, out, said, _ = wait(monkeypatch, [degraded(), ready()], err=err)
    assert code == 0 and "  ◌ reading the status, 0s · safe to Ctrl-C" in said
    assert "  ◌ 3 records wait on a UNIQUE conflict, 0s · safe to Ctrl-C" in said and said.endswith("\r\x1b[K")
    assert "◌" not in out
    code, _, said, _ = wait(monkeypatch, [degraded(), ready()])
    assert code == 0 and said == ""                     # not a terminal: nothing on stderr


@pytest.mark.parametrize("words,what", [
    (("--wait", "--watch"), "--wait and --watch do not go together"),
    (("--timeout", "5m"), "--timeout applies to status --wait only"),
    (("--wait", "--tables"), "--wait does not apply to status --tables")])
def test_its_usage_errors_are_status_s_3(words: tuple[str, ...], what: str) -> None:
    """Status's usage errors exit 3, its parser's too: 2 is BROKEN's code (21-7)."""
    with pytest.raises(ConfigError) as caught:
        commands.cmd_status(parse_args([LABEL, "status", *words]))
    assert caught.value.exit_code == int(StatusExitCode.UNAVAILABLE) == 3 and caught.value.what == what


@pytest.mark.parametrize("value", ["5s", "25h"])
def test_the_timeout_s_bounds(value: str, capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        parse_args([LABEL, "status", "--wait", "--timeout", value])
    assert caught.value.code == 3 and "must be from 10s to 24h" in capsys.readouterr().err


def test_only_the_rollback_s_wait_holds_the_terminal() -> None:
    """status --wait ends by itself: a block may go on after it; rollback --wait asks after it."""
    assert not surface.holds_terminal(["status", "--wait"])
    assert not surface.holds_terminal(["status", "--wait", "--timeout", "2h"])
    assert surface.holds_terminal(["status", "--watch"])
    assert surface.holds_terminal(["rollback", "--wait", "5m"])


def test_the_wait_ends_once_every_table_has_a_result(monkeypatch: pytest.MonkeyPatch) -> None:
    """Decision 2 of the 2026-12-18 redesign: --wait waits until every table is verified. A table
    that differs has its result: once the others match, it ends on DEGRADED (1) with the tables
    that differ; with verification off nothing compares them, so it ends at its first look."""
    verifying = {**VERIFIED, **FIRST_ROUND}
    differ = {**verifying, "verified": 43, "unverified": 2, "mismatching": 2, "mismatching_tables": ["app.a", "app.b"]}
    looks = [report(cfg=NOTIFIED, cache={**CACHE, "verify": verifying}),
             report(cfg=NOTIFIED, cache={**CACHE, "verify": differ})]
    code, out, err, ticks = wait(monkeypatch, looks)
    assert code == int(StatusExitCode.DEGRADED) and ticks.slept == [10.0] and err == ""
    assert out.splitlines()[:2] == ["DEGRADED  2 of 45 tables differ from DSQL", "  ✗ app.a and app.b"]
    assert status_cmd.wait_ended(looks[1]) and not status_cmd.wait_ended(looks[0])
    off = report(cfg=NOTIFIED, cache={**CACHE, "verify": {**verifying, "enabled": False}})
    code, out, _, ticks = wait(monkeypatch, [off, ready()])
    assert code == int(StatusExitCode.DEGRADED) and ticks.slept == [], out
    assert out.splitlines() == ["DEGRADED  5 of 45 tables not verified yet",
                                "",
                                "next: [host] verify them while DSQL is up (verification is off):",
                                "    dfr verify"]


@pytest.mark.parametrize("extra, first", [
    ({"failing_tables": {"app.users": "cannot read app.users: timeout"}}, "DEGRADED  1 table cannot be verified"),
    ({"extra_rows_not_checked": {"app.users": "no unique key"}, "extra_rows_not_checked_count": 1},
     "DEGRADED  1 table cannot be searched for target rows DSQL lacks"),
])
def test_the_wait_ends_when_only_tables_no_pass_can_verify_are_left(monkeypatch: pytest.MonkeyPatch,
                                                                   extra: dict[str, Any], first: str) -> None:
    """G07: the wait ends once nothing is left to compare, the tables no pass can verify included
    (verify_failing, verify_incomplete): DEGRADED (1) at its first look, line 1 the fact and the ✗
    row only which table (a fact told once; the error and example are --verbose's). A table still
    being compared besides keeps it waiting."""
    base = {**VERIFIED, **FIRST_ROUND, "verified": 44, "unverified": 1, "unverified_tables": ["app.users"]}
    look = report(cfg=NOTIFIED, cache={**CACHE, "verify": {**base, **extra}})
    code, out, err, ticks = wait(monkeypatch, [look])
    assert code == int(StatusExitCode.DEGRADED) and ticks.slept == [] and err == "", out
    assert status_cmd.wait_ended(look)
    assert out.splitlines()[:2] == [first, "  ✗ app.users"], out
    assert rendered_problems(out, strict_width=True) == [], out
    verbose = render(look, verbose=True).splitlines()
    assert verbose[0] == first and verbose[1].startswith(f"  ✗ {first.split('  ', 1)[1]}, "), verbose
    # app.new is still being compared: the wait goes on.
    going = {**base, "verified": 43, "unverified": 2, "unverified_tables": ["app.new", "app.users"], **extra}
    assert not status_cmd.wait_ended(report(cfg=NOTIFIED, cache={**CACHE, "verify": going}))


def test_json_records_line_1_without_printing_it(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """G09: status --json (and --wait --json) prints no line 1, but its activity record has it, so
    dfr logs --activity lists its verdict (DEGRADED, UNAVAILABLE), not ``exit 1``; the JSON on
    stdout is the document alone, as before."""
    from dsql_fallback_replicator import activity

    look = degraded()
    monkeypatch.setattr(status_cmd, "_once", lambda *args, **kwargs: look)
    activity.reset()
    out = io.StringIO()
    code = status_cmd.run_status(CFG, SimpleNamespace(), config_label=LABEL, out=out,  # type: ignore[arg-type]
                                 as_json=True, now=lambda: NOW)
    assert code == int(StatusExitCode.DEGRADED)
    assert json.loads(out.getvalue()) == json.loads(json.dumps(to_json(look), default=str))
    line_1 = render(look).splitlines()[0]
    assert line_1.startswith("DEGRADED  ") and activity.said_text() == line_1
    activity.reset()
    code, out_text, err, _ = wait(monkeypatch, [look], timeout=10.0, as_json=True)
    assert code == int(StatusExitCode.DEGRADED) and err == ""
    assert json.loads(out_text) == json.loads(json.dumps(to_json(look), default=str))
    assert activity.said_text() == line_1
    # The target out of reach: UNAVAILABLE, the words of its screen's line 1.
    activity.reset()

    def unavailable(*args: Any, **kwargs: Any) -> Any:
        raise TargetUnavailable("the target does not answer")

    monkeypatch.setattr(status_cmd, "_once", unavailable)
    out = io.StringIO()
    code = status_cmd.run_status(CFG, SimpleNamespace(state_dir=tmp_path), config_label=LABEL,  # type: ignore[arg-type]
                                 out=out, as_json=True, now=lambda: NOW)
    assert code == int(StatusExitCode.UNAVAILABLE) and json.loads(out.getvalue())["exit_code"] == code
    said = activity.said_text() or ""
    assert said.startswith("UNAVAILABLE  ") and said == status_cmd._unavailable_said(
        TargetUnavailable("the target does not answer")).join(["UNAVAILABLE  ", ""])
    activity.reset()


def test_a_watch_ctrl_c_keeps_the_last_frame_s_verdict_as_its_outcome(monkeypatch: pytest.MonkeyPatch) -> None:
    """Walkthrough 18, G09: a watch always ends with a Ctrl-C, and dfr logs --activity lists it by
    the last frame's verdict (``status --watch  DEGRADED``), never ``stopped``; the stop line is
    said on stderr and is a note of the record."""
    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli import prompt

    look = degraded()
    monkeypatch.setattr(status_cmd, "_once", lambda *args, **kwargs: look)
    monkeypatch.setattr(prompt, "told", False)

    def ctrl_c(seconds: float) -> None:
        raise KeyboardInterrupt

    activity.reset()
    out, err = io.StringIO(), io.StringIO()
    code = status_cmd.run_status(CFG, SimpleNamespace(), config_label=LABEL, out=out,  # type: ignore[arg-type]
                                 watch=2.0, sleep=ctrl_c, err=err, now=lambda: NOW)
    assert code == int(StatusExitCode.DEGRADED)
    line_1 = out.getvalue().splitlines()[0]
    assert line_1.startswith("DEGRADED  ") and activity.said_text() == line_1
    assert "stopped (Ctrl-C)" in err.getvalue()
    assert activity.said_outcome(activity.said_text() or "") == "DEGRADED"
    activity.reset()


def test_the_live_line_says_what_it_waits_for_in_line_1_s_counts() -> None:
    """G07-status-wait-live and -verifying: what it waits for, how long it has waited, the whole
    wait's estimate while a round has one, then that a Ctrl-C is safe; shorter forms drop the hint
    first, then the estimate (conventions §5), and never cut a word."""
    from dataclasses import replace as dc_replace

    from dsql_fallback_replicator.meta.lease import LeaseState

    fresh = LeaseState("i-0abc:4123:1", "i-0abc", NOW - timedelta(seconds=20), NOW - timedelta(seconds=2), 2.0, 60,
                       100, None, None, None)
    starting = status_cmd.assemble(NOTIFIED, dc_replace(inputs(cache=None), lease=fresh), config_label=LABEL, now=NOW)
    assert status_cmd.live_forms(starting, "reading the status", 10.0, NOW)[0] == \
        "waiting for replication to start, 10s · safe to Ctrl-C"
    verifying = {**VERIFIED, **FIRST_ROUND, "tables": 7, "verified": 3, "unverified": 4}
    mid = report(cfg=NOTIFIED, cache={**CACHE, "verify": verifying})
    assert render(mid).splitlines()[0] == "DEGRADED  not ready to roll back yet: comparing tables (3 of 7 done)"
    assert status_cmd.live_forms(mid, "reading the status", 130.0, NOW) == [
        "comparing tables (3 of 7 done), 2m 10s · safe to Ctrl-C", "comparing tables (3 of 7 done), 2m 10s"]
    timed = report(cfg=NOTIFIED, cache={**CACHE, "verify": {**verifying, "round_eta_seconds": 300}})
    forms = status_cmd.live_forms(timed, "reading the status", 130.0, NOW)
    assert forms[0].startswith("comparing tables (3 of 7 done), 2m 10s of about ")
    assert forms[0].endswith(" · safe to Ctrl-C")
    assert forms[-1] == "comparing tables (3 of 7 done), 2m 10s" and all(len(form) <= 72 for form in forms)
    assert status_cmd.live_forms(None, "waiting for the target to answer", 5.0, NOW) == [
        "waiting for the target to answer, 5s · safe to Ctrl-C", "waiting for the target to answer, 5s"]


def test_a_re_check_says_why_the_count_stands_still() -> None:
    """The 2026-12-19 retest, 36 and 47: continuous verification records a difference only after a
    re-check minutes after it found it (5 minutes; once no table is left to compare the round
    waits for the last one), and the round's count stands still meanwhile. The live line says
    ``re-checking at 14:35 UTC`` in place of ``comparing tables`` (the time since the live test of
    2026-12-25), with one clock (the wait's), however many tables wait (``tables``). One word (the retest of 2026-12-23): with the count of tables that
    differ the line keeps its Ctrl-C hint, up to 999 tables and 59m 59s (``re-checking a
    difference`` lost it once a table differed)."""
    recheck = {"table": "app.inventory", "keys": 54, "recheck_at": (NOW + timedelta(seconds=178)).isoformat()}
    verifying = {**VERIFIED, **FIRST_ROUND, "tables": 7, "verified": 1, "unverified": 6, "rechecking": recheck}
    look = report(cfg=NOTIFIED, cache={**CACHE, "verify": verifying})
    assert status_cmd.live_forms(look, "reading the status", 10.0, NOW)[0] == \
        "re-checking at 14:35 UTC (1 of 7 done), 10s · safe to Ctrl-C"
    from dsql_fallback_replicator.cli.live_line import LiveLine
    from dsql_fallback_replicator.cli.output import cells

    def drawn(found: Any, second: float) -> str:
        return LiveLine(Terminal(), enabled=True, form=lambda: status_cmd.live_forms(found, "", second, NOW)).text()

    assert drawn(look, 370.0) == "  ◌ re-checking at 14:35 UTC (1 of 7 done), 6m 10s · safe to Ctrl-C"
    together = {**verifying, "rechecking": {**recheck, "tables": 6}}          # the six that differ, set aside
    assert drawn(report(cfg=NOTIFIED, cache={**CACHE, "verify": together}), 370.0) == \
        "  ◌ re-checking at 14:35 UTC (1 of 7 done), 6m 10s · safe to Ctrl-C"
    # With tables that differ and minutes gone, the count of tables that differ and the hint stay.
    differing = {**verifying, "verified": 1, "unverified": 6, "mismatching": 3,
                 "mismatching_tables": ["app.a", "app.b", "app.c"],
                 "by_state": {"verified": 1, "differs": 3, "never": 3}}
    assert drawn(report(cfg=NOTIFIED, cache={**CACHE, "verify": differing}), 1510.0) == \
        "  ◌ re-checking (4 of 7 done, 3 differ), 25m 10s · safe to Ctrl-C"
    widest = {**verifying, "tables": 999, "verified": 1, "unverified": 998, "mismatching": 997,
              "by_state": {"verified": 1, "differs": 997, "never": 1}}
    line = drawn(report(cfg=NOTIFIED, cache={**CACHE, "verify": widest}), 3599.0)
    assert line == "  ◌ re-checking (998 of 999 done, 997 differ), 59m 59s · safe to Ctrl-C" and cells(line) == 72
    # Line 1 says it in the same words (the retest of 2026-12-24).
    assert render(look).splitlines()[0] == "DEGRADED  not ready to roll back yet: re-checking at 14:35 UTC (1 of 7 done)"


def test_the_live_line_near_the_limit_keeps_one_shape_for_a_whole_minute() -> None:
    """The retest guide check of 2026-12-21: a line near 76 cells got its hint back for the one
    second at each whole minute (``6m`` is shorter than ``6m 1s``). LiveLine fits --wait's forms
    with the time at its widest in its minute: one shape a minute. A re-check with an estimate,
    ``  ◌ re-checking (2 of 7 done, 1 differs), 59s of about 50m · safe to Ctrl-C``, is 76 cells:
    the hint is kept under a minute and gone from 1m on, never back, at 6m too (75 cells with it);
    the estimate and the count stay (decision A of 2026-12-20: the hint first)."""
    from dsql_fallback_replicator.cli.live_line import SAFE, LiveLine

    from .test_live_lines import SECONDS, one_shape_a_minute

    recheck = {"table": "app.inventory", "keys": 54, "recheck_at": (NOW + timedelta(seconds=178)).isoformat()}
    # 2,800 s left in the round at NOW (the document is 12 s old): about 50m under 2 minutes, 55m at 5 and 6.
    verifying = {**VERIFIED, **FIRST_ROUND, "tables": 7, "verified": 1, "unverified": 6, "mismatching": 1,
                 "mismatching_tables": ["app.a"], "by_state": {"verified": 1, "differs": 1, "never": 5},
                 "rechecking": recheck, "round_eta_seconds": 2812}
    look = report(cfg=NOTIFIED, cache={**CACHE, "verify": verifying})

    def drawn(second: float) -> str:
        return LiveLine(Terminal(), enabled=True, form=lambda: status_cmd.live_forms(look, "", second, NOW)).text()

    found = one_shape_a_minute(drawn, SECONDS)
    words = "  ◌ re-checking (2 of 7 done, 1 differs), <time> of about "
    assert found[0] == words + "50m" + SAFE and found[1] == words + "50m", found
    assert found[5] == found[6] == words + "55m", found
    assert status_cmd.live_forms(look, "", 360.0, NOW)[1] == \
        "re-checking (2 of 7 done, 1 differs), 6m of about 55m · safe to Ctrl-C"
    assert drawn(360.0) == "  ◌ re-checking (2 of 7 done, 1 differs), 6m of about 55m"


def test_the_live_line_drops_the_hint_then_the_estimate_before_the_count_of_tables_that_differ() -> None:
    """Decision A of 2026-12-20 (final, over the retest's 16): past 76 cells ``--wait``'s live line
    drops `` · safe to Ctrl-C`` first, then `` of about <estimate>``, and only then the count of
    tables that differ; the shorter words keep the estimate and the hint again where they fit."""
    from dsql_fallback_replicator.cli.live_line import LiveLine
    from dsql_fallback_replicator.cli.output import cells

    differ = [f"app.t{i}" for i in range(23)]
    verifying = {**VERIFIED, **FIRST_ROUND, "tables": 147, "verified": 17, "unverified": 130, "mismatching": 23,
                 "mismatching_tables": differ, "by_state": {"verified": 17, "differs": 23, "never": 107},
                 "round_eta_seconds": 3140}
    look = report(cfg=NOTIFIED, cache={**CACHE, "verify": verifying})
    forms = status_cmd.live_forms(look, "", 760.0, NOW)
    assert [re.sub(r" of about \d+[hm](?: \d+[ms])?", " of about E", form) for form in forms] == [
        "comparing tables (40 of 147 done, 23 differ), 12m 40s of about E · safe to Ctrl-C",
        "comparing tables (40 of 147 done, 23 differ), 12m 40s of about E",
        "comparing tables (40 of 147 done, 23 differ), 12m 40s",
        "comparing tables (40 of 147 done), 12m 40s of about E · safe to Ctrl-C",
        "comparing tables (40 of 147 done), 12m 40s of about E",
        "comparing tables (40 of 147 done), 12m 40s"], forms
    with LiveLine(Terminal(), enabled=True, form=lambda: forms) as live:
        drawn = live.text()
    # The hint goes; the estimate and the count of tables that differ stay.
    assert re.fullmatch(r"  ◌ comparing tables \(40 of 147 done, 23 differ\), 12m 40s of about \d+h(?: \d+m)?",
                        drawn), drawn
    assert cells(drawn) <= 76


def test_the_wait_s_label_live_line_and_end_say_the_round_in_one_wording(monkeypatch: pytest.MonkeyPatch) -> None:
    """The 2026-12-19 retest, 37 and 46: the wait ends once every table is compared, a table that
    differs included, so its label says "compared", not "verified" (--verbose then counts the
    tables that match: "1 of 7 tables verified"). The live line and line 1 at the limit say the
    same words, ``comparing tables (4 of 7 done, 3 differ)``."""
    differ = ["app.a", "app.b", "app.c"]
    verifying = {**VERIFIED, **FIRST_ROUND, "tables": 7, "verified": 1, "unverified": 6, "mismatching": 3,
                 "mismatching_tables": differ, "by_state": {"verified": 1, "differs": 3, "never": 3}}
    look = report(cfg=NOTIFIED, cache={**CACHE, "verify": verifying})
    live = status_cmd.live_forms(look, "reading the status", 30.0, NOW)[0]
    assert live == "comparing tables (4 of 7 done, 3 differ), 30s · safe to Ctrl-C"
    code, out, err, _ = wait(monkeypatch, [look], timeout=30.0)
    assert code == int(StatusExitCode.DEGRADED) and err == "" and out.splitlines() == [
        "DEGRADED  comparing tables (4 of 7 done, 3 differ)",
        "",
        "next: [host] wait again until every table is compared:",
        "    dfr status --wait"]
    assert live.startswith(out.splitlines()[0].split("  ", 1)[1])
    assert "1 of 7 tables verified" in " ".join(render(look, verbose=True).split())
    assert "verified" not in status_cmd.WAIT_LABEL and status_cmd.WAIT_LABEL.endswith("compared")
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_a_wait_of_a_minute_or_more_ends_line_1_with_its_total(monkeypatch: pytest.MonkeyPatch) -> None:
    """The retest of 2026-12-23: a wait that ended on its own after a minute or more says how long
    it took at line 1's end, as other commands do (conventions §1, ``output.total``), where line 1
    still fits 76 cells with it. The never-wrote line takes dfr verify's own shorter words for it;
    any other line keeps its words and goes without the total. At the limit, under a minute, and
    for --json, line 1 is as before."""
    from .test_status import _first_init, _never_wrote_cache

    comparing = report(cfg=NOTIFIED, cache={**CACHE, "verify": {**VERIFIED, **FIRST_ROUND}})
    never_wrote = _first_init(_never_wrote_cache(verified=2, unverified=5), NOW - timedelta(hours=1))
    old = _never_wrote_cache(verified=2, unverified=5)
    del old["verify"]["mismatching_unwritten"]
    stopped = report(sentinel=True, alive=False, holds=3, cfg=NOTIFIED)
    for end, first in [
            (ready(), "READY  replication is current; every table matches DSQL (1m 10s)"),
            (never_wrote, "DEGRADED  5 tables differ, only in rows replication never wrote (1m 10s)"),
            (_first_init(old, NOW - timedelta(hours=1)), "DEGRADED  5 of 7 tables differ from DSQL (1m 10s)"),
            # 77 cells with the total: the words stay, the total goes.
            (stopped, "BROKEN  replication is not running: it stopped after repeated errors")]:
        code, out, err, ticks = wait(monkeypatch, [comparing] * 7 + [end])
        assert sum(ticks.slept) == 70.0 and code == end.exit_code and err == "", out
        assert out.splitlines()[0] == first and out.splitlines()[1:] == render(end).splitlines()[1:], out
        assert rendered_problems(out, strict_width=True) == [], out
    # Under a minute: as status says it.
    code, out, _, _ = wait(monkeypatch, [comparing] * 5 + [never_wrote])
    assert out == render(never_wrote) + "\n"
    assert out.splitlines()[0] == "DEGRADED  5 tables differ from DSQL, only in rows replication never wrote"
    # At the limit the total would only repeat --timeout: none.
    code, out, _, _ = wait(monkeypatch, [comparing], timeout=90.0)
    assert out.splitlines()[0] == "DEGRADED  not ready to roll back yet: comparing tables (40 of 45 done)", out
    code, out, _, _ = wait(monkeypatch, [comparing] * 7 + [ready()], as_json=True)
    assert json.loads(out) == json.loads(json.dumps(to_json(ready()), default=str))
