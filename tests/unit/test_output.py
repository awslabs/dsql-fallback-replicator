# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import io
from datetime import datetime, timedelta, timezone
from typing import Optional

import pytest

from dsql_fallback_replicator.cli.output import (
    Check,
    Checklist,
    color_enabled,
    format_duration,
    format_error,
    format_timestamp,
    paint,
)
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode, StatusExitCode


# The copy markers around a block of 2 or more command lines (R-A of the 2026-12-08 output batch),
# written out here: ASCII dashes to column 76 exactly.
def _copy(lines: int, *, at: int = 2) -> str:
    head = f"{' ' * at}-- copy from here: {lines} lines "
    return head + "-" * (76 - len(head))


def _to(*, at: int = 2) -> str:
    head = f"{' ' * at}-- to here "
    return head + "-" * (76 - len(head))


class Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


@pytest.mark.parametrize(
    ("seconds", "text"),
    [(0, "0s"), (0.4, "0s"), (45, "45s"), (252, "4m 12s"), (3600, "1h"), (266_400, "3d 2h"), (-5, "5s")],
)
def test_format_duration(seconds: float, text: str) -> None:
    assert format_duration(seconds) == text


def test_format_timestamp_shows_utc_and_relative_time() -> None:
    now = datetime(2026, 11, 1, 14, 36, 19, tzinfo=timezone.utc)
    moment = datetime(2026, 11, 1, 23, 32, 7, tzinfo=timezone(timedelta(hours=9)))
    assert format_timestamp(moment, now=now) == "2026-11-01 14:32:07 UTC (4m 12s ago)"
    assert format_timestamp(now + timedelta(seconds=5), now=now).endswith("(in 5s)")


def test_format_timestamp_rejects_naive_datetime() -> None:
    with pytest.raises(ValueError):
        format_timestamp(datetime(2026, 11, 1))


def test_color_only_on_a_terminal_without_opt_out() -> None:
    assert color_enabled(Tty(), environ={}) is True
    assert color_enabled(io.StringIO(), environ={}) is False
    assert color_enabled(Tty(), no_color=True, environ={}) is False
    assert color_enabled(Tty(), environ={"NO_COLOR": "1"}) is False


def test_paint() -> None:
    assert paint("READY", "green", enabled=False) == "READY"
    assert paint("READY", "green", enabled=True) == "\x1b[32mREADY\x1b[0m"


def test_error_has_what_and_next_and_its_why_in_the_full_rendering() -> None:
    """The 2026-12-18 skeleton: line 1, one blank line, next: at column 0; the why is the full
    rendering's (--verbose, and the record main keeps)."""
    err = ReplicatorError("lease is held by another instance", why="owner i-0abc\nsince 14:00", action="Stop it first.")
    assert format_error(err) == (
        "error: lease is held by another instance\n"
        "\n"                            # one blank line before next: (R-D)
        "next: Stop it first."
    )
    assert format_error(err, verbose=True) == (
        "error: lease is held by another instance\n"
        "  why: owner i-0abc\n"
        "       since 14:00\n"
        "\n"
        "next: Stop it first."
    )


def test_checklist_prints_an_action_once_under_the_checks_it_belongs_to() -> None:
    checks = Checklist()
    checks.add("fail", "orphans", "a.fk1: 2 orphan row(s)", "verify --tables a")
    checks.add("warn", "orphans", "a.fk2: 1 orphan row(s) DSQL has too")
    checks.add("fail", "orphans", "a.fk3: 3 orphan row(s)", "verify --tables a")
    checks.add("warn", "holds", "2 appeared after the check", "Review them.")
    checks.add("warn", "dead letters", "1 appeared after the check\nbefore the freeze", "Review them.")
    checks.add("fail", "lag", "run is not running", "Start run.")
    checks.add("fail", "orphans", "b.fk1: 1 orphan row(s)", "verify --tables a")
    assert checks.render() == "\n".join([
        "  ✗ orphans       a.fk1: 2 orphan row(s)",
        "  ✗ orphans       a.fk3: 3 orphan row(s)",          # one check, one action: listed together
        "                  → verify --tables a",
        "  ! orphans       a.fk2: 1 orphan row(s) DSQL has too",
        "  ! holds         2 appeared after the check",
        "  ! dead letters  1 appeared after the check",
        "                  before the freeze",
        "                  → Review them.",                   # one action for consecutive checks
        "  ✗ lag           run is not running",
        "                  → Start run.",
        "  ✗ orphans       b.fk1: 1 orphan row(s)",          # another check later on keeps its own
        "                  → verify --tables a",
    ])
    # The order of the checks themselves (the JSON report, the blockers) does not change.
    assert [c.detail[:5] for c in checks.failures] == ["a.fk1", "a.fk3", "run i", "b.fk1"]


def test_exit_codes_match_the_operator_contract() -> None:
    assert [int(c) for c in (ExitCode.OK, ExitCode.RUNTIME_ERROR, ExitCode.CONFIG_ERROR, ExitCode.SENTINEL, ExitCode.FROZEN)] == [0, 1, 2, 3, 4]
    assert [int(c) for c in StatusExitCode] == [0, 1, 2, 3, 4]
    assert StatusExitCode.FROZEN == ExitCode.FROZEN


# --------------------------------------------------------------------------- commands under items and errors (D1)

def test_an_item_with_commands_prints_each_on_a_line_of_its_own() -> None:
    from dsql_fallback_replicator.runnable import dfr, fetch_command

    checks = Checklist()
    checks.add("fail", "lag", "run is not running", "start it", commands=[dfr("run", "--reset-crash-limit"),
                                                                         dfr("start")], code="process_down")
    checks.add("warn", "clone", "made elsewhere", "get the clone's script", commands=[fetch_command("clone")])
    checks.add("info", "computed", "app.c.full_name: computed on the target", verbose=True)
    checks.add("warn", "holds", "2 held", "Review them.")
    assert checks.items[0].code == "process_down" and checks.items[0].commands[1].text == "dfr start"
    # The crash limit's reset asks, so it is the last line of its block; dfr start is the next
    # step's, under then: with its tag and what it does (output.steps, step_note).
    assert checks.render() == "\n".join([
        "  ✗ lag       run is not running",
        "              → start it:",
        "    dfr run --reset-crash-limit",
        "              then: [host] start replication:",
        "    dfr start",
        "  ! clone     made elsewhere",
        "              → [admin shell] get the clone's script:",
        "    cd ~/dfr-setup && ./dfr-fetch clone",
        "  · computed  app.c.full_name: computed on the target",
        "  ! holds     2 held",
        "              → Review them.",
    ])
    assert "computed" not in checks.render(verbose=False)
    assert "→ [host] start it:" in checks.render(here="admin shell")
    assert "→ get the clone's script:" in checks.render(here="admin shell")
    assert "→ [host] start it:" in checks.render(here=None) and "→ [admin shell] get" in checks.render(here=None)


def test_items_with_one_remedy_print_it_once_with_its_commands() -> None:
    from dsql_fallback_replicator.runnable import dfr

    checks = Checklist()
    for table in ("a", "b"):
        checks.add("fail", "orphans", f"{table}.fk: 1 orphan row", "verify them", commands=[dfr("verify")])
    checks.add("fail", "orphans", "c.fk: 1 orphan row", "verify them", commands=[dfr("status")])
    assert checks.render().splitlines() == [
        "  ✗ orphans  a.fk: 1 orphan row", "  ✗ orphans  b.fk: 1 orphan row", "             → verify them:",
        "    dfr verify", "  ✗ orphans  c.fk: 1 orphan row", "             → verify them:", "    dfr status"]


def test_an_error_item_keeps_its_commands_and_kind_masked() -> None:
    from dsql_fallback_replicator.errors import TargetUnavailable
    from dsql_fallback_replicator.runnable import Command, dfr

    checks = Checklist()
    checks.add_error("target", TargetUnavailable("cannot connect", why="password=hunter2 refused",
                                                 action="run it again", commands=(dfr("status"),)))
    checks.add_error("dsql", ReplicatorError("x", commands=(Command("dfr shell dsql -c 'password=hunter2'"),)),
                     code="dsql")
    first, second = checks.items
    assert (first.state, first.kind, first.code, first.commands) == ("fail", "unavailable", None, (dfr("status"),))
    assert "hunter2" not in first.detail and "hunter2" not in second.commands[0].text
    assert (second.kind, second.code) == ("runtime", "dsql")


def test_an_error_prints_its_commands_under_next_and_the_other_machines_under_then() -> None:
    from dsql_fallback_replicator.runnable import dfr, fetch_command, run_command

    err = ReplicatorError("the clone has no security group of its own", why="its groups are the original's",
                          action="make one in the admin shell, then check again",
                          commands=(fetch_command("clone"), run_command("clone", env=["SG=<security-group-id>"]),
                                    dfr("init")))
    # The default screen: one next: (the first step), always tagged (conventions §3).
    assert format_error(err) == "\n".join([
        "error: the clone has no security group of its own",
        "",
        "next: [admin shell] make one in the admin shell, then check again:",
        _copy(2),
        "    cd ~/dfr-setup && ./dfr-fetch clone",
        '    cd ~/dfr-setup && SG="<security-group-id>" ./dfr-run clone',
        _to(),
    ])
    # The full rendering: the why, and the host's step under then: with its tag.
    assert format_error(err, verbose=True) == "\n".join([
        "error: the clone has no security group of its own",
        "  why: its groups are the original's",
        "",
        "next: [admin shell] make one in the admin shell, then check again:",
        _copy(2),
        "    cd ~/dfr-setup && ./dfr-fetch clone",
        '    cd ~/dfr-setup && SG="<security-group-id>" ./dfr-run clone',
        _to(),
        "then: [host] check and prepare the target:",
        "    dfr init",
    ])
    one = ReplicatorError("the target is out of reach", action="run it again in a minute", commands=(dfr("status"),))
    # One command: no markers; the tag whatever ``here`` is.
    assert format_error(one) == "error: the target is out of reach\n\nnext: [host] run it again in a minute:\n    dfr status"
    assert format_error(one, here=None).splitlines()[2] == "next: [host] run it again in a minute:"
    bare = ReplicatorError("did not parse", commands=(dfr("status"),))
    assert format_error(bare) == "error: did not parse\n\nnext: [host]:\n    dfr status"
    # Without commands, as before.
    assert format_error(ReplicatorError("x", action="Stop it first.")) == "error: x\n\nnext: Stop it first."


def test_a_step_on_the_host_after_one_in_the_admin_shell_stays_after_it() -> None:
    from dsql_fallback_replicator.runnable import dfr, fetch_command

    err = ReplicatorError("x", action="check, get the script, then check again",
                          commands=(dfr("status"), fetch_command("clone"), dfr("init")))
    assert format_error(err).splitlines()[1:] == [
        "", "next: [host] check, get the script, then check again:", "    dfr status"]
    assert format_error(err, verbose=True).splitlines()[1:] == [
        "", "next: [host] check, get the script, then check again:", "    dfr status",
        "then: [admin shell]:", "    cd ~/dfr-setup && ./dfr-fetch clone",
        "then: [host] check and prepare the target:", "    dfr init"]


def test_an_item_built_with_a_list_of_commands_renders() -> None:
    from dsql_fallback_replicator.runnable import dfr

    checks = Checklist([Check("warn", "x", "a", "fix it", [dfr("status")]),  # type: ignore[arg-type]
                        Check("warn", "x", "b", "fix it", [dfr("status")])])  # type: ignore[arg-type]
    assert checks.items[0].commands == (dfr("status"),) and hash(checks.items[0])
    assert checks.render().splitlines() == ["  ! x  a", "  ! x  b", "       → fix it:", "    dfr status"]


def test_an_alternative_remedy_is_a_block_of_its_own() -> None:
    """S13 (the 2026-12-07 output review): "or leave it out on purpose" with its own commands,
    after the first remedy, where one note pointed into one list ("the first two; the last one")."""
    from dsql_fallback_replicator.runnable import dfr

    item = Check("fail", "app.t", "no key", "fix the table, then refresh", (dfr("admin", "mapping", "refresh"),),
                 alternatives=[("or leave it out on purpose", [dfr("status")])])  # type: ignore[list-item]
    assert hash(item) and item.alternatives == (("or leave it out on purpose", (dfr("status"),)),)
    assert Checklist([item]).render().splitlines() == [
        "  ✗ app.t  no key", "           → fix the table, then refresh:", "    dfr admin mapping refresh",
        "           → or leave it out on purpose:", "    dfr status"]


def test_a_refusal_says_its_fix_is_confirmed_as_a_preview_does() -> None:
    """S4: the fix of a command typed with its flag carries the flag (Command.confirmed); the
    screen says so as the non-terminal preview's next: does, so that the D108 check of a rendered
    screen knows it, and the person knows the line does not ask."""
    from dataclasses import replace

    from dsql_fallback_replicator.runnable import dfr, fetch_command

    from .runnable_checks import rendered_problems

    # A --yes command: rollback --apply alone asks in a terminal (rank 9 of the 2026-12-09 CLI
    # benchmark), so it is no longer the example of a confirmed one.
    fix = replace(dfr("admin", "state", "unfreeze", "--yes", "--reason", "<why you unfreeze>"), confirmed=True)
    err = ReplicatorError("admin state unfreeze --yes needs --reason", action="Say why, for the record.",
                          commands=(fix,))
    assert format_error(err).splitlines()[1:] == [
        "", "next: [host] Say why, for the record, confirmed:",
        '    dfr admin state unfreeze --yes --reason "<why you unfreeze>"']
    assert rendered_problems(format_error(err), tolerate=()) == []
    # Without the mark the same screen fails the check: the mark is what it reads.
    unmarked = ReplicatorError(err.what, action=err.action, commands=(replace(fix, confirmed=False),))
    assert rendered_problems(format_error(unmarked), tolerate=()) != []
    # No note: the word alone; a note that says it already (a preview's) is not said twice.
    assert format_error(ReplicatorError("x", commands=(fix,))).splitlines()[1:3] == ["", "next: [host] confirmed:"]
    assert rendered_problems(format_error(ReplicatorError("x", commands=(fix,))), tolerate=()) == []
    preview = format_error(ReplicatorError("x", action="roll back, confirmed", commands=(fix,)))
    assert preview.splitlines()[2] == "next: [host] roll back, confirmed:"
    # Only a block whose commands are all confirmed: a person's next to it keeps its note as it is.
    mixed = ReplicatorError("x", action="check, then roll back", commands=(dfr("status"), fix))
    assert format_error(mixed).splitlines()[2] == "next: [host] check, then roll back:"
    # A later block (the other machine's) without a note: the word after its tag.
    script = replace(fetch_command("clone"), confirmed=True)
    split = ReplicatorError("x", action="check", commands=(dfr("status"), script))
    assert format_error(split, verbose=True).splitlines()[1:] == [
        "", "next: [host] check:", "    dfr status",
        "then: [admin shell] confirmed:", "    cd ~/dfr-setup && ./dfr-fetch clone"]
    assert rendered_problems(format_error(split, verbose=True), tolerate=()) == []
    # A checklist's remedy too.
    checks = Checklist([Check("fail", "x", "a", "accept them on purpose", (fix,))])
    assert checks.render().splitlines()[1] == "       → accept them on purpose, confirmed:"


# --------------------------------------------------------------------------- the shared helpers (2026-12-07 review)


@pytest.mark.parametrize(("n", "noun", "plural", "text"), [
    (0, "table", None, "0 tables"), (1, "table", None, "1 table"), (2, "table", None, "2 tables"),
    (1204, "record", None, "1,204 records"), (1, "entry", "entries", "1 entry"), (3, "entry", "entries", "3 entries"),
    (1, "dead-letter record", None, "1 dead-letter record"),
])
def test_count_says_the_noun_as_the_number_needs(n: int, noun: str, plural: Optional[str], text: str) -> None:
    """X15 (the 2026-12-07 output review): no ``(s)`` on a screen."""
    from dsql_fallback_replicator.cli.output import count

    assert count(n, noun, plural) == text


def test_when_is_the_time_today_and_the_date_another_day() -> None:
    """X10, X11, S16 (the 2026-12-07 output review): one form of a moment a person reads."""
    from dsql_fallback_replicator.cli.output import when

    now = datetime(2026, 12, 7, 14, 37, tzinfo=timezone.utc)
    assert when(now - timedelta(minutes=5), now) == "14:32 UTC (5m ago)"
    assert when(now - timedelta(minutes=5), now, ago=False) == "14:32 UTC"
    assert when(datetime(2026, 12, 5, 8, 0, tzinfo=timezone.utc), now) == "2026-12-05 08:00 UTC (2d 6h ago)"
    assert when(now + timedelta(days=6, hours=23), now) == "2026-12-14 13:37 UTC (in 6d 23h)"
    assert when(now, now) == "14:37 UTC (0s ago)"
    # Another timezone is said in UTC, and the day is UTC's.
    seoul = timezone(timedelta(hours=9))
    assert when(datetime(2026, 12, 7, 23, 0, tzinfo=seoul), now, ago=False) == "14:00 UTC"
    assert when(datetime(2026, 12, 7, 8, 0, tzinfo=seoul), now, ago=False) == "2026-12-06 23:00 UTC"
    with pytest.raises(ValueError):
        when(datetime(2026, 12, 7, 14, 0), now)


def test_a_wrap_never_parts_a_date_from_its_time_nor_cuts_a_citation() -> None:
    """F16, NEXT-3 (the 2026-12-07 output review): what ``glued`` keeps together."""
    from dsql_fallback_replicator.cli.output import GLUE, command_lines, glued, prose_lines, unglued
    from dsql_fallback_replicator.runnable import dfr

    for text in ("2026-12-05 08:00 UTC", "2026-12-05 08:00:12", "08:00:12 UTC", "(3d 2h ago)", "(in 6d 23h)",
                 "(5m ago)", "(getting started, Create the clone)", "(runbook, Returning to DSQL after a rollback)"):
        assert glued(text) == text.replace(" ", GLUE) and unglued(glued(text)) == text
    assert glued("a b (see the runbook)") == "a b (see the runbook)"
    lines = prose_lines("the replication state of this target was dropped at 2026-12-05 08:00 UTC (jdoe)",
                        indent=0, hang=0, width=70)
    assert lines == ["the replication state of this target was dropped at", "2026-12-05 08:00 UTC (jdoe)"]
    # A next: note keeps hang 0 (S10); its citation goes to the next line whole.
    assert command_lines("rebuild the target from DSQL, in this order (runbook, Returning to DSQL after a "
                         "rollback)", (dfr("init"),), here="host", label="next:", label_indent=0) == [
        "next: [host] rebuild the target from DSQL, in this order",
        "(runbook, Returning to DSQL after a rollback):", "    dfr init"]
    # A citation longer than the line stands alone, longer (one word, as an ARN does).
    long = prose_lines("see (runbook, " + "word " * 20 + "end)", indent=0, hang=0, width=40)
    assert long[0] == "see" and long[1].startswith("(runbook, word word") and GLUE not in "".join(long)


def test_unwrapped_lines_carry_no_glue() -> None:
    """Width None (an SNS notice, the journal) is the text as it is: the GLUE that holds a next:
    label's inner colons, a date with its time and a citation together never reaches a line."""
    from dsql_fallback_replicator.cli.output import GLUE, command_lines, next_lines, prose_lines
    from dsql_fallback_replicator.runnable import Command, dfr

    note = "reason: the target differs: since 2026-12-05 08:00 UTC (runbook, Returning to DSQL after a rollback)"
    commands = (dfr("init"), dfr("start"), Command("SELECT 1;", "admin shell"))
    for label, indent in (("next:", 0), ("next:", 2), ("→", 4)):
        for given in (commands, ()):
            lines = command_lines(note, given, here="host", label=label, label_indent=indent, width=None,
                                  then_label="then:", markers=False)
            assert lines and not [line for line in lines if GLUE in line], lines
    assert command_lines(note, commands, here="host", label="next:", label_indent=0, width=None,
                         markers=False)[0] == f"next: [host] {note}:"
    assert not [line for line in next_lines(note, (), block=("cd ~/dfr-setup",), width=None) if GLUE in line]
    assert prose_lines(f"a{GLUE}b", indent=2, hang=2, width=None) == ["  a b"]


def test_the_journal_form_of_an_error_is_its_full_rendering() -> None:
    """format_error(screen=False), what run's errors put in the journal (foundation §6): the why,
    AWS's answer, every step and the other way, as --verbose prints them, with no blank line, no
    copy marker and no details: line; the screen without --verbose keeps line 1 and one next:."""
    from dsql_fallback_replicator.runnable import Command, dfr

    err = ReplicatorError("the stream is gone", why="✗ the stream dfr-cdc is deleted\nKinesis said so at 08:00",
                          detail="ResourceNotFoundException: Stream dfr-cdc not found",
                          action="make it again", commands=(Command("./dfr-run stream", "admin shell"), dfr("start")),
                          alternative_note="or take the fallback down", alternative=(dfr("teardown"),))
    journal = format_error(err, screen=False)
    assert journal == format_error(err, screen=False, verbose=True)
    assert journal.splitlines() == [
        "error: the stream is gone", "  ✗ the stream dfr-cdc is deleted", "  why: Kinesis said so at 08:00",
        "  detail: ResourceNotFoundException: Stream dfr-cdc not found",
        "next: [admin shell] make it again:", "    ./dfr-run stream", "then: [host] start replication:",
        "    dfr start", "next: [host] or take the fallback down:", "    dfr teardown"], journal
    shown = format_error(err)
    assert "why:" not in shown and "detail:" not in shown and "dfr teardown" not in shown and "dfr start" not in shown


def test_next_lines_prints_a_block_or_the_commands_then_the_then_step() -> None:
    """The ``next:`` of ``dfr`` alone, for the "not yet" screens (NS1)."""
    from dsql_fallback_replicator.cli.output import next_lines
    from dsql_fallback_replicator.runnable import dfr, fetch_command

    assert next_lines("create the AWS resources (getting started, Create the AWS resources)", (),
                      block=("mkdir -p ~/dfr-setup", "I=i-0abc R=us-east-1")) == [
        "next: [admin shell] create the AWS resources",
        "(getting started, Create the AWS resources):",
        _copy(2), "    mkdir -p ~/dfr-setup", "    I=i-0abc R=us-east-1", _to()]
    assert next_lines("start it", (dfr("start"),)) == ["next: [host] start it:", "    dfr start"]
    # A host's block (the taken-down host's move-away block) says so.
    assert next_lines("move its files away", (), block=("sudo mkdir x",), block_where="host")[0] == \
        "next: [host] move its files away:"
    then = next_lines("update the tools", (), block=("curl x",), then_note="create the AWS resources",
                      then=(fetch_command("prepare"),))
    assert then[-2:] == ["then: [admin shell] create the AWS resources:", "    cd ~/dfr-setup && ./dfr-fetch prepare"]


# --------------------------------------------------------------------------- the skeleton (2026-12-18)


def test_line_1_s_leads_are_a_closed_list_painted_by_role() -> None:
    from dsql_fallback_replicator.cli.output import LEAD_ROLES, LEADS, lead, lead_role, state_line

    assert LEADS == ("not yet", "waiting", "running", "done", "differs", "nothing to do", "refused", "cancelled",
                     "stopped", "cannot tell", "dry run", "error")
    assert set(LEAD_ROLES) == set(LEADS)
    assert lead_role("done") == "ok" and lead_role("stopped at the clone") == "fail"
    assert lead_role("stopped (Ctrl-C) at the clone") == "planned" and lead_role("cancelled (Ctrl-C)") == "planned"
    with pytest.raises(ValueError):
        lead_role("taken down")
    assert state_line("done", "clone dfr-handson-fallback is ready", took=601) == \
        "done: clone dfr-handson-fallback is ready (10m 1s)"
    assert state_line("done", "installed 0.1.0", took=59) == "done: installed 0.1.0"          # under a minute
    assert state_line("stopped (Ctrl-C) at the conversion check") == "stopped (Ctrl-C) at the conversion check"
    # Never wrapped: the first form of the reason that fits 76 cells.
    long = "x" * 80
    assert state_line("refused", [long, "the short form"]) == "refused: the short form"
    painted = {
        "done: x": "\x1b[32mdone:\x1b[0m x", "not yet: x": "\x1b[1mnot yet:\x1b[0m x",
        "waiting: x": "\x1b[1mwaiting:\x1b[0m x", "running: x": "\x1b[1mrunning:\x1b[0m x",
        "nothing to do: x": "\x1b[1mnothing to do:\x1b[0m x", "cancelled: x": "\x1b[1mcancelled:\x1b[0m x",
        "dry run: x": "\x1b[1mdry run:\x1b[0m x", "refused: x": "\x1b[1;31mrefused:\x1b[0m x",
        "differs: x": "\x1b[1;31mdiffers:\x1b[0m x",
        "cannot tell: x": "\x1b[1;31mcannot tell:\x1b[0m x", "error: x": "\x1b[1;31merror:\x1b[0m x",
        "stopped at the clone: x": "\x1b[1;31mstopped at the clone:\x1b[0m x",
        "stopped (Ctrl-C) at the clone": "\x1b[1mstopped (Ctrl-C) at the clone\x1b[0m",
        "stopped (Ctrl-C): replication goes on": "\x1b[1mstopped (Ctrl-C):\x1b[0m replication goes on",
        "cancelled (Ctrl-C): nothing changed": "\x1b[1mcancelled (Ctrl-C):\x1b[0m nothing changed",
    }
    for line, colored in painted.items():
        assert lead(line, color=True, phrases=False) == colored, line
    assert state_line("done", "x", color=True) == "\x1b[32mdone:\x1b[0m x"


def test_status_s_line_1_keeps_its_word_and_two_spaces() -> None:
    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli.output import status_line

    assert status_line("READY", "replication is current; verifying tables (1 of 7 done)") == \
        "READY  replication is current; verifying tables (1 of 7 done)"
    assert activity.said_text() == "READY  replication is current; verifying tables (1 of 7 done)"
    assert status_line("READY", "x", role="ok", color=True, record=False) == "\x1b[32mREADY\x1b[0m  x"
    activity.reset()


def test_rows_align_their_labels_and_a_long_word_stands_alone() -> None:
    from dsql_fallback_replicator.cli.output import blocker_row, labelled_rows, left_rows, look_row, stop_rows

    assert blocker_row("3 tables are not verified yet") == "  ✗ 3 tables are not verified yet"
    assert look_row("before it takes the load, set backup retention") == \
        "  ! before it takes the load, set backup retention"
    assert stop_rows("7 of 9 deleted; AWS goes on deleting the clone", "parameter group dfr-a1b2c3d4") == [
        "  done   7 of 9 deleted; AWS goes on deleting the clone", "  to do  parameter group dfr-a1b2c3d4"]
    assert left_rows(["final snapshot dfr-final-1 (billed)"]) == ["  left  final snapshot dfr-final-1 (billed)"]
    endpoint = "dfr-handson-fallback.cluster-example0hash.ap-northeast-2.rds.amazonaws.com"
    assert labelled_rows([("target", endpoint)]) == ["  target", f"          {endpoint}"]     # the one-word line
    wrapped = labelled_rows([("to do", "the clone, its instance and the host's configuration " * 2)])
    assert len(wrapped) == 2 and wrapped[1].startswith(" " * 9) and all(len(line) <= 76 for line in wrapped)
    # A first word too long for the label's line stands alone under it too, the rest after it.
    assert labelled_rows([("target", f"{endpoint} (writer)")]) == [
        "  target", f"          {endpoint}", "          (writer)"]


def test_a_row_too_long_goes_on_at_indent_4() -> None:
    """The walkthrough's rollback dry run: a ✗ row longer than 76 cells goes on under its text,
    never past 76 (the same as a Check's short row)."""
    from dsql_fallback_replicator.cli.output import blocker_row, cells, look_row

    row = blocker_row("5 tables differ from DSQL, only in rows replication never wrote: "
                      "ecommerce.inventory, ecommerce.order_items, ecommerce.orders and 2 more")
    assert row.splitlines() == ["  ✗ 5 tables differ from DSQL, only in rows replication never wrote:",
                                "    ecommerce.inventory, ecommerce.order_items, ecommerce.orders and 2 more"]
    assert all(cells(line) <= 76 for line in look_row("x " * 60).splitlines())
    painted = blocker_row("a " * 40, color=True).splitlines()
    assert painted[0].startswith("  \x1b[") and "\x1b[" not in painted[1]      # only the mark is painted


def test_a_preview_names_its_target_once_and_its_rows_by_kind() -> None:
    from dsql_fallback_replicator.cli.output import preview_header, preview_lines, preview_rows

    header = preview_header("create", region="ap-northeast-2", account="111122223333", note="billed from now on")
    assert header == "would create in ap-northeast-2, account 111122223333 (billed from now on):"
    assert preview_header("take the fallback down", note="cannot be undone") == \
        "would take the fallback down (cannot be undone):"
    assert preview_header("finish the teardown started 03:22 UTC (6 of 7 done)") == \
        "would finish the teardown started 03:22 UTC (6 of 7 done):"
    assert preview_header("delete", note="one way", color=True) == "\x1b[1mwould delete\x1b[0m (one way):"
    rows = preview_rows([("Kinesis stream", "dfr-handson-cdc"), ("CDC role", "dfr-dsql-cdc-a1b2c3d4"),
                         ("parameter group", "dfr-a1b2c3d4 (if needed)")], stays="the original cluster")
    assert rows == ["  Kinesis stream   dfr-handson-cdc", "  CDC role         dfr-dsql-cdc-a1b2c3d4",
                    "  parameter group  dfr-a1b2c3d4 (if needed)", "  stays            the original cluster"]
    assert preview_lines(header, rows[:1], looks=["the application must have stopped writing"]) == [
        header, rows[0], "", "  ! the application must have stopped writing"]


def test_the_one_next_has_its_tag_one_line_and_copy_markers_for_two() -> None:
    from dsql_fallback_replicator.cli.output import next_block
    from dsql_fallback_replicator.runnable import Command, dfr, run_command

    assert next_block("wait until every table is verified:", dfr("status", "--wait")) == [
        "next: [host] wait until every table is verified:", "    dfr status --wait"]
    assert next_block("delete the AWS resources", run_command("teardown")) == [
        "next: [admin shell] delete the AWS resources:", "    cd ~/dfr-setup && ./dfr-run teardown"]
    block = ["E=/etc/dsql-fallback-replicator", "sudo mkdir \"$E/x\"", "dfr configure"]
    shown = next_block("for a new fallback, move its files away and configure again", block=block)
    assert shown == ["next: [host] for a new fallback, move its files away and configure again:", _copy(3),
                     *(f"    {line}" for line in block), _to()]
    assert next_block("x", block=block, where="admin shell")[0] == "next: [admin shell] x:"
    assert next_block("once it is ready, point the application at this writer endpoint", value="db.example") == [
        "next: once it is ready, point the application at this writer endpoint:", "    db.example"]
    long = Command("dfr verify --tables ecommerce.orders,ecommerce.product_media --tables ecommerce.products,"
                   "ecommerce.users")
    wrapped = next_block("compare the 4 tables left", long)
    assert wrapped[1] == _copy(2) and wrapped[-1] == _to() and all(len(line) <= 76 for line in wrapped)


def test_a_label_too_long_wraps_and_never_ends_a_line_at_an_inner_colon() -> None:
    """One line by rule; a longer one wraps at column 0 within 76, and only its last colon ends a
    line (a line ending in one reads as the label's end: runnable_checks)."""
    from dsql_fallback_replicator.cli.output import command_lines, next_block
    from dsql_fallback_replicator.runnable import dfr
    from tests.unit.runnable_checks import rendered_problems

    label = ("DFR_TEST_RUN_PASSWORD does not hold the password of dfr_run: put the right one in "
             "/etc/dsql-fallback-replicator/env and run it again")
    for lines in (next_block(label, dfr("config", "set-password", "DFR_TEST_RUN_PASSWORD")),
                  command_lines(label, (dfr("config", "set-password", "DFR_TEST_RUN_PASSWORD"),), here="host",
                                label="next:", label_indent=0)):
        assert lines[0].startswith("next: [host] ") and lines[-1] == "    dfr config set-password DFR_TEST_RUN_PASSWORD"
        assert all(len(line) <= 76 for line in lines)
        assert [line for line in lines[:-2] if line.endswith(":")] == [], lines
        assert rendered_problems("error: x\n\n" + "\n".join(lines)) == []


def test_the_skeleton_puts_one_blank_line_between_its_parts() -> None:
    from dsql_fallback_replicator.cli.output import details_line, log_pointer, next_block, skeleton, stop_rows
    from dsql_fallback_replicator.runnable import run_command

    screen = skeleton("stopped at the clone: this shell's AWS credentials expired",
                      stop_rows("7 of 9 deleted; AWS goes on deleting the clone", "parameter group dfr-a1b2c3d4"),
                      next_block("renew this shell's AWS credentials, then run it again", run_command("teardown")),
                      ["", details_line("~/dfr-setup/teardown.log")])
    assert screen.splitlines() == [
        "stopped at the clone: this shell's AWS credentials expired",
        "  done   7 of 9 deleted; AWS goes on deleting the clone",
        "  to do  parameter group dfr-a1b2c3d4", "",
        "next: [admin shell] renew this shell's AWS credentials, then run it again:",
        "    cd ~/dfr-setup && ./dfr-run teardown", "",
        "details: ~/dfr-setup/teardown.log"]
    assert details_line("x", color=True) == "\x1b[2mdetails: x\x1b[0m"
    assert log_pointer() == "dfr logs --activity -n 1 --output"
    assert skeleton("done: x") == "done: x"


def test_the_cancel_and_ctrl_c_phrases() -> None:
    from dsql_fallback_replicator.cli.output import (CANCELLED_CTRL_C, NO_TERMINAL, READ_STOPPED, REPLICATION_GOES_ON,
                                                     RUN_AGAIN, after_ctrl_c, cancelled_line)

    assert cancelled_line("an empty line", "teardown") == "cancelled: nothing changed (got an empty line, not teardown)"
    assert cancelled_line('"y"', "yes") == 'cancelled: nothing changed (got "y", not yes)'
    from dsql_fallback_replicator import activity

    # The record never holds the typed text (prompt.Answer.got_logged's rule).
    assert activity.said_text() == "cancelled: nothing changed (got another answer, not yes)"
    activity.reset()
    assert (CANCELLED_CTRL_C, REPLICATION_GOES_ON, READ_STOPPED, RUN_AGAIN, NO_TERMINAL) == (
        "cancelled (Ctrl-C): nothing changed", "stopped (Ctrl-C): replication goes on",
        "stopped (Ctrl-C): nothing changed", "to go ahead after all, run it again",
        "dry run: nothing changed (no terminal to ask in)")
    tty, pipe = Tty(), io.StringIO()
    after_ctrl_c(tty)
    after_ctrl_c(pipe)
    assert tty.getvalue() == "\n" and pipe.getvalue() == ""


def test_an_error_s_rows_stay_and_a_refusal_has_its_lead() -> None:
    from dsql_fallback_replicator.runnable import dfr

    err = ReplicatorError("2 configuration files are not dfr's", why="✗ config.d/10-x.yaml, written by jdoe\n"
                          "! config.d/20-y.yaml, written by root\nthe rest of the why", kind="refused",
                          action="move them away", commands=(dfr("config"),))
    assert format_error(err).splitlines() == [
        "refused: 2 configuration files are not dfr's", "  ✗ config.d/10-x.yaml, written by jdoe",
        "  ! config.d/20-y.yaml, written by root", "", "next: [host] move them away:", "    dfr config"]
    assert "  why: the rest of the why" in format_error(err, verbose=True)
    # A what with its own lead keeps it; the trace row always shows.
    assert format_error(ReplicatorError("not yet: there is no clone yet")).splitlines()[0] == \
        "not yet: there is no clone yet"
    bug = ReplicatorError("unexpected internal error: a bug in dfr")
    bug.trace = "/var/lib/dfr/crash-1.txt"
    assert "  trace: /var/lib/dfr/crash-1.txt" in format_error(bug).splitlines()


def test_a_refusal_in_older_words_says_refused_once() -> None:
    """``teardown refused: …; nothing changed`` (meta.operation.refusal, the commands' own
    refusals) is line 1 ``refused: …``: the lead once, no command name, no ``nothing changed``
    (the phrases). An option's refusal keeps its words; the document keeps the what."""
    from dsql_fallback_replicator.runnable import dfr

    held = ReplicatorError("teardown refused: dfr rollback by alice is in progress (since 10:04 UTC); nothing changed",
                           kind="refused", action="wait for it to end", commands=(dfr("status"),))
    assert format_error(held).splitlines()[0] == "refused: dfr rollback by alice is in progress (since 10:04 UTC)"
    assert held.what.startswith("teardown refused: ")
    worded = ReplicatorError("checkpoint reset refused: replication is on", action="stop it", commands=(dfr("stop"),))
    assert format_error(worded).splitlines()[0] == "refused: replication is on"
    assert format_error(ReplicatorError("--delete-clone refused: the clone stays")).splitlines()[0] == \
        "error: --delete-clone refused: the clone stays"
    assert format_error(ReplicatorError("the service is running; nothing changed", kind="refused")) == \
        "refused: the service is running"
