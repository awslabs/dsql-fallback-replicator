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


def test_error_has_what_why_and_next() -> None:
    err = ReplicatorError("lease is held by another instance", why="owner i-0abc\nsince 14:00", action="Stop it first.")
    assert format_error(err) == (
        "error: lease is held by another instance\n"
        "  why: owner i-0abc\n"
        "       since 14:00\n"
        "\n"                            # one blank line before next: (R-D)
        "  next: Stop it first."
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
    assert format_error(err) == "\n".join([
        "error: the clone has no security group of its own",
        "  why: its groups are the original's",
        "",
        "  next: [admin shell] make one in the admin shell, then check again:",
        _copy(2),
        "    cd ~/dfr-setup && ./dfr-fetch clone",
        '    cd ~/dfr-setup && SG="<security-group-id>" ./dfr-run clone',
        _to(),
        "  then: check and prepare the target:",      # the host's, read on the host: no tag
        "    dfr init",
    ])
    one = ReplicatorError("the target is out of reach", action="run it again in a minute", commands=(dfr("status"),))
    # One command: no markers.
    assert format_error(one) == "error: the target is out of reach\n\n  next: run it again in a minute:\n    dfr status"
    assert format_error(one, here=None).splitlines()[2] == "  next: [host] run it again in a minute:"
    bare = ReplicatorError("did not parse", commands=(dfr("status"),))
    assert format_error(bare) == "error: did not parse\n\n  next:\n    dfr status"
    # Without commands, as before.
    assert format_error(ReplicatorError("x", action="Stop it first.")) == "error: x\n\n  next: Stop it first."


def test_a_step_on_the_host_after_one_in_the_admin_shell_stays_after_it() -> None:
    from dsql_fallback_replicator.runnable import dfr, fetch_command

    err = ReplicatorError("x", action="check, get the script, then check again",
                          commands=(dfr("status"), fetch_command("clone"), dfr("init")))
    assert format_error(err).splitlines()[1:] == [
        "", "  next: check, get the script, then check again:", "    dfr status",
        "  then: [admin shell]:", "    cd ~/dfr-setup && ./dfr-fetch clone",
        "  then: check and prepare the target:", "    dfr init"]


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
        "", "  next: Say why, for the record, confirmed:",
        '    dfr admin state unfreeze --yes --reason "<why you unfreeze>"']
    assert rendered_problems(format_error(err), tolerate=()) == []
    # Without the mark the same screen fails the check: the mark is what it reads.
    unmarked = ReplicatorError(err.what, action=err.action, commands=(replace(fix, confirmed=False),))
    assert rendered_problems(format_error(unmarked), tolerate=()) != []
    # No note: the word alone; a note that says it already (a preview's) is not said twice.
    assert format_error(ReplicatorError("x", commands=(fix,))).splitlines()[1:3] == ["", "  next: confirmed:"]
    assert rendered_problems(format_error(ReplicatorError("x", commands=(fix,))), tolerate=()) == []
    preview = format_error(ReplicatorError("x", action="roll back, confirmed", commands=(fix,)))
    assert preview.splitlines()[2] == "  next: roll back, confirmed:"
    # Only a block whose commands are all confirmed: a person's next to it keeps its note as it is.
    mixed = ReplicatorError("x", action="check, then roll back", commands=(dfr("status"), fix))
    assert format_error(mixed).splitlines()[2] == "  next: check, then roll back:"
    # A later block (the other machine's) without a note: the word after its tag.
    script = replace(fetch_command("clone"), confirmed=True)
    split = ReplicatorError("x", action="check", commands=(dfr("status"), script))
    assert format_error(split).splitlines()[1:] == [
        "", "  next: check:", "    dfr status",
        "  then: [admin shell] confirmed:", "    cd ~/dfr-setup && ./dfr-fetch clone"]
    assert rendered_problems(format_error(split), tolerate=()) == []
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
        "next: rebuild the target from DSQL, in this order",
        "(runbook, Returning to DSQL after a rollback):", "    dfr init"]
    # A citation longer than the line stands alone, longer (one word, as an ARN does).
    long = prose_lines("see (runbook, " + "word " * 20 + "end)", indent=0, hang=0, width=40)
    assert long[0] == "see" and long[1].startswith("(runbook, word word") and GLUE not in "".join(long)


def test_next_lines_prints_a_block_or_the_commands_then_the_then_step() -> None:
    """The ``next:`` of ``dfr`` alone, for the "not yet" screens (NS1)."""
    from dsql_fallback_replicator.cli.output import next_lines
    from dsql_fallback_replicator.runnable import dfr, fetch_command

    assert next_lines("create the AWS resources (getting started, Create the AWS resources)", (),
                      block=("mkdir -p ~/dfr-setup", "I=i-0abc R=us-east-1")) == [
        "next: [admin shell] create the AWS resources",
        "(getting started, Create the AWS resources):",
        _copy(2), "    mkdir -p ~/dfr-setup", "    I=i-0abc R=us-east-1", _to()]
    assert next_lines("start it", (dfr("start"),)) == ["next: start it:", "    dfr start"]
    then = next_lines("update the tools", (), block=("curl x",), then_note="create the AWS resources",
                      then=(fetch_command("prepare"),))
    assert then[-2:] == ["then: [admin shell] create the AWS resources:", "    cd ~/dfr-setup && ./dfr-fetch prepare"]
