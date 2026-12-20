# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The 2026-12-08 output batch: copy markers around every block of 2 or more command lines a
person copies (R-A), one blank line before a screen's first ``next:`` and its labels painted
(R-D), and the marks of steps and items in their colors (R-C, the Python part). Color only for a
terminal: never with NO_COLOR, --no-color, a pipe, nor in what a program reads back."""

from __future__ import annotations

import io
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import config_cmd, configure_cmd, output
from dsql_fallback_replicator.cli.output import (
    COPY_FROM,
    COPY_TO,
    MARK_COLORS,
    SGR,
    WIDTH,
    Check,
    apart,
    color_enabled,
    command_lines,
    copy_block,
    copy_marker,
    format_error,
    is_copy_marker,
    labelled,
    mark,
    marked,
    next_lines,
    plain,
    section_lines,
)
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.cli.report import Report, render_json, render_text
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.redact import redact
from dsql_fallback_replicator.runnable import (
    BINARY,
    Command,
    admin_shell_setup,
    dfr,
    wrap_command,
)

from .test_configure_install import (  # noqa: F401
    INSTANCE,
    PASSWORD,
    PLACE,
    POSTGRES_ENV,
    Terminal,
    Typed,
    etc,
)

BOLD, DIM, RESET = "\x1b[1m", "\x1b[2m", "\x1b[0m"
# A long command that only reads (it shows the configuration): one that asks ends its block (output.steps).
LONG = Command(f"{BINARY} /etc/dsql-fallback-replicator/config.d/rehearsal-2026-12-08.yaml config --changed")
SHORT = dfr("status")
BLOCK = admin_shell_setup("i-0123456789abcdef0", "ap-northeast-2", "prepare", "/etc/dsql-fallback-replicator/x.yaml")


def _between(lines: list[str]) -> list[str]:
    """The lines between the first pair of copy markers (plain)."""
    shown = [plain(line) for line in lines]
    start = next(i for i, line in enumerate(shown) if line.lstrip().startswith(COPY_FROM))
    end = next(i for i, line in enumerate(shown) if i > start and line.lstrip().startswith(COPY_TO))
    return shown[start + 1:end]


def _markers(lines: list[str]) -> list[str]:
    return [plain(line) for line in lines if is_copy_marker(line)]


# --------------------------------------------------------------------------- the markers (R-A)

def test_a_marker_reaches_column_76_exactly_in_ascii() -> None:
    for lines in (2, 9, 23, 1_234):
        for indent in (0, 2, 4):
            start = copy_marker(lines, indent=indent)
            assert len(start) == WIDTH
            head = f"{' ' * indent}-- copy from here: {lines:,} lines "
            assert start == head + "-" * (WIDTH - len(head))
            assert start.isascii()
    end = copy_marker(None, indent=2)
    assert end == "  -- to here " + "-" * (WIDTH - 13)
    assert len(end) == WIDTH
    assert is_copy_marker(end) and is_copy_marker(copy_marker(23, indent=2))
    assert not is_copy_marker("    dfr status") and not is_copy_marker("-- copy from here")


def test_a_block_of_2_or_more_lines_goes_between_markers_and_1_line_has_none() -> None:
    wrapped = wrap_command(LONG.text)
    assert len(wrapped) >= 2
    block = copy_block(wrapped)
    assert block[1:-1] == wrapped                                 # the lines as they are
    assert block[0] == copy_marker(len(wrapped), indent=2)        # 2 columns left of the block
    assert block[-1] == copy_marker(None, indent=2)
    assert copy_block(["    dfr status"]) == ["    dfr status"]
    assert copy_block(wrapped, markers=False) == wrapped
    assert copy_block([]) == []


def test_a_block_at_column_0_has_its_markers_at_column_0() -> None:
    block = copy_block(["aws ssm send-command --no-cli-pager \\", "  --instance-ids i-0 &&", "./dfr-run prepare --local"])
    assert block[0].startswith("-- copy from here: 3 lines ")
    assert block[-1].startswith("-- to here ")


def test_the_count_counts_every_line_continuations_included() -> None:
    lines = command_lines("run it", (LONG, SHORT), here="host", label="next:", label_indent=0)
    wrapped = [*wrap_command(LONG.text), *wrap_command(SHORT.text)]
    assert lines[1] == copy_marker(len(wrapped), indent=2)
    assert lines[2:-1] == wrapped
    assert _between(lines) == wrapped


def test_a_one_line_next_step_has_no_markers() -> None:
    assert command_lines("see it", (SHORT,), here="host", label="next:", label_indent=0) == [
        "next: [host] see it:", "    dfr status"]


def test_each_machine_s_block_is_marked_on_its_own() -> None:
    commands = (Command("aws sts get-caller-identity --no-cli-pager", "admin shell"),
                Command("aws ec2 describe-instances --instance-ids i-0123456789abcdef0 --no-cli-pager", "admin shell"),
                SHORT, LONG)
    lines = command_lines("first", commands, here="host", label="next:", label_indent=0, then_label="then:")
    assert len(_markers(lines)) == 4
    then = next(i for i, line in enumerate(lines) if line.startswith("then:"))
    assert is_copy_marker(lines[then - 1]) and is_copy_marker(lines[then + 1])     # then: right after the block


def test_the_admin_shell_s_block_between_its_markers_is_the_block_as_pasted() -> None:
    lines = next_lines("create the AWS resources", (), block=BLOCK)
    assert lines[0].startswith("next: [admin shell] create the AWS resources")
    assert _between(lines) == [f"    {line}" for line in BLOCK]
    assert all(len(line) <= WIDTH for line in lines)


def test_markers_never_inside_a_block_and_every_line_fits() -> None:
    lines = next_lines("start it", (LONG, SHORT), then_note="then follow it", then=(dfr("status", "--watch"),))
    inside = False
    for line in lines:
        assert len(line) <= WIDTH
        if is_copy_marker(line):
            inside = not inside
        elif inside:
            assert line.startswith("    ")
    assert not inside


def test_a_notice_and_the_journal_have_no_markers() -> None:
    lines = command_lines("run it", (LONG,), here="host", label="next:", label_indent=2, width=None, markers=False)
    assert not _markers(lines)
    err = ReplicatorError("it stopped", why="a reason", action="start it again", commands=(LONG,))
    journal = format_error(err, screen=False)
    assert not _markers(journal.splitlines())
    assert "\n\n" not in journal
    # The journal is a log: the full rendering, the why too (foundation §6), without --verbose.
    assert journal.startswith("error: it stopped\n  why: a reason\nnext: [host] start it again:\n"), journal
    screen = format_error(err)
    assert len(_markers(screen.splitlines())) == 2
    # The why is the full rendering's; next: at column 0, tagged (the 2026-12-18 skeleton).
    assert "error: it stopped\n\nnext: [host] start it again:\n" in screen
    assert "  why: a reason\n\nnext: [host] start it again:\n" in format_error(err, verbose=True)


def test_sns_notice_lines_have_no_markers() -> None:
    from dsql_fallback_replicator.supervisor import jobs

    assert "markers=False" in Path(jobs.__file__).read_text().split("def notice_lines", 1)[1].split("\ndef ", 1)[0]


# --------------------------------------------------------------------------- color (R-A, R-C, R-D)

def test_with_color_the_commands_are_bold_and_the_markers_dim_each_line_whole() -> None:
    wrapped = wrap_command(LONG.text)
    painted = copy_block(wrapped, color=True)
    assert [plain(line) for line in painted] == copy_block(wrapped)
    assert painted[0].startswith(f"  {DIM}-- copy from here") and painted[0].endswith(RESET)
    assert painted[-1].startswith(f"  {DIM}-- to here") and painted[-1].endswith(RESET)
    for line in painted[1:-1]:
        assert line.startswith("    ")                        # the indent stays plain
        assert line.lstrip(" ").startswith(BOLD) and line.endswith(RESET)


def test_without_color_no_escape_at_all() -> None:
    lines = next_lines("start it", (LONG, SHORT), then=(dfr("status"),), block=())
    assert not any("\x1b" in line for line in lines)
    assert not any("\x1b" in line for line in next_lines("paste it", (), block=BLOCK))


def test_widths_are_those_of_the_plain_text() -> None:
    assert [plain(line) for line in next_lines("start it", (LONG, SHORT), color=True)] == \
        next_lines("start it", (LONG, SHORT))
    note = "a note long enough to wrap " * 4
    assert [plain(line) for line in command_lines(note, (LONG,), here="host", label="next:", label_indent=0,
                                                  color=True)] == \
        command_lines(note, (LONG,), here="host", label="next:", label_indent=0)


def test_the_labels_are_bold_cyan_and_the_tags_bold_magenta_or_blue() -> None:
    assert labelled("next: [admin shell] paste it:", color=True) == \
        "\x1b[1;36mnext:\x1b[0m \x1b[1;35m[admin shell]\x1b[0m paste it:"
    assert labelled("then: [host] start it:", color=True) == "\x1b[1;36mthen:\x1b[0m \x1b[1;34m[host]\x1b[0m start it:"
    assert labelled("  next: see it:", color=True) == "  \x1b[1;36mnext:\x1b[0m see it:"
    assert labelled("    → [host] fix it:", color=True) == "    → \x1b[1;34m[host]\x1b[0m fix it:"
    assert labelled("next: see it:", color=False) == "next: see it:"
    assert labelled("nextly: no", color=True) == "nextly: no"
    assert labelled("next:", color=True) == "\x1b[1;36mnext:\x1b[0m"


@pytest.mark.parametrize(("glyph", "code"), [("✓", "32"), ("✗", "31"), ("!", "33"), ("·", "2"), ("◌", "2")])
def test_only_the_mark_is_painted_in_its_color(glyph: str, code: str) -> None:
    assert mark(glyph, color=True) == f"\x1b[{code}m{glyph}\x1b[0m"
    assert mark(glyph, color=False) == glyph
    if glyph != "!":
        assert marked(f"  {glyph} the text stays", color=True) == f"  \x1b[{code}m{glyph}\x1b[0m the text stays"
    assert marked(f"  {glyph} the text stays", color=False) == f"  {glyph} the text stays"
    assert set(MARK_COLORS) == {"✓", "✗", "!", "·", "◌"} and output.WHOLE_LINE == {"!"}


def test_a_look_row_is_yellow_on_its_whole_line() -> None:
    """Decision C of 2026-12-20 (colors 2): a ``!`` row is yellow, SGR 33, not bold, on its whole
    line and on each line of a wrapped row; the spans painted in it keep the line yellow (33 opened
    again after an inner reset, an inner hue dropped, its bold kept). ✓, ✗ and · stay mark-only."""
    assert marked("  ! deletion protection is still on", color=True) == \
        "  \x1b[33m! deletion protection is still on\x1b[0m"
    long = "a rollback started now is not refused: the teardown lock was not taken, nor asked for"
    rows = output.look_row(long, color=True).split("\n")
    assert rows == ["  \x1b[33m! a rollback started now is not refused: the teardown lock was not taken,\x1b[0m",
                    "    \x1b[33mnor asked for\x1b[0m"]
    assert [plain(row) for row in rows] == output.look_row(long).split("\n")
    assert output.blocker_row(long, color=True).split("\n")[1] == "    nor asked for"     # ✗: the mark alone
    inner = f"  ! run {output.paint('dfr status', 'bold', enabled=True)} on " \
            f"{output.paint('[host]', 'bold blue', enabled=True)} now"
    held = output.look_line(inner, color=True)
    assert held == "  \x1b[33m! run \x1b[1mdfr status\x1b[0;33m on \x1b[1m[host]\x1b[0;33m now\x1b[0m"
    assert plain(held) == plain(inner) and "\x1b[1;34m" not in held
    ends = output.look_line(f"  ! see {output.paint('[c]', 'dim', enabled=True)}", color=True)
    assert ends == "  \x1b[33m! see \x1b[2m[c]\x1b[0m"            # no empty yellow span after the last reset
    assert output.look_line("  ! as it is", color=False) == "  ! as it is"
    # A citation dimmed after the row was painted: the yellow goes on after it.
    assert output.cited(marked("  ! see it (runbook, Verification) now", color=True), color=True) == \
        "  \x1b[33m! see it \x1b[2m(runbook, Verification)\x1b[0;33m now\x1b[0m"
    # On a wrapped line of the row too (no "! " on it), line by line or the row as one text.
    cited = "a rollback started now is not refused: the teardown lock was not taken, see the guide " \
            "(runbook, Rollback) for what it means here"
    row = output.look_row(cited, color=True)
    second = "    \x1b[33msee the guide \x1b[2m(runbook, Rollback)\x1b[0;33m for what it means here\x1b[0m"
    assert [output.cited(line, color=True) for line in row.split("\n")][1] == second
    assert output.cited(row, color=True).split("\n")[1] == second
    # A lead painted yellow, or a ! mark alone, is no yellow line: its citation is dimmed, the rest
    # left as it was.
    assert output.cited("\x1b[33mdone:\x1b[0m see (runbook, Rollback) now", color=True) == \
        "\x1b[33mdone:\x1b[0m see \x1b[2m(runbook, Rollback)\x1b[0m now"
    # A section's ! row, given as lines: each line of it at its text column, not the next label.
    section = output.section_lines(["  ! a row that goes on", "    under its text", "next: see it:"], color=True)
    assert section[:2] == ["  \x1b[33m! a row that goes on\x1b[0m", "    \x1b[33munder its text\x1b[0m"]
    assert section[2].startswith("\x1b[1;36mnext:")


def test_a_line_that_does_not_start_with_a_mark_is_left_as_it_is() -> None:
    assert marked("done ✓", color=True) == "done ✓"
    assert marked("!important", color=True) == "!important"


def test_a_report_s_items_keep_their_colors_and_the_remedy_block_is_marked() -> None:
    report = Report(command="check", config="", checks=[
        Check("ok", "configuration", "loads"),
        Check("fail", "target", "cannot connect", "fix it, then check again", (LONG, SHORT))],
        next_note="check again", next=(dfr("check"),), verbose_option=False, json_option=False)
    shown = render_text(report, color=True, more=False, title=False).splitlines()
    text = render_text(report, more=False, title=False)
    assert [plain(line) for line in shown] == text.splitlines()
    assert "\x1b" not in text
    assert len(_markers(text.splitlines())) == 2
    assert "\n\nnext: [host] check again:\n    dfr check" in text
    document = json.dumps(render_json(report))
    assert "\x1b" not in document and COPY_FROM not in document and "\\u001b" not in document


def test_a_section_s_next_block_is_marked_at_render_time_only() -> None:
    plain_lines = next_lines("start it", (LONG, SHORT), markers=False)
    assert section_lines(plain_lines) == next_lines("start it", (LONG, SHORT))
    assert section_lines(plain_lines, color=True) == next_lines("start it", (LONG, SHORT), color=True)
    marked_already = next_lines("start it", (LONG, SHORT))
    assert section_lines(marked_already) == marked_already           # never marked twice
    report = Report(command="init", config="", checks=[], verdict="not yet",
                    sections=[("", plain_lines)], verbose_option=False, json_option=False)
    assert COPY_FROM not in json.dumps(render_json(report))
    assert COPY_FROM in render_text(report, more=False, title=False)


# --------------------------------------------------------------------------- spacing (R-D)

def test_one_blank_line_before_the_first_next_and_none_at_the_top() -> None:
    assert apart(["done", "next: go:", "    dfr status"]) == ["done", "", "next: go:", "    dfr status"]
    assert apart(["next: go:", "    dfr status"]) == ["next: go:", "    dfr status"]
    assert apart(["done", "", "next: go:"]) == ["done", "", "next: go:"]                  # never doubled
    assert apart(["done", "next: a", "next: b"]) == ["done", "", "next: a", "next: b"]  # the first only
    assert apart(["done", "next: go:", "    dfr x", "then: [admin shell] y:", "    z"]) == \
        ["done", "", "next: go:", "    dfr x", "then: [admin shell] y:", "    z"]        # then: attached
    assert apart(["done\nnext: go:"]) == ["done", "", "next: go:"]                       # items of several lines
    assert apart(["a", "\x1b[1;36mnext:\x1b[0m go:"]) == ["a", "", "\x1b[1;36mnext:\x1b[0m go:"]


def test_an_error_s_next_has_one_blank_line_before_it() -> None:
    err = ReplicatorError("it stopped", action="see it", commands=(SHORT,))
    assert format_error(err) == "error: it stopped\n\nnext: [host] see it:\n    dfr status"
    assert format_error(err, screen=False) == "error: it stopped\nnext: [host] see it:\n    dfr status"


# --------------------------------------------------------------------------- what is never painted

def test_color_needs_a_terminal_without_no_color() -> None:
    class Tty(io.StringIO):
        def isatty(self) -> bool:
            return True

    assert color_enabled(Tty(), environ={})
    assert not color_enabled(Tty(), environ={"NO_COLOR": "1"})
    assert not color_enabled(Tty(), no_color=True, environ={})
    assert not color_enabled(io.StringIO(), environ={})


def _main(argv: list[str], monkeypatch: pytest.MonkeyPatch, *, environ: dict[str, str]) -> tuple[str, str]:
    from dsql_fallback_replicator.cli import main as cli

    class Tty(io.StringIO):
        def isatty(self) -> bool:
            return True

    for name, value in environ.items():
        monkeypatch.setenv(name, value)
    if "NO_COLOR" not in environ:
        monkeypatch.delenv("NO_COLOR", raising=False)
    out, err = Tty(), Tty()
    monkeypatch.setattr(sys, "stdout", out)
    monkeypatch.setattr(sys, "stderr", err)
    try:
        cli.main(argv)
    except SystemExit:
        pass
    return out.getvalue(), err.getvalue()


@pytest.mark.parametrize(("argv", "environ", "painted"), [
    (["/nonexistent/x.yaml", "check"], {}, True),
    (["/nonexistent/x.yaml", "check", "--no-color"], {}, False),
    (["/nonexistent/x.yaml", "check"], {"NO_COLOR": "1"}, False),
])
def test_an_error_screen_is_painted_only_for_a_terminal_without_no_color(
        argv: list[str], environ: dict[str, str], painted: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    _, err = _main(argv, monkeypatch, environ=environ)
    assert ("\x1b[" in err) == painted
    lines = plain(err).splitlines()
    assert len(_markers(lines)) == 2
    assert all(len(line) <= WIDTH for line in lines)
    assert f"{BOLD}" in err if painted else BOLD not in err


def test_json_is_never_painted_nor_marked(monkeypatch: pytest.MonkeyPatch) -> None:
    out, _ = _main(["/nonexistent/x.yaml", "check", "--json"], monkeypatch, environ={})
    assert out.startswith("{")
    assert "\x1b" not in out and "\\u001b" not in out and COPY_FROM not in out
    json.loads(out)


def test_the_activity_log_keeps_the_screen_without_its_color() -> None:
    lines = copy_block(wrap_command(LONG.text), color=True)
    kept = activity.output_lines("\n".join(lines) + "\n")
    assert "\x1b" not in kept
    assert kept.splitlines() == [f"{activity.OUTPUT_PREFIX}{redact(plain(line))}" for line in lines]


def test_a_mask_applied_before_the_color_keeps_every_color_s_end() -> None:
    err = ReplicatorError("cannot connect", why="mysql --password=abc refused",
                          action="try it again", commands=(Command("dfr x --password=abc"), SHORT))
    shown = format_error(err, color=True, mask=redact)
    assert "abc" not in shown
    for line in shown.splitlines():
        codes = SGR.findall(line)
        assert len(codes) % 2 == 0, line
        assert not codes or codes[-1] == RESET, line          # nothing left painted after the line


def test_what_reads_a_child_s_last_line_passes_over_the_markers() -> None:
    from dsql_fallback_replicator.cli import teardown_cmd

    err = ReplicatorError("it failed", action="see it", commands=(LONG,))
    assert teardown_cmd._last_line(format_error(err)) == wrap_command(LONG.text)[-1]
    assert teardown_cmd._last_line(format_error(err, color=True)).endswith(RESET)


def test_the_next_screen_s_json_keeps_the_block_as_it_is() -> None:
    from dsql_fallback_replicator.cli import next_cmd

    answer = next_cmd.Next("aws_missing", "not yet: the AWS resources are not created", note="create the AWS resources",
                           block=tuple(BLOCK))
    screen = next_cmd.render(answer, config_path="/etc/x.yaml", service=True, verbose=False, reads={}, color=True)
    assert _between(screen.splitlines()) == [f"    {line}" for line in BLOCK]
    document = json.dumps(next_cmd.to_json(answer, config_path="/etc/x.yaml", reads={}))
    assert "\x1b" not in document and COPY_FROM not in document


# --------------------------------------------------------------------------- configure's end screen

@pytest.fixture
def quiet_configure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_cmd, "unit_phase", lambda: "never")
    monkeypatch.setattr(config_cmd, "replication_started", lambda cfg, environ, **kw: None)
    monkeypatch.setattr(config_cmd, "_is_root", lambda: True)
    monkeypatch.setattr(configure_cmd, "_is_root", lambda: False)
    monkeypatch.setattr(activity, "_notes", [])
    activity.configure(None, False)


def _configure(target: Path, *, color: bool) -> str:
    screen = Terminal()
    code = configure_cmd.run_configure(
        screen, stdin=Terminal(POSTGRES_ENV), err=io.StringIO(), place=PLACE, instance_id=INSTANCE,
        target=configure_cmd.ConfigTarget(target, False), environ={"DFR_ENV_FILE": str(target.parent / "env")},
        gate=Gate("ask", Terminal("yes\n"), screen, color=color), getpass=Typed(PASSWORD, PASSWORD),
        has_mysql=lambda env: True, state=target.parent / "state")
    assert code == 0
    return screen.getvalue()


@pytest.mark.usefixtures("quiet_configure")
@pytest.mark.parametrize("color", [False, True])
def test_configure_s_end_screen_block_is_marked_and_passes_bash_n(etc: Path, color: bool) -> None:  # noqa: F811
    target = etc / "config.yaml"
    screen = _configure(target, color=color)
    assert ("\x1b[" in screen) == color
    # No question since the 2026-12-18 redesign (decision 2): the screen is line 1, then the step.
    after = plain(screen)
    assert after.startswith(f"done: {configure_cmd.FOR_CLONE}\n")
    lines = after.splitlines()
    assert all(len(line) <= WIDTH for line in lines)
    marks = [line for line in lines if is_copy_marker(line)]
    assert len(marks) == 2 and all(len(line) == WIDTH for line in marks)
    block = configure_cmd._indented(admin_shell_setup(INSTANCE, "ap-northeast-2", "prepare", str(target)))
    assert _between(lines) == block
    assert marks[0].startswith(" " * (max(0, len(block[0]) - len(block[0].lstrip()) - 2)) + COPY_FROM)
    assert re.search(r"day\n\nnext: \[admin shell\] create the AWS resources:\n", after)
    checked = subprocess.run(["bash", "-n"], input="\n".join(_between(lines)) + "\n", text=True,
                             capture_output=True, check=False)
    assert checked.returncode == 0, checked.stderr
    if color:
        assert "\x1b[1;36mnext:\x1b[0m \x1b[1;35m[admin shell]\x1b[0m" in screen
        assert screen.startswith(f"\x1b[32mdone:\x1b[0m {configure_cmd.FOR_CLONE}\n")


def test_output_lines_are_measured_plain() -> None:
    painted: Any = output.paint("x" * 70, "bold", enabled=True)
    assert len(plain(painted)) == 70


def test_a_dlq_screen_is_made_printable_first_then_painted() -> None:
    from dsql_fallback_replicator.cli import admin_dlq

    lines = ["dead letters: 1 pending", "  7  app.t  key \x1b[31mred", *command_lines(
        "fix the cause, then replay them", (dfr("admin", "dlq", "replay", "--id", "7"),), here="host",
        label="next:", label_indent=0)]
    shown = admin_dlq._painted(output.printable("\n".join(apart(lines))), color=True)
    assert "\\x1b[31mred" in shown                                  # the data's escape, shown as text
    assert "\x1b[1;36mnext:\x1b[0m" in shown and f"    {BOLD}dfr admin dlq replay --id 7{RESET}" in shown
    assert admin_dlq._painted("next: x:\n    dfr y", color=False) == "next: x:\n    dfr y"


def test_the_ledger_s_replays_are_a_block_each_and_its_first_next_is_apart() -> None:
    from datetime import datetime, timezone

    from dsql_fallback_replicator.cli import ledger_cmd

    row = type("Row", (), {})()
    now = datetime(2026, 12, 8, 9, 0, tzinfo=timezone.utc)
    row.tx_id, row.status, row.received_count, row.total_records, row.missing = "tx-1", "incomplete", 1, 3, 2
    row.first_arrival_at = row.first_seen_at = row.last_seen_at = now
    row.table_keys = ("app.a", "app.b")
    counts = {"open": 0, "complete": 0, "incomplete": 1, "acked": 0}
    lines = ledger_cmd.show_lines([row], counts, statuses=["incomplete"], limit=50, now=now)
    first = lines.index(next(line for line in lines if line.startswith("next:")))
    assert lines[first - 1] == "" and lines[first - 2] != ""
    # One next:, the first table's replay (the 2026-12-18 skeleton). In the full rendering each
    # replay asks, so each is a block of its own, the next under then: with its table
    # (output.steps, step_note): pasted as one block, the second was the first one's answer. The
    # ack: one line.
    assert not _markers(lines)
    replays = [number for number, line in enumerate(lines) if "checkpoint replay" in line]
    assert len(replays) == 1 and "then:" not in "\n".join(lines)
    full = ledger_cmd.show_lines([row], counts, statuses=["incomplete"], limit=50, now=now, verbose=True)
    replays = [number for number, line in enumerate(full) if "checkpoint replay" in line]
    assert not _markers(full)
    assert len(replays) == 2 and full[replays[1] - 1] == "then: the same for app.b:"
    assert all(len(line) <= WIDTH for line in lines + full)
    assert "\x1b" not in "\n".join(lines + full)
    painted = ledger_cmd.show_lines([row], counts, statuses=["incomplete"], limit=50, now=now, color=True)
    assert [plain(line) for line in painted] == lines


def test_a_resync_s_next_after_its_line_has_a_blank_line_before_it() -> None:
    from dsql_fallback_replicator.cli import admin_tables

    assert admin_tables._next_lines("follow it", (dfr("status", "--watch"),)) == [
        "", "next: [host] follow it:", "    dfr status --watch"]


def test_a_dlq_replay_s_marks_are_painted_the_dot_too() -> None:
    from dsql_fallback_replicator.cli import admin_dlq

    shown = admin_dlq._painted("dlq replay done: 1 applied\n  ✓ #7  app.t  applied\n  · not pending: 9", color=True)
    assert shown.splitlines()[1:] == ["  \x1b[32m✓\x1b[0m #7  app.t  applied", "  \x1b[2m·\x1b[0m not pending: 9"]
