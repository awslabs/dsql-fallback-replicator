# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Spacing, layout and widths on the host (P2 of the 2026-12-09 visual style v2; STYLE rule 16).

- V2-03: a headline's two lines break at its last clause that fits; no word alone on a last line.
- V2-04, V2-11: sections one blank line apart (``output.apart``): one after a command line that
  is not between copy markers before ``More:`` or another section, none after a closing marker,
  none between items; the blank line before ``More:`` goes first at the line cap. One blank line
  before a question, none after its answer.
- V2-05: status --verbose's subsection headings end in a colon, bold with color.
- V2-06: a ``[code]`` that does not fit wraps alone; text quoted from another system (run's
  error in the sentinel's line) on lines of its own; the same item twice is one, counted.
- V2-07, V2-14: ``--watch`` keeps its label column fixed, redraws in place (``ESC[H``, ``ESC[K``
  before each line, ``ESC[J``), fits its frame to the terminal's rows, and under ``TERM=dumb``
  appends each frame after one blank line; dfr start's stages are the live line on a terminal.
- V2-09: the ``--verbose`` title is one line, ``dfr 0.1.0 <command>: <path>``, dim for the host's
  own configuration.
- V2-16: widths in terminal cells (``output.cells``): a Hangul name, ``·`` and ``→`` take 2.
"""

from __future__ import annotations

import copy
import io
import os
import textwrap
from types import SimpleNamespace
from typing import Any

import pytest

from dsql_fallback_replicator import envfile, host_state
from dsql_fallback_replicator.cli import next_cmd, start_cmd, status_cmd
from dsql_fallback_replicator.cli.output import (
    WIDTH,
    Check,
    Checklist,
    apart,
    cells,
    command_lines,
    padded,
    plain,
    prose_lines,
    rows,
    title_lines,
    wrap,
)
from dsql_fallback_replicator.cli.prompt import Ask, preview_then_ask
from dsql_fallback_replicator.cli.report import Report, render_text
from dsql_fallback_replicator.runnable import HOST_CONFIG, Command, dfr

from .runnable_checks import rendered_problems
from .test_status import CACHE, CFG, LABEL, NOW, ROUND, VERIFIED, _installed, report
from .test_visual_weight import tags

HANGUL = "app.주문_내역"            # a Korean table name: 7 Hangul characters, 2 cells each


def _wide(text: str) -> list[str]:
    """The lines of ``text`` (plain) wider than 76 cells."""
    return [line for line in plain(text).splitlines() if cells(line) > WIDTH]


# --------------------------------------------------------------------------- cells (V2-16)

def test_cells_count_wide_and_ambiguous_characters_twice_and_combining_ones_not_at_all() -> None:
    assert cells("abc") == 3 and cells("") == 0
    assert cells("주문") == 4 and cells("表") == 2                  # East Asian Wide
    assert cells("·") == cells("→") == cells("…") == cells("—") == 2      # Ambiguous: wide on a CJK terminal
    assert cells("✓") == cells("✗") == cells("◌") == cells("!") == 1
    assert cells("é") == 1 and cells("a​b") == 2                # combining, zero-width
    assert cells("\x1b[1mbold\x1b[0m") == 4                               # measured plain
    assert padded("주문", 6) == "주문  " and padded("orders", 4) == "orders"
    assert rows(["", "x" * 80, "y" * 160], 80) == 1 + 1 + 2


def test_the_wrap_is_textwrap_s_on_ascii_and_counts_cells_on_hangul() -> None:
    """``output.wrap`` replaces textwrap (no hyphen breaks, long words whole); with ``orphans``
    off it gives textwrap's lines on ASCII, spaces inside a line kept."""
    text = "READY  replication is current (lag 1.8s): safe to roll back " * 3 + "dsql-fallback-replicator-x"
    for width in (20, 33, 76):
        assert wrap(text, width, initial_indent="  ", subsequent_indent="    ", orphans=False) == textwrap.wrap(
            text, width, initial_indent="  ", subsequent_indent="    ", break_long_words=False,
            break_on_hyphens=False)
    lines = wrap(f"{HANGUL} " * 8, 40)
    # 13 cells a name: two fit in 40 cells (27), a third would not (41); in code points it would.
    assert all(cells(line) <= 40 for line in lines) and [len(line.split()) for line in lines] == [2, 2, 2, 2]


# --------------------------------------------------------------------------- wrapping (V2-03)

def test_no_word_is_left_alone_on_the_last_line() -> None:
    text = "the preparation's script gives the host's role this permission: run it too"
    greedy = wrap(text, 70, orphans=False)
    assert greedy[-1] == "too"
    assert wrap(text, 70) == ["the preparation's script gives the host's role this permission: run",
                              "it too"]
    # Words held together (a time with its age, a guide citation) are no word alone.
    said = prose_lines("the last change was applied a little while ago, at 14:32 UTC (4s ago)", indent=0, hang=0,
                       width=50)
    assert said == ["the last change was applied a little while ago, at", "14:32 UTC (4s ago)"]
    # A code is no word: one word alone with only its [code] after it still takes the word before.
    # Codes are --verbose's (the 2026-12-18 redesign); the default screen has the text alone.
    screen = Report(command="check", config=HOST_CONFIG, verdict="check: x", checks=[
        Check("warn", "configuration", "changed since init passed at 2026-12-02 07:00 UTC (baseline)",
              code="config_not_checked")])
    coded = render_text(screen, more=False, verbose=True).splitlines()
    assert coded[1:] == ["  ! configuration  changed since init passed at",
                         "                   2026-12-02 07:00 UTC (baseline) [config_not_checked]"]
    assert render_text(screen, more=False).splitlines()[1:] == [
        "  ! configuration  changed since init passed at", "                   2026-12-02 07:00 UTC (baseline)"]
    cited = prose_lines("create the clone once the migration's replication has stopped "
                        "(getting started, Create the clone):", indent=0, hang=0, width=64)
    assert cited[-1] == "(getting started, Create the clone):"


def test_a_headline_of_two_lines_breaks_at_its_last_clause_that_fits() -> None:
    """The mockup's headline with tables not verified yet took two lines; line 1 is one state within
    76 cells now (the 2026-12-18 redesign). prose_lines still breaks other headlines at their last
    clause that fits."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(ROUND)
    lines = status_cmd.render(_installed(2, cache=cache)).splitlines()
    assert lines[0] == "DEGRADED  not ready to roll back yet: comparing tables (3 of 46 done)" and lines[1] == ""
    # Not when a clause would leave fewer than 3 words on a line: then by words.
    assert prose_lines("start: " + "x" * 60 + "; one two three", indent=0, hang=0, width=76, clauses=True) == \
        ["start: " + "x" * 60 + "; one", "two three"]
    # Nor at a colon inside parentheses: "(stopped: caught up)" is one aside.
    assert prose_lines("dry run passed; 2 records from 1 shard in 0s (stopped: caught up), nothing was written",
                       indent=0, hang=0, width=76, clauses=True) == \
        ["dry run passed;", "2 records from 1 shard in 0s (stopped: caught up), nothing was written"]
    two = prose_lines("check: replication would not start: a reason that is long enough to need a second line of "
                      "text to end", indent=0, hang=0, width=76, clauses=True)
    assert two == ["check: replication would not start:",
                   "a reason that is long enough to need a second line of text to end"]


def test_the_not_yet_status_continues_under_the_text_after_its_verdict_word() -> None:
    """Line 1 never wraps (conventions §1): a state past 76 cells is cut at its clause that
    explains, and what it left off is a ✗ row; the why's lines are --verbose's."""
    err = host_state.NotYet("not yet: the AWS preparation is not done", why="the preparation creates it")
    err.state = "not yet: the AWS preparation is not done (the Kinesis stream dfr-cdc does not exist in ap-northeast-2)"
    lines = status_cmd.render_not_yet(err, config_label=HOST_CONFIG).splitlines()
    assert lines[:2] == ["UNAVAILABLE  not yet: the AWS preparation is not done",
                         "  ✗ the Kinesis stream dfr-cdc does not exist in ap-northeast-2"]
    assert "the preparation creates it" not in lines
    verbose = status_cmd.render_not_yet(err, config_label=HOST_CONFIG, verbose=True).splitlines()
    assert "  the preparation creates it" in verbose


# --------------------------------------------------------------------------- sections (V2-04, V2-11)

def test_a_command_not_between_markers_gets_a_blank_line_before_more_and_a_section() -> None:
    lines = apart(["DEGRADED  replication running; check 2 items before a rollback",
                   "  ! holds         3 records wait [hold]",
                   "                  → see them:",
                   "    dfr status --verbose",
                   "  ! dead letters  1 is pending [dlq_pending]",
                   "                  → see the dead letters:",
                   "    dfr admin dlq",
                   "More: dfr status --verbose"])
    # Inside the section the next item follows the command directly; More: after a blank line.
    assert lines[3:5] == ["    dfr status --verbose", "  ! dead letters  1 is pending [dlq_pending]"]
    assert lines[-3:] == ["    dfr admin dlq", "", "More: dfr status --verbose"]
    marked = apart(["check: replication would not start",
                    *command_lines("fix it", (dfr("check"), dfr("start")), here="host", label="next:", label_indent=0),
                    "More: dfr check --verbose"])
    assert marked[-2].startswith("  -- to here ") and marked[-1] == "More: dfr check --verbose"
    then = apart(["error: x", *command_lines("do it", (Command("./dfr-run clone", "admin shell"),), here="host",
                                             label="next:", label_indent=0),
                  *command_lines(None, (dfr("start"),), here=None, label="then:", label_indent=0)])
    assert then == ["error: x", "", "next: [admin shell] do it:", "    ./dfr-run clone", "then: [host]:",
                    "    dfr start"]
    # The refusal's other way on (F3): its "Or," block is a section, and so is what follows it.
    refused = apart(["rollback refused: 2 checks fail; nothing changed", "next: fix them, then check again:",
                     "    dfr rollback --dry-run", "Or, accept both on purpose, confirmed:",
                     '    dfr rollback --apply --force --reason "x"', "More: dfr rollback --verbose"])
    assert refused[4:] == ["", "Or, accept both on purpose, confirmed:", '    dfr rollback --apply --force --reason "x"',
                           "", "More: dfr rollback --verbose"]
    # Never two blank lines in a row, none at the end; a blank line at the top (Ctrl-C's) stays.
    assert apart(["", "a", "", "", "b", ""]) == ["", "a", "", "b"]


def test_the_blank_line_before_more_goes_first_at_the_cap() -> None:
    screen = ["READY  x", "  ! a  y [z]", "     → do:", "    dfr status", "More: dfr status --verbose"]
    assert apart(screen) == [*screen[:4], "", screen[4]]
    assert apart(screen, cap=5) == screen
    assert apart(screen, cap=6) == [*screen[:4], "", screen[4]]
    assert apart(screen, room=(5, 80)) == screen and apart(["x" * 100, *screen], room=(7, 80)) == ["x" * 100, *screen]


def test_status_s_degraded_screen_and_its_watch_frame_end_as_the_mockups_do() -> None:
    """G07: line 1, the ✗ rows, one blank line, next: last; READY alone is one line."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    lines = status_cmd.render(report(cache=cache, holds=3, dlq_pending=1)).splitlines()
    assert lines[-3:] == ["", "next: [host] see the holds:", "    dfr status --verbose"]
    assert lines.count("") == 1 and rendered_problems("\n".join(lines), strict_width=True, tolerate=()) == []
    # READY with every table verified: line 1 alone.
    assert status_cmd.render(report(cache=cache)).splitlines() == [
        "READY  replication is current; every table matches DSQL"]


def test_a_screen_at_its_30_lines_keeps_its_content_and_loses_the_blank_line() -> None:
    """At its cap a screen loses ✗ rows from its end; line 1, the blank line and next: stay."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    result = report(cache=cache, holds=3, dlq_pending=1)
    full = status_cmd.render(result).splitlines()
    status_cmd_lines = status_cmd.SCREEN_LINES
    try:
        status_cmd.SCREEN_LINES = len(full) - 1
        capped = status_cmd.render(result).splitlines()
    finally:
        status_cmd.SCREEN_LINES = status_cmd_lines
    assert capped == [line for line in full if not line.startswith("  ✗ ")]


def test_one_blank_line_before_a_question_and_none_after_its_answer() -> None:
    class Terminal(io.StringIO):
        def isatty(self) -> bool:
            return True

    out = Terminal()
    stdin = Terminal("yes\n")
    preview = Report(command="init", config=HOST_CONFIG, checks=[], verdict="init would pass",
                     sections=[("would change:", ["  create _dfr_meta"])])
    assert preview_then_ask(preview, Ask("yes", "Type yes to make the changes", ()), yes=False, out=out,
                            stdin=stdin) == "go"
    assert out.getvalue() == "init would pass\n\nwould change:\n  create _dfr_meta\n\nType yes to make the changes: "


def test_a_section_with_a_heading_stands_apart_and_a_verdict_s_own_list_does_not() -> None:
    plan = Report(command="start", config=HOST_CONFIG, checks=[Check("warn", "check", "could not check DSQL")],
                  verdict="start: run would start", sections=[("would change:", ["  start replication"]),
                                                              ("", ["Has the migration finished?"])])
    assert render_text(plan, more=False).splitlines() == [
        "start: run would start", "  ! check  could not check DSQL", "", "would change:", "  start replication", "",
        "Has the migration finished?"]
    rows_ = Report(command="config set", config=HOST_CONFIG, checks=[], verdict="would change 90-local.yaml:",
                   sections=[("", ["  policy.x  1 → 2"])], verbose_option=False)
    assert render_text(rows_).splitlines() == ["would change 90-local.yaml:", "  policy.x  1 → 2"]


# --------------------------------------------------------------------------- headings (V2-05)

def test_status_verbose_headings_end_in_a_colon_and_are_bold_with_color() -> None:
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    text = status_cmd.render(report(cache=cache), verbose=True)
    assert "\n  Kinesis shards (2 of 3 active):\n" in text and "\n  Tables that are not plainly ok:\n" in text
    shown = tags(status_cmd.render(report(cache=cache), verbose=True, color=True))
    assert "\n  <bold>Kinesis shards (2 of 3 active):</bold>\n" in shown


# --------------------------------------------------------------------------- items (V2-06)

def test_a_code_that_does_not_fit_wraps_alone() -> None:
    text = "x " * 28 + "word"           # one line of 72 cells: " [table_warnings]" would make it 89
    item = Check("warn", "tables", text, code="table_warnings")
    screen = Report(command="check", config=HOST_CONFIG, checks=[item], verdict="check: x")
    lines = render_text(screen, more=False, verbose=True).splitlines()             # codes are --verbose's
    assert lines[1:] == ["  ! tables  " + text, " " * 12 + "[table_warnings]"]      # "word" stays on its line
    assert render_text(screen, more=False).splitlines()[1:] == ["  ! tables  " + text]


def test_the_sentinel_s_quoted_error_goes_on_lines_of_its_own() -> None:
    """The sentinel's row is the cause of the stop: whole, wrapped under its text (blocker_row),
    with no label and no [code] (the 2026-12-18 redesign)."""
    from dataclasses import replace as dc_replace

    from .test_status import inputs

    detail = ("5 consecutive fatal exits, the last at 2026-11-01 14:02:11 UTC: FatalApplyError: the target "
              "rejected a batch: mysql:1142 — INSERT command denied to user 'dfr_run'@'10.0.1.5'")
    result = status_cmd.assemble(CFG, dc_replace(inputs(alive=False, sentinel=True), sentinel_detail=detail),
                                 config_label=LABEL, now=NOW)
    lines = status_cmd.render(result).splitlines()
    assert lines[1:5] == ["  ✗ the replicator refuses to start: 5 consecutive fatal exits, the last at",
                          "    2026-11-01 14:02:11 UTC: FatalApplyError: the target rejected a batch:",
                          "    mysql:1142 — INSERT command denied to user 'dfr_run'@'10.0.1.5'",
                          ""]
    assert "[sentinel]" not in "\n".join(lines)


def test_the_same_item_twice_is_one_with_its_count() -> None:
    item = Check("warn", "configuration", "a setting the tool does not know: policy.x")
    other = Check("warn", "configuration", "a setting the tool does not know: policy.y")
    lines = render_text(Report(command="config check", config=HOST_CONFIG, checks=[item, item, other],
                               verdict="config check passed: 3 items need a look"), more=False).splitlines()
    assert lines[1:] == ["  ! configuration  a setting the tool does not know: policy.x (2 times)",
                         "  ! configuration  a setting the tool does not know: policy.y"]


# --------------------------------------------------------------------------- Hangul names (V2-16)

def test_a_hangul_table_name_in_a_status_keeps_76_cells_and_its_columns() -> None:
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {**copy.deepcopy(VERIFIED), "oldest_table": HANGUL,
                       "oldest_last_match_at": (NOW.replace(day=1) - (NOW - NOW.replace(hour=0))).isoformat()}
    cache["tables"]["listed"] = [
        {"table": HANGUL, "classification": "ok-with-warnings", "target": HANGUL, "reasons": [],
         "warnings": [f"{HANGUL}의 열 메모 (text) 는 비교되지 않습니다: 대상의 콜레이션이 다릅니다"]},
        {"table": "app.a", "classification": "infeasible", "target": None, "reasons": ["no key"], "warnings": []}]
    for verbose in (False, True):
        text = status_cmd.render(report(cache=cache), verbose=verbose)
        assert _wide(text) == [] and rendered_problems(text, strict_width=True, tolerate=()) == [], text
    lines = status_cmd.render(report(cache=cache), verbose=True).splitlines()
    named = [line for line in lines if line.startswith(f"    {HANGUL}") or line.startswith("    app.a ")]
    # A table with warnings only says how many (the hands-on re-test, Q-64), in the same column.
    assert [cells(line[:line.index(word)]) for line, word in zip(named, ("1 warning", "infeasible"))] == [36, 36]
    # A ✗ row of a Hangul name keeps 76 cells too (blocker_row counts cells).
    from .test_status import _installed as installed

    off = copy.deepcopy(CACHE)
    off["verify"] = {**copy.deepcopy(VERIFIED), "enabled": False, "verified": 44, "unverified": 1,
                     "unverified_tables": [HANGUL], "mismatching": 1, "mismatching_tables": [HANGUL]}
    text = status_cmd.render(installed(72, cache=off))
    assert _wide(text) == [] and rendered_problems(text, strict_width=True, tolerate=()) == [], text


def test_a_hangul_name_in_a_check_item_and_as_a_label_keeps_76_cells() -> None:
    items = [Check("fail", HANGUL, f"cannot be replicated: {HANGUL} has no primary key and no unique index that "
                   "replication can use as its key", "to replicate it, fix the target table",
                   (dfr("shell", "target", "--write"),), code="infeasible"),
             Check("warn", "tables", f"{HANGUL}, {HANGUL}2 and {HANGUL}3 keep a column DSQL does not have")]
    text = render_text(Report(command="check", config=HOST_CONFIG, checks=items,
                              verdict="check: replication would not start: 1 item blocks it"), more=False)
    assert _wide(text) == [] and rendered_problems(text, strict_width=True, tolerate=()) == [], text
    lines = text.splitlines()
    # The labels padded in cells: both texts start at the same cell column (19: 13 cells of label).
    [tables] = [line for line in lines if line.startswith("  ! tables")]
    assert cells(lines[1][:lines[1].index("cannot")]) == cells(tables[:tables.index(HANGUL)]) == 19


def test_a_hangul_name_in_an_init_item_keeps_76_cells() -> None:
    checks = Checklist()
    checks.add("warn", "character set", f"2 text columns of {HANGUL} are latin1 on the target: DSQL's UTF-8 "
               "values that latin1 lacks would not be written", "change them to utf8mb4")
    checks.add("ok", HANGUL, "mapped")
    text = checks.render()
    assert _wide(text) == [], text
    lines = text.splitlines()
    assert lines[-1] == f"  ✓ {padded(HANGUL, 13)}  mapped"
    report_text = render_text(Report(command="init", config=HOST_CONFIG, checks=list(checks.items),
                                     verdict="init passed: 1 item needs a look"), verbose=True)
    assert _wide(report_text) == [] and rendered_problems(report_text, strict_width=True, tolerate=()) == []


HANGUL_ERROR = ('duplicate key value violates unique constraint "주문_내역_주문번호_고객번호_상품번호_키" detail: '
                'Key (주문번호, 고객번호, 상품번호)=(1, 2, 3) already exists.')


def test_a_dead_letter_s_hangul_error_keeps_76_cells_and_its_three_lines() -> None:
    """V2-16 (the review of the visual style v2, F2): textwrap counted code points, so an error that
    quotes a Hangul constraint and its key columns took 101 columns on a line. The error stays at
    indent 7 and at most 3 lines, the last cut at a word with " …"; on ASCII as textwrap cut it."""
    from dsql_fallback_replicator.cli import admin_dlq

    from .test_admin_screens import NAMES, NOW as DLQ_NOW, letter

    for message in (HANGUL_ERROR, HANGUL_ERROR * 4):
        lines = admin_dlq.list_lines([letter(12, message=message)], {"pending": 1}, NAMES, status="pending",
                                     more=False, limit=50, frozen=False, verbose=False, now=DLQ_NOW)
        assert _wide("\n".join(lines)) == [], lines
        error = [line for line in lines[2:] if line.startswith("       ")]
        assert 2 <= len(error) <= 3 and all(cells(line) <= WIDTH for line in error)
    assert error[-1].endswith(" …")
    ascii_message = "value out of range for type integer, " * 9
    shown = admin_dlq._error_lines(" ".join(ascii_message.split()))
    assert shown == textwrap.wrap(" ".join(ascii_message.split()), 76, initial_indent=" " * 7,
                                  subsequent_indent=" " * 7, max_lines=3, placeholder=" …")


def test_the_other_host_wrappers_count_cells() -> None:
    """V2-16: every host wrapper counts cells (STYLE rule 16), the admin state previews, dfr shell's
    one line (it never wraps: a name too wide gives way, G12) and configure's lines too; on ASCII
    they wrap as textwrap did."""
    from types import SimpleNamespace

    from dsql_fallback_replicator.cli import admin_meta, configure_cmd, shell_cmd

    line = f"  this drops the replication state of 주문데이터베이스 on 고객관리서버 for {HANGUL} and the canary"
    shown = admin_meta._lines(line)
    assert len(shown) == 2 and all(cells(each) <= WIDTH for each in shown) and shown[1].startswith(" " * 4 + "a")
    name = "주문데이터베이스주문데이터"           # 69 code points as "the database …", 82 cells
    hangul = SimpleNamespace(clone_of=None, existing=name, host="x", noun=lambda: name)
    said = shell_cmd.target_line(hangul, shell_cmd.NOT_FROZEN)                  # type: ignore[arg-type]
    assert said == f"read-write on {name}: replication writes here too" and cells(said) <= WIDTH
    wrapped = configure_cmd._wrapped(f"{line.strip()} (getting started, Create the AWS resources)", "  1. ")
    assert all(cells(each) <= WIDTH for each in wrapped) and wrapped[-1].endswith("(getting started, Create the "
                                                                                  "AWS resources)")
    plain_line = "  " + "the replication state of the target and its records " * 3
    assert admin_meta._lines(plain_line) == textwrap.wrap(plain_line, 76, subsequent_indent=" " * 4,
                                                          break_long_words=False, break_on_hyphens=False)


# --------------------------------------------------------------------------- the title (V2-09)

def test_the_title_is_one_line_dim_for_the_host_s_own_configuration() -> None:
    assert title_lines("status", HOST_CONFIG) == ["dfr 0.1.0 status: /etc/dsql-fallback-replicator/config.yaml"]
    assert tags("\n".join(title_lines("status", HOST_CONFIG, color=True))) == \
        "<dim>dfr 0.1.0 status: /etc/dsql-fallback-replicator/config.yaml</dim>"
    assert title_lines("check", "/home/ssm-user/rehearsal.yaml", color=True) == \
        ["dfr 0.1.0 check: /home/ssm-user/rehearsal.yaml"]                # another file: plain
    long = "/home/ssm-user/" + "r" * 60 + ".yaml"
    assert title_lines("status", long) == ["dfr 0.1.0 status:", long]     # alone, whole
    assert title_lines(None, HOST_CONFIG) == ["dfr 0.1.0: /etc/dsql-fallback-replicator/config.yaml"]
    # The service's own status has no title, --verbose neither (G07); another file's has it.
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    assert status_cmd.render(report(cache=cache), verbose=True).splitlines()[0].startswith("READY  ")
    other = status_cmd.assemble(CFG, inputs_with(cache), config_label="/home/ssm-user/rehearsal.yaml", now=NOW)
    assert status_cmd.render(other).splitlines()[0] == title_lines("status", "/home/ssm-user/rehearsal.yaml")[0]


def test_dfr_verbose_names_the_configuration_s_files_relative_to_the_title() -> None:
    """The service's screen has no title (the 2026-12-18 redesign): its files are named relative
    to /etc/dsql-fallback-replicator; a rehearsal keeps its title, and its files relative to it."""
    answer = next_cmd.Next("running", "running: replication is on (since 03:06 UTC)", note="see how it is doing",
                           commands=(dfr("status"),))
    reads = {"configuration": f"{HOST_CONFIG} + /etc/dsql-fallback-replicator/config.d/90-local.yaml"}
    lines = next_cmd.render(answer, config_path=HOST_CONFIG, service=True, verbose=True, reads=reads).splitlines()
    assert lines[0] == "running: replication is on (since 03:06 UTC)"
    assert "  configuration  config.yaml + config.d/90-local.yaml" in lines
    rehearsal = "/home/ssm-user/rehearsal/config.yaml"
    reads = {"configuration": f"{rehearsal} + /home/ssm-user/rehearsal/config.d/90-local.yaml"}
    lines = next_cmd.render(answer, config_path=rehearsal, service=False, verbose=True, reads=reads).splitlines()
    assert lines[0] == "dfr 0.1.0: /home/ssm-user/rehearsal/config.yaml"
    assert "  configuration  config.yaml + config.d/90-local.yaml" in lines


# --------------------------------------------------------------------------- the watch (V2-07, V2-14)

class _Once:
    state_dir = None
    aws = None


def _watch(result: Any, *, room: Any = None, **kwargs: Any) -> str:
    out = io.StringIO()
    original = status_cmd._once
    status_cmd._once = lambda *args, **options: result
    try:
        status_cmd.run_status(CFG, _Once(), config_label=LABEL, out=out, watch=5.0, sleep=lambda seconds: None,
                              iterations=2, now=lambda: NOW, room=room, **kwargs)  # type: ignore[arg-type]
    finally:
        status_cmd._once = original
    return out.getvalue()


def test_the_watch_keeps_its_label_column_and_redraws_in_place() -> None:
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    result = report(cache=cache, holds=3, dlq_pending=1)
    drawn = _watch(result, clear_screen=True, room=lambda: (40, 80))
    frames = drawn.split(status_cmd.HOME)[1:]
    assert len(frames) == 2 and drawn.startswith(status_cmd.HOME) and "\x1b[2J" not in drawn
    lines = frames[0].split("\n")
    assert all(line.startswith(status_cmd.ERASE_LINE) for line in lines[:-1]) and lines[-1] == status_cmd.ERASE_DOWN
    shown = [line.removeprefix(status_cmd.ERASE_LINE) for line in lines[:-1]]
    # The screen, one blank line, the footer (G07-status-watch-degraded).
    assert shown == ["DEGRADED  3 records wait on a UNIQUE conflict", "  ✗ 1 dead-letter record is pending", "",
                     "next: [host] see the holds:", "    dfr status --verbose", "",
                     "  read 14:32:10 UTC · refreshes every 5s · Ctrl-C to exit"]


class _Terminal(io.StringIO):
    """A screen ``status_cmd.screen_rows`` can measure (``os.get_terminal_size`` monkeypatched),
    that keeps each write."""

    def __init__(self) -> None:
        super().__init__()
        self.writes: list[str] = []

    def fileno(self) -> int:
        return 99

    def write(self, text: str) -> int:
        self.writes.append(text)
        return super().write(text)


def _watched(out: _Terminal, result: Any, **kwargs: Any) -> list[str]:
    original = status_cmd._once
    status_cmd._once = lambda *args, **options: result
    try:
        status_cmd.run_status(CFG, _Once(), config_label=LABEL, out=out, watch=5.0,  # type: ignore[arg-type]
                              sleep=lambda seconds: None, iterations=2, now=lambda: NOW, **kwargs)
    finally:
        status_cmd._once = original
    return out.writes


def test_the_first_frame_scrolls_the_screen_up_before_it_goes_home(monkeypatch: pytest.MonkeyPatch) -> None:
    """The hands-on re-test, P-8: the first frame went home and drew over the prompt and the output
    above it, so that the ``dfr status --watch`` just typed was gone. It first writes a newline
    for each of the terminal's rows, which scroll the screen into the scrollback; the next frames
    go home as before (V2-14). TERM=dumb's appended frames and a pipe get none."""
    monkeypatch.setattr(status_cmd.os, "get_terminal_size", lambda fd: os.terminal_size((80, 24)))
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    result = report(cache=cache)
    writes = _watched(_Terminal(), result, clear_screen=True, room=lambda: (40, 80))
    assert len(writes) == 2
    assert writes[0].startswith("\n" * 24 + status_cmd.HOME) and writes[1].startswith(status_cmd.HOME)
    dumb = _watched(_Terminal(), result, appended=True)
    assert dumb[0].startswith("READY") and not any(text.startswith("\n" * 2) for text in dumb)
    assert status_cmd.screen_rows(_Terminal()) == 24 and status_cmd.screen_rows(io.StringIO()) == 0


def test_a_watch_ends_with_the_verification_sentence_not_a_command_to_watch() -> None:
    """The hands-on re-test, Q-57: a watch with tables not verified said ``next: …; to
    follow it:`` / ``dfr status --watch``, the watch it is in. The watch is the wait: line 1 says
    the round's progress and no next: follows (G07-status-watch-ready-unverified). Not in a watch,
    the wait is next:; with verification off, verify."""
    cache = copy.deepcopy(CACHE)
    cache["verify"] = {**copy.deepcopy(ROUND), "round_eta_seconds": 7_512}
    result = _installed(2, cache=cache)
    framed = status_cmd.render(result, watch=True)
    assert framed.splitlines() == ["DEGRADED  not ready to roll back yet: comparing tables (3 of 46 done)"]
    verbose = status_cmd.render(result, watch=True, verbose=True)
    assert "next:" not in verbose and "dfr status --watch" not in verbose
    assert status_cmd.render(result).splitlines()[-1] == "    dfr status --wait"         # not a watch
    off = copy.deepcopy(cache)
    off["verify"].update(enabled=False)
    framed_off = status_cmd.render(_installed(2, cache=off), watch=True)
    assert framed_off.splitlines()[-3:] == [
        "", "next: [host] verify them while DSQL is up (verification is off):", "    dfr verify"]
    assert rendered_problems(framed_off, strict_width=True, tolerate=()) == []


def test_the_watch_frame_fits_the_terminal_s_rows() -> None:
    """A frame loses ✗ rows from its end to fit the terminal's rows; line 1 and next: stay. A
    narrow terminal counts the rows a wrapped line takes."""
    cache = copy.deepcopy(CACHE)
    cache["stream"]["status"] = "IMPAIRED"
    cache["lag"]["canary_seconds"] = 30.0
    cache["tables"]["unmapped_new"] = 1
    cache["invariants"]["lww_skip_ratio_anomaly"] = True
    result = report(cache=cache, holds=1, dlq_pending=1)

    def frame(room: tuple[int, int]) -> list[str]:
        drawn = _watch(result, clear_screen=True, room=lambda: room)
        return [line.removeprefix(status_cmd.ERASE_LINE) for line in drawn.split(status_cmd.HOME)[1].split("\n")[:-1]]

    full, small, narrow = frame((40, 80)), frame((6, 80)), frame((8, 40))
    assert sum(line.startswith("  ✗ ") for line in full) == 5
    for screen, room in ((small, (6, 80)), (narrow, (8, 40))):
        body = screen[:-2]                      # without the blank line and the footer
        assert rows(body, room[1]) <= room[0] and body[0].startswith("DEGRADED  ")
        assert body[-2:] == full[-4:-2]         # next: and its command stay
    assert sum(line.startswith("  ✗ ") for line in small) == 2
    assert sum(line.startswith("  ✗ ") for line in narrow) == 1


def test_under_term_dumb_the_watch_appends_each_frame_after_one_blank_line() -> None:
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    result = report(cache=cache)
    appended = _watch(result, appended=True)
    assert "\x1b[" not in appended
    footer = "  read 14:32:10 UTC · refreshes every 5s · Ctrl-C to exit"
    frame = status_cmd.render(result, watch=True) + "\n\n" + footer + "\n"       # a blank line before the footer
    assert appended == frame + "\n" + frame
    piped = _watch(result)
    assert piped == 2 * (status_cmd.render(result, watch=True) + "\n")       # a pipe: as it always was


def _watch_config(tmp_path: Any, touch: Any, **kwargs: Any) -> list[list[str]]:
    """Three frames of a watch on a configuration in ``tmp_path``; ``touch(index)`` runs in the
    sleep after frame ``index``. The frames' lines, the control sequences taken off."""
    path = tmp_path / "config.yaml"
    path.write_text("x: 1\n")
    (tmp_path / "config.d").mkdir(exist_ok=True)
    started = NOW.timestamp() - 3600
    for item in (path, tmp_path / "config.d"):
        os.utime(item, (started, started))
    out, slept = io.StringIO(), []

    def sleep(seconds: float) -> None:
        touch(path, len(slept))
        slept.append(seconds)

    original = status_cmd._once
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    status_cmd._once = lambda *args, **options: report(cache=cache)
    try:
        status_cmd.run_status(CFG, _Once(), config_label=str(path), out=out, watch=5.0, sleep=sleep,  # type: ignore[arg-type]
                              iterations=3, now=lambda: NOW, **kwargs)
    finally:
        status_cmd._once = original
    drawn = out.getvalue()
    if kwargs.get("clear_screen"):
        return [[line.removeprefix(status_cmd.ERASE_LINE) for line in frame.split("\n")[:-1]]
                for frame in drawn.split(status_cmd.HOME)[1:]]
    return [frame.split("\n") for frame in drawn.split("\n\n")]


CHANGED = "  ! the configuration changed at 14:31 UTC: run it again to read it"
FOOTER = "  read 14:32:10 UTC · refreshes every 5s · Ctrl-C to exit"


def test_the_watch_says_once_the_configuration_changed_and_keeps_saying_it(tmp_path: Any) -> None:
    def touch(path: Any, index: int) -> None:
        if index == 0:                                      # a drop-in written after the first frame
            (path.parent / "config.d" / "90-local.yaml").write_text("y: 2\n")
            changed = NOW.timestamp() - 50
            for item in (path.parent / "config.d" / "90-local.yaml", path.parent / "config.d"):
                os.utime(item, (changed, changed))

    frames = _watch_config(tmp_path, touch, clear_screen=True, room=lambda: (40, 80))
    assert len(frames) == 3 and CHANGED not in frames[0] and frames[0][-1] == FOOTER
    for frame in frames[1:]:                                # sticky: the watch still reads the old one
        assert frame[-2:] == [CHANGED, FOOTER] and frame[:-2] == frames[0][:-1]


def test_the_configuration_s_line_takes_a_row_from_the_frame(tmp_path: Any) -> None:
    def touch(path: Any, index: int) -> None:
        if index == 0:
            changed = NOW.timestamp() - 50
            os.utime(path, (changed, changed))

    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    rooms: list[Any] = []
    original = status_cmd.render

    def render(*args: Any, **kwargs: Any) -> str:
        rooms.append(kwargs.get("room"))
        return original(*args, **kwargs)

    status_cmd.render = render                              # type: ignore[assignment]
    try:
        frames = _watch_config(tmp_path, touch, clear_screen=True, room=lambda: (8, 80))
    finally:
        status_cmd.render = original                        # type: ignore[assignment]
    assert rooms == [(8, 80), (7, 80), (7, 80)]
    assert frames[1][-2:] == [CHANGED, FOOTER] and len(frames[1]) <= 7 + 2


def test_the_configuration_s_line_is_only_in_a_framed_watch(tmp_path: Any) -> None:
    def touch(path: Any, index: int) -> None:
        changed = NOW.timestamp() - 50 + index
        os.utime(path, (changed, changed))

    appended = "\n".join("\n".join(frame) for frame in _watch_config(tmp_path, touch, appended=True))
    frames = appended.split(FOOTER)
    assert CHANGED not in frames[0] and frames[1].endswith(CHANGED + "\n")
    piped = _watch_config(tmp_path, touch)                  # a pipe: as it always was
    assert not any(line.startswith("  ! the configuration") for frame in piped for line in frame)
    shown = _watch_config(tmp_path, touch, clear_screen=True, color=True, room=lambda: (40, 80))
    # A ! row: yellow on its whole line (decision C of 2026-12-20).
    assert shown[1][-2] == "  \x1b[33m! the configuration changed at 14:31 UTC: run it again to read it\x1b[0m"


def test_a_configuration_changed_another_day_says_its_date(tmp_path: Any) -> None:
    (tmp_path / "config.yaml").write_text("x: 1\n")
    stamps = status_cmd.config_stamps(str(tmp_path / "config.yaml"), {})
    assert list(stamps) == [str(tmp_path / "config.yaml"), str(tmp_path / "config.d")]
    assert stamps[str(tmp_path / "config.d")] is None
    yesterday = {"a": NOW.timestamp() - 86400}
    assert status_cmd.config_changed_line(yesterday, NOW) == \
        "  ! the configuration changed on 2026-10-31 14:32 UTC: run it again to read it"


def test_the_watch_s_stamps_take_the_environment_file_it_read(tmp_path: Any) -> None:
    """A-C4 of batch A's review: the environment file DFR_ENV_FILE names (the wrapper's) is a
    configuration layer the watch keeps too, so a change to it is said as a drop-in's is; a file
    named but not there is None, as a missing drop-in directory is; none named, none stat'ed."""
    (tmp_path / "config.yaml").write_text("x: 1\n")
    env = tmp_path / "env"
    env.write_text("DFR_TARGET_PASSWORD=x\n")
    for path in (tmp_path / "config.yaml", env):
        os.utime(path, (NOW.timestamp() - 3600, NOW.timestamp() - 3600))
    environ = {envfile.ENV_FILE_ENV: str(env)}
    started = status_cmd.config_stamps(str(tmp_path / "config.yaml"), environ)
    assert list(started) == [str(tmp_path / "config.yaml"), str(tmp_path / "config.d"), str(env)]
    os.utime(env, (NOW.timestamp(), NOW.timestamp()))
    now = status_cmd.config_stamps(str(tmp_path / "config.yaml"), environ)
    assert now != started and now[str(env)] == NOW.timestamp()
    assert status_cmd.config_changed_line(now, NOW) == \
        "  ! the configuration changed at 14:32 UTC: run it again to read it"
    env.unlink()
    assert status_cmd.config_stamps(str(tmp_path / "config.yaml"), environ)[str(env)] is None


def test_start_s_stages_are_the_live_line_on_a_real_terminal() -> None:
    """G06-start-first-progress: each stage is the live line's text on a real terminal, taken away
    before the screen goes on; the steps' ✓ lines are the record's, not the screen's."""
    primary, secondary = os.openpty()
    try:
        with os.fdopen(secondary, "w", encoding="utf-8", closefd=True) as tty:
            flow = SimpleNamespace(show_progress=True, err=tty, err_color=False, step=None,
                                   live=start_cmd.live.Live(tty, interval=3600.0))
            start_cmd._Start.progress(flow, "checking the clone and DSQL…")     # type: ignore[arg-type]
            assert flow.step == "checking the clone and DSQL…" and flow.live.what == "checking the clone and DSQL"
            start_cmd._Start.progress(flow, "checking that recent changes convert…")   # type: ignore[arg-type]
            assert flow.live.what == "checking that recent changes convert"
            start_cmd._Start.quiet(flow)                                        # type: ignore[arg-type]
            tty.flush()
            written = os.read(primary, 4096).decode("utf-8")
    finally:
        os.close(primary)
    assert "…" not in written and "  ◌ checking the clone and DSQL, 0s" in written
    assert "  ◌ checking that recent changes convert, 0s" in written and "✓" not in written
    assert written.endswith(start_cmd.live.CLEAR)                  # taken away: nothing stays on the screen
    # A stand-in terminal (the tests') shows nothing: there is no live line there.
    lines = io.StringIO()
    flow = SimpleNamespace(show_progress=True, err=lines, err_color=False, step=None, live=None)
    start_cmd._Start.progress(flow, "checking the clone and DSQL…")             # type: ignore[arg-type]
    assert lines.getvalue() == "" and flow.step == "checking the clone and DSQL…"


def test_the_live_line_never_reaches_the_activity_log() -> None:
    """activity_log_verbose keeps a write command's screen through a Tee, which says isatty() and
    fileno() of its terminal: the live line writes past it, to the terminal, so no repaint (dfr
    start's "starting, 3s" while systemd starts run, one a second) becomes a line of the log (the
    review of the visual style v2, SAFE-2). The steps' lines are the record's own (G06)."""
    from dsql_fallback_replicator import activity

    primary, secondary = os.openpty()
    kept: list[str] = []
    ticks = iter(range(100))
    try:
        with os.fdopen(secondary, "w", encoding="utf-8", closefd=True) as tty:
            tee = activity.Tee(tty, kept)
            line = start_cmd.live.Live(tee, interval=3600.0, clock=lambda: float(next(ticks)))
            assert line.stream is tty
            flow = SimpleNamespace(show_progress=True, err=tee, err_color=False, step=None, live=line)
            start_cmd._Start.progress(flow, "starting…")                    # type: ignore[arg-type]
            for _ in range(3):
                line._draw()                                                # the second's ticks
            start_cmd._Start.quiet(flow)                                    # type: ignore[arg-type]
            tee.write("done: replication is on\n")                         # the screen after it
            tty.flush()
            written = os.read(primary, 4096).decode("utf-8")
    finally:
        os.close(primary)
    assert "  ◌ starting, 3s" in written
    assert "".join(kept) == "done: replication is on\n" and "◌" not in "".join(kept)
    assert activity.output_lines("".join(kept)) == f"{activity.OUTPUT_PREFIX}done: replication is on\n"


@pytest.mark.parametrize("width", [76])
def test_every_new_layout_line_is_within_76_cells(width: int) -> None:
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    for result in (report(cache=cache, holds=3, dlq_pending=1), report(alive=False, sentinel=True), report()):
        for verbose in (False, True):
            assert _wide(status_cmd.render(result, verbose=verbose, watch=True)) == []


def inputs_with(cache: Any) -> Any:
    from .test_status import inputs

    return inputs(cache=cache)
