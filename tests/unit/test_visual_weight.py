# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Color and weight on the host (P1 of the 2026-12-09 visual style v2; STYLE rule 15): the plain
text is unchanged, and only these carry paint.

- V2-01, V2-02: a headline or a verdict paints its lead alone, in its outcome's role: ok green,
  look yellow (never bold), fail bold red, planned (not yet, a preview before a question, a
  decline, finished as planned) bold with no hue. An ok word on a screen that shows a ``!`` or
  ``✗`` takes the look hue. status's verdict word follows the same table; the marks keep theirs.
- V2-09, V2-11: guide citations, the whole ``More:`` line, the watch footer and ``detail:`` dim.
- V2-13: the word to type bold, and nothing else of the question.
- V2-17: no color under ``TERM=dumb`` (exactly ``dumb``), and no cursor movement there either
  (``output.cursor_ok``: the live line and the watch's redraw).

The mockups' tags stand for the codes (``<bold>`` 1, ``<dim>`` 2, ``<green>`` 32, ``<yellow>`` 33,
``<red>`` 31, ``<bold-red>`` 1;31, ``<bold-cyan>`` 1;36, ``<bold-magenta>`` 1;35).
"""

from __future__ import annotations

import copy
import io
import os
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator import host_state
from dsql_fallback_replicator.cli import check_cmd, live, live_line, next_cmd, service_cmd, status_cmd
from dsql_fallback_replicator.cli.output import (
    ROLE_COLORS,
    SGR,
    WIDTH,
    cited,
    color_enabled,
    cursor_ok,
    format_error,
    lead,
    plain,
    quiet,
)
from dsql_fallback_replicator.cli.prompt import Ask, preview_then_ask
from dsql_fallback_replicator.cli.report import Report, question_lines, render_text
from dsql_fallback_replicator.config.layers import ConfigMissing
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.meta.lease import LeaseState
from dsql_fallback_replicator.runnable import HOST_CONFIG, Command, dfr
from dsql_fallback_replicator.supervisor.health import Verdict

from .test_status import CACHE, CFG, LABEL, NOTIFIED, NOW, ROUND, VERIFIED, inputs, report

_TAGS = {"1": "bold", "2": "dim", "31": "red", "32": "green", "33": "yellow", "36": "cyan", "1;31": "bold-red",
         "1;34": "bold-blue", "1;35": "bold-magenta", "1;36": "bold-cyan"}


def tags(text: str) -> str:
    """``text`` with its SGR spans as the mockups' tags: ``<bold>yes</bold>``. A span that nests,
    or one left open at a line's end, fails the test (spans never nest and never cross a line)."""
    shown, open_tag = [], None
    for line in text.split("\n"):
        pos, out = 0, []
        for found in SGR.finditer(line):
            out.append(line[pos:found.start()])
            code = found.group(0)[2:-1]
            if code in ("0", ""):
                assert open_tag is not None, line
                out.append(f"</{open_tag}>")
                open_tag = None
            else:
                assert open_tag is None, f"nested span in {line!r}"
                open_tag = _TAGS[code]
                out.append(f"<{open_tag}>")
            pos = found.end()
        assert open_tag is None, f"a span crosses the end of {line!r}"
        shown.append("".join(out) + line[pos:])
    return "\n".join(shown)


# --------------------------------------------------------------------------- the outcome table (V2-02)

def test_the_roles_have_one_paint_each_and_ok_and_look_are_never_bold() -> None:
    assert ROLE_COLORS == {"ok": "green", "look": "yellow", "fail": "bold red", "planned": "bold"}


@pytest.mark.parametrize(("line", "shown"), [
    ("init passed", "init <green>passed</green>"),
    ("init failed: 2 items block it", "init <bold-red>failed</bold-red>: 2 items block it"),
    ("init would pass; dfr start would start replication",
     "init <bold>would pass</bold>; dfr start would start replication"),
    ("init cannot run yet: no clone yet", "init <bold>cannot run yet</bold>: no clone yet"),
    ("check: replication would not start yet: no clone yet",
     "check: <bold>replication would not start yet</bold>: no clone yet"),
    ("check: replication would not start: it is frozen by rollback",
     "check: <bold-red>replication would not start</bold-red>: it is frozen by rollback"),
    ("check: replication would start; init's checks pass",
     "check: <green>replication would start</green>; init's checks pass"),
    # Exit 3 where replication is judged has no subject (report.cannot_tell): still a failure.
    ("check: cannot tell: the target does not answer",
     "check: <bold-red>cannot tell</bold-red>: the target does not answer"),
    ("cannot tell: the target does not answer", "<bold-red>cannot tell:</bold-red> the target does not answer"),
    # run --check's own verdicts, and a rehearsal's foreground start (run_cmd.foreground_question).
    ("replication would not start: 1 item blocks it",
     "replication <bold-red>would not start</bold-red>: 1 item blocks it"),
    ("replication would start: the replicator reads from its checkpoints and writes to app-fallback",
     "replication <green>would start</green>: the replicator reads from its checkpoints and writes to app-fallback"),
    # An earlier version's verdict, in its records and its child's document: run stays a subject.
    ("check: run would start; init's checks pass", "check: <green>run would start</green>; init's checks pass"),
    ("error: it broke", "<bold-red>error:</bold-red> it broke"),
    ("not yet: no clone (it is made on the cut over day)",
     "<bold>not yet:</bold> no clone (it is made on the cut over day)"),
    ("taken down: both parts are done", "<bold>taken down:</bold> both parts are done"),
    # The no-clone refusal (host_state.NO_TARGET) is a not-yet state: its lead is a plan's.
    ("no clone yet: no target to connect to", "<bold>no clone yet:</bold> no target to connect to"),
    ("started: replication is on (pid 41234, since 05:12 UTC)",
     "<green>started:</green> replication is on (pid 41234, since 05:12 UTC)"),
    ("not started: 1 item blocks it (nothing changed)",
     "<bold-red>not started:</bold-red> 1 item blocks it (nothing changed)"),
    ("not started yet: no clone yet (nothing changed)", "<bold>not started yet:</bold> no clone yet (nothing changed)"),
    ("nothing changed: yes was not typed", "<bold>nothing changed:</bold> yes was not typed"),
    ("dry run: nothing changed; init would pass", "<bold>dry run:</bold> nothing changed; init would pass"),
    ("rollback would refuse: 2 checks fail", "rollback <bold-red>would refuse</bold-red>: 2 checks fail"),
    ("rollback already complete at 09:00 UTC: nothing changed",
     "rollback <bold>already complete</bold> at 09:00 UTC: nothing changed"),
    ("resync done: 3 tables", "resync <green>done</green>: 3 tables"),
    ("would change app.x:", "<bold>would change</bold> app.x:"),
    ("host part stopped at the drop: nothing else changed",
     "host part <bold-red>stopped</bold-red> at the drop: nothing else changed"),
    # A frozen init in check's words for the state (V2-01; the review of the visual style v2, F3).
    ("init: replication would not start: it is frozen by rollback",
     "init: <bold-red>replication would not start</bold-red>: it is frozen by rollback"),
    # The refresh's preview is a plan (V2-13; the review's F4).
    ("mapping refresh would cache the catalogs: nothing changed since they were cached",
     "mapping refresh <bold>would cache</bold> the catalogs: nothing changed since they were cached"),
    # The dry runs' outcomes (the review's F2): run's sample and the rollback's rehearsal.
    ("dry run passed; 1,204 records of 12 tables converted", "dry run <green>passed</green>; 1,204 records of 12 "
     "tables converted"),
    ("dry run failed: 3 records did not convert", "dry run <bold-red>failed</bold-red>: 3 records did not convert"),
    ("dry run cannot tell: cannot read Kinesis stream dfr-cdc",
     "dry run <bold-red>cannot tell</bold-red>: cannot read Kinesis stream dfr-cdc"),
    ("dry run cannot run yet: no clone yet; nothing was read or written",
     "dry run <bold>cannot run yet</bold>: no clone yet; nothing was read or written"),
    ("dry run recorded: rollback would refuse: 1 check fails (checks took 4s);",
     "dry run recorded: <bold-red>rollback would refuse</bold-red>: 1 check fails (checks took 4s);"),
    ("dry run recorded: rollback would proceed (checks took 4s); nothing changed on the target",
     "dry run recorded: <bold>rollback would proceed</bold> (checks took 4s); nothing changed on the target"),
])
def test_only_the_lead_or_the_outcome_phrase_is_painted(line: str, shown: str) -> None:
    painted = lead(line, color=True)
    assert tags(painted) == shown
    assert plain(painted) == line and lead(line, color=False) == line


@pytest.mark.parametrize("line", [
    "replication started earlier and is stopped now",             # a sentence, no verdict's subject
    # A state's outcome that is no plan (output._PLAN_SUBJECTS): teardown's step words, a sentence.
    "replication stopped, and kept off at boot",
    "replication stopped (not restarted)",
    "what init would change changed since it was shown; nothing was written",
    "start: the target is not prepared yet: init prepares it first",
    "replication is running (pid 41234, since 05:12 UTC)",
    "init: DSQL could not be checked; replication does not need it",    # init: and no outcome phrase
    "mapping refresh: 1 table changed; the replicator reads it when it starts",     # no outcome word
])
def test_a_line_without_a_lead_stays_plain(line: str) -> None:
    assert lead(line, color=True) == line


def test_an_ok_word_takes_the_look_hue_beside_a_mark_and_a_preview_is_a_plan() -> None:
    assert tags(lead("started: replication is on", color=True, look=True)) == \
        "<yellow>started:</yellow> replication is on"
    assert tags(lead("start: replication would start", color=True, preview=True)) == \
        "start: <bold>replication would start</bold>"
    # A preview is never green, and a failure stays a failure.
    assert tags(lead("init failed: 1 item blocks it", color=True, preview=True, look=True)) == \
        "init <bold-red>failed</bold-red>: 1 item blocks it"
    # Only the lead's own line: a headline's further lines and a painted line stay as they are.
    painted = lead("init passed", color=True)
    assert lead(painted, color=True) == painted
    assert lead("started: x", color=True, phrases=False) != "started: x"
    assert lead("init passed", color=True, phrases=False) == "init passed"


# --------------------------------------------------------------------------- status (V2-02, V2-11)

def _first(result: Any) -> str:
    return tags(status_cmd.render(result, color=True).splitlines()[0])


def _verified() -> dict[str, Any]:
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    return cache


def test_status_paints_its_verdict_word_by_the_state() -> None:
    ready = report(cache=_verified(), cfg=NOTIFIED)
    assert _first(ready) == "<green>READY</green>  replication is current; every table matches DSQL"
    unverified = report(cfg=NOTIFIED, cache={**CACHE, "verify": ROUND})      # a first round: planned, no hue
    assert _first(unverified) == "<bold>DEGRADED</bold>  not ready to roll back yet: comparing tables (3 of 46 done)"
    off = report(cfg=NOTIFIED, cache={**CACHE, "verify": {**ROUND, "enabled": False}})      # nothing compares them
    assert _first(off) == "<yellow>DEGRADED</yellow>  43 of 46 tables not verified yet"
    broken = report(cache=_verified(), cfg=NOTIFIED, alive=False)
    assert broken.assessment.verdict is Verdict.BROKEN
    assert _first(broken).startswith("<bold-red>BROKEN</bold-red>  ")
    completed = report(frozen=True)
    assert _first(completed).startswith("<bold>FROZEN</bold>  rollback completed at ")
    unfinished = report(frozen=True, applied=(NOW - timedelta(minutes=1), None))
    assert _first(unfinished).startswith("<bold-red>FROZEN</bold-red>  rollback not finished")
    for result in (ready, unverified, off, broken, completed, unfinished):
        assert plain(status_cmd.render(result, color=True)) == status_cmd.render(result)


def test_degraded_is_yellow_and_bold_while_run_is_starting_and_the_marks_keep_their_colors() -> None:
    degraded = report(cache=_verified(), cfg=NOTIFIED, holds=3, dlq_pending=1)
    lines = tags(status_cmd.render(degraded, color=True)).splitlines()
    assert lines[0].startswith("<yellow>DEGRADED</yellow>  ")
    assert lines[1] == "  <red>✗</red> 1 dead-letter record is pending"            # no [code] (decision 1)
    assert lines[-2:] == ["<bold-cyan>next:</bold-cyan> <bold-blue>[host]</bold-blue> see the holds:",
                          "    <bold>dfr status --verbose</bold>"]
    fresh = LeaseState("i-0abc:4123:1", "i-0abc", NOW - timedelta(seconds=20), NOW - timedelta(seconds=2), 2.0, 60,
                       100, None, None, None)
    starting = status_cmd.assemble(NOTIFIED, replace(inputs(cache=None), lease=fresh), config_label=LABEL, now=NOW)
    assert starting.assessment.codes == ("starting",)
    assert _first(starting) == "<bold>DEGRADED</bold>  replication is starting"
    # A FROZEN item's ✗ (a rollback not finished; ■ is gone, V2-06) and a BROKEN item's ✗ stay plain
    # red (31), never the verdict's bold red; what the freeze left is a ! row, yellow on its whole
    # line (decision C of 2026-12-20).
    frozen = tags(status_cmd.render(report(frozen=True, applied=(NOW - timedelta(minutes=1), None)), color=True))
    assert "  <red>✗</red> rollback" in frozen and "<bold-red>✗" not in frozen and "■" not in frozen
    left = tags(status_cmd.render(report(frozen=True, holds=1), color=True))
    assert "  <yellow>! left at the freeze: 1 hold" in left
    sentinel = tags(status_cmd.render(report(cache=_verified(), cfg=NOTIFIED, alive=False, sentinel=True), color=True))
    assert "  <red>✗</red> " in sentinel


def test_the_not_yet_status_is_bold_and_the_unreachable_target_bold_red() -> None:
    missing = host_state.NoClone(host_state.NO_TARGET, why=host_state.NO_CLONE_WHY, action=host_state.NO_CLONE_ACTION,
                                 commands=(Command("cd ~/dfr-setup && ./dfr-run clone", "admin shell"),))
    shown = tags(status_cmd.render_not_yet(missing, config_label=HOST_CONFIG, color=True))
    assert shown.splitlines()[0] == f"<bold>UNAVAILABLE</bold>  {host_state.NO_CLONE_STATE}"     # G05-status-no-clone
    assert "getting started" not in shown                                 # no citation (the 2026-12-18 redesign)
    assert plain(status_cmd.render_not_yet(missing, config_label=HOST_CONFIG, color=True)) == \
        status_cmd.render_not_yet(missing, config_label=HOST_CONFIG)
    from dsql_fallback_replicator.errors import TargetUnavailable

    out = status_cmd.render_unavailable(TargetUnavailable("cannot connect", why="connection refused"),
                                        config_label=HOST_CONFIG, now=NOW, copy=None, unit=None, color=True)
    assert tags(out).splitlines()[0] == "<bold-red>UNAVAILABLE</bold-red>  the target does not answer"
    assert tags(out).splitlines()[1] == "  <red>✗</red> cannot connect: connection refused (14:32 UTC)"
    assert tags(out).splitlines()[-1] == "    <bold>dfr logs --errors</bold>"


def test_the_watch_footer_is_one_dim_span() -> None:
    shown = io.StringIO()
    status_cmd.run_status(CFG, _Services(), config_label=LABEL, out=shown, watch=5.0, color=True, clear_screen=True,
                          sleep=lambda seconds: None, iterations=1, now=lambda: NOW)
    # The redraw's own codes (V2-14: ESC[H, ESC[K per line, ESC[J at the end) are not part of the footer.
    frame = shown.getvalue()
    for code in (status_cmd.HOME, status_cmd.ERASE_LINE, status_cmd.ERASE_DOWN):
        frame = frame.replace(code, "")
    assert tags(frame).splitlines()[-1] == "  <dim>read 14:32:10 UTC · refreshes every 5s · Ctrl-C to exit</dim>"


class _Services:
    """status's services with a target that does not answer: the unavailable screen, enough for
    the watch's footer."""

    state_dir = None
    aws = None

    def open_target(self, cfg: Any) -> Any:
        from dsql_fallback_replicator.errors import TargetUnavailable

        raise TargetUnavailable("cannot connect", why="connection refused")


# --------------------------------------------------------------------------- check, init, errors (V2-01)

def test_check_s_not_yet_screen_paints_its_outcome_bold_and_its_pointers_dim() -> None:
    """The mockup ``dfr check: not yet, no clone`` (mockup 10), as the 2026-12-18 redesign draws it
    (G02-no-clone): the ``not yet:`` lead bold (a planned state, no hue), no row (the lone "not
    yet" item's step is lifted to next:, P3, V2-10 b), next: bold cyan and its tag bold magenta,
    the label plain (the precondition, no citation), the command bold. The item and its dim code
    are in the full rendering (--verbose)."""
    missing = host_state.NoClone(host_state.NO_TARGET, why=host_state.NO_CLONE_WHY, action=host_state.NO_CLONE_ACTION,
                                 commands=(Command("cd ~/dfr-setup && ./dfr-run clone", "admin shell"),))
    screen = check_cmd._no_clone_report(CFG, HOST_CONFIG, missing)
    shown = tags(render_text(screen, color=True))
    lines = shown.splitlines()
    assert lines[0] == "<bold>not yet:</bold> no clone until the cut over day"
    assert "[no_clone]" not in shown and "✗" not in shown
    assert tags(render_text(screen, verbose=True, color=True)).splitlines()[2].endswith("<dim>[no_clone]</dim>")
    assert lines[1:] == [
        "",
        "<bold-cyan>next:</bold-cyan> <bold-magenta>[admin shell]</bold-magenta> once the migration's replication "
        "has stopped:",
        "    <bold>cd ~/dfr-setup && ./dfr-run clone</bold>"]
    assert "<dim>" not in shown and "getting started" not in shown          # no citation on the screen
    assert plain(render_text(screen, color=True)) == render_text(screen)


def test_an_error_s_label_is_bold_red_and_a_not_yet_bold() -> None:
    err = ReplicatorError("this host may not read the target's secret",
                          why="role dfr-host lacks secretsmanager:GetSecretValue",
                          detail="An error occurred (AccessDeniedException) when calling the GetSecretValue operation",
                          action="the clone's script gives the host's role this permission: run it again (getting "
                                 "started, Create the clone)",
                          commands=(Command("cd ~/dfr-setup && ./dfr-run clone", "admin shell"),))
    shown = tags(format_error(err, color=True, verbose=True))
    assert shown.splitlines()[0] == "<bold-red>error:</bold-red> this host may not read the target's secret"
    assert "  why: role dfr-host lacks" in shown                          # why: plain
    assert "  <dim>detail:</dim> An error occurred" in shown
    assert "<dim>(getting started, Create the clone)</dim>:" in shown
    assert plain(format_error(err, color=True, verbose=True)) == format_error(err, verbose=True)
    yet = host_state.NotYet("not yet: the clone is configured; replication has not started")
    assert tags(format_error(yet, color=True)).splitlines()[0] == \
        "<bold>not yet:</bold> the clone is configured; replication has not started"
    fresh = ConfigMissing(Path(HOST_CONFIG))
    assert tags(format_error(fresh, color=True)).splitlines()[0].startswith("<bold>no configuration yet:</bold> ")


def test_dfr_alone_paints_only_a_state_s_lead() -> None:
    """Line 1's lead is the state's weight (output.state_line); the rest of the line and the
    commands' words keep theirs (the 2026-12-18 redesign); a ! row is yellow on its whole line
    (decision C of 2026-12-20)."""
    answer = next_cmd.Next("taken_down", next_cmd.TAKEN_DOWN, note="nothing is left for the tool to do", closed=True)
    painted = next_cmd.render(answer, config_path=HOST_CONFIG, service=True, verbose=False, reads={}, color=True)
    assert plain(painted) == "done: the fallback is taken down"                                # V2-10 a
    assert tags(painted) == "<green>done:</green> the fallback is taken down"                  # the lead alone
    left = next_cmd.Next("taken_down", next_cmd.TAKEN_DOWN, note=next_cmd.CANARY_NOTE, look=next_cmd.CANARY_LEFT,
                         commands=(next_cmd.CANARY_HELP,))
    shown = tags(next_cmd.render(left, config_path=HOST_CONFIG, service=True, verbose=False, reads={}, color=True))
    assert shown.splitlines()[1] == "  <yellow>! the host part did not drop the DSQL canary</yellow>"
    assert "getting started" not in shown and "More:" not in shown
    running = next_cmd.Next("running", "running: replication is on (since 03:06 UTC)", note="see how it is doing",
                            commands=(dfr("status"),))
    painted = next_cmd.render(running, config_path=HOST_CONFIG, service=True, verbose=False, reads={}, color=True)
    assert plain(painted.splitlines()[0]) == "running: replication is on (since 03:06 UTC)"
    assert tags(painted).splitlines()[0] == "<bold>running:</bold> replication is on (since 03:06 UTC)"


# --------------------------------------------------------------------------- questions (V2-13)

def test_only_the_word_to_type_is_bold() -> None:
    question = "Type yes to write config.yaml (nothing changes in AWS), or no to stop"
    assert tags(question_lines(question, color=True)) == \
        "Type <bold>yes</bold> to write config.yaml (nothing changes in AWS), or no to stop: "
    assert question_lines(question) == plain(question_lines(question, color=True))
    assert tags(question_lines("Type teardown to take the host part down now", color=True)) == \
        "Type <bold>teardown</bold> to take the host part down now: "
    long = "Type yes to confirm the migration has finished, make the changes above and start replication"
    assert [len(line) for line in plain(question_lines(long, color=True)).splitlines()] == \
        [len(line) for line in question_lines(long).splitlines()]


class _Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def test_a_preview_before_the_question_is_never_green_and_a_decline_is_bold() -> None:
    preview = Report(command="init", config=HOST_CONFIG, checks=[], verdict="init would pass; dfr start would start "
                     "replication",
                     verbose_option=False, json_option=False)
    out = _Terminal()
    outcome = preview_then_ask(preview, Ask("yes", "Type yes to make the changes above, or press Enter to stop", ()),
                               yes=False, out=out, stdin=io.StringIO("\n"), color=True, interactive=True)
    assert outcome == "declined"
    assert tags(out.getvalue()).splitlines() == [
        "init <bold>would pass</bold>; dfr start would start replication",
        "",                                                   # one blank line before the question (V2-04)
        "Type <bold>yes</bold> to make the changes above, or press Enter to stop: <bold>cancelled:</bold> "
        "nothing changed (got an empty line, not yes)"]                # the lead bold (2026-12-18)
    assert "\x1b[32m" not in out.getvalue()
    check = Report(command="check", config=HOST_CONFIG, checks=[], verdict="check: replication would start",
                   verbose_option=False, json_option=False)
    assert tags(render_text(check, color=True)).splitlines()[0] == "check: <green>replication would start</green>"
    assert tags(render_text(check, color=True, preview=True)).splitlines()[0] == \
        "check: <bold>replication would start</bold>"


def test_the_mapping_refresh_preview_is_a_plan() -> None:
    """The refresh's preview before its question paints its outcome bold, as dlq replay's and
    checkpoint reset's do (V2-13; the review of the visual style v2, F4). Its applied result
    (``mapping refresh: 1 table changed``) has no outcome word to paint."""
    from dsql_fallback_replicator.cli import admin_mapping

    from .test_admin_screens import AFTER, MOVED

    preview = admin_mapping.refresh_report([], MOVED, AFTER, frozen=False, preview=True)
    out = _Terminal()
    preview_then_ask(preview, Ask("yes", "Type yes to cache them, or press Enter to stop", ()), yes=False, out=out,
                     stdin=io.StringIO("\n"), color=True, interactive=True)
    assert tags(out.getvalue()).splitlines()[0] == ("mapping refresh <bold>would cache</bold> the catalogs: 1 table "
                                                    "changed;")
    assert "\x1b[32m" not in out.getvalue()


# --------------------------------------------------------------------------- dfr start and stop's results

def test_the_result_word_is_painted_by_its_outcome() -> None:
    out = io.StringIO()
    service_cmd.say(out, "started: replication is on (pid 41234, since 05:12 UTC)", color=True)
    service_cmd.say(out, "started: replication is on (pid 41234, since 05:12 UTC)", color=True, look=True)
    service_cmd.say(out, "not started: the replicator exited with code 1", color=True)
    service_cmd.say(out, "stopped: replication is off", color=True, role="ok")
    service_cmd.say(out, "stopped: replication is off")
    assert tags(out.getvalue()).splitlines() == [
        "<green>started:</green> replication is on (pid 41234, since 05:12 UTC)",
        "<yellow>started:</yellow> replication is on (pid 41234, since 05:12 UTC)",
        "<bold-red>not started:</bold-red> the replicator exited with code 1",
        "<green>stopped:</green> replication is off",
        "stopped: replication is off"]


# --------------------------------------------------------------------------- dim pointers (V2-09)

def test_a_citation_is_dim_whole_and_only_once() -> None:
    line = "stopped (getting started, Create the clone):"
    once = cited(line, color=True)
    assert tags(once) == "stopped <dim>(getting started, Create the clone)</dim>:"
    assert cited(once, color=True) == once and cited(line, color=False) == line
    assert tags(cited("see (runbook, Holds) and (runbook, Infrastructure)", color=True)) == \
        "see <dim>(runbook, Holds)</dim> and <dim>(runbook, Infrastructure)</dim>"
    assert tags(quiet("  read 14:32:10 UTC", color=True)) == "  <dim>read 14:32:10 UTC</dim>"


# --------------------------------------------------------------------------- TERM=dumb (V2-17)

@pytest.mark.parametrize(("environ", "painted"), [
    ({}, True), ({"TERM": ""}, True), ({"TERM": "xterm-256color"}, True), ({"TERM": "dumb"}, False),
    ({"TERM": "dumb-ish"}, True), ({"NO_COLOR": "1"}, False)])
def test_color_needs_a_terminal_whose_term_is_not_dumb(environ: dict[str, str], painted: bool) -> None:
    assert color_enabled(_Terminal(), environ=environ) is painted


def test_cursor_movement_needs_a_real_terminal_whose_term_is_not_dumb(monkeypatch: pytest.MonkeyPatch) -> None:
    leader, follower = os.openpty()
    try:
        with os.fdopen(follower, "w", closefd=False) as tty:
            assert cursor_ok(tty, environ={}) and cursor_ok(tty, environ={"TERM": "xterm"})
            assert not cursor_ok(tty, environ={"TERM": "dumb"})
            assert not cursor_ok(_Terminal(), environ={})                 # a stand-in has no descriptor
            monkeypatch.setenv("TERM", "dumb")
            # No live line: check's and init's progress stays lines, rollback's line is off.
            assert live.progress_stream(tty) is tty and not live.terminal(tty)
            assert not live_line.LiveLine(tty, "x").enabled and not live_line.terminal(_Terminal())
            monkeypatch.setenv("TERM", "xterm-256color")
            assert isinstance(live.progress_stream(tty), live.Live) and live_line.LiveLine(tty, "x").enabled
    finally:
        os.close(leader)
        os.close(follower)


def test_the_screens_stay_within_76_columns_plain_and_close_every_span() -> None:
    screens = [status_cmd.render(report(cache=_verified(), cfg=NOTIFIED, holds=3), color=True),
               format_error(ReplicatorError("it broke", action="see it (runbook, Holds)", commands=(dfr("status"),)),
                            color=True)]
    for screen in screens:
        tags(screen)                                       # no span nests, each closes on its line
        assert all(len(line) <= WIDTH for line in plain(screen).splitlines())
