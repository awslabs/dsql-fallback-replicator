"""P3 of the 2026-12-09 visual style v2: wording that serves the hierarchy.

- V2-01: one state has one wording on dfr alone, status, check and init; the asides that say how
  dfr knows go to --verbose and --json.
- V2-10 a: next: always introduces an action. A screen with nothing to run ends in a closing
  sentence, and a leftover that needs a person is a ! item.
- V2-10 b: in check and init, the step of a lone not-yet item is the screen's next:, and the
  --json item keeps its commands.
- V2-10 c: no note says "paste this block" (the copy markers say it).
- V2-06/V2-16: no ■ mark.

The exact screens are the owning tests' (test_next_step, test_not_yet, test_check_cmd,
test_status, test_configure_install, test_start_flow); the → notes' 2 lines are
test_health_notes'. These tests pin the rules across them."""

from __future__ import annotations

import ast
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity, host_state
from dsql_fallback_replicator.cli import next_cmd, status_cmd
from dsql_fallback_replicator.cli.output import MARK_COLORS, Check, plain
from dsql_fallback_replicator.cli.report import LIFTED, Report, render_json, render_text
from dsql_fallback_replicator.runnable import Command, dfr, run_command
from dsql_fallback_replicator.source.aws import CdcStreamInfo

from .runnable_checks import rendered_problems
from .setup_harness import CLUSTER, KINESIS
from .test_no_clone import loaded

SRC = Path(__file__).resolve().parents[2] / "src" / "dsql_fallback_replicator"
WIDTH = 76


def _strings(path: Path) -> list[str]:
    """Every string constant of a module, adjacent literals joined as Python joins them, but its
    docstrings (no screen prints them)."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    docs = {id(node.body[0].value) for node in ast.walk(tree)
            if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and node.body and isinstance(node.body[0], ast.Expr) and isinstance(node.body[0].value, ast.Constant)}
    return [node.value for node in ast.walk(tree)
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docs]


def _printed() -> list[str]:
    return [text for path in sorted(SRC.rglob("*.py")) for text in _strings(path)]


# --------------------------------------------------------------------------- the words no screen prints


def test_no_printed_text_says_paste_this_block() -> None:
    """V2-10 c: the copy markers say it ("-- copy from here: <n> lines"); a note says what to do."""
    assert [text for text in _printed() if "paste this block" in text] == []


def test_no_printed_text_says_ctrl_plus_c() -> None:
    """The hands-on re-test, Q-58: the watch's footer and --watch's help said ``Ctrl+C`` where
    every other screen (``--wait``, the clone's ``safe to stop``) says ``Ctrl-C``: one way."""
    assert [text for text in _printed() if "Ctrl+C" in text] == []


def test_no_mark_is_the_square() -> None:
    """V2-06/V2-16: ■ was a sixth mark, of ambiguous width and never in MARK_COLORS. Status's rows
    take ✗ (what blocks) and ! (what to see: what a freeze left, a command in progress), the
    foundation's rows (output.blocker_row, output.look_row) with their fixed colors."""
    from .test_status import FROZEN_AT, report

    assert [text for text in _printed() if "■" in text] == []
    screens = [status_cmd.render(report(frozen=True, holds=1)),
               status_cmd.render(report(frozen=True, applied=(FROZEN_AT, None))), status_cmd.render(report(holds=3,
                                                                                                         dlq_pending=1))]
    marks = {line[2] for screen in screens for line in screen.splitlines() if line.startswith("  ") and line[3:4] == " "
             and line[2] in "✗!·■✓"}
    assert marks == {"✗", "!"} and marks <= set(MARK_COLORS)


# --------------------------------------------------------------------------- V2-01: one wording per state


class _Probes:
    timeout = 1.0

    @staticmethod
    def place(cfg: Any) -> tuple[Optional[str], Optional[str]]:
        return "i-0abc1234def567890", "ap-northeast-2"


def _context(tmp_path: Path) -> Any:
    cfg, path = loaded(tmp_path / "etc")
    ctx = next_cmd._Context(config_path=str(path), service=False, now=datetime(2026, 12, 9, tzinfo=timezone.utc),
                            probes=_Probes())  # type: ignore[arg-type]
    ctx.cfg, ctx.settings = cfg, activity.Settings(path=None)
    return ctx


@pytest.mark.parametrize("missing", ["the host has no access to the Kinesis stream dfr-cdc",
                                     "the host cannot read the Kinesis stream dfr-cdc: AccessDenied",
                                     f"no CDC stream of cluster {CLUSTER} delivers to the Kinesis stream dfr-cdc"])
def test_row_7_reads_as_status_check_and_init_say_it(tmp_path: Path, missing: str) -> None:
    """dfr alone's row 7 is rule 1's "not yet", not "configured; the AWS resources are not … yet"
    (V2-01; STYLE rule 11's row 7): the same line 1 as the error status, check and init build
    (host_state.preparation_missing); the read that decided it is --verbose's (G02-aws-missing)."""
    answer = next_cmd._aws_missing(_context(tmp_path), missing, missing)
    base = host_state.NoClone(host_state.NO_TARGET, why=host_state.NO_CLONE_WHY, action=host_state.NO_CLONE_ACTION,
                              commands=(run_command("clone"),))
    err = host_state.preparation_missing(base, code="aws_missing", missing=missing, item=answer.item or "",
                                         why=host_state.AWS_NOT_DONE_WHY, note=host_state.AWS_RUN_NOTE)
    assert answer.headline == err.state == err.what == f"not yet: {host_state.AWS_NOT_DONE}"
    assert missing not in answer.headline and answer.missing == missing


def test_a_cdc_stream_s_id_is_an_aside(tmp_path: Path) -> None:
    """The 26-character stream id is --verbose's (V2-01): dfr's why line, never its headline or
    the "not yet" state status gives."""
    stream = CdcStreamInfo(CLUSTER, "a1b2c3d4e5f6g7h8i9j0k1l2m3", "FAILED", kinesis_arn=KINESIS)
    answer = next_cmd._cdc_not_active(_context(tmp_path), stream)
    assert stream.stream_id not in answer.headline and stream.stream_id not in (answer.missing or "")
    assert answer.missing == "the CDC stream is FAILED" and stream.stream_id in (answer.aside or "")


def test_an_error_whose_why_names_the_permission_has_no_aside() -> None:
    """'(access denied)' repeated the why: line (V2-15)."""
    secret = [text for text in _strings(SRC / "target" / "credentials.py") if "may not read the target's secret" in text]
    assert secret and not [text for text in secret if "(access denied)" in text]


# --------------------------------------------------------------------------- V2-10 a: a closing sentence


def _dfr(answer: next_cmd.Next, *, verbose: bool = False, color: bool = False) -> str:
    return next_cmd.render(answer, config_path=host_state.HOST_CONFIG, service=True, verbose=verbose, reads={},
                           color=color)


def test_nothing_to_run_is_a_closing_sentence_without_next() -> None:
    """A screen with nothing to run is its line 1 alone (the 2026-12-18 redesign: a rehearsal
    taken down); no More line and no citation."""
    taken = next_cmd.Next("taken_down", next_cmd.TAKEN_DOWN, note="nothing is left for the tool to do", closed=True)
    assert _dfr(taken).splitlines() == ["done: the fallback is taken down"]
    assert _dfr(taken, verbose=True).splitlines()[0] == "done: the fallback is taken down"
    frozen = next_cmd.Next("frozen", "done: the target is the application's database since the rollback",
                           note="nothing to run: the target is frozen", closed=True)
    assert "next:" not in _dfr(frozen) and "next:" not in _dfr(frozen, verbose=True)


def test_a_leftover_is_a_look_item_within_76_columns() -> None:
    """A leftover that needs a person is a ! row under line 1, then the step that says what to
    do with it (the canary the host part did not drop)."""
    left = next_cmd.Next("taken_down", next_cmd.TAKEN_DOWN, note=next_cmd.CANARY_NOTE, look=next_cmd.CANARY_LEFT,
                         commands=(next_cmd.CANARY_HELP,))
    text = _dfr(left)
    lines = text.splitlines()
    assert lines[:2] == ["done: the fallback is taken down", "  ! the host part did not drop the DSQL canary"]
    assert lines[2:] == ["", f"next: [host] {next_cmd.CANARY_NOTE}:", f"    {next_cmd.CANARY_HELP.text}"]
    assert all(len(line) <= WIDTH for line in lines)
    assert plain(_dfr(left, color=True)) == text


# --------------------------------------------------------------------------- V2-10 b: the lone not-yet item


def _report(*checks: Check, **fields: Any) -> Report:
    return Report(command="check", config=host_state.HOST_CONFIG, checks=list(checks),
                  verdict="check: replication would not start yet: no clone yet", exit_code=1, **fields)


CLONE = (Command("cd ~/dfr-setup && ./dfr-run clone", "admin shell"),)


def _not_yet(code: str = "no_clone", **fields: Any) -> Check:
    return Check("fail", "prepared", "not made yet: the clone's script makes it", host_state.NO_CLONE_ACTION,
                 CLONE, code, **fields)


@pytest.mark.parametrize("code", sorted(LIFTED))
def test_a_lone_not_yet_item_s_step_is_the_screen_s_next(code: str) -> None:
    report = _report(_not_yet(code))
    text = render_text(report, title=False)
    lines = text.splitlines()
    assert "→" not in text
    at = lines.index(f"next: [admin shell] {host_state.NO_CLONE_ACTION}:")
    assert lines[at - 1] == "" and lines[at + 1:] == ["    cd ~/dfr-setup && ./dfr-run clone"]
    assert rendered_problems(text, strict_width=True) == []
    # The document is as before: the item keeps its step, and the report has no next of its own.
    document = render_json(report)
    assert [c["text"] for c in document["items"][0]["commands"]] == [CLONE[0].text]
    assert document["items"][0]["note"] == host_state.NO_CLONE_ACTION
    assert document["next"] == {"note": None, "commands": []}


@pytest.mark.parametrize("report", [
    # Another item blocks too: each keeps its →.
    _report(_not_yet(), Check("fail", "target", "the target does not answer", "check its port", (dfr("check"),),
                              "target_unreachable")),
    # A code that is no "not yet".
    _report(Check("fail", "prepared", "init has not run on this target", "start prepares it", (dfr("start"),),
                  "not_prepared")),
    # Two remedies: which is the step is the reader's choice.
    _report(_not_yet(alternatives=(("or leave it", (dfr("init"),)),))),
    # The report has a next: of its own.
    _report(_not_yet(), next_note="fix the item above, then start again", next=(dfr("start"),)),
], ids=["two-blocking", "not-a-not-yet", "alternatives", "own-next"])
def test_the_lift_is_for_a_lone_not_yet_item_only(report: Report) -> None:
    text = render_text(report, title=False)
    assert "→" in text, text


# --------------------------------------------------------------------------- the → notes and next: notes


def test_the_shared_notes_fit_2_lines_under_next() -> None:
    """AWS_BLOCK_NOTE and NO_CLONE_ACTION are shared by dfr, status, check, init and configure: at
    most 2 lines after "next: [admin shell] " (V2-10 c)."""
    from dsql_fallback_replicator.cli.output import prose_lines

    for note in (host_state.AWS_BLOCK_NOTE, host_state.NO_CLONE_ACTION):
        lines = prose_lines(f"next: [admin shell] {note}:", indent=0, hang=0, width=WIDTH)
        assert len(lines) <= 2 and "paste this block" not in note, lines
    assert "on the cut over day" not in host_state.NO_CLONE_ACTION      # the state's words say when
