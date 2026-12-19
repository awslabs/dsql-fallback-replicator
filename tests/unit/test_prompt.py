# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The prompt helper (D35, D14): in a terminal a preview and a word to type; without one the
preview, ``dry run: nothing changed`` and the command with its flag (under a pipe on a terminal's
output, why and the command that asks first); the flag asks nothing."""

from __future__ import annotations

import io
import os
import select

import pytest

from dsql_fallback_replicator.cli.output import Check
from dataclasses import replace

from dsql_fallback_replicator.cli.prompt import (
    NO_PROMPT_ENV,
    Ask,
    ask_line,
    ask_word,
    declined,
    drop_pending_input,
    interactive,
    piped,
    preview_then_ask,
    previewed,
    unconfirmed,
)
from dsql_fallback_replicator.cli.report import Report, render_json
from dsql_fallback_replicator.runnable import dfr

from .runnable_checks import rendered_problems


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def _keyboard(typed: str) -> Terminal:
    return Terminal(typed)


# dlq purge's question: its word is purge (batch B's D18).
PURGE = Ask("purge", "Type purge to delete them", (dfr("admin", "dlq", "purge", "--replayed", "--yes"),))


def _preview() -> Report:
    return Report("admin dlq purge", "/etc/dsql-fallback-replicator/config.yaml",
                  [Check("ok", "dead letters", "12 replayed"),
                   Check("warn", "ids", "3 to 14, the oldest 2026-11-30 10:00 UTC")],
                  verdict="dlq purge would delete 12 replayed dead letters (ids 3 to 14)",
                  next_note="see them first", next=(dfr("admin", "dlq", "list"),))


def test_a_terminal_is_both_ends_and_no_opt_out() -> None:
    assert interactive(Terminal(), Terminal(), environ={}) is True
    assert interactive(Terminal(), Terminal(), environ={NO_PROMPT_ENV: "1"}) is False
    assert interactive(Terminal(), Terminal(), environ={NO_PROMPT_ENV: "0"}) is True
    assert interactive(io.StringIO(), Terminal(), environ={}) is False          # < /dev/null, a pipe
    assert interactive(Terminal(), io.StringIO(), environ={}) is False          # | cat
    class Closed(io.StringIO):
        def isatty(self) -> bool:
            raise ValueError("I/O operation on closed file")

    assert interactive(Closed(), Terminal(), environ={}) is False


@pytest.mark.parametrize(("typed", "answer"), [("purge\n", "purge"), ("  purge  \n", "purge"), ("p\n", None),
                                               ("Purge\n", None), ("yes\n", None), ("no\n", None), ("\n", None),
                                               ("", None)])
def test_only_the_word_itself_counts(typed: str, answer: object) -> None:
    out = io.StringIO()
    assert ask_word("Type purge to delete them", ["purge"], stdin=_keyboard(typed), out=out) == answer
    assert out.getvalue().startswith("Type purge to delete them: ")      # R11
    assert out.getvalue().endswith("\n") == (typed == "")             # end of input leaves the line


def test_a_reason_is_asked_again_when_it_is_empty() -> None:
    out = io.StringIO()
    assert ask_line("Why do you roll back? (recorded with the rollback)", stdin=_keyboard("\n\nDSQL incident\n"),
                    out=out) == "DSQL incident"
    assert out.getvalue().count("Why do you roll back? (recorded with the rollback): ") == 3
    assert ask_line("Why", stdin=_keyboard("\n\n\nlate\n"), out=io.StringIO()) is None      # three empty answers
    assert ask_line("Why", stdin=_keyboard("\n"), out=io.StringIO()) is None                # then end of input
    assert ask_line("Why", stdin=_keyboard("x\n"), out=io.StringIO(), attempts=1) == "x"


def test_the_flag_asks_nothing() -> None:
    out = io.StringIO()
    assert preview_then_ask(_preview(), PURGE, yes=True, out=out, stdin=_keyboard("")) == "go"
    assert out.getvalue() == ""


def test_in_a_terminal_the_word_goes_on() -> None:
    out = Terminal()
    assert preview_then_ask(_preview(), PURGE, yes=False, out=out, stdin=_keyboard("purge\n")) == "go"
    assert out.getvalue() == ("dlq purge would delete 12 replayed dead letters (ids 3 to 14)\n"
                              "  ! ids  3 to 14, the oldest 2026-11-30 10:00 UTC\n"
                              "\n"                      # one blank line before the question (V2-04)
                              "Type purge to delete them: ")


@pytest.mark.parametrize(("typed", "got"), [("y\n", '"y"'), ("\n", "an empty line"), ("no\n", '"no"'),
                                           ("yes\n", '"yes"'), ("", "no answer"),
                                           ("x" * 21 + "\n", "another answer"), ("a\tb\n", "another answer")])
def test_in_a_terminal_anything_else_changes_nothing(typed: str, got: str) -> None:
    """The cancel's words (the 2026-12-18 phrases): what came instead of the word, a short typed
    text in quotes; without an ``again``, no next:."""
    out = Terminal()
    assert preview_then_ask(_preview(), PURGE, yes=False, out=out, stdin=_keyboard(typed)) == "declined"
    assert out.getvalue().endswith(f"cancelled: nothing changed (got {got}, not purge)\n")
    assert "next:" not in out.getvalue() and "More:" not in out.getvalue()


def test_a_cancel_offers_the_command_again_and_the_record_never_quotes_the_answer() -> None:
    """``Ask.again``: one blank line, then ``next: [host] to go ahead after all, run it again:``. The
    typed text is quoted on the terminal only; the record says ``another answer`` (a password typed
    at the wrong prompt stays off the disk), and its line 1 is the record's form."""
    import sys

    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli import prompt

    again = replace(PURGE, again=(dfr("admin", "dlq", "purge", "--replayed"),))
    screen = Terminal()
    saved = sys.stdout
    sys.stdout = screen
    capture = activity.Capture()
    capture.start()
    try:
        assert preview_then_ask(_preview(), again, yes=False, out=sys.stdout, stdin=_keyboard("hunter2\n")) == \
            "declined"
    finally:
        kept = capture.stop()
        sys.stdout = saved
    assert screen.getvalue().endswith('cancelled: nothing changed (got "hunter2", not purge)\n'
                                      "\n"
                                      "next: [host] to go ahead after all, run it again:\n"
                                      "    dfr admin dlq purge --replayed\n")
    assert "hunter2" not in kept and "(got another answer, not purge)" in kept
    assert "next: [host] to go ahead after all, run it again:" in kept
    assert activity.said_text() == "cancelled: nothing changed (got another answer, not purge)"
    assert prompt.again == again.again          # a Ctrl-C at the question offers it too (main)
    assert rendered_problems(screen.getvalue()) == []
    prompt.reset()


def test_the_answer_says_what_came() -> None:
    from dsql_fallback_replicator.cli.prompt import Answer, ask_for, cancelled_text

    assert [Answer(None).got, Answer("").got, Answer("y").got, Answer("가나다").got] == [
        "no answer", "an empty line", '"y"', '"가나다"']
    assert Answer("가" * 11).got == "another answer"                # 22 cells: past the 20 quoted
    assert Answer('say "x"').got == "another answer"              # a quote in it
    assert [Answer(None).got_logged, Answer("").got_logged, Answer("y").got_logged] == [
        "no answer", "an empty line", "another answer"]
    out = io.StringIO()
    answer = ask_for("Type yes to go on (Enter cancels)", ["yes"], stdin=_keyboard("yes\n"), out=out)
    assert (answer.text, answer.word) == ("yes", "yes")
    assert out.getvalue() == "Type yes to go on (Enter cancels): "
    assert cancelled_text("a reason", Answer("")) == "cancelled: nothing changed (got an empty line, not a reason)"
    assert cancelled_text("yes") == "cancelled: nothing changed (not yes)"


def test_the_question_forms() -> None:
    from dsql_fallback_replicator.cli.output import cells
    from dsql_fallback_replicator.cli.prompt import (QUESTION_MAX, choice_question, confirm_question, confirmed_note,
                                                     offer_note)
    from dsql_fallback_replicator.cli.report import question_lines

    assert confirm_question("teardown", "delete them") == "Type teardown to delete them (Enter cancels)"
    once = confirm_question("yes", once="the migration's replication has stopped")
    assert once == "Type yes once the migration's replication has stopped (Enter cancels)"
    assert cells(question_lines(once).rstrip()) <= QUESTION_MAX and "\n" not in question_lines(once)
    assert choice_question("delete", "delete the clone too") == "Type delete to delete the clone too (Enter keeps it)"
    assert confirmed_note(Ask("teardown", confirm_question("teardown", "delete them"), ())) == "delete them, confirmed"
    assert confirmed_note(Ask("yes", once, ())) == "once the migration's replication has stopped, confirmed"
    # The dry run's next: gives the offer alone (G06): line 1 says nothing changed; --yes is on it.
    assert offer_note(Ask("teardown", confirm_question("teardown", "delete them"), ())) == "delete them"
    assert offer_note(Ask("yes", once, ())) == "once the migration's replication has stopped"
    with pytest.raises(ValueError):
        confirm_question("yes")
    # The way out stays whole on its line when a long question wraps.
    long = question_lines(confirm_question("yes", "replicate the 7 tables of ecommerce into the target from now"))
    assert long.splitlines()[-1].endswith("(Enter cancels): ")


def test_a_watch_stopped_by_ctrl_c_says_whether_replication_goes_on() -> None:
    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli import prompt

    assert prompt.watch_stopped(replication_on=True) == "stopped (Ctrl-C): replication goes on"
    assert prompt.watch_stopped(replication_on=False) == "stopped (Ctrl-C): nothing changed"
    activity.reset()
    screen = Terminal()
    prompt.say_watch_stopped(screen, replication_on=True)
    assert screen.getvalue() == "\nstopped (Ctrl-C): replication goes on\n"        # the newline first
    assert prompt.told and activity.said_text() == "stopped (Ctrl-C): replication goes on"
    plain = io.StringIO()
    prompt.say_watch_stopped(plain, replication_on=False)
    assert plain.getvalue() == "stopped (Ctrl-C): nothing changed\n"               # no terminal: no newline
    prompt.reset()
    assert not prompt.told and prompt.replication_on is None and prompt.again == ()
    # After a look its verdict stays line 1 (G09: the row reads DEGRADED); the stop is a note.
    activity.reset()
    activity.said("DEGRADED  5 tables differ from DSQL")
    looked = Terminal()
    prompt.say_watch_stopped(looked, replication_on=True)
    assert looked.getvalue() == "\nstopped (Ctrl-C): replication goes on\n"        # the screen as before
    assert activity.said_text() == "DEGRADED  5 tables differ from DSQL"
    assert activity._notes == ["stopped (Ctrl-C): replication goes on"]
    activity.reset()
    prompt.reset()


def test_a_declined_text_of_its_own_says_what_is_true() -> None:
    """Re-test P-23: Enter at start's force question after init passed said "nothing changed",
    though init had changed the target. An Ask can carry what Enter says; without one, the cancel."""
    from dsql_fallback_replicator.cli.prompt import Answer

    assert declined(Ask("yes", "q", ()), Answer("")) == "cancelled: nothing changed (got an empty line, not yes)"
    own = Ask("force", "Type force to start, or press Enter to stop", (),
              declined="not started: force was not typed; init's changes are made")
    assert declined(own) == "not started: force was not typed; init's changes are made"
    out = Terminal()
    assert preview_then_ask(_preview(), own, yes=False, out=out, stdin=_keyboard("\n")) == "declined"
    assert out.getvalue().endswith("press Enter to stop: not started: force was not typed; init's changes are "
                                   "made\n")                        # the terminal echoes the Enter


class _Screen(io.StringIO):
    """The screen of a real terminal's question: once it shows ``Type``, the person types
    ``after`` (on the pseudo-terminal's leader side)."""

    def __init__(self, leader: int, after: bytes) -> None:
        super().__init__()
        self.leader, self.after = leader, after

    def write(self, text: str) -> int:
        written = super().write(text)
        if self.after and "Type" in text:
            os.write(self.leader, self.after)
            self.after = b""
        return written


@pytest.mark.parametrize(("ahead", "after", "answer"), [(b"yes\n", b"\n", None), (b"\n", b"yes\n", "yes")])
def test_an_answer_typed_before_the_question_is_dropped(ahead: bytes, after: bytes, answer: object) -> None:
    """Re-test P-4: a line typed or pasted before the question was shown (a stray Enter, a pasted
    block's next line) was read as its answer. It is dropped now: only what is typed after the
    question answers it."""
    pytest.importorskip("termios")
    leader, follower = os.openpty()
    try:
        with os.fdopen(follower, "r", encoding="utf-8") as stdin:
            os.write(leader, ahead)
            assert select.select([stdin], [], [], 5)[0], "the typed-ahead line never arrived"
            screen = _Screen(leader, after)
            assert ask_word("Type yes to go on", ["yes"], stdin=stdin, out=screen) == answer
            assert screen.getvalue() == "Type yes to go on: "
    finally:
        os.close(leader)


def test_dropping_input_on_a_stream_that_only_says_it_is_a_terminal_raises_nothing() -> None:
    """termios.error is no OSError: tcflush on a pipe (a stand-in that says isatty) raised it, and
    the question then never came."""
    pytest.importorskip("termios")
    read, write = os.pipe()
    try:
        class Pipe(Terminal):
            def fileno(self) -> int:
                return read

        drop_pending_input(Pipe())
        assert ask_word("Type yes to go on", ["yes"], stdin=Pipe("yes\n"), out=io.StringIO()) == "yes"
    finally:
        os.close(read)
        os.close(write)


def test_with_no_prompt_a_terminal_previews_like_a_pipe() -> None:
    out = Terminal()
    assert preview_then_ask(_preview(), PURGE, yes=False, out=out, stdin=_keyboard("purge\n"),
                            interactive=interactive(Terminal(), out, environ={NO_PROMPT_ENV: "1"})) == "previewed"
    assert out.getvalue().startswith("dry run: nothing changed (no terminal to ask in)\n")


def test_without_a_terminal_it_previews_and_names_the_flag() -> None:
    out = io.StringIO()
    assert preview_then_ask(_preview(), PURGE, yes=False, out=out, stdin=io.StringIO("purge\n")) == "previewed"
    assert out.getvalue() == (
        "dry run: nothing changed (no terminal to ask in)\n"     # line 1 (conventions §4)
        "dlq purge would delete 12 replayed dead letters (ids 3 to 14)\n"
        "  ! ids  3 to 14, the oldest 2026-11-30 10:00 UTC\n"
        "\n"                                            # one blank line before next: (R-D)
        "next: [host] delete them:\n"                    # the offer alone: line 1 says dry run (G06)
        "    dfr admin dlq purge --replayed --yes\n")      # no More: (conventions §9)
    assert rendered_problems(out.getvalue()) == []
    # The document keeps its verdict as it was (--json is unchanged).
    assert render_json(previewed(_preview(), PURGE))["verdict"].startswith("dry run: nothing changed; dlq purge")


def test_without_a_terminal_a_would_header_gives_way_to_line_1() -> None:
    """G04, G06, G11: without a terminal, line 1 and "the rows without their header"; the
    preview's own next: phrase gives way to the confirmed command (S4)."""
    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli.output import preview_header, preview_rows
    from dsql_fallback_replicator.cli.prompt import confirm_question

    activity.reset()
    ask = Ask("teardown", confirm_question("teardown", "take the host part down"), (dfr("teardown", "--yes"),),
              again=(dfr("teardown"),))
    preview = Report("teardown", "/etc/dsql-fallback-replicator/config.yaml", [],
                     verdict="teardown would take the fallback down",
                     state=preview_header("take the fallback down", note="cannot be undone"),
                     sections=[("", preview_rows([("stop", "replication, and keep it off at boot")],
                                                 stays="the original source-seoul-auroramysql"))],
                     next_label="see where it stands first", next=(dfr("status"),))
    out = io.StringIO()
    assert preview_then_ask(preview, ask, yes=False, out=out, stdin=io.StringIO()) == "previewed"
    assert out.getvalue() == (
        "dry run: nothing changed (no terminal to ask in)\n"
        "  stop   replication, and keep it off at boot\n"
        "  stays  the original source-seoul-auroramysql\n"
        "\n"
        "next: [host] take the host part down:\n"
        "    dfr teardown --yes\n")
    assert rendered_problems(out.getvalue()) == []
    assert activity.said_text() == "dry run: nothing changed (no terminal to ask in)"
    # In a terminal the header stays: it is the preview above the question.
    shown = Terminal()
    assert preview_then_ask(preview, ask, yes=False, out=shown, stdin=_keyboard("\n")) == "declined"
    assert shown.getvalue().startswith("would take the fallback down (cannot be undone):\n  stop   replication")
    activity.reset()


def test_a_choice_s_word_changes_nothing_yet() -> None:
    """The clone question before teardown's preview (``choice_question``): its word goes on to the
    preview, not to a change, so a Ctrl-C at the confirm question after it says cancelled
    (``went_on`` stays False); the confirm word does go on."""
    from dsql_fallback_replicator.cli import prompt
    from dsql_fallback_replicator.cli.prompt import ask_for, choice, choice_question, confirm_question

    prompt.reset()
    question = choice_question("delete", "delete the clone too")
    assert choice(question) and choice(question + ":") and not choice(confirm_question("yes", "go on"))
    assert ask_for(question, ["delete"], stdin=_keyboard("delete\n"), out=io.StringIO()).word == "delete"
    assert prompt.asked and not prompt.went_on
    assert ask_for(question, ["delete"], stdin=_keyboard("delete\n"), out=io.StringIO(), goes=True).word == "delete"
    assert prompt.went_on
    prompt.reset()
    assert ask_word(confirm_question("teardown", "delete them"), ["teardown"], stdin=_keyboard("teardown\n"),
                    out=io.StringIO()) == "teardown"
    assert prompt.went_on
    prompt.reset()


def test_a_terminal_whose_output_is_a_pipe_is_told_why_and_the_command_that_asks(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """``dfr admin dlq purge --replayed | tee``: D35 keeps asking only when both ends are a terminal
    (with ``| less`` dfr and less would read the same keys); the preview says why, then names the
    command without --yes, which asks, before the confirmed one, each in its own next: (the
    benchmark review of 2026-12-09, rank 10)."""
    monkeypatch.delenv(NO_PROMPT_ENV, raising=False)
    out = io.StringIO()
    assert preview_then_ask(_preview(), PURGE, yes=False, out=out, stdin=_keyboard("purge\n")) == "previewed"
    assert out.getvalue() == (
        "dry run: nothing changed (stdout is a pipe, not a terminal)\n"
        "dlq purge would delete 12 replayed dead letters (ids 3 to 14)\n"
        "  ! ids  3 to 14, the oldest 2026-11-30 10:00 UTC\n"
        "\n"
        "next: [host] run it without the pipe to be asked:\n"
        "    dfr admin dlq purge --replayed\n")         # one next:; the confirmed one is the record's
    assert rendered_problems(out.getvalue()) == []
    from dsql_fallback_replicator.cli.report import render_text

    full = render_text(previewed(_preview(), PURGE, piped=True), verbose=True)
    assert "next: [host] or delete them, confirmed:\n    dfr admin dlq purge --replayed --yes" in full
    # Who says so: a terminal on standard input only, and DFR_NO_PROMPT not 1 (the units, scripts).
    assert piped(Terminal(), io.StringIO(), environ={}) is True
    assert piped(Terminal(), io.StringIO(), environ={NO_PROMPT_ENV: "1"}) is False
    assert piped(io.StringIO(), io.StringIO(), environ={}) is False
    assert piped(Terminal(), Terminal(), environ={}) is False
    # The document of such a preview (none prints one; a --json preview is never piped) names both.
    document = render_json(previewed(_preview(), PURGE, piped=True))
    assert document["next"] == {"note": "run it without the pipe to be asked; or delete them, confirmed",
                                "commands": [{"text": "dfr admin dlq purge --replayed", "where": "host"},
                                             {"text": "dfr admin dlq purge --replayed --yes", "where": "host",
                                              "confirmed": True}]}


def test_the_command_without_its_flag_keeps_the_others() -> None:
    commands = (dfr("admin", "state", "unfreeze", "--yes", "--reason", "back to DSQL"),
                dfr("teardown", "--yes", "--delete-clone"), dfr("init", "--confirm-migration-complete"))
    assert [c.text for c in unconfirmed(commands)] == ['dfr admin state unfreeze --reason "back to DSQL"',
                                                       "dfr teardown --delete-clone",
                                                       "dfr init --confirm-migration-complete"]
    assert not any(c.confirmed for c in unconfirmed(tuple(replace(c, confirmed=True) for c in commands)))
    # Only the word --yes: never inside a quoted value, which the command without it keeps as typed
    # (the review of the safety batch, R2), and the rest of the line stays byte for byte.
    quoted = (dfr("admin", "state", "unfreeze", "--reason", "stop --yes now", "--yes"),
              dfr("admin", "state", "unfreeze", "--yes", "--reason", "it's --yes"),
              dfr("admin", "state", "unfreeze", "--reason=--yes", "--yes"),
              dfr("admin", "state", "unfreeze", "--yes", "--reason", "say --yes"))
    assert [c.text for c in unconfirmed(quoted)] == ['dfr admin state unfreeze --reason "stop --yes now"',
                                                     'dfr admin state unfreeze --reason "it\'s --yes"',
                                                     "dfr admin state unfreeze --reason=--yes",
                                                     'dfr admin state unfreeze --reason "say --yes"']
    assert [c.text for c in unconfirmed((dfr("verify", "--reason", "a $b --yes", "--yes"),))] == [
        "dfr verify --reason 'a $b --yes'"]
    # Without a flag to take away the pipe's preview is the usual one, with the why.
    plain_ask = Ask("yes", "Type yes to confirm that the migration has finished", (commands[2],))
    report = previewed(_preview(), plain_ask, piped=True)
    assert report.verdict_line.startswith("dry run: nothing changed; ") and report.alternative == ()


def test_the_confirmed_note_comes_from_the_question() -> None:
    out = io.StringIO()
    rollback = Ask("force", "Type force to roll back although 1 check fails (it is recorded with the rollback), "
                   "or press Enter to stop",
                   (dfr("rollback", "--apply", "--force", "--reason", "<why you roll back>"),))
    preview_then_ask(_preview(), rollback, yes=False, out=out, stdin=io.StringIO(), interactive=False)
    # The offer alone (G06: line 1 says it is a dry run), wrapped at 76 with "the" kept to its word.
    assert ("next: [host] roll back although 1 check fails (it is recorded with\nthe rollback):\n"
            '    dfr rollback --apply --force --reason "<why you roll back>"\n') in out.getvalue()
    assert rendered_problems(out.getvalue()) == []


def test_interactive_reads_the_streams_it_is_given(monkeypatch: pytest.MonkeyPatch) -> None:
    # interactive=None: judged from stdin and out themselves, and the environment at the call.
    monkeypatch.delenv(NO_PROMPT_ENV, raising=False)
    assert preview_then_ask(_preview(), PURGE, yes=False, out=Terminal(), stdin=io.StringIO("purge\n")) == "previewed"
    assert preview_then_ask(_preview(), PURGE, yes=False, out=Terminal(), stdin=_keyboard("purge\n")) == "go"
    monkeypatch.setenv(NO_PROMPT_ENV, "1")
    assert preview_then_ask(_preview(), PURGE, yes=False, out=Terminal(), stdin=_keyboard("purge\n")) == "previewed"


# --------------------------------------------------------------------------- the gate (S3)


def test_the_non_terminal_next_is_marked_confirmed(monkeypatch: pytest.MonkeyPatch) -> None:
    """S4: the preview's next: carries its flag on purpose; the Ask's own command is left alone."""
    from dsql_fallback_replicator.cli import prompt

    seen: list[Report] = []
    real = prompt.render_text

    def render(report: Report, **kwargs: object) -> str:
        seen.append(report)
        return real(report, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(prompt, "render_text", render)
    assert preview_then_ask(_preview(), PURGE, yes=False, out=io.StringIO(), stdin=io.StringIO()) == "previewed"
    assert [command.confirmed for command in seen[-1].next] == [True]
    assert [command.text for command in seen[-1].next] == ["dfr admin dlq purge --replayed --yes"]
    assert PURGE.with_flag[0].confirmed is False
    # The screen's label is the offer alone (G06), and the document still marks the command.
    assert seen[-1].next_note == "delete them"
    document = render_json(previewed(_preview(), PURGE))
    assert document["next"] == {"note": "delete them", "commands": [
        {"text": "dfr admin dlq purge --replayed --yes", "where": "host", "confirmed": True}]}


def test_the_width_reaches_the_screen_and_the_question() -> None:
    long = Ask("yes", "Type yes to delete them all, the replayed ones and the pending ones, every single one of them",
               (dfr("admin", "dlq", "purge", "--all", "--yes"),))
    out = Terminal()
    preview_then_ask(_preview(), long, yes=False, out=out, stdin=_keyboard("\n"), width=76)
    assert max(len(line) for line in out.getvalue().splitlines()) <= 76
    assert "Type yes to delete them all, the replayed ones and the pending ones, every\nsingle" in out.getvalue()
    out = io.StringIO()
    preview_then_ask(_preview(), long, yes=False, out=out, stdin=io.StringIO(), width=76)
    assert max(len(line) for line in out.getvalue().splitlines()) <= 76
    assert out.getvalue().startswith("dry run: nothing changed (no terminal to ask in)\n"
                                     "dlq purge would delete 12 replayed dead letters (ids")


def test_the_gate_comes_from_yes_and_the_terminal() -> None:
    from dsql_fallback_replicator.cli.prompt import GO, Gate, gate_for

    assert GO == Gate("go") and GO.width == 76
    assert gate_for(yes=True, stdin=io.StringIO(), out=io.StringIO(), environ={}).mode == "go"
    assert gate_for(yes=True, stdin=Terminal(), out=Terminal(), environ={}).mode == "go"
    assert gate_for(yes=False, stdin=Terminal(), out=Terminal(), environ={}).mode == "ask"
    assert gate_for(yes=False, stdin=Terminal(), out=Terminal(), environ={NO_PROMPT_ENV: "1"}).mode == "preview"
    assert gate_for(yes=False, stdin=io.StringIO(), out=Terminal(), environ={}).mode == "preview"
    with pytest.raises(ValueError):
        Gate("maybe")  # type: ignore[arg-type]


def test_a_gate_without_streams_uses_the_current_ones(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator.cli.prompt import GO

    out, typed = io.StringIO(), io.StringIO("")
    monkeypatch.setattr("sys.stdout", out)
    monkeypatch.setattr("sys.stdin", typed)
    assert GO.output is out and GO.input is typed


@pytest.mark.parametrize(("mode", "typed", "outcome"), [("go", "", "go"), ("ask", "purge\n", "go"),
                                                        ("ask", "\n", "declined"), ("preview", "purge\n", "previewed")])
def test_through_does_what_the_gate_says(mode: str, typed: str, outcome: str) -> None:
    from dsql_fallback_replicator.cli.prompt import Gate, through

    out = io.StringIO()
    gate = Gate(mode, stdin=io.StringIO(typed), out=out)  # type: ignore[arg-type]
    assert through(gate, _preview(), PURGE) == outcome
    text = out.getvalue()
    if mode == "go":
        assert text == ""
    elif mode == "ask":
        assert "Type purge to delete them: " in text and "next:" not in text
        text = text.replace(": cancelled", ":\ncancelled")    # a terminal echoes the Enter
    else:
        assert text.startswith("dry run: nothing changed (no terminal to ask in)\n")
        assert "    dfr admin dlq purge --replayed --yes\n" in text
    assert all(len(line) <= 76 for line in text.splitlines())
