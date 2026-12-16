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


@pytest.mark.parametrize("typed", ["y\n", "\n", "no\n", "yes\n", ""])
def test_in_a_terminal_anything_else_changes_nothing(typed: str) -> None:
    out = Terminal()
    assert preview_then_ask(_preview(), PURGE, yes=False, out=out, stdin=_keyboard(typed)) == "declined"
    assert out.getvalue().endswith("nothing changed: purge was not typed\n")
    assert "next:" not in out.getvalue() and "More:" not in out.getvalue()


def test_a_declined_text_of_its_own_says_what_is_true() -> None:
    """Re-test P-23: Enter at start's force question after init passed said "nothing changed",
    though init had changed the target. An Ask can carry what Enter says; without one, as before."""
    assert declined(Ask("yes", "q", ())) == "nothing changed: yes was not typed"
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
    assert out.getvalue().startswith("dry run: nothing changed;\n")


def test_without_a_terminal_it_previews_and_names_the_flag() -> None:
    out = io.StringIO()
    assert preview_then_ask(_preview(), PURGE, yes=False, out=out, stdin=io.StringIO("purge\n")) == "previewed"
    assert out.getvalue() == (
        "dry run: nothing changed;\n"                    # two lines break at the clause (V2-03)
        "dlq purge would delete 12 replayed dead letters (ids 3 to 14)\n"
        "  ! ids  3 to 14, the oldest 2026-11-30 10:00 UTC\n"
        "\n"                                            # one blank line before next: (R-D)
        "next: delete them, confirmed:\n"
        "    dfr admin dlq purge --replayed --yes\n"
        "\n"                                            # a command not between markers (V2-11)
        "More: dfr admin dlq purge --verbose (1 check passed)\n")
    assert rendered_problems(out.getvalue()) == []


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
        "dry run: nothing changed: stdout is not a terminal (a pipe?);\n"      # at the clause (V2-03)
        "dlq purge would delete 12 replayed dead letters (ids 3 to 14)\n"
        "  ! ids  3 to 14, the oldest 2026-11-30 10:00 UTC\n"
        "\n"
        "next: run it without the pipe to be asked:\n"
        "    dfr admin dlq purge --replayed\n"
        "\n"                                            # the other way on, a second next: (CRIT-08)
        "next: or delete them, confirmed:\n"
        "    dfr admin dlq purge --replayed --yes\n"
        "\n"
        "More: dfr admin dlq purge --verbose (1 check passed)\n")
    assert rendered_problems(out.getvalue()) == []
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
    assert ("next: roll back although 1 check fails (it is recorded with the\nrollback), confirmed:\n"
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
    assert out.getvalue().startswith("dry run: nothing changed;\ndlq purge would delete 12 replayed dead letters (ids")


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
    else:
        assert text.startswith("dry run: nothing changed;\n") and "    dfr admin dlq purge --replayed --yes\n" in text
    assert all(len(line) <= 76 for line in text.splitlines())
