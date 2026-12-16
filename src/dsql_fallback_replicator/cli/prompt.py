# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Prompts for the commands that change something (D35, D14, S3).

In a terminal, such a command shows its preview, then asks for a word (``Type yes to …``) and
goes on only when exactly that word is typed: a stray Enter or a ``y`` from habit changes
nothing (exit 0). Without a terminal it never asks: it shows the preview, says ``dry run: nothing
changed``, names the same command with its flag in ``next:`` (marked confirmed, S4), and the
caller exits its leaf's previewed code, 2 for every write (S5 gave teardown and the older admin
previews 0, which SSM Run Command shows as Success and an ``&&`` chain passes: the benchmark
review of 2026-12-09, rank 10). A terminal is standard input and standard output both (D35: with
``| less``, dfr and less would both read the word typed); when only standard input is one (``dfr
teardown | tee``), the preview says why (``stdout is not a terminal (a pipe?)``) and names the
command without its flag, which asks, before the confirmed one (``piped``, ``previewed``). The
flags (``--yes``, ``--apply --reason``, ``--force``) skip every question, for scripts. ``Gate``
carries the CLI's choice (ask, go or preview) into the library functions, which default to
``GO``. Input typed or pasted before a question is shown is dropped, so it never answers it
(``drop_pending_input``, re-test P-4).
"""

from __future__ import annotations

import dataclasses
import os
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, Optional, TextIO

from .. import activity
from ..runnable import Command
from .output import lead
from .report import Report, question_lines, render_text

NO_PROMPT_ENV = "DFR_NO_PROMPT"         # "1": never ask (the transient units, scripts in a pseudo-terminal)
DRY_RUN = "dry run: nothing changed"
# Why a person at a terminal was not asked (``piped``), and the note of the command that asks.
PIPED = "stdout is not a terminal (a pipe?)"
UNPIPED_NOTE = "run it without the pipe to be asked"

Outcome = Literal["go", "previewed", "declined"]

# What main() says after Ctrl-C (the 2026-12-07 output review, CRIT-01): whether this process asked
# a question, and whether a word that goes on was typed or the gate went on (main resets both).
asked = False
went_on = False


def reset() -> None:
    global asked, went_on
    asked = went_on = False


def going() -> None:
    """The word that goes on was given (or ``--yes``): a Ctrl-C from here may have changed
    something. A command with a gate of its own (configure's yes/no) calls it too."""
    global went_on
    went_on = True


def _isatty(stream: object) -> bool:
    isatty = getattr(stream, "isatty", None)
    try:
        return bool(isatty and isatty())
    except ValueError:                  # a closed stream
        return False


def interactive(stdin: Optional[TextIO] = None, stdout: Optional[TextIO] = None,
                environ: Optional[Mapping[str, str]] = None) -> bool:
    """Standard input and output are terminals, and DFR_NO_PROMPT is not ``1`` (the defaults are
    read at the call: sys.stdin, sys.stdout, os.environ)."""
    environ = os.environ if environ is None else environ
    stdin = sys.stdin if stdin is None else stdin
    stdout = sys.stdout if stdout is None else stdout
    return environ.get(NO_PROMPT_ENV) != "1" and _isatty(stdin) and _isatty(stdout)


def piped(stdin: Optional[TextIO] = None, stdout: Optional[TextIO] = None,
          environ: Optional[Mapping[str, str]] = None) -> bool:
    """Standard input is a terminal and standard output is not (``dfr rollback | tee``), and
    DFR_NO_PROMPT is not ``1``: a person at a terminal, not asked because of the pipe (D35 keeps
    asking only when both are terminals). The defaults as ``interactive``'s."""
    environ = os.environ if environ is None else environ
    stdin = sys.stdin if stdin is None else stdin
    stdout = sys.stdout if stdout is None else stdout
    return environ.get(NO_PROMPT_ENV) != "1" and _isatty(stdin) and not _isatty(stdout)


# preview_then_ask's parameter of the same name hides the function.
_interactive = interactive


def drop_pending_input(stdin: TextIO) -> None:
    """What was typed or pasted before a question is not its answer: a terminal's unread input is
    dropped (a tty reads one line at a time, so nothing is held in Python's buffer). Not a
    terminal, or no POSIX one: nothing happens."""
    try:
        import termios
    except ImportError:                 # not a POSIX system
        return
    try:
        if stdin.isatty():
            termios.tcflush(stdin.fileno(), termios.TCIFLUSH)
    except (OSError, ValueError, AttributeError, termios.error):   # termios.error is no OSError
        pass


def _ask(question: str, *, stdin: TextIO, out: TextIO, width: int = 76, color: bool = False) -> Optional[str]:
    global asked
    asked = True
    drop_pending_input(stdin)           # an answer typed before the question is not one (re-test P-4)
    out.write(question_lines(question, width=width, color=color))
    out.flush()
    answer = stdin.readline()
    if not answer:                      # end of input: the cursor is still after the question
        out.write("\n")
        return None
    return answer.strip()


def ask_word(question: str, words: Sequence[str], *, stdin: TextIO, out: TextIO, width: int = 76,
             color: bool = False) -> Optional[str]:
    """Prints ``<question>: `` (R11) and reads one line: the word typed, exactly after strip, when
    it is one of ``words``; None for another word, an empty line or end of input. ``color``: the
    word to type bold (V2-13). The word typed goes into the activity log's copy of the screen
    (``activity.typed``), anything else typed does not."""
    answer = _ask(question, stdin=stdin, out=out, width=width, color=color)
    if answer is not None:          # end of input wrote its own line end
        activity.typed(out, answer if answer in words else None)
    if answer is not None and answer in words:
        going()
        return answer
    return None


def ask_line(question: str, *, stdin: TextIO, out: TextIO, attempts: int = 3) -> Optional[str]:
    """A non-empty line (a reason), asked again after an empty one; None after ``attempts`` empty
    answers or at end of input. The kept output (``activity.typed``) gets the line's end, never the
    answer (the rollback records its reason): the next question stood on the reason's line there."""
    for _ in range(attempts):
        answer = _ask(question, stdin=stdin, out=out)
        if answer is None:
            return None
        activity.typed(out, None)
        if answer:
            return answer
    return None


@dataclass(frozen=True)
class Ask:
    word: str                           # "yes" | "rollback" | "teardown" | "force" | "verify" | "delete"
    question: str                       # "Type yes to start it in the background"
    with_flag: tuple[Command, ...]      # the same command with its flag: the non-terminal next:
    declined: Optional[str] = None      # what Enter says, when "nothing changed" is not true (re-test P-23)


def confirmed_note(ask: Ask) -> str:
    """The non-terminal ``next:`` note: what the question offers, ``confirmed``: ``Type yes to
    delete them`` -> ``delete them, confirmed``."""
    offer = ask.question
    lead = f"Type {ask.word} to "
    if offer.startswith(lead):
        offer = offer[len(lead):]
    offer = offer.split(", or press Enter", 1)[0].rstrip(":. ")
    return f"{offer}, confirmed"


# A word of a command line as the shell splits it: unquoted characters, a backslash and the one
# after it, a single-quoted or a double-quoted piece (runnable.quote writes no other).
_WORD = re.compile(r"""(?:[^\s'"\\]+|\\.|'[^']*'|"(?:[^"\\]|\\.)*")+""")


def _without_yes(text: str) -> str:
    """``text`` without its ``--yes`` words, the rest as it was: only a word of its own, never
    ``--yes`` inside a quoted value (``--reason "stop --yes now"`` kept it out of the reason: the
    review of the safety batch, R2)."""
    kept: list[str] = []
    at = 0
    for word in _WORD.finditer(text):
        if word.group() == "--yes":
            kept.append(text[at:word.start()].rstrip(" "))
            at = word.end()
    return "".join(kept) + text[at:]


def unconfirmed(commands: Sequence[Command]) -> tuple[Command, ...]:
    """The commands without their ``--yes``: a person's, which show and ask (S4)."""
    return tuple(dataclasses.replace(command, text=_without_yes(command.text), confirmed=False)
                 for command in commands)


def previewed(report: Report, ask: Ask, *, piped: bool = False, **changes: Any) -> Report:
    """The preview without a terminal: its verdict after ``dry run: nothing changed; ``, and in
    ``next:`` the command with its flag, marked confirmed (S4). ``piped`` (``piped()``: standard
    input is a terminal, standard output is not): the verdict says why first, ``dry run: nothing
    changed: stdout is not a terminal (a pipe?); …``, ``next:`` is the same command without its
    flag (``run it without the pipe to be asked``), and the confirmed one follows under a second
    ``next:`` that says ``or`` (CRIT-08; the benchmark review of 2026-12-09, rank 10). ``changes``:
    more fields of the preview (``exit_code``, ``data``)."""
    flagged = tuple(dataclasses.replace(command, confirmed=True) for command in ask.with_flag)
    plain = unconfirmed(ask.with_flag)
    if not piped or not flagged or [c.text for c in plain] == [c.text for c in flagged]:
        return dataclasses.replace(report, verdict=f"{DRY_RUN}; {report.verdict_line}", next_note=confirmed_note(ask),
                                   next=flagged, **changes)
    return dataclasses.replace(report, verdict=f"{DRY_RUN}: {PIPED}; {report.verdict_line}", next_note=UNPIPED_NOTE,
                               next=plain, alternative_note=f"or {confirmed_note(ask)}", alternative=flagged,
                               **changes)


def declined(ask: Ask) -> str:
    return ask.declined or f"nothing changed: {ask.word} was not typed"


def declined_line(ask: Ask, *, color: bool = False) -> str:
    """``declined`` as the screen prints it: ``nothing changed:`` bold with ``color`` (a plan kept,
    V2-02), the rest plain."""
    return lead(declined(ask), color=color, phrases=False)


def preview_then_ask(report: Report, ask: Ask, *, yes: bool, out: TextIO, stdin: TextIO, verbose: bool = False,
                     color: bool = False, interactive: Optional[bool] = None, width: int = 76) -> Outcome:
    """The preview and the question of a command that changes something.

    ``yes``: ``go`` at once, nothing printed (the command prints its own result). In a terminal:
    the preview without its ``next:`` and More lines, then one blank line and the question
    (V2-13); the word typed is
    ``go``, anything else prints ``nothing changed: <word> was not typed`` and is ``declined``.
    Not a terminal: the preview with its verdict after ``dry run: nothing changed; `` and the
    command with its flag in ``next:``, marked confirmed (S4: it carries its confirmation on
    purpose), ``previewed``; when only ``stdin`` is a terminal (``piped``), the preview says why
    and names the command without its flag first (``previewed``). Callers exit 0 for
    ``declined``, and ``Leaf.previewed_exit`` (2) for ``previewed``, except rollback (D36: without
    a terminal it is the dry run). ``interactive`` None: judged from ``stdin`` and
    ``out`` (``interactive()``). It asks whatever the report says: a preview whose command would
    refuse is not passed here (it exits as the refusal does), unless the word accepts the failed
    checks (rollback's ``force``). ``width``: the screen's and the question's (76 for every
    caller since step 1c, S27)."""
    if yes:
        going()
        return "go"
    terminal = _interactive(stdin, out) if interactive is None else interactive
    if terminal:
        # The question is a section of its own, one blank line under the preview (V2-13, V2-04);
        # what the answer does follows it directly.
        out.write(render_text(report, verbose=verbose, color=color, show_next=False, more=False, width=width,
                              preview=True) + "\n\n")
        if ask_word(ask.question, [ask.word], stdin=stdin, out=out, width=width, color=color) == ask.word:
            return "go"
        out.write(declined_line(ask, color=color) + "\n")
        return "declined"
    preview = previewed(report, ask, piped=piped(stdin, out))
    out.write(render_text(preview, verbose=verbose, color=color, width=width) + "\n")
    return "previewed"


# --------------------------------------------------------------------------- the gate (S3)

GateMode = Literal["ask", "go", "preview"]


@dataclass(frozen=True)
class Gate:
    """How a command that changes something goes on after its preview: ``ask`` (a terminal: the
    preview, then a typed word), ``go`` (``--yes``, or an in-process caller: no question) or
    ``preview`` (no terminal and no ``--yes``: the preview only, nothing changed). The CLI's
    handler builds it (``gate_for``); a library function does what its gate says, and defaults to
    ``GO``. ``stdin`` and ``out`` None: ``sys.stdin`` and ``sys.stdout`` when it is used.
    ``color``: the CLI's color decision for ``out`` (``output.color_enabled`` with ``--no-color``),
    carried to the preview and to what the command prints after it (bold commands, painted labels
    and marks: R-A, R-C and R-D of the 2026-12-08 output batch); a library caller's gate has none."""

    mode: GateMode
    stdin: Optional[TextIO] = None
    out: Optional[TextIO] = None
    width: int = 76
    color: bool = False

    def __post_init__(self) -> None:
        if self.mode not in ("ask", "go", "preview"):
            raise ValueError(f"a gate is ask, go or preview, not {self.mode!r}")

    @property
    def input(self) -> TextIO:
        return sys.stdin if self.stdin is None else self.stdin

    @property
    def output(self) -> TextIO:
        return sys.stdout if self.out is None else self.out


GO = Gate("go")


def gate_for(*, yes: bool, stdin: Optional[TextIO] = None, out: Optional[TextIO] = None,
             environ: Optional[Mapping[str, str]] = None, color: bool = False) -> Gate:
    """``--yes``: go; a terminal (``interactive()``): ask; otherwise preview. ``color``: the CLI's
    decision for the output (``output.color_enabled`` with ``--no-color``; none by default)."""
    if yes:
        return Gate("go", stdin, out, color=color)
    if interactive(stdin, out, environ):
        return Gate("ask", stdin, out, color=color)
    return Gate("preview", stdin, out, color=color)


def through(gate: Gate, report: Report, ask: Ask, *, verbose: bool = False, color: bool = False) -> Outcome:
    """``preview_then_ask`` as the gate says, at the gate's width; in color when the caller or the
    gate says so."""
    return preview_then_ask(report, ask, yes=gate.mode == "go", out=gate.output, stdin=gate.input, verbose=verbose,
                            color=color or gate.color, interactive=gate.mode == "ask", width=gate.width)
