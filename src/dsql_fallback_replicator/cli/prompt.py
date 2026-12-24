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

The 2026-12-18 redesign (conventions §4 and §6, the phrases): one question form, ``Type <word> to
<verb> (Enter cancels):`` (``confirm_question``; a choice: ``… (Enter keeps it):``,
``choice_question``), one line of at most 70 cells. Anything but the word cancels:
``cancelled: nothing changed (got an empty line, not teardown)``, ``(got "y", not yes)`` on the
screen (``say_cancelled``; the record says ``another answer`` for a typed text), then one blank
line and ``next: [host] to go ahead after all, run it again:`` with ``Ask.again``. Without a
terminal: ``dry run: nothing changed (no terminal to ask in)`` (``NO_TERMINAL``), the same rows,
and ``next:`` with the ``--yes`` form under the question's offer alone (``offer_note``). Ctrl-C at a question: main prints the newline, then
``cancelled (Ctrl-C): nothing changed`` and the same next: (``again``); in a read-only wait or
watch, ``stopped (Ctrl-C): replication goes on`` (``watch_stopped``), a note in the record after a
watch's frame, whose verdict stays its line 1 (``record_stop``).
"""

from __future__ import annotations

import dataclasses
import errno
import os
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, Optional, TextIO, Union

from .. import activity
from ..runnable import Command
from .output import (CANCELLED_CTRL_C, NO_TERMINAL, NOTHING_CHANGED, READ_STOPPED, REPLICATION_GOES_ON, RUN_AGAIN,
                     after_ctrl_c, cells, lead, next_block)
from .report import Report, question_lines, render_text

NO_PROMPT_ENV = "DFR_NO_PROMPT"         # "1": never ask (the transient units, scripts in a pseudo-terminal)
DRY_RUN = "dry run: nothing changed"
# Why a person at a terminal was not asked (``piped``), and the note of the command that asks.
PIPED = "stdout is not a terminal (a pipe?)"
UNPIPED_NOTE = "run it without the pipe to be asked"

# The non-terminal preview's line 1 when standard input is a terminal and standard output a pipe.
PIPED_STATE = "dry run: nothing changed (stdout is a pipe, not a terminal)"
# The question's way out (conventions §4): a confirm cancels, a choice keeps what is there.
ENTER_CANCELS = "(Enter cancels)"
ENTER_KEEPS = "(Enter keeps it)"
QUESTION_MAX = 70                       # a question's cells, its colon and space included
# What came instead of the word (the phrases): the screen quotes a short typed text, the record
# never does (a password typed at the wrong prompt stays off the disk).
GOT_EMPTY = "an empty line"
GOT_NOTHING = "no answer"               # end of input
GOT_OTHER = "another answer"
QUOTED_MAX = 20                         # cells of a typed text the screen quotes

Outcome = Literal["go", "previewed", "declined"]

# What main() says after Ctrl-C (the 2026-12-07 output review, CRIT-01): whether this process asked
# a question, and whether a word that goes on was typed or the gate went on (main resets both).
asked = False
went_on = False
# The 2026-12-18 redesign's flags for main's Ctrl-C text (main resets them with ``reset``):
# ``told``: the command printed its own stop screen (start's ``stopped (Ctrl-C) at …``), main adds
# nothing; ``replication_on``: a read-only wait or watch last saw replication running (status
# sets it: ``stopped (Ctrl-C): replication goes on``), False: it was not, None: no such wait;
# ``again``: the command to run again after a cancel (``Ask.again``, or the command's own).
told = False
replication_on: Optional[bool] = None
again: tuple[Command, ...] = ()


@dataclass(frozen=True)
class Answer:
    """What a question got: ``text`` the line typed, stripped (None: end of input), ``word`` the
    word that goes on when it was typed (else None)."""

    text: Optional[str]
    word: Optional[str] = None

    @property
    def got(self) -> str:
        """What came, as the screen says it: ``an empty line``, ``no answer``, the text in quotes
        (``"y"``) when it is at most ``QUOTED_MAX`` printable cells, else ``another answer``."""
        if self.text is None:
            return GOT_NOTHING
        if not self.text:
            return GOT_EMPTY
        if self.text.isprintable() and '"' not in self.text and cells(self.text) <= QUOTED_MAX:
            return f'"{self.text}"'
        return GOT_OTHER

    @property
    def got_logged(self) -> str:
        """What came, as the record says it: never the typed text (``another answer``)."""
        if self.text is None:
            return GOT_NOTHING
        return GOT_EMPTY if not self.text else GOT_OTHER


# The last question's answer (``ask_for``), for a caller that printed the cancel itself.
last_answer: Optional[Answer] = None


def reset() -> None:
    global asked, went_on, told, replication_on, again, last_answer
    asked = went_on = told = False
    replication_on = None
    again = ()
    last_answer = None


def tell_own_stop() -> None:
    """This command printed its own Ctrl-C screen (``stopped (Ctrl-C) at …``): main prints nothing
    more after it."""
    global told
    told = True


def run_again(commands: Sequence[Command]) -> None:
    """The command a Ctrl-C at this command's question offers to run again (main's next:)."""
    global again
    again = tuple(commands)


def asking() -> None:
    """A question ``_ask`` does not put is on the screen (a password, which getpass reads): a Ctrl-C
    or a hangup there says nothing changed, as at any question not answered."""
    global asked
    asked = True


def going() -> None:
    """The word that goes on was given (or ``--yes``): a Ctrl-C from here may have changed
    something. A command with a gate of its own (configure's, a password typed twice) calls it too."""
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


def read_answer(stdin: TextIO, *, whole: bool = False) -> str:
    """The line typed at a question, "" at end of input, and also when the read fails with EIO.
    On Linux a read already waiting when the terminal's far side closed (a Session Manager idle
    timeout, a tab closed under sudo's use_pty) fails so, and only one begun after it reads end
    of input (the 2026-12-24 review, on AL2023's 6.18 kernel; macOS reads end of input both
    times): the question's line end written next meets the gone terminal and raises the Hangup
    (``live_line.TerminalStream``), not an OSError that became ``a bug in dfr``. At a terminal
    still there (a background job's read) it is no answer. Any other error stays the caller's.
    ``whole``: all of the input, not a line (``dfr config --file -``)."""
    try:
        return stdin.read() if whole else stdin.readline()
    except OSError as exc:
        if exc.errno != errno.EIO:
            raise
    return ""


def _ask(question: str, *, stdin: TextIO, out: TextIO, width: int = 76, color: bool = False) -> Optional[str]:
    global asked
    asked = True
    drop_pending_input(stdin)           # an answer typed before the question is not one (re-test P-4)
    out.write(question_lines(question, width=width, color=color))
    out.flush()
    answer = read_answer(stdin)
    if not answer:                      # end of input (read_answer): the cursor is still after the question
        out.write("\n")
        return None
    return answer.strip()


def choice(question: str) -> bool:
    """``question`` is a choice asked before the preview (``choice_question``: it ends with ``(Enter
    keeps it)``): its word changes nothing yet, the preview and its confirm word come after it."""
    return question.rstrip(": ").endswith(ENTER_KEEPS)


def ask_for(question: str, words: Sequence[str], *, stdin: TextIO, out: TextIO, width: int = 76,
            color: bool = False, goes: Optional[bool] = None) -> Answer:
    """Prints ``<question>: `` (R11) after dropping what was typed before it, and reads one line:
    an ``Answer`` with the word when it is one of ``words`` exactly after strip, and the text typed
    either way (None at end of input), for the cancel's ``got …``. ``color``: the word to type
    bold (V2-13). The word typed goes into the activity log's copy of the screen
    (``activity.typed``), anything else typed does not. Kept as ``last_answer``.

    ``goes``: the word typed lets the command change something (``going``: a Ctrl-C after it may
    have changed something). None: True, except for a choice (``choice``: ``(Enter keeps it)``),
    whose word changes nothing yet, so that a Ctrl-C at the confirm question after it still says
    ``cancelled (Ctrl-C): nothing changed``."""
    global last_answer
    text = _ask(question, stdin=stdin, out=out, width=width, color=color)
    word = text if text is not None and text in words else None
    if text is not None:            # end of input wrote its own line end
        activity.typed(out, word)
    if word is not None and (not choice(question) if goes is None else goes):
        going()
    last_answer = Answer(text, word)
    return last_answer


def ask_word(question: str, words: Sequence[str], *, stdin: TextIO, out: TextIO, width: int = 76,
             color: bool = False, goes: Optional[bool] = None) -> Optional[str]:
    """``ask_for``'s word: the word typed when it is one of ``words``; None for another word, an
    empty line or end of input (``last_answer`` has what came)."""
    return ask_for(question, words, stdin=stdin, out=out, width=width, color=color, goes=goes).word


def ask_line(question: str, *, stdin: TextIO, out: TextIO, attempts: int = 3) -> Optional[str]:
    """A non-empty line (a reason), asked again after an empty one; None after ``attempts`` empty
    answers or at end of input. The kept output (``activity.typed``) gets the line's end, never the
    answer (the rollback records its reason): the next question stood on the reason's line there.

    A command asks it after its word and before it changes anything (unfreeze's reason): until the
    line is given, a Ctrl-C or a hangup still says nothing changed (``went_on`` waits for it)."""
    global went_on
    went_on = False
    for _ in range(attempts):
        answer = _ask(question, stdin=stdin, out=out)
        if answer is None:
            return None
        activity.typed(out, None)
        if answer:
            going()
            return answer
    return None


def confirm_question(word: str, verb: Optional[str] = None, *, once: Optional[str] = None) -> str:
    """The one question form (conventions §4), without its colon (``question_lines`` adds it):
    ``Type teardown to delete them (Enter cancels)``; ``once``, a precondition in place of the
    verb: ``Type yes once the migration's replication has stopped (Enter cancels)``. One line of
    at most ``QUESTION_MAX`` cells with its colon: keep the verb short."""
    if once:
        body = once if once.startswith("once ") else f"once {once}"
    elif verb:
        body = f"to {verb}"
    else:
        raise ValueError("a question says what the word does (verb) or when to type it (once)")
    return f"Type {word} {body} {ENTER_CANCELS}"


def choice_question(word: str, verb: str) -> str:
    """A choice that changes what happens, asked before the preview (conventions §4): ``Type
    delete to delete the clone too (Enter keeps it)``; Enter keeps what is there, and goes on."""
    return f"Type {word} to {verb} {ENTER_KEEPS}"


@dataclass(frozen=True)
class Ask:
    word: str                           # "yes" | "rollback" | "teardown" | "force" | "verify" | "delete"
    question: str                       # "Type yes to start it in the background (Enter cancels)"
    with_flag: tuple[Command, ...]      # the same command with its flag: the non-terminal next:
    declined: Optional[str] = None      # what Enter says, when "nothing changed" is not true (re-test P-23)
    # The command a cancel offers to run again (``next: [host] to go ahead after all, run it
    # again:``); none: the cancel line alone.
    again: tuple[Command, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "with_flag", tuple(self.with_flag))
        object.__setattr__(self, "again", tuple(self.again))


def offer_note(ask: Ask) -> str:
    """The non-terminal preview's ``next:`` note (G06): what the question offers, no tail: ``Type
    yes to delete them (Enter cancels)`` -> ``delete them``; ``Type yes once X`` -> ``once X``.
    The dry run's line 1 already says nothing changed, and the command carries its flag."""
    offer = ask.question
    head = f"Type {ask.word} "
    if offer.startswith(head):
        offer = offer[len(head):].removeprefix("to ")
    offer = offer.split(", or press Enter", 1)[0].rstrip(":. ")
    for way in (ENTER_CANCELS, ENTER_KEEPS):
        offer = offer.removesuffix(way).rstrip(":. ")
    return offer


def confirmed_note(ask: Ask) -> str:
    """``offer_note`` with ``, confirmed`` (S4): ``delete them, confirmed``. A --json preview's
    ``next.note`` and a piped preview's second next: (``or delete them, confirmed``), where the
    command without its flag comes first."""
    return f"{offer_note(ask)}, confirmed"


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
    """The preview without a terminal. The screen's line 1 is ``dry run: nothing changed (no
    terminal to ask in)`` (``NO_TERMINAL``; ``Report.state``), then the same rows, and ``next:``
    the command with its flag (marked confirmed: S4, ``"confirmed": true`` in --json) under the
    question's offer alone (``offer_note``, G06: line 1 says it is a dry run). A preview headed
    ``would …:`` (``output.preview_header``, as its ``state``) loses that header: the rows follow
    line 1 directly (conventions §4; G04, G06, G11: "the rows without their header"). An older
    preview whose line 1
    is a verdict (``dlq purge would delete 12 …``) keeps it under line 1: it says what the rows
    are. The screen's own next: phrase, value and closing (``next_label``, ``next_value``,
    ``closing``) give way to the confirmed command. The document's verdict keeps its form (``dry
    run: nothing changed; <verdict>``: --json is unchanged). ``piped`` (``piped()``: standard input
    is a terminal, standard output is not): line 1 says so (``PIPED_STATE``), ``next:`` is the same
    command without its flag (``run it without the pipe to be asked``), and the confirmed one
    follows in the full rendering under a second ``next:`` that says ``or`` (CRIT-08; the document
    names both). ``changes``: more fields of the preview (``exit_code``, ``data``)."""
    flagged = tuple(dataclasses.replace(command, confirmed=True) for command in ask.with_flag)
    plain = unconfirmed(ask.with_flag)
    shown = report.screen_line
    under = "" if shown.startswith("would ") else f"\n{shown}"
    for name in ("next_label", "next_value", "closing"):
        changes.setdefault(name, None)
    if not piped or not flagged or [c.text for c in plain] == [c.text for c in flagged]:
        changes.setdefault("state", f"{NO_TERMINAL}{under}")
        return dataclasses.replace(report, verdict=f"{DRY_RUN}; {report.verdict_line}", next_note=offer_note(ask),
                                   next=flagged, **changes)
    changes.setdefault("state", f"{PIPED_STATE}{under}")
    return dataclasses.replace(report, verdict=f"{DRY_RUN}: {PIPED}; {report.verdict_line}", next_note=UNPIPED_NOTE,
                               next=plain, alternative_note=f"or {confirmed_note(ask)}", alternative=flagged,
                               **changes)


def cancelled_text(expected: str, answer: Optional[Answer] = None, *, logged: bool = False) -> str:
    """``cancelled: nothing changed (got an empty line, not teardown)`` (the phrases):
    ``expected`` the word (or what was asked for: ``a reason``), ``answer`` what came (its
    ``got``; ``logged``: its record form, ``got_logged``). No answer known: ``cancelled: nothing
    changed (not <expected>)``."""
    if answer is None:
        return f"cancelled: {NOTHING_CHANGED} (not {expected})"
    got = answer.got_logged if logged else answer.got
    return f"cancelled: {NOTHING_CHANGED} (got {got}, not {expected})"


def declined(ask: Ask, answer: Optional[Answer] = None, *, logged: bool = True) -> str:
    """What a question not answered with its word says: ``Ask.declined`` when given (nothing
    changed is not true), else ``cancelled_text`` with ``answer`` (``last_answer`` when None),
    in its record form unless ``logged`` is False (a screen only: ``say_cancelled``)."""
    if ask.declined:
        return ask.declined
    return cancelled_text(ask.word, answer if answer is not None else last_answer, logged=logged)


def declined_line(ask: Ask, *, color: bool = False, answer: Optional[Answer] = None) -> str:
    """``declined`` as a line to print with ``out.write``: ``cancelled:`` bold with ``color`` (a
    plan kept), the rest plain. The record's form (no typed text in it, since what is written to
    ``out`` is kept); ``say_cancelled`` quotes the typed text on the screen only."""
    return lead(declined(ask, answer), color=color, phrases=False)


def cancelled_lines(ask: Union[Ask, str], answer: Optional[Answer] = None, *, again: Optional[Sequence[Command]] = None,
                    color: bool = False, logged: bool = False) -> list[str]:
    """A cancel's screen (conventions §6): the cancelled line, then (with a command to run again:
    ``again``, else ``Ask.again``) one blank line and ``next: [host] to go ahead after all, run it
    again:`` with it. ``ask``: the Ask, or the word alone. ``logged``: the record's form."""
    word = ask if isinstance(ask, str) else ask.word
    custom = None if isinstance(ask, str) else ask.declined
    answer = answer if answer is not None else last_answer
    said = custom or cancelled_text(word, answer, logged=logged)
    commands = tuple(again) if again is not None else (() if isinstance(ask, str) else ask.again)
    lines = [lead(said, color=color, phrases=False)]
    if commands:
        lines += ["", *next_block(RUN_AGAIN, commands, color=color)]
    return lines


def say_cancelled(out: TextIO, ask: Union[Ask, str], answer: Optional[Answer] = None, *,
                  again: Optional[Sequence[Command]] = None, color: bool = False) -> None:
    """Write a cancel's screen (``cancelled_lines``) to ``out``: the typed text quoted on the
    terminal only, ``another answer`` in the record (``activity.show``); line 1 recorded as the
    command's (``activity.said``, the record's form)."""
    screen = cancelled_lines(ask, answer, again=again, color=color)
    logged = cancelled_lines(ask, answer, again=again, logged=True)
    activity.said(logged[0])
    text = "\n".join(screen) + "\n"
    full = "\n".join(logged) + "\n"
    activity.show(out, text, full=None if text == full else full)


def interrupted_lines(*, color: bool = False) -> list[str]:
    """Main's text for a Ctrl-C at a question (after the newline): ``cancelled (Ctrl-C): nothing
    changed``, then the next: to run it again (``again``) when one is known."""
    lines = [lead(CANCELLED_CTRL_C, color=color, phrases=False)]
    if again:
        lines += ["", *next_block(RUN_AGAIN, again, color=color)]
    return lines


def watch_stopped(*, replication_on: Optional[bool] = None) -> str:
    """A read-only wait's or watch's Ctrl-C line (status --wait / --watch): ``stopped (Ctrl-C):
    replication goes on`` when the last look saw it running (``replication_on``, the module's
    flag when None), else ``stopped (Ctrl-C): nothing changed``."""
    running = globals()["replication_on"] if replication_on is None else replication_on
    return REPLICATION_GOES_ON if running else READ_STOPPED


def look_said() -> bool:
    """Whether the line 1 recorded last is a status look's (``READY  …``, ``DEGRADED  …``:
    ``activity.STATUS_WORDS``): a watch's frame's verdict, which its stop must not replace."""
    return (activity.said_text() or "").split(" ", 1)[0] in activity.STATUS_WORDS


def record_stop(line: str) -> None:
    """A read-only wait's or watch's stop in the record (``dfr logs --activity``, G09): after a
    watch's frame, its verdict stays line 1 (the row reads ``DEGRADED``, never a red ``stopped``)
    and the stop is a note; before any frame the stop is line 1, and so it is for a wait, which
    says its verdict only when it ends (a wait stopped by Ctrl-C did not finish)."""
    if look_said():
        activity.note(line)
    else:
        activity.said(line)


def say_watch_stopped(stream: TextIO, *, replication_on: Optional[bool] = None, color: bool = False) -> None:
    """The newline first (the ``^C`` stays on the footer's line), then ``watch_stopped``; for the
    caller that catches the Ctrl-C itself. In the record a note after the last frame's verdict,
    else line 1 (``record_stop``)."""
    after_ctrl_c(stream)
    line = watch_stopped(replication_on=replication_on)
    record_stop(line)
    stream.write(lead(line, color=color, phrases=False) + "\n")
    tell_own_stop()


def preview_then_ask(report: Report, ask: Ask, *, yes: bool, out: TextIO, stdin: TextIO, verbose: bool = False,
                     color: bool = False, interactive: Optional[bool] = None, width: int = 76) -> Outcome:
    """The preview and the question of a command that changes something.

    ``yes``: ``go`` at once, nothing printed (the command prints its own result). In a terminal:
    the preview without its ``next:`` (its full rendering kept in the record), then one blank line
    and the question (V2-13); the word typed is ``go`` (the result's line 1 goes right under the
    typed word), anything else prints ``cancelled: nothing changed (got …, not <word>)`` and
    ``Ask.again``'s next: (``say_cancelled``) and is ``declined``. Not a terminal: ``dry run:
    nothing changed (no terminal to ask in)``, the same rows and the command with its flag in
    ``next:``, marked confirmed (S4: it carries its confirmation on purpose), ``previewed``; when
    only ``stdin`` is a terminal (``piped``), line 1 says so and next: names the command without
    its flag (``previewed``). Callers exit 0 for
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
        if ask.again:
            run_again(ask.again)        # a Ctrl-C at the question offers it too (main)
        # The question is a section of its own, one blank line under the preview (V2-13, V2-04);
        # what the answer does follows it directly.
        screen = render_text(report, verbose=verbose, color=color, show_next=False, width=width, preview=True)
        full = None if verbose else render_text(report, verbose=True, show_next=False, width=width, preview=True)
        activity.show(out, screen + "\n\n", full=None if full is None else full + "\n\n")
        answer = ask_for(ask.question, [ask.word], stdin=stdin, out=out, width=width, color=color)
        if answer.word == ask.word:
            return "go"
        say_cancelled(out, ask, answer, color=color)
        return "declined"
    preview = previewed(report, ask, piped=piped(stdin, out))
    activity.said(preview.screen_line)
    screen = render_text(preview, verbose=verbose, color=color, width=width)
    full = None if verbose else render_text(preview, verbose=True, width=width)
    activity.show(out, screen + "\n", full=None if full is None else full + "\n")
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
