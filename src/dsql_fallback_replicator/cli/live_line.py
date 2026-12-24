# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""One live line on a terminal while a long step runs (STYLE rule 7; the 2026-12-07 output
review, findings F6 and F7): ``\\r\\033[K  ◌ <what>, <elapsed>`` on stderr, rewritten every
second and cleared before the screen goes on, so that the verdict is the first line left. The
setup scripts' ``live()`` is the same line in bash.

Without a terminal it prints nothing: the tests, a pipe and ``--json`` stay byte-identical. A
rollback's checks and a teardown's children (the trust report runs the rollback's checks, up to
30 minutes) were silent until they ended, which in an incident looks like a hung terminal. It
writes past ``activity_log_verbose``'s ``activity.Tee`` to the terminal itself, so the activity
log keeps the screen and never a repaint.

    with LiveLine(err, "saving the final status") as live:
        run_the_step()
        live.say("saving the final trust report")
    live.elapsed            # seconds the step took, terminal or not

A run that walks through several steps after its question counts them on its one line (decision
A of 2026-12-20, ``Steps``): ``  ◌ stopping replication (2 of 4 done), 41s``, n fixed when
the work starts, the time the run's. With color, the ticking time (the elapsed value and its `` of
about <estimate>``, or a countdown's ``<left> left``) is cyan and the ◌ dim (decision C of
2026-12-20, ``painted``); a fixed wait (``up to 1m 40s``) and the count stay plain.
"""

from __future__ import annotations

import errno
import re
import threading
import time
from collections.abc import Callable, Sequence
from types import TracebackType
from typing import Any, Optional, TextIO, Union

from .. import activity, calltrace
from .output import WIDTH, cells, dumb_terminal, format_duration, marked, paint

MARK = "◌"
CLEAR = "\r\033[K"
# After the elapsed time while a Ctrl-C leaves nothing half done (conventions §5): the checks
# before a question, a wait, a compare. The first part to go past 76 cells (decision A of
# 2026-12-20: then `` of about <estimate>``, and only then the words are cut).
SAFE = " · safe to Ctrl-C"
_DURATION = r"\d+[dhms](?: \d+[dhms])?"
# The ticking time of a line (decision C of 2026-12-20, colors 1): the elapsed value after the
# line's last ", " with its " of about <estimate>", or a countdown's "· <left> left"; at most one
# " · <hint>" after it to the end. A fixed wait ("up to 1m 40s") has no comma right before its
# figure, and the count "(2 of 5 done)" none after: neither ticks.
_TICKING = re.compile(rf"(?:, |· )(?P<time>(?P<took>{_DURATION})(?: of about {_DURATION}| left)?)(?=(?: · [^·]*)?$)")
# The count right before the time (decision A of 2026-12-20): a cut keeps it whole, as the time.
_COUNT = re.compile(r" \(\d+ of \d+ done[^()]*\)$")


class Steps:
    """The steps a run walks through after its question, on its one live line (decision A of
    2026-12-20): ``(k of n done)`` after the step's words. ``total`` (n) is fixed when the work
    starts: the steps the preview listed, plus a step of the run's own; ``done`` (k) the steps
    finished, a step not needed counted done, a resumed run's from what was done before. The time
    on the line is the run's, from here (one clock: a clock that starts again at each step reads
    as a restart, the retest of 2026-12-20, 15). A run of one step shows no count."""

    def __init__(self, total: int, *, done: int = 0, ticks: Callable[[], float] = time.monotonic) -> None:
        self.total = max(total, 0)
        self.done = min(max(done, 0), self.total)
        self.ticks = ticks
        self.began = ticks()

    def count(self) -> Optional[tuple[int, int]]:
        """``(k, n)`` for the line, or None for a run of one step."""
        return (self.done, self.total) if self.total > 1 else None

    def finished(self, steps: int = 1) -> None:
        """``steps`` more are done (never more than n)."""
        self.done = min(self.total, self.done + steps)

    @property
    def elapsed(self) -> float:
        return self.ticks() - self.began


def widest(took: str) -> str:
    """The widest text ``took`` (``format_duration``'s) gets while its first part stays: ``59s``
    under a minute, else that part and the widest second one (``6m 59s`` from ``6m`` on, ``1h
    59m``, ``2d 23h``). A line is fitted with it (the retest guide check of 2026-12-21): ``6m`` is
    shorter than ``6m 1s``, and a line near the limit got its hint back for the one second at each
    whole minute. So it keeps one shape for the whole minute (hour, day), and a part it dropped
    never comes back within it. An elapsed time only gets wider; a countdown may get a part back at
    the minute its first part loses a digit (``9m 59s left``)."""
    first = took.split(" ", 1)[0]
    return {"s": "59s", "m": f"{first} 59s", "h": f"{first} 59m", "d": f"{first} 23h"}.get(first[-1:], took)


def _widened(text: str) -> str:
    """``text`` with its ticking time at its widest (``widest``): what a form is measured with."""
    found = _TICKING.search(text)
    if found is None:
        return text
    return text[:found.start("took")] + widest(found.group("took")) + text[found.end("took"):]


def line_text(what: Union[str, Sequence[str]], took: str, *, count: Optional[tuple[int, int]] = None,
              about: str = "", safe: bool = False, width: int = WIDTH) -> str:
    """The live line's plain text (conventions §5): ``  ◌ <what>[ (k of n done)], <took>[ of about
    <about>][ · safe to Ctrl-C]``. ``what`` may be its forms, longest first. Past ``width`` cells
    (``output.cells``) it drops, in this order, `` · safe to Ctrl-C``, then `` of about``, then
    takes the what's next form, and only then cuts the last form's words (decision A of
    2026-12-20): the count and the time are never cut. Measured with ``took`` at its widest
    (``widest``), so that the shape holds for the whole minute (hour, day)."""
    head = f"  {MARK} "
    whats = [what] if isinstance(what, str) else (list(what) or [""])
    counted = f" ({count[0]} of {count[1]} done)" if count is not None else ""
    estimate = f" of about {about}" if about else ""
    tails = list(dict.fromkeys([estimate + (SAFE if safe else ""), estimate, ""]))
    wide = widest(took)
    for form in whats:
        for tail in tails:
            if cells(f"{head}{form}{counted}, {wide}{tail}") <= width:
                return f"{head}{form}{counted}, {took}{tail}"
    return head + fitted(whats[-1], width - cells(f"{head}{counted}, {wide}")) + f"{counted}, {took}"


def _cut(form: str, room: int) -> str:
    """A form's text cut to ``room`` cells as ``line_text`` cuts (decision A of 2026-12-20): the
    hint after its time and the time's `` of about`` go first, then the words before the count;
    the count and the time stay whole. A form with no ticking time is cut at its end. A
    countdown's ``· <left> left`` keeps its space before the ``·`` after cut words (``… · 3m 50s
    left``): ``fitted`` strips the lead's end before its ``…``, so the tail brings its own. The
    words get the room left with the time at its widest (``widest``), as ``line_text``'s."""
    found = _TICKING.search(form)
    if found is None:
        return fitted(form, room)
    took = found.group("time").split(" of about ")[0]
    room -= cells(widest(found.group("took"))) - cells(found.group("took"))
    lead, tail = form[:found.start()], form[found.start():found.start("time")] + took
    if tail.startswith("·"):
        lead, tail = lead.rstrip(), " " + tail
    counted = _COUNT.search(lead)
    if counted is not None:
        lead, tail = lead[:counted.start()], lead[counted.start():] + tail
    return fitted(lead, room - cells(tail)) + tail


def painted(text: str, *, color: bool) -> str:
    """The live line's text as a terminal gets it with ``color``: the ◌ dim (R-C of the 2026-12-08
    output batch) and its ticking time cyan, SGR 36, not bold (decision C of 2026-12-20, colors 1:
    ``_TICKING``). Painted after the text is fitted, so that a cut never parts a color."""
    if not color:
        return text
    found = _TICKING.search(text)
    if found is not None:
        text = (text[:found.start("time")] + paint(found.group("time"), "cyan", enabled=True)
                + text[found.end("time"):])
    return marked(text, color=True)


def gone(exc: BaseException) -> Optional[KeyboardInterrupt]:
    """The Hangup a write's error means when it is EIO, a live line's or any other
    (``TerminalStream``): the terminal went away while no SIGHUP ended the command
    (``main.terminal_gone``: its descriptors at /dev/null, exit 129, never a bug in dfr). None for
    any other error, which stays the caller's."""
    if not (isinstance(exc, OSError) and exc.errno == errno.EIO):
        return None
    from .main import terminal_gone      # main imports the commands that import this module

    return terminal_gone()


class TerminalStream:
    """A person's command's standard output or error while it is their terminal (``main.Hangups``
    puts it there): any write that finds the terminal gone (EIO, ``gone``) ends the command as a
    SIGHUP does, not only a live line's (3361eb0, the e2e of 2026-12-23). A question's line end at
    a session that closed, a ✓ line or the end screen met EIO as an OSError: ``a bug in dfr``, a
    crash file, and exit 120 once the exit's flush failed too. Standard input has no guard: a
    question's read that fails with EIO is no answer (``prompt.read_answer``), and its line end
    then finds the terminal gone here.

    The first such write in the command's thread raises the Hangup there, when it ends the command
    (``Hangups.ending``); after it, in a stop already under way (a signal, a Ctrl-C path) and in
    main's own words after the command (its report, the record), the text goes nowhere, so that
    they run to their end. In another thread (the watch's footer) and for any other error
    (ENOSPC) the error stays the caller's."""

    def __init__(self, target: TextIO) -> None:
        self.target = target

    def write(self, text: str) -> int:
        try:
            return self.target.write(text)
        except OSError as exc:
            if not self._lost(exc):
                raise
        return len(text)

    def flush(self) -> None:
        try:
            self.target.flush()
        except OSError as exc:
            if not self._lost(exc):
                raise

    def _lost(self, exc: OSError) -> bool:
        """Whether ``exc`` is the terminal gone; raises the Hangup when it ends the command."""
        if exc.errno != errno.EIO or threading.current_thread() is not threading.main_thread():
            return False
        from .main import Hangups

        hangups = Hangups.current
        ends = hangups is not None and hangups.ending(exc)
        hung = gone(exc)                    # its descriptors at /dev/null from here on
        if ends and hung is not None:
            raise hung from exc
        return True

    def __getattr__(self, name: str) -> Any:
        return getattr(self.target, name)


def terminal(stream: object) -> bool:
    """Whether ``stream`` is a terminal that takes the live line (False for a closed or odd one,
    and under ``TERM=dumb``, which prints ``ESC[K`` as text: ``output.cursor_ok``, V2-17; and while
    the call trace is on the screen, whose lines a repaint would wipe: ``calltrace.on_screen``)."""
    isatty = getattr(stream, "isatty", None)
    try:
        return bool(isatty and isatty()) and not dumb_terminal() and not calltrace.on_screen()
    except (OSError, ValueError):
        return False


class LiveLine:
    """``enabled`` None: when ``stream`` is a terminal. ``ticks``: the clock of the elapsed time
    (a test gives its own). Use it as a context manager; ``say`` changes what it says. ``color``:
    the ◌ dim and the ticking time cyan as it is painted (``painted``); ``text()`` stays plain.
    ``what`` may be its forms, longest first (``line_text``). ``steps``: the run's ``Steps``, whose
    count and clock the line shows (decision A of 2026-12-20); ``elapsed`` stays this step's.

    A terminal gone (a write fails with EIO: ``gone``) ends the command as a SIGHUP does: the
    write raises the Hangup, or the next ``say`` does when the second's tick found it, or the
    step's end when nothing said more. Nothing is written after it, so ``clear`` stays safe."""

    def __init__(self, stream: TextIO, what: Union[str, Sequence[str]] = "", *, enabled: Optional[bool] = None,
                 ticks: Callable[[], float] = time.monotonic, every: float = 1.0, color: bool = False,
                 form: Optional[Callable[[], Union[str, Sequence[str]]]] = None, safe: bool = False,
                 steps: Optional[Steps] = None) -> None:
        # The terminal itself, not activity_log_verbose's copy of it: a Tee says isatty() of its
        # terminal, and each repaint it kept became a line of the activity log, one a second.
        # The live line is the terminal's only (STYLE rule 7; the review of the K6 patch). Past
        # main's guard on it too (``TerminalStream``): the line finds a terminal gone itself.
        while isinstance(stream, (activity.Tee, TerminalStream)):
            stream = stream.target
        self.stream = stream
        self.color = color
        self.what = what
        # The whole text after the mark, made at each repaint, in place of ``<what>, <elapsed>``: a
        # wait that counts down (``waiting for the writes check (about 14:35 UTC) · 3m 50s left ·
        # Ctrl-C stops``; STYLE rule 33), or its lengths, longest first (``text``).
        self.form = form
        # `` · safe to Ctrl-C`` after the elapsed time (``SAFE``; ``say(…, safe=…)`` changes it).
        self.safe = safe
        self.steps = steps
        self.enabled = terminal(stream) if enabled is None else enabled
        self.ticks = ticks
        self.every = every
        self.started = ticks()
        self.ended: Optional[float] = None
        self.hung: Optional[KeyboardInterrupt] = None       # the terminal gone (``gone``)
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None

    @property
    def elapsed(self) -> float:
        """Seconds since the step began; once it ended, how long it took."""
        return (self.ended if self.ended is not None else self.ticks()) - self.started

    def text(self) -> str:
        """The line as it is painted, plain: ``  ◌ <what>[ (k of n done)], <elapsed>[ · safe to
        Ctrl-C]`` within 76 terminal cells (``output.cells``: ``·``, ``→``, ``…`` take 2 on an
        ambiguous-wide terminal, a Hangul name 2 a letter), fitted as ``line_text`` fits it
        (decision A of 2026-12-20: the hint goes first, the count and the time never). ``form``
        may give its text in several lengths, longest first: the first that fits with its time at
        its widest (``widest``) is painted (each tried with the hint, then without), else the last
        one cut before its count and time (``_cut``)."""
        head = f"  {MARK} "
        if self.form is not None:
            said = self.form()
            forms = (said,) if isinstance(said, str) else tuple(said)
            room = WIDTH - cells(head)
            for form in forms:
                for shown in ((form + SAFE, form) if self.safe else (form,)):
                    if cells(_widened(shown)) <= room:
                        return head + shown
            return head + _cut(forms[-1], room)
        seconds = self.steps.elapsed if self.steps is not None else self.elapsed
        return line_text(self.what, format_duration(seconds), count=self.steps.count() if self.steps else None,
                         safe=self.safe)

    def say(self, what: Union[str, Sequence[str]], *, safe: Optional[bool] = None) -> None:
        """Change what it says (``safe``: whether a Ctrl-C is safe now; None keeps it)."""
        self.what = what
        if safe is not None:
            self.safe = safe
        self._paint()

    def _paint(self) -> None:
        if self.hung is not None:
            raise self.hung
        if not self.enabled or not (self.what or self.form is not None):
            return
        with self._lock:
            if self._stop.is_set():
                return
            self._write(CLEAR + painted(self.text(), color=self.color))

    def _write(self, text: str) -> None:
        try:
            self.stream.write(text)
            self.stream.flush()
        except OSError as exc:
            self.hung = gone(exc)
            if self.hung is None:
                raise
            raise self.hung from exc

    def _tick(self) -> None:
        try:
            while not self._stop.wait(self.every):
                self._paint()
        except KeyboardInterrupt:
            pass                            # the terminal gone (``hung``): the command's thread ends it

    def __enter__(self) -> LiveLine:
        self.started, self.ended = self.ticks(), None
        self._stop = threading.Event()
        if self.enabled:
            self._paint()
            self._thread = threading.Thread(target=self._tick, name="live-line", daemon=True)
            self._thread.start()
        return self

    def clear(self) -> None:
        """Stop and erase the line (nothing to erase without a terminal)."""
        if self.ended is None:
            self.ended = self.ticks()
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
            self._thread = None
        if self.enabled and self.hung is None:
            with self._lock:
                self._write(CLEAR)

    def __exit__(self, kind: Optional[type[BaseException]], value: Optional[BaseException],
                 trace: Optional[TracebackType]) -> None:
        self.clear()
        if kind is None and self.hung is not None:
            raise self.hung                 # the tick found the terminal gone and nothing said more


def fitted(text: str, room: int) -> str:
    """``text`` cut to ``room`` terminal cells (``output.cells``), ``…`` in place of the rest."""
    if cells(text) <= room:
        return text
    kept, used, budget = [], 0, room - cells("…")
    for char in text:
        size = cells(char)
        if used + size > budget:
            break
        kept.append(char)
        used += size
    return "".join(kept).rstrip() + "…"


def took(seconds: float, *, at_least: float = 10.0) -> str:
    """`` (1m 42s)`` for a step that took ``at_least`` seconds or more, else nothing: a step's ✓
    keeps the time a person waited for it (as the setup scripts' steps do)."""
    return f" ({format_duration(seconds)})" if seconds >= at_least else ""


__all__ = ["CLEAR", "LiveLine", "MARK", "SAFE", "Steps", "TerminalStream", "fitted", "gone", "line_text", "painted",
           "terminal", "took", "widest"]
