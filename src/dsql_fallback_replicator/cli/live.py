# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""One live line on the host while a long step runs (STYLE rule 7; the 2026-12-07 output review,
findings F8 and CRIT-09), the way the admin shell's scripts keep one (``live()``): on the
terminal's stderr, ``\\r\\033[K  ◌ <what>, <elapsed>``, written again every second and taken away
before the screen, so that the verdict is the first line left on it.

Only on a real terminal (the stream's file descriptor is a tty) whose TERM is not dumb
(``output.cursor_ok``; V2-17: an Emacs shell prints ``ESC[K`` as text). Anything else gets nothing
new: a pipe, ``--json``; the tests' stand-in terminals (``isatty`` without a descriptor) and a
``TERM=dumb`` terminal keep the progress lines they always had (``progress_stream``).

``Live`` reads as a text stream too (``write``): each line written is the step it shows, so that
init's and check's progress (``_say``) need no change to use it.

The steps of a run after its question (dfr start's) are counted on the line (``counting``,
decision A of 2026-12-20): ``  ◌ checking that recent changes convert (1 of 3 done), 41s``, one
clock for them all. The text is ``live_line.line_text``'s and its paint ``live_line.painted``'s: the
◌ dim, the ticking time cyan (decision C of 2026-12-20), the count and the time never cut.
"""

from __future__ import annotations

import threading
import time
from types import TracebackType
from typing import Any, Callable, Optional, TextIO

from .. import activity, calltrace
from .live_line import Steps, TerminalStream, gone, line_text, painted
from .output import WIDTH, cursor_ok, format_duration

CLEAR = "\r\033[K"
MARK = "◌"
INTERVAL = 1.0
# A ✓ that took this long says how long (the scripts' step() does the same from 10 s on).
SAID_FROM = 10.0


def terminal(stream: Any) -> bool:
    """A real terminal for the live line: the stream's descriptor is a tty (a stand-in's
    ``isatty`` is not enough), and TERM is not dumb (``output.cursor_ok``). Not while the call
    trace is on the screen (``calltrace.on_screen``): the progress lines are printed as lines, the
    trace's between them (the review of batch D, D-UX-2)."""
    return cursor_ok(stream) and not calltrace.on_screen()


def _isatty(stream: Any) -> bool:
    try:
        return bool(stream.isatty())
    except (AttributeError, ValueError, OSError):
        return False


def took(seconds: float) -> str:
    """`` (6m 12s)`` after a ✓ that took ``SAID_FROM`` or more; else nothing."""
    return f" ({format_duration(seconds)})" if seconds >= SAID_FROM else ""


class Live:
    """The live line of one stream: ``show(what)`` starts a step (and the second's tick), ``clear``
    takes the line away; ``write`` takes text as a progress stream gets it. Thread-safe: the tick
    runs in a daemon thread, which ``clear`` stops. ``color``: the ◌ dim (R-C of the 2026-12-08
    output batch) and the ticking time cyan (decision C of 2026-12-20), painted after the line is
    fitted to ``width`` so that a cut never parts a color. ``steps``: the run's ``Steps`` once it
    counts them (``counting``). A terminal gone (EIO: ``live_line.gone``) ends the command as a
    SIGHUP does, at the next ``show``; ``clear`` never raises."""

    def __init__(self, stream: TextIO, *, width: int = WIDTH, interval: float = INTERVAL,
                 clock: Callable[[], float] = time.monotonic, color: bool = False) -> None:
        # The terminal itself, not activity_log_verbose's copy of it (as live_line.LiveLine): a Tee
        # says isatty() and fileno() of its terminal, and each repaint it kept became a line of the
        # activity log, one a second (dfr start's "starting, 3s" while systemd starts run; the
        # 2026-12-09 review of the visual style v2, SAFE-2). The log keeps the screen, never a repaint.
        # Past main's guard on it too (``TerminalStream``): the line finds a terminal gone itself.
        while isinstance(stream, (activity.Tee, TerminalStream)):
            stream = stream.target
        self.stream = stream
        self.color = color
        self.width = width
        self.interval = interval
        self.clock = clock
        self.what: Optional[str] = None
        self.since = 0.0
        self.steps: Optional[Steps] = None
        self.shown = False
        self.hung: Optional[KeyboardInterrupt] = None       # the terminal gone (``live_line.gone``)
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    # ------------------------------------------------------------------ a progress stream

    def write(self, text: str) -> int:
        for line in text.splitlines():
            if line.strip():
                self.show(line)
        return len(text)

    def flush(self) -> None:
        pass

    def isatty(self) -> bool:
        return True

    # ------------------------------------------------------------------ the line

    def counting(self, total: int, *, done: int = 0) -> Steps:
        """From now on the line counts the run's ``total`` steps, ``done`` of them done already
        (decision A of 2026-12-20): ``(k of n done)`` after each step's words, and the time since
        now, whatever step shows. The ``Steps`` returned is told each step that ends."""
        self.steps = Steps(total, done=done, ticks=self.clock)
        return self.steps

    def show(self, what: str, *, keep_clock: bool = False) -> None:
        """The step now running: ``checking DSQL…`` shows as ``  ◌ checking DSQL, 4s``.
        ``keep_clock``: the same stage goes on under this label (dfr start's two children, one
        ``checking the clone and DSQL`` stage: G06), its clock not started again; the first show
        of a step starts it anyway."""
        with self._lock:
            kept = keep_clock and self.what is not None
            self.what = what.strip().removesuffix("…").rstrip()
            if not kept:
                self.since = self.clock()
            self._draw()
        if self.hung is not None:
            raise self.hung
        if self._thread is None:
            self._stop.clear()
            self._thread = threading.Thread(target=self._tick, name="dfr-live-line", daemon=True)
            self._thread.start()

    def _draw(self) -> None:
        if self.what is None or self.hung is not None:
            return
        steps = self.steps
        took = format_duration(self.clock() - (steps.began if steps is not None else self.since))
        text = line_text(self.what, took, count=steps.count() if steps is not None else None, width=self.width)
        try:
            self.stream.write(CLEAR + painted(text, color=self.color))
            self.stream.flush()
        except (OSError, ValueError) as exc:    # the terminal went away: the screen says what happened
            self.hung = gone(exc)               # EIO: as a SIGHUP, at the next show
            return
        self.shown = True

    def _tick(self) -> None:
        while not self._stop.wait(self.interval):
            with self._lock:
                self._draw()

    def clear(self) -> None:
        """Take the line away (before the screen, a question or a step's ✓); the next ``show``
        starts again."""
        thread, self._thread = self._thread, None
        self._stop.set()
        if thread is not None:
            thread.join(timeout=2 * self.interval)
        with self._lock:
            if self.shown and self.hung is None:
                try:
                    self.stream.write(CLEAR)
                    self.stream.flush()
                except (OSError, ValueError) as exc:
                    self.hung = gone(exc)
            self.shown = False
            self.what = None

    def __enter__(self) -> "Live":
        return self

    def __exit__(self, kind: Optional[type[BaseException]], value: Optional[BaseException],
                 traceback: Optional[TracebackType]) -> None:
        self.clear()


def progress_stream(stream: Any, *, color: bool = False) -> Optional[Any]:
    """Where a command's progress goes: a ``Live`` line on a real terminal, the stream itself when
    it only says it is a terminal (the tests' stand-ins keep their lines), else None (a pipe).
    ``color``: the command's color decision (its ◌ dim)."""
    if terminal(stream):
        return Live(stream, color=color)
    return stream if _isatty(stream) else None


def done(progress: Any) -> None:
    """Before the screen: a live line is taken away; a stream of lines has nothing to take."""
    if isinstance(progress, Live):
        progress.clear()


__all__ = ["CLEAR", "Live", "done", "progress_stream", "terminal", "took"]
