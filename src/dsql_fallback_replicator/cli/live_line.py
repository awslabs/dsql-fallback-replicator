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
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Sequence
from types import TracebackType
from typing import Optional, TextIO, Union

from .. import activity, calltrace
from .output import WIDTH, cells, dumb_terminal, format_duration, marked

MARK = "◌"
CLEAR = "\r\033[K"
# After the elapsed time while a Ctrl-C leaves nothing half done (conventions §5): the checks
# before a question, a wait, a compare. Never cut: the what is cut first.
SAFE = " · safe to Ctrl-C"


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
    the ◌ dim as it is painted (R-C of the 2026-12-08 output batch); ``text()`` stays plain."""

    def __init__(self, stream: TextIO, what: str = "", *, enabled: Optional[bool] = None,
                 ticks: Callable[[], float] = time.monotonic, every: float = 1.0, color: bool = False,
                 form: Optional[Callable[[], Union[str, Sequence[str]]]] = None, safe: bool = False) -> None:
        # The terminal itself, not activity_log_verbose's copy of it: a Tee says isatty() of its
        # terminal, and each repaint it kept became a line of the activity log, one a second.
        # The live line is the terminal's only (STYLE rule 7; the review of the K6 patch).
        while isinstance(stream, activity.Tee):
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
        self.enabled = terminal(stream) if enabled is None else enabled
        self.ticks = ticks
        self.every = every
        self.started = ticks()
        self.ended: Optional[float] = None
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None

    @property
    def elapsed(self) -> float:
        """Seconds since the step began; once it ended, how long it took."""
        return (self.ended if self.ended is not None else self.ticks()) - self.started

    def text(self) -> str:
        """The line as it is painted: ``  ◌ <what>, <elapsed>``, ``what`` cut to fit 76 terminal
        cells (``output.cells``: ``·``, ``→``, ``…`` take 2 on an ambiguous-wide terminal, a Hangul
        name 2 a letter). ``form`` may give its text in several lengths, longest first: the first
        that fits is painted, else the last one cut. ``safe``: `` · safe to Ctrl-C`` at the end,
        never cut (the what, or the form, is cut first)."""
        head = f"  {MARK} "
        suffix = SAFE if self.safe else ""
        room = WIDTH - cells(head) - cells(suffix)
        if self.form is not None:
            said = self.form()
            forms = (said,) if isinstance(said, str) else tuple(said)
            for form in forms:
                if cells(form) <= room:
                    return head + form + suffix
            return head + fitted(forms[-1], room) + suffix
        tail = f", {format_duration(self.elapsed)}"
        return head + fitted(self.what, room - cells(tail)) + tail + suffix

    def say(self, what: str, *, safe: Optional[bool] = None) -> None:
        """Change what it says (``safe``: whether a Ctrl-C is safe now; None keeps it)."""
        self.what = what
        if safe is not None:
            self.safe = safe
        self._paint()

    def _paint(self) -> None:
        if not self.enabled or not (self.what or self.form is not None):
            return
        with self._lock:
            if self._stop.is_set():
                return
            self.stream.write(CLEAR + marked(self.text(), color=self.color))
            self.stream.flush()

    def _tick(self) -> None:
        while not self._stop.wait(self.every):
            self._paint()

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
        if self.enabled:
            with self._lock:
                self.stream.write(CLEAR)
                self.stream.flush()

    def __exit__(self, kind: Optional[type[BaseException]], value: Optional[BaseException],
                 trace: Optional[TracebackType]) -> None:
        self.clear()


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


__all__ = ["CLEAR", "LiveLine", "MARK", "SAFE", "fitted", "terminal", "took"]
