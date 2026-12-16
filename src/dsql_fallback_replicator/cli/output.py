# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Formatting shared by every command: color, times, durations, counts, error messages, and the
items (``Check``) with their remedies: a note and the commands, each on a line of its own (D1).

The helpers every screen uses (the 2026-12-07 output review, STYLE rules 3 and 4; findings X15,
X10, X11, S16, F16, S10, NEXT-3):

- ``count(n, noun, plural=None, *, number=None)``: ``1 table``, ``2 tables``, ``1,204 records``,
  ``3 entries`` (``plural``), ``1.2 M rows`` (``number``, the figure as written). No ``(s)`` on a
  screen (X15); a module's own ``_count`` / ``_n`` may call it.
- ``when(moment, now, *, ago=True)``: a moment a person reads, ``HH:MM UTC`` today and
  ``YYYY-MM-DD HH:MM UTC`` another day, with `` (5m ago)`` or `` (in 6d 23h)`` after it unless
  ``ago`` is False (X10, X11, S16). Never ``isoformat()`` on a human screen; JSON stays ISO, and an
  SNS notice keeps the absolute time (``ago=False``).
- ``format_duration(seconds)``: every duration, two units with no space inside one: ``4s``,
  ``1m 15s``, ``3d 2h`` (the scripts' ``dur()`` in bash). Kinesis retention stays in hours
  (``168h``), the AWS and configuration unit.
- ``prose_lines`` and ``command_lines`` wrap with ``glued``: a date never parts from its time
  (``2026-12-05 08:00 UTC``), a time from ``UTC``, a relative time (``(3d 2h ago)``) from itself,
  and a guide citation (``(getting started, Create the clone)``, ``(runbook, …)``) stays whole,
  the way configure's NEXT_SETUP is worded and install.sh's GLUE joins a build (F16, NEXT-3). A
  ``next:`` note keeps hang 0 (F16, S10: the skeptics upheld the layout). A module that wraps
  with ``textwrap`` itself wraps ``glued(text)`` and gives each line to ``unglued``.
- ``next_lines(note, commands, *, here="host", block=(), then_note=None, then=())``: a screen's
  ``next:`` step at column 0 as ``dfr`` alone prints it, an admin shell block (the bootstrap
  block) included; the "not yet" screens of status, init, check and the dry run print theirs
  with it, through ``host_state.NotYet.next_lines`` (NS1). The block's heading never ends a line
  at a colon of its note (``the tools in ~/dfr-setup are older than this host's: write them
  again``): a line ending in ``:`` reads as the end of the label, the commands below it.
- ``format_error``: the error form (the 2026-12-07 output review, STYLE rule 6; findings E1, E9):
  ``error:`` (none for a "not yet", ``host_state.NotYet``: a planned state is no error), the why,
  AWS's whole answer (``ReplicatorError.detail``) only with ``verbose``, then ``next:``. A why of
  several lines (one problem each, an invalid configuration's) continues each of them 2 columns in,
  so that a wrapped half never reads as the next problem.

The blocks a person copies (the 2026-12-08 output batch, R-A, R-C and R-D, the user's choice):

- ``copy_block``: each machine's commands under one label, and each admin shell block (bootstrap,
  tools-only), is one block; 2 or more printed lines (continuations counted) go between
  ``  -- copy from here: 23 lines ---…`` and ``  -- to here ---…`` (``copy_marker``: ASCII, to
  column 76 exactly, 2 columns left of the block, at column 0 for a block at column 0). The lines
  between are what they were, byte for byte. ``command_lines``, ``next_lines`` and
  ``format_error`` make their blocks so; a module that prints commands itself gives them to
  ``copy_block``. An SNS notice and the journal get none (``markers`` / ``screen`` False), and
  neither do scripts, YAML, SQL, JSON, configuration listings and live lines.
- A command that asks (``runnable.asks``: a question, a password, a pager, an editor, a SQL
  session, or one that runs until Ctrl-C) is always the last line of its block: pasted with
  lines after it into a shell without bracketed paste, it reads them as its answer or its keys.
  ``steps`` cuts a machine's commands after each one (and after a listing before the change of
  what it lists: a person's step lies between), and ``command_lines`` prints what follows under
  ``then:``, with what its step does (``step_note``: the asking-last rule, as dfr-fetch's less
  and its run line since the packed transport's OPV-1).
- With ``color`` (``color_enabled`` of the stream the screen goes to: a terminal, no NO_COLOR, no
  ``--no-color``), each command line is bold and each marker dim, line by line (a line copied
  alone is whole); ``next:`` and ``then:`` bold cyan, ``[admin shell]`` bold magenta and
  ``[host]`` bold blue (``labelled``); a step's or an item's mark in its color (``mark``,
  ``marked``: ✓ green, ✗ red, ! yellow, · and ◌ dim), never its text. Without color, the same
  text plain; ``--json``, files, scripts and the activity log never get a color (the log keeps
  the plain text, ``activity.output_lines``). Widths are measured on the plain text.
- ``apart``: exactly one blank line before a screen's first ``next:`` (none at the top of the
  output, never two); ``then:`` follows its block without one.
- ``section_lines``: a report's section holds plain lines (``--json`` keeps them as they are); the
  ``next:`` and ``then:`` blocks among them (a "not yet" step's) are marked and painted as the
  screen prints them.

Weight (the 2026-12-09 visual style v2, V2-01, V2-02, V2-09, V2-13 and V2-17; STYLE rule 15):

- ``lead``: a headline's or a verdict's first line with only its lead painted, in the role V2-02's
  outcome table gives it (``ROLE_COLORS``): a lead that opens the line with its colon (``error:``,
  ``not yet:``, ``taken down:``, ``started:``, ``not started:``, ``dry run:``) or the outcome
  phrase after the subject (``init passed``, ``check: run would not start yet``). ok is green and
  look yellow, never bold; fail bold red; planned (not yet, a preview, a decline, finished as
  planned) bold with no hue. An ok word takes the look hue when the screen shows a ``!`` or ``✗``
  (``look``), and a preview before a question is never green (``preview``). The rest of the line
  stays plain.
- ``cited``: the guide citations of a line dim, each whole (the glue keeps it on one line);
  ``quiet``: a whole line dim after its indent (``More:``, the watch footer).
- ``question_lines`` (report) paints the word to type bold, and nothing else of the question.
- ``color_enabled`` is False under ``TERM=dumb`` too, and ``cursor_ok`` (a real terminal whose
  TERM is not dumb) gates the cursor movement: the live line and the watch's redraw."""

from __future__ import annotations

import math
import os
import re
import sys
import unicodedata
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from itertools import groupby
from typing import Literal, Optional, TextIO

from .. import __version__
from ..errors import ReplicatorError
from ..redact import redact
from ..runnable import HOST_CONFIG, Command, Where, _words, asks, in_rehearsal, without_context, wrap_command

_COLORS = {"green": "32", "yellow": "33", "red": "31", "cyan": "36", "bold": "1", "dim": "2",
           "bold red": "1;31", "bold cyan": "1;36", "bold magenta": "1;35", "bold blue": "1;34"}
# Every printed line fits 76 columns (S27): an 80-column terminal never wraps one, also with the two
# columns a copy adds. One word (an ARN, a host name) may stand alone longer.
WIDTH = 76
# Color as a terminal gets it (SGR): taken out wherever plain text is measured or kept.
SGR = re.compile(r"\x1b\[[0-9;]*m")


def dumb_terminal(environ: Optional[Mapping[str, str]] = None) -> bool:
    """TERM is exactly ``dumb`` (an Emacs shell: it shows SGR, but prints ``ESC[K`` and ``ESC[H`` as
    text): no color and no cursor movement (V2-17). An unset or empty TERM changes nothing."""
    environ = os.environ if environ is None else environ
    return environ.get("TERM") == "dumb"


def color_enabled(stream: TextIO, *, no_color: bool = False, environ: Optional[Mapping[str, str]] = None) -> bool:
    """Color only for an interactive terminal, and never when NO_COLOR or --no-color is set (21-5),
    nor under ``TERM=dumb`` (V2-17)."""
    environ = os.environ if environ is None else environ
    if no_color or environ.get("NO_COLOR") or dumb_terminal(environ):
        return False
    isatty = getattr(stream, "isatty", None)
    return bool(isatty and isatty())


def cursor_ok(stream: object, *, environ: Optional[Mapping[str, str]] = None) -> bool:
    """Cursor movement (the live line's ``\\r\\033[K``, the watch's redraw): a real terminal, the
    stream's descriptor a tty (a stand-in's ``isatty`` is not enough), whose TERM is not dumb
    (V2-17). Under ``TERM=dumb`` there is no live line, and ``--watch`` adds each screen after the
    last."""
    if dumb_terminal(environ):
        return False
    try:
        return os.isatty(stream.fileno())   # type: ignore[attr-defined]
    except (AttributeError, ValueError, OSError):
        return False


def paint(text: str, color: str, *, enabled: bool) -> str:
    if not enabled:
        return text
    return f"\x1b[{_COLORS[color]}m{text}\x1b[0m"


def plain(text: str) -> str:
    """``text`` without its color: what a width is measured on, and what a file or a log keeps."""
    return SGR.sub("", text)


def cells(text: str) -> int:
    """The columns ``text`` takes on a terminal (V2-16), measured on its plain text: 0 for a
    combining or zero-width character, 2 for an East Asian Wide, Fullwidth or Ambiguous one (a
    Hangul or CJK table name; ``·``, ``→``, ``…``, ``—``), 1 otherwise. So the 76 columns hold on a
    Korean or CJK terminal set to ambiguous-wide too; a narrow terminal only gets a little room
    to spare. The admin shell's scripts count code points (bash's ``${#}``): this is the host's."""
    width = 0
    for char in plain(text):
        if unicodedata.combining(char) or unicodedata.category(char) in ("Mn", "Me", "Cf"):
            continue
        width += 2 if unicodedata.east_asian_width(char) in ("W", "F", "A") else 1
    return width


def padded(text: str, width: int) -> str:
    """``text`` with spaces after it up to ``width`` cells (``cells``): a label or a key column, as
    ``f"{text:<{width}}"`` pads ASCII, so that a Hangul table name keeps its values aligned."""
    return text + " " * max(0, width - cells(text))


def rows(lines: Sequence[str], columns: int) -> int:
    """The terminal rows ``lines`` take at ``columns``: a line wider than the terminal wraps,
    ``ceil(cells / columns)`` rows (one for an empty line). What caps ``status --watch``'s frame
    (V2-14)."""
    return sum(max(1, math.ceil(cells(line) / max(1, columns))) for line in lines)


def _after_indent(line: str, color: str, *, enabled: bool) -> str:
    """``line`` with its text painted and its indent left as it is: a line copied alone is whole
    (each line starts and ends its own color), and ``line.startswith("    ")`` still holds."""
    text = line.lstrip(" ")
    if not enabled or not text:
        return line
    return line[:len(line) - len(text)] + paint(text, color, enabled=True)


# The marks of a step or an item (R-C of the 2026-12-08 output batch): only the mark is painted,
# never its text, so that the text reads on any terminal theme. ◌ is the live line's (live.MARK).
MARK_COLORS = {"✓": "green", "✗": "red", "!": "yellow", "·": "dim", "◌": "dim"}
_STEP_MARK = re.compile(r"(?P<indent> *)(?P<mark>[✓✗!·◌])(?= |$)")


def mark(glyph: str, *, color: bool) -> str:
    """A step's or an item's mark (``✓``, ``✗``, ``!``, ``·``, ``◌``) in its color, when ``color``."""
    tint = MARK_COLORS.get(glyph)
    return paint(glyph, tint, enabled=color) if tint else glyph


def marked(line: str, *, color: bool) -> str:
    """A step line (``  ✓ the resync stopped``) with its mark painted, when ``color``: the mark
    that starts it after its indent, and nothing else of the line."""
    found = _STEP_MARK.match(line)
    if not color or found is None:
        return line
    return found.group("indent") + mark(found.group("mark"), color=True) + line[found.end():]


# The outcome table (V2-02 of the 2026-12-09 visual style v2): each verdict word or phrase has one
# role on every screen, and each role one paint. ok and look are never bold: macOS Terminal and
# iTerm2 show bold as the bright color by default, and bright green or yellow is nearly invisible
# on white. fail is bold red, which reads on white and on black. A planned state (not yet, a
# preview before a question, a decline, finished as planned) is bold with no hue. The marks keep
# their own colors (MARK_COLORS) whatever the verdict.
ROLE_COLORS = {"ok": "green", "look": "yellow", "fail": "bold red", "planned": "bold"}
Role = Literal["ok", "look", "fail", "planned"]


def role_color(role: Role, *, look: bool = False, preview: bool = False) -> str:
    """The paint of ``role``: an ok word on a screen that shows a ``!`` or ``✗`` (``look``) takes
    the look hue; a preview before a question (``preview``) is a plan, never green or yellow."""
    if preview and role in ("ok", "look"):
        return ROLE_COLORS["planned"]
    if look and role == "ok":
        return ROLE_COLORS["look"]
    return ROLE_COLORS[role]


# The leads that open a line (V2-01): painted with their colon, in their role. ``stopped:`` is not
# among them: dfr stop's result (ok) and configure's decline (planned) both open with it, and each
# paints its own (``own_lead``).
_LEADS: dict[str, Role] = {
    "error:": "fail", "cannot tell:": "fail",
    "not yet:": "planned", "no clone yet:": "planned", "no clone was made:": "planned",
    "no configuration yet:": "planned", "taken down:": "planned",
    "teardown in progress:": "planned", "not started yet:": "planned",
    "dry run:": "planned", "nothing changed:": "planned", "nothing ran:": "planned",
    "started:": "ok", "restarted:": "ok", "unfrozen:": "ok", "not started:": "fail", "not restarted:": "fail",
}
_LEAD = re.compile("|".join(re.escape(lead) for lead in sorted(_LEADS, key=len, reverse=True)))
# The outcome phrases after a verdict's subject (``init passed``, ``resync done``), first match
# first: a longer phrase before the shorter one it holds. ``would <verb>`` is a preview's plan;
# ``would start`` is ok in check (no question follows) and planned in start's preview (``preview``).
_OUTCOMES: tuple[tuple[str, Role], ...] = (
    ("would not start yet", "planned"), ("would not run yet", "planned"), ("cannot run yet", "planned"),
    ("would not start", "fail"), ("would not run", "fail"), ("would fail", "fail"), ("would refuse", "fail"),
    ("cannot run", "fail"), ("cannot tell", "fail"), ("failed", "fail"), ("refused", "fail"), ("not done", "fail"),
    ("not ready", "fail"), ("not finished", "fail"), ("not started", "fail"), ("did not answer", "fail"),
    ("invalid", "fail"), ("stopped short", "look"), ("stopped", "fail"),
    ("already complete", "planned"), ("completed", "planned"),
    ("would start", "ok"), ("passed", "ok"), ("done", "ok"), ("ready", "ok"), ("started", "ok"),
    ("complete", "ok"), ("written", "ok"), ("OK", "ok"),
    ("would pass", "planned"), (r"would \w+", "planned"),
)
# The subjects a verdict starts with (``init passed``, ``dlq replay would apply …``): an outcome
# phrase counts only after one of them, or at the very start for a plan (``would change x:``), so
# that a sentence such as ``what init would change changed …`` is never read as a verdict. After
# ``check: ``, ``init: ``, ``start: `` or the rehearsal's ``dry run recorded: `` the clause is
# painted with its own subject (``check: run would start``, as the mockups show it; ``init: run
# would not start: replication is frozen by rollback``, check's words for the state, V2-01;
# ``dry run recorded: rollback would refuse``). ``dry run`` is the dry run's subject (``dry run
# passed``, ``dry run cannot tell: …``), ``mapping refresh`` the refresh's preview's (``mapping
# refresh would cache the catalogs: …``).
_SUBJECTS = ("admin state drop", "checkpoint replay", "checkpoint reset", "dfr configure", "dlq purge", "dlq replay",
             "host part", "mapping refresh", "transactions ack", "clone", "config", "dry run", "init", "password",
             "preparation", "resync", "rollback", "run", "teardown", "verify")
_OUTCOME = re.compile(r"(?P<command>(?:check|init|start|dry run recorded): )?(?:(?P<subject>"
                      + "|".join(map(re.escape, _SUBJECTS)) + r") )?(?P<phrase>"
                      + "|".join(pattern for pattern, _ in _OUTCOMES) + r")(?=$|[ :;,.)])")


def lead_span(line: str, *, phrases: bool = True) -> Optional[tuple[int, int, Role]]:
    """Where ``line``'s lead is (start, end) and its role, or None: a lead that opens it with its
    colon, else (``phrases``) the outcome phrase after its subject. ``line`` is plain."""
    found = _LEAD.match(line)
    if found is not None:
        return 0, found.end(), _LEADS[found.group(0)]
    found = _OUTCOME.match(line) if phrases else None
    if found is None or found.group("subject") is None and not found.group("phrase").startswith("would "):
        return None
    phrase = found.group("phrase")
    role = next(role for pattern, role in _OUTCOMES if re.fullmatch(pattern, phrase))
    start = found.start("subject") if found.group("command") and found.group("subject") else found.start("phrase")
    return start, found.end("phrase"), role


def lead(line: str, *, color: bool, look: bool = False, preview: bool = False, phrases: bool = True) -> str:
    """A headline's or a verdict's first line with its lead painted (V2-01, V2-02), when ``color``:
    the lead that opens it (``error:``, ``not yet:``, ``started:``) or (``phrases``: a verdict made
    of a subject and its outcome) the outcome phrase after its subject (``init <passed>``,
    ``check: <run would not start yet>``), in its role's paint (``role_color``). The rest stays
    plain; a line with no lead, or painted already, stays as it is."""
    if not color or plain(line) != line:
        return line
    span = lead_span(line, phrases=phrases)
    if span is None:
        return line
    start, end, role = span
    painted = paint(line[start:end], role_color(role, look=look, preview=preview), enabled=True)
    return line[:start] + painted + line[end:]


def own_lead(line: str, word: str, role: Role, *, color: bool, look: bool = False) -> str:
    """``line`` with ``word`` (its first words, ``stopped:``) painted in ``role``, when ``color``
    and the line starts with it: a lead whose role only its command knows."""
    if not color or not line.startswith(word):
        return line
    return paint(word, role_color(role, look=look), enabled=True) + line[len(word):]


# A guide citation on a host screen (V2-09): dim, each whole on its line (``glued`` keeps it so).
_CITATION = re.compile(r"(?<!\x1b\[2m)\((?:getting started|runbook), [^()\x1b]*\)")


def cited(line: str, *, color: bool) -> str:
    """``line`` with each guide citation ``(getting started, …)`` or ``(runbook, …)`` dim, when
    ``color``; painted once (a line painted already keeps its spans)."""
    if not color or "(" not in line:
        return line
    return _CITATION.sub(lambda found: paint(found.group(0), "dim", enabled=True), line)


def quiet(line: str, *, color: bool) -> str:
    """A whole line dim after its indent, in one span (V2-09, V2-11): ``More: …``, the watch's
    footer."""
    return _after_indent(line, "dim", enabled=color)


def printable(text: str) -> str:
    """Text from the data (keys, error messages) for a terminal: control characters, which could
    move the cursor or recolor the screen, are shown as escapes."""
    return "".join(c if c.isprintable() or c == "\n" else repr(c)[1:-1] for c in text)


def format_duration(seconds: float) -> str:
    """Two most significant units: ``3d 2h``, ``4m 12s``, ``45s``."""
    total = int(round(abs(seconds)))
    if total == 0:
        return "0s"
    parts = []
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1)):
        amount, total = divmod(total, size)
        if amount:
            parts.append(f"{amount}{unit}")
    return " ".join(parts[:2])


def count(n: int, noun: str, plural: Optional[str] = None, *, number: Optional[str] = None) -> str:
    """``1 table``, ``2 tables``, ``1,204 records``; ``plural`` for a noun that is not ``noun + s``
    (``count(3, "entry", "entries")``). The shared form of X15 (the 2026-12-07 output review): no
    ``(s)`` on a screen. The noun may be several words; its plural adds ``s`` to the last:
    ``count(2, "dead-letter record")`` is ``2 dead-letter records``. ``number``: ``n`` as the
    screen writes it (``1.2 M``, ``?``); the noun still follows ``n``."""
    figure = number if number is not None else f"{n:,}"
    return f"{figure} {noun if n == 1 else plural or noun + 's'}"


def when(moment: datetime, now: datetime, *, ago: bool = True) -> str:
    """A moment a person reads (STYLE rule 4; the 2026-12-07 output review, findings X10, X11 and
    S16): ``14:32 UTC`` on ``now``'s day (UTC), ``2026-12-05 08:00 UTC`` another day; with ``ago``,
    `` (5m ago)``, or `` (in 6d 23h)`` for a moment still to come, in ``format_duration``'s units.
    ``ago=False`` for a time whose age does not matter (an SNS notice, a record's date). Never
    ``isoformat()`` on a screen; JSON keeps ISO. ``ValueError`` for a time without a timezone."""
    if moment.tzinfo is None:
        raise ValueError("when needs a timezone-aware datetime")
    utc, today = moment.astimezone(timezone.utc), now.astimezone(timezone.utc)
    stamp = f"{utc:%H:%M} UTC" if utc.date() == today.date() else f"{utc:%Y-%m-%d %H:%M} UTC"
    if not ago:
        return stamp
    delta = (today - utc).total_seconds()
    return f"{stamp} ({format_duration(delta)} ago)" if delta >= 0 else f"{stamp} (in {format_duration(delta)})"


def listed(items: Sequence[str], limit: int, more: Optional[str] = None, sep: str = ", ") -> str:
    """Up to ``limit`` items, joined by ``sep``; the rest counted, never dropped without a word:
    ``a, b, c … 4 more: <where to see them>``."""
    shown = sep.join(items[:limit])
    rest = len(items) - limit
    if rest <= 0:
        return shown
    return f"{shown} … {rest} more" + (f": {more}" if more else "")


def listed_lines(lines: Sequence[str], limit: int, more: Optional[str] = None) -> str:
    """``listed`` for one item per line."""
    rest = len(lines) - limit
    tail = [f"… {rest} more" + (f": {more}" if more else "")] if rest > 0 else []
    return "\n".join([*lines[:limit], *tail])


def format_timestamp(moment: datetime, *, now: Optional[datetime] = None) -> str:
    """UTC time plus relative time, e.g. ``2026-11-01 14:32:07 UTC (4m 12s ago)`` (21-14)."""
    if moment.tzinfo is None:
        raise ValueError("format_timestamp needs a timezone-aware datetime")
    now = datetime.now(timezone.utc) if now is None else now
    utc = moment.astimezone(timezone.utc)
    delta = (now - utc).total_seconds()
    relative = f"in {format_duration(delta)}" if delta < 0 else f"{format_duration(delta)} ago"
    return f"{utc:%Y-%m-%d %H:%M:%S} UTC ({relative})"


CheckState = Literal["ok", "warn", "fail", "info"]

_CHECK_MARKS: dict[str, tuple[str, str]] = {
    "ok": ("✓", "green"),
    "warn": ("!", "yellow"),
    "fail": ("✗", "red"),
    "info": ("·", "dim"),
}

# The errors' own codes (``ReplicatorError.code``) an item takes when it is given none: those
# with a row in the runbook's tables (R3): the target's secret, and the "not yet" states.
ITEM_CODES = frozenset({"target_secret", "no_clone", "no_access", "state_store", "aws_missing", "cdc_not_active"})


@dataclass(frozen=True)
class Check:
    """One item of a report: ``✓`` passed, ``!`` needs a look (change it, or accept it on
    purpose), ``✗`` blocks, ``·`` a note (D2)."""

    state: CheckState
    label: str
    detail: str                             # first line: what was found; further lines: details
    action: Optional[str] = None            # the note before the commands (prose)
    commands: tuple[Command, ...] = ()
    code: Optional[str] = None              # stable code, rendered [code]
    verbose: bool = False                   # an info line shown only with --verbose
    kind: Optional[str] = None              # the error's kind, for an item made of one (add_error)
    # Other remedies, each a note and its commands, printed as a → block of its own after the
    # first: "or leave it out on purpose" (the 2026-12-07 output review, finding S13). A note that
    # pointed into one list by position ("the first two; the last one") made the reader count.
    alternatives: tuple[tuple[Optional[str], tuple[Command, ...]], ...] = ()
    # A screen-only line right under the text, at the text column after ``→``: when a check that
    # time alone heals passes (rollback's ``→ passes from about 14:35 UTC if no write arrives``;
    # STYLE rule 33). Never in a JSON document.
    hint: Optional[str] = None

    def __post_init__(self) -> None:
        # A list given for the commands would make the item unhashable, and the renderer keys
        # the remedies it prints once by them.
        if not isinstance(self.commands, tuple):
            object.__setattr__(self, "commands", tuple(self.commands))
        object.__setattr__(self, "alternatives", tuple((note, tuple(commands))
                                                       for note, commands in self.alternatives))

    @property
    def remedies(self) -> tuple[tuple[Optional[str], tuple[Command, ...]], ...]:
        """The first remedy (``action`` and ``commands``) when it has either, then the alternatives."""
        first = ((self.action, self.commands),) if self.action or self.commands else ()
        return first + self.alternatives


@dataclass
class Checklist:
    """``init``'s output: one line per check, with what to do for each problem (21-11)."""

    items: list[Check] = field(default_factory=list)

    def add(self, state: CheckState, label: str, detail: str, action: Optional[str] = None, *,
            commands: Sequence[Command] = (), code: Optional[str] = None, verbose: bool = False,
            alternatives: Sequence[tuple[Optional[str], Sequence[Command]]] = (), hint: Optional[str] = None) -> None:
        self.items.append(Check(state, label, detail, action, tuple(commands), code, verbose,
                                alternatives=tuple((note, tuple(c)) for note, c in alternatives), hint=hint))

    def add_error(self, label: str, err: ReplicatorError, *, code: Optional[str] = None) -> None:
        """A failed item from an error: its note and commands, and its kind (``Check.kind``).
        ``code`` None: the error's own (``ReplicatorError.code``) when the runbook has a row for it
        (R3; the review of K1: init's target item had none for a secret it could not read)."""
        if code is None and err.code in ITEM_CODES:
            code = err.code
        # Masked like the errors main() prints: init writes its checklist to stdout. AWS's whole
        # answer is a further line, which the report shows with --verbose and keeps in --json.
        detail = err.what if not err.why else f"{err.what}: {err.why}"
        if err.detail:
            detail += "\n" + " ".join(err.detail.split())
        commands = tuple(Command(redact(c.text), c.where, c.confirmed) for c in err.commands)
        other = tuple(Command(redact(c.text), c.where, c.confirmed) for c in err.alternative)
        alternatives = ((redact(err.alternative_note) if err.alternative_note else None, other),) \
            if other or err.alternative_note else ()
        self.items.append(Check("fail", label, redact(detail), redact(err.action) if err.action else None,
                                commands, code, kind=err.kind, alternatives=alternatives))

    @property
    def failures(self) -> list[Check]:
        return [item for item in self.items if item.state == "fail"]

    def render(self, *, color: bool = False, verbose: bool = True, here: Optional[Where] = "host",
               width: int = WIDTH) -> str:
        """Today's layout: the label padded to the widest, the details below the first line, the
        remedy after ``→``; an item's commands each on a line of their own at indent 4 (D1). Every
        line is wrapped at ``width`` (S27), its text column kept. ``verbose`` False leaves out the
        items marked ``verbose``."""
        shown = [item for item in self.items if verbose or not item.verbose]
        label_width = max((cells(item.label) for item in shown), default=0)
        column = 4 + label_width + 2
        items = _shared_actions_together(shown)
        lines = []
        for item, following in zip(items, [*items[1:], None]):
            mark, tint = _CHECK_MARKS[item.state]
            detail_lines = item.detail.splitlines() or [""]
            first = prose_lines(detail_lines[0], indent=0, hang=column, width=width,
                                lead=f"  {mark} {padded(item.label, label_width)}  ")
            if color:
                first[0] = f"  {paint(mark, tint, enabled=True)}{first[0][3:]}"
            lines += first
            for line in detail_lines[1:]:
                lines += prose_lines(line, indent=column, hang=column, width=width)
            # Several problems with one remedy (two global settings, records that arrived before
            # the freeze) print it once, under the last of them.
            if _remedy(item) and (following is None or _remedy(following) != _remedy(item)):
                for note, commands in item.remedies:
                    # After a command that asks, the next step on the same machine under then:
                    # with its tag, as report._item_lines prints it (steps); on the other machine
                    # under → with its tag, as before.
                    groups = steps(commands) or [("host", [])]      # a note alone
                    for number, (where, group) in enumerate(groups):
                        after = number > 0 and where == groups[number - 1][0]
                        said = step_note(groups[number - 1][1][-1], group[0]) if number else note
                        lines += command_lines(said, group, here=None if after else here,
                                               label="then:" if after else "→", label_indent=column, width=width,
                                               color=color)
        return "\n".join(cited(line, color=color) for line in lines)


def _remedy(item: Check) -> Optional[tuple[tuple[Optional[str], tuple[Command, ...]], ...]]:
    return item.remedies or None


def _shared_actions_together(items: list[Check]) -> list[Check]:
    """The items in their order, except that within one check (the same label, one item after
    another) those with the same remedy move up to the first of them, so that the remedy is
    printed once below them all: e.g. two FKs of one table with a third, harmless one between.
    Only the text changes; ``Checklist.items`` (the JSON report, the blockers) keeps its order."""
    ordered: list[Check] = []
    for _, run in groupby(items, key=lambda item: item.label):
        first: dict[tuple[tuple[Optional[str], tuple[Command, ...]], ...], int] = {}
        keyed = []
        for position, item in enumerate(run):
            remedy = _remedy(item)
            anchor = first.setdefault(remedy, position) if remedy else position
            keyed.append((anchor, position, item))
        ordered += [item for _, _, item in sorted(keyed, key=lambda k: k[:2])]
    return ordered


def tag(where: Where) -> str:
    """``[host]`` or ``[admin shell]``: after the label of the line above commands that run on the
    other machine (D1)."""
    return f"[{where}]"


def steps(commands: Sequence[Command]) -> list[tuple[Where, list[Command]]]:
    """The commands in their order, split where the machine changes (one group for each run of
    commands on one machine, so that a step on the host after one in the admin shell stays after
    it, never moved up into the first host group), after each command that asks
    (``runnable.asks``: a question, a password, a pager, an editor, a SQL session, or a command
    that runs until Ctrl-C), and after a listing before the change of what it lists (``dfr admin
    dlq``, then ``dfr admin dlq replay``: a person reads it and fixes the cause between them).

    A command that asks is so always the last line of its block: pasted with lines after it into
    a shell that reads a paste line by line (no bracketed paste: macOS's /bin/bash 3.2, bash
    before 5.1), it would read them as its answer or its keys, and the commands after it would
    not run, or run out of order; with bracketed paste (zsh, bash 5.1 and later) they run after
    it whatever it was answered. Each group is one block to copy; a later group goes under
    ``then:`` with what its step does (``step_note``; ``command_lines``), as dfr-fetch's run line
    goes after its less (the packed transport's OPV-1). Commands that only read stay in one block
    with what follows them."""
    groups: list[tuple[Where, list[Command]]] = []
    for command in commands:
        if groups and groups[-1][0] == command.where and not asks(groups[-1][1][-1]) \
                and not _lists_for(groups[-1][1][-1], command):
            groups[-1][1].append(command)
        else:
            groups.append((command.where, [command]))
    return groups


def _leaf(command: Command) -> Optional[tuple[str, tuple[str, ...], list[str]]]:
    """A ``dfr`` command's leaf: its class, its path and its words after ``dfr``; None for any
    other command (a shell line, another program)."""
    words = _words(command.text)
    if words[:1] != ["dfr"] or any(word in ("&&", "||", "|", ";") for word in words):
        return None
    from .surface import _leaf_words     # here: surface reads the parser's names, which import this module

    words = ["dfr", *without_context(words[1:])]      # a rehearsal's dfr --config NAME, read back
    leaf, _, _ = _leaf_words(words[1:])
    return (leaf.cls, leaf.path, words[1:]) if leaf is not None else None


def _lists_for(listing: Command, command: Command) -> bool:
    """Whether ``command`` changes what ``listing`` showed: a read-only leaf, then a write under it
    (``dfr admin dlq`` and ``dfr admin dlq replay``, ``dfr admin transactions`` and ``… ack``)."""
    first, second = _leaf(listing), _leaf(command)
    if first is None or second is None or not first[1]:
        return False
    return first[0] == "read-only" and second[0] == "write" and len(second[1]) > len(first[1]) \
        and second[1][:len(first[1])] == first[1]


def _option(words: Sequence[str], name: str) -> Optional[str]:
    """The value of the option ``name`` (``--tables a,b`` or ``--tables=a,b``) in ``words``."""
    for i, word in enumerate(words):
        if word == name and i + 1 < len(words):
            return words[i + 1]
        if word.startswith(name + "="):
            return word.split("=", 1)[1]
    return None


def step_note(previous: Optional[Command], command: Command) -> Optional[str]:
    """What the step that ``command`` begins does, for the ``then:`` line above its block when the
    renderer cut the commands there (``steps``: after a question, a listing, or a change of
    machine): ``then: start replication:``, ``then: [host] load every table from DSQL:``. Read
    from the command alone (and the one before it), so that a screen rebuilt from its JSON says
    the same. None: a command with no such note, whose ``then:`` stays bare."""
    found = _leaf(command)
    if found is None:
        return None
    _, path, words = found
    before = _leaf(previous) if previous is not None else None
    if path == ("admin", "resync"):
        if "--all" in words:
            return "load every table from DSQL"
        tables = [t for t in (_option(words, "--tables") or "").split(",") if t]
        return f"load {'it' if len(tables) == 1 else 'them'} from DSQL"
    if path == ("admin", "checkpoint", "replay"):
        table = _option(words, "--table")
        return f"the same for {table}" if table and before is not None and before[1] == path else None
    if path == ("admin", "checkpoint", "reset"):
        return "accept the new stream" if "--accept-stream-replaced" in words else None
    if path == ("status",):
        if any(word.startswith("--watch") for word in words):
            return "watch it"
        return "wait until status says READY" if "--wait" in words else None
    if before is not None and before[0] == "read-only" and path[:len(before[1])] == before[1] and before[1]:
        # A change of what the listing before it showed (_lists_for): the person's step first.
        return _AFTER_LISTING.get(path)
    return _STEP_NOTES.get(path)


# A step's note by its leaf (step_note).
_STEP_NOTES: dict[tuple[str, ...], str] = {
    ("start",): "start replication",
    ("init",): "check and prepare the target",
    ("verify",): "compare with DSQL",
    ("stop",): "stop replication",
    ("teardown",): "take the host part down",
    ("admin", "mapping", "refresh"): "read both catalogs again",
    ("admin", "state", "unfreeze"): "lift the freeze",
    ("logs",): "read the log",
}
# A change after the listing of what it changes (step_note): it waits for what the person does.
_AFTER_LISTING: dict[tuple[str, ...], str] = {
    ("admin", "dlq", "replay"): "once the cause is fixed, replay them",
    ("admin", "dlq", "purge"): "once the cause is known, purge them",
    ("admin", "transactions", "ack"): "once the cause is known, acknowledge them",
}


# What a wrap never cuts (F16, NEXT-3; the 2026-12-07 output review): a date with its time and a
# time with UTC (`2026-12-05 08:00 UTC`, `08:00:12 UTC`), a relative time (`(3d 2h ago)`, `(in 6d
# 23h)`), and a guide citation (`(getting started, Create the clone)`, `(runbook, Returning to DSQL
# after a rollback)`): its spaces become GLUE, which textwrap does not break at, until the lines are
# made. install.sh's GLUE does the same for a build's text; configure's NEXT_SETUP is worded so.
# A count of problems too, with its ``invalid:`` (``is invalid: 1 problem``): its noun alone at
# column 0 read as a line of its own (the review of K1, E9). And a command in progress's ``since
# 14:31 UTC`` and ``pid 4242`` (meta/operation; batch B's review, B-UX-12: ``(since`` ended a line).
GLUE = "\x1f"
_GLUED = re.compile(r"\bsince (?:\d{4}-\d\d-\d\d )?\d\d:\d\d(?::\d\d)? UTC"
                    r"|\bpid \d+\b"
                    r"|\d{4}-\d\d-\d\d \d\d:\d\d(?::\d\d)?(?: UTC)?"
                    r"|\d\d:\d\d(?::\d\d)? UTC"
                    r"|\((?:in )?\d+[dhms](?: \d+[dhms])?(?: ago)?\)"
                    r"|\((?:getting started|runbook), [^()]*\)"
                    # Where in AWS a target is (cli.admin_meta.aws_place): (ap-northeast-2, account 1111…).
                    r"|\([a-z]{2}(?:-[a-z]+)+-\d+, account \d{12}\)"
                    r"|(?:invalid: )?\b\d+ problems?\b")


def glued(text: str) -> str:
    """``text`` with the spaces of its dates, times, guide citations and AWS places (``(Region,
    account N)``) made ``GLUE`` (one word to a wrap); ``unglued`` turns them back."""
    return _GLUED.sub(lambda found: found.group(0).replace(" ", GLUE), text)


def unglued(text: str) -> str:
    return text.replace(GLUE, " ")


# The wrap's word breaks: runs of these (textwrap's whitespace; GLUE and \x00 are no break).
_BREAKS = re.compile(r"([\t\n\x0b\x0c\r ]+)")
_TO_SPACES = str.maketrans("\t\n\x0b\x0c\r", "     ")
_CLAUSE_END = (";", ":")


# A word alone on a last line this wide or wider is no orphan (wrap): it is not a fragment.
ORPHAN_CELLS = 20
# A status verdict word before a lead (``UNAVAILABLE  not yet:``): a clause break never leaves the
# lead alone on line 1.
_VERDICT_WORD = re.compile(r"^[A-Z]{2,}\s+")


def wrap(text: str, width: int, *, initial_indent: str = "", subsequent_indent: str = "", orphans: bool = True,
         clauses: bool = False) -> list[str]:
    """``text`` wrapped at ``width`` cells (``cells``; V2-16), greedily, at spaces only: no hyphen
    breaks, and a word longer than the line stays whole on a line of its own (textwrap's
    ``break_long_words=False, break_on_hyphens=False``, which it replaces). Spaces inside a line
    are kept; a line never starts (after the first) or ends with them. ``GLUE`` is no break.

    ``orphans`` (V2-03): the last line is never one word alone (``too)``, ``done``, ``state``): the
    word before it moves down with it, when the line above has 2 or more, so that one at least
    stays there. Words that
    ``GLUE`` holds together (a guide citation, a time with its age) are no word alone: they read
    whole on their line; nor is a word of ``ORPHAN_CELLS`` or more (a host name, a ``key=value``,
    a ``file:line``), which fills its line as it is, nor one after a clause's ``:`` or ``;`` (the
    list after ``include_schemas):``), where the break already falls. ``clauses`` (a headline, a
    verdict):
    a text that takes two lines breaks after its last ``; `` or ``: `` outside parentheses that
    keeps line 1 within ``width`` and leaves 3 or more words on each line, never after the line's
    lead alone (``not yet:``, ``UNAVAILABLE  not yet:``); otherwise by words."""
    chunks = [chunk for chunk in _BREAKS.split(text.expandtabs().translate(_TO_SPACES)) if chunk]
    sized = [cells(chunk) for chunk in chunks]
    first_room, room = width - cells(initial_indent), width - cells(subsequent_indent)
    spans: list[tuple[int, int]] = []
    at = 0
    while at < len(chunks):
        if spans and not chunks[at].strip():
            at += 1                     # a line after the first starts with a word
            continue
        start, used, limit = at, 0, room if spans else first_room
        while at < len(chunks) and used + sized[at] <= limit:
            used += sized[at]
            at += 1
        if at == start:
            at += 1                     # a word longer than the line: alone, whole
        end = at
        while end > start and not chunks[end - 1].strip():
            end -= 1
        if end > start:
            spans.append((start, end))

    def words(span: tuple[int, int]) -> list[int]:
        return [n for n in range(*span) if chunks[n].strip()]

    def fits(span: tuple[int, int], number: int) -> bool:
        return sum(sized[span[0]:span[1]]) <= (first_room if number == 0 else room)

    if clauses and len(spans) == 2:
        last = spans[1][1]
        depth, open_after = 0, []           # a ": " inside parentheses ("(stopped: caught up)") ends no clause
        for chunk in chunks:
            depth += chunk.count("(") - chunk.count(")")
            open_after.append(depth > 0)
        for gap in range(last - 1, 0, -1):
            if chunks[gap].strip() or not chunks[gap - 1].endswith(_CLAUSE_END) or open_after[gap - 1]:
                continue
            if _VERDICT_WORD.sub("", "".join(chunks[spans[0][0]:gap]).strip()) in _LEADS:
                continue                    # a line's lead ("UNAVAILABLE  not yet:") is no clause of its own
            head, tail = (spans[0][0], gap), (gap + 1, last)
            if fits(head, 0) and fits(tail, 1) and len(words(head)) >= 3 and len(words(tail)) >= 3:
                spans = [head, tail]
                break
    if orphans and len(spans) >= 2:
        alone, above = words(spans[-1]), words(spans[-2])
        if len(alone) == 1 and not {GLUE, "\x00"} & set(chunks[alone[0]]) and sized[alone[0]] < ORPHAN_CELLS \
                and len(above) >= 2 and not chunks[above[-1]].endswith(_CLAUSE_END):
            moved = (above[-1], spans[-1][1])
            kept = spans[-2][0], above[-2] + 1
            if fits(moved, len(spans) - 1):
                spans[-2:] = [kept, moved]
    return [(initial_indent if number == 0 else subsequent_indent) + "".join(chunks[slice(*span)])
            for number, span in enumerate(spans)]


def prose_lines(text: str, *, indent: int, hang: int, width: Optional[int], lead: Optional[str] = None,
                orphans: bool = True, clauses: bool = False) -> list[str]:
    """``text`` at ``indent`` (or after ``lead``, which is never broken), wrapped at ``width`` cells
    (``wrap``) with no hyphen and no long-word breaks; wrapped and further lines at ``hang``. A date
    stays with its time and a guide citation whole (``glued``); the last line is never one word
    alone (``orphans``, V2-03). ``clauses``: a headline's or a verdict's two lines break at a
    clause (``wrap``). ``width`` None: as it is (today's layout)."""
    lead = " " * indent if lead is None else lead
    if width is None:
        return [lead + text]
    lines: list[str] = []
    for number, paragraph in enumerate(text.splitlines() or [""]):
        first = lead if number == 0 else " " * hang
        lines += wrap(glued(paragraph), width, initial_indent=first, subsequent_indent=" " * hang, orphans=orphans,
                      clauses=clauses) or [first.rstrip()]
    return [unglued(line) for line in lines]


def coded(lines: list[str], code: Optional[str], *, column: int, width: Optional[int] = WIDTH,
          color: bool = False) -> list[str]:
    """An item's lines with its ``[code]`` last (R3): after the last word when it fits ``width``,
    else alone on a line of its own at the text ``column`` (V2-06: it never drags the last word
    down with it); dim with ``color`` (V2-09). The orphan rule (V2-03) judged ``lines`` without
    it: a code is no word, so one word with only the code after it would still be alone."""
    if not code:
        return lines
    shown = paint(f"[{code}]", "dim", enabled=color)
    if lines and lines[-1].strip() and (width is None or cells(f"{lines[-1]} [{code}]") <= width):
        return [*lines[:-1], f"{lines[-1]} {shown}"]
    return [*lines, " " * column + shown]


def title_lines(command: Optional[str], path: str, *, color: bool = False, width: int = WIDTH) -> list[str]:
    """The ``--verbose`` title, one line above the headline (V2-09): ``dfr 0.1.0 <command>:
    <path>`` (``dfr 0.1.0: <path>`` for ``dfr`` alone). A path that does not fit goes alone on the
    next line (a word longer than the line). Dim with ``color`` when it names the host's own
    configuration; another one (a rehearsal's, which status shows the title for by default) stays
    plain: it is the only sign that the screen judges another file."""
    said = f"dfr {__version__} {command}: {path}" if command else f"dfr {__version__}: {path}"
    lines = prose_lines(said, indent=0, hang=0, width=width, orphans=False)
    own = os.path.abspath(path) == HOST_CONFIG
    return [_after_indent(line, "dim", enabled=color and own) for line in lines]


# The copy markers (R-A of the 2026-12-08 output batch): before and after every block of 2 or more
# command lines a person copies, so that where to start and where to stop the selection is never a
# guess. ASCII only, to column 76 exactly: a box-drawing dash is of ambiguous East Asian width and
# takes two columns in a Korean or CJK terminal, which would wrap the line. Pasted by mistake, a
# marker is harmless: bash and zsh say "--: command not found".
COPY_FROM = "-- copy from here: "
COPY_TO = "-- to here"
_COPY_MARKER = re.compile(r" *-- (?:copy from here: [\d,]+ lines?|to here) -+")


def copy_marker(lines: Optional[int], *, indent: int) -> str:
    """``  -- copy from here: 23 lines ---…`` (``lines`` the block's) or ``  -- to here ---…``
    (``lines`` None), at ``indent``, its dashes to column ``WIDTH``."""
    head = f"{' ' * indent}{COPY_FROM}{count(lines, 'line')} " if lines is not None else f"{' ' * indent}{COPY_TO} "
    return head + "-" * max(1, WIDTH - len(head))


def is_copy_marker(line: str) -> bool:
    """Whether ``line`` (plain or painted) is a copy marker: what reads a screen's last line (a
    child's error) or a journal passes over it."""
    return bool(_COPY_MARKER.fullmatch(plain(line).rstrip()))


def copy_block(lines: Sequence[str], *, color: bool = False, markers: bool = True) -> list[str]:
    """One block of command lines as a screen prints it for a person to copy (R-A): its lines as
    they are (each at its indent, continuations included), bold with ``color``; a block of 2 or more
    lines between ``copy_marker`` lines (dim with ``color``), 2 columns left of the block (a block at
    column 0 has them at column 0). No blank line around them, and none between a line that ends
    in `` \\`` and the next. ``markers`` False: no markers (an SNS notice, the journal)."""
    shown = [_after_indent(line, "bold", enabled=color) for line in lines]
    if not markers or len(lines) < 2:
        return shown
    indent = max(0, min(len(line) - len(line.lstrip(" ")) for line in lines) - 2)
    return [_after_indent(copy_marker(len(lines), indent=indent), "dim", enabled=color), *shown,
            _after_indent(copy_marker(None, indent=indent), "dim", enabled=color)]


# The labels a next step is printed under (R-D of the 2026-12-08 output batch): ``next:`` and
# ``then:`` bold cyan, the machine's tag after them (or after ``→``) bold magenta for the admin
# shell and bold blue for the host; the note stays plain.
_LABEL_COLORS = {"next:": "bold cyan", "then:": "bold cyan"}
TAG_COLORS = {"admin shell": "bold magenta", "host": "bold blue"}
_LABEL_LINE = re.compile(r"(?P<indent> *)(?P<label>next:|then:|→)(?: (?P<tag>\[(?:admin shell|host)\]))?(?=[ :]|$)")


def labelled(line: str, *, color: bool) -> str:
    """A ``next:``, ``then:`` or ``→`` line with its label and its tag painted, when ``color``
    (``labelled("next: [admin shell] paste it:")``); any other line as it is."""
    found = _LABEL_LINE.match(line)
    if not color or found is None:
        return line
    label, tagged = found.group("label"), found.group("tag")
    painted = paint(label, _LABEL_COLORS[label], enabled=True) if label in _LABEL_COLORS else label
    if tagged:
        painted += " " + paint(tagged, TAG_COLORS[tagged[1:-1]], enabled=True)
    return found.group("indent") + painted + line[found.end():]


# A step's mark at the start of a section's line that ``section_lines`` paints: not ``·``, which a
# section also uses as a list's bullet (a rollback's plan).
_SECTION_MARK = re.compile(r" *[✓✗!◌] ")


def section_lines(lines: Sequence[str], *, color: bool = False,
                  labels: Sequence[str] = ("next:", "then:")) -> list[str]:
    """A report section's plain lines as the screen prints them (``report.render_text``): each
    block at column 0 under one of ``labels`` among them (``next_lines`` made with ``markers``
    False, which ``--json`` keeps as they are) is a block to copy: its label line, the note's
    further lines up to the one that ends in ``:``, then its commands (every line after it at
    indent 4 or more, up to a blank or a less indented line) through ``copy_block``. A block marked
    already is painted, not marked again. With ``color``, a step's ``✓``, ``✗`` or ``!`` that
    starts a line is painted too (``marked``). Every other line is as it was."""
    heads = re.compile("(?:" + "|".join(re.escape(label) for label in labels) + ")(?= |$)")
    shown: list[str] = []
    number = 0
    while number < len(lines):
        line = lines[number]
        number += 1
        if not heads.match(line):
            shown.append(marked(line, color=color) if _SECTION_MARK.match(line) else line)
            continue
        head = [line]
        while not head[-1].endswith(":") and len(head) < 4 and number < len(lines) \
                and lines[number].strip() and not lines[number].startswith("    ") \
                and not heads.match(lines[number]):
            head.append(lines[number])
            number += 1
        shown += [cited(line, color=color) for line in (labelled(head[0], color=color), *head[1:])]
        if not head[-1].endswith(":"):
            continue                    # a note without commands
        if number < len(lines) and is_copy_marker(lines[number]):
            shown.append(_after_indent(lines[number], "dim", enabled=color))
            number += 1
            while number < len(lines) and not is_copy_marker(lines[number]):
                shown.append(_after_indent(lines[number], "bold", enabled=color))
                number += 1
            if number < len(lines):
                shown.append(_after_indent(lines[number], "dim", enabled=color))
                number += 1
            continue
        block: list[str] = []
        while number < len(lines) and lines[number].startswith("    ") and lines[number].strip():
            block.append(lines[number])
            number += 1
        shown += copy_block(block, color=color)
    return shown


_NEXT_LINE = re.compile(r" *next:(?= |$)")
_REMEDY_LABEL = re.compile(r" *(?:next:|then:|→)(?= |$)|Or, ")      # "Or, ...:" (the refusal's other way on, F3)
_THEN_LINE = re.compile(r"then:(?= |$)")


def _command_start(line: str) -> bool:
    """A line at exactly indent 4: where a command starts (D1)."""
    return line.startswith("    ") and len(line) > 4 and line[4] != " "


def _unmarked_ends(flat: Sequence[str]) -> set[int]:
    """The last line of each block of commands that is not between copy markers (a block of 1
    line, R-A): under a ``next:``, ``then:``, ``Or,`` or ``→`` whose note ends in ``:`` (wrapped over
    up to 4 lines), its lines at indent 4 or more up to a blank, a less indented or a label line."""
    ends: set[int] = set()
    number = 0
    while number < len(flat):
        line = plain(flat[number])
        if not _REMEDY_LABEL.match(line):
            number += 1
            continue
        while not line.endswith(":") and number + 1 < len(flat):
            following = plain(flat[number + 1])
            if not following.strip() or _command_start(following) or _REMEDY_LABEL.match(following) \
                    or is_copy_marker(following) or following.startswith("More:"):
                break
            number += 1
            line = following
        number += 1
        if not line.endswith(":") or number >= len(flat) or is_copy_marker(flat[number]):
            continue                    # a note alone, or a marked block: its closing marker separates it
        start = number
        while number < len(flat) and plain(flat[number]).startswith("    ") and plain(flat[number]).strip() \
                and not _REMEDY_LABEL.match(plain(flat[number])):
            number += 1
        if number > start:
            ends.add(number - 1)
    return ends


def over_cap(lines: Sequence[str], cap: Optional[int], room: Optional[tuple[int, int]] = None) -> bool:
    """Whether ``lines`` pass ``cap`` lines, or ``room``'s (rows, columns) terminal rows
    (``rows``): the watch's frame, capped by the terminal it is drawn on (V2-14)."""
    if cap is not None and len(lines) > cap:
        return True
    return room is not None and rows(lines, room[1]) > room[0]


def apart(lines: Sequence[str], *, cap: Optional[int] = None, room: Optional[tuple[int, int]] = None) -> list[str]:
    """The section joiner (V2-04, V2-11; R-A and R-D of the 2026-12-08 output batch): a screen's
    lines (an item may hold several, joined by newlines) with one blank line between its sections
    and never two in a row, none at the end:

    - exactly one before its first ``next:``: none when it is the first line of the output, none
      added when one is there already; ``then:`` stays right after the block before it;
    - one after a command line that is not between copy markers (a block of 1 line) when a line at
      column 0 follows (``More:``, a heading, a result), so that a drag-select of the command does
      not take the next line with it. Inside a section the next item or row (indent 2) follows it
      directly, and a closing copy marker is a separator already: none after it;
    - ``cap``: a screen that would pass ``cap`` lines (status's 30), or ``room``'s terminal rows
      (``over_cap``: the watch's rows - 3), loses the blank line before ``More:`` first.

    The screen's other blank lines (a question's, the facts', a section's) are its own; a blank
    line at the top (Ctrl-C's newline first) stays."""
    flat = [part for line in lines for part in line.split("\n")]
    ends = _unmarked_ends(flat)
    shown: list[str] = []
    nexted = False
    for number, line in enumerate(flat):
        text = plain(line)
        if not text.strip():
            if not shown or shown[-1].strip():
                shown.append("")
            continue
        if not nexted and _NEXT_LINE.match(text):
            nexted = True
            if shown and shown[-1].strip():
                shown.append("")
        elif number - 1 in ends and not text.startswith(" ") and not _THEN_LINE.match(text) \
                and shown and shown[-1].strip():
            shown.append("")
        shown.append(line)
    while shown and not shown[-1].strip() and len(shown) > 1:
        shown.pop()
    if over_cap(shown, cap, room):
        for number in range(len(shown) - 1, 0, -1):
            if plain(shown[number]).startswith("More:") and not shown[number - 1].strip():
                del shown[number - 1]
                break
    return shown


def command_lines(note: Optional[str], commands: Sequence[Command], *, here: Optional[Where], label: str,
                  label_indent: int, width: Optional[int] = WIDTH, then_label: Optional[str] = None,
                  color: bool = False, markers: bool = True) -> list[str]:
    """A remedy or a ``next:`` block (R4, R5, R8): ``<label> [tag] <note>:`` at ``label_indent``,
    then each command on a line of its own at indent 4, wrapped with `` \\`` past 76 columns.

    The tag is there when the commands run elsewhere than ``here``, and always when ``here`` is
    None. Commands for two machines make two blocks (a block for each change of machine, in their
    order), the later ones under ``then_label`` (the same label when None) and without the note.
    A command that asks (``runnable.asks``) ends its block too (``steps``), and so does a listing
    before the change of what it lists: the commands after it on the same machine are the next
    block, under ``then_label`` (``then:`` when None). A later block has what its step does as
    its note (``step_note``: ``then: start replication:``), or none. With only a note, the block
    is ``<label> <note>``.

    A block whose commands are all ``Command.confirmed`` (they carry their flag: a refusal's fix
    of a command typed with it, S4) says so as the non-terminal preview's does: its note ends in
    ``, confirmed`` (``confirmed`` alone without a note), so that a pasted line is known not to
    ask.

    The note wraps as ``prose_lines`` wraps (``glued``): at ``label_indent`` 0 it continues at
    column 0 (hang 0, F16/S10), a date stays with its time, and a citation such as ``(getting
    started, Create the clone):`` is never cut (NEXT-3).

    Each step's commands are one block to copy (``copy_block``): 2 or more lines go between copy
    markers (``markers`` False: none, for an SNS notice); with ``color``, the commands are bold and
    ``next:``, ``then:`` and the tag painted (``labelled``). The lines are measured and wrapped
    plain, so the color never counts toward a width."""
    hang = label_indent + len(label) + 1 if label_indent else 0
    # A rehearsal's (``dfr --config NAME``): no command that drives the service's unit or reads its
    # journal, what to do in its place said in the note (``runnable.in_rehearsal``; D-UX-1).
    commands, instead = in_rehearsal(commands)
    if instead:
        said = note.rstrip().removesuffix(":") if note else ""
        # With commands left, in parentheses before the colon that leads to them; else the note's end.
        note = (f"{said} ({'; '.join(instead)})" if said else "; ".join(instead)) if commands else \
            "; ".join([*([said] if said else []), *instead])
    if not commands:
        if not note:
            return []
        said = prose_lines(f"{label} {note}", indent=label_indent, hang=hang, width=width)
        return [cited(line, color=color) for line in (labelled(said[0], color=color), *said[1:])]
    lines: list[str] = []
    before: Optional[Where] = None
    last: Optional[Command] = None
    for number, (where, group) in enumerate(steps(commands)):
        # A group after one on the other machine takes ``then_label`` (the label again when None,
        # R8); one after a command that asks, on the same machine, is the next step: ``then:``.
        # A later group says what its step does when its first command has a note (step_note).
        words = [label if number == 0 else then_label or (label if where != before else "then:")]
        before = where
        if here is None or where != here:
            words.append(tag(where))
        said = note.rstrip().removesuffix(":") if number == 0 and note else ""    # an action written with its colon
        if number and last is not None:
            said = step_note(last, group[0]) or ""
        last = group[-1]
        if all(command.confirmed for command in group) and not (said == "confirmed" or said.endswith(", confirmed")):
            said = f"{said.rstrip('. ')}, confirmed" if said else "confirmed"
        if said:
            words.append(said)
        head = prose_lines(" ".join(words) + (":" if len(words) > 1 else ""), indent=label_indent, hang=hang,
                           width=width)
        lines += [cited(line, color=color) for line in (labelled(head[0], color=color), *head[1:])]
        lines += copy_block([line for command in group for line in wrap_command(command.text)], color=color,
                            markers=markers)
    return lines


def next_lines(note: Optional[str], commands: Sequence[Command], *, here: Optional[Where] = "host",
               block: Sequence[str] = (), then_note: Optional[str] = None, then: Sequence[Command] = (),
               width: Optional[int] = WIDTH, color: bool = False, markers: bool = True) -> list[str]:
    """A screen's ``next:`` step at column 0, as ``dfr`` alone prints it: the note with its
    commands (``command_lines``), or the admin shell's ``block`` (the bootstrap or tools-only
    block: lines already wrapped for a paste, each at indent 4) under ``next: [admin shell]
    <note>:``; then ``then:`` with its commands, always tagged. Status, init and check print a
    "not yet" step with it too (``host_state.NotYet``). The block is one to copy (``copy_block``:
    between copy markers, bold with ``color``); ``markers`` False leaves the markers out."""
    if block:
        # A colon inside the note keeps the word after it: the heading's only line end at a colon
        # is its last (runnable_checks: a line ending in ":" has the commands below it).
        inner = (note or "").replace(": ", ":" + GLUE)
        head = prose_lines(f"next: [admin shell] {inner}:", indent=0, hang=0, width=width)
        lines = [cited(line, color=color) for line in (labelled(head[0], color=color), *head[1:])]
        lines += copy_block([f"    {line}" for line in block], color=color, markers=markers)
    else:
        lines = command_lines(note, commands, here=here, label="next:", label_indent=0, width=width,
                              then_label="then:", color=color, markers=markers)
    if then:
        lines += command_lines(then_note, then, here=None, label="then:", label_indent=0, width=width, color=color,
                               markers=markers)
    return lines


TRACE_LEAD = "trace: "


def trace_lines(text: str, *, width: Optional[int] = WIDTH, color: bool = False, indent: int = 2) -> list[str]:
    """A bug's crash file under ``why:`` (STYLE rule 32): ``  trace: <path>``; a path too long for
    the line goes alone on the next, at indent ``indent + 2`` (a one-word line: exempt from the 76
    columns); ``not written (<reason>); it follows below`` wraps as prose. The label dim, as
    ``detail:`` (V2-09), the path plain."""
    label = " " * indent + paint(TRACE_LEAD.rstrip(), "dim", enabled=color)
    if width is None or indent + len(TRACE_LEAD) + len(text) <= width:
        return [f"{label} {text}"]
    if " " not in text:
        return [label, " " * (indent + 2) + text]
    shown = prose_lines(text, indent=0, hang=indent + len(TRACE_LEAD), width=width,
                        lead=" " * indent + TRACE_LEAD)
    return [label + shown[0][indent + len(TRACE_LEAD) - 1:], *shown[1:]]


def format_error(err: ReplicatorError, *, color: bool = False, here: Optional[Where] = "host",
                 width: int = WIDTH, verbose: bool = False, screen: bool = True,
                 mask: Optional[Callable[[str], str]] = None) -> str:
    """What happened, why, and what to do next (21-13): the note, and the commands each on a line
    of its own; the commands for the other machine under ``then:`` with its tag. ``here`` None
    tags every command (``dfr setup <form>``: read in the admin shell as often as on the host).
    Every line is wrapped at ``width`` (S27): the error at column 0, why's lines at its text
    column (a why of several lines continues each 2 columns further in, E9), the note after
    ``next:``. A "not yet" (``host_state.NotYet``, and a fresh host's ``no configuration yet``,
    ``config.layers.ConfigMissing`` of the service's file: STYLE rule 1, finding CFG-1) has no
    ``error:``; ``verbose`` adds AWS's whole answer (``err.detail``) under ``detail:``.

    A bug (``crash.bug``, STYLE rule 32) names its crash file under ``why:`` as ``  trace: <path>``
    (``trace_lines``), and its ``then:`` step (``err.then_note``, ``err.then_commands``) follows
    its ``next:`` block, with no blank line between them.

    On a screen (``screen``) one blank line goes before ``next:`` and its commands are a block to
    copy (``command_lines``); ``screen`` False (the journal) has neither. ``mask`` (``redact``) masks
    the error's words before they are laid out and painted: a mask applied after the color could
    take a color's end along with a secret (``password=...`` runs to the end of its word) and leave
    the rest of the terminal bold."""
    # Looked up, not imported: host_state loads the configuration's model (pydantic, yaml), which
    # a usage error never needs; a NotYet exists only once it is loaded (the review of K1), and a
    # ConfigMissing once the configuration's layers are.
    state = sys.modules.get("dsql_fallback_replicator.host_state")
    layers = sys.modules.get("dsql_fallback_replicator.config.layers")
    fresh = layers is not None and isinstance(err, layers.ConfigMissing) and err.host
    keep = mask or str
    what = keep(err.what)
    if fresh or state is not None and isinstance(err, state.NotYet):
        lines = prose_lines(what, indent=0, hang=0, width=width, clauses=True)
    else:
        lines = prose_lines(f"error: {what}", indent=0, hang=0, width=width, clauses=True)
    # Only the lead is painted (V2-01, V2-02): error: bold red, a "not yet:" or "no configuration
    # yet:" bold (planned, no hue); the rest of the line stays plain.
    lines[0] = lead(lines[0], color=color, phrases=False)
    if err.why:
        why_lines = keep(err.why).splitlines()
        hang = 9 if len(why_lines) > 1 else 7
        lines += prose_lines(why_lines[0], indent=0, hang=hang, width=width, lead="  why: ")
        for line in why_lines[1:]:
            lines += prose_lines(line, indent=7, hang=hang, width=width)
    if err.trace:
        lines += trace_lines(keep(err.trace) + ("; it follows below" if err.trace_text else ""), width=width,
                             color=color)
    if verbose and err.detail:
        detail = " ".join(keep(err.detail).split())
        if len("  detail: " + detail.split(" ", 1)[0]) > width:
            # A first word too long for the label's line (a host name, an ARN) goes on its own.
            shown = ["  detail:", *prose_lines(detail, indent=10, hang=10, width=width)]
        else:
            shown = prose_lines(detail, indent=0, hang=10, width=width, lead="  detail: ")
        # The label dim (V2-09): AWS's own words follow it, plain.
        lines += ["  " + paint("detail:", "dim", enabled=color) + shown[0][len("  detail:"):], *shown[1:]]
    lines = [cited(line, color=color) for line in lines]
    commands = tuple(Command(keep(c.text), c.where, c.confirmed) for c in err.commands)
    lines += command_lines(keep(err.action) if err.action else err.action, commands, here=here, label="next:",
                           label_indent=2, width=width, then_label="then:", color=color, markers=screen)
    # The step after it (a bug's "attach the trace file"), right under its block (R-D: no blank line).
    # Only with its commands, as error_json reads it: host_state.NotYet's then_note pairs with its
    # ``then`` (the next: note says it already), and printed alone it repeated that step.
    if err.then_commands:
        then = tuple(Command(keep(c.text), c.where, c.confirmed) for c in err.then_commands)
        lines += command_lines(keep(err.then_note) if err.then_note else None, then, here=here, label="then:",
                               label_indent=2, width=width, then_label="then:", color=color, markers=screen)
    # The other way, a block of its own under a second next: whose note says "or" (CRIT-08).
    other = tuple(Command(keep(c.text), c.where, c.confirmed) for c in err.alternative)
    lines += command_lines(keep(err.alternative_note) if err.alternative_note else None, other, here=here,
                           label="next:", label_indent=2, width=width, then_label="then:", color=color,
                           markers=screen)
    return "\n".join(apart(lines) if screen else lines)
