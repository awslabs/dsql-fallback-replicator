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
  ``marked``: ✓ green, ✗ red, · and ◌ dim), never its text; a ``!`` row yellow on its whole
  line (``look_line``: decision C of 2026-12-20). Without color, the same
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
  phrase after the subject (``init passed``, ``check: replication would not start yet``). ok is
  green and look yellow, never bold; fail bold red; planned (not yet, a preview, a decline,
  finished as planned) bold with no hue. An ok word takes the look hue when the screen shows a
  ``!`` or ``✗`` (``look``), and a preview before a question is never green (``preview``). The
  rest of the line stays plain.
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
from typing import Any, Literal, Optional, TextIO, Union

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
# A ``!`` row is the exception since decision C of 2026-12-20 (colors, 2): yellow on its whole
# line (``WHOLE_LINE``, ``look_line``), the one row the user must see now; ✓, ✗ and · stay
# mark-only.
MARK_COLORS = {"✓": "green", "✗": "red", "!": "yellow", "·": "dim", "◌": "dim"}
WHOLE_LINE = frozenset({"!"})
_STEP_MARK = re.compile(r"(?P<indent> *)(?P<mark>[✓✗!·◌])(?= |$)")
# An SGR escape's parameters that set a foreground hue (30-37, 39, 90-97): inside a ``!`` row they
# would make it half yellow (``look_line`` drops them; bold, dim and the like stay).
_HUE = re.compile(r"(?:3[0-79]|9[0-7])")


def mark(glyph: str, *, color: bool) -> str:
    """A step's or an item's mark (``✓``, ``✗``, ``!``, ``·``, ``◌``) in its color, when ``color``."""
    tint = MARK_COLORS.get(glyph)
    return paint(glyph, tint, enabled=color) if tint else glyph


def look_line(line: str, *, color: bool) -> str:
    """A line of a ``!`` row yellow on its whole line after its indent (decision C of 2026-12-20,
    colors 2: SGR 33, not bold), when ``color``. The yellow holds over the spans already painted
    in it: after each inner reset it is opened again, and an inner hue (a tag's blue) is dropped,
    its bold or dim kept, so that the line is never half yellow. Measured and kept plain, as every
    line (``plain``)."""
    text = line.lstrip(" ")
    if not color or not text:
        return line
    yellow = _COLORS["yellow"]
    again = f"\x1b[0;{yellow}m"

    def held(found: re.Match[str]) -> str:
        params = [part for part in found.group(0)[2:-1].split(";") if part]
        if not params or "0" in params:
            return again
        kept = [part for part in params if not _HUE.fullmatch(part)]
        return f"\x1b[{';'.join(kept)}m" if kept else ""

    body = SGR.sub(held, text)
    while body.endswith(again):         # a span that ended the line: the line's own reset closes it
        body = body[:-len(again)]
    return line[:len(line) - len(text)] + f"\x1b[{yellow}m{body}\x1b[0m"


def marked(line: str, *, color: bool) -> str:
    """A step line (``  ✓ the resync stopped``) with its mark painted, when ``color``: the mark
    that starts it after its indent, and nothing else of the line; a ``!`` line yellow whole
    (``look_line``, decision C of 2026-12-20)."""
    found = _STEP_MARK.match(line)
    if not color or found is None:
        return line
    if found.group("mark") in WHOLE_LINE:
        return look_line(line, color=True)
    return found.group("indent") + mark(found.group("mark"), color=True) + line[found.end():]


def marked_lines(lines: Sequence[str], *, color: bool) -> list[str]:
    """A row of one or more lines (its text wrapped under it): the first line's mark painted
    (``marked``), and every line of a ``!`` row yellow whole (``look_line``: the wrapped half of a
    row is the row too, decision C of 2026-12-20)."""
    if not lines:
        return []
    found = _STEP_MARK.match(lines[0])
    whole = color and found is not None and found.group("mark") in WHOLE_LINE
    return [marked(lines[0], color=color),
            *(look_line(line, color=True) if whole else line for line in lines[1:])]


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


# The leads that open a line (V2-01): painted with their colon, in their role. The closed list of
# the 2026-12-18 redesign (``LEADS``, conventions §1) is among them: done green; not yet, waiting,
# running, nothing to do, cancelled, dry run and a bare or Ctrl-C stop bold; differs, refused,
# cannot tell and error bold red; ``stopped at <step>:`` (a stop by an error) bold red and ``stopped (Ctrl-C)
# at <step>`` bold (``_STEP_LEADS``). A bare ``stopped:`` is a state the user chose (bold); a
# command whose ``stopped:`` means more paints its own first (``own_lead``). The older leads stay
# for the screens that still print them.
_LEADS: dict[str, Role] = {
    "error:": "fail", "cannot tell:": "fail", "refused:": "fail", "differs:": "fail",
    "done:": "ok",
    "not yet:": "planned", "waiting:": "planned", "running:": "planned", "nothing to do:": "planned",
    "cancelled:": "planned", "cancelled (Ctrl-C):": "planned", "stopped (Ctrl-C):": "planned",
    "stopped:": "planned",
    "no clone yet:": "planned", "no clone was made:": "planned",
    "no configuration yet:": "planned", "taken down:": "planned",
    "teardown in progress:": "planned", "not started yet:": "planned",
    "dry run:": "planned", "nothing changed:": "planned", "nothing ran:": "planned",
    "started:": "ok", "restarted:": "ok", "unfrozen:": "ok", "not started:": "fail", "not restarted:": "fail",
}
_LEAD = re.compile("|".join(re.escape(lead) for lead in sorted(_LEADS, key=len, reverse=True)))
# The leads that name a step (conventions §6): ``stopped at the clone:`` (an error stopped it) and
# ``stopped (Ctrl-C) at the conversion check`` (with or without a colon, a total after it).
_STEP_LEADS: tuple[tuple[re.Pattern[str], Role], ...] = (
    (re.compile(r"stopped \(Ctrl-C\) at [^:(]*[^:( ]:?"), "planned"),
    (re.compile(r"stopped at [^:]*[^: ]:"), "fail"),
)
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
# painted with its own subject (``check: replication would start``, as the mockups show it;
# ``init: replication would not start: it is frozen by rollback``, check's words for the state,
# V2-01; ``dry run recorded: rollback would refuse``), and exit 3's words alone after it, where
# replication is judged (``check: cannot tell: …``, ``report.cannot_tell``). ``dry run`` is the dry
# run's subject (``dry run passed``, ``dry run cannot tell: …``), ``mapping refresh`` the refresh's
# preview's (``mapping refresh would cache the catalogs: …``). ``run`` stays for the records and
# documents of earlier versions (``run would start``).
_SUBJECTS = ("admin state drop", "checkpoint replay", "checkpoint reset", "dfr configure", "dlq purge", "dlq replay",
             "host part", "mapping refresh", "transactions ack", "clone", "config", "dry run", "init", "password",
             "preparation", "replication", "resync", "rollback", "run", "teardown", "verify")
# The subjects that are a state, not a command: a verdict of theirs is a plan only (``replication
# would start``, ``… would not start yet``), so that a sentence such as ``replication started
# earlier …`` or teardown's ``replication stopped, and kept off at boot`` is never read as one.
_PLAN_SUBJECTS = frozenset({"replication"})
_OUTCOME = re.compile(r"(?P<command>(?:check|init|start|dry run recorded): )?(?:(?P<subject>"
                      + "|".join(map(re.escape, _SUBJECTS)) + r") )?(?P<phrase>"
                      + "|".join(pattern for pattern, _ in _OUTCOMES) + r")(?=$|[ :;,.)])")


def lead_span(line: str, *, phrases: bool = True) -> Optional[tuple[int, int, Role]]:
    """Where ``line``'s lead is (start, end) and its role, or None: a lead that opens it with its
    colon, else (``phrases``) the outcome phrase after its subject (only a plan's after a state's,
    ``_PLAN_SUBJECTS``), or with none for a plan (``would …``) and for exit 3 after a command's
    ``check: `` (``check: cannot tell: …``). ``line`` is plain."""
    for pattern, step_role in _STEP_LEADS:
        stepped = pattern.match(line)
        if stepped is not None:
            return 0, stepped.end(), step_role
    found = _LEAD.match(line)
    if found is not None:
        return 0, found.end(), _LEADS[found.group(0)]
    found = _OUTCOME.match(line) if phrases else None
    if found is None or found.group("subject") is None and not _subjectless(found):
        return None
    phrase = found.group("phrase")
    if found.group("subject") in _PLAN_SUBJECTS and not phrase.startswith("would "):
        return None
    role = next(role for pattern, role in _OUTCOMES if re.fullmatch(pattern, phrase))
    start = found.start("subject") if found.group("command") and found.group("subject") else found.start("phrase")
    return start, found.end("phrase"), role


def _subjectless(found: re.Match[str]) -> bool:
    """An outcome phrase with no subject before it that is a verdict all the same: a plan's
    (``would change x:``), or exit 3's after a command's ``check: `` where replication is judged
    (``check: cannot tell: the target does not answer``: replication tells nothing itself)."""
    phrase = found.group("phrase")
    return phrase.startswith("would ") or (bool(found.group("command")) and phrase == "cannot tell")


def lead(line: str, *, color: bool, look: bool = False, preview: bool = False, phrases: bool = True) -> str:
    """A headline's or a verdict's first line with its lead painted (V2-01, V2-02), when ``color``:
    the lead that opens it (``error:``, ``not yet:``, ``started:``) or (``phrases``: a verdict made
    of a subject and its outcome) the outcome phrase after its subject (``init <passed>``,
    ``check: <replication would not start yet>``), in its role's paint (``role_color``). The rest
    stays plain; a line with no lead, or painted already, stays as it is."""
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


def _yellow_whole(line: str) -> bool:
    """Whether ``line`` is a ``!`` row's line as ``look_line`` paints it: one yellow span from its
    indent to its end, its inner resets opening the yellow again. A wrapped line of the row is one
    too, without the ``! `` of the first (a lead painted yellow, or a mark alone, is not)."""
    text = line.lstrip(" ")
    yellow, reset = f"\x1b[{_COLORS['yellow']}m", "\x1b[0m"
    return text.startswith(yellow) and text.endswith(reset) and reset not in text[len(yellow):-len(reset)]


def cited(line: str, *, color: bool) -> str:
    """``line`` with each guide citation ``(getting started, …)`` or ``(runbook, …)`` dim, when
    ``color``; painted once (a line painted already keeps its spans). On a ``!`` row's line,
    the first or a wrapped one, the yellow is opened again after the citation (``look_line``):
    never a half-yellow line (decision C of 2026-12-20). A row given as one text (``look_row``'s
    lines joined) is cited line by line."""
    if not color or "(" not in line:
        return line
    if "\n" in line:
        return "\n".join(cited(part, color=True) for part in line.split("\n"))
    shown = _CITATION.sub(lambda found: paint(found.group(0), "dim", enabled=True), line)
    if shown != line and _yellow_whole(line):
        return look_line(shown, color=True)
    return shown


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
    # Screen-only, never in a JSON document (the 2026-12-18 redesign, conventions §2): the one-line
    # row a short screen prints for it (``✗ 3 tables are not verified yet``), and the step that
    # clears it (next:'s phrase and its commands) when it is the first blocker.
    short: Optional[str] = None
    step: Optional[tuple[str, tuple[Command, ...]]] = None
    # Rendering-only, never in a JSON document: each list ``detail`` gives cut, as --json always
    # gave it (up to five names, then ``… N more``), with every name of it (``(cut, whole)``
    # pairs), which the full rendering (the record, --verbose) shows in its place (the 2026-12-20
    # retest: ``… 1 more`` there named five of six). --json stays as it was (conventions §7, §8).
    whole: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        # A list given for the commands would make the item unhashable, and the renderer keys
        # the remedies it prints once by them.
        if not isinstance(self.commands, tuple):
            object.__setattr__(self, "commands", tuple(self.commands))
        object.__setattr__(self, "alternatives", tuple((note, tuple(commands))
                                                       for note, commands in self.alternatives))
        if self.step is not None and not isinstance(self.step[1], tuple):
            object.__setattr__(self, "step", (self.step[0], tuple(self.step[1])))
        object.__setattr__(self, "whole", tuple((cut, every) for cut, every in self.whole))

    @property
    def remedies(self) -> tuple[tuple[Optional[str], tuple[Command, ...]], ...]:
        """The first remedy (``action`` and ``commands``) when it has either, then the alternatives."""
        first = ((self.action, self.commands),) if self.action or self.commands else ()
        return first + self.alternatives

    @property
    def full_detail(self) -> str:
        """``detail`` as a screen and the full rendering show it: each cut list whole (``whole``)."""
        return wholly(self.detail, self.whole)


def wholly(text: str, whole: Sequence[tuple[str, str]]) -> str:
    """``text`` with each cut list of ``whole`` (``Check.whole``: ``(cut, every name)``) in full,
    at its last place in the text: a prefix such as ``now: `` or a suffix such as `` (accepted
    with --force)`` added since leaves it in place."""
    for cut, every in whole:
        head, found, tail = text.rpartition(cut)
        if found:
            text = head + every + tail
    return text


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
            detail_lines = item.full_detail.splitlines() or [""]
            first = prose_lines(detail_lines[0], indent=0, hang=column, width=width,
                                lead=f"  {mark} {padded(item.label, label_width)}  ")
            if color and mark in WHOLE_LINE:
                first = [look_line(line, color=True) for line in first]     # decision C of 2026-12-20
            elif color:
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
        return [unglued(lead + text)]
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


def _row_goes_on(line: str, column: int) -> bool:
    """``line`` is the next line of a row whose text starts at ``column``: at that indent exactly,
    not a mark, a label, a command's copy marker or a blank line."""
    return (line.startswith(" " * column) and line[column:column + 1] not in ("", " ")
            and not _SECTION_MARK.match(line) and not _LABEL_LINE.match(line) and not is_copy_marker(line))


def section_lines(lines: Sequence[str], *, color: bool = False,
                  labels: Sequence[str] = ("next:", "then:")) -> list[str]:
    """A report section's plain lines as the screen prints them (``report.render_text``): each
    block at column 0 under one of ``labels`` among them (``next_lines`` made with ``markers``
    False, which ``--json`` keeps as they are) is a block to copy: its label line, the note's
    further lines up to the one that ends in ``:``, then its commands (every line after it at
    indent 4 or more, up to a blank or a less indented line) through ``copy_block``. A block marked
    already is painted, not marked again. With ``color``, a step's ``✓``, ``✗`` or ``!`` that
    starts a line is painted too (``marked``), a ``!`` row on each of its lines: those of a row
    given as one text (``look_row``'s) and the lines right under it at its text column (decision C
    of 2026-12-20). Every other line is as it was."""
    heads = re.compile("(?:" + "|".join(re.escape(label) for label in labels) + ")(?= |$)")
    shown: list[str] = []
    number = 0
    while number < len(lines):
        line = lines[number]
        number += 1
        if not heads.match(line):
            if not _SECTION_MARK.match(line):
                shown.append(line)
                continue
            parts = line.split("\n")
            shown.append("\n".join(marked_lines(parts, color=color)))
            column = len(line) - len(line.lstrip(" ")) + 2
            while color and line.lstrip(" ").startswith("! ") and number < len(lines) \
                    and _row_goes_on(lines[number], column):
                shown.append(look_line(lines[number], color=True))
                number += 1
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


def _inner_colons_glued(said: str) -> str:
    """A label's words with the space after each colon inside it made ``GLUE``: a wrapped label's
    line never ends at an inner colon, which would read as the label's end (the line under it is
    no command; ``runnable_checks``). Only its last colon ends a line."""
    return said.replace(": ", ":" + GLUE)


def command_lines(note: Optional[str], commands: Sequence[Command], *, here: Optional[Where], label: str,
                  label_indent: int, width: Optional[int] = WIDTH, then_label: Optional[str] = None,
                  color: bool = False, markers: bool = True, say_confirmed: bool = True) -> list[str]:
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
    of a command typed with it, S4) says so: its note ends in ``, confirmed`` (``confirmed`` alone
    without a note), so that a pasted line is known not to ask. ``say_confirmed`` False leaves the
    word out: a dry run's screen (``dry run: nothing changed (…)``, the non-terminal preview) gives
    its question's offer alone (G06: ``next: [host] prepare it and start replication:``); a
    ``refused:`` screen keeps it.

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
        # next: always carries its tag (the 2026-12-18 redesign, conventions §3: where to run it);
        # → and then: as before, when the machine is not ``here``.
        if here is None or where != here or words[0] == "next:":
            words.append(tag(where))
        said = note.rstrip().removesuffix(":") if number == 0 and note else ""    # an action written with its colon
        if number and last is not None:
            said = step_note(last, group[0]) or ""
        last = group[-1]
        if say_confirmed and all(command.confirmed for command in group) and not (
                said == "confirmed" or said.endswith(", confirmed")):
            said = f"{said.rstrip('. ')}, confirmed" if said else "confirmed"
        if said:
            words.append(_inner_colons_glued(said) if words[0] == "next:" else said)
        head = prose_lines(" ".join(words) + (":" if len(words) > 1 else ""), indent=label_indent, hang=hang,
                           width=width)
        lines += [cited(line, color=color) for line in (labelled(head[0], color=color), *head[1:])]
        lines += copy_block([line for command in group for line in wrap_command(command.text)], color=color,
                            markers=markers)
    return lines


def next_lines(note: Optional[str], commands: Sequence[Command], *, here: Optional[Where] = "host",
               block: Sequence[str] = (), then_note: Optional[str] = None, then: Sequence[Command] = (),
               width: Optional[int] = WIDTH, color: bool = False, markers: bool = True,
               block_where: Where = "admin shell") -> list[str]:
    """A screen's ``next:`` step at column 0, as ``dfr`` alone prints it: the note with its
    commands (``command_lines``: next: always tagged), or ``block`` (the bootstrap or tools-only
    block, the taken-down host's move-away block: lines already wrapped for a paste, each at indent
    4) under ``next: [<block_where>] <note>:`` (``admin shell`` by default; ``host`` for a host's
    block); then ``then:`` with its commands, always tagged. Status, init and check print a "not
    yet" step with it too (``host_state.NotYet``). The block is one to copy (``copy_block``:
    between copy markers, bold with ``color``); ``markers`` False leaves the markers out. The new
    screens' one next: is ``next_block``."""
    if block:
        # A colon inside the note keeps the word after it: the heading's only line end at a colon
        # is its last (runnable_checks: a line ending in ":" has the commands below it).
        inner = (note or "").replace(": ", ":" + GLUE)
        head = prose_lines(f"next: {tag(block_where)} {inner}:", indent=0, hang=0, width=width)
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


def _error_rows(err: ReplicatorError, keep: Callable[[str], str]) -> tuple[list[str], list[str]]:
    """The error's rows (conventions §2: ``  ✗ <what blocks>``, ``  ! <what to see>``) and the rest
    of its why. A row is an ``err.rows`` entry (each ``✗ text`` or ``! text``; a plain text is a
    ``✗``), or a why line that starts with ``✗ `` or ``! ``: those stay on the screen, the other
    why lines go to the full rendering only."""
    rows: list[str] = []
    for row in getattr(err, "rows", ()) or ():
        said = keep(str(row)).strip()
        rows.append(said if said[:2] in ("✗ ", "! ") else f"✗ {said}")
    rest: list[str] = []
    for line in keep(err.why).splitlines() if err.why else []:
        (rows if line.lstrip()[:2] in ("✗ ", "! ") else rest).append(line.strip() if line.lstrip()[:2] in ("✗ ", "! ")
                                                                    else line)
    return rows, rest


# ``<command> refused: <why>[; nothing changed]``: a refusal in the words of before the skeleton
# (``teardown refused: …``, ``checkpoint reset refused: …``, ``dfr configure refused: …``). An
# option's (``--delete-clone refused: the clone stays``) keeps its words: it names what is refused.
_REFUSAL = re.compile(r"(?:dfr )?[a-z][a-z -]*? refused: (?P<why>.+?)(?:; nothing changed)?\Z", re.S)


def _opens_with_lead(text: str) -> bool:
    """``text`` opens with a lead of its own (``not yet:``, ``refused:``, ``cannot tell:``, a
    ``stopped at <step>:``): no ``error:`` before it."""
    return lead_span(text, phrases=False) is not None


def format_error(err: ReplicatorError, *, color: bool = False, here: Optional[Where] = "host",
                 width: int = WIDTH, verbose: bool = False, screen: bool = True,
                 mask: Optional[Callable[[str], str]] = None) -> str:
    """An error in the skeleton of every screen (the 2026-12-18 redesign, conventions §1-§3, §7):
    line 1, the rows, one ``next:``, and the dim ``details:`` line after a failure.

    - **Line 1**: ``error: <what>``; ``refused: <what>`` for a refusal (``err.kind`` refused: a
      command that refused before anything ran); the what alone when it opens with a lead of its
      own (``not yet: …``, ``cannot tell: …``) or is a "not yet" (``host_state.NotYet``, and a
      fresh host's ``config.layers.ConfigMissing``: STYLE rule 1, a planned state is no error).
      It is recorded as the command's line 1 (``activity.said``).
    - **Rows**: ``err.rows`` and the why lines that start with ``✗ ``/``! `` (``_error_rows``),
      at indent 2. A bug's crash file stays: ``  trace: <path>`` (STYLE rule 32).
    - **next:** at column 0, always with its tag (``[host]`` / ``[admin shell]``), one command
      block; a bug's ``then:`` step (attach the trace) right under it.
    - The rest of the why, AWS's whole answer (``err.detail``) and the other way
      (``err.alternative``) are the full rendering's: ``verbose`` (``--verbose``, and what
      ``main`` keeps in the record) shows them, the why under ``  why:`` as before. A default
      screen that left them out ends with ``details: dfr logs --activity -n 1 --output`` (dim)
      when the record holds them (``activity.holds_detail``), never after a "not yet" or a
      refusal.

    ``here`` is kept for the callers; next: carries its tag whatever it is. On a screen
    (``screen``) one blank line goes before ``next:`` and its commands are a block to copy;
    ``screen`` False (the journal, a log: foundation §6) has neither, and no ``details:``, and is
    the full rendering whatever ``verbose`` says (the why, AWS's answer, every step, the other
    way): no screen is left for them to be read on. ``mask`` (``redact``) masks
    the error's words before they are laid out and painted: a mask applied after the color could
    take a color's end along with a secret and leave the rest of the terminal bold."""
    del here
    from .. import activity

    verbose = verbose or not screen         # the journal is a log: the full rendering

    # Looked up, not imported: host_state loads the configuration's model (pydantic, yaml), which
    # a usage error never needs; a NotYet exists only once it is loaded (the review of K1), and a
    # ConfigMissing once the configuration's layers are.
    state = sys.modules.get("dsql_fallback_replicator.host_state")
    layers = sys.modules.get("dsql_fallback_replicator.config.layers")
    fresh = layers is not None and isinstance(err, layers.ConfigMissing) and err.host
    planned = bool(fresh or state is not None and isinstance(err, state.NotYet) and err.planned)
    keep = mask or str
    what = keep(err.what)
    # A refusal says so once (the phrases: ``refused: <why>``, never ``(nothing changed)``, never
    # the command's name): a what written before the skeleton, ``teardown refused: dfr rollback by
    # alice is in progress …; nothing changed`` (meta.operation.refusal and the commands' own), is
    # line 1 ``refused: dfr rollback by alice is in progress …``. The document keeps the what.
    worded = None if planned else _REFUSAL.match(what)
    if worded is not None:
        what = worded.group("why")
    refused = not planned and (err.kind == "refused" or worded is not None or what.startswith("refused: "))
    if refused:
        what = what.removesuffix(f"; {NOTHING_CHANGED}")
    if planned or _opens_with_lead(what):
        head = what
    else:
        head = f"{'refused' if refused else 'error'}: {what}"
    activity.said(head)
    lines = prose_lines(head, indent=0, hang=0, width=width, clauses=True)
    # Only the lead is painted (V2-01, V2-02): error: and refused: bold red, a "not yet:" or "no
    # configuration yet:" bold (planned, no hue); the rest of the line stays plain.
    lines[0] = lead(lines[0], color=color, phrases=False)
    rows, why_lines = _error_rows(err, keep)
    for row in rows:
        lines += marked_lines(prose_lines(row, indent=2, hang=4, width=width), color=color)
    if verbose and why_lines:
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
    if not verbose:
        # One next: (conventions §3): the first step's commands; the later steps (the other
        # machine's, the one after a command that asks) are the full rendering's.
        groups = steps(commands)
        commands = tuple(groups[0][1]) if groups else ()
    lines += command_lines(keep(err.action) if err.action else err.action, commands, here=None, label="next:",
                           label_indent=0, width=width, then_label="then:", color=color, markers=screen)
    # The step after it (a bug's "attach the trace file"), right under its block (R-D: no blank line).
    # Only with its commands, as error_json reads it: host_state.NotYet's then_note pairs with its
    # ``then`` (the next: note says it already), and printed alone it repeated that step.
    if err.then_commands:
        then = tuple(Command(keep(c.text), c.where, c.confirmed) for c in err.then_commands)
        lines += command_lines(keep(err.then_note) if err.then_note else None, then, here=None, label="then:",
                               label_indent=0, width=width, then_label="then:", color=color, markers=screen)
    other = tuple(Command(keep(c.text), c.where, c.confirmed) for c in err.alternative)
    if verbose:
        # The other way, a block of its own under a second next: whose note says "or" (CRIT-08):
        # the full rendering's, never the default screen's (one next:, conventions §3).
        lines += command_lines(keep(err.alternative_note) if err.alternative_note else None, other, here=None,
                               label="next:", label_indent=0, width=width, then_label="then:", color=color,
                               markers=screen)
    left_out = bool(why_lines or err.detail or other or err.alternative_note)
    if screen and not verbose and not planned and not refused and left_out and activity.holds_detail():
        lines += ["", details_line(HOST_DETAILS, color=color)]
    return "\n".join(apart(lines) if screen else lines)


# --------------------------------------------------------------------------- the skeleton (2026-12-18)
#
# One skeleton for every screen (the user's approval of 2026-12-18; /tmp spec conventions.json):
#
#     <line 1: the state>                    state_line / status_line
#       <rows>                               blocker_row, look_row, labelled_rows
#                                            (one blank line)
#     next: [host|admin shell] <label>:      next_block
#         <one command>
#                                            (one blank line)
#     details: <the log>                     details_line (dim; after a failure, a stop, cannot tell)
#
# A preview ends at its question instead of next: (preview_header, preview_rows; prompt.ask).
# ``skeleton`` puts the parts together with one blank line between them.

# The closed list of line 1's leads (conventions §1). ``stopped`` is followed by `` at <step>`` (an
# error stopped it) or `` (Ctrl-C)`` (`` at <step>`` after it when something changed). ``differs`` is
# verify's: it did its work, and what it found is not all good (exit 1).
LEADS: tuple[str, ...] = ("not yet", "waiting", "running", "done", "differs", "nothing to do", "refused",
                          "cancelled", "stopped", "cannot tell", "dry run", "error")
# The paint of each lead (conventions §1): done green; differs, refused, cannot tell, error and a stop at a
# step (by an error) red; the others bold (a planned state, no hue).
LEAD_ROLES: dict[str, Role] = {"not yet": "planned", "waiting": "planned", "running": "planned", "done": "ok",
                               "differs": "fail", "nothing to do": "planned", "refused": "fail", "cancelled": "planned",
                               "stopped": "planned", "cannot tell": "fail", "dry run": "planned", "error": "fail"}

# The phrases every screen shares (conventions' phrases).
NOTHING_CHANGED = "nothing changed"
CANCELLED_CTRL_C = "cancelled (Ctrl-C): nothing changed"           # Ctrl-C at a question, after a newline
STOPPED_CTRL_C = "stopped (Ctrl-C)"
REPLICATION_GOES_ON = "stopped (Ctrl-C): replication goes on"      # Ctrl-C in status --wait / --watch
READ_STOPPED = "stopped (Ctrl-C): nothing changed"                # the same when replication is not on
RUN_AGAIN = "to go ahead after all, run it again"                 # next: after a cancel
GO_ON_AGAIN = "to go on from there, run it again"                 # next: after a Ctrl-C that changed something
NO_TERMINAL = "dry run: nothing changed (no terminal to ask in)"  # a preview without a terminal
PREVIEW_NOTES = ("billed from now on", "cannot be undone", "one way")
# The host's pointer to a command's record (conventions §7): the dim details: line names it.
HOST_DETAILS = "dfr logs --activity -n 1 --output"
DETAILS = "details: "
# A run this long or longer ends line 1 with its total (conventions §1): ``(11m 0s)``.
TOTAL_FROM = 60.0


def _lead_word(lead_text: str) -> Optional[str]:
    """The closed-list lead ``lead_text`` is or starts with (``stopped at the clone`` is
    ``stopped``), or None."""
    for word in sorted(LEADS, key=len, reverse=True):
        if lead_text == word or lead_text.startswith(word + " "):
            return word
    return None


def lead_role(lead_text: str) -> Role:
    """The role of a line 1's lead: ``LEAD_ROLES``'s, and fail for ``stopped at <step>`` (an error
    stopped it; ``stopped (Ctrl-C) at <step>`` stays bold)."""
    word = _lead_word(lead_text)
    if word is None:
        raise ValueError(f"line 1's lead is one of {', '.join(LEADS)}, not {lead_text!r}")
    if word == "stopped" and lead_text.startswith("stopped at "):
        return "fail"
    return LEAD_ROLES[word]


def total(seconds: Optional[float]) -> str:
    """`` (11m 0s)`` for a run of a minute or more (conventions §1), else nothing."""
    return f" ({format_duration(seconds)})" if seconds is not None and seconds >= TOTAL_FROM else ""


def _fitting(head: str, reason: Union[str, Sequence[str]], tail: str, width: int) -> str:
    """``head`` + the first of ``reason``'s forms (longest first) whose line fits ``width`` cells,
    else the last one; ``tail`` after it."""
    forms = [reason] if isinstance(reason, str) else list(reason)
    if not forms:
        return head.rstrip(": ").rstrip() + tail
    for form in forms:
        line = f"{head}{form}{tail}" if form else head.rstrip(": ").rstrip() + tail
        if cells(line) <= width:
            return line
    last = forms[-1]
    return f"{head}{last}{tail}" if last else head.rstrip(": ").rstrip() + tail


def state_line(lead_text: str, reason: Union[str, Sequence[str]] = "", *, took: Optional[float] = None,
               color: bool = False, record: bool = True, width: int = WIDTH) -> str:
    """Line 1 of a screen (conventions §1): ``<lead>: <reason>``, one line that never wraps.

    ``lead_text`` is one of ``LEADS`` (``done``, ``not yet``, ``refused`` …), or one that starts with
    one: ``stopped at the clone``, ``stopped (Ctrl-C) at the conversion check``, ``cancelled
    (Ctrl-C)``. ``reason``: the words after the colon, or its forms longest first (the first whose
    line fits ``width`` cells is used: shorten instead of wrap); empty, the lead alone (``stopped
    (Ctrl-C) at the clone``). ``took``: the run's seconds, said `` (11m 0s)`` at the end from a
    minute on. ``record``: the line is this command's line 1 in its activity record
    (``activity.said``). ``color``: the lead painted in its role (``LEAD_ROLES``), the rest plain.
    ``ValueError`` for a lead off the list."""
    from .. import activity

    role = lead_role(lead_text)
    line = _fitting(f"{lead_text}: ", reason, total(took), width)
    if record:
        activity.said(line)
    if not color:
        return line
    end = len(lead_text) + (1 if line[len(lead_text):len(lead_text) + 1] == ":" else 0)
    return paint(line[:end], role_color(role), enabled=True) + line[end:]


def status_line(word: str, reason: Union[str, Sequence[str]], *, role: Optional[Role] = None, color: bool = False,
                record: bool = True, width: int = WIDTH) -> str:
    """Status's line 1 (conventions §1): ``<WORD>  <reason>``, two spaces, one line (``reason``'s
    forms as ``state_line``'s). The word painted in ``role`` when given with ``color`` (status
    paints its words as it always has: ``status_cmd``'s roles). Recorded as line 1 (``record``)."""
    from .. import activity

    line = _fitting(f"{word}  ", reason, "", width)
    if record:
        activity.said(line)
    if not color or role is None:
        return line
    return paint(word, role_color(role), enabled=True) + line[len(word):]


def _mark_row(sign: str, text: str, *, color: bool, width: int) -> str:
    """``  <sign> <text>``, its mark painted with ``color`` (a ``!`` row yellow on every line of
    it: ``marked_lines``); a text too long for ``width`` goes on at indent 4, under the text (the
    walkthrough's rollback dry run: ``  ✗ 5 tables differ … wrote:`` / ``    ecommerce.inventory,
    …``). The lines joined with line ends."""
    return "\n".join(marked_lines(prose_lines(text, indent=4, hang=4, width=width, lead=f"  {sign} "), color=color))


def blocker_row(text: str, *, color: bool = False, width: int = WIDTH) -> str:
    """``  ✗ <what blocks now, as a fact>`` (conventions §2): only what blocks the thing line 1
    names; no command on it (next: carries it). One line by rule; a longer text goes on at indent
    4 (the lines joined with ``\\n``) rather than pass ``width``."""
    return _mark_row("✗", text, color=color, width=width)


def look_row(text: str, *, color: bool = False, width: int = WIDTH) -> str:
    """``  ! <what you must see now>`` (conventions §2): only when it changes what to do next, and
    a moment during a run the user acts on (``  ! cutover_at 02:53 UTC: …``). Wrapped as
    ``blocker_row``; with ``color`` yellow on each of its lines (decision C of 2026-12-20)."""
    return _mark_row("!", text, color=color, width=width)


def labelled_rows(rows: Sequence[tuple[str, str]], *, width: int = WIDTH, column: Optional[int] = None) -> list[str]:
    """Rows of ``  <label>  <text>`` with the texts aligned (conventions §2 and §4): a stop's
    ``done`` / ``to do``, a finish's ``left``, a preview's kinds and ``stays``. The label column is
    the widest label's (``column``: a text column of its own, counted from the line's start), two
    spaces after it. A row too wide for ``width``: its text wraps at the text column; a word that
    is alone too long stands alone on the next line there (the one-word exemption)."""
    if not rows:
        return []
    labels = max(cells(label) for label, _ in rows)
    at = column if column is not None else 2 + labels + 2
    lines: list[str] = []
    for label, text in rows:
        head = "  " + padded(label, at - 4) + "  "
        if cells(head + text) <= width or " " not in text.strip():
            if cells(head + text) > width and cells(head) + 1 < width:
                lines += [head.rstrip(), " " * at + text]       # a word too long: alone, at the text column
            else:
                lines.append(head + text)
            continue
        first = text.split(" ", 1)[0]
        if cells(head + first) > width and cells(head) + 1 < width:
            # Its first word does not fit after the label (an ARN, a long name): the label alone,
            # the text from the next line at the text column, that word alone on its line.
            lines += [head.rstrip(), *prose_lines(text, indent=at, hang=at, width=width)]
            continue
        lines += prose_lines(text, indent=at, hang=at, width=width, lead=head)
    return lines


def stop_rows(done: Optional[str] = None, to_do: Optional[str] = None, *, width: int = WIDTH) -> list[str]:
    """A stopped run's rows (conventions §6): ``  done   <what changed>`` and ``  to do  <what is
    left, by name>``, aligned; each only when given."""
    return labelled_rows([*([("done", done)] if done else []), *([("to do", to_do)] if to_do else [])], width=width)


def left_rows(items: Sequence[str], *, width: int = WIDTH) -> list[str]:
    """A finished run's ``  left  <thing> <name> (billed|running)`` rows (conventions §2): what is
    now the user's. A final screen with them may end without next:."""
    return labelled_rows([("left", item) for item in items], width=width)


def preview_header(action: str, *, region: Optional[str] = None, account: Optional[str] = None,
                   note: Optional[str] = None, color: bool = False) -> str:
    """A preview's first line (conventions §4): ``would <action> in <Region>, account <id>
    (<note>):``; without a place, ``would <action> (<note>):`` (``would take the fallback down
    (cannot be undone):``); without a note, no parenthesis (``would finish the teardown started
    03:22 UTC (6 of 7 done):`` carries its count in ``action``). ``note`` is one of
    ``PREVIEW_NOTES`` as a rule. ``would <verb>`` bold with ``color`` (a plan, never green)."""
    place = f" in {region}, account {account}" if region and account else ""
    line = f"would {action}{place}" + (f" ({note})" if note else "") + ":"
    if not color:
        return line
    verb = line.split(" ", 2)
    end = len(verb[0]) + 1 + len(verb[1]) if len(verb) > 1 else len(line)
    return paint(line[:end], role_color("planned"), enabled=True) + line[end:]


def preview_rows(rows: Sequence[tuple[str, str]], *, stays: Optional[str] = None, width: int = WIDTH) -> list[str]:
    """A preview's rows (conventions §4): ``  <kind>  <exact name>``, aligned; a delete ends with
    ``  stays  <what it does not touch>`` in the same column."""
    return labelled_rows([*rows, *([("stays", stays)] if stays else [])], width=width)


def preview_lines(header: str, rows: Sequence[str], *, looks: Sequence[str] = (), blockers: Sequence[str] = (),
                  color: bool = False) -> list[str]:
    """A preview above its question: the header, its rows, then (after one blank line) the ``!``
    rows the user must see before typing the word and the ``✗`` rows a ``force`` accepts. The
    question follows after one blank line (``prompt.ask``)."""
    lines = [header, *rows]
    marks = [*(look_row(text, color=color) for text in looks), *(blocker_row(text, color=color) for text in blockers)]
    return lines + (["", *marks] if marks else [])


def next_block(label: str, commands: Union[Command, Sequence[Command]] = (), *, where: Optional[Where] = None,
               block: Sequence[str] = (), value: Optional[str] = None, color: bool = False,
               width: int = WIDTH, markers: bool = True) -> list[str]:
    """The one ``next:`` (conventions §3): ``next: [host] <label>:`` on one line, then one command at
    indent 4 (wrapped with `` \\`` past 76 columns), or ``block``'s lines (a paste-safe shell block,
    already laid out, each line given without its indent), or ``value`` (a value to copy that is no
    command: the writer endpoint after a rollback, printed alone at indent 4, no tag). Two or more
    lines go between copy markers (``copy_block``: ``  -- copy from here: N lines ---`` …). The tag
    is ``where``'s, else the first command's machine; a value alone has none. ``label`` is the
    imperative phrase (a precondition opens it, a deadline closes it), with or without its colon;
    no citation, no reassurance, no second step. Bold commands and painted labels with
    ``color``."""
    if isinstance(commands, Command):
        commands = (commands,)
    said = label.rstrip().removesuffix(":")
    tagged = where or (commands[0].where if commands else None) or ("host" if block else None)
    words = ["next:", *([tag(tagged)] if tagged and value is None else []), _inner_colons_glued(said)]
    # One line by rule; a label too long for it wraps at column 0 (hang 0) rather than pass 76.
    head = prose_lines(" ".join(word for word in words if word) + ":", indent=0, hang=0, width=width)
    lines = [labelled(head[0], color=color), *head[1:]]
    if value is not None:
        return lines + [_after_indent(f"    {value}", "bold", enabled=color)]
    if block:
        return lines + copy_block([f"    {line}" for line in block], color=color, markers=markers)
    body = [line for command in commands for line in wrap_command(command.text)]
    return lines + copy_block(body, color=color, markers=markers)


def log_pointer(command: Optional[str] = None, *, anchored: bool = True) -> str:
    """The host's pointer to a command's record (conventions §7): ``dfr logs --activity -n 1
    --output``; with ``command``, the one that names it, so that a later command never hides it:
    ``dfr logs --activity --grep '^start\\b' -n 1 --output`` (``anchored`` False: ``--grep
    verify``). Anchored at the command's start and a word's end: ``--grep`` is a Python regular
    expression matched on each word of a row (``activity.filtered``: who, the command, how it
    ended), and ``^start`` alone also took run's ``started`` rows, which systemd's restart of run
    after a failed dfr start would put above start's own."""
    if not command:
        return HOST_DETAILS
    pattern = f"'^{command}\\b'" if anchored else (command if re.fullmatch(r"[\w.-]+", command) else f"'{command}'")
    return f"dfr logs --activity --grep {pattern} -n 1 --output"


def details_line(where: str, *, color: bool = False) -> str:
    """``details: <where>``, dim (conventions §7): the last line after a failure, a stop or cannot
    tell, where the log holds the detail. The host's ``where`` is ``log_pointer()``; the Mac's
    ``~/dfr-setup/<form>.log``."""
    return quiet(f"{DETAILS}{where}", color=color)


def details_lines(command: Optional[str] = None, *, color: bool = False, anchored: bool = True) -> list[str]:
    """``["", "details: dfr logs …"]`` when this command's record holds its full rendering
    (``activity.holds_detail``), else nothing: the host's dim last line and its blank line. Write
    it to the terminal only (``activity.show(err, text, full="")``, ``say_details``): the record is
    what it points to."""
    from .. import activity

    if not activity.holds_detail():
        return []
    return ["", details_line(log_pointer(command, anchored=anchored), color=color)]


def say_details(stream: TextIO, command: Optional[str] = None, *, color: bool = False, anchored: bool = True) -> bool:
    """Write ``details_lines`` to ``stream``'s terminal only, not to the record; whether it did."""
    from .. import activity

    lines = details_lines(command, color=color, anchored=anchored)
    if lines:
        activity.show(stream, "\n".join(lines) + "\n", full="")
    return bool(lines)


def skeleton(first: str, rows: Sequence[str] = (), next_lines_: Sequence[str] = (),
             details: Sequence[str] = ()) -> str:
    """A whole screen (conventions' anatomy): line 1, its rows, one blank line, the next: block, one
    blank line, the details: line. Empty parts take no blank line. No line end at the end."""
    lines = [first, *rows]
    for part in (next_lines_, [line for line in details if line.strip()]):
        if part:
            lines += ["", *part]
    return "\n".join(lines)


def cancelled_line(got: str, expected: str, *, color: bool = False) -> str:
    """``cancelled: nothing changed (got an empty line, not yes)`` (conventions' phrases):
    ``got`` is what came (``an empty line``, ``no answer``, ``"y"``, ``another answer``),
    ``expected`` the word or what was asked for (``yes``, ``teardown``, ``a reason``). Recorded as
    line 1 in the record's form: a quoted answer (typed text) as ``another answer``. The line
    returned still quotes it: printed with ``out.write`` it is kept as is, so a caller that prints
    it puts ``cancelled_line(answer.got_logged, …)`` in the record (``activity.show``'s ``full``),
    or uses ``prompt.say_cancelled``."""
    from .. import activity

    line = state_line("cancelled", f"{NOTHING_CHANGED} (got {got}, not {expected})", color=color, record=False)
    logged = "another answer" if got.startswith('"') else got
    activity.said(f"cancelled: {NOTHING_CHANGED} (got {logged}, not {expected})")
    return line


def after_ctrl_c(stream: Any) -> None:
    """The newline first at Ctrl-C (conventions §8; R-03): the terminal's ``^C`` is still on the
    cursor's line (a question's, the watch's footer, a live line). Nothing when ``stream`` is no
    terminal."""
    isatty = getattr(stream, "isatty", None)
    try:
        if isatty and isatty():
            stream.write("\n")
            stream.flush()
    except (OSError, ValueError):
        pass
