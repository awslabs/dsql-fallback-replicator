# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr logs --activity``: the activity log's view (who ran what, and how it ended), and the
handler of ``dfr logs`` run by hand (the wrapper reads the journal). The read side of the
activity log (``activity.entries``, ``activity.commands``, ``activity.boundaries``,
``activity.filtered``, ``activity.view_line``) is read here; ``commands.cmd_logs`` hands every
``dfr logs`` to ``cmd_logs`` (the 2026-12-18 redesign: the view is a module of its own, apart
from the command catalog).

The list (G09 of the 2026-12-18 redesign; R-04 of the live test)::

    the last 20 commands run on this host

    2026-12-18 UTC
      03:06:13  systemd   run                                        started
      03:06:14  ssm-user  start                                      done
      03:06:58  ssm-user  status --wait                              READY
      03:07:48  ssm-user  shell dsql -c "SELECT (SELECT count(*)...  exit 0

Line 1 says what is shown (no total, no path); a date line a UTC day, a blank line between days;
a row ``HH:MM:SS  user  command  outcome``: the user padded to the widest shown (at most 12 cells),
the command padded to the widest shown and cut with ASCII ``...`` (so that the outcome column
stands on any terminal) where the widest outcome would pass 76 cells, and the outcome one word
that is never cut (``activity.outcome``), painted by its role. Without ``-n``, ``--since`` and
``--until`` the rows start at this fallback's configure (``activity.boundaries``; at most the
last 20); a view that reaches past it marks the place with the dim line ``  above: the fallback
taken down <YYYY-MM-DD HH:MM> UTC``. ``--output`` shows the last command (``-n`` of them) in full:
its header row, bold, with its exit and time, then the rendering its record kept, without the
file's ``    | ``. A view points nowhere: no More: line, no next:."""

from __future__ import annotations

import argparse
import re
import sys
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Optional

from .. import activity
from ..errors import ConfigError
from ..exit_codes import ExitCode
from ..runnable import Command, dfr
from .commands import ACTIVITY_FILTERS, ACTIVITY_LAST, JOURNAL_OPTIONS, load_config_from_args

WIDTH = 76
# The journal's options as each may be typed (``main._logs_arguments``), to name them in the order
# they were typed when --activity refuses them.
_TYPED = {"errors": ("--errors",), "follow": ("-f", "--follow"), "pager_end": ("-e", "--pager-end"),
          "no_pager": ("--no-pager",), "reverse": ("-r", "--reverse"), "catalog": ("-x", "--catalog"),
          "priority": ("-p", "--priority"), "resync": ("--resync",), "service": ("--service",)}
NOT_VIA_WRAPPER = "the service's log is read by the installed dfr on the replicator host"
NONE_YET = "no command recorded on this host yet"
OFF = "the activity log is off (observability.activity_log: null)"
SINCE_CONFIGURED = "since this fallback was configured"
IN_FULL = ", in full"
# What a cut command (and a cut pattern on line 1) ends with: ASCII, of one width on every terminal.
CUT = "..."
# The user column at most: one long name (32 characters is a valid Linux user) does not push the
# command out of every row (the review of re-test batch 1, S3).
_USER_CELLS = 12


def cmd_logs(args: argparse.Namespace) -> int:
    """dfr logs --activity: the activity log's view (without a configuration, the default log).
    Without --activity the wrapper reads the journal as root and gives it to ``--render``
    (``logs.render_journal``: a line a record, for a person; the 2026-12-07 output review, finding
    S15); run by hand, it says that the installed dfr reads it (exit 2)."""
    if getattr(args, "render", False):
        from ..logs import render_journal

        return render_journal(iter(sys.stdin.readline, ""), sys.stdout)
    if not args.activity:
        raise ConfigError(NOT_VIA_WRAPPER, action="run the installed dfr", commands=(dfr("logs"),))
    _refuse_journal_options(args)
    try:
        load_config_from_args(args)
    except ConfigError:
        activity.configure(activity.DEFAULT_PATH, False)
    if not activity.current.path:
        sys.stdout.write(OFF + "\n")
        return ExitCode.OK
    since, until, grep, times = _activity_filters(args)
    found = activity.commands(activity.entries(activity.read()))
    if not found:
        sys.stdout.write(NONE_YET + "\n")
        return ExitCode.OK
    from .output import color_enabled

    color = color_enabled(sys.stdout, no_color=bool(getattr(args, "no_color", False)))
    marks = activity.boundaries(found)
    output = args.output is not None
    # The list's default: this fallback's commands only, from its configure (G09).
    stop = marks[-1][0] if not output and args.lines is None and since is None and until is None and marks else 0
    matching = {id(entry) for entry in activity.filtered(found[stop:], since=since, until=until, grep=grep)}
    chosen = [(i, entry) for i, entry in enumerate(found) if i >= stop and id(entry) in matching]
    pattern = args.grep if grep is not None else None
    if not chosen:
        sys.stdout.write(first_line(None, 0, times, pattern, stopped=stop > 0, output=output) + "\n")
        return ExitCode.OK
    shown = chosen[-(args.lines or (1 if output else ACTIVITY_LAST)):]
    lines = [first_line(len(shown), len(chosen), times, pattern, stopped=stop > 0, output=output), ""]
    above = _above(marks, shown)
    lines += records(shown, above, color=color) if output else rows(shown, above, color=color)
    sys.stdout.write("\n".join(lines) + "\n")
    return ExitCode.OK


# --------------------------------------------------------------------------- refusals


def _typed_at(dest: str) -> int:
    """Where the journal option ``dest`` was typed among the command's words (``activity.words``),
    to name several in that order; past the end when it is not found there."""
    forms = _TYPED.get(dest, ())
    for i, word in enumerate(activity.words):
        if word in forms or any(word.startswith(form + "=") for form in forms if form.startswith("--")):
            return i
    return len(activity.words)


def again(args: argparse.Namespace, *, since: Optional[str] = None, until: Optional[str] = None,
          output: Optional[bool] = None, grep: Optional[str] = None) -> Command:
    """``dfr logs --activity`` with the -n, --output, --grep, --since and --until typed: a time or
    a pattern given in place of the typed one (``since``, ``until``, ``grep``), --output left out
    or kept without a format (``output``). A value that starts with a dash is joined to its option
    (``--since=-1h``), as argparse reads it back."""
    words = ["logs", "--activity", *(["-n", str(args.lines)] if args.lines else [])]
    if (args.output is not None) if output is None else output:
        words.append("--output")
    for option, value in (("--grep", args.grep if grep is None else grep),
                          ("--since", args.since if since is None else since),
                          ("--until", args.until if until is None else until)):
        if value is not None:
            words += [f"{option}={value}"] if value.startswith("-") else [option, value]
    return dfr(*words)


def _refuse_journal_options(args: argparse.Namespace) -> None:
    """The journal's options do nothing with --activity: refused, never ignored (``-f`` would
    follow nothing), in the house form (G09): ``-f is for the service's log (dfr logs), not
    --activity``, two named, three or more ``-f and 2 more``, with the typed command without them
    as next:. --output with a format (journalctl's): ``--output takes no format with --activity``.
    Exit 2. (``commands.only_with`` keeps its words for run's refusals.)"""
    given = [(dest, flag) for dest, flag in JOURNAL_OPTIONS
             if dest not in ACTIVITY_FILTERS and getattr(args, dest, None)]
    if given:
        from .output import cells

        names = [flag for _, flag in sorted(given, key=lambda item: _typed_at(item[0]))]
        one = len(names) == 1
        tail = f" {'is' if one else 'are'} for the service's log (dfr logs), not --activity"
        # Line 1 never wraps: the names, the first and how many more, or the count alone.
        forms = [names[0]] if one else [*([f"{names[0]} and {names[1]}"] if len(names) == 2 else []),
                                        f"{names[0]} and {len(names) - 1} more", f"{len(names)} options"]
        listed = next((form for form in forms if cells(f"error: {form}{tail}") <= WIDTH), forms[-1])
        raise ConfigError(f"{listed}{tail}", action=f"leave {'it' if one else 'them'} out", commands=(again(args),))
    if isinstance(args.output, str) and args.output != "":
        raise ConfigError("--output takes no format with --activity", action="leave out the format",
                          commands=(again(args, output=True),))


# --------------------------------------------------------------------------- filters (other30)


def _utc_now() -> datetime:
    """The moment a relative --since is resolved against, once (tests pin it)."""
    return datetime.now(timezone.utc)


def moment_words(moment: datetime) -> str:
    """A filter's moment on line 1, whole (G09): ``2026-12-18 03:19 UTC``, with its seconds when
    they are not 0; never the today form, so that a wrong --since (the wrong day) shows itself."""
    return f"{moment:%Y-%m-%d %H:%M:%S} UTC" if moment.second else f"{moment:%Y-%m-%d %H:%M} UTC"


def _moment(args: argparse.Namespace, value: str, option: str, now: datetime) -> datetime:
    """``timeinput.filter_moment``; its refusal gives the typed command as next:, with ``today``
    for the --since it cannot read or ``now`` for the --until (G09), and a time with no zone the
    same time in UTC (``TimeRefused.suggestion``)."""
    from .. import timeinput

    given = option.lstrip("-")
    try:
        return timeinput.filter_moment(value, option, now)
    except timeinput.TimeRefused as refused:
        if refused.suggestion is None:
            raise
        raise ConfigError(refused.what, action="give the time in UTC, as dfr's screens do",
                          commands=(again(args, **{given: refused.suggestion}),)) from None
    except ConfigError as refused:
        raise ConfigError(refused.what, action=refused.action or timeinput.FILTER_HINT,
                          commands=(again(args, **{given: "today" if given == "since" else "now"}),)) from None


def _activity_filters(args: argparse.Namespace) -> tuple[Optional[datetime], Optional[datetime],
                                                        Optional[re.Pattern[str]], str]:
    """``logs --activity``'s --since, --until and --grep (other30): the moments, resolved once
    against now (``timeinput.filter_moment``: dfr's form, ISO, -1h, 30m ago, today, yesterday, a
    date and a clock in UTC), the pattern (case-insensitive when it has no capital, as journalctl's
    --grep), and the time words line 1 says (``since 2026-12-18 04:00 UTC``). A time or a pattern
    it cannot read: exit 2."""
    now = _utc_now()
    since = _moment(args, args.since, "--since", now) if args.since is not None else None
    until = _moment(args, args.until, "--until", now) if args.until is not None else None
    grep: Optional[re.Pattern[str]] = None
    if args.grep is not None:
        try:
            grep = re.compile(args.grep, 0 if any(c.isupper() for c in args.grep) else re.IGNORECASE)
        except re.error as exc:
            raise ConfigError(f"--grep {_quoted(args.grep)} is not a regular expression", why=str(exc),
                              action="give a regular expression, such as 'stopped|refused'",
                              commands=(again(args, grep="stopped|refused"),)) from None
    times = " ".join([*([f"since {moment_words(since)}"] if since else []),
                      *([f"until {moment_words(until)}"] if until else [])])
    return since, until, grep, times


def _quoted(pattern: str) -> str:
    return f'"{pattern}"'


# --------------------------------------------------------------------------- line 1


def first_line(shown: Optional[int], total: int, times: str, pattern: Optional[str], *, stopped: bool = False,
               output: bool = False) -> str:
    """Line 1 says what is shown (G09), in one line of 76 cells at most: ``the last 20 commands run
    on this host``, ``the 25 commands run on this host`` (all of them), ``the 13 commands run since
    this fallback was configured`` (the default stopped at this fallback's configure: ``stopped``),
    ``the 4 commands since 2026-12-18 03:19 UTC matching "…"``, ``the last of 6 commands matching
    "start", in full`` (``output``), ``the last command run on this host, in full``; ``no command
    …`` when none is (``shown`` None). A pattern too long is cut inside its quotes."""
    from .output import cells, count

    def said(grep: Optional[str]) -> str:
        whole = shown is None or shown == total
        words = " ".join([*([times] if times else []), *([f"matching {_quoted(grep)}"] if grep is not None else []),
                          *([SINCE_CONFIGURED] if stopped and whole and (times or grep is not None) else [])])
        if shown is None:
            return f"no command {words}" if words else NONE_YET
        if whole:
            scope = words or (f"run {SINCE_CONFIGURED}" if stopped else "run on this host")
            line = f"the {count(shown, 'command')} {scope}"
        elif shown == 1:
            line = f"the last of {total:,} commands {words}" if words else "the last command run on this host"
        else:
            line = f"the last {shown:,} commands {words or 'run on this host'}"
        return line + (IN_FULL if output else "")

    full = said(pattern)
    if pattern is None or cells(full) <= WIDTH:
        return full
    for keep in range(len(pattern) - 1, 0, -1):
        cut = said(pattern[:keep] + CUT)
        if cells(cut) <= WIDTH:
            return cut
    return said(CUT)


# --------------------------------------------------------------------------- the list


def cut(text: str, width: int) -> str:
    """``text`` within ``width`` cells (``output.cells``: a Hangul table name takes 2), cut with
    ``...`` past it."""
    from .output import cells

    if cells(text) <= width:
        return text
    if width <= len(CUT):
        return CUT[:max(width, 0)]
    kept, used = [], 0
    for char in text:
        size = cells(char)
        if used + size > width - len(CUT):
            break
        kept.append(char)
        used += size
    return "".join(kept) + CUT


def _user_width(read: Sequence[activity.Entry]) -> int:
    from .output import cells

    return min(max((cells(entry.user) for entry in read), default=0), _USER_CELLS)


def _head(entry: activity.Entry, user_width: int) -> str:
    """A row's time and user: ``  03:06:14  ssm-user  ``."""
    from .output import padded

    return f"  {entry.at:%H:%M:%S}  {padded(cut(entry.user, user_width), user_width)}  "


def _above(marks: Sequence[tuple[int, datetime]], shown: Sequence[tuple[int, list[str]]]) -> dict[int, datetime]:
    """The boundaries a view crosses (G09): {the first row shown past one: the teardown's time},
    only where a row before it is shown too."""
    found: dict[int, datetime] = {}
    for place, taken_down in marks:
        if shown and shown[0][0] < place <= shown[-1][0]:
            found[next(i for i, _ in shown if i >= place)] = taken_down
    return found


def _above_line(taken_down: datetime, *, color: bool) -> str:
    """The dim line where a view reaches past this fallback's configure (G09, R-04 point 3)."""
    from .output import paint

    return paint(f"  above: the fallback taken down {taken_down:%Y-%m-%d %H:%M} UTC", "dim", enabled=color)


def _paint(entry: activity.Entry) -> Optional[str]:
    """The outcome's paint (G09): done green; differs, refused, stopped, error and cannot tell bold red; a
    status word as status paints it (UNAVAILABLE bold before the clone: ``not yet``); the rest
    plain."""
    from .output import ROLE_COLORS

    word = entry.outcome
    if word in ("done", "READY"):
        return ROLE_COLORS["ok"]
    if word in ("differs", "refused", "stopped", "error", "cannot tell", "BROKEN", "FROZEN"):
        return ROLE_COLORS["fail"]
    if word == "DEGRADED":
        return ROLE_COLORS["look"]
    if word == "UNAVAILABLE":
        reason = (entry.said or "")[len(word):].strip()
        return ROLE_COLORS["planned" if reason.startswith("not yet") else "fail"]
    return None


def rows(shown: Sequence[tuple[int, list[str]]], above: Optional[dict[int, datetime]] = None, *,
         color: bool = False) -> list[str]:
    """The list's lines (G09): a date line a UTC day with a blank line between days, then a row a
    command, each within 76 cells (``cmd_logs``' docstring)."""
    from .output import cells, padded, paint

    above = above or {}
    read = [(i, line) for i, line in ((i, activity.view_line(entry[0])) for i, entry in shown) if line is not None]
    if not read:
        return []
    user_width = _user_width([line for _, line in read])
    room = WIDTH - cells(_head(read[0][1], user_width)) - 2 - max(cells(line.outcome) for _, line in read)
    column = min(max(cells(activity.display(line.command)) for _, line in read), room)
    lines: list[str] = []
    day = None
    for i, line in read:
        if line.at.date() != day:
            lines += ([""] if day is not None else []) + [f"{line.at:%Y-%m-%d} UTC"]
            day = line.at.date()
        if i in above:
            lines.append(_above_line(above[i], color=color))
        role = _paint(line)
        word = paint(line.outcome, role, enabled=color) if role else line.outcome
        lines.append(f"{_head(line, user_width)}{padded(cut(activity.display(line.command), column), column)}  {word}")
    return lines


# --------------------------------------------------------------------------- --output: the records in full


def ended(entry: activity.Entry) -> str:
    """The header row's end: ``done (exit 0, 30.9s)``, ``exit 0 (0.5s)`` when the exit is the
    outcome, ``started`` and install.sh's ``done`` alone."""
    word = entry.outcome
    if entry.exit_code is None:
        return word
    code, took = f"exit {entry.exit_code}", entry.took
    if word == code:
        return f"{code} ({took})" if took else code
    return f"{word} ({code}, {took})" if took else f"{word} ({code})"


def header(entry: activity.Entry, user_width: int) -> list[str]:
    """A record's header row (G09): ``  03:06:14  ssm-user  start  done (exit 0, 30.9s)``, the
    whole command, folded at 76 cells with the hang at the command column; the outcome and its
    parenthesis one unit; a word longer than the line alone on its line."""
    from .output import GLUE, cells, unglued, wrap

    head = _head(entry, user_width)
    text = f"{activity.display(entry.command)}  {ended(entry).replace(' ', GLUE)}"
    return [unglued(line) for line in wrap(text, WIDTH, initial_indent=head, subsequent_indent=" " * cells(head),
                                           orphans=False)]


def said_lines(entry: activity.Entry, column: int) -> list[str]:
    """What a record that kept no screen says (a view, a shell, run, a fetch, an older record), at
    the command column: its line 1, its notes and its error, wrapped at 76."""
    from .output import prose_lines

    said = entry.said
    parts = [*([said] if said else []), *entry.notes]
    if entry.error and not (said and entry.error in said):
        parts.append(f"error: {entry.error}")
    lines: list[str] = []
    for part in parts:
        lines += prose_lines(part, indent=column, hang=column, width=WIDTH)
    return lines


def records(shown: Sequence[tuple[int, list[str]]], above: Optional[dict[int, datetime]] = None, *,
            color: bool = False) -> list[str]:
    """``--output``'s lines (G09): each record under the date line when the day changes, its header
    row (bold on a terminal), one blank line, then the lines its record kept without the file's
    ``    | `` (the full rendering, what --verbose printed). A record that kept nothing says its line
    1, notes and error under the header. One blank line between records, and the dim ``above: …``
    line where they cross from one fallback to the next."""
    from .output import cells, paint

    above = above or {}
    read = [(i, entry, line) for i, entry, line in ((i, entry, activity.view_line(entry[0])) for i, entry in shown)
            if line is not None]
    user_width = _user_width([line for _, _, line in read])
    lines: list[str] = []
    day = None
    for i, record, line in read:
        if lines:
            lines.append("")
        if i in above:
            lines.append(_above_line(above[i], color=color))
        if line.at.date() != day:
            lines.append(f"{line.at:%Y-%m-%d} UTC")
            day = line.at.date()
        lines += [paint(row, "bold", enabled=color) for row in header(line, user_width)]
        kept = [row[len(activity.OUTPUT_PREFIX):] for row in record[1:]]
        while kept and not kept[-1].strip():
            kept.pop()
        lines += ["", *kept] if kept else said_lines(line, cells(_head(line, user_width)))
    return lines
