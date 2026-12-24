# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The activity log: one line per command an operator or systemd ran, with its time (E1, D110).

The journal has run's own log; what was done to the replicator, when and by whom was only in
shell histories. Every command appends one line when it ends::

    2026-11-30T09:12:03Z  ssm-user  rollback --apply --reason 'DSQL incident'  → exit 0 · 12.3s

``run`` (the service) also writes one when it starts, since it ends days later. The screen output
of a command follows its line, indented with ``    | ``, as ``observability.activity_log_verbose``
says (``keeps_output``). Since the 2026-12-18 redesign (the user's decision 1: the screen shows
only what is essential, the details are in the log) every command keeps its full rendering there,
what ``--verbose`` prints, read with ``dfr logs --activity -n 1 --output``: null and ``true`` keep
it, ``false`` keeps the lines only. Never kept: the views (``VIEWS``: status with --wait and
--watch, logs, shell; ``--version`` and help never reach a record), run's own output (the journal
has it) and ``config set-password``'s (``NEVER_KEPT``); the caller (``main._captured``) leaves out
a script ``dfr setup`` prints for the admin shell and the row values of ``verify --pk
--show-values``. The word typed at a question goes in with it (``typed``), never a free answer.
Secrets are masked (``redact``); ANSI colors are dropped.

What a command adds to its record (the recording side; ``dfr logs`` reads it):

- ``keep(text)``: lines only the record holds, at this point of it (the steps, the checks, ids,
  raw AWS text). Nothing on the screen.
- ``show(stream, screen, full=...)``: ``screen`` on the terminal, ``full`` (the full rendering)
  in the record in its place. Without ``full`` the record keeps ``screen``; ``full=""`` keeps
  nothing (the dim ``details:`` line, a quoted answer).
- A command that adds nothing: its record keeps what it printed (the screen), as before.
- ``said(line1)``: the screen's line 1, which the record's line ends with (`` · said: <line 1>``,
  before `` · error: ``): how the command ended, in its own words. The last call wins.
- ``holds_detail()``: whether this command's record will keep its rendering (a ``details:`` line
  points to it only then).

Writing the log never changes how a command ends: a directory that does not exist (a laptop,
a checkout) is skipped without a word, one that cannot be written gets one line on stderr.
The file is capped: past ``MAX_BYTES`` it moves to ``activity.log.1``, which the next move
replaces, so at most twice that is kept. A file root creates or moves away is given to the
service user dfr, so that every later command, run as dfr, can still write its line.

A command keeps to one line: what it wants to add (``dfr start``'s "running, pid 41234") goes
in with ``note()``, at the end of the line ``main`` writes when it ends. A process started with
``DFR_ACTIVITY=off`` (the check ``dfr start`` runs first) writes none, and one started with
``DFR_BY`` (a resync in a unit of its own) names that operator.
"""

from __future__ import annotations

import functools
import getpass
import io
import os
import re
import shlex
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, TextIO

from . import readonly
from .redact import MASK, redact
from .runnable import TOOLS_ONLY

DEFAULT_PATH = "/var/log/dsql-fallback-replicator/activity.log"
MAX_BYTES = 10 * 1024 * 1024
MAX_OUTPUT = 256 * 1024          # of one command's screen output, in the log
OUTPUT_PREFIX = "    | "
_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
OFF_ENV = "DFR_ACTIVITY"         # "off": this process writes no line (the run --check child of dfr start)
BY_ENV = "DFR_BY"                # the operator, for a line written inside a transient unit (a resync)
SERVICE_USER = "dfr"             # who owns the log: a file root creates is given to it
_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


# The commands that made the day's record before the 2026-12-18 redesign, when only they kept their
# screen by default. Kept for the code that still names them: since then every command but the
# views keeps its full rendering (``keeps_output``).
RECORDED: tuple[tuple[str, ...], ...] = (
    ("start",), ("stop",), ("init",), ("rollback",), ("teardown",),
    ("admin", "resync"), ("admin", "checkpoint", "reset"), ("admin", "checkpoint", "replay"),
    ("admin", "mapping", "refresh"), ("admin", "dlq", "replay"), ("admin", "dlq", "purge"),
    ("admin", "state", "unfreeze"), ("admin", "state", "reset"), ("admin", "state", "drop"),
    ("admin", "transactions", "ack"))
# Never kept, whatever the setting: run's own output (the journal has it), a shell's (the client's
# screen), set-password's (a password command's screen stays out of the log).
NEVER_KEPT: tuple[tuple[str, ...], ...] = (("run",), ("shell",), ("config", "set-password"))
# The views (the user's decision 1 of 2026-12-18): what they show is read again by running them, so
# their record is the one line. --version and help (dfr help TOPIC too) exit while the words are
# parsed and write no line at all.
VIEWS: tuple[tuple[str, ...], ...] = (("status",), ("logs",), ("shell",))


@dataclass
class Settings:
    path: Optional[str] = DEFAULT_PATH
    # observability.activity_log_verbose: None and True every command's full rendering (but the
    # views' and NEVER_KEPT's), False none (the lines only).
    verbose: Optional[bool] = None


# What the command's configuration says, once it is loaded (commands.load_config_from_args).
# Before that, or for a command that reads none (configure, an error first): the defaults.
current = Settings()


def configure(path: Optional[str], verbose: Optional[bool]) -> None:
    current.path, current.verbose = path, verbose


def keeps_output(path: Sequence[str], *, settings: Optional[Settings] = None, reset_crash_limit: bool = False,
                 check: bool = False) -> bool:
    """Whether the full rendering of the command ``path`` (its leaf, ``surface.Leaf.path``;
    ``()`` for dfr alone) follows its line: every command's with ``verbose`` None or True, none
    with False; never a view's (``VIEWS``) nor ``NEVER_KEPT``'s. ``run --reset-crash-limit`` and
    ``run --check`` (``check``) are a person's commands, not the service: kept (``run --dry-run``
    prints records' values: not). The caller leaves out what only it can tell (``main._captured``:
    a script printed for the admin shell, row values)."""
    chosen = settings or current
    leaf = tuple(path)
    if leaf in NEVER_KEPT and not (leaf == ("run",) and (reset_crash_limit or check)):
        return False
    if leaf in VIEWS:
        return False
    return chosen.verbose is not False


# The words of the command being run (without the configuration file; with a rehearsal's
# --config NAME first, as typed: batch D), for a line written before it ends: run's "started".
words: list[str] = []


# What this command adds to its line (note()), taken by the one line main writes when it ends.
_notes: list[str] = []
# The screen's line 1 (said()), the record line's last part before an error.
_said: list[str] = []
# What keep() was given while no capture ran: main._record appends it after the captured screen.
_kept: list[str] = []
SAID = "said: "
# The longest line 1 a record keeps (a status line may pass 76 with a long table name).
SAID_MAX = 200


def note(result: str) -> None:
    """Add ``result`` to the line this command writes when it ends: ``exit 0 · 21.4s · running,
    pid 41234``. The service verbs and the configuration writes use it, not a line of their own."""
    if result:
        _notes.append(result)


def reset() -> None:
    """A new command in this process (``main``): no note, line 1 or kept text of an earlier one."""
    _notes.clear()
    _said.clear()
    _kept.clear()


def said(text: str) -> None:
    """The screen's line 1 (``done: clone dfr-handson-fallback is ready (10m 1s)``, ``READY  …``,
    ``error: …``), recorded at the end of this command's line as `` · said: <line 1>``: how it
    ended, in its own words, which ``dfr logs --activity`` shows as its outcome. The last call
    wins. Plain text, its first line only, `` · `` (the line's separator) said as ``, ``; masked
    when the line is written. ``output.state_line`` and ``output.format_error`` call it."""
    from .cli.output import plain   # here: cli.output imports this module

    first = plain(text).strip().split("\n", 1)[0].strip()
    if not first:
        return
    first = first.replace(" · ", ", ")
    _said[:] = [first[:SAID_MAX]]


def said_text() -> Optional[str]:
    """The line 1 ``said`` recorded last, or None."""
    return _said[-1] if _said else None


def started() -> None:
    """A line when the command starts, as its end can be much later: run, the service (days), and
    a rollback, a resync or a teardown once it holds its lock (``meta/operation``): its questions
    can wait for a person, and a killed one writes no end line."""
    try:
        write(line(words, result="started") + "\n")
    except Exception:  # noqa: BLE001 - a record, not part of the command
        pass


def who(environ: Optional[Mapping[str, str]] = None) -> str:
    """The person behind the command: the one DFR_BY names (a resync started in a unit of its
    own); the dfr wrapper runs it with sudo -u dfr, which keeps SUDO_USER; systemd sets
    INVOCATION_ID."""
    env = os.environ if environ is None else environ
    if env.get(BY_ENV):
        return env[BY_ENV]
    if env.get("SUDO_USER"):
        return env["SUDO_USER"]
    if env.get("INVOCATION_ID"):
        return "systemd"
    try:
        return getpass.getuser()
    except (KeyError, OSError):
        return "?"


# A password literal in SQL given to dfr shell -c or -e: PostgreSQL's PASSWORD '...' (CREATE or
# ALTER ROLE, ENCRYPTED PASSWORD), MySQL's IDENTIFIED [WITH plugin] BY '...', SET PASSWORD [FOR
# user] = '...' and MariaDB's PASSWORD('...'). Single or double quotes, with '' or \' inside,
# and PostgreSQL's E'...' and dollar quotes ($$...$$, $tag$...$tag$). Masked in each word before
# shlex.join, whose quoting would split the literal.
_QUOTED = r"""(?:E?'(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.|"")*"|(?P<tag>\$\w*\$)[\s\S]*?(?P=tag))"""
_SQL_PASSWORD = re.compile(
    r"(?i)(?P<key>\bPASSWORD(?:\s+FOR\s+[^=]+?=|\s*=)?\s*\(?\s*|\bIDENTIFIED(?:\s+(?:WITH|VIA)\s+\S+)?\s+BY\s+)"
    rf"(?P<literal>{_QUOTED})")


def _sql_masked(word: str) -> str:
    def mask(found: re.Match[str]) -> str:
        quote = found.group("tag") or found.group("literal").lstrip("Ee")[0]
        return f"{found.group('key')}{quote}{MASK}{quote}"

    return _SQL_PASSWORD.sub(mask, word)


# In double quotes the shell still expands these: such a word is put in single quotes instead.
_EXPANDED_IN_DOUBLE_QUOTES = frozenset('"\\$`!')
# What str.splitlines() ends a line at, as read() splits the file, with bash's escape for each: a
# word holding one goes in $'…', so that its command keeps to one line (re-test batch 1, P-14).
_BREAKS = {"\n": "\\n", "\r": "\\r", "\v": "\\v", "\f": "\\f", "\x1c": "\\x1c", "\x1d": "\\x1d", "\x1e": "\\x1e",
           "\x85": "\\u0085", "\u2028": "\\u2028", "\u2029": "\\u2029"}
_ANSI_C = str.maketrans({"\\": "\\\\", "'": "\\'", **_BREAKS})
_BROKEN = re.compile(r"\s*[\n\r\v\f\x1c-\x1e\x85\u2028\u2029]+\s*")


def _quoted(word: str) -> str:
    if shlex.quote(word) == word:
        return word
    # Quoting escapes a quote inside the word (\' in $'…', '"'"' in single quotes), where the
    # pass over the whole line finds a secret neither by its quotes nor by its value: the word is
    # masked before it is quoted (the review of re-test batch 1, S1).
    word = redact(word)
    if any(char in _BREAKS for char in word):
        return f"$'{word.translate(_ANSI_C)}'"
    if word and not _EXPANDED_IN_DOUBLE_QUOTES & set(word):
        return f'"{word}"'
    return shlex.quote(word)


def command_text(words: Sequence[str]) -> str:
    """The words as an operator reads them, and could type them again: a word with a space or a
    quote goes in double quotes, so that SQL keeps its own quotes as written
    (``-c "UPDATE app.orders SET status = 'paid' WHERE id = 9000001"``); a word that holds
    ``"``, ``\\``, ``$``, a backtick or ``!`` goes in single quotes; a word with a line break goes
    in bash's ``$'…'`` (``-c $'SELECT 1\\nFROM t'``), one line that bash reads back as typed.
    Secrets are masked."""
    return redact(" ".join(_quoted(_sql_masked(word)) for word in words))


def line(words: Sequence[str], *, result: str, now: Optional[datetime] = None, user: Optional[str] = None) -> str:
    """A command's one line of the file: its words (``command_text``; ``dfr`` alone reads ``dfr``)
    and its result, whose line breaks (an error's second line) become one space."""
    moment = (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return f"{moment}  {user or who()}  {command_text(words) or 'dfr'}  → {_BROKEN.sub(' ', result).rstrip()}"


def took(seconds: float) -> str:
    """How long a command ran, as its line says it: ``12.3s``, from a minute on ``1m 15s``."""
    from .cli.output import format_duration

    return f"{seconds:.1f}s" if seconds < 60 else format_duration(seconds)


def result_text(code: int, seconds: float, error: Optional[str] = None) -> str:
    """``exit 0 · 1.2s[ · <notes>][ · said: <line 1>][ · error: <what>]``: the notes, line 1
    (``said``) and the error go to this one line, masked."""
    parts = [f"exit {code}", took(seconds), *(redact(text) for text in _notes)]
    _notes.clear()                   # the notes go to this one line
    if _said:
        # An error's own line 1 (``error: <what>``) is the error part already: said once.
        if not (error and _said[-1] == f"error: {error}"):
            parts.append(f"{SAID}{redact(_said[-1])}")
        _said.clear()
    if error:
        parts.append(f"error: {redact(error)}")
    return " · ".join(parts)


def write(text: str, *, settings: Optional[Settings] = None, stderr: TextIO = sys.stderr) -> bool:
    """Append ``text`` (whole lines). False when nothing was written."""
    chosen = settings or current
    if not chosen.path or os.environ.get(OFF_ENV) == "off":
        return False
    path = Path(chosen.path)
    if not path.parent.is_dir():
        return False                 # no log directory here: a workstation or a checkout
    # The one write a read-only command makes (design S2, S36): the line, its creation, the move to
    # .1 and the fchown are allowed by the read-only mode's audit hook in this scope only.
    with readonly.allowing(path):
        return _append(path, text, stderr)


def _append(path: Path, text: str, stderr: TextIO) -> bool:
    try:
        if path.exists() and path.stat().st_size > MAX_BYTES:
            os.replace(path, path.with_name(path.name + ".1"))
        # Not through a symlink: root writes here too (the service verbs, dfr config set), in a
        # directory the service user owns. O_EXCL alone does not follow one, the open after it would.
        try:
            fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_EXCL | _NOFOLLOW, 0o640)
            created = True
        except FileExistsError:
            fd = os.open(path, os.O_WRONLY | os.O_APPEND | _NOFOLLOW, 0o640)
            created = False
        try:
            if created:
                _give_to_service_user(fd)
            os.write(fd, text.encode("utf-8", errors="replace"))
        finally:
            os.close(fd)
    except OSError as exc:
        stderr.write(f"note: activity log not written ({path}: {exc.strerror or exc}); run commands through dfr\n")
        return False
    return True


def _give_to_service_user(fd: int) -> None:
    """A log root creates (first, or after the move to .1) would stop every command run as dfr
    from writing its line: it goes to dfr:dfr. Nothing when not root or there is no user dfr."""
    if os.geteuid() != 0:
        return
    import grp
    import pwd

    try:
        uid, gid = pwd.getpwnam(SERVICE_USER).pw_uid, grp.getgrnam(SERVICE_USER).gr_gid
    except KeyError:
        return                       # no service user here: a workstation, a container test
    try:
        os.fchown(fd, uid, gid)
    except OSError:
        pass                         # a record: the line is still written


def output_lines(captured: str) -> str:
    text = _ANSI.sub("", captured)
    if len(text) > MAX_OUTPUT:
        text = text[:MAX_OUTPUT] + f"\n… {len(text) - MAX_OUTPUT:,} more characters not kept"
    return "".join(f"{OUTPUT_PREFIX}{redact(row)}\n" for row in text.splitlines())


class Tee(io.TextIOBase):
    """A stream that writes through to ``target`` and keeps a copy, for the log's screen output.
    The target's ``isatty`` and ``fileno`` stay visible: color and terminal checks see the terminal."""

    def __init__(self, target: TextIO, keep: list[str]) -> None:
        super().__init__()
        self.target = target
        self.keep = keep
        self.kept = 0

    def write(self, text: str) -> int:  # type: ignore[override]
        if self.kept < MAX_OUTPUT * 2:
            self.keep.append(text)
            self.kept += len(text)
        return self.target.write(text)

    def kept_only(self, text: str) -> None:
        """Keep ``text`` without writing it: what the terminal echoed itself (``typed``), and the
        lines only the record holds (``keep``, ``show``)."""
        if self.kept < MAX_OUTPUT * 2:
            self.keep.append(text)
            self.kept += len(text)

    def shown_only(self, text: str) -> int:
        """Write ``text`` to the terminal without keeping it: a screen whose record holds another
        rendering (``show``), the dim ``details:`` line, a quoted answer."""
        return self.target.write(text)

    # The name the 2026-12-18 specs also use for it.
    screen_only = shown_only

    def flush(self) -> None:
        self.target.flush()

    def isatty(self) -> bool:
        return self.target.isatty()

    def fileno(self) -> int:
        return self.target.fileno()

    @property
    def encoding(self) -> str:  # type: ignore[override]
        return getattr(self.target, "encoding", "utf-8")

    def __getattr__(self, name: str) -> Any:
        return getattr(self.target, name)


def typed(stream: Any, word: Optional[str]) -> None:
    """The answer to a question as the screen showed it, into the kept output of ``stream`` (a
    ``Tee``; nothing for another stream): the terminal echoes what is typed itself, so the kept
    question had no answer after it. ``word``: the command's own word typed (``yes``, ``rollback``,
    ``purge``); None for anything else, which is never kept (a mistyped password, a free answer):
    the line ends there."""
    if isinstance(stream, Tee):
        stream.kept_only(f"{word or ''}\n")


def end_line(stream: Any) -> None:
    """End the kept output's open line (a question a hangup left without its answer), so that what
    is kept next starts a line of its own. The terminal, gone by then, gets nothing."""
    if isinstance(stream, Tee):
        last = next((text for text in reversed(stream.keep) if text), "\n")
        if not last.endswith("\n"):
            stream.kept_only("\n")


@dataclass
class Capture:
    """The screen output of one command while it runs, for the log (``keeps_output``). While it
    runs it is the one ``keep`` and ``show`` add to (``active``)."""

    parts: list[str] = field(default_factory=list)
    saved: Optional[tuple[TextIO, TextIO]] = None
    # The two streams' Tees (their counts) and what keep_only added: the cap's count, without
    # summing every part at each keep (a long command keeps a line a step).
    tees: tuple[Tee, ...] = ()
    added: int = 0

    def start(self) -> None:
        global _active
        self.saved = (sys.stdout, sys.stderr)
        self.tees = (Tee(sys.stdout, self.parts), Tee(sys.stderr, self.parts))
        sys.stdout, sys.stderr = self.tees  # type: ignore[assignment]
        _active = self

    def keep_only(self, text: str) -> None:
        """``text`` into the record, not on the screen, within the cap the streams keep."""
        if self.added + sum(tee.kept for tee in self.tees) < MAX_OUTPUT * 2:
            self.parts.append(text)
            self.added += len(text)

    def stop(self) -> str:
        global _active
        if self.saved is not None:
            sys.stdout, sys.stderr = self.saved
            self.saved = None
        if _active is self:
            _active = None
        return "".join(self.parts)


# The capture of the command now running (``Capture.start``), or None.
_active: Optional[Capture] = None


def capturing() -> bool:
    """A command's screen is being captured for its record now."""
    return _active is not None


def _line_ended(text: str) -> str:
    return text if not text or text.endswith("\n") else text + "\n"


def keep(text: str) -> None:
    """``text`` into this command's record only, never on the screen: what the default screen
    leaves out and ``--verbose`` prints (the checks, the steps with their times, ids, raw AWS
    text, values). Its place is the moment it is called, between the screen's lines, so that the
    record reads as the full rendering in order. A line end is added when it has none. Without a
    capture (a test, a library caller) it waits for ``main._record``; the record drops it when
    the command keeps no output (a view, ``activity_log_verbose: false``)."""
    if not text:
        return
    text = _line_ended(text)
    if _active is not None:
        _active.keep_only(text)
    else:
        _kept.append(text)


def kept_text() -> str:
    """What ``keep`` was given while no capture ran (``main._record`` appends it), and empties it."""
    text = "".join(_kept)
    _kept.clear()
    return text


def _terminal(stream: Any) -> Any:
    while isinstance(stream, Tee):
        stream = stream.target
    return stream


def show(stream: Any, screen: str, *, full: Optional[str] = None) -> None:
    """``screen`` on the terminal, and in the record ``full`` in its place: the short default
    screen out, its full rendering (what ``--verbose`` prints) kept. ``full`` None: the record
    keeps ``screen`` (a plain write); ``""``: it keeps nothing (the dim ``details:`` line, an
    answer quoted on the screen only). ``stream`` is the command's ``out`` or ``err``: the
    capture's ``Tee``, or any stream (a test's, which gets ``screen``)."""
    if full is None:
        stream.write(screen)
        return
    # The record's rendering first: a screen whose write finds the terminal gone ends the command
    # there (``live_line.TerminalStream``), and the record still holds what it said.
    if isinstance(stream, Tee):
        if full:
            stream.kept_only(_line_ended(full) if screen.endswith("\n") else full)
        _terminal(stream).write(screen)
        return
    keep(full)
    stream.write(screen)


def holds_detail(settings: Optional[Settings] = None) -> bool:
    """Whether this command's record will hold its full rendering: a capture runs (a command that
    is no view), ``activity_log_verbose`` is not false, and the log can be written here (a path,
    its directory, ``DFR_ACTIVITY`` not off). A ``details:`` line points to the record only then."""
    chosen = settings or current
    if _active is None or chosen.verbose is False or not chosen.path or os.environ.get(OFF_ENV) == "off":
        return False
    return Path(chosen.path).parent.is_dir()


def read(settings: Optional[Settings] = None) -> list[str]:
    """The log's lines, the moved-away part first."""
    chosen = settings or current
    if not chosen.path:
        return []
    path = Path(chosen.path)
    lines: list[str] = []
    for part in (path.with_name(path.name + ".1"), path):
        try:
            lines += part.read_text(encoding="utf-8", errors="replace").splitlines()
        except FileNotFoundError:
            continue
    return lines


# --------------------------------------------------------------------------- the views' side (dfr logs --activity)

# A record's own line starts with its time (``line``; install.sh writes the same form).
_RECORD_TIME = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ  ")


def entries(lines: Sequence[str]) -> list[list[str]]:
    """Each command's line with the output lines that follow it. A line that is neither an output
    line (``    | ``) nor starts with a record's time continues the command line before it: the
    command of a record written before re-test batch 1 (P-14) could hold line breaks, and its
    record is one command, which the views count once. It is joined with one space, so that
    ``parse_line``'s and ``view_line``'s patterns still read it. Only the views read this (``dfr
    logs --activity``); ``last`` and ``setup_lines`` read the raw lines."""
    found: list[list[str]] = []
    for row in lines:
        if row.startswith(OUTPUT_PREFIX) and found:
            found[-1].append(row)
        elif row and not _RECORD_TIME.match(row) and found and len(found[-1]) == 1:
            found[-1][0] = f"{found[-1][0]} {row}"
        elif row:
            found.append([row])
    return found


@dataclass(frozen=True)
class Entry:
    """A command's line, read back: ``2026-12-02T05:12:05Z  systemd  run  → exit 2 · 1.2s · error: …``.
    ``exit_code`` is None for run's ``started`` line and install.sh's own (``view_line``)."""

    at: datetime
    user: str
    command: str
    result: str
    exit_code: Optional[int]
    error: Optional[str]

    def _parts(self) -> tuple[list[str], Optional[str]]:
        """The result's parts before its error, and its line 1 (``said``) taken out of them."""
        parts = self.result.split(_ERROR, 1)[0].split(" · ")
        said = parts.pop()[len(SAID):] if len(parts) > 2 and parts[-1].startswith(SAID) else None
        return parts, said

    @property
    def said(self) -> Optional[str]:
        """The screen's line 1 the record kept (`` · said: <line 1>``), or None (an older record,
        a view, an error whose line 1 is its error part)."""
        return self._parts()[1]

    @property
    def notes(self) -> tuple[str, ...]:
        """What the command added to its line (``note``), without the exit, the time, line 1 and
        the error; install.sh's line: its result whole."""
        if self.exit_code is None:
            return () if self.result.startswith(STARTED) else (self.result,)
        return tuple(part for part in self._parts()[0][2:] if part)

    @property
    def took(self) -> Optional[str]:
        """How long it ran, as the line says it (``30.9s``, ``1m 12s``); None without an end."""
        parts = self._parts()[0]
        return parts[1] if self.exit_code is not None and len(parts) > 1 else None

    @functools.cached_property
    def outcome(self) -> str:
        """How the command ended, in one word the views never cut (``outcome``)."""
        return outcome(self)


_LINE = re.compile(r"(?P<at>\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)  (?P<user>\S+)  (?P<command>.*?)"
                   r"  → (?P<result>started|exit -?\d+(?: · .*)?)")
_EXIT = re.compile(r"exit (-?\d+)")
_ERROR = " · error: "


def parse_line(row: str) -> Optional[Entry]:
    """The fields of one command's line; None for an output line or a line in another form."""
    found = _LINE.fullmatch(row)
    if found is None:
        return None
    result = found.group("result")
    code = _EXIT.match(result)
    error = result.split(_ERROR, 1)[1] if _ERROR in result else None
    at = datetime.strptime(found.group("at"), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    return Entry(at, found.group("user"), found.group("command"), result,
                 int(code.group(1)) if code else None, error)


# The views' reading of a record's line (``view_line``): the time, the user, then the command and
# its result after ``  → ``. A command whose own text holds ``  → `` (SQL given to dfr shell) is
# split at the last ``  → started`` or ``  → exit N`` (the review of re-test batch 1, UX-7);
# install.sh's own line (deploy/install.sh's record: ``→ installed …``, no exit) at its first arrow.
_VIEW_LINE = re.compile(r"(?P<at>\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)  (?P<user>\S+)  (?P<rest>.*)")
_ENDED = re.compile(r"  → (?=(?:started|exit -?\d+)(?: · |$))")
_ARROW = "  → "
STARTED = "started"


@functools.lru_cache(maxsize=4096)
def view_line(row: str) -> Optional[Entry]:
    """A record's line as the views read it: ``parse_line``'s fields, and also install.sh's line
    (its result whole, ``exit_code`` None). None for a line in another form. (A view reads each
    line several times: folding, the boundary, the filter, the row.)"""
    found = _VIEW_LINE.fullmatch(row)
    if found is None:
        return None
    rest = found.group("rest")
    ends = list(_ENDED.finditer(rest))
    # A command logged empty (dfr alone, before P-15) leaves the arrow right after the user.
    at_arrow = ends[-1].start() if ends else rest.find(_ARROW)
    if at_arrow < 0:
        return None
    command, result = rest[:at_arrow], rest[at_arrow + len(_ARROW):]
    code = _EXIT.match(result) if ends else None
    error = result.split(_ERROR, 1)[1] if code and _ERROR in result else None
    at = datetime.strptime(found.group("at"), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    return Entry(at, found.group("user"), command, result, int(code.group(1)) if code else None, error)


# bash's $'…' (``_quoted``: a word with a line break) and the escapes it holds.
_ANSI_C_WORD = re.compile(r"\$'((?:[^'\\]|\\.)*)'")
_ANSI_C_ESCAPE = re.compile(r"\\(x[0-9a-fA-F]{2}|u[0-9a-fA-F]{4}|.)")
_ANSI_C_LETTERS = {"n": "\n", "r": "\r", "t": "\t", "v": "\v", "f": "\f", "a": "\a", "b": "\b", "e": "\x1b"}
_SPACES = re.compile(r"\s+")


def _unescaped(found: re.Match[str]) -> str:
    code = found.group(1)
    if code[0] in "xu" and len(code) > 1:
        return chr(int(code[1:], 16))
    return _ANSI_C_LETTERS.get(code, code)


def display(command: str) -> str:
    """A command as the views show it (display only; the file keeps it as written): ``dfr`` for a
    record of dfr alone, and ``dfr --verbose`` for dfr alone with its own options (``--verbose``,
    ``--json``, ``--set K=V``: a record of ``--verbose`` alone did not say it was bare dfr's; a
    rehearsal's ``--config NAME`` keeps its text), a ``$'…'`` word in double quotes with its
    escapes read, and every run of whitespace (the line breaks of an SQL text, an older record's
    joined lines) one space, so that the two forms of multi-line SQL read alike and its verb
    shows."""
    shown = _ANSI_C_WORD.sub(lambda word: '"' + _ANSI_C_ESCAPE.sub(_unescaped, word.group(1)) + '"', command)
    shown = _SPACES.sub(" ", shown).strip()
    if not shown:
        return "dfr"
    first, words = verb(command)
    # dfr alone with its own options (--verbose, --json, --set K=V) reads as dfr alone does
    if first is None and words and "--config" not in words:
        return f"dfr {shown}"
    return shown


# Status's words (supervisor.health.Verdict and status's UNAVAILABLE): a status line's lead.
STATUS_WORDS = ("READY", "DEGRADED", "BROKEN", "FROZEN", "UNAVAILABLE")
FETCHED = "fetched"
# What an older record's note says of how it ended (before the record kept line 1, ``said``).
_OLD_NOTES = (("declined at the prompt", "cancelled"), ("previewed", "dry run"), ("refused", "refused"),
              ("stopped at", "stopped"))
_OLD_DONE = re.compile(r"host part done|wrote |changed |set .+ in ")
# An error that a refusal of the older words is (``teardown refused: …``, format_error's _REFUSAL).
_REFUSED_ERROR = re.compile(r"(?:dfr )?(?:[a-z][a-z -]*? )?refused\b")
# The error main records for a Ctrl-C or a signal (``interrupted``, ``terminated (SIGTERM)``).
_STOP_ERRORS = re.compile(r"interrupted|terminated|hung up")
# install.sh's line (deploy/install.sh's record): its command, and how its result reads, in the
# form with an exit (``→ exit 0 · 4s · installed 0.1.0 (7f3e2a1)``, ``stopped at <step>``,
# ``stopped (Ctrl-C)[ at <step>]``, ``refused: older schema N < M``).
INSTALL_SH = "install.sh"
_INSTALL_RESULTS = (("installed ", "done"), ("stopped", "stopped"), ("refused", "refused"))


def said_outcome(said: str) -> Optional[str]:
    """The lead of a recorded line 1: a status word (``READY  …``), one of the closed list of leads
    (``done``, ``not yet``, ``cancelled``, ``stopped`` for ``stopped (Ctrl-C) at …`` …), or
    ``fetched`` (a script the admin shell got); None for another line."""
    from .cli.output import LEADS   # here: cli.output imports this module

    for word in STATUS_WORDS:
        if said == word or said.startswith(word + " "):
            return word
    if said == FETCHED:
        return FETCHED
    for lead in sorted(LEADS, key=len, reverse=True):
        if said == lead or said.startswith((lead + ":", lead + " ")):
            return lead
    return None


def verb(command: str) -> tuple[Optional[str], tuple[str, ...]]:
    """A command's first word past its options (``teardown`` of ``--debug teardown --yes``), None
    for a rehearsal's (``--config NAME`` before it) or one that cannot be split, and its words."""
    try:
        words = tuple(shlex.split(command))
    except ValueError:
        return None, ()
    skip = False
    for i, word in enumerate(words):
        if skip:
            skip = False
        elif word == "--config":
            return None, words           # a rehearsal's (batch D): not the service's fallback
        elif word in _VALUED_OPTIONS:
            skip = True
        elif not word.startswith("-"):
            return word, words[i:]
    return ("dfr" if not words else None), words


# The words that read as a clean end: a command that said one and exited other than 0 is listed
# by its exit (``outcome``), never like one that went well.
CLEAN_WORDS = frozenset({"done", "nothing to do", "dry run"})


def outcome(entry: Entry) -> str:
    """How a command ended, as the views say it in one word (G09 of the 2026-12-18 redesign): the
    lead of its line 1 (``said_outcome``: done, differs, not yet, cancelled, stopped, refused, error, cannot
    tell, dry run …, or a status word); ``started`` for a start line; ``fetched`` for a script
    ``dfr setup … --packed`` gave the admin shell (exit 0: the host cannot tell how it ran
    there). An older record by its notes (``declined at the prompt`` cancelled, ``previewed`` dry
    run, ``refused…``, ``stopped at…``; exit 0 with ``host part done…``, ``wrote …``, ``changed …``
    or ``set … in …`` done) and its error (refused, a Ctrl-C's stopped, else error). install.sh's
    line by its result: with an exit, ``installed …`` done, ``stopped …`` (a Ctrl-C's too) stopped
    and ``refused…`` refused; its older line with no exit done unless it says refused or stopped.
    Otherwise ``exit N``. A word that reads as a clean end (``CLEAN_WORDS``) with an exit other
    than 0 is ``exit N`` too: an older verify that found a difference, a dry run that would be refused
    (G09's ``rollback --dry-run  exit 1``); --output shows the line 1 it said."""
    word = _outcome(entry)
    return f"exit {entry.exit_code}" if entry.exit_code and word in CLEAN_WORDS else word


def _outcome(entry: Entry) -> str:
    """``outcome``'s word before the exit is weighed."""
    said = entry.said
    if said:
        found = said_outcome(said)
        if found is not None:
            return found
    if entry.exit_code is None:
        if entry.result.startswith(STARTED):
            return STARTED
        if entry.result.startswith("refused"):
            return "refused"
        return "stopped" if entry.result.startswith("stopped") else "done"     # install.sh's own line
    if entry.command.split(" ", 1)[0] == INSTALL_SH and entry.notes:
        for start, word in _INSTALL_RESULTS:
            if entry.notes[-1].startswith(start):
                return word
    if entry.exit_code == 0 and "--packed" in entry.command:
        first, words = verb(entry.command)
        if first == "setup" and "--packed" in words:
            return FETCHED
    for note in entry.notes:
        for start, word in _OLD_NOTES:
            if note.startswith(start):
                return word
        if entry.exit_code == 0 and _OLD_DONE.match(note):
            return "done"
    if entry.error:
        if _REFUSED_ERROR.match(entry.error):
            return "refused"
        return "stopped" if _STOP_ERRORS.match(entry.error) else "error"
    return f"exit {entry.exit_code}"


# The note of a teardown's drop child (teardown_cmd._drop_said): nobody typed it.
DROP_CHILD = "for dfr teardown"


def commands(found: Sequence[list[str]]) -> list[list[str]]:
    """``entries``' records as the views list them, one a command a person (or systemd) ran, before
    any filter, count or ``-n``: a ``→ started`` line goes when a later line of the same user and
    command says how it ended with no other start between (a killed command writes no end, so its
    start stays, reading started); run's start always stays (run ends days later, and when it
    started is what a reader wants). A teardown's drop child (its note ``for dfr teardown``) is
    left out: the teardown's own row says how it ended. A line in another form is left out too.
    The file keeps every line."""
    read = [(entry, view_line(entry[0])) for entry in found]
    kept: list[list[str]] = []
    for i, (entry, line) in enumerate(read):
        if line is None or (line.notes and line.notes[0].startswith(DROP_CHILD)):
            continue
        if line.exit_code is None and line.result.startswith(STARTED) and verb(line.command)[0] != "run":
            later = next((other for _, other in read[i + 1:] if other is not None and other.user == line.user
                          and other.command == line.command), None)
            if later is not None and not later.result.startswith(STARTED):
                continue
        kept.append(entry)
    return kept


def boundaries(found: Sequence[list[str]]) -> list[tuple[int, datetime]]:
    """Where a new fallback starts in ``commands``' list: the place before each first ``configure``
    that ended done after a ``teardown`` that ended done (the host part), with that teardown's time
    (the last such one before it). A rehearsal's lines (``--config NAME`` first, ``configure
    --rehearsal``) neither make nor move one. Without a configure after a teardown (or with a
    configuration written by hand) there is none, so a view hides nothing."""
    marks: list[tuple[int, datetime]] = []
    taken_down: Optional[datetime] = None
    for i, entry in enumerate(found):
        line = view_line(entry[0])
        if line is None or not ("teardown" in line.command or "configure" in line.command):
            continue
        first, words = verb(line.command)
        if first == "teardown" and line.outcome == "done":
            taken_down = line.at
        elif first == "configure" and "--rehearsal" not in words and line.outcome == "done" and taken_down:
            marks.append((i, taken_down))
            taken_down = None
    return marks


def boundary(found: Sequence[list[str]]) -> Optional[int]:
    """The last place a new fallback starts (``boundaries``), or None."""
    marks = boundaries(found)
    return marks[-1][0] if marks else None


def filtered(found: Sequence[list[str]], *, since: Optional[datetime] = None, until: Optional[datetime] = None,
             grep: Optional[re.Pattern[str]] = None) -> list[list[str]]:
    """``entries``' commands from ``since`` to ``until`` (both included) whose row matches ``grep``:
    who ran it, the command (as written or as the views show it) or how it ended (``outcome``), in
    both views (``dfr logs --activity --since -1h --grep teardown``, other30 of the 2026-12-09 CLI
    benchmark; ``--grep '^teardown'`` is the command teardown, not ``setup teardown --packed``),
    never a kept screen line; ``-n`` counts after it. A line whose time cannot be read is left out
    by a time filter."""
    kept: list[list[str]] = []
    for entry in found:
        line = view_line(entry[0])
        if since is not None or until is not None:
            if line is None or (since is not None and line.at < since) or (until is not None and line.at > until):
                continue
        if grep is not None:
            words = (line.user, line.command, display(line.command), line.outcome) if line is not None else (entry[0],)
            if not any(grep.search(word) for word in words):
                continue
        kept.append(entry)
    return kept


def last(command: str = "run", *, user: Optional[str] = None,
         settings: Optional[Settings] = None) -> Optional[Entry]:
    """The newest line of ``command`` that says how it ended (not run's "started"): ``command`` is
    the line's command text whole ("run", "service start"), ``user`` who ran it ("systemd").
    The current file is read first, and the moved-away part only when the line is not in it."""
    chosen = settings or current
    if not chosen.path:
        return None
    path = Path(chosen.path)
    for part in (path, path.with_name(path.name + ".1")):
        try:
            rows = part.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:              # not there, or not readable: a record, never what decides
            continue
        for row in reversed(rows):
            if row.startswith(OUTPUT_PREFIX):
                continue
            entry = parse_line(row)
            if entry is None or entry.exit_code is None or entry.command != command:
                continue
            if user is None or entry.user == user:
                return entry
    return None


# The forms of dfr setup (cli/main.py's choices); the bare command prints the preparation
# ("prepare"), as did "setup aws", its name before the 2026-12-07 hands-on test: a line of either
# is the preparation's.
# access (batch F) is a form of the log only: no line of it supersedes a teardown's record
# (host_state.SETUP_AGAIN_FORMS: the root-written record does, NC-47).
SETUP_FORMS = ("prepare", "clone", "access", "stream", "teardown", "cloudformation", "sql", "ddl")
_PREPARE_WORDS = frozenset({"prepare", "aws"})
# The options whose value is the next word: a --set's, and a rehearsal's --config NAME, which the
# log keeps as typed (batch D, D12): its setup lines are read as the alias's were, before it.
_VALUED_OPTIONS = frozenset({"--set", "--config"})
_TOOLS_NOTE = re.compile(r"tools (\d+)")
# The note of a dfr setup typed in a terminal, which shows the admin shell's bootstrap block, not
# the script: nothing reached the admin shell, so setup_lines skips its line, which dfr alone
# would read as a newer preparation without tools (the 2026-12-07 output review, CRIT-04).
SHOWN_BLOCK = "the admin shell's block, not the script"
# The note of dfr setup tools printed for a person on the host (a terminal on stdin, its text into
# a pipe or a file: | less, > FILE): no admin shell fetched it, so setup_lines skips its line as
# SHOWN_BLOCK's, and dfr alone does not read the tools as written (batch C's review, C-UX-8).
READ_ON_THE_HOST = "read on the host, not the admin shell's tools"
# The form of the tools-only block's line: dfr setup tools --packed since tools 5 (runnable.
# TOOLS_WORDS, a machine's word for --tools-only), dfr setup --tools-only before (runnable.
# TOOLS_ONLY): the preparation printed again for the admin shell's tools alone. The log keeps the
# words typed, so "setup tools" reads as its own form, this one. Its tools N is the admin shell's
# tools, noted once the text was printed (packed or plain: the host cannot see the admin shell
# unpack it); it is no preparation (no new fallback, S12): a tools refresh between a teardown's
# two parts no longer ends the record (the review of V1-V7, F1).
TOOLS_FORM = "tools"
# The note of a clone's script printed for a configuration other than the service's (other20 of
# the 2026-12-09 CLI benchmark, D42 of batch D): "for /etc/dsql-fallback-replicator/rehearsal.yaml",
# the file's absolute path. dfr alone notes a clone script in progress from its own configuration's
# line only, so that a rehearsal's never reads as the service's clone; a clone line without it (the
# service's, and every line written before batch D) is the service's.
FOR_FILE = "for "


@dataclass(frozen=True)
class SetupLine:
    """A ``dfr setup`` line read back: ``2026-12-03T05:12:05Z  ssm-user  setup clone  → exit 0 ·
    0.4s · tools 2``. ``form`` is ``prepare`` for the preparation (the bare command, ``setup
    prepare`` and the old ``setup aws``, with ``--packed`` or not), ``TOOLS_FORM`` for the
    tools-only block's (``setup tools --packed``, earlier ``setup --tools-only``); ``notes`` are
    what the command added to its line (``tools 2``: printed, packed or plain), without the exit,
    the time and an error."""

    at: datetime
    user: str
    form: str
    notes: tuple[str, ...]
    exit_code: Optional[int]

    @property
    def tools(self) -> Optional[int]:
        """N of the ``tools N`` note (the admin shell's tools version, S35); None without one."""
        for text in self.notes:
            found = _TOOLS_NOTE.fullmatch(text)
            if found:
                return int(found.group(1))
        return None

    @property
    def config(self) -> Optional[str]:
        """The file of a ``FOR_FILE`` note (a clone's script for another configuration than the
        service's); None for the service's."""
        for text in self.notes:
            if text.startswith(FOR_FILE):
                return text[len(FOR_FILE):]
        return None


def _setup_form(command: str) -> Optional[str]:
    """``clone`` for ``setup clone`` (also ``--debug setup --set k=v clone``, ``--config rehearsal
    setup clone``); ``prepare`` for a
    bare ``setup``, ``setup prepare`` and ``setup aws`` (the log keeps the words typed; options
    such as ``--packed`` are passed over), ``TOOLS_FORM`` for ``setup tools`` (its word is the
    form's name) and for one with ``--tools-only``; None for any other command."""
    try:
        words = shlex.split(command)
    except ValueError:
        return None
    plain: list[str] = []
    skip = False
    for word in words:
        if skip:
            skip = False
        elif word in _VALUED_OPTIONS:
            skip = True
        elif not word.startswith("-"):
            plain.append(word)
    if not plain or plain[0] != "setup":
        return None
    form = plain[1] if len(plain) > 1 else "prepare"
    if form not in _PREPARE_WORDS:
        return form
    return TOOLS_FORM if TOOLS_ONLY in words else "prepare"


def setup_lines(settings: Optional[Settings] = None) -> list[SetupLine]:
    """Every ``dfr setup`` line of the log that says how it ended, oldest first, the moved-away
    part included: what ``dfr`` alone and the superseded teardown record read (S12, S35)."""
    found: list[SetupLine] = []
    try:
        rows = read(settings)
    except OSError:                  # not readable here: a record, never what decides alone
        return found
    for row in rows:
        if row.startswith(OUTPUT_PREFIX):
            continue
        entry = parse_line(row)
        if entry is None or entry.exit_code is None:
            continue                 # an output line, another form, or run's "started"
        form = _setup_form(entry.command)
        if form is None:
            continue
        parts = entry.result.split(_ERROR, 1)[0].split(" · ")
        if SHOWN_BLOCK in parts or READ_ON_THE_HOST in parts:
            continue                 # a terminal's screen, or the tools read on the host: no admin shell got them
        found.append(SetupLine(entry.at, entry.user, form, tuple(p for p in parts[2:] if p), entry.exit_code))
    return found
