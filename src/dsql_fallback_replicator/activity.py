# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The activity log: one line per command an operator or systemd ran, with its time (E1, D110).

The journal has run's own log; what was done to the replicator, when and by whom was only in
shell histories. Every command appends one line when it ends::

    2026-11-30T09:12:03Z  ssm-user  rollback --apply --reason 'DSQL incident'  → exit 0 · 12.3s

``run`` (the service) also writes one when it starts, since it ends days later. The screen output
of a command follows its line, indented with ``    | ``, as ``observability.activity_log_verbose``
says (``keeps_output``; the CLI benchmark of 2026-12-09, rank 10 (3)): by default (null) the
commands that make the day's record (``RECORDED``: start, stop, init, rollback, teardown and the
admin commands that change something), ``true`` every command that changes something, ``false``
none; never run's own (the journal has it), a shell's, a read-only command's (``status --watch``
is one) or ``config set-password``'s. The word typed at a question goes in with it (``typed``),
never a free answer. Secrets are masked (``redact``); ANSI colors are dropped.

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


# The commands whose screen output the log keeps by default (``activity_log_verbose`` null): those
# that make the day's record. ``rollback`` is every form of it (its dry run too).
RECORDED: tuple[tuple[str, ...], ...] = (
    ("start",), ("stop",), ("init",), ("rollback",), ("teardown",),
    ("admin", "resync"), ("admin", "checkpoint", "reset"), ("admin", "checkpoint", "replay"),
    ("admin", "mapping", "refresh"), ("admin", "dlq", "replay"), ("admin", "dlq", "purge"),
    ("admin", "state", "unfreeze"), ("admin", "state", "reset"), ("admin", "state", "drop"),
    ("admin", "transactions", "ack"))
# Never kept, whatever the setting: run's own output (the journal has it), a shell's (the client's
# screen), set-password's (a password command's screen stays out of the log).
NEVER_KEPT: tuple[tuple[str, ...], ...] = (("run",), ("shell",), ("config", "set-password"))


@dataclass
class Settings:
    path: Optional[str] = DEFAULT_PATH
    # observability.activity_log_verbose: None the record commands' screens (RECORDED), True every
    # write's, False none.
    verbose: Optional[bool] = None


# What the command's configuration says, once it is loaded (commands.load_config_from_args).
# Before that, or for a command that reads none (configure, an error first): the defaults.
current = Settings()


def configure(path: Optional[str], verbose: Optional[bool]) -> None:
    current.path, current.verbose = path, verbose


def keeps_output(path: Sequence[str], *, settings: Optional[Settings] = None, reset_crash_limit: bool = False) -> bool:
    """Whether the screen output of the write command ``path`` (its leaf, ``surface.Leaf.path``)
    follows its line: ``RECORDED`` by default (``verbose`` None), every one with True, none with
    False, never ``NEVER_KEPT``'s. ``run --reset-crash-limit`` is a person's command, not the
    service: kept with True, as before. The caller keeps read-only commands out (``main._captured``)."""
    chosen = settings or current
    leaf = tuple(path)
    if leaf in NEVER_KEPT and not (leaf == ("run",) and reset_crash_limit):
        return False
    if chosen.verbose is None:
        return leaf in RECORDED
    return chosen.verbose


# The words of the command being run (without the configuration file; with a rehearsal's
# --config NAME first, as typed: batch D), for a line written before it ends: run's "started".
words: list[str] = []


# What this command adds to its line (note()), taken by the one line main writes when it ends.
_notes: list[str] = []


def note(result: str) -> None:
    """Add ``result`` to the line this command writes when it ends: ``exit 0 · 21.4s · running,
    pid 41234``. The service verbs and the configuration writes use it, not a line of their own."""
    if result:
        _notes.append(result)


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
    parts = [f"exit {code}", took(seconds), *(redact(text) for text in _notes)]
    _notes.clear()                   # the notes go to this one line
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
        """Keep ``text`` without writing it: what the terminal echoed itself (``typed``)."""
        if self.kept < MAX_OUTPUT * 2:
            self.keep.append(text)
            self.kept += len(text)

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


@dataclass
class Capture:
    """The screen output of one command while it runs, for the log (``keeps_output``)."""

    parts: list[str] = field(default_factory=list)
    saved: Optional[tuple[TextIO, TextIO]] = None

    def start(self) -> None:
        self.saved = (sys.stdout, sys.stderr)
        sys.stdout = Tee(sys.stdout, self.parts)  # type: ignore[assignment]
        sys.stderr = Tee(sys.stderr, self.parts)  # type: ignore[assignment]

    def stop(self) -> str:
        if self.saved is not None:
            sys.stdout, sys.stderr = self.saved
            self.saved = None
        return "".join(self.parts)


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


def entries(lines: Sequence[str]) -> list[list[str]]:
    """Each command's line with the output lines that follow it."""
    found: list[list[str]] = []
    for row in lines:
        if row.startswith(OUTPUT_PREFIX) and found:
            found[-1].append(row)
        elif row:
            found.append([row])
    return found


def filtered(found: Sequence[list[str]], *, since: Optional[datetime] = None, until: Optional[datetime] = None,
             grep: Optional[re.Pattern[str]] = None, output: bool = False) -> list[list[str]]:
    """``entries``' commands from ``since`` to ``until`` (both included) whose line matches ``grep``,
    or one of its kept output lines with ``output`` (``dfr logs --activity --since -1h --grep
    teardown``, other30 of the 2026-12-09 CLI benchmark); ``-n`` counts after it. A line whose time
    cannot be read is left out by a time filter."""
    kept: list[list[str]] = []
    for entry in found:
        if since is not None or until is not None:
            parsed = parse_line(entry[0])
            if parsed is None or (since is not None and parsed.at < since) or (until is not None and parsed.at > until):
                continue
        if grep is not None and not any(grep.search(line) for line in (entry if output else entry[:1])):
            continue
        kept.append(entry)
    return kept


@dataclass(frozen=True)
class Entry:
    """A command's line, read back: ``2026-12-02T05:12:05Z  systemd  run  → exit 2 · 1.2s · error: …``."""

    at: datetime
    user: str
    command: str
    result: str
    exit_code: Optional[int]
    error: Optional[str]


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
