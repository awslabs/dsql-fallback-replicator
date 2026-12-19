# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Crash files: the redacted traceback of a bug in dfr, kept where its error names it.

Rank 3 of the 2026-12-09 CLI benchmark (D14 and D15 of batch B, STYLE rule 32). The traceback
reached standard error only with ``--debug``, which start's children and run under systemd never
have, and the error told a write command (``rollback --apply --yes``, ``teardown --yes``) to be
run again with it. Now a bug writes ``/var/log/dsql-fallback-replicator/crash/<YYYYMMDD-HHMM>-
<command>.txt`` once (``write``), the error names it on a ``trace:`` line, and it never asks for
the command to be run again (``bug``).

- The directory is under the unit's LogsDirectory, which install.sh creates (0750, dfr:dfr), so
  run writes it under ProtectSystem=strict. The first crash creates ``crash`` (0750); root gives
  it, and each file it writes, to dfr:dfr.
- Root writes here too, in a directory the service user owns: the directory is opened without
  following a symlink, and each file is created relative to it (``O_CREAT | O_EXCL |
  O_NOFOLLOW``), mode 0640. A name taken gets ``-2``, ``-3`` and so on.
- At most ``MAX_BYTES`` a file (the middle is cut, and the cut is named), a line at most
  ``LINE_MAX`` characters (its first ``LINE_KEPT`` kept); the newest ``KEEP`` files are kept.
  Only the tool's own files go: a regular file named as ``NAME`` says, whose first line is
  ``HEADER``. Anything else in the directory stays, and nothing is removed through a symlink.
- Everything in it is masked (``redact``); the command as the activity log writes it.
- When it cannot be written (no such directory on a workstation, no permission), ``Written.path``
  is None with the reason, and ``Written.text`` holds the report, which the caller prints in its
  place (``main._report``).
- A read-only command writes it inside ``readonly.allowing_crash`` only.
- One crash, one file: the exception keeps what was written (``crashed``), so that two layers that
  report it (run's fatal exit, then main) name the same file.
"""

from __future__ import annotations

import os
import re
import stat
import sys
import traceback
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from . import activity, readonly
from .errors import ReplicatorError
from .redact import redact
from .runnable import Command, dfr

DIRECTORY = Path("/var/log/dsql-fallback-replicator/crash")
MAX_BYTES = 256 * 1024
# A longer line is cut to its first LINE_KEPT characters (``shortened``).
LINE_MAX = 4096
LINE_KEPT = 1024
KEEP = 20
HEADER = "dfr crash report"
# The tool's own files: <YYYYMMDD-HHMM>-<command words>[-N].txt, in UTC.
NAME = re.compile(r"\d{8}-\d{4}-[a-z0-9]+(?:-[a-z0-9]+)*\.txt")
SERVICE_USER = "dfr"
_MOST_TRIES = 100
_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_DIRECTORY_FLAG = getattr(os, "O_DIRECTORY", 0)
_CLOEXEC = getattr(os, "O_CLOEXEC", 0)
_NONBLOCK = getattr(os, "O_NONBLOCK", 0)

# The notes of a bug's error (D15): never "run it again", the trace file is there already.
NOT_AGAIN = "do not run it again to get the trace; see where it stands first"
ATTACH = "attach the trace file and what this prints to a GitHub issue"
ATTACH_BELOW = "attach the report below and what this prints to a GitHub issue"
ATTACH_NONE = "attach this error and what this prints to a GitHub issue"     # no report at all
# A teardown child's bug (its error document's note): the host part prints the report's command
# under it.
CHILD_NOTE = f"a bug in dfr: {ATTACH}"
# What a bug report attaches besides the file (other24 of the 2026-12-09 CLI benchmark): the
# build and the parts it runs with, read locally (version.detail).
REPORT_WORDS = ("--version", "--verbose")


def report_command() -> Command:
    """``dfr --version --verbose``: the step after the trace file in every bug's error."""
    return dfr(*REPORT_WORDS)


@dataclass(frozen=True)
class Written:
    """What ``write`` did: the file's path, or None with the reason it was not written. ``text``:
    the report as the file holds it (masked), for the screen when it was not written."""

    path: Optional[str]
    reason: Optional[str] = None
    text: str = ""

    @property
    def line(self) -> str:
        """What follows ``trace: ``: the path, or ``not written (<reason>)``."""
        return self.path if self.path else f"not written ({self.reason or 'unknown'})"

    @classmethod
    def read(cls, line: str, text: str = "") -> Written:
        """``line`` as ``line`` wrote it (a child's ``trace: …``), with the report it printed in the
        file's place."""
        found = re.fullmatch(r"not written \((.*)\)", line)
        return cls(None, found.group(1), text) if found else cls(line, None, text)


@dataclass
class Context:
    """The command running, as ``main`` parsed it: its words (``admin resync``, ``run --check``;
    "" for dfr alone) and its configuration file."""

    words: str = ""
    config: Optional[str] = None


# Set by main for each command, read by a crash that has no words of its own (run's fatal exit).
context = Context()


def begin(words: str, config: Optional[str]) -> None:
    context.words, context.config = words, config


def slug(words: str) -> str:
    """The command's words in a file name: ``admin resync`` -> ``admin-resync``, ``run --check``
    -> ``run-check``, "" -> ``dfr``."""
    return "-".join(re.findall(r"[a-z0-9]+", words.lower()))[:48].strip("-") or "dfr"


def write(exc: BaseException, *, words: Optional[str] = None, config: Optional[str] = None,
          command: Optional[str] = None, environ: Optional[Mapping[str, str]] = None,
          now: Optional[datetime] = None, directory: Optional[Path] = None) -> Written:
    """Write ``exc``'s crash file once (a second call for the same exception returns the first's
    ``Written``). ``words`` and ``config``: the command's (default: ``context``'s); ``command``:
    the header's command line (default: the words typed, as the activity log writes them)."""
    seen = getattr(exc, "crashed", None)
    if isinstance(seen, Written):
        return seen
    moment = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    chosen = Path(directory if directory is not None else DIRECTORY)
    text = ""
    try:
        text = report_text(exc, now=moment, config=config if config is not None else context.config,
                           command=command, environ=environ)
        written = _write(chosen, slug(words if words is not None else context.words), moment, text)
    except Exception as failed:  # noqa: BLE001 - a bug's report never raises in its handler
        written = Written(None, f"its report failed: {type(failed).__name__}", text)
    try:
        exc.crashed = written  # type: ignore[attr-defined]
    except (AttributeError, TypeError):
        pass
    return written


def report_text(exc: BaseException, *, now: datetime, config: Optional[str], command: Optional[str] = None,
                environ: Optional[Mapping[str, str]] = None) -> str:
    """The file's text, masked: the header, one blank line, the traceback; at most ``MAX_BYTES``
    (the middle cut, ``_cut``), each line at most ``LINE_MAX`` characters (``shortened``)."""
    from . import version

    try:
        built = version.report_text()
    except Exception:  # noqa: BLE001 - a crash report never fails on its header
        built = f"{version.NAME} {version.__version__}"
    try:
        system = os.uname()
        where = f"{system.sysname} {system.release} {system.machine}"
    except (AttributeError, OSError):
        where = sys.platform
    said = command if command is not None else f"dfr {activity.command_text(activity.words)}".rstrip()
    header = [
        HEADER,
        f"time: {now:%Y-%m-%d %H:%M:%S} UTC",
        f"version: {built}",
        f"command: {said}",
        f"by: {activity.who(environ)} (pid {os.getpid()}, uid {os.geteuid()})",
        f"python: {sys.version.split()[0]}",
        f"os: {where}",
        f"config: {config or 'not known'}",
    ]
    trace = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    lines = [shortened(line) for line in ("\n".join(header) + "\n\n" + trace).rstrip("\n").split("\n")]
    # Cut before the masking (its cost grows with the text), and again after it (a mask can be
    # longer than what it hides): the file never holds more than MAX_BYTES.
    masked = redact("\n".join(_cut(lines, MAX_BYTES)))
    return "\n".join(_cut(masked.split("\n"), MAX_BYTES)) + "\n"


def shortened(line: str) -> str:
    """``line``, or past ``LINE_MAX`` characters its first ``LINE_KEPT`` and how many more were not
    kept. The cut is made after masking the first ``LINE_MAX`` (``redact``), so that a secret
    across it is masked whole, never shown in part; and masking (quadratic in a run of letters)
    never meets a longer line (an exception's message of 600 KiB took minutes)."""
    if len(line) <= LINE_MAX:
        return line
    return f"{redact(line[:LINE_MAX])[:LINE_KEPT]} … ({len(line) - LINE_KEPT:,} more characters not kept)"


def _cut(lines: list[str], budget: int) -> list[str]:
    """``lines`` within ``budget`` bytes, newlines counted: the first and the last of them, and in
    place of the middle one line that says how much of it is not kept."""
    sizes = [len(line.encode("utf-8", errors="replace")) + 1 for line in lines]
    if sum(sizes) <= budget:
        return lines
    room = budget - 256                     # the marker's line
    first = last = 0
    taken = 0
    while first < len(lines) and taken + sizes[first] <= room // 2:
        taken += sizes[first]
        first += 1
    end = len(lines)
    while end > first and taken + sizes[end - 1] <= room:
        taken += sizes[end - 1]
        end -= 1
        last += 1
    cut = sum(sizes[first:end])
    marker = f"… {cut:,} bytes of the middle are not kept (at most {MAX_BYTES // 1024} KiB a file) …"
    return [*lines[:first], marker, *lines[end:]]


def _write(directory: Path, name: str, now: datetime, text: str) -> Written:
    parent = directory.parent
    if not parent.is_dir():
        return Written(None, f"no {parent} here", text)
    with readonly.allowing_crash(directory, NAME):
        try:
            folder = _folder(directory)
        except OSError as exc:
            return Written(None, f"{directory}: {exc.strerror or type(exc).__name__}", text)
        try:
            data = text.encode("utf-8", errors="replace")
            fd, chosen = _create(folder, f"{now:%Y%m%d-%H%M}-{name}")
            try:
                os.fchmod(fd, 0o640)        # the unit's UMask=0077 would leave it 0600
                _give_to_service_user(fd)
                view = memoryview(data)
                while view:
                    view = view[os.write(fd, view):]
            finally:
                os.close(fd)
            _prune(folder, keep=chosen)
        except OSError as exc:
            return Written(None, f"{directory}: {exc.strerror or type(exc).__name__}", text)
        finally:
            os.close(folder)
    return Written(str(directory / chosen), None, text)


def _folder(directory: Path) -> int:
    """The directory's descriptor, never through a symlink; created 0750 (and given to dfr when
    root creates it) on the first crash."""
    created = False
    try:
        os.mkdir(directory, 0o750)
        created = True
    except FileExistsError:
        pass
    fd = os.open(directory, os.O_RDONLY | _DIRECTORY_FLAG | _NOFOLLOW | _CLOEXEC)
    try:
        if not stat.S_ISDIR(os.fstat(fd).st_mode):
            raise NotADirectoryError(20, "Not a directory", str(directory))
        if created:
            os.fchmod(fd, 0o750)
            _give_to_service_user(fd)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _create(folder: int, stem: str) -> tuple[int, str]:
    """A file of its own in the directory: ``<stem>.txt``, else ``<stem>-2.txt``, ``-3`` …"""
    for number in range(1, _MOST_TRIES + 1):
        name = f"{stem}.txt" if number == 1 else f"{stem}-{number}.txt"
        try:
            fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _NOFOLLOW | _CLOEXEC, 0o640, dir_fd=folder)
        except FileExistsError:
            continue
        return fd, name
    raise FileExistsError(17, "File exists", f"{stem}-{_MOST_TRIES}.txt")


def _ours(folder: int, name: str) -> Optional[int]:
    """The file's modification time when it is one of the tool's: a regular file (not followed
    through a symlink) named as ``NAME`` says, whose first line is ``HEADER``; None otherwise."""
    if not NAME.fullmatch(name):
        return None
    try:
        seen = os.stat(name, dir_fd=folder, follow_symlinks=False)
        if not stat.S_ISREG(seen.st_mode):
            return None
        fd = os.open(name, os.O_RDONLY | _NOFOLLOW | _NONBLOCK | _CLOEXEC, dir_fd=folder)
    except OSError:
        return None
    try:
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode) or (opened.st_dev, opened.st_ino) != (seen.st_dev, seen.st_ino):
            return None
        first = os.read(fd, len(HEADER) + 1)
    except OSError:
        return None
    finally:
        os.close(fd)
    return seen.st_mtime_ns if first == (HEADER + "\n").encode() else None


def _prune(folder: int, *, keep: str) -> None:
    """The newest ``KEEP`` of the tool's files stay, ``keep`` (the one just written) among them."""
    found: list[tuple[int, str]] = []
    for name in os.listdir(folder):
        if name == keep:
            continue
        moment = _ours(folder, name)
        if moment is not None:
            found.append((moment, name))
    found.sort()
    for _, name in found[:max(0, len(found) - (KEEP - 1))]:
        try:
            os.unlink(name, dir_fd=folder)
        except OSError:
            pass


def _give_to_service_user(fd: int) -> None:
    """A file or directory root creates goes to dfr:dfr, as the activity log's does: every later
    crash runs as dfr. Nothing when not root, or there is no user dfr (a workstation)."""
    if os.geteuid() != 0:
        return
    import grp
    import pwd

    try:
        uid, gid = pwd.getpwnam(SERVICE_USER).pw_uid, grp.getgrnam(SERVICE_USER).gr_gid
    except KeyError:
        return
    try:
        os.fchown(fd, uid, gid)
    except OSError:
        pass


def bug(err: ReplicatorError, written: Written, *, write: bool, stands: Command) -> ReplicatorError:
    """``err`` as a bug's error (D15): its ``trace`` (the file, or why it is not there and the
    report printed in its place), and no "run it again". A write command (``write``): ``next: do
    not run it again to get the trace; see where it stands first:`` with ``stands`` (``dfr``,
    ``dfr rollback --dry-run``), then ``then: attach the trace file and what this prints to a
    GitHub issue:`` with ``dfr --version --verbose`` (``report_command``). A read-only command:
    that last step as its ``next:``."""
    err.kind = "internal"
    err.trace = written.line
    err.trace_text = None if written.path else written.text
    attach = ATTACH if written.path else ATTACH_BELOW if written.text else ATTACH_NONE
    report = (report_command(),)
    if write:
        err.action, err.commands = NOT_AGAIN, (stands,)
        err.then_note, err.then_commands = attach, report
    else:
        err.action, err.commands = attach, report
        err.then_note, err.then_commands = None, ()
    return err


__all__ = ["ATTACH", "ATTACH_BELOW", "ATTACH_NONE", "CHILD_NOTE", "Context", "DIRECTORY", "HEADER", "KEEP", "LINE_KEPT", "LINE_MAX",
           "MAX_BYTES", "NAME", "NOT_AGAIN", "REPORT_WORDS", "Written", "begin", "bug", "context", "report_command",
           "report_text", "shortened", "slug", "write"]
