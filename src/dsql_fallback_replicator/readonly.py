# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The read-only guarantee at the lowest points (design S2, §3.2–§3.4).

``main`` calls ``enter(command)`` before the handler of a read-only command runs, once for the
whole process; from then on:

- **Files and processes.** An audit hook (``sys.addaudithook``, process-wide: every thread and
  executor worker sees it) refuses each file write and process start outside a short allow list
  with ``PermissionError`` (an ``OSError``: callers that tolerate a failed write go on) and records
  the refusal. Allowed: the activity log inside ``allowing(path)`` (its append, its creation, its
  move to ``.1`` and the ``fchown`` of its descriptor); a bug's crash file inside
  ``allowing_crash(directory, names)`` (the directory made, a file of those names created in it
  and removed, the ``fchmod`` and ``fchown`` of a descriptor; ``crash.write``); ``/dev/null`` and
  ``/dev/tty``;
  ``systemctl show|is-enabled|is-active``; the MySQL driver's ``lsb_release -a`` (its platform
  read, on a Linux without /etc/lsb-release); and, while the command is a shell's (``shell``,
  ``shell target``, ``shell dsql``), the client it opens (``psql``, ``mysql`` or ``mariadb``) and
  the mysql client's ``--version`` probe. multiprocessing's spawn start, which raises no audit
  event, is refused by a wrapper of its ``util.spawnv_passfds``. Bytecode writing is off (lazy
  imports come after ``enter``).
- **AWS.** ``botocore.client.BaseClient._make_api_call`` is wrapped once: an operation other than
  ``Describe*``, ``Get*`` or ``List*`` (and STS's ``AssumeRole*``, which only fetch a profile's
  credentials) raises ``WriteRefused`` before anything is sent. A botocore without the attribute
  gets one note on stderr and no AWS guard (the other layers stand).
- **Connections** read ``active()``: ``target.connect.open_target`` and ``source.dsql_conn``
  open read-only sessions, and their ``TargetDb.commit()`` rolls back and records a refusal
  (``TargetDb.read_only``). ``Services.metrics()`` and ``notifier()`` return None.

No SQL is judged here: the server's read-only session refuses a write. The mode is a module
global, never a ``ContextVar``, so a thread started by the command sees it too.
"""

from __future__ import annotations

import os
import re
import sys
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional, TextIO

from .errors import ReplicatorError

# The read-only command running in this process ("status", "shell target"); None: no guard.
_MODE: Optional[str] = None


@dataclass(frozen=True)
class Refusal:
    what: str                       # "open /etc/x for writing", "start bash", "AWS kinesis PutRecord"
    where: str                      # the tool's line that reached it: "cli/status_cmd.py:12 in read_inputs"


# What was refused since the last enter(): for --debug, the end note and the tests. Kept after
# leave(), so that a test reads it once main returned.
refusals: list[Refusal] = []


class WriteRefused(ReplicatorError):
    """A read-only command reached a write that is refused by raising (an AWS operation)."""

    default_kind = "internal"

    def __init__(self, command: str, what: str) -> None:
        super().__init__(f"dfr {command} is read-only and reached a write ({what}): nothing was changed",
                         action="a bug in dfr: report it in a GitHub issue", kind="internal")
        self.command = command
        self.refused = what


_installed = False
_aws_guarded: Optional[bool] = None          # None: not tried yet; False: botocore lacks the attribute
_saved_bytecode: Optional[bool] = None
_local = threading.local()                   # busy (the hook's own calls), scope (allowing), spawn


def enter(command: str) -> None:
    """Turn the mode on for ``command`` (its words: ``status``, ``shell target``). Idempotent: the
    hooks are installed once per process."""
    global _MODE, _installed, _saved_bytecode
    if _MODE is None:
        _saved_bytecode = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    refusals.clear()
    if not _installed:
        sys.addaudithook(_audit)
        _installed = True
    _guard_multiprocessing()
    _guard_aws()
    _MODE = command or "?"


def leave() -> None:
    """Turn the mode off: ``main``'s ``finally``, for in-process callers and tests. The hooks stay
    installed (an audit hook cannot be removed) and do nothing while the mode is off."""
    global _MODE, _saved_bytecode
    if _MODE is not None and _saved_bytecode is not None:
        sys.dont_write_bytecode = _saved_bytecode
    _MODE = None
    _saved_bytecode = None


def active() -> Optional[str]:
    """The read-only command running, or None."""
    return _MODE


@contextmanager
def allowing(path: Path) -> Iterator[None]:
    """``activity.write``'s scope, in this thread: ``path`` and ``path.1`` may be opened for append
    or created (never truncated), ``path`` renamed to ``path.1``, and a descriptor chowned."""
    own = _absolute(path)
    scopes: list[tuple[str, str]] = _scopes()
    scopes.append((own, own + ".1"))
    try:
        yield
    finally:
        scopes.pop()


@contextmanager
def allowing_crash(directory: Path, names: re.Pattern[str]) -> Iterator[None]:
    """``crash.write``'s scope, in this thread (D14 of batch B): ``directory`` may be made; a file
    in it whose name ``names`` matches may be created (never truncated) and removed, named by its
    path or, relative to the directory's descriptor, by its name alone; a descriptor's mode and
    owner may be set. Nothing else: no other file in the directory, no rename."""
    scopes = _crash_scopes()
    scopes.append((_absolute(directory), names))
    try:
        yield
    finally:
        scopes.pop()


def record(what: str, *, outer: int = 0) -> None:
    """Record a refusal that raised nothing (a read-only connection's commit, rolled back).
    ``outer``: the caller's own frames to pass over, so that the line is the one that reached it
    (``TargetDb.commit`` passes 1: its caller's line)."""
    if _MODE is None:
        return
    refusals.append(Refusal(what, _where(outer)))


def end_note(command: Optional[str] = None) -> Optional[str]:
    """The stderr line a read-only command that refused something prints when it ends; None when
    nothing was refused. A bug in dfr: ``print_end_note`` writes where under it, never a rerun
    with --debug (STYLE rule 32; batch B's review, B-C6)."""
    if not refusals:
        return None
    name = command or _MODE or "?"
    what = refusals[0].what + (f", and {len(refusals) - 1} more" if len(refusals) > 1 else "")
    return f"note: dfr {name} is read-only and refused a write ({what}); nothing was changed; a bug in dfr"


def debug_lines() -> list[str]:
    """Each refusal and the line that reached it: the crash file's, and --debug's."""
    return [f"read-only: refused {r.what} at {r.where}" for r in refusals]


class RefusedWrites(Exception):
    """The refusals of a read-only command that raised nothing (``record``, a guard's refusal the
    command went on after), as a bug's crash file holds them: one line each, with where."""


def print_end_note(err: Optional[TextIO] = None, *, debug: bool = False, command: Optional[str] = None,
                   trace: Optional[str] = None) -> None:
    """``end_note`` on ``err`` (default stderr), then where the refusals were written (STYLE rule
    32, a read-only command's form): ``  trace: <path>`` and ``next: attach the trace file and
    what this prints to a GitHub issue:`` with ``dfr --version --verbose``; a file not written says why and
    the masked report follows. ``trace``: the command ended in a bug whose error named its crash
    file already (``WriteRefused`` is one): one crash, one file, so the note points at it. The note
    is wrapped at 76 under its text. With ``debug``, each refusal's line after it too."""
    from . import crash
    from .cli.output import prose_lines

    note = end_note(command)
    if note is None:
        return
    err = err or sys.stderr
    if trace is not None:
        for line in prose_lines(f"{note}: the error above names its trace file", indent=0, hang=2, width=76):
            err.write(line + "\n")
        for row in debug_lines() if debug else ():
            err.write(row + "\n")
        return
    written = crash.write(RefusedWrites("\n".join(debug_lines())))
    for line in prose_lines(note, indent=0, hang=2, width=76):
        err.write(line + "\n")
    err.write(f"  trace: {written.line}" + ("; it follows below" if written.path is None and written.text else "")
              + "\n")
    attach = crash.ATTACH if written.path else crash.ATTACH_BELOW if written.text else crash.ATTACH_NONE
    err.write(f"next: {attach}:\n    {crash.report_command().text}\n")
    if written.path is None and written.text:
        err.write(written.text)
    if debug:
        for row in debug_lines():
            err.write(row + "\n")


# --------------------------------------------------------------------------- the audit hook

_WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC | getattr(os, "O_EXCL", 0)
_WRITE_MODE = re.compile(r"[wax+]")
_DEVICES = frozenset({os.devnull, "/dev/null", "/dev/tty"})
# Events that change a file or a directory: refused unless the activity log's scope allows them.
# CPython raises no event for os.mkfifo or os.mknod (3.11): they stay listed for a version that does;
# the tool calls neither.
_FILE_EVENTS = frozenset({
    "os.rename", "os.remove", "os.rmdir", "os.mkdir", "os.chmod", "os.chown", "os.utime", "os.truncate",
    "os.link", "os.symlink", "os.mkfifo", "os.mknod", "os.chflags", "os.setxattr", "os.removexattr",
    "shutil.copyfile", "shutil.copymode", "shutil.copystat", "shutil.copytree", "shutil.move", "shutil.rmtree",
    "shutil.chown", "tempfile.mkstemp", "tempfile.mkdtemp",
})
# Process starts that are never allowed (a Popen of an allowed program is judged by its argv).
_PROCESS_EVENTS = frozenset({"os.exec", "os.fork", "os.forkpty", "os.system", "os.spawn"})
SYSTEMCTL_READS = frozenset({"show", "is-enabled", "is-active"})
SHELL_CLIENTS = frozenset({"psql", "mysql", "mariadb"})
# mysql-connector-python's platform read for its connection attributes, on a Linux without
# /etc/lsb-release (AL2023): it only prints (utils._parse_lsb_release_command). Exactly this argv.
DRIVER_PROBE = ("lsb_release", "-a")


def _audit(event: str, args: tuple[Any, ...]) -> None:
    if _MODE is None:
        return
    if event == "open":
        if getattr(_local, "busy", False):
            return
        what = _open_refused(args)
    elif event in _FILE_EVENTS:
        what = _file_refused(event, args)
    elif event == "subprocess.Popen":
        what = _popen_refused(args)
    elif event == "os.posix_spawn" or event == "os.posix_spawnp":
        what = _spawn_refused(args)
    elif event in _PROCESS_EVENTS:
        what = f"{event} {_argv_text(args)}".strip()
    else:
        return
    if what is None:
        return
    _refuse(what)


def _refuse(what: str) -> None:
    """Record ``what`` and raise the refusal (``PermissionError``, an ``OSError``)."""
    if not getattr(_local, "busy", False):
        _local.busy = True
        try:
            refusals.append(Refusal(what, _where()))
        finally:
            _local.busy = False
    raise PermissionError(1, f"read-only: {what}")


_mp_guarded = False


def _guard_multiprocessing() -> None:
    """multiprocessing's spawn start method (the verifier's) starts its process through
    ``_posixsubprocess.fork_exec``, which raises no audit event (CPython 3.11): its
    ``util.spawnv_passfds`` is wrapped once and refuses while the mode is on."""
    global _mp_guarded
    if _mp_guarded:
        return
    from multiprocessing import util

    original = util.spawnv_passfds

    def spawnv_passfds(path: Any, args: Sequence[Any], passfds: Any) -> Any:
        if _MODE is not None:
            _refuse(f"start {' '.join(os.fsdecode(a) if isinstance(a, bytes) else str(a) for a in args)}")
        return original(path, args, passfds)

    spawnv_passfds.__wrapped__ = original  # type: ignore[attr-defined]
    util.spawnv_passfds = spawnv_passfds
    _mp_guarded = True


def _open_refused(args: tuple[Any, ...]) -> Optional[str]:
    path, mode, flags = (tuple(args) + (None, None, None))[:3]
    writes = bool(isinstance(flags, int) and flags & _WRITE_FLAGS) or bool(
        isinstance(mode, str) and _WRITE_MODE.search(mode))
    if not writes or isinstance(path, int):
        return None                 # a read, or a descriptor already open (its open was judged)
    name = _absolute(path)
    if name in _DEVICES:
        return None
    truncates = bool(isinstance(flags, int) and flags & os.O_TRUNC) or (isinstance(mode, str) and "w" in mode)
    if not truncates and any(name in scope for scope in _scopes()):
        return None
    if not truncates and _crash_file(path):
        return None
    return f"open {name} for writing"


def _file_refused(event: str, args: tuple[Any, ...]) -> Optional[str]:
    if _crash_scopes() and args:
        if event in ("os.chmod", "os.chown") and isinstance(args[0], int):
            return None             # the crash file's fchmod and fchown, and its directory's, by descriptor
        if event == "os.mkdir" and _crash_file(args[0], directory=True):
            return None
        if event == "os.remove" and _crash_file(args[0]):
            return None             # an older crash file: the newest are kept
    scopes = _scopes()
    if scopes:
        if event == "os.chown" and args and isinstance(args[0], int):
            return None             # the activity log's fchown, by its descriptor
        if event == "os.rename" and len(args) >= 2 and not isinstance(args[0], int):
            source, target = _absolute(args[0]), _absolute(args[1])
            if any((source, target) == scope for scope in scopes):
                return None
    paths = [f"descriptor {a}" if isinstance(a, int) else _absolute(a)
             for a in args[:2 if event in _TWO_PATHS else 1] if isinstance(a, (int, str, bytes, os.PathLike))]
    return f"{event} {' -> '.join(paths)}".strip()


_TWO_PATHS = frozenset({"os.rename", "os.link", "os.symlink", "shutil.copyfile", "shutil.copymode",
                        "shutil.copystat", "shutil.copytree", "shutil.move"})


def _program(executable: Any, argv: Any) -> tuple[str, list[str]]:
    words = [os.fsdecode(a) if isinstance(a, (bytes, os.PathLike)) else str(a)
             for a in (argv if isinstance(argv, (list, tuple)) else [argv] if argv is not None else [])]
    first = executable if executable is not None else (words[0] if words else "")
    return os.path.basename(os.fsdecode(first) if isinstance(first, (bytes, os.PathLike)) else str(first)), words


def _allowed(name: str, words: Sequence[str]) -> bool:
    if name == "lsb_release":
        return tuple(words) == DRIVER_PROBE
    if name == "systemctl":
        return len(words) > 1 and words[1] in SYSTEMCTL_READS
    if name in SHELL_CLIENTS:
        return _MODE is not None and _MODE.split()[:1] == ["shell"]
    return False


def _popen_refused(args: tuple[Any, ...]) -> Optional[str]:
    executable, argv = (tuple(args) + (None, None))[:2]
    name, words = _program(executable, argv)
    if _allowed(name, words):
        _local.spawn = list(words)  # subprocess may go on through os.posix_spawn with this argv
        return None
    return f"start {' '.join(words) or name}"


def _spawn_refused(args: tuple[Any, ...]) -> Optional[str]:
    path, argv = (tuple(args) + (None, None))[:2]
    name, words = _program(path, argv)
    allowed, _local.spawn = getattr(_local, "spawn", None), None
    if allowed is not None and allowed == words and _allowed(name, words):
        return None
    return f"start {' '.join(words) or name}"


def _argv_text(args: tuple[Any, ...]) -> str:
    for value in args:
        if isinstance(value, (list, tuple)):
            return " ".join(str(v) for v in value)
        if isinstance(value, (str, bytes, os.PathLike)):
            return os.fsdecode(value) if not isinstance(value, str) else value
    return ""


def _scopes() -> list[tuple[str, str]]:
    found = getattr(_local, "scope", None)
    if found is None:
        found = _local.scope = []
    return found


def _crash_scopes() -> list[tuple[str, re.Pattern[str]]]:
    found = getattr(_local, "crash", None)
    if found is None:
        found = _local.crash = []
    return found


def _crash_file(path: Any, *, directory: bool = False) -> bool:
    """``path`` is a crash scope's directory (``directory``), or a file of its names in it: by its
    path, or by its name alone (opened relative to the directory's descriptor)."""
    if isinstance(path, int):
        return False
    try:
        raw = os.fsdecode(os.fspath(path))
    except (TypeError, ValueError):
        return False
    for folder, names in _crash_scopes():
        if directory:
            if _absolute(raw) == folder:
                return True
            continue
        head, tail = os.path.split(raw)
        if names.fullmatch(tail) and (not head or _absolute(head) == folder):
            return True
    return False


def _absolute(path: Any) -> str:
    try:
        return os.path.abspath(os.fsdecode(os.fspath(path)))
    except (TypeError, ValueError):
        return str(path)


_OURS = f"{os.sep}dsql_fallback_replicator{os.sep}"
_SELF = os.path.abspath(__file__)
_STDLIB = os.path.dirname(os.__file__)


def _where(outer: int = 0) -> str:
    """The tool's innermost line on the stack outside this module (past ``outer`` frames outside
    it); else the innermost line outside the standard library (a test's), else the innermost line."""
    frame = sys._getframe(1)
    first: Optional[str] = None
    caller: Optional[str] = None
    while frame is not None:
        filename = frame.f_code.co_filename
        if os.path.abspath(filename) != _SELF and outer > 0:
            outer -= 1
        elif os.path.abspath(filename) != _SELF:
            text = f"{_short(filename)}:{frame.f_lineno} in {frame.f_code.co_name}"
            if _OURS in filename:
                return text
            first = first or text
            if caller is None and not filename.startswith(_STDLIB):
                caller = text
        frame = frame.f_back  # type: ignore[assignment]
    return caller or first or "?"


def _short(filename: str) -> str:
    return filename.split(_OURS, 1)[1] if _OURS in filename else filename


# --------------------------------------------------------------------------- AWS

AWS_READS = re.compile(r"^(Describe|Get|List)[A-Z]")
# What botocore's credential providers call for a profile's role (a workstation's assume-role or
# web-identity profile): they only fetch credentials for the calls after them, so they pass too.
AWS_CREDENTIALS = frozenset({("sts", "AssumeRole"), ("sts", "AssumeRoleWithWebIdentity"),
                             ("sts", "AssumeRoleWithSAML")})
_AWS_NOTE = "note: AWS calls are not guarded (botocore changed)"


def _guard_aws(err: Optional[TextIO] = None) -> bool:
    """Wrap ``BaseClient._make_api_call`` once. False (and one note on stderr, once) when botocore
    lacks it or is not installed."""
    global _aws_guarded
    if _aws_guarded is not None:
        return _aws_guarded
    try:
        from botocore.client import BaseClient
    except ImportError:
        _aws_guarded = False
        return False
    original = getattr(BaseClient, "_make_api_call", None)
    if original is None or not callable(original):
        _aws_guarded = False
        (err or sys.stderr).write(_AWS_NOTE + "\n")
        return False

    def _make_api_call(self: Any, operation_name: str, api_params: Any) -> Any:
        mode = _MODE
        if mode is not None and not AWS_READS.match(str(operation_name)):
            try:
                service = self.meta.service_model.service_name
            except AttributeError:
                service = "aws"
            if (service, operation_name) in AWS_CREDENTIALS:
                return original(self, operation_name, api_params)
            what = f"AWS {service} {operation_name}"
            refusals.append(Refusal(what, _where()))
            raise WriteRefused(mode, what)
        return original(self, operation_name, api_params)

    _make_api_call.__wrapped__ = original  # type: ignore[attr-defined]
    BaseClient._make_api_call = _make_api_call  # type: ignore[method-assign]
    _aws_guarded = True
    return True


def aws_guarded() -> bool:
    """Whether AWS operations are guarded (after the first enter())."""
    return bool(_aws_guarded)


__all__ = ["AWS_CREDENTIALS", "AWS_READS", "DRIVER_PROBE", "Refusal", "RefusedWrites", "SHELL_CLIENTS",
           "SYSTEMCTL_READS", "WriteRefused", "active", "allowing", "allowing_crash", "aws_guarded", "debug_lines",
           "end_note", "enter", "leave", "print_end_note", "record", "refusals"]
