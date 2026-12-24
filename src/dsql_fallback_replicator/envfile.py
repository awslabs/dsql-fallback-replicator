# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The service's environment file, for commands typed in a shell.

The systemd unit gives ``run`` the variables of ``/etc/dsql-fallback-replicator/env``
(``EnvironmentFile=-...``): systemd reads it as root each time the service starts, so a
``password_env`` password lives in a root:dfr 0640 file instead of the configuration or a
command line. The ``dfr`` wrapper runs commands with ``sudo -u dfr``, which drops the
operator's environment, so the wrapper names the same file in ``DFR_ENV_FILE`` and a command
reads it here as it loads the configuration. ``init``, ``status`` and ``rollback`` then see what
``run`` sees: the password variables and any ``DFR__`` overrides.

The file is not sourced by a shell. ``parse`` follows systemd's own rules (``load_env_file``),
so both read the same values: a password with ``$``, spaces or ``;`` is data, never a command.
What the two could read differently is refused instead: a line that is not ``NAME=value``
(systemd skips it, and logs one with a bad name, value included), a value that runs onto the
next line, an unclosed quote, a comment that ends in a backslash (systemd versions disagree on
the next line). Values in the file replace those of the same name, as ``EnvironmentFile=``
replaces ``Environment=``. A missing file is skipped, like the unit's leading ``-``.

The commands also refuse a file that someone other than root, the service user and its group
could read or change (they do not look at ACLs): it holds passwords, and its variables are the
service's environment.

Nothing read from the file is ever shown: an error gives the line number only.
"""

from __future__ import annotations

import grp
import pwd
import os
import re
import stat
from collections.abc import Mapping, MutableMapping
from pathlib import Path
from typing import Any, Optional

from .errors import ConfigError, ReplicatorError
from .exit_codes import ExitCode
from .runnable import Command, quote

ENV_FILE_ENV = "DFR_ENV_FILE"
DEFAULT_ENV_FILE = "/etc/dsql-fallback-replicator/env"
SERVICE = "dsql-fallback-replicator"
# Set by the unit's StateDirectory= and Type=notify for run under systemd; sudo drops both.
_SERVICE_MARKERS = ("STATE_DIRECTORY", "NOTIFY_SOCKET")

# systemd's env_name_is_valid: letters, digits and _, not starting with a digit.
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_WHITESPACE = " \t\n\r"
_NEWLINE = "\n\r"
_COMMENTS = "#;"
_SHELL_NEED_ESCAPE = '"\\`$'

FORMAT = ("one NAME='value' line per variable (NAME of letters, digits and _, no export; the value in single "
          "quotes, or in double quotes with \\ before \", \\, ` and $), comments on lines of their own")


class EnvFileSyntax(ValueError):
    """Line ``line`` cannot be read the way systemd reads it. Carries no text of the file."""

    def __init__(self, line: int, problem: str) -> None:
        super().__init__(f"line {line}: {problem}")
        self.line = line
        self.problem = problem


def env_file_path(environ: Mapping[str, str]) -> str:
    """The file a command was told to read, or the one the systemd unit reads."""
    return environ.get(ENV_FILE_ENV) or DEFAULT_ENV_FILE


def started_by(environ: Mapping[str, str]) -> str:
    """Who gave this process its variables: ``wrapper`` (the `dfr` wrapper names the file),
    ``service`` (run under systemd, from the unit's EnvironmentFile=) or ``shell``."""
    if environ.get(ENV_FILE_ENV):
        return "wrapper"
    if any(environ.get(name) for name in _SERVICE_MARKERS):
        return "service"
    return "shell"


def parse(text: str) -> dict[str, str]:
    """The variables of an environment file, read as systemd reads ``EnvironmentFile=``.

    A port of systemd's state machine (``parse_env_file_internal``), with the cases it reads
    differently by version, or reads silently in a way nobody meant, refused (see the module)."""
    return parse_lines(text)[0]


def parse_lines(text: str) -> tuple[dict[str, str], dict[str, int]]:
    """``parse``, and the line (1-based) that gives each variable its value (the last one)."""
    if "\0" in text:
        raise EnvFileSyntax(text[:text.index("\0")].count("\n") + 1, "the file holds a NUL byte")
    values: dict[str, str] = {}
    lines: dict[str, int] = {}
    state = "pre_key"
    key: list[str] = []
    value: list[str] = []
    key_ws: Optional[int] = None        # where trailing whitespace of the key starts
    value_ws: Optional[int] = None      # where trailing whitespace of an unquoted value starts
    line = start = 1

    def push(chomp: bool) -> None:
        name = "".join(key[:key_ws] if key_ws is not None else key)
        if not _NAME.fullmatch(name):
            raise EnvFileSyntax(start, "the name before = is not a variable name (letters, digits and _, "
                                       "not starting with a digit, no export)")
        values[name] = "".join(value[:value_ws] if chomp and value_ws is not None else value)
        lines[name] = start

    for c in text:
        if state != "pre_key" and line != start and state not in ("comment", "comment_escape"):
            # systemd joins a backslash-newline and keeps a quote open across lines: a password
            # never needs either, and a forgotten closing quote would swallow the next lines.
            raise EnvFileSyntax(start, "the value runs onto the next line (a closing quote missing, or a "
                                       "backslash at the end of the line)")
        if state == "pre_key":
            start = line
            if c in _COMMENTS:
                state = "comment"
            elif c not in _WHITESPACE:
                state, key, key_ws = "key", [c], None
        elif state == "key":
            if c in _NEWLINE:
                raise EnvFileSyntax(start, "the line is not NAME=value")
            if c == "=":
                state, value, value_ws = "pre_value", [], None
            else:
                if c not in _WHITESPACE:
                    key_ws = None
                elif key_ws is None:
                    key_ws = len(key)
                key.append(c)
        elif state == "pre_value":
            if c in _NEWLINE:
                push(chomp=False)
                state = "pre_key"
            elif c == "'":
                state = "single"
            elif c == '"':
                state = "double"
            elif c == "\\":
                state = "value_escape"
            elif c not in _WHITESPACE:
                state = "value"
                value.append(c)
        elif state == "value":
            if c in _NEWLINE:
                push(chomp=True)
                state = "pre_key"
            elif c == "\\":
                state, value_ws = "value_escape", None
            else:
                if c not in _WHITESPACE:
                    value_ws = None
                elif value_ws is None:
                    value_ws = len(value)
                value.append(c)
        elif state == "value_escape":
            state = "value"
            if c not in _NEWLINE:
                value.append(c)
        elif state == "single":
            if c == "'":
                state = "pre_value"
            else:
                value.append(c)
        elif state == "double":
            if c == '"':
                state = "pre_value"
            elif c == "\\":
                state = "double_escape"
            else:
                value.append(c)
        elif state == "double_escape":
            state = "double"
            if c in _SHELL_NEED_ESCAPE:
                value.append(c)
            elif c != "\n":
                value.extend(("\\", c))
        elif state == "comment":
            if c == "\\":
                state = "comment_escape"
            elif c in _NEWLINE:
                state = "pre_key"
        else:   # comment_escape
            if c in _NEWLINE:
                raise EnvFileSyntax(start, "a comment ends with a backslash: systemd versions disagree on "
                                           "whether the next line is a comment too")
            state = "comment"
        if c == "\n":
            line += 1
    if state in ("single", "double", "double_escape"):
        raise EnvFileSyntax(start, "a quote is not closed")
    if state == "key":
        raise EnvFileSyntax(start, "the line is not NAME=value")
    if state in ("pre_value", "value", "value_escape"):
        push(chomp=state == "value")
    return values, lines


# What load() read last: name -> (the file, the line, the value). The configuration's loader names
# the line of a DFR__ variable that replaces a value (dfr config set: "not in effect").
_READ: dict[str, tuple[Path, int, str]] = {}


def source_of(name: str, environ: Mapping[str, str]) -> Optional[tuple[Path, int]]:
    """The env file and line that gave ``environ[name]`` its value, when load() read it from there."""
    found = _READ.get(name)
    if found is None or environ.get(name) != found[2]:
        return None
    return found[0], found[1]


def load(environ: MutableMapping[str, str]) -> Optional[Path]:
    """Add the variables of the file ``DFR_ENV_FILE`` names to ``environ``; the file read, if any."""
    name = environ.get(ENV_FILE_ENV)
    if not name:
        return None
    path = Path(name)
    try:
        with path.open("rb") as handle:
            info = os.fstat(handle.fileno())
            data = handle.read() if stat.S_ISREG(info.st_mode) else None
    except FileNotFoundError:
        return None             # like the unit's "-": a host without the file works
    except IsADirectoryError:
        data = None
    except OSError as exc:
        user = _user()
        if user not in ("dfr", "root"):
            # The file is usually fine: the command did not run through the wrapper (a broken
            # alias ran the rest of its line as the operator, who is not in group dfr).
            action = (f"this command runs as {user}, not as the service user dfr: run it through the dfr wrapper "
                      "(install.sh puts deploy/dfr at /usr/local/bin/dfr); what dfr is here")
            commands: tuple[Command, ...] = (Command("type dfr"),)
        else:
            action, commands = "give the file owner root, group dfr and mode 0640", fix_commands(path)
        raise ConfigError(
            f"cannot read the environment file {path} ({ENV_FILE_ENV})",
            why=os_why(exc),
            action=action,
            commands=commands,
        ) from None
    if data is None:
        raise ConfigError(f"the environment file {path} ({ENV_FILE_ENV}) is not a regular file",
                          action=f"point {ENV_FILE_ENV} at the file the systemd unit's EnvironmentFile names")
    _check_access(path, info)
    try:
        values, lines = parse_lines(data.decode("utf-8"))
    except UnicodeDecodeError:
        raise ConfigError(f"the environment file {path} is not UTF-8 text",
                          why="systemd then skips the whole file (the unit's leading -) and logs the bad value: "
                              "the replicator starts without any of its variables",
                          action=f"write it again as {FORMAT}") from None
    except EnvFileSyntax as exc:
        raise ConfigError(
            f"the environment file {path} cannot be read as systemd reads it",
            why=f"{exc} (the line is not shown: it may hold a password)",
            action=f"fix that line: {FORMAT}",
        ) from None
    environ.update(values)
    _READ.clear()
    _READ.update({name: (path, lines[name], value) for name, value in values.items()})
    return path


def _check_access(path: Path, info: os.stat_result) -> None:
    """root:dfr 0640: only root (or the service user itself) can change it, and only they and the
    service user's group can read it."""
    mode = stat.S_IMODE(info.st_mode)
    fix: dict[str, Any] = {"action": "give it owner root, group dfr and mode 0640", "commands": fix_commands(path)}
    if mode & stat.S_IRWXO:
        raise ConfigError(f"the environment file {path} is open to every user on this host",
                          why=f"mode {mode:04o}: it holds passwords", **fix)
    if mode & stat.S_IWGRP:
        raise ConfigError(f"the environment file {path} can be changed by its group",
                          why=f"mode {mode:04o}: its variables are the service's environment", **fix)
    if info.st_uid not in (0, os.geteuid()):
        raise ConfigError(f"the environment file {path} belongs to another user (uid {info.st_uid})",
                          why="that user can change the service's environment and read its passwords", **fix)
    if mode & stat.S_IRWXG and os.geteuid() != 0 and info.st_gid not in {os.getegid(), *os.getgroups()}:
        raise ConfigError(f"the environment file {path} is readable by group {_group(info.st_gid)}",
                          why="the user running this command is not in that group: its members are other users",
                          **fix)


def os_why(exc: OSError) -> str:
    """An OSError's reason as a why reads it: ``permission denied``, ``is a directory`` (STYLE
    rule 2 of the 2026-12-07 output review: a lowercase fragment; an acronym stays as it is). The
    one copy, here because config.layers, which says it too, imports this module."""
    text = exc.strerror or str(exc) or type(exc).__name__
    return text[:1].lower() + text[1:] if text[1:2].islower() else text


def fix_commands(path: Path | str, mode: str = "0640") -> tuple[Command, ...]:
    """``sudo chown root:dfr <path>`` and ``sudo chmod <mode> <path>``: a file the service reads."""
    where = quote(str(path))
    return Command(f"sudo chown root:dfr {where}"), Command(f"sudo chmod {mode} {where}")


def _user() -> str:
    try:
        return pwd.getpwuid(os.geteuid()).pw_name
    except KeyError:
        return str(os.geteuid())


def _group(gid: int) -> str:
    try:
        return grp.getgrgid(gid).gr_name
    except KeyError:
        return str(gid)


# --------------------------------------------------------------------------- writing (dfr password set)

SERVICE_USER = "dfr"
# What a double-quoted value needs a backslash before, as parse() (and systemd) read it back.
_ESCAPED = re.compile(r'(["\\`$])')


def service_owner() -> Optional[tuple[int, int]]:
    """root:dfr when this process runs as root and the group dfr exists; None otherwise (the file
    keeps the caller's owner: a workstation, the tests)."""
    if os.geteuid() != 0:
        return None
    try:
        return 0, grp.getgrnam(SERVICE_USER).gr_gid
    except KeyError:
        return 0, 0


def atomic_write(path: Path, data: bytes, *, mode: int = 0o640, owner: Optional[tuple[int, int]] = None) -> None:
    """Write ``path`` whole: a new file ``.<name>.dfr-new`` next to it (never through a symlink),
    fsynced, with ``mode`` and ``owner`` (default: ``service_owner()``), renamed into place, and the
    directory fsynced. A reader sees the old file or the new one, never a part."""
    owner = owner if owner is not None else service_owner()
    temp = path.with_name(f".{path.name}.dfr-new")
    try:
        temp.unlink()
    except FileNotFoundError:
        pass
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        try:
            if owner is not None:
                os.fchown(fd, *owner)
            os.fchmod(fd, mode)
            view = memoryview(data)
            while view:
                view = view[os.write(fd, view):]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(temp, path)
    except BaseException:
        try:
            temp.unlink()
        except FileNotFoundError:
            pass
        raise
    sync_dir(path.parent)


def sync_dir(directory: Path) -> None:
    """fsync a directory, so that a rename in it survives a crash (skipped where it cannot be)."""
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _assignment(name: str) -> re.Pattern[str]:
    return re.compile(rf"[ \t]*{re.escape(name)}[ \t]*=")


def set_value(path: Path, name: str, value: str, *, owner: Optional[tuple[int, int]] = None) -> Path:
    """Set ``name`` to ``value`` in the env file ``path`` (``dfr password set``): its line becomes
    ``NAME="…"`` with a backslash before a double quote, a backslash, a backtick and a dollar sign, in place
    of the first line that set it (later ones go); every other line, comments included, stays. A new
    file, or a file without the name, gets the line at its end.

    Refused: a name that is not a variable name, an empty value, and a value with a newline, a CR or
    a NUL (systemd would read another value). The file is written whole with mode 0640 (root:dfr as
    root), and read back with ``parse()``: systemd and the tool then read the same value. No backup
    is kept: an old password has no use. Nothing of the value is ever shown in an error."""
    path = Path(path)
    if not _NAME.fullmatch(name):
        raise ConfigError(f"{name} is not a variable name", why="letters, digits and _, not starting with a digit")
    if not value:
        raise ConfigError(f"the value of {name} is empty", why="an empty password is never what the target takes")
    if any(c in value for c in "\n\r\0"):
        raise ConfigError(f"the value of {name} holds a line break or a NUL",
                          why="the env file holds one value per line: systemd would read another value")
    try:
        old = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        old = ""
    except UnicodeDecodeError:
        raise ConfigError(f"the environment file {path} is not UTF-8 text",
                          why="it is left as it is: the tool rewrites only a file it can read") from None
    except OSError as exc:
        raise ConfigError(f"cannot read the environment file {path}", why=os_why(exc),
                          action="run it as root through the dfr wrapper") from None
    try:
        parse(old)
    except EnvFileSyntax as exc:
        raise ConfigError(f"the environment file {path} cannot be read as systemd reads it",
                          why=f"{exc} (the line is not shown: it may hold a password); nothing was written",
                          action=f"fix that line first: {FORMAT}") from None
    escaped = _ESCAPED.sub(r"\\\1", value)
    line = f'{name}="{escaped}"'
    kept: list[str] = []
    placed = False
    pattern = _assignment(name)
    for existing in old.splitlines():
        if pattern.match(existing):
            if not placed:
                kept.append(line)
                placed = True
            continue
        kept.append(existing)
    if not placed:
        kept.append(line)
    text = "\n".join(kept) + "\n"
    if parse(text).get(name) != value:            # the escaping, checked before anything is written
        raise ReplicatorError(f"the value of {name} would not read back as typed", exit_code=ExitCode.RUNTIME_ERROR,
                              why="the env file's quoting cannot hold it; nothing was written", kind="internal")
    atomic_write(path, text.encode("utf-8"), mode=0o640, owner=owner)
    if parse(path.read_text(encoding="utf-8")).get(name) != value:
        raise ReplicatorError(f"{path} does not read back the value of {name} as written",
                              why="the file changed while it was written", exit_code=ExitCode.RUNTIME_ERROR)
    return path
