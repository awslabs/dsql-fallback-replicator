# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr config set-password NAME``: a database password into the service's env file (§7.3).

It runs as root through the wrapper, which names the env file (DFR_ENV_FILE). It says first what
it would change (the file, the variable, whose password it is, and whether it replaces one), then
asks for the password twice in a terminal, never shown: the password typed twice is the
confirmation, and Enter at the first question changes nothing (exit 0). It is never taken from an
argument or a pipe, so it is in no shell history and no process list, and there is no ``--yes``.
The file keeps its other lines and comments (``envfile.set_value``), and is read back as systemd
reads it.

What to do next follows the unit (S29): the replicator reads the password only when it starts, so
``dfr start`` once replication has started (it restarts replication that is on after checking and
asking); before the first start, dfr start uses it on the cut over day. Its verdict is ``password
written: NAME in FILE`` with the owner and mode on a line of their own, the words of dfr configure's
line (the 2026-12-07 output review, finding X12).
"""

from __future__ import annotations

import errno
import getpass as _getpass
import grp
import os
import pwd
import re
import stat
from collections.abc import Callable
from pathlib import Path
from typing import Any, Optional, TextIO

from .. import activity, envfile, systemd
from ..errors import ConfigError, ReplicatorError
from ..exit_codes import ExitCode
from ..runnable import HOST_CONFIG, Command, config_set, dfr, set_password_command
from ..systemd import UnitState
from . import prompt
from .output import Check, prose_lines
from .report import Report, render_text

ATTEMPTS = 3
WIDTH = 76
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
NOTHING_TYPED = "nothing changed: no password was typed"


def _isatty(stream: object) -> bool:
    isatty = getattr(stream, "isatty", None)
    try:
        return bool(isatty and isatty())
    except ValueError:                  # a closed stream
        return False


def ask_password(name: str, *, getpass: Callable[..., str], err: TextIO, attempts: int = ATTEMPTS,
                 empty: str = "change nothing") -> Optional[str]:
    """The password, typed twice and not shown; asked again after two that differ, ``attempts``
    times at most. None when the first answer is empty (``empty`` says what Enter does). A question
    like the others (``prompt.asking``): a Ctrl-C or a hangup here says nothing changed."""
    prompt.asking()
    for _ in range(attempts):
        try:
            first = getpass(f"Password for {name} (not shown; Enter: {empty}): ")
            if not first:
                return None
            again = getpass("Again: ")
        except (EOFError, OSError) as exc:      # Ctrl+D at the question: the operator stopped it, not a bug
            if isinstance(exc, OSError) and exc.errno != errno.EIO:
                raise
            err.write("\n")             # a terminal gone (EIO, prompt.read_answer) is met here: the Hangup
            raise ReplicatorError(f"no password was set for {name}: the input ended",
                                  why="nothing was written", exit_code=ExitCode.RUNTIME_ERROR) from None
        if again != first:
            err.write("the two answers differ: type it again\n")
            continue
        return first
    raise ReplicatorError(f"no password was set for {name}: {attempts} attempts gave none that matched",
                          why="nothing was written", exit_code=ExitCode.RUNTIME_ERROR)


def _names(cfg: Any) -> dict[str, str]:
    """The password_env names the configuration gives, and whose each is."""
    target = getattr(cfg, "target", None)
    found: dict[str, str] = {}
    for creds, whose in ((getattr(target, "admin_credentials", None), "the admin user's"),
                         (getattr(target, "credentials", None), "the replicator's")):
        name = getattr(creds, "password_env", None)
        if name:
            found[name] = whose
    return found


def _load(config_path: str) -> Any:
    """The configuration, to tell whether it names the variable; None when it does not load."""
    from ..config import load_config

    environ = dict(os.environ)
    try:
        envfile.load(environ)
        cfg = load_config(config_path, environ=environ)
    except Exception:  # noqa: BLE001 - writing the password does not need it; dfr check reports it
        return None
    activity.configure(cfg.observability.activity_log, cfg.observability.activity_log_verbose)
    return cfg


def can_write(path: Path) -> bool:
    """Whether the env file can be written here: it is written whole into its directory (a new
    file, then a rename)."""
    return os.access(path.parent, os.W_OK | os.X_OK)


def _can_write(path: Path, name: str) -> None:
    """Refused before the password is asked when the file cannot be written, so that nobody types
    it twice for nothing."""
    if can_write(path):
        return
    why = "the directory is not there" if not path.parent.is_dir() else "permission denied"
    raise ConfigError(f"cannot write the environment file {path}: {why}", why="nothing was asked or written",
                      action="it is root's file: run it through the dfr wrapper on the replicator host",
                      commands=(set_password_command(name),))


def owner_text(path: Path) -> str:
    """``root:dfr 0640``: as ls shows them."""
    info = path.stat()
    try:
        user = pwd.getpwuid(info.st_uid).pw_name
    except KeyError:
        user = str(info.st_uid)
    try:
        group = grp.getgrgid(info.st_gid).gr_name
    except KeyError:
        group = str(info.st_gid)
    return f"{user}:{group} {stat.S_IMODE(info.st_mode):04o}"


_owner = owner_text


def has_value(path: Path, name: str) -> bool:
    """Whether the env file sets ``name`` already (its value is never read out)."""
    try:
        return name in envfile.parse(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ConfigError):
        return False


def next_step(phase: systemd.Phase, *, existing: Optional[str] = None) -> tuple[str, tuple[Command, ...]]:
    """What to do once it is written, by the unit's phase (S29): ``dfr start`` once replication has
    started, said as ``runnable.after_config_change`` says it (CFG-SET-3). ``existing``
    (target.existing): no cut over day is named (NC-33)."""
    if phase == "never":
        return ("replication uses it when it starts" if existing else
                "replication uses it when it starts, on the cut over day"), ()
    if phase == "active":
        return "restart replication to apply it", (dfr("start"),)
    return "start replication to apply it", (dfr("start"),)


def _preview(path: Path, name: str, cfg: Any) -> str:
    whose = _names(cfg).get(name) if cfg is not None else None
    if cfg is None:
        what = "whose it is cannot be told: the configuration does not load"
    else:
        what = f"{whose} password_env" if whose else "not a password_env of the configuration"
    how = "it replaces the one there" if has_value(path, name) else "a new variable there"
    return f"would change {path}: {name} ({what}; {how})"


def service_reads(name: str, service: str = HOST_CONFIG, environ: Optional[dict[str, str]] = None) -> Optional[str]:
    """Whose password the service's configuration reads from ``name`` (``the replicator's``), or
    None when it reads none from it or is not there. A configuration that does not load is read as
    text: a word ``name`` in config.yaml or a drop-in counts (it errs toward refusing)."""
    from ..config import load_config
    from ..config.layers import drop_in_dir

    path = Path(service)
    if not path.exists():
        return None
    environ = dict(os.environ if environ is None else environ)
    try:
        envfile.load(environ)
        return _names(load_config(str(path), environ=environ)).get(name)
    except Exception:  # noqa: BLE001 - it errs toward refusing below
        pass
    word = re.compile(rf"(?<![A-Za-z0-9_]){re.escape(name)}(?![A-Za-z0-9_])")
    folder = drop_in_dir(path)
    files = [path, *(sorted(folder.glob("*.yaml")) if folder.is_dir() else [])]
    for file in files:
        try:
            if word.search(file.read_text(encoding="utf-8", errors="replace")):
                return "a password"
        except OSError:
            continue
    return None


def _shared_refusal(name: str, config_path: str, service: str, whose: str, cfg: Any) -> ConfigError:
    """The refusal of a variable that the service's configuration reads too, for another file (a
    rehearsal's: the review of batch D, D-SAFE-1): written, it would change the password the
    service logs in with, at its next start. The way out is a variable of this file's own."""
    from .. import runnable
    from .configure_cmd import rehearsal_variable

    stem = Path(config_path).stem
    own = rehearsal_variable(name, stem) if runnable.context_name(stem) else f"{name}_REHEARSAL"
    key = {"the admin user's": "admin_credentials", "the replicator's": "credentials"}.get(
        _names(cfg).get(name, "") if cfg is not None else "")
    commands: tuple[Command, ...] = ((config_set(f"target.{key}.password_env={own}"),) if key else ())
    commands += (set_password_command(own),)
    return ConfigError(f"{name} is the service's password variable too: written for {config_path}, it would "
                       "change the password the service logs in with",
                       why=f"{service} reads it ({whose} password_env), from the same environment file",
                       action="give this file a variable of its own, then write that one", commands=commands)


def run_password_set(name: str, *, config_path: str, env_path: str, out: TextIO, err: TextIO, stdin: TextIO,
                     getpass: Callable[..., str] = _getpass.getpass,
                     read_unit: Callable[[], Optional[UnitState]] = systemd.read_unit, color: bool = False,
                     service: str = HOST_CONFIG) -> int:
    """Say what would change, ask for the password of ``name`` twice, write it into ``env_path``,
    and say what to do next. Enter at the first question: nothing changed, exit 0. ``color``: the
    end screen's marks, labels and commands painted (the review of 2026-12-08).

    For a file other than the service's (``service``: a rehearsal's, ``dfr --config NAME``), a
    ``name`` the service's configuration reads too is refused before anything is asked (the review
    of batch D, D-SAFE-1): both read the one environment file, and the service would log in with
    the other target's password at its next start (``_shared_refusal``)."""
    if not _NAME.fullmatch(name) or name.startswith("DFR__"):
        raise ConfigError(f"{name!r} cannot hold a password",
                          why="a variable name is letters, digits and _, not starting with a digit; DFR__ names "
                              "set configuration values")
    if not _isatty(stdin):
        raise ConfigError("config set-password reads the password from a terminal: it never takes one from an "
                          "argument or a pipe",
                          action="run it in a terminal on the replicator host, through the dfr wrapper",
                          commands=(set_password_command(name),))
    path = Path(env_path)
    _can_write(path, name)
    cfg = _load(config_path)
    if os.path.abspath(config_path) != os.path.abspath(service):
        whose = service_reads(name, service)
        if whose is not None:
            raise _shared_refusal(name, config_path, service, whose, cfg)
    # One blank line between the preview and the question (V2-04 of the 2026-12-09 visual style v2).
    out.write("\n".join(prose_lines(_preview(path, name, cfg), indent=0, hang=0, width=WIDTH)) + "\n\n")
    out.flush()
    password = ask_password(name, getpass=getpass, err=err)
    if password is None:
        out.write(NOTHING_TYPED + "\n")
        return ExitCode.OK
    prompt.going()                      # from here a Ctrl-C may have changed something
    written = envfile.set_value(path, name, password)
    activity.note(f"set {name} in {written}")
    checks: list[Check] = []
    if cfg is not None and name not in _names(cfg):
        names = ", ".join(sorted(_names(cfg))) or "none"
        checks.append(Check("warn", "configuration", f"the configuration does not read {name} (its password_env: "
                                                     f"{names})", "to have the replicator use it",
                            (config_set(f"target.credentials.password_env={name}"),), "password_unused"))
    note, commands = next_step(systemd.phase(read_unit(), activity.last("run")),
                               existing=getattr(getattr(cfg, "target", None), "existing", None))
    report = Report(command="config set-password", config=config_path, checks=checks,
                    verdict=f"password written: {name} in {written}\n({owner_text(written)})", next_note=note,
                    next=commands,
                    verbose_option=False, json_option=False)
    out.write(render_text(report, title=False, more=False, width=WIDTH, color=color) + "\n")
    return ExitCode.OK


__all__ = ["ATTEMPTS", "NOTHING_TYPED", "ask_password", "can_write", "has_value", "next_step", "owner_text",
           "run_password_set", "service_reads"]
