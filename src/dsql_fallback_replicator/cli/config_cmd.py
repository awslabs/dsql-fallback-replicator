# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr config`` (S18) and ``dfr config set`` (S17, §7.2).

``dfr config`` only reads, as the service user (the wrapper's ``as_dfr``): what the replicator
reads, the main file, its drop-ins in ``config.d`` and the env file's ``DFR__`` variables. It checks
and shows in one: by default the verdict and what needs a look (D34: a key of ``config.yaml`` that a
later layer replaces, where an edit of ``config.yaml`` would do nothing); ``--verbose`` adds every
value with the file and line that set it and what it replaced; ``KEY …`` and ``--changed`` show
those values under the verdict; ``--json`` holds the check's document and the values. ``--file
FILE`` (``-``: standard input, ``--label`` naming the file it came from, D33) checks a candidate
with the installed drop-ins over it, its owner and mode unjudged (the replicator never reads it from
there). It exits 0, or 2 when replication would not start with the configuration. A word with ``=``
is a change: refused with the ``dfr config set`` that makes it.

``dfr config set`` runs as root through the wrapper. ``KEY=VALUE``, ``KEY+=ITEM``, ``KEY-=ITEM``
and ``KEY=`` merge into ``config.d/90-local.yaml``; ``--by setup-clone`` replaces
``config.d/50-clone.yaml`` whole (only the keys dfr setup clone's host step writes). It shows what
would change, then asks (``Type yes to write it``; ``--yes`` for scripts; without a terminal the
preview, exit 2, S5), writes, and prints what changed, the command that undoes it (D24) and the
``next:`` that applies it (S29). It never loads the configuration before it runs, so that ``dfr
config`` can report a bad one.
"""

from __future__ import annotations

import dataclasses
import difflib
import io
import json
import math
import os
import re
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, TextIO

from .. import activity, envfile, systemd
from ..config import digest, paths
from ..config import write as config_write
from ..config.layers import (
    ACCESS_DROP_IN,
    CLONE_DROP_IN,
    DROP_IN_SUFFIX,
    LOCAL_DROP_IN,
    TOOL_DROP_INS,
    ConfigInvalid,
    ConfigMissing,
    ConfigSyntax,
    Layer,
    LoadedConfig,
    Origin,
    Problem,
    Replacement,
    drop_in_dir,
    load_layers,
)
from ..config.model import ReplicatorConfig, cutover_hint, cutover_refusal
from ..errors import ConfigError, ReplicatorError
from ..exit_codes import ExitCode
from ..host_state import alone
from ..runnable import (
    HOST_CONFIG,
    Command,
    Phase,
    after_config_change,
    config_set,
    config_unset,
    dfr,
    install_config_command,
    quote,
    run_commands,
    set_password_command,
    shown,
)
from ..source import retention
from . import surface
from .output import next_block as next_lines
from .output import Check, apart, cells, color_enabled, command_lines, count, prose_lines, when
from .prompt import GO, Ask, Gate, confirm_question, read_answer, through
from .report import Fact, Report, print_report, render_json, render_text
from .report import _item_lines as report_item_lines

VIEW = "config"
SET = "config set"
# The older names of the document's command, for callers that still use them.
CHECK = SHOW = VIEW
# How long a write waits for the target to say whether replication has started (best effort).
STARTED_TIMEOUT = 5.0
# The width of every line (S27).
WIDTH = 76
SETUP_CLONE = "setup-clone"
# The access script's record (batch F): config.d/50-access.yaml, replaced whole.
SETUP_ACCESS = "setup-access"
ACCESS_ONLY = "target.access is the access script's record: only ./dfr-run access writes it"
# What a missing label stands for: a candidate on standard input from a caller other than the wrapper.
STDIN_LABEL = Path("(standard input)")
# dfr config's next: when nothing needs a look (G03-config-ok): bare dfr names the host's step.
LEFT_TO_DO = "see what is left to do"
# The service's configuration not there yet, in bare dfr's words (G01-dfr-not-configured).
NOT_WRITTEN = "not yet: the configuration is not written"
WRITE_IT = "write the configuration"
SET_WORD = "yes"
# The one question form (conventions §4): Type yes to write it (Enter cancels).
SET_QUESTION = confirm_question(SET_WORD, "write it")
CUTOVER_KEY = "baseline.cutover_at"
# How long a write waits for Kinesis to say when the stream was created (best effort: no answer,
# no item; init and check judge it again).
STREAM_TIMEOUT = 5.0


def run_config(action: str, *, config_path: str, file: Optional[str], label: Optional[str], keys: Sequence[str],
               assignments: Sequence[str], changed: bool, as_json: bool, by: Optional[str],
               environ: Mapping[str, str], out: TextIO, err: TextIO, stdin: TextIO, verbose: bool = False,
               gate: Gate = GO, if_set: bool = False, no_color: bool = False,
               stream: Optional[Callable[[ReplicatorConfig], Optional[datetime]]] = None) -> int:
    """One ``dfr config`` action; returns its exit code (errors are raised, for main to print).

    ``view`` (``dfr config``, its aliases ``config check`` and ``config show``) and ``set``
    (``KEY=V``, ``KEY+=I``, ``KEY-=I``, ``KEY=``; its aliases add, remove and unset, which gives
    ``if_set``: a key 90-local.yaml does not set is a note, exit 0). ``gate``: set's question.
    ``no_color``: ``--no-color`` (the view's color is the output's otherwise, NO_COLOR aside).
    ``stream``: when the Kinesis stream was created, for set's cut over item (``change``)."""
    if action in ("check", "show"):
        action = "view"
    if action not in ("view", "set"):
        raise ValueError(f"no config action {action!r}")
    if action == "view":
        _refuse_changes(keys)
    env = dict(environ)
    try:
        envfile.load(env)               # the env file's DFR__ variables, as the replicator gets them from systemd
    except ConfigError as exc:
        if action != "view":
            raise
        # dfr config reports what replication would not start with, the env file it cannot read too.
        report = _error_report(exc, config=config_path)
        return _print(report, None, out, keys=keys, changed=changed, as_json=as_json, verbose=verbose,
                      color=color_enabled(out, environ=environ, no_color=no_color))
    if action == "view":
        return view(config_path, file=file, label=label, keys=keys, changed=changed, environ=env, stdin=stdin,
                    out=out, as_json=as_json, verbose=verbose,
                    color=color_enabled(out, environ=environ, no_color=no_color))
    return change(config_path=config_path, assignments=assignments, by=by, environ=env, out=out, gate=gate,
                  if_set=if_set, stream=stream)


def _refuse_changes(keys: Sequence[str]) -> None:
    """S18: ``dfr config KEY=VALUE`` is a change typed without ``set``: refused with the command
    that makes it."""
    changes = [key for key in keys if "=" in key]
    if not changes:
        return
    what = " ".join(changes)
    raise ConfigError(f"dfr config only shows values: {what} {'is a change' if len(changes) == 1 else 'are changes'}",
                      action="to make it", commands=(config_set(*changes),))


# --------------------------------------------------------------------------- shared helpers

def _configure_activity(cfg: ReplicatorConfig) -> None:
    """The activity log the configuration names: main writes this command's line there."""
    activity.configure(cfg.observability.activity_log, cfg.observability.activity_log_verbose)


def value_text(value: Any) -> str:
    """A value as dfr config prints it: ``null``, ``true``, ``8``, ``[app.audit, app.tmp]``, ``{}``."""
    if isinstance(value, list):
        return "[" + ", ".join(value_text(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{" + ", ".join(f"{k}: {value_text(v)}" for k, v in value.items()) + "}"
    return config_write.value_text(value)


def _when(written_at: Optional[str], now: Optional[datetime] = None) -> Optional[str]:
    """``2026-12-01T05:02:11Z`` -> ``on 2026-12-01 05:02 UTC``, or ``at 05:02 UTC`` today
    (``output.when``, STYLE rule 4 of the 2026-12-07 output review); as written when it does not
    read."""
    if not written_at:
        return None
    try:
        moment = datetime.fromisoformat(written_at.replace("Z", "+00:00"))
    except ValueError:
        return f"on {written_at}"
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    stamp = when(moment, now or datetime.now(timezone.utc), ago=False)
    return f"{'on' if '-' in stamp else 'at'} {stamp}"


def _file_json(layer: Layer, base: Path) -> dict[str, Any]:
    return {"file": layer.label(base), "written_by": layer.written_by, "written_at": layer.written_at,
            "written_as": layer.written_as}


def _written(layer: Layer) -> str:
    """``written by dfr setup clone on 2026-12-01 05:02 UTC``, or "" for a file the tool did not write."""
    if not layer.written_by:
        return ""
    moment = _when(layer.written_at)
    return f"written by {layer.written_by}" + (f" {moment}" if moment else "")


def _count(drop_ins: Sequence[Layer]) -> str:
    return count(len(drop_ins), "drop-in")


def _drop_ins_text(drop_ins: Sequence[Layer], base: Path) -> str:
    """``1 drop-in (config.d/50-clone.yaml, written by dfr setup clone on …)``."""
    named = []
    for layer in drop_ins:
        written = _written(layer)
        named.append(layer.label(base) + (f", {written}" if written else ""))
    return f"{_count(drop_ins)} ({'; '.join(named)})"


def _relative(path: Path, base: Path) -> str:
    return path.relative_to(base).as_posix() if path.is_relative_to(base) else str(path)


# --------------------------------------------------------------------------- dfr config: the report

def check(config_path: str, *, file: Optional[str], label: Optional[str], environ: Mapping[str, str], stdin: TextIO,
          out: TextIO, as_json: bool = False, verbose: bool = False, color: bool = False) -> int:
    """``dfr config [--file FILE]``: the report alone (no value asked for); its exit code."""
    return view(config_path, file=file, label=label, keys=(), changed=False, environ=environ, stdin=stdin, out=out,
                as_json=as_json, verbose=verbose, color=color)


def view(config_path: str, *, file: Optional[str], label: Optional[str], keys: Sequence[str], changed: bool,
         environ: Mapping[str, str], stdin: TextIO, out: TextIO, as_json: bool = False, verbose: bool = False,
         color: bool = False) -> int:
    """``dfr config [KEY …] [--changed] [--verbose] [--json] [--file FILE]``: the report, then the
    values asked for; its exit code (0, or 2: replication would not start with it). A key no setting
    has is refused (ConfigError, with the closest one)."""
    report, loaded = _report(config_path, file=file, label=label, environ=environ, stdin=stdin)
    return _print(report, loaded, out, keys=keys, changed=changed, as_json=as_json, verbose=verbose, color=color)


def check_report(config_path: str, *, file: Optional[str], label: Optional[str], environ: Mapping[str, str],
                 stdin: TextIO) -> Report:
    """The report of ``dfr config``: the installed configuration, or a candidate (``file``) with
    the installed drop-ins over it."""
    return _report(config_path, file=file, label=label, environ=environ, stdin=stdin)[0]


def candidate_report(config_path: str, text: str, *, environ: Mapping[str, str]) -> Report:
    """``text`` checked as ``dfr config --file`` checks a candidate for ``config_path`` (dfr
    configure, before it installs it): the installed drop-ins over it, its modes unjudged."""
    return _checked(config_path, text, Path(config_path).absolute(), environ=environ)[0]


def _report(config_path: str, *, file: Optional[str], label: Optional[str], environ: Mapping[str, str],
            stdin: TextIO) -> tuple[Report, Optional[LoadedConfig]]:
    text, candidate = _candidate(file, label, stdin)
    return _checked(config_path, text, candidate, environ=environ)


def _checked(config_path: str, text: Optional[str], candidate: Optional[Path], *, environ: Mapping[str, str]
             ) -> tuple[Report, Optional[LoadedConfig]]:
    shown = str(candidate) if candidate is not None else config_path
    base = Path(config_path).parent
    try:
        loaded = load_layers(config_path, environ=environ, main_text=text, main_label=candidate)
    except ConfigInvalid as exc:
        return _more(_invalid_report(exc, config=shown, base=base, main=Path(config_path).absolute(),
                                     candidate=candidate), candidate), None
    except ConfigError as exc:
        return _more(_error_report(exc, config=shown, base=base, candidate=candidate), candidate), None
    _configure_activity(loaded.config)
    return _ok_report(loaded, config_path=config_path, config=shown, candidate=candidate), loaded


def _more(report: Report, candidate: Optional[Path]) -> Report:
    """The More line of a configuration that does not load (R9) names what was checked: ``dfr
    config --verbose --file FILE`` for a candidate, where ``dfr config --verbose`` would check the
    installed configuration. None for the text of ``--file -``, which is read once, nor for a
    candidate whose line would pass 76 columns (the More line is never wrapped; the item's own
    command names the file)."""
    if candidate is None:
        return report
    more = dfr("config", "--verbose", "--file", str(candidate))
    if candidate == STDIN_LABEL or len(f"More: {more.text}") > WIDTH:
        return dataclasses.replace(report, verbose_option=False)
    return dataclasses.replace(report, more_command=more)


def _candidate(file: Optional[str], label: Optional[str], stdin: TextIO) -> tuple[Optional[str], Optional[Path]]:
    """The candidate's text and the path it stands for; (None, None) for the installed configuration."""
    if file is None:
        return None, None
    if file == "-":
        return read_answer(stdin, whole=True), Path(label) if label else STDIN_LABEL
    path = Path(file).expanduser().absolute()
    try:
        return path.read_text(encoding="utf-8"), path
    except OSError as exc:
        raise ConfigError(f"cannot read {path}", why=envfile.os_why(exc)) from None
    except UnicodeDecodeError:
        raise ConfigError(f"{path} is not UTF-8 text") from None


def _origins_text(origins: Sequence[Origin], base: Path) -> str:
    labels = list(dict.fromkeys(origin.label(base) for origin in origins))
    return f" ({', '.join(labels)})" if labels else ""


def _problem_remedy(problem: Problem, *, base: Path, main: Path, candidate: Optional[Path]
                    ) -> tuple[Optional[str], tuple[Command, ...]]:
    """What fixes one problem: an edit of the file that sets the key (the main file when none does,
    a required key left out). dfr config set cannot do it: it loads the configuration first, and
    an invalid one does not load."""
    env = next((o for o in problem.origins if o.kind == "environment" and o.file is not None), None)
    if env is not None:
        return (f"the variable {env.name} in {env.file} (line {env.line}) sets it; change that line",
                (Command(f"sudoedit {quote(str(env.file))}"),))
    files = list(dict.fromkeys(o.file for o in problem.origins if o.kind == "file" and o.file is not None))
    if not files:
        other = next((o for o in problem.origins if o.kind in ("environment", "set")), None)
        if other is not None:
            return f"{other.label(base)} sets it: change it there", ()
        files = [candidate if candidate is not None else main]
    names = " and ".join(Origin("file", file).label(base) for file in files)
    if all(file.parent.name.endswith(DROP_IN_SUFFIX) and file.name in TOOL_DROP_INS for file in files):
        note = f"take it out of {names} (the tool cannot write to a configuration that does not load)"
    else:
        note = f"change it in {names}"
    commands = [Command(f"sudoedit {quote(str(file))}") for file in files if file != candidate]
    if candidate is not None and candidate in files and candidate != STDIN_LABEL:
        note += ", then check it again"
        commands.append(dfr("config", "--file", str(candidate)))
    return note, tuple(commands)


def _invalid_report(exc: ConfigInvalid, *, config: str, base: Path, main: Path, candidate: Optional[Path]) -> Report:
    checks = []
    for problem in exc.problems:
        action, commands = _problem_remedy(problem, base=base, main=main, candidate=candidate)
        checks.append(Check("fail", problem.dotted, problem.message + _origins_text(problem.origins, base), action,
                            commands, "config_invalid"))
    verdict = f"config invalid: {count(len(checks), 'problem')}; replication would not start with it"
    return Report(command=VIEW, config=config, checks=checks, verdict=verdict, subject="config",
                  next_note="every setting, explained", next=(dfr("configure", "--example"),),
                  exit_code=int(ExitCode.CONFIG_ERROR), data={"files": []})


@dataclass
class _NotThere(Report):
    """The report of a host without its configuration (``ConfigMissing.host``): the screen is the
    verdict, ``no configuration yet: <path> is not there``, and the next step, as dfr alone says it;
    the failed item stays in --json, whose schema does not change (the 2026-12-07 output review,
    finding CFG-1, STYLE rule 1)."""


def _syntax_remedy(exc: ConfigSyntax, *, base: Optional[Path], candidate: Optional[Path]
                   ) -> tuple[str, tuple[Command, ...]]:
    """What fixes a file that is not YAML, as an invalid key's item says it (``_problem_remedy``):
    an installed file (the main file, a drop-in) is edited with sudoedit; the candidate of ``--file
    FILE`` is the person's own file, so the note says where and the command checks it again, and
    the text of ``--file -`` has no file to edit or check, so it gets no command (the 2026-12-07
    output review, finding E11: never ``sudoedit "(standard input)"``, which would make a file of
    root's of that name)."""
    name = Origin("file", exc.path).label(base)
    if candidate is not None and exc.path == candidate:
        if candidate == STDIN_LABEL:
            return f"change it in {name}", ()
        return f"change it in {name}, then check it again", (dfr("config", "--file", str(candidate)),)
    return f"change it in {name}", (Command(f"sudoedit {quote(str(exc.path))}"),)


def _error_report(exc: ConfigError, *, config: str, base: Optional[Path] = None,
                  candidate: Optional[Path] = None) -> Report:
    """A configuration that does not load at all (no file, not YAML, a file the replicator cannot
    read): one item with the error's note and commands. A file that is not YAML: the item says where
    (``line 3, column 38: …``, the snippet with --verbose) and the edit of that file
    (``_syntax_remedy``), as an invalid key's item does (E11). The service's file not there yet:
    ``_NotThere``."""
    note = exc.action.rstrip().removesuffix(":") if exc.action else None
    if isinstance(exc, ConfigSyntax):
        item = Check("fail", "configuration", exc.why or exc.where,
                     *_syntax_remedy(exc, base=base, candidate=candidate), kind=exc.kind)
    else:
        item = Check("fail", "configuration", exc.why or "replication would not start with it", note, exc.commands,
                     kind=exc.kind)
    if isinstance(exc, ConfigMissing) and exc.host:
        return _NotThere(command=VIEW, config=config, checks=[item], verdict=exc.what, subject="config",
                         next_note=note, next=exc.commands, exit_code=int(exc.exit_code), data={"files": []})
    return Report(command=VIEW, config=config, checks=[item], verdict=f"config invalid: {exc.what}",
                  subject="config", exit_code=int(exc.exit_code), data={"files": []})


def _resolves(dotted: str) -> bool:
    try:
        paths.resolve(dotted)
    except ConfigError:
        return False
    return True


# A row's text after its "  ! " (conventions §2: one line each).
ROW_ROOM = WIDTH - 4
# A dotted key after a space (not a file name: one followed by ":", "/" or "." is left whole).
_LATER_KEY = re.compile(r"(?<=\s)(?:[a-z_]+\.)+(?!ya?ml\b|json\b)([a-z_]+)(?=[\s,;)]|$)")


def _fitting_row(forms: Sequence[str]) -> str:
    """The first of ``forms`` (longest first) that fits one row; past them, the last cut at a word
    with ``…`` (the whole text is the record's and --verbose's)."""
    for form in forms:
        if cells(form) <= ROW_ROOM:
            return form
    last = forms[-1]
    return last[:ROW_ROOM - 1].rsplit(" ", 1)[0] + "…"


def _first_clause(text: str) -> str:
    """The row a default screen prints for a text, on one line: up to its first ``: `` or ``; ``,
    else up to its first parenthesis or comma; a dotted key after the first named by its last part
    when that is what fits (``rollback.drill_reminder_days is the old name of
    dry_run_reminder_days``)."""
    ends = [index for index in (text.find(": "), text.find("; ")) if index > 0]
    first = text[:min(ends)] if ends else text
    forms = [first, *(first[:index] for index in (first.find(" ("), first.find(", ")) if index > 0)]
    shorter = [_LATER_KEY.sub(lambda m: m.group(1), form) for form in forms]
    return _fitting_row(list(dict.fromkeys(item for pair in zip(forms, shorter) for item in pair)))


def _warning_item(text: str) -> Check:
    """One of ``ReplicatorConfig.warnings()``: its key as the label when it starts with one. The
    default screen's row is its first clause (``target.credentials.secret_arn has no -XXXXXX
    suffix``); the record and --verbose keep the whole text."""
    first, _, rest = text.partition(" ")
    if "." in first and rest:
        return Check("warn", first, rest, code="config_warning", short=_first_clause(text))
    return Check("warn", "warning", text, code="config_warning", short=_first_clause(text))


def _replaced_item(found: Replacement, loaded: LoadedConfig) -> Check:
    """A key of config.yaml a later layer replaces (OP12): a note for the clone's values, which
    replace it on purpose; otherwise a look, because an edit of config.yaml there does nothing."""
    base = loaded.base
    main = loaded.layers[0]
    line = main.origin(paths.split(found.dotted)).label(base)
    winner = found.winner.label(base)
    if found.kind == "clone":
        return Check("info", "clone", f"{found.dotted} ({line}) is the clone's value from {winner}", verbose=True)
    mode = switched(found, loaded)
    if mode is not None:
        return Check("info", found.dotted, f"{line} sets {value_text(found.value)}; {winner}: {mode}", verbose=True,
                     code="config_replaced")
    detail = (f"{line} sets {value_text(found.value)}; {winner} sets {value_text(found.effective)} and comes "
              "later")
    kind = "list" if isinstance(found.value, list) else "value"
    action: Optional[str]
    commands: tuple[Command, ...] = ()
    # The default screen's row and next: (conventions §2 and §3): the key and what replaces it, and
    # the step that lets config.yaml's value apply; the record and --verbose keep the item whole.
    label: Optional[str] = None
    if found.kind == "local":
        action = f"to let config.yaml's {kind} apply again, take it out of {LOCAL_DROP_IN}"
        label = f"take {found.dotted} out of {LOCAL_DROP_IN}"
        if _resolves(found.dotted):
            commands = (config_unset(found.dotted),)
    elif found.kind == "operator" and found.winner.file is not None:
        action = f"{found.winner.file.name} sets it, so an edit of config.yaml does nothing here"
        label = f"change it in {found.winner.file.name}"
        commands = (Command(f"sudoedit {quote(str(found.winner.file))}"),)
    elif found.kind == "environment" and found.winner.file is not None:
        action = (f"the variable {found.winner.name} in {found.winner.file} (line {found.winner.line}) replaces it; "
                  "take that line out to let config.yaml's value apply")
        label = f"take {found.winner.name} out of the env file"
        commands = (Command(f"sudoedit {quote(str(found.winner.file))}"),)
    elif found.kind == "environment":
        action = f"the variable {found.winner.name} of this shell replaces it"
    else:
        action = f"{found.winner.name or '--set'} on the command line replaces it"
    return Check("warn", found.dotted, detail, action, commands, "config_replaced",
                 short=_fitting_row([f"{found.dotted}: {winner} replaces {line}",
                                     f"{found.dotted}: {winner.rsplit('/', 1)[-1]} replaces {line}",
                                     f"{found.dotted}: {winner.rsplit('/', 1)[-1]} replaces it",
                                     f"{found.dotted} is replaced"]),
                 step=(label, commands) if label is not None and commands else None)


def _files(loaded: LoadedConfig, candidate: Optional[Path], *, long: bool) -> str:
    """``config.yaml and 1 drop-in (config.d/50-clone.yaml, written by …)``; ``long`` False: the
    count alone, for the screens that show values."""
    base, drop_ins = loaded.base, loaded.drop_ins()
    main = str(candidate) if candidate is not None else loaded.layers[0].label(base)
    named = _drop_ins_text(drop_ins, base) if long else _count(drop_ins)
    if candidate is not None:
        return f"{main} and {named} installed" if drop_ins else f"{main} (no drop-in installed yet)"
    return f"{main} and {named}" if drop_ins else f"{main} (no drop-ins)"


def _files_line(loaded: LoadedConfig, candidate: Optional[Path]) -> str:
    """Line 1 of a configuration that loads with nothing to look at, on the screen (G03-config-ok):
    the drop-ins by file name only (``config OK: config.yaml and 1 drop-in (50-clone.yaml)``), the
    count alone past 76 columns; who wrote each and when are the record's (``facts``). The JSON's
    verdict keeps its words (``_files(long=True)``)."""
    base, drop_ins = loaded.base, loaded.drop_ins()
    main = str(candidate) if candidate is not None else loaded.layers[0].label(base)
    counted = _count(drop_ins)
    named = f"{counted} ({', '.join(layer.path.name for layer in drop_ins)})"
    if candidate is not None:
        # A candidate's path may be long: its name alone, last (line 1 never wraps).
        forms = [form for name in (main, candidate.name) for form in (
            [f"{name} and {named} installed", f"{name} and {counted} installed"] if drop_ins else
            [f"{name} (no drop-in installed yet)"])]
    else:
        forms = [f"{main} and {named}", f"{main} and {counted}"] if drop_ins else [f"{main} (no drop-ins)"]
    lines = [f"config OK: {form}" for form in forms]
    return next((line for line in lines if cells(line) <= WIDTH), lines[-1])


def _ok_report(loaded: LoadedConfig, *, config_path: str, config: str, candidate: Optional[Path]) -> Report:
    cfg, base = loaded.config, loaded.base
    checks = [_warning_item(text) for text in cfg.warnings()]
    checks += [_replaced_item(found, loaded) for found in loaded.replaced()]
    checks.append(Check("ok", "values", "every value passes the replicator's start checks"))
    looks = sum(1 for item in checks if item.state == "warn")
    verdict = f"config OK: {count(looks, 'item')} {'needs' if looks == 1 else 'need'} a look" if looks else \
        f"config OK: {_files(loaded, candidate, long=True)}"
    facts = [Fact("files", " · ".join(layer.label(base) + (f" ({_written(layer)})" if _written(layer) else "")
                                     for layer in loaded.layers)),
             Fact("target", f"{cfg.target.host}:{cfg.target.effective_port}"),
             Fact("engine", cfg.target.engine),
             Fact("source", f"DSQL cluster {cfg.source.cluster_id}, Kinesis {cfg.source.kinesis_stream_arn}")]
    next_note: Optional[str] = None
    following: tuple[Command, ...] = ()
    if candidate is not None and str(candidate) != str(Path(config_path)):
        if candidate == STDIN_LABEL:
            next_note = f"install it as {config_path}, owner root, group dfr, mode 0640"
        else:
            next_note, following = "install it", (install_config_command(str(candidate), config_path),)
    return Report(command=VIEW, config=config, checks=checks, facts=facts, verdict=verdict, subject="config",
                  next_note=next_note, next=following, exit_code=int(ExitCode.OK),
                  state=None if looks else _files_line(loaded, candidate),
                  data={"files": [_file_json(layer, base) for layer in loaded.layers],
                        "candidate": candidate is not None})


# --------------------------------------------------------------------------- dfr config: the values

def _matches(dotted: str, keys: Sequence[str]) -> bool:
    return not keys or any(dotted == key or dotted.startswith(key + ".") for key in keys)


def _over(loaded: LoadedConfig, dotted: str) -> list[Origin]:
    """The origins a key's value replaced, its own and those of a list or section above it."""
    segments = paths.split(dotted)
    found: list[Origin] = []
    for depth in range(len(segments), 0, -1):
        found += [o for o in loaded.shadowed.get(segments[:depth], ()) if o not in found]
    return found


def value_lines(dotted: str, value: Any, origin: Origin, over: Sequence[Origin], base: Path) -> list[str]:
    """``  key = value   (origin, over origin)`` on one line when it fits; else the origin on a
    line of its own at indent 6, and the value too, at indent 4, when ``key = value`` does not fit."""
    where = origin.label(base) + (", over " + ", ".join(o.label(base) for o in over) if over else "")
    text = value_text(value)
    line = f"  {dotted} = {text}"
    tail = f"   ({where})"
    if len(line) + len(tail) <= WIDTH:
        return [line + tail]
    lines = [line] if len(line) <= WIDTH else [f"  {dotted} =", *prose_lines(text, indent=4, hang=4, width=WIDTH)]
    return [*lines, *prose_lines(f"({where})", indent=6, hang=6, width=WIDTH)]


def _rows(loaded: LoadedConfig, keys: Sequence[str], changed: bool) -> list[tuple[str, Any, Origin]]:
    """The values asked for; ConfigError for a key no setting has (with the closest one)."""
    every = loaded.values()
    for key in keys:
        if not any(_matches(dotted, [key]) for dotted, _, _ in every):
            raise _no_setting(key, loaded.config, keys, [dotted for dotted, _, _ in every])
    chosen = loaded.values(changed_only=True) if changed else every
    return [(d, v, o) for d, v, o in chosen if _matches(d, keys)]


# The words typed after dfr config that are no setting but an action: a change, for a word that
# starts with s as set does (difflib alone finds get 0.67 and reset 0.75 close to set, and get is a
# read), or a read (the 2026-12-07 output review, finding CFG-3).
_CHANGES = ("set", "set-password")
_READS = ("get", "read", "show", "view", "print", "list")


def _no_setting(key: str, cfg: ReplicatorConfig, keys: Sequence[str], every: Sequence[str]) -> ConfigError:
    """``dfr config KEY`` for a key no setting has: the closest key, the section's settings, or
    the action the word is close to: ``sett`` (``dfr config set "<key>=<value>"``, quoted, as
    every command with a placeholder is), ``set-pasword`` (``dfr config set-password`` with the
    configuration's password_env), or ``get`` (``dfr config`` with the other keys typed, which
    shows each value and where it is set); never the 304 lines of ``configure --example`` (the
    2026-12-07 output review, finding CFG-3)."""
    what = f"no setting is called {key}"
    if paths.closest(key) is not None:
        return paths.unknown(what, key)
    change = difflib.get_close_matches(key, _CHANGES, n=1, cutoff=0.6) if key.startswith("s") else []
    if change == ["set"]:
        return ConfigError(what, action="to change a value", commands=(dfr("config", "set", "<key>=<value>"),))
    if change:
        name = cfg.target.credentials.password_env or "DFR_TARGET_PASSWORD"
        return ConfigError(what, action="to store a password in the env file",
                           commands=(set_password_command(name),))
    if difflib.get_close_matches(key, _READS, n=1, cutoff=0.75):
        rest = [word for word in keys if word != key]
        known = bool(rest) and all(any(_matches(dotted, [word]) for dotted in every) for word in rest)
        return ConfigError(what, action="to see a value and where it is set",
                           commands=(dfr("config", *rest) if known else dfr("config", "<key>"),))
    return paths.unknown(what, key)


def _note_lines(notes: Sequence[str]) -> list[str]:
    """The notes of a write (``nothing changed: … (config.d/90-local.yaml:5)``) wrapped at 76, as
    the rest of the screen (the 2026-12-07 output review, finding CFG-SET-2)."""
    return [line for note in notes for line in prose_lines(note, indent=0, hang=0, width=WIDTH)]


def _print(report: Report, loaded: Optional[LoadedConfig], out: TextIO, *, keys: Sequence[str], changed: bool,
           as_json: bool, verbose: bool, color: bool) -> int:
    rows = _rows(loaded, keys, changed) if loaded is not None else []
    base = loaded.base if loaded is not None else Path(".")
    if as_json:
        document = render_json(report)
        document["files"] = [_file_json(layer, base) for layer in loaded.layers] if loaded is not None else []
        document["values"] = [{"key": d, "value": v, "origin": o.label(base), "default": o.kind == "default",
                               "over": [x.label(base) for x in _over(loaded, d)]}
                              for d, v, o in rows] if loaded is not None else []
        out.write(json.dumps(document, default=str, indent=2) + "\n")
        return report.exit_code
    lines: list[str] = []
    if loaded is not None and (keys or changed):
        # The values asked for, under the verdict: the looks of those keys only (no --file here).
        # Each look whole, its remedy under it: the values follow, so no next: (a lookup).
        looks = [dataclasses.replace(item, short=None, step=None) for item in report.checks
                 if item.state == "warn" and (not keys or _matches(item.label, keys))]
        verdict = report.verdict if looks else f"config OK: {_files(loaded, None, long=False)}"
        asked = Report(command=report.command, config=report.config, checks=looks, verdict=verdict,
                       subject=report.subject)
        lines.append(render_text(asked, verbose=False, color=color, more=False, width=WIDTH))
        for dotted, value, origin in rows:
            lines += value_lines(dotted, value, origin, _over(loaded, dotted), base)
        if keys and not rows:
            lines.append(f"  {', '.join(keys)}: the default (no file sets it)")
        out.write("\n".join(lines) + "\n")
        return report.exit_code
    if isinstance(report, _NotThere):
        # Bare dfr's words for a host with no configuration (G01, G02); the JSON keeps the verdict.
        report = dataclasses.replace(report, checks=[], state=NOT_WRITTEN, next_label=WRITE_IT)
    if loaded is None:
        # A configuration that does not load: the screen, and its full rendering in the record.
        print_report(report, out, verbose=verbose, color=color, width=WIDTH)
        return report.exit_code
    # A configuration that loads (G03-config-ok): no More line; the full rendering, every value
    # with the file and line that set it, is --verbose's and the record's. The one next: is the
    # first look's step when one has it, else bare dfr's for the host (P3-3 of the guide: the
    # AWS resources).
    stepped = next((item for item in report.checks if item.state == "warn" and item.step is not None), None)
    # A candidate (--file) has its own next: (install it), or none when it is the installed file.
    own = bool(report.next or report.next_note) or stepped is not None or bool(report.data.get("candidate"))
    bare = Command(shown(alone(config_path_of(loaded)).text))
    following = [] if own else next_lines(LEFT_TO_DO, bare, color=color)
    plain = [] if own else next_lines(LEFT_TO_DO, bare)
    values = ["", "values (each with the file and line that set it):",
              *(line for dotted, value, origin in rows if not _unused(dotted, loaded.config)
                for line in value_lines(dotted, value, origin, _over(loaded, dotted), base))]
    activity.said(report.screen_line)
    full = "\n".join(apart([render_text(report, verbose=True, color=False, width=WIDTH), *values, *plain]))
    if verbose:
        screen = "\n".join(apart([render_text(report, verbose=True, color=color, width=WIDTH), *values, *following]))
        out.write(screen + "\n")
    else:
        screen = "\n".join(apart([render_text(report, verbose=False, color=color, width=WIDTH), *following]))
        activity.show(out, screen + "\n", full=full + "\n")
    return report.exit_code


def _unused(dotted: str, cfg: ReplicatorConfig) -> bool:
    """A value the target's engine never reads, left out of the listing: target.database for
    aurora-mysql (``postgres (default)`` read as a wrong setting: retest P12). ``dfr config
    target.database`` and --json still show it."""
    return dotted == "target.database" and cfg.target.engine == "aurora-mysql"


def config_path_of(loaded: LoadedConfig) -> str:
    """The main file a loaded configuration was read from (its candidate's installed path)."""
    return str(loaded.inputs.path if loaded.inputs is not None else loaded.path)


def show(config_path: str, *, keys: Sequence[str], changed: bool, environ: Mapping[str, str], out: TextIO,
         as_json: bool = False) -> int:
    """``dfr config KEY … [--changed]``: the verdict, then those values (every value: ``--verbose``)."""
    return view(config_path, file=None, label=None, keys=keys, changed=changed, environ=environ,
                stdin=io.StringIO(), out=out, as_json=as_json)


# --------------------------------------------------------------------------- dfr config set

def _is_root() -> bool:
    return os.geteuid() == 0


def _may_write(config_path: Path) -> bool:
    """Root may (the wrapper runs the writes so); another user only where the files are its own
    (a rehearsal's configuration in a home directory)."""
    if _is_root():
        return True
    directory = drop_in_dir(config_path)
    return os.access(directory if directory.is_dir() else config_path.parent, os.W_OK)


def unit_phase() -> Phase:
    """The service's phase (active, stopped or never started): what the next: names."""
    return systemd.phase(systemd.read_unit(), activity.last("run"))


def replication_started(cfg: ReplicatorConfig, environ: Mapping[str, str], *,
                        timeout: float = STARTED_TIMEOUT) -> Optional[bool]:
    """Whether replication has started, from the target (INIT_KEY's own test); None when it does
    not answer within ``timeout`` or cannot say (no ``_dfr_meta`` yet, no credentials)."""
    found: dict[str, bool] = {}

    def probe() -> None:
        try:
            from ..meta import init_record
            from ..target.connect import open_target
            from ..target.credentials import CredentialResolver

            db = open_target(cfg.target, cfg.target.credentials, resolver=CredentialResolver(environ=environ),
                             region=cfg.source.effective_region, network_timeout=timeout)
            try:
                found["started"] = init_record.replication_started(db)
            finally:
                db.close()
        except Exception:  # noqa: BLE001 - best effort: the phase answers instead
            pass

    worker = threading.Thread(target=probe, name="dfr-config-started", daemon=True)
    worker.start()
    worker.join(timeout)
    return found.get("started")


def _started(cfg: ReplicatorConfig, environ: Mapping[str, str], phase: Phase,
             probe: Callable[..., Optional[bool]]) -> bool:
    """The target's answer when it gives one in time; otherwise from the phase (a unit that is
    stopped or active has run: count it as started)."""
    answer = probe(cfg, environ)
    return answer if answer is not None else phase != "never"


def next_block(changes: Sequence[config_write.Change], cfg: ReplicatorConfig, environ: Mapping[str, str], *,
               phase: Optional[Phase] = None,
               probe: Optional[Callable[..., Optional[bool]]] = None) -> tuple[str, tuple[Command, ...]]:
    """The note and the one command that applies ``changes`` (S29): ``dfr start`` once
    replication has started (it joins init when init checks the key), ``dfr check`` before."""
    moved = [change.dotted for change in changes if change.before != change.after]
    if not moved:
        return "the values in effect are the same: nothing to apply", ()
    phase = unit_phase() if phase is None else phase
    init_section = digest.touches_init(moved)
    started = _started(cfg, environ, phase, probe or replication_started) if init_section else phase != "never"
    if cfg.target.existing:
        return after_config_change(init_section=init_section, phase=phase, started=started,
                                   existing=cfg.target.existing)
    return after_config_change(init_section=init_section, phase=phase, started=started)


# The keys the host's base policy is written from (setup_cmd.replicator_policy): the preparation
# script wrote the policy with the values it saw, so a change of one needs that script again.
PREPARATION_KEYS = {
    "observability.sns_topic_arn": "it lets this host publish to the topic",
    "source.kinesis_stream_arn": "it lets this host read the stream",
    "source.cluster_id": "it lets this host read the DSQL cluster",
    "observability.cloudwatch_namespace": "it lets this host write the metrics",
}


def preparation_block(changes: Sequence[config_write.Change], config: Optional[str] = None,
                      cfg: Optional[ReplicatorConfig] = None) -> Optional[tuple[str, tuple[Command, ...]]]:
    """After a change of a key the host's policy names, the ``then:`` block that runs the
    preparation again in the admin shell (the 2026-12-07 output review, finding NS3: set alone, a
    new SNS topic reads as set while every publish is refused). It bends S29's one command for
    these keys only; None for the others. ``config``: the main file, whose stem names a
    rehearsal's script (``./dfr-run prepare-<stem>``, as ``runnable.run_command`` names it)."""
    moved = [change.dotted for change in changes if change.before != change.after]
    reasons = [why for key, why in PREPARATION_KEYS.items() if key in moved]
    if not reasons and cfg is not None and cfg.target.engine == "aurora-mysql" and any(
            change.dotted == "target.existing" and change.before is not None and change.after is None
            for change in changes):
        # A database that exists now no longer (batch F, NC-07): the clone's parameter group, which
        # the preparation makes only without target.existing, is the next preparation's.
        return "prepare again (it makes the clone's parameter group)", run_commands("prepare", config)
    if not reasons:
        return None
    # After the write: a name that cannot go into the admin shell's command (F1) drops the command
    # only, never the "changed in" screen (SAFE-1).
    return (f"run the preparation again: {'; '.join(reasons)} (runbook, Infrastructure)",
            run_commands("prepare", config))


# The keys the access script granted from (batch F, NC-07): the target's port (its ingress rule and
# the reach probe) and the secrets (its target policy names them). A change of one in existing
# mode needs the access script again; ``target.credentials.*`` is every key under it. (Not
# ``config_write.ACCESS_KEYS``, the record's keys that only the access script writes.)
ACCESS_AGAIN_KEYS = ("target.port", "target.credentials.*", "target.admin_credentials.*")
ACCESS_AGAIN_NOTE = "grant the access again (getting started, Grant access to an existing database)"


def _access_key(dotted: str) -> bool:
    return any(dotted == key or (key.endswith(".*") and (dotted == key[:-2] or dotted.startswith(key[:-1])))
               for key in ACCESS_AGAIN_KEYS)


def access_block(changes: Sequence[config_write.Change], config: Optional[str] = None,
                 cfg: Optional[ReplicatorConfig] = None) -> Optional[tuple[str, tuple[Command, ...]]]:
    """In existing mode, after a change of a key the access script granted from (``ACCESS_AGAIN_KEYS``):
    the ``then:`` block that runs the access script again in the admin shell; None otherwise.
    ``config``: the main file (a rehearsal's script is ``./dfr-run access-<stem>``)."""
    if cfg is None or not cfg.target.existing:
        return None
    if not any(_access_key(change.dotted) for change in changes if change.before != change.after):
        return None
    return ACCESS_AGAIN_NOTE, run_commands("access", config)


def _value(value: Any, origin: Origin, target: Path, base: Path) -> str:
    if value is None and origin.kind == "default":
        return "(none)"
    text = value_text(value)
    if origin.kind == "file" and origin.file == target:
        return text
    return f"{text} ({'default' if origin.kind == 'default' else origin.label(base)})"


def change_rows(changes: Sequence[config_write.Change], target: Path, base: Path, *,
                width: Optional[int] = None) -> list[str]:
    """``  key  before → after``, the keys in a column (``width``: the caller's, for a line of its
    own below them); a pair that does not fit goes on lines of its own."""
    lines: list[str] = []
    if width is None:
        width = min(40, max((len(change.dotted) for change in changes), default=0))
    for change in changes:
        before = _value(change.before, change.before_origin, target, base)
        after = _value(change.after, change.after_origin, target, base)
        lead = f"  {change.dotted:<{width}}  "
        if len(lead) + len(before) + len(after) + 3 <= WIDTH:
            lines.append(f"{lead}{before} → {after}")
            continue
        lines.append(f"  {change.dotted}")
        lines += _labelled("before: ", before)
        lines += _labelled("after:  ", after)
    return lines


def _labelled(label: str, text: str) -> list[str]:
    """``    before: value``, wrapped at 76; a first word too long for the label's line (an ARN)
    alone on the next line at indent 6 (S27: one word may stand alone longer)."""
    lead = "    " + label
    if len(lead) + len(text.split(" ", 1)[0]) > WIDTH:
        return [lead.rstrip(), *prose_lines(text, indent=6, hang=6, width=WIDTH)]
    return prose_lines(text, indent=0, hang=len(lead), width=WIDTH, lead=lead)


def change_lines(result: config_write.WriteResult, *, phase: Optional[Phase] = None,
                 probe: Optional[Callable[..., Optional[bool]]] = None,
                 environ: Optional[Mapping[str, str]] = None, undo_label: str = "to undo:",
                 written: Sequence[str] = (), color: bool = False, items: Sequence[Check] = ()) -> list[str]:
    """What a write prints: the file, each change, the notes, ``items`` (a cut over time that is
    likely wrong, ``cutover_items``), ``written`` (configure's env line), ``to undo:`` and ``next:``
    (one blank line before it), each block of commands one to copy (bold with ``color``; R-A and
    R-D of the 2026-12-08 output batch)."""
    loaded = result.loaded
    base = loaded.base
    name = _relative(result.file, base)
    if result.backup is not None:
        lines = [f"changed in {name} (the previous one: {result.backup.name}):"]
    else:
        lines = [f"changed in {name} (a new file):"]
    lines += change_rows(result.changes, result.file, base)
    lines += _note_lines(result.notes)
    lines += _item_lines(items, color=color)
    lines += written
    lines += command_lines(None, result.inverse, here="host", label=undo_label, label_indent=0, color=color)
    note, commands = next_block(result.changes, loaded.config, environ or {}, phase=phase, probe=probe)
    main = loaded.inputs.path if loaded.inputs is not None else loaded.path
    access = access_block(result.changes, str(main), loaded.config)
    if access is not None:
        # The check passes only once the access is granted again: the access script first (F-UX-17).
        lines += command_lines(*access, here="host", label="next:", label_indent=0, color=color)
        lines += command_lines(note, commands, here="host", label="then:", label_indent=0, color=color)
    else:
        lines += command_lines(note, commands, here="host", label="next:", label_indent=0, color=color)
    preparation = preparation_block(result.changes, str(main), loaded.config)
    if preparation is not None:
        lines += command_lines(*preparation, here="host", label="then:", label_indent=0, color=color)
    return apart(lines)


def _refuse_clone_keys(edits: Sequence[config_write.Edit], arguments: Sequence[str]) -> None:
    other = [(edit, argument) for edit, argument in zip(edits, arguments) if edit.dotted not in config_write.CLONE_KEYS]
    if other:
        raise ConfigError(f"--by {SETUP_CLONE} sets only {', '.join(config_write.CLONE_KEYS)}",
                          why=f"not one of them: {', '.join(edit.dotted for edit, _ in other)}",
                          action=f"set the others into {LOCAL_DROP_IN}, without --by",
                          commands=(config_set(*(argument for _, argument in other)),))


def _refuse_access_keys(edits: Sequence[config_write.Edit], access: bool) -> None:
    """The access record both ways (NC-49): its keys only with ``--by setup-access``, and nothing
    else with it."""
    keys = set(config_write.ACCESS_KEYS)
    wrong = [edit.dotted for edit in edits if (edit.dotted in keys) != access
             or (not access and edit.dotted.startswith("target.access"))]
    if wrong:
        raise ConfigError(ACCESS_ONLY, why=f"not this command's: {', '.join(dict.fromkeys(wrong))}",
                          exit_code=ExitCode.CONFIG_ERROR)


def _refuse_another_database(edits: Sequence[config_write.Edit], cfg: ReplicatorConfig) -> None:
    """The record is of the configured database only (NC-49)."""
    for edit in edits:
        if edit.dotted == "target.access.database" and edit.op == "set" and edit.value != cfg.target.existing:
            existing = cfg.target.existing or "not set"
            raise ConfigError(f"target.access.database is {edit.value}, but target.existing is {existing}",
                              why="the access script records the access to the configured database only",
                              exit_code=ExitCode.CONFIG_ERROR)


def refuse_locked(changes: Sequence[config_write.Change], loaded: LoadedConfig, config_path: str,
                  state: Optional[Path]) -> None:
    """A change of target.existing, target.host or target.clone_of while what dfr added on a
    database that exists now is recorded (the target lock, NC-50): refused before anything is
    written or asked."""
    from ..host_state import LOCKED_KEYS, target_lock

    if not any(change.dotted in LOCKED_KEYS and change.before != change.after for change in changes):
        return
    locked = target_lock(loaded.config, loaded, config_path, state)
    if locked is not None:
        raise locked


def existing_assignments(cfg: ReplicatorConfig, label: str) -> list[str]:
    """What says that the target is a database that exists now (NC-41's command, batch F):
    ``target.existing=<label>``, with ``target.platform=rds`` for an instance's endpoint on
    platform aurora (NC-51), and ``baseline.mode=snapshot`` when the baseline in effect would fail
    the declared baseline's rule (NC-05)."""
    found = [f"target.existing={label}"]
    if cfg.target.platform == "aurora" and ".cluster-" not in cfg.target.host.lower():
        found.append("target.platform=rds")
    base = cfg.baseline
    if base.mode == "declared" and (base.start != "at-timestamp" or base.cutover_at is None):
        found.append("baseline.mode=snapshot")
    return found


def switched(found: Replacement, loaded: LoadedConfig) -> Optional[str]:
    """A ``local`` replacement dfr configure wrote on purpose when the target's mode changed
    (NC-54): with target.existing in effect, target.clone_of replaced by null and target.host,
    target.platform or baseline.*; the other way round (target.existing replaced by null in
    90-local.yaml, clone_of in effect) the same keys. The words of the verbose note, or None."""
    if found.kind != "local":
        return None
    target = loaded.config.target
    key = found.dotted
    mode_key = key in ("target.host", "target.platform") or key.startswith("baseline.")
    if target.existing is not None and (mode_key or (key == "target.clone_of" and found.effective is None)):
        return f"set by dfr configure (the target is {target.existing}, target.existing)"
    if target.clone_of is not None and (mode_key or key == "target.existing") and any(
            other.kind == "local" and other.dotted == "target.existing" and other.effective is None
            for other in loaded.replaced()):
        return f"set by dfr configure (the target is a clone of {target.clone_of}, target.clone_of)"
    return None


def _take_out_notes(edits: Sequence[config_write.Edit], shown: config_write.Preview) -> list[str]:
    """§7.2: what ``KEY=`` does to a key that takes a null, said before the question."""
    moved = {change.dotted for change in shown.changes}
    lines: list[str] = []
    for edit in edits:
        if edit.op == "unset" and edit.path.optional and edit.dotted in moved:
            lines += prose_lines(f"{edit.dotted}= takes it out of {LOCAL_DROP_IN} (the value below it applies "
                                 f"again); to set no value: {edit.dotted}=null", indent=2, hang=4, width=WIDTH)
    return lines


def preview_report(shown: config_write.Preview, loaded: LoadedConfig, *, config_path: str, verdict: str,
                   extra: Sequence[str] = ()) -> Report:
    """The question's preview: ``verdict`` (``would change config.d/90-local.yaml:``), then each
    change, the notes and ``extra``."""
    rows = change_rows(shown.changes, shown.file, loaded.base) + _note_lines(shown.notes) + list(extra)
    return Report(command=SET, config=config_path, checks=[], verdict=verdict, sections=[("", rows)],
                  verbose_option=False, json_option=False)


def refused(exc: ConfigInvalid, assignments: Sequence[str], edits: Sequence[config_write.Edit],
            loaded: LoadedConfig, candidate: Path) -> ConfigError:
    """A value the model refuses, as the command's own: the assignments would make the
    configuration invalid, and nothing was written (exit 2). Never "the configuration … is
    invalid" with a line of the candidate drop-in, which was not written, or held another key (the
    2026-12-07 output review, findings CFG-SET-1 and E10). The why is the model's line for each
    problem; next shows the value now and where it is set: the problem's key, or its section for a
    check across keys (``baseline: start: at-timestamp requires cutover_at``)."""
    every = [dotted for dotted, _, _ in loaded.values()]
    key = exc.problems[0].dotted if exc.problems else ""
    if not any(_matches(dotted, [key]) for dotted in every):
        key = edits[0].dotted
    one = key in every
    note = "set another value; its value now and where it is set" if one else \
        "set other values; the values now and where they are set"
    error = ConfigError(f"{' '.join(assignments)} would make the configuration invalid; nothing was written",
                        why=exc.problems_text(leave_out=candidate, base=loaded.base), action=note,
                        commands=(dfr("config", key),))
    # Each problem is a ✗ row on the screen (conventions §2): the why is --verbose's otherwise.
    error.rows = problem_rows(error.why)
    return error


def problem_rows(why: Optional[str]) -> list[str]:
    """The model's line for each problem (``problems_text``), as an error's ``✗`` rows."""
    return [f"✗ {line.strip()}" for line in (why or "").splitlines() if line.strip()]


def _number_why(text: str, now: datetime) -> Optional[str]:
    """What a number would have been as a time (pydantic's reading: seconds since 1970 up to
    2e10, milliseconds above), the why of its refusal."""
    try:
        number = float(text)
    except ValueError:
        return None
    if not math.isfinite(number) or abs(number) > 2e10:
        return None
    moment = datetime.fromtimestamp(number, tz=timezone.utc)
    return f"a number counts seconds since 1970: {text} would be {when(moment, now, ago=False)}"


def refuse_cutover(edits: Sequence[config_write.Edit], *, now: Optional[datetime] = None) -> None:
    """A cut over time dfr does not take (``model.cutover_refusal``: a number, a date alone, a
    time without a date or a timezone, a relative time), refused as the command's own error before
    anything is planned or written (the 2026-12-09 CLI benchmark, rank 4): ``20261209`` loaded as
    1970-08-23 and replayed every record since the stream was created. ConfigError, exit 2, as the
    model's other refusals (``refused``). The command keeps the time to fill in: dfr cannot know it."""
    for edit in edits:
        if edit.dotted != CUTOVER_KEY or edit.op != "set" or edit.value is None or isinstance(edit.value, datetime):
            continue
        refusal = cutover_refusal(edit.value)
        if refusal is None:
            continue
        text = " ".join(str(edit.value).split())
        number = refusal.endswith("is a number, not a time")
        raise ConfigError(f"{CUTOVER_KEY}: {refusal}",
                          why=_number_why(text, now or datetime.now(timezone.utc)) if number else None,
                          action=cutover_hint(refusal),
                          commands=(retention.cutover_command(),))


def _after(changes: Sequence[config_write.Change], cfg: ReplicatorConfig, dotted: str) -> Any:
    """``dotted``'s value once the changes are made: the change's, else the value in effect now."""
    for change in changes:
        if change.dotted == dotted:
            return change.after
    value: Any = cfg
    for part in dotted.split("."):
        value = getattr(value, part, None)
    return value


def _as_time(value: Any) -> Optional[datetime]:
    """A change's value of baseline.cutover_at (the text it is written as, ``2026-12-03T04:59:00Z``),
    or the value in effect, as a time with its timezone; None for none."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    return value if isinstance(value, datetime) and value.tzinfo is not None else None


def stream_created(cfg: ReplicatorConfig, *, timeout: float = STREAM_TIMEOUT) -> Optional[datetime]:
    """When the configuration's Kinesis stream was created (DescribeStreamSummary, this host's AWS
    credentials), or None when AWS does not say within ``timeout``: best effort, as
    ``replication_started``."""
    found: dict[str, datetime] = {}

    def read() -> None:
        try:
            from ..source.aws import Boto3Resources

            info = Boto3Resources(cfg.source.effective_region).kinesis_stream(cfg.source.kinesis_stream_arn)
            found["created"] = info.created_at
        except Exception:  # noqa: BLE001 - best effort: no answer, no item
            pass

    worker = threading.Thread(target=read, name="dfr-config-stream", daemon=True)
    worker.start()
    worker.join(timeout)
    return found.get("created")


def cutover_items(changes: Sequence[config_write.Change], cfg: ReplicatorConfig, *,
                  stream: Optional[Callable[[ReplicatorConfig], Optional[datetime]]] = None,
                  now: Optional[datetime] = None) -> list[Check]:
    """The ``!`` item of a new cut over time that is likely wrong, as init and check give it
    (``retention.cutover_doubt``): later than this host's clock plus the start margin, or, for a
    declared baseline, before the Kinesis stream was created. Only when the change sets
    baseline.cutover_at to another time and start is at-timestamp; ``stream`` (default: AWS, best
    effort) is read only when the clock alone does not judge it."""
    moved = [c for c in changes if c.dotted == CUTOVER_KEY and c.before != c.after]
    cutover = _as_time(_after(changes, cfg, CUTOVER_KEY))
    if not moved or cutover is None or _after(changes, cfg, "baseline.start") != "at-timestamp":
        return []
    now = now or datetime.now(timezone.utc)
    declared = _after(changes, cfg, "baseline.mode") == "declared"
    doubt = retention.cutover_doubt(cutover, stream_created_at=None, now=now, declared=declared)
    if doubt is None and declared:
        created = (stream or stream_created)(cfg)
        doubt = retention.cutover_doubt(cutover, stream_created_at=created, now=now, declared=declared)
    if doubt is None:
        return []
    existing = _after(changes, cfg, "target.existing")
    what = f"the time {existing} last held what DSQL held" if existing else "the time the clone was made"
    return [Check("warn", "baseline", doubt.text, f"if it is not {what}, set that time",
                  (retention.cutover_command(),), doubt.code)]


def _item_lines(items: Sequence[Check], *, color: bool = False) -> list[str]:
    """The items as every report shows one (``report._item_lines``: the mark, the label, the text,
    its ``[code]`` and the remedy), under the changes."""
    width = max((cells(item.label) for item in items), default=0)
    return [line for item in items
            for line in report_item_lines(item, label_width=width, verbose=False, color=color, here="host",
                                          width=WIDTH)]


def change(*, config_path: str, assignments: Sequence[str], by: Optional[str], environ: Mapping[str, str],
           out: TextIO, gate: Gate = GO, if_set: bool = False, phase: Optional[Phase] = None,
           probe: Optional[Callable[..., Optional[bool]]] = None,
           stream: Optional[Callable[[ReplicatorConfig], Optional[datetime]]] = None,
           state: Optional[Path] = None) -> int:
    """``dfr config set ASSIGNMENT …``: show what would change in the drop-in, ask (``gate``),
    write it, then say what changed, how to undo it and what applies it. Nothing to change: the
    notes, exit 0, no question. Declined: exit 0; without a terminal and without ``--yes``: the
    preview, exit 2 (S5). A cut over time dfr does not take is refused first (``refuse_cutover``);
    one that is likely wrong is a ``!`` item under the changes, before the question and after the
    write (``cutover_items``; ``stream``: when the Kinesis stream was created). ``--by setup-access``
    (batch F) replaces config.d/50-access.yaml whole with the access script's record, and a change
    of the target's identity waits for the teardown while what dfr added on a database that exists
    now is recorded (``refuse_locked``; ``state``: the state directory, default the command's)."""
    path = Path(config_path)
    if state is None:
        from ..sentinel import state_dir

        state = state_dir(dict(environ))
    clone = by == SETUP_CLONE
    access = by == SETUP_ACCESS
    by_words = ["--by", by] if by else []
    if not _may_write(path):
        commands = (dfr("config", "set", *assignments, *by_words),) if config_path == HOST_CONFIG else ()
        raise ReplicatorError(f"dfr config set changes files under {path.parent}: run it through dfr",
                              why="the configuration's files belong to root", action="the dfr wrapper runs it as root",
                              commands=commands, exit_code=ExitCode.CONFIG_ERROR, kind="refused")
    edits = config_write.parse_assignments(assignments, strict=not if_set)
    if clone:
        _refuse_clone_keys(edits, assignments)
    _refuse_access_keys(edits, access)
    refuse_cutover(edits)
    loaded = load_layers(config_path, environ=environ)
    _configure_activity(loaded.config)
    if access:
        _refuse_another_database(edits, loaded.config)
    drop_in = CLONE_DROP_IN if clone else ACCESS_DROP_IN if access else LOCAL_DROP_IN
    try:
        shown = config_write.preview(loaded, drop_in=drop_in, edits=edits, replace=clone or access)
    except ConfigInvalid as exc:
        raise refused(exc, assignments, edits, loaded, drop_in_dir(path) / drop_in) from None
    refuse_locked(shown.changes, loaded, config_path, state)
    if not shown.writes:
        out.write("\n".join(_note_lines(shown.notes)) + "\n")
        return ExitCode.OK
    name = _relative(shown.file, loaded.base)
    items = cutover_items(shown.changes, loaded.config, stream=stream)
    report = preview_report(shown, loaded, config_path=config_path, verdict=f"would change {name}:",
                            extra=_take_out_notes(edits, shown) + _item_lines(items, color=gate.color))
    ask = Ask(SET_WORD, SET_QUESTION, (dfr("config", "set", *assignments, *by_words, "--yes"),),
              # The service's command to run it again after a cancel (another file's goes as root:
              # the cancel line alone, as the refusal above has no command for it).
              again=(dfr("config", "set", *assignments, *by_words),) if config_path == HOST_CONFIG else ())
    outcome = through(gate, report, ask)
    if outcome == "declined":
        return ExitCode.OK
    if outcome == "previewed":
        return surface.find(("config", "set")).previewed_exit
    result = config_write.write(loaded, drop_in=drop_in, edits=edits, replace=clone or access,
                                written_by="dfr setup clone" if clone else "dfr setup access" if access
                                else "dfr config set",
                                user=environ.get("SUDO_USER"))
    _configure_activity(result.loaded.config)
    if not result.written:
        out.write("\n".join(_note_lines(result.notes)) + "\n")
        return ExitCode.OK
    file = _relative(result.file, result.loaded.base)
    activity.note(f"changed {file}: {', '.join(dict.fromkeys(c.dotted for c in result.changes))}")
    out.write("\n".join(change_lines(result, phase=phase, probe=probe, environ=environ, color=gate.color,
                                      items=items)) + "\n")
    return ExitCode.OK


__all__ = ["ACCESS_AGAIN_KEYS", "ACCESS_AGAIN_NOTE", "ACCESS_ONLY", "CHECK", "access_block", "SET", "SETUP_ACCESS", "SHOW", "VIEW", "candidate_report", "change",
           "change_lines", "change_rows", "check", "check_report", "existing_assignments", "next_block",
           "refuse_locked", "switched", "preview_report", "refused", "replication_started",
           "run_config", "show", "unit_phase", "value_lines", "value_text", "view"]
