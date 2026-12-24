# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The configuration's layers: the main file, its drop-ins, the environment and ``--set``.

Precedence, lowest to highest: ``config.yaml`` < ``config.d/*.yaml`` (name order, byte-wise) <
``DFR__*`` environment < ``--set``. The drop-in directory is ``<stem>.d`` next to the file
(``config.yaml`` -> ``config.d``, ``rehearsal.yaml`` -> ``rehearsal.d``): a rehearsal never reads
production's clone values.

Mappings merge key by key; a list or a scalar of a later layer replaces the earlier one whole
(``dfr config add`` writes the whole resulting list). ``config.d`` names below ``50`` are the
operator's own drop-ins; ``50-clone.yaml`` (``dfr config set --by setup-clone``) and
``90-local.yaml`` (``dfr config set/add/remove/unset``) are the tool's, and any other name from
``50`` up is refused, so the tool's values always win over the operator's drop-ins. Only ``*.yaml``
names that do not start with ``.`` are read (``*.bak`` and ``.*.dfr-new`` are not), and a symlink
is refused.

Every file and the directory pass the writers check (owned by root or the caller, not writable by
group or others): what they say is what the service does. A file the service user dfr cannot read
is refused too: as root (``dfr config set``), by its mode bits against the user and group dfr, so
that root never writes or passes a file run cannot read.

Each value keeps its origin (the file and line, the variable, the ``--set``), and the values a
later layer replaced: ``dfr config`` prints them (``--verbose``: every value).
"""

from __future__ import annotations

import copy
import grp
import os
import pwd
import re
import stat
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any, Literal, Optional

import yaml
from pydantic import TypeAdapter, ValidationError

from .. import envfile
from ..errors import ConfigError
from ..runnable import BINARY, HOST_CONFIG, Command, dfr, program_command, quote
from . import paths
from .model import ReplicatorConfig

DROP_IN_SUFFIX = ".d"
# The access script's record (batch F, target.existing): written whole by dfr config set --by
# setup-access, and read by a reader only from this file, root's (host_state.access_record).
ACCESS_DROP_IN = "50-access.yaml"
CLONE_DROP_IN = "50-clone.yaml"
LOCAL_DROP_IN = "90-local.yaml"
TOOL_DROP_INS = (ACCESS_DROP_IN, CLONE_DROP_IN, LOCAL_DROP_IN)          # in the order they load
# Names that sort from here on load after the tool's first drop-in: only the tool's own (D22).
TOOL_NAMES_FROM = "50"
ENV_PREFIX = "DFR__"
SERVICE_USER = envfile.SERVICE_USER

# What every value the configuration is short of points to.
EXAMPLE_NOTE = "every setting, explained:"
EXAMPLE_COMMAND = dfr("configure", "--example")

# The first line of a drop-in the tool writes (config/write.py), as config show reads it back.
HEADER = re.compile(r"^# dsql-fallback-replicator: written by (?P<by>.+?) on (?P<at>\S+)"
                    r"(?: as (?P<user>\S+)| through Session Manager)?\.?$")

Path_ = tuple[str, ...]

# Keys renamed since an earlier version, old -> new: the old name still loads as the new one through
# the 0.x releases (S45), from a file, a drop-in, a DFR__ variable or a --set. A file is read with
# the new name (its origins, dfr config, a drop-in the tool writes again); the model takes the old
# name too (its validation_alias), for a mapping loaded without the layers. One file that gives
# both names is refused; both names from different places (a file and a drop-in, two DFR__
# variables, --set) load as the layers merge them, with a warning naming the old key and the value
# used (``_both_names``): config check shows it as an item, init as a warning.
RENAMED_KEYS: Mapping[Path_, Path_] = {
    ("rollback", "drill_reminder_days"): ("rollback", "dry_run_reminder_days"),
}


# --------------------------------------------------------------------------- the types

@dataclass(frozen=True)
class Origin:
    """Where a value comes from."""

    kind: Literal["default", "file", "environment", "set"]
    file: Optional[Path] = None
    line: Optional[int] = None             # 1-based, of the key (environment: of the env file's line)
    name: Optional[str] = None             # "DFR__CONCURRENCY__WORKERS" | "--set concurrency.workers"

    def label(self, base: Optional[Path] = None) -> str:
        """``config.yaml:12`` | ``config.d/50-clone.yaml:5`` | ``DFR__X__Y (env file)`` |
        ``--set x.y`` | ``default``. ``base``: the main file's directory (paths under it are relative)."""
        if self.kind == "file" and self.file is not None:
            where = _relative(self.file, base)
            return f"{where}:{self.line}" if self.line else where
        if self.kind == "environment":
            return f"{self.name} ({'env file' if self.file is not None else 'environment'})"
        if self.kind == "set":
            return self.name or "--set"
        return "default"

    @property
    def drop_in(self) -> Optional[str]:
        """The drop-in's name (``50-clone.yaml``) when a drop-in sets the value."""
        if self.kind == "file" and self.file is not None and self.file.parent.name.endswith(DROP_IN_SUFFIX):
            return self.file.name
        return None


@dataclass(frozen=True)
class Layer:
    """One file of the configuration."""

    path: Path                             # for a candidate on stdin: the --label path
    data: dict[str, Any]
    lines: Mapping[Path_, int]             # key path -> line of the key (lists: the list's key)
    written_by: Optional[str] = None       # from the tool's header
    written_at: Optional[str] = None
    written_as: Optional[str] = None
    drop_in: bool = False                  # a file of config.d (not the main file)
    # The renamed keys (RENAMED_KEYS) this file gives under their old name, by their new path.
    old_names: tuple[Path_, ...] = ()

    def label(self, base: Path) -> str:
        """``config.yaml`` | ``config.d/50-clone.yaml``."""
        return _relative(self.path, base)

    def origin(self, segments: Path_) -> Origin:
        return Origin("file", self.path, _line(self.lines, segments))

    @property
    def tool_written(self) -> bool:
        """A drop-in the tool wrote (``50-clone.yaml``, ``90-local.yaml``): one of its names and its
        header. A file of that name without the header is the operator's."""
        return self.drop_in and self.written_by is not None and self.path.name in TOOL_DROP_INS

    def keys(self) -> list[str]:
        """The dotted keys this file sets, in the file's order: a mapping's leaves one by one, a
        list or an empty mapping as one key."""
        found: list[str] = []

        def walk(node: Any, prefix: str) -> None:
            if isinstance(node, dict) and node:
                for key, value in node.items():
                    walk(value, f"{prefix}.{key}" if prefix else str(key))
            elif prefix:
                found.append(prefix)

        walk(self.data, "")
        return found


@dataclass(frozen=True)
class Replacement:
    """A key of the main file whose value a later layer replaced."""

    dotted: str                            # a key config.yaml sets
    value: Any                             # config.yaml's value
    effective: Any
    winner: Origin
    kind: Literal["clone", "local", "operator", "environment", "set"]   # who replaced it (OP12)


@dataclass(frozen=True)
class LoadInputs:
    """What a load was given, so that a writer can load the same configuration again."""

    path: Path                             # the main file (a candidate's: the file it stands for)
    environ: Mapping[str, str]
    overrides: tuple[str, ...]
    check_permissions: bool
    candidate: bool = False                # main_text took the file's place: nothing to write over


@dataclass(frozen=True)
class LoadedConfig:
    """A configuration as it loaded: the model, its files and where each value comes from."""

    config: ReplicatorConfig
    path: Path                             # the main file (or the candidate's label)
    layers: tuple[Layer, ...]              # the main file first, then the drop-ins in order
    origins: Mapping[Path_, Origin]        # effective origin of each value set somewhere
    shadowed: Mapping[Path_, tuple[Origin, ...]]   # lower layers whose value was replaced
    inputs: Optional[LoadInputs] = field(default=None, compare=False, repr=False)
    _losers: tuple[tuple[Path_, Origin, Path_], ...] = field(default=(), compare=False, repr=False)

    @property
    def base(self) -> Path:
        """The main file's directory (a candidate's: the installed file's), where the drop-ins are:
        the labels are relative to it."""
        return (self.inputs.path if self.inputs is not None else self.path).parent

    def origin(self, dotted: str) -> Origin:
        """Where ``dotted``'s value comes from; ``default`` when no layer sets it."""
        return self.origin_of(paths.split(dotted))

    def origin_of(self, segments: Path_) -> Origin:
        found = self.origins.get(segments)
        if found is not None:
            return found
        for depth in range(len(segments) - 1, 0, -1):       # a layer set a list or a section whole
            found = self.origins.get(segments[:depth])
            if found is not None:
                return found
        inside = [origin for key, origin in self.origins.items() if key[:len(segments)] == segments]
        return max(inside, key=self._rank) if inside else Origin("default")

    def _rank(self, origin: Origin) -> int:
        if origin.kind == "set":
            return 3_000_000
        if origin.kind == "environment":
            return 2_000_000
        files = [layer.path for layer in self.layers]
        return files.index(origin.file) * 10_000 + (origin.line or 0) if origin.file in files else 0

    def drop_ins(self) -> tuple[Layer, ...]:
        return tuple(layer for layer in self.layers if layer.drop_in)

    def layer(self, name: str) -> Optional[Layer]:
        """The drop-in called ``name`` (``90-local.yaml``), when it is there."""
        return next((layer for layer in self.drop_ins() if layer.path.name == name), None)

    def label(self) -> str:
        """``config.yaml + config.d/50-clone.yaml``: the files, as error texts name them."""
        return " + ".join(layer.label(self.base) for layer in self.layers)

    def values(self, *, changed_only: bool = False) -> list[tuple[str, Any, Origin]]:
        """Every leaf of the effective model (``model_dump(mode="json")``), dotted, in model order,
        with its origin. ``changed_only``: only the values a layer sets (not the defaults)."""
        found = []
        for segments, value in leaves(self.config):
            origin = self.origin_of(segments)
            if not changed_only or origin.kind != "default":
                found.append((".".join(segments), value, origin))
        return found

    def value_of(self, segments: Path_) -> Any:
        """The effective value at ``segments`` (JSON form), or None when there is none."""
        return _get(self.config.model_dump(mode="json"), segments)

    def replaced(self) -> list[Replacement]:
        """The main file's keys whose value differs from the effective one, and who replaced each
        (equal values are left out: nothing to look at)."""
        main = self.layers[0]
        dump = self.config.model_dump(mode="json")
        found: list[Replacement] = []
        seen: set[Path_] = set()
        for loser, origin, winner in self._losers:
            if origin.kind != "file" or origin.file != main.path or loser in seen:
                continue
            seen.add(loser)
            value = _get(main.data, loser)
            effective = _get(dump, loser)
            if normalized(loser, value) == normalized(loser, effective):
                continue
            won = self.origin_of(winner)
            found.append(Replacement(".".join(loser), value, effective, won, _winner_kind(won)))
        return found


def _winner_kind(origin: Origin) -> Literal["clone", "local", "operator", "environment", "set"]:
    if origin.kind == "environment":
        return "environment"
    if origin.kind == "set":
        return "set"
    if origin.drop_in == CLONE_DROP_IN:
        return "clone"
    if origin.drop_in == LOCAL_DROP_IN:
        return "local"
    return "operator"


@dataclass(frozen=True)
class Problem:
    """One reason the configuration is invalid: the key, the message, and the files or overrides
    that set it (``config check`` renders one item per problem)."""

    dotted: str
    message: str
    origins: tuple[Origin, ...] = ()


class ConfigInvalid(ConfigError):
    """The merged configuration fails the model's checks. ``problems``: one per key."""

    def __init__(self, what: str, *, problems: Sequence[Problem], **kwargs: Any) -> None:
        super().__init__(what, **kwargs)
        self.problems = tuple(problems)

    def problems_text(self, *, leave_out: Path, base: Optional[Path]) -> str:
        """One line per problem, ``key: message``, with the files and lines that set it other than
        ``leave_out``, and the overrides: a candidate drop-in that was never written (dfr config
        set's, dfr configure's) holds no line to point at (the 2026-12-07 output review, findings
        CFG-SET-1 and E10: "config.d/90-local.yaml line 5" named a line of another key)."""
        lines = []
        for problem in self.problems:
            named = [_at(origin, base) for origin in problem.origins
                     if origin.kind == "file" and origin.file is not None and origin.file != leave_out]
            named += [origin.name for origin in problem.origins
                      if origin.kind in ("environment", "set") and origin.name]
            lines.append(f"{problem.dotted}: {problem.message}" + (f" ({_listed(named)})" if named else ""))
        return "\n".join(lines)


# --------------------------------------------------------------------------- small helpers

def drop_in_dir(path: Path | str) -> Path:
    """``config.yaml`` -> ``config.d``; ``rehearsal.yaml`` -> ``rehearsal.d`` (next to the file)."""
    path = Path(path)
    return path.with_name(path.stem + DROP_IN_SUFFIX)


def merge(lower: dict[str, Any], upper: dict[str, Any]) -> dict[str, Any]:
    """``upper`` over ``lower`` (D9): mappings key by key, anything else replaced whole. Neither is
    changed."""
    result = copy.deepcopy(lower)
    for key, value in upper.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def _relative(path: Path, base: Optional[Path]) -> str:
    if base is not None:
        try:
            return path.relative_to(base).as_posix()
        except ValueError:
            pass
    return str(path)


def _line(lines: Mapping[Path_, int], segments: Path_) -> Optional[int]:
    for depth in range(len(segments), 0, -1):
        if segments[:depth] in lines:
            return lines[segments[:depth]]
    return None


def _get(data: Any, segments: Path_) -> Any:
    for segment in segments:
        if not isinstance(data, dict) or segment not in data:
            return None
        data = data[segment]
    return data


def normalized(segments: Path_, value: Any) -> Any:
    """``value`` as the model types it at ``segments`` (JSON form), so that ``'8'`` and ``8``, or two
    spellings of one time, compare equal; the value itself when the key is not a value's."""
    try:
        path = paths.resolve(".".join(segments))
    except ConfigError:
        return value
    annotation = list[path.item_type] if path.is_list else path.item_type      # type: ignore[name-defined]
    try:
        adapter: TypeAdapter[Any] = TypeAdapter(annotation)
        return adapter.dump_python(adapter.validate_python(value), mode="json")
    except (ValidationError, TypeError, ValueError):
        return value


def leaves(cfg: ReplicatorConfig) -> Iterator[tuple[Path_, Any]]:
    """Every value of ``cfg`` (JSON form) by its key path, in model order: a map's entries one by
    one (an empty map as itself), a list whole."""

    def walk(model: Any, data: Any, prefix: Path_) -> Iterator[tuple[Path_, Any]]:
        for name, info in model.model_fields.items():
            value = data.get(name) if isinstance(data, dict) else None
            kind, inner = paths.shape(info.annotation)
            here = (*prefix, name)
            if kind == "model" and isinstance(value, dict):
                yield from walk(inner, value, here)
            elif kind in ("map_list", "map_scalar", "map_map") and isinstance(value, dict) and value:
                for key, item in value.items():
                    if kind == "map_map" and isinstance(item, dict) and item:
                        for column, entry in item.items():
                            yield (*here, key, column), entry
                    else:
                        yield (*here, key), item
            else:
                yield here, value

    yield from walk(ReplicatorConfig, cfg.model_dump(mode="json"), ())


# --------------------------------------------------------------------------- permissions

def _service_ids() -> Optional[tuple[int, frozenset[int]]]:
    """The service user's uid and groups, when this runs as root and the user exists: root then
    checks what dfr could read. None otherwise (dfr itself, a workstation, the tests)."""
    if os.geteuid() != 0:
        return None
    try:
        user = pwd.getpwnam(SERVICE_USER)
    except KeyError:
        return None
    groups = {user.pw_gid} | {g.gr_gid for g in grp.getgrall() if SERVICE_USER in g.gr_mem}
    return user.pw_uid, frozenset(groups)


def _allowed(info: os.stat_result, ids: tuple[int, frozenset[int]], need: int) -> bool:
    uid, groups = ids
    mode = stat.S_IMODE(info.st_mode)
    if info.st_uid == uid:
        bits = mode >> 6
    elif info.st_gid in groups:
        bits = mode >> 3
    else:
        bits = mode
    return bits & need == need


def _fix(path: Path, mode: str) -> dict[str, Any]:
    return {"action": f"give it owner root, group dfr and mode {mode}", "commands": envfile.fix_commands(path, mode)}


def _not_readable(path: Path, mode: str) -> ConfigError:
    return ConfigError(f"{path} is not readable by the service user dfr",
                       why="the replicator reads the configuration as dfr: it would not start", **_fix(path, mode))


def _check_writers(path: Path, info: os.stat_result, *, directory: bool = False) -> None:
    """Only root or the caller may change the configuration: what it says is what the service does,
    and mapping.column_expressions is SQL the service runs."""
    mode = stat.S_IMODE(info.st_mode)
    what = "configuration directory" if directory else "configuration file"
    fix = _fix(path, "0750" if directory else "0640")
    if mode & (stat.S_IWGRP | stat.S_IWOTH):
        who = "every user on this host" if mode & stat.S_IWOTH else "its group"
        raise ConfigError(f"{what} {path} can be changed by {who}",
                          why=f"mode {mode:04o}: its settings decide what the service runs", **fix)
    if info.st_uid not in (0, os.geteuid()):
        raise ConfigError(f"{what} {path} belongs to another user (uid {info.st_uid})",
                          why="that user can change what the service runs", **fix)


def _check(path: Path, info: os.stat_result, *, directory: bool = False) -> None:
    _check_writers(path, info, directory=directory)
    ids = _service_ids()
    need = (stat.S_IROTH | stat.S_IXOTH) if directory else stat.S_IROTH
    if ids is not None and not _allowed(info, ids, need):
        raise _not_readable(path, "0750" if directory else "0640")


def _service_file(path: Path) -> bool:
    """The service's configuration: ``/etc/dsql-fallback-replicator/config.yaml``, its drop-in
    directory or a drop-in, root:dfr all of them."""
    return str(path).startswith(str(PurePosixPath(HOST_CONFIG).parent) + "/")


def _cannot_read(path: Path, exc: OSError, *, directory: bool = False) -> ConfigError:
    """A file (or ``config.d``) that cannot be read. As dfr: its modes. As another user, permission
    denied: the program run without the wrapper (the 2026-12-07 output review, finding E17); the
    service's files are for root and dfr, so the next step is the wrapper, another file needs read
    access."""
    if isinstance(exc, PermissionError) and _user() == SERVICE_USER:
        return _not_readable(path, "0750" if directory else "0640")
    what = f"cannot read configuration {'directory' if directory else 'file'} {path}"
    if isinstance(exc, PermissionError) and _service_file(path):
        return ConfigError(f"{what}: permission denied",
                           action="it is readable by the service user only: run commands through the dfr "
                                  "wrapper, which reads it as dfr",
                           commands=(dfr("status"),))
    if isinstance(exc, PermissionError):
        return ConfigError(f"{what}: permission denied",
                           action="give your user read access to it, or run the command as its owner")
    return ConfigError(what, why=envfile.os_why(exc))


def _user() -> str:
    try:
        return pwd.getpwuid(os.geteuid()).pw_name
    except KeyError:
        return str(os.geteuid())


# --------------------------------------------------------------------------- reading a file

def write_commands(path: Path | str) -> tuple[Command, ...]:
    """Write the configuration from a few questions where it was looked for (S16; getting started,
    Write the configuration): ``dfr configure`` for the service's file, which writes it after the
    last answer; the program with the file for another one (a rehearsal's)."""
    if str(path) == HOST_CONFIG:
        return (dfr("configure"),)
    return (Command(f"{BINARY} {quote(str(path))} configure"),)


# What writes a configuration that is not there (S16). It asks nothing but the questions since the
# 2026-12-18 redesign (decision 2): the file is written after the last answer.
WRITE_NOTE = "write it from a few questions"


class ConfigMissing(ConfigError):
    """The main file is not there. The service's (``host``: through the wrapper, where nobody typed
    a path) is a fresh host's "not yet": ``no configuration yet: <path> is not there``, the words of
    dfr alone, with dfr configure; dfr config shows it as its verdict and next step, not as a
    failed item (the 2026-12-07 output review, findings CFG-1 and E19, STYLE rule 1). A file the
    person named may be a typo: check the path."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.host = str(path) == HOST_CONFIG
        if self.host:
            super().__init__(f"no configuration yet: {path} is not there", action=WRITE_NOTE,
                             commands=write_commands(path))
        else:
            super().__init__(f"configuration file {path} does not exist", action=f"check the path, or {WRITE_NOTE}",
                             commands=write_commands(path))


class ConfigSyntax(ConfigError):
    """A file that is not YAML (the 2026-12-07 output review, finding E11). The why says where and
    what, ``line 3, column 38: <problem>`` (its ``where``, dfr config's item), with a hint for the
    common problems and, when PyYAML names a start on another line, that start (``in a quoted
    scalar from line 2, column 15``: an unterminated quote is found only at the end of the file),
    then PyYAML's snippet of the line with its caret (the start's when the problem's line is
    empty), short enough for dfr config's item column; never PyYAML's own ``in "<unicode
    string>"``, its name for the text. The next step fixes the line, then checks the
    configuration again: ``dfr config`` for the service's, the program with ``main`` and config
    for another (a rehearsal's, as ``write_commands``); ``main`` None (a candidate's own text,
    which dfr config words itself) and not the service's: no command."""

    def __init__(self, path: Path, exc: yaml.YAMLError, *, main: Optional[Path] = None) -> None:
        self.path = path
        mark = getattr(exc, "problem_mark", None)
        problem = getattr(exc, "problem", None)
        if isinstance(exc, yaml.MarkedYAMLError) and mark is not None and (problem or exc.context):
            where = f"line {mark.line + 1}, column {mark.column + 1}: {problem or exc.context}"
            notes = [text for words, text in _YAML_HINTS if problem and problem.startswith(words)]
            opened = exc.context_mark if problem and exc.context else None
            if opened is not None and opened.line != mark.line:
                notes.append(_yaml_start(exc.context, opened))
            where += f" ({'; '.join(notes)})" if notes else ""
            snippet = _snippet(mark) or (_snippet(opened) if opened is not None else "")
            why = where + (f"\n{snippet}" if snippet else "")
        else:
            where = why = str(exc)
        self.where = where
        commands = _check_commands(path, main)
        super().__init__(f"configuration file {path} is not valid YAML", why=why,
                         action="fix that line, then check the file" if commands else "fix that line",
                         commands=commands)


def _check_commands(path: Path, main: Optional[Path]) -> tuple[Command, ...]:
    """What checks the configuration again after ``path`` was changed: ``dfr config`` for the
    service's, the program with ``main`` for another (a rehearsal's), as the service user, which
    can read the file (root:dfr 0640), as the invalid-keys error does (``program_command``; the
    review of 2026-12-08, R5-D); a screen prints it ``dfr --config NAME config`` for a rehearsal's
    file (``runnable.shown``: S31 as batch D reopened it, STYLE rule 39); none for a file that is
    neither (a candidate's text)."""
    if (main is not None and str(main) == HOST_CONFIG) or (main is None and _service_file(path)):
        return (dfr("config"),)
    if main is not None:
        return (program_command(str(main), "config"),)
    return ()


# What most often makes PyYAML say so, after its words.
_YAML_HINTS = (
    ("mapping values are not allowed here", "often an indentation, or a ':' inside a value: quote the value"),
    ("expected <block end>", "often an indentation"),
    ("found character '\\t'", "a tab: YAML indents with spaces"),
)
# The snippet's length: its line at dfr config's item column (19) plus the snippet's indent (4)
# stays within 76 columns, " ... " at both ends included (a longer one wrapped its " ..." onto a
# line of its own, above the caret: the 2026-12-07 output review, finding E11).
_SNIPPET = 44
_BREAKS = "\0\r\n\x85\u2028\u2029"     # PyYAML's line breaks (Mark.get_snippet)


def _snippet(mark: Any) -> str:
    """The line at ``mark``, at indent 4, and a caret under its column: the whole line when it
    fits (its own indentation kept, often what is wrong), else PyYAML's cut of it around the
    column; "" for an empty line (the end of the file)."""
    buffer = mark.buffer or ""
    start = end = mark.pointer
    while start > 0 and buffer[start - 1] not in _BREAKS:
        start -= 1
    while end < len(buffer) and buffer[end] not in _BREAKS:
        end += 1
    line = buffer[start:end]
    if not line.strip():
        return ""
    if len(line) <= _SNIPPET + 4:
        return f"    {line.rstrip()}\n{' ' * (4 + mark.pointer - start)}^"
    return mark.get_snippet(indent=4, max_length=_SNIPPET) or ""


def _yaml_start(context: str, mark: Any) -> str:
    """PyYAML's context, ``while scanning a quoted scalar``, as where it starts: ``in a quoted
    scalar from line 2, column 15``."""
    place = f"line {mark.line + 1}, column {mark.column + 1}"
    words = context.split(" ", 2)
    if len(words) == 3 and words[0] == "while":
        return f"in {words[2]} from {place}"
    return f"{context}: {place}"


def _read_main(path: Path, check_permissions: bool) -> str:
    try:
        info = path.stat()
    except FileNotFoundError:
        raise ConfigMissing(path) from None
    except OSError as exc:
        raise _cannot_read(path, exc) from None
    if check_permissions and stat.S_ISREG(info.st_mode):
        _check(path, info)
    try:
        return path.read_text(encoding="utf-8")
    except OSError as exc:
        raise _cannot_read(path, exc) from None
    except UnicodeDecodeError:
        raise ConfigError(f"configuration file {path} is not UTF-8 text") from None


def _drop_in_files(directory: Path, check_permissions: bool) -> list[Path]:
    """The drop-ins of ``directory`` in load order; [] when there is no directory."""
    try:
        info = directory.lstat()
    except FileNotFoundError:
        return []
    except OSError as exc:
        raise _cannot_read(directory, exc, directory=True) from None
    if stat.S_ISLNK(info.st_mode):
        raise ConfigError(f"configuration directory {directory} is a symbolic link",
                          action="make it a directory of its own (owner root, group dfr, mode 0750)")
    if not stat.S_ISDIR(info.st_mode):
        raise ConfigError(f"{directory} is not a directory", why="the configuration's drop-ins go there")
    if check_permissions:
        _check(directory, info, directory=True)
    try:
        names = sorted((entry.name for entry in os.scandir(directory)), key=os.fsencode)
    except OSError as exc:
        raise _cannot_read(directory, exc, directory=True) from None
    found = []
    for name in names:
        if name.startswith(".") or not name.endswith(".yaml"):
            continue                       # .lock, .x.dfr-new, x.yaml.bak, notes
        path = directory / name
        if os.fsencode(name) >= os.fsencode(TOOL_NAMES_FROM) and name not in TOOL_DROP_INS:
            mine = _free_name(directory, re.sub(r"^[0-9]+-?", "", name), names)
            raise ConfigError(f"{directory.name}/{name}: names from 50 up belong to the tool; rename it below 50",
                              why=f"the tool's drop-ins ({', '.join(TOOL_DROP_INS)}) must load after the "
                                  "operator's own",
                              action="rename it", commands=(Command(f"sudo mv {quote(str(path))} "
                                                                     f"{quote(str(directory / mine))}"),))
        entry = path.lstat()
        if stat.S_ISLNK(entry.st_mode):
            raise ConfigError(f"configuration file {path} is a symbolic link",
                              why="a drop-in is read only as a file of its own",
                              action="put the file it points to in its place (owner root, group dfr, mode 0640)")
        if not stat.S_ISREG(entry.st_mode):
            raise ConfigError(f"{path} is not a regular file", why="a drop-in is a YAML file")
        if check_permissions:
            _check(path, entry)
        found.append(path)
    return found


def _free_name(directory: Path, rest: str, names: Sequence[str]) -> str:
    """``20-<rest>``, or the first of ``21-<rest>`` to ``49-<rest>`` that is not there: the rename
    command never writes over a drop-in of the operator's."""
    for number in range(20, 50):
        name = f"{number}-{rest}"
        if name not in names and not (directory / name).exists():
            return name
    return f"20-{rest}"


def drop_in_layers(path: Path | str) -> list[Layer]:
    """The drop-ins of ``path``'s ``<stem>.d`` as layers, in load order ([] without the directory),
    to name who wrote each and what it sets (dfr configure's first install, before its questions).
    Read without the writers check: naming a file is no load, and ``load_layers`` checks every
    file it loads. A drop-in that cannot be read, or is no YAML mapping, raises ConfigError."""
    path = Path(path)
    return [parse_layer(file, _read_drop_in(file), drop_in=True, main=path)
            for file in _drop_in_files(drop_in_dir(path), check_permissions=False)]


def _read_drop_in(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except OSError as exc:
        raise _cannot_read(path, exc) from None
    except UnicodeDecodeError:
        raise ConfigError(f"configuration file {path} is not UTF-8 text") from None


def parse_layer(path: Path, text: str, *, drop_in: bool = False, main: Optional[Path] = None) -> Layer:
    """One file's layer: its mapping, the line of each key and the tool's header. A renamed key
    (``RENAMED_KEYS``) is read under its new name. ``main``: the configuration the file belongs to,
    which a file that is not YAML names in its check (``ConfigSyntax``)."""
    data, lines, old_names = _renamed(path, *_parse_yaml(path, text, main))
    first = text.split("\n", 1)[0]
    header = HEADER.match(first)
    by = at = user = None
    if header:
        by, at = header.group("by"), header.group("at").rstrip(".")
        user = header.group("user").rstrip(".") if header.group("user") else None
    return Layer(path, data, lines, by, at, user, drop_in, old_names)


def _parse_yaml(path: Path, text: str, main: Optional[Path] = None) -> tuple[dict[str, Any], dict[Path_, int]]:
    # What yaml.safe_load does, with a look at the node tree before it becomes a dict.
    loader = yaml.SafeLoader(text)
    try:
        node = loader.get_single_node()
        repeated = _repeated_keys(node) if node is not None else []
        if repeated:
            raise ConfigError(
                f"configuration file {path} gives a key more than once",
                why="\n".join(repeated),
                action="merge them into one (YAML keeps only the last, so the settings under the others "
                       "would be ignored without a word)",
            )
        data = loader.construct_document(node) if node is not None else None
    except yaml.YAMLError as exc:
        raise ConfigSyntax(path, exc, main=main) from None
    finally:
        loader.dispose()
    if data is None:
        return {}, {}
    if not isinstance(data, dict):
        raise ConfigError(
            f"configuration file {path} must contain a mapping at the top level",
            why=f"found {type(data).__name__}",
            action=EXAMPLE_NOTE,
            commands=(EXAMPLE_COMMAND,),
        )
    return data, _key_lines(node)


def renamed_key(segments: Sequence[str]) -> Path_:
    """``segments`` under its current name: a renamed key's new path, else ``segments``."""
    return RENAMED_KEYS.get(tuple(segments), tuple(segments))


def _renamed(path: Path, data: dict[str, Any], lines: dict[Path_, int]
             ) -> tuple[dict[str, Any], dict[Path_, int], tuple[Path_, ...]]:
    """``data`` and ``lines`` with each renamed key under its new name, in its place, and the new
    paths of the keys so renamed. A file that gives both names is refused: which one it means is
    not for the tool to guess."""
    found: list[Path_] = []
    for old, new in RENAMED_KEYS.items():
        parent = _get(data, old[:-1])
        if not isinstance(parent, dict) or old[-1] not in parent:
            continue
        if new[-1] in parent:
            raise ConfigError(
                f"configuration file {path} gives {'.'.join(new)} twice",
                why=f"as {'.'.join(new)} and as its old name {'.'.join(old)}",
                action=f"keep {'.'.join(new)} and delete {'.'.join(old)}",
            )
        data = node = dict(data)                 # copied along the path: YAML aliases share nodes
        for segment in old[:-2]:
            node[segment] = dict(node[segment])
            node = node[segment]
        node[old[-2]] = {new[-1] if key == old[-1] else key: value for key, value in parent.items()}
        lines = {(*new, *key[len(old):]) if key[:len(old)] == old else key: line for key, line in lines.items()}
        found.append(new)
    return data, lines, tuple(found)


def _key_lines(root: yaml.Node) -> dict[Path_, int]:
    """The line of each key, by its path; a merge key's keys at the line of the anchored ones."""
    lines: dict[Path_, int] = {}

    def walk(node: yaml.Node, prefix: Path_, depth: int = 0) -> None:
        if not isinstance(node, yaml.MappingNode) or depth > 50:
            return
        merged: list[yaml.Node] = []
        for key, value in node.value:
            if not isinstance(key, yaml.ScalarNode):
                continue
            if key.tag == "tag:yaml.org,2002:merge":
                merged += value.value if isinstance(value, yaml.SequenceNode) else [value]
                continue
            here = (*prefix, str(key.value))
            lines[here] = key.start_mark.line + 1
            walk(value, here, depth + 1)
        for source in merged:                    # explicit keys win over merged ones
            before = dict(lines)
            walk(source, prefix, depth + 1)
            lines.update(before)

    walk(root, ())
    return lines


def _repeated_keys(root: yaml.Node) -> list[str]:
    """``policy appears twice (lines 13 and 16)`` for each key given more than once in one mapping,
    at any depth (``mapping:`` pasted from `admin mapping export` under an existing one).

    A merge key (``<<: *defaults``) is not a repeat: keys it brings in may be overridden on purpose,
    and they are not in this mapping's own list."""
    found: list[tuple[int, str]] = []
    seen: set[int] = set()    # an alias points at a node already walked

    def walk(node: yaml.Node, path: str) -> None:
        if id(node) in seen:
            return
        seen.add(id(node))
        if isinstance(node, yaml.SequenceNode):
            for index, item in enumerate(node.value):
                walk(item, f"{path}[{index}]")
        elif isinstance(node, yaml.MappingNode):
            marks: dict[tuple[str, str], list[yaml.Mark]] = {}
            for key, value in node.value:
                if not isinstance(key, yaml.ScalarNode):
                    continue
                if key.tag == "tag:yaml.org,2002:merge":
                    continue
                marks.setdefault((key.tag, key.value), []).append(key.start_mark)
                walk(value, f"{path}.{key.value}" if path else key.value)
            for (_, name), at in marks.items():
                if len(at) > 1:
                    times = "twice" if len(at) == 2 else f"{len(at)} times"
                    found.append((at[0].line, f"{f'{path}.{name}' if path else name} appears {times} "
                                              f"({_where(at)})"))

    walk(root, "")
    return [text for _, text in sorted(found)]     # in file order, not in the order walked


def _where(marks: Sequence[yaml.Mark]) -> str:
    """``lines 13 and 16``; with columns when two share a line (``{lossy: fail, lossy: clamp}``),
    where "lines 10 and 10" would point nowhere."""
    lines = [mark.line + 1 for mark in marks]
    if len(set(lines)) == len(lines):
        return f"lines {_listed([str(n) for n in lines])}"
    if len(set(lines)) == 1:
        return f"line {lines[0]}, columns {_listed([str(mark.column + 1) for mark in marks])}"
    return _listed([f"line {mark.line + 1} column {mark.column + 1}" for mark in marks])


def _listed(items: Sequence[str]) -> str:
    return items[0] if len(items) == 1 else f"{', '.join(items[:-1])} and {items[-1]}"


# --------------------------------------------------------------------------- merging

class _Merge:
    """The layers merged, with each value's origin and the origins replaced."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.origins: dict[Path_, Origin] = {}
        self.shadowed: dict[Path_, list[Origin]] = {}
        self.losers: list[tuple[Path_, Origin, Path_]] = []
        # The overrides by path, as validation errors name them ("environment variable DFR__X").
        self.overrides: dict[Path_, str] = {}

    def _shadow(self, winner: Path_) -> None:
        for key in [k for k in self.origins if k[:len(winner)] == winner or winner[:len(k)] == k]:
            origin = self.origins.pop(key)
            self.shadowed.setdefault(winner, []).append(origin)
            self.losers.append((key, origin, winner))

    def _record(self, value: Any, here: Path_, origin_of: Any) -> None:
        if isinstance(value, dict) and value:
            for key, item in value.items():
                self._record(item, (*here, str(key)), origin_of)
        else:
            self.origins[here] = origin_of(here)

    def layer(self, layer: Layer) -> None:
        self._into(self.data, layer.data, (), layer.origin)

    def _into(self, data: dict[str, Any], upper: dict[str, Any], prefix: Path_, origin_of: Any) -> None:
        for raw_key, value in upper.items():
            key = str(raw_key) if not isinstance(raw_key, str) else raw_key
            here = (*prefix, key)
            if isinstance(value, dict) and isinstance(data.get(key), dict):
                if value:
                    self._into(data[key], value, here, origin_of)
                continue
            if key in data or any(k[:len(here)] == here for k in self.origins):
                self._shadow(here)
            data[key] = copy.deepcopy(value)
            self._record(value, here, origin_of)

    def override(self, segments: list[str], value: str, origin: Origin, said: str) -> None:
        if any(not segment for segment in segments):
            raise ConfigError(f"{said} has an empty path segment")
        segments = list(renamed_key(segments))
        node = self.data
        for depth, segment in enumerate(segments[:-1]):
            child = node.setdefault(segment, {})
            if not isinstance(child, dict):
                prefix = ".".join(segments[: depth + 1])
                raise ConfigError(f"{said} cannot set {'.'.join(segments)}: {prefix} is not a section")
            node = child
        here = tuple(segments)
        self._shadow(here)
        node[segments[-1]] = value
        self.origins[here] = origin
        self.overrides[here] = said


# --------------------------------------------------------------------------- loading

_LAST: Optional[LoadedConfig] = None


def last_loaded() -> Optional[LoadedConfig]:
    """The most recent successful load in this process."""
    return _LAST


def load_layers(path: Path | str, *, environ: Optional[Mapping[str, str]] = None, overrides: Sequence[str] = (),
                main_text: Optional[str] = None, main_label: Optional[Path] = None,
                check_permissions: bool = True) -> LoadedConfig:
    """The configuration of ``path``, its drop-ins, the ``DFR__*`` variables of ``environ`` and the
    ``--set`` values of ``overrides``, validated, with every value's origin.

    ``main_text``: a candidate's content in place of ``path``'s own file (``config check FILE``):
    parsed and validated, never writers-checked, labelled ``main_label``; its drop-ins stay
    ``path``'s. Raises ConfigError (ConfigInvalid for the model's checks) explaining every problem."""
    global _LAST
    path = Path(path)
    environ = os.environ if environ is None else environ
    if main_text is None:
        layers = [parse_layer(path, _read_main(path, check_permissions), main=path)]
    else:
        layers = [parse_layer(Path(main_label) if main_label is not None else path, main_text)]
    for file in _drop_in_files(drop_in_dir(path), check_permissions):
        layers.append(parse_layer(file, _read_drop_in(file), drop_in=True, main=path))
    loaded = build(path, layers, environ=environ, overrides=overrides,
                   inputs=LoadInputs(path, environ, tuple(overrides), check_permissions, main_text is not None))
    _LAST = loaded
    return loaded


def override_refusal(item: str) -> Optional[ConfigError]:
    """The error of a ``--set`` value that is not ``KEY=VALUE``, or None. main asks it before the
    note that the value holds (``main.set_note``), which a value refused next contradicted."""
    name, sep, _ = item.partition("=")
    if sep and name.strip():
        return None
    return ConfigError(f"--set value '{item}' is not KEY=VALUE",
                       action="write it as --set section.key=value, e.g. --set concurrency.workers=2")


def build(path: Optional[Path], layers: Sequence[Layer], *, environ: Mapping[str, str],
          overrides: Sequence[str] = (), inputs: Optional[LoadInputs] = None) -> LoadedConfig:
    """Merge ``layers`` (the main file first) with the overrides and validate the result.
    ``path``: the main file, whose directory the labels are relative to (a candidate's layer may
    carry another path). No layers (and ``path`` None): the environment and ``--set`` alone."""
    merged = _Merge()
    given: list[tuple[Path_, Origin, bool]] = []          # a renamed key's new path, where, under its old name
    for layer in layers:
        merged.layer(layer)
        given += [(new, layer.origin(new), new in layer.old_names) for new in RENAMED_KEYS.values()
                  if _has(layer.data, new)]
    for key in sorted(environ):
        if key.startswith(ENV_PREFIX):
            segments = key[len(ENV_PREFIX):].lower().split("__")
            source = envfile.source_of(key, environ)
            origin = Origin("environment", source[0] if source else None, source[1] if source else None, key)
            merged.override(segments, environ[key], origin, f"environment variable {key}")
            given += _renamed_given(segments, origin)
    for item in overrides:
        refused = override_refusal(item)
        if refused is not None:
            raise refused
        name, _, value = item.partition("=")
        segments = name.strip().split(".")
        said = f"--set {name.strip()}"
        merged.override(segments, value, Origin("set", name=said), said)
        given += _renamed_given(segments, Origin("set", name=said))
    main = layers[0].path if layers else path
    try:
        cfg = ReplicatorConfig.model_validate(merged.data)
    except ValidationError as exc:
        raise _invalid(exc, main, layers, merged, path.parent if path is not None else None) from None
    stands_for = inputs.path if inputs is not None else path
    base = stands_for.parent if stands_for is not None else None
    warnings = _both_names(given, cfg, merged.origins, base)
    if warnings:
        cfg = cfg.with_load_warnings(warnings)
    return LoadedConfig(cfg, main or Path("(no file)"), tuple(layers), dict(merged.origins),
                        {k: tuple(v) for k, v in merged.shadowed.items()}, inputs, tuple(merged.losers))


def _has(data: Any, segments: Path_) -> bool:
    for segment in segments:
        if not isinstance(data, dict) or segment not in data:
            return False
        data = data[segment]
    return True


def _renamed_given(segments: Sequence[str], origin: Origin) -> list[tuple[Path_, Origin, bool]]:
    """A variable's or a --set's key, when it is a renamed key under either name."""
    key = tuple(segments)
    if key in RENAMED_KEYS:
        return [(RENAMED_KEYS[key], origin, True)]
    return [(key, origin, False)] if key in RENAMED_KEYS.values() else []


def _given_at(origin: Origin, base: Optional[Path]) -> str:
    """``config.yaml:12``, ``DFR__ROLLBACK__DRILL_REMINDER_DAYS``, ``--set rollback.x``."""
    return origin.name if origin.kind in ("environment", "set") and origin.name else origin.label(base)


def _both_names(given: Sequence[tuple[Path_, Origin, bool]], cfg: ReplicatorConfig, origins: Mapping[Path_, Origin],
                base: Optional[Path]) -> list[str]:
    """One warning per renamed key given under its old name and its new one, from different
    places: the later one wins as the layers merge, so say which value that is, and from where."""
    found = []
    for old, new in RENAMED_KEYS.items():
        olds = [_given_at(origin, base) for key, origin, by_old in given if key == new and by_old]
        news = [_given_at(origin, base) for key, origin, by_old in given if key == new and not by_old]
        if not olds or not news:
            continue
        used = origins.get(new)
        where = f", from {_given_at(used, base)}" if used is not None else ""
        found.append(f"{'.'.join(old)} is the old name of {'.'.join(new)}, and both are given (the old at "
                     f"{', '.join(olds)}, the new at {', '.join(news)}): the value used is "
                     f"{_get(cfg.model_dump(mode='json'), new)}{where}; keep only the new name")
    return found


# --------------------------------------------------------------------------- validation errors

_SET_BY = "set by"
_INCLUDES = "includes"
# The one next: of a configuration that does not pass the model's checks: dfr config, which shows
# each problem with its file and line and the edit that fixes it.
SEE_EACH_PROBLEM = "see each problem with its line and the edit that fixes it"


def _invalid(exc: ValidationError, main: Optional[Path], layers: Sequence[Layer], merged: _Merge,
             base: Optional[Path]) -> ConfigInvalid:
    overrides = merged.overrides
    several = len(layers) > 1
    if several:
        files = " + ".join(layer.label(base) for layer in layers)           # type: ignore[arg-type]
        where = f" ({files} plus overrides)" if overrides else f" ({files})"
    elif main is None:
        where = " (overrides)" if overrides else ""
    elif overrides:
        where = f" ({main} plus overrides)"
    else:
        where = f" in {main}"
    from ..cli.output import count

    problems = problem_lines(exc, overrides, merged.origins, base, name_files=several)
    how = {involved for _, involved, _ in problems}
    # Only a "set by" line is the override's fault. A section check that merely includes an
    # override may fail on the file's values: telling the operator to fix the override there
    # would blame the wrong place again. The advice reads the problem lines, so it goes after
    # them in the why (--verbose and the record): the default screen shows neither since the
    # 2026-12-18 redesign, and its next: (dfr config) says for each problem where to fix it.
    named = []
    if _SET_BY in how:
        named.append(f'where a line says "{_SET_BY}", fix it there, not in the file')
    if _INCLUDES in how:
        named.append(f'a line that says "{_INCLUDES}" checks the file and those overrides together: look at both')
    # How many, and dfr config, which shows each problem with its file, line and the edit that
    # fixes it (the 2026-12-07 output review, E9); the program with the file for another one, as
    # the service user (runnable.program_command), which a screen prints dfr --config NAME config
    # for a rehearsal's file (runnable.shown: S31 as batch D reopened it, STYLE rule 39).
    shows = dfr("config") if main is None or str(main) == HOST_CONFIG else program_command(str(main), "config")
    return ConfigInvalid(
        f"the configuration{where} is invalid: {count(len(problems), 'problem')}",
        why="\n".join([*(line for line, _, _ in problems), *named]),
        action=SEE_EACH_PROBLEM,
        commands=(shows,),
        problems=[problem for _, _, problem in problems],
    )


def format_validation_error(exc: ValidationError, origins: Mapping[Path_, str] | None = None) -> str:
    """One line per problem: ``path: message``, and the overrides involved (``origins``)."""
    return "\n".join(line for line, _, _ in problem_lines(exc, origins or {}))


def problem_lines(exc: ValidationError, overrides: Mapping[Path_, str],
                  origins: Optional[Mapping[Path_, Origin]] = None, base: Optional[Path] = None, *,
                  name_files: bool = False) -> list[tuple[str, str, Problem]]:
    """Each problem's line, how overrides are involved in it (_SET_BY, _INCLUDES or ""), and the
    problem with the origins of what it is about. ``name_files``: the line names the files and
    lines that set the key (with drop-ins, where the main file alone does not say which)."""
    lines = []
    for err in exc.errors():
        loc = tuple(str(part) for part in err["loc"])
        path = ".".join(loc) or "(top level)"
        kind = err["type"]
        if kind == "missing" or (err.get("input", "") is None and kind != "value_error"):
            message = "required value is missing"
        elif kind == "extra_forbidden":
            message = _unknown_key(loc)
        elif kind == "model_type":
            # pydantic says "valid dictionary or instance of CredentialsConfig": a class name.
            given = "a list" if isinstance(err.get("input"), (list, tuple)) else "a single value"
            message = f"must be a section (a mapping of keys), not {given}"
        else:
            message = err["msg"].removeprefix("Value error, ")
        note, how = _involved(loc, kind, overrides)
        found = _file_origins(loc, origins or {})
        if found and name_files and not note:
            note = f" ({_listed([_at(origin, base) for origin in found])})"
        involved = (*found, *_override_origins(loc, origins or {}))
        lines.append((f"{path}: {message}{note}", how, Problem(path, message, involved)))
    return lines


def _unknown_key(loc: Path_) -> str:
    model = paths.model_at(loc[:-1])
    near = paths.closest(loc[-1], list(model.model_fields)) if model is not None and loc else None
    return f"unknown key; did you mean {'.'.join((*loc[:-1], near))}?" if near else "unknown key; check the spelling"


def _file_origins(loc: Path_, origins: Mapping[Path_, Origin]) -> list[Origin]:
    """The files (one line each, in order) that set the value at ``loc``, a section holding it, or
    keys inside it."""
    found: dict[Path, Origin] = {}
    for key, origin in origins.items():
        if origin.kind != "file" or origin.file is None:
            continue
        if key[:len(loc)] == loc or loc[:len(key)] == key:
            first = found.get(origin.file)
            if first is None or (origin.line or 0) < (first.line or 0):
                found[origin.file] = origin
    return list(found.values())


def _at(origin: Origin, base: Optional[Path]) -> str:
    """``config.d/50-clone.yaml line 5``."""
    where = _relative(origin.file, base) if origin.file is not None else origin.label(base)
    return f"{where} line {origin.line}" if origin.line else where


def _override_origins(loc: Path_, origins: Mapping[Path_, Origin]) -> list[Origin]:
    return [origin for key, origin in origins.items() if origin.kind in ("environment", "set")
            and (key[:len(loc)] == loc or loc[:len(key)] == key)]


def _involved(loc: Path_, kind: str, origins: Mapping[Path_, str]) -> tuple[str, str]:
    """`` (set by ...)`` when an override wrote the reported key, or a section holding it, or created
    the unknown key; `` (includes ... from ...)`` when the reported section holds overridden keys.

    Both directions: an unknown key is reported where it starts (``concurency``) while the override
    names the whole path (``DFR__CONCURENCY__WORKERS``), and a section's own check (``concurrency``:
    workers × batch_bytes) is reported at the section."""
    if not loc:
        return "", ""
    set_by = [origin for segments, origin in origins.items()
              if loc[:len(segments)] == segments or (kind == "extra_forbidden" and segments[:len(loc)] == loc)]
    if set_by:
        return f" ({_SET_BY} {_listed(set_by)})", _SET_BY
    inside = [origin for segments, origin in origins.items() if segments[:len(loc)] == loc]
    if inside:
        return f" ({_INCLUDES} {'a value' if len(inside) == 1 else 'values'} from {_listed(inside)})", _INCLUDES
    return "", ""
