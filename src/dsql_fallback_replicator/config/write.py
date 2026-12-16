# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Writing the tool's drop-ins (``dfr config set``, ``dfr config set --by setup-clone``) and the
first configuration (``dfr configure``, ``install_main``).

``dfr config set`` takes ``KEY=VALUE`` (``KEY=null``: an explicit null), ``KEY+=ITEM`` and
``KEY-=ITEM`` (a list, or a list in a map of lists) and ``KEY=`` (take the key out of
``90-local.yaml``): ``parse_assignments`` (S17). The old verbs ``add``, ``remove`` and ``unset`` are
aliases that ``surface.rewrite`` turns into these forms before they get here; the inverse and the
refusals' commands are always printed as ``dfr config set`` takes them, whatever was typed.

The tool never rewrites the operator's ``config.yaml``. It writes whole files of its own in
``config.d``: ``90-local.yaml`` (merged into, key by key) and ``50-clone.yaml`` (replaced whole by
the clone's host step). Values are the model's typed values (D10), and a list is written whole
(D9: a later layer replaces a list). The write:

1. takes ``flock`` on ``config.d/.lock``, and creates ``config.d`` (0750, root:dfr) when it is
   missing; then loads the configuration again, so that two writers never lose each other's change;
2. writes ``.<name>.dfr-new``, fsyncs it, mode 0640, root:dfr when run as root (or ``owner``);
3. keeps the old file as ``<name>.bak``, then renames the new one into place;
4. loads the configuration again. If a value it wrote is not the effective one (a later layer, a
   ``DFR__`` variable or ``--set`` replaces it), or a file is not readable by dfr, it puts the
   previous file back and says which layer wins, with the command that takes it out (D11).
"""

from __future__ import annotations

import copy
import fcntl
import os
import secrets
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Optional

import yaml
from pydantic import TypeAdapter, ValidationError

from .. import envfile
from ..errors import ConfigError, ReplicatorError
from ..exit_codes import ExitCode
from ..runnable import Command, dfr, quote
from . import paths
from .layers import (
    CLONE_DROP_IN,
    LOCAL_DROP_IN,
    TOOL_DROP_INS,
    Layer,
    LoadedConfig,
    Origin,
    build,
    drop_in_dir,
    load_layers,
    normalized,
    parse_layer,
)
from .model import ReplicatorConfig
from .paths import FieldPath

Op = Literal["set", "add", "remove", "unset"]
# The keys dfr setup clone's host step writes (dfr config set --by setup-clone): config_cmd refuses others.
CLONE_KEYS = ("target.host", "target.credentials.secret_arn", "target.admin_credentials.secret_arn",
              "baseline.start", "baseline.cutover_at")
# The access script's record (dfr config set --by setup-access, batch F, NC-49): the only keys it
# writes, and keys no other writer may (config_cmd refuses them both ways).
ACCESS_KEYS = ("target.access.database", "target.access.reached", "target.access.ingress_rule",
               "target.access.ingress_group", "target.access.source_group", "target.access.port")
LOCK_NAME = ".lock"
BACKUP_SUFFIX = ".bak"

# The value a list item stands for in a refusal, when the operator gave none the command can use.
_ITEM = {"include_schemas": "<schema>", "exclude_tables": "<schema.table>", "exclude_columns": "<column>"}


@dataclass(frozen=True)
class Edit:
    op: Op
    path: FieldPath
    value: Any = None                      # typed by the model (TypeAdapter of the field)
    # An unset typed as KEY=: refused (exit 2, "nothing to take out") when 90-local.yaml does not
    # set the key. False for the unset alias (--if-set), which says so and exits 0 (S17).
    strict: bool = False

    @property
    def dotted(self) -> str:
        return self.path.dotted


@dataclass(frozen=True)
class Change:
    dotted: str
    before: Any
    after: Any
    before_origin: Origin
    after_origin: Origin


@dataclass(frozen=True)
class WriteResult:
    file: Path
    backup: Optional[Path]                 # None: nothing was there before (or nothing was written)
    changes: tuple[Change, ...]
    inverse: tuple[Command, ...]           # "to undo:" (D24); () for --by setup-clone
    loaded: LoadedConfig                   # the configuration as it loads now
    sections: tuple[str, ...]              # top-level sections whose effective values changed
    # One line per edit that changed nothing ("nothing changed: <key> is <value> already (<origin>)",
    # "nothing to unset: <key> comes from <origin>"); with no change at all nothing was written.
    notes: tuple[str, ...] = ()

    @property
    def written(self) -> bool:
        return bool(self.changes)


# --------------------------------------------------------------------------- what was typed

def value_text(value: Any) -> str:
    """A value as ``dfr config set`` takes it back: ``null``, ``true``, ``8``, ``2026-12-01T04:59:00Z``."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return TypeAdapter(datetime).dump_python(value, mode="json")
    return str(value)


def _typed(path: FieldPath, text: str) -> Any:
    """``text`` as the field's type (``"8"`` -> 8); the text itself when only the whole model can
    tell (a validator that runs first, such as log_level's capitals): plan() checks it there."""
    try:
        return TypeAdapter(path.item_type).validate_python(text)
    except (ValidationError, TypeError, ValueError):
        return text


def _item_word(path: FieldPath, given: str) -> str:
    """What a refusal's command fills in for the item: the operator's value when it is one item."""
    if given and not any(c in given for c in "[],{} "):
        return given
    return _ITEM.get(path.segments[1] if len(path.segments) > 1 else "", "<item>")


_ASSIGNMENT_FORMS = ("KEY=VALUE sets a value, KEY+=ITEM and KEY-=ITEM change a list, KEY= takes a key out of "
                     f"{LOCAL_DROP_IN}")


def parse_assignments(args: Sequence[str], *, strict: bool = True) -> list[Edit]:
    """The edits ``dfr config set ARG...`` asks for (S17, §7.2). Each argument is split at its
    first ``=``:

    - ``KEY=VALUE`` sets a single value; ``KEY=null`` writes an explicit null on an optional key;
      ``KEY=VALUE`` on a list is refused with ``KEY+=ITEM``.
    - ``KEY+=ITEM`` / ``KEY-=ITEM``: the trailing ``+`` or ``-`` is the operator when the key
      without it is a list or a list in a map of lists (add, remove). On a single value: refused
      ("+= and -= work on lists"); on a value the operator named (a column or a table of a map)
      ending in ``+`` or ``-``: refused as ambiguous ("put it in config.yaml").
    - ``KEY=``: take the key out of ``90-local.yaml``. ``strict`` (``dfr config set``): plan() and
      write() refuse it (exit 2) when ``90-local.yaml`` does not set the key; not ``strict`` (the
      ``unset`` alias): a note, exit 0, as before.

    A key set or taken out is named once: with another argument for the same key the command is
    refused (plan() weighs each edit against the values from before the command, so a second one
    would be judged against the wrong value, and so would its inverse). A list's ``+=`` and ``-=``
    may follow each other.

    ConfigError for an unknown key (with the closest one), a refused form, or no argument."""
    if not args:
        raise ConfigError("config set needs KEY=VALUE", why=_ASSIGNMENT_FORMS)
    edits = [_assignment(arg, strict) for arg in args]
    for edit in edits:
        same = [e for e in edits if e.path.segments == edit.path.segments]
        if len(same) > 1 and any(e.op in ("set", "unset") for e in same):
            raise ConfigError(f"{edit.dotted} is named more than once",
                              why="a key set or taken out is named once in a command (+= and -= may follow "
                              "each other on a list)")
    return edits


def _list_refused(path: FieldPath, text: str) -> ConfigError:
    return ConfigError(f"{path.dotted} is a list: = sets single values",
                       why="a list changes one item at a time: += adds one, -= takes one out",
                       action="to add an item",
                       commands=(dfr("config", "set", f"{path.dotted}+={_item_word(path, text)}"),))


def _assignment(arg: str, strict: bool) -> Edit:
    key, sep, text = arg.partition("=")
    if not sep:
        path = paths.resolve(key)
        if path.is_list:
            raise ConfigError(f"{arg} is not KEY+=ITEM", why="a list changes one item at a time: += adds one, "
                              "-= takes one out", action="to add an item",
                              commands=(dfr("config", "set", f"{path.dotted}+={_item_word(path, '')}"),))
        raise ConfigError(f"{arg} is not KEY=VALUE", why=_ASSIGNMENT_FORMS)
    stripped = key.rstrip()
    if stripped.endswith(("+", "-")):
        return _list_assignment(arg, stripped[:-1], stripped[-1], text)
    path = paths.resolve(key)
    if not text:
        return Edit("unset", path, strict=strict)
    if text == "null":
        if not path.optional:
            raise ConfigError(f"{path.dotted} cannot be null", why=f"it always has a value; {path.dotted}= takes it "
                              f"out of {LOCAL_DROP_IN} (the value below it applies again)")
        return Edit("set", path, None)
    if path.is_list:
        raise _list_refused(path, text)
    return Edit("set", path, _typed(path, text))


def _list_assignment(arg: str, bare: str, op: str, text: str) -> Edit:
    """``KEY+=ITEM`` or ``KEY-=ITEM``: ``bare`` is the key without its trailing ``op``."""
    try:
        path: Optional[FieldPath] = paths.resolve(bare)
        unknown: Optional[ConfigError] = None
    except ConfigError as exc:
        path, unknown = None, exc
    if path is not None and path.is_list:
        if not text:
            verb = "adds" if op == "+" else "takes out"
            raise ConfigError(f"{arg} names no item", why=f"{op}= {verb} one item: {path.dotted}{op}=ITEM")
        return Edit("add" if op == "+" else "remove", path, _typed(path, text))
    try:
        whole: Optional[FieldPath] = paths.resolve(bare + op)
    except ConfigError:
        whole = None
    if whole is not None and whole.is_named_value:
        raise ConfigError(f"{arg} is ambiguous",
                          why=f"{op}= works on lists, and {whole.segments[-1]} ends in {op}: dfr config set cannot "
                          "tell a name that ends in + or - from += and -=",
                          action="put it in config.yaml: the tool does not write such a name")
    if whole is not None and whole.is_list:
        raise _list_refused(whole, text)
    if path is None:
        assert unknown is not None
        raise unknown
    commands = (dfr("config", "set", f"{path.dotted}={text}"),) if text else ()
    raise ConfigError(f"{path.dotted} is a single value: += and -= work on lists",
                      action="to set it" if commands else None, commands=commands)


# --------------------------------------------------------------------------- planning

def _get(data: Any, segments: tuple[str, ...]) -> tuple[bool, Any]:
    for segment in segments:
        if not isinstance(data, dict) or segment not in data:
            return False, None
        data = data[segment]
    return True, data


def _put(data: dict[str, Any], segments: tuple[str, ...], value: Any) -> None:
    node = data
    for segment in segments[:-1]:
        child = node.get(segment)
        if not isinstance(child, dict):
            child = node[segment] = {}
        node = child
    node[segments[-1]] = value


def _delete(data: dict[str, Any], segments: tuple[str, ...]) -> None:
    """Take the key out, and the sections it leaves empty."""
    trail = [data]
    for segment in segments[:-1]:
        trail.append(trail[-1][segment])
    del trail[-1][segments[-1]]
    for depth in range(len(segments) - 1, 0, -1):
        if trail[depth]:
            break
        del trail[depth - 1][segments[depth - 1]]


def _data_leaves(data: Any, prefix: tuple[str, ...] = ()) -> Iterator[tuple[str, ...]]:
    if isinstance(data, dict) and data:
        for key, value in data.items():
            yield from _data_leaves(value, (*prefix, str(key)))
    elif prefix:
        yield prefix


def _ordered(data: dict[str, Any], prefix: tuple[str, ...] = ()) -> dict[str, Any]:
    """Sections and keys in the model's order (the example's), maps in the order given."""
    model = paths.model_at(prefix)
    order = list(model.model_fields) if model is not None else []
    keys = sorted(data, key=lambda k: order.index(k) if k in order else len(order))
    return {k: _ordered(data[k], (*prefix, k)) if isinstance(data[k], dict) and model is not None else data[k]
            for k in keys}


def header(written_by: str, at: datetime, user: Optional[str]) -> str:
    """The tool's three header lines (``config show`` reads the first back, layers.HEADER)."""
    how = f"as {user}" if user and user != "root" else "through Session Manager"
    when = at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return (f"# dsql-fallback-replicator: written by {written_by} on {when} {how}.\n"
            "# The tool rewrites this file whole: do not edit it. To change a value: dfr config set KEY=VALUE;\n"
            "# dfr config KEY shows which file sets it.\n")


def render(data: dict[str, Any], head: str) -> str:
    """The drop-in's text: the header, then the values (``yaml.safe_dump``)."""
    if not data:
        return head
    return head + yaml.safe_dump(_ordered(data), sort_keys=False, default_flow_style=False, allow_unicode=True,
                                 width=1000)


@dataclass
class _Plan:
    data: dict[str, Any]
    loaded: LoadedConfig
    changes: tuple[Change, ...]
    changed: list[Edit] = field(default_factory=list)       # the edits that change something
    notes: list[str] = field(default_factory=list)
    text: str = ""
    old: dict[str, Any] = field(default_factory=dict)       # the drop-in's data before


def _origin_text(origin: Origin, loaded: LoadedConfig) -> str:
    return "the default" if origin.kind == "default" else origin.label(loaded.base)


def _layers_with(loaded: LoadedConfig, layer: Layer) -> list[Layer]:
    """The loaded layers with ``layer`` in place of its file, or added in name order."""
    main, drop_ins = loaded.layers[0], [d for d in loaded.drop_ins() if d.path.name != layer.path.name]
    drop_ins.append(layer)
    drop_ins.sort(key=lambda d: os.fsencode(d.path.name))
    return [main, *drop_ins]


def _nothing_to_take_out(loaded: LoadedConfig, drop_in: str, edit: Edit) -> ConfigError:
    """S17: ``KEY=`` for a key the drop-in does not set (exit 2), with ``KEY=null`` when the key
    takes a null, has a value now, and a null in the drop-in would replace it (the default's or a
    file's: the tool's drop-ins load last; not a variable's or ``--set``'s, where D11 refuses it)."""
    segments, key = edit.path.segments, edit.dotted
    origin = loaded.origin_of(segments)
    directory = drop_in_dir(loaded.inputs.path if loaded.inputs is not None else loaded.path)
    where = "it has its default" if origin.kind == "default" else f"{origin.label(loaded.base)} sets it"
    commands: tuple[Command, ...] = ()
    if edit.path.optional and origin.kind in ("default", "file") and loaded.value_of(segments) is not None:
        commands = (dfr("config", "set", f"{key}=null"),)
    over = "the default" if origin.kind == "default" else f"{origin.label(loaded.base).split(':', 1)[0]}'s"
    return ConfigError(f"nothing to take out: {directory.name}/{drop_in} does not set {key} ({where})",
                       why=f"KEY= takes a key out of {drop_in}",
                       action=f"to set no value over {over}" if commands else None, commands=commands)


def _edited(loaded: LoadedConfig, *, drop_in: str, edits: Sequence[Edit], replace: bool) -> _Plan:
    """The drop-in's data with ``edits`` made one after the other, the edits that change it and the
    notes; nothing rendered or validated yet. ConfigError for a strict ``KEY=`` with nothing to
    take out when its turn comes (an earlier edit of the same command may set the key, or a set
    that changes nothing leave it unset)."""
    if drop_in not in TOOL_DROP_INS:
        raise ValueError(f"the tool writes {', '.join(TOOL_DROP_INS)}, not {drop_in!r}")
    current = loaded.layer(drop_in)
    old = copy.deepcopy(current.data) if current is not None else {}
    data: dict[str, Any] = {} if replace else copy.deepcopy(old)
    plan = _Plan(data, loaded, (), old=old)
    for edit in edits:
        segments, key = edit.path.segments, edit.dotted
        origin = loaded.origin_of(segments)
        effective = loaded.value_of(segments)
        here, mine = _get(data, segments)
        if edit.op == "set":
            value = normalized(segments, edit.value)
            if not replace and normalized(segments, effective) == value:
                plan.notes.append(f"nothing changed: {key} is {value_text(value)} already "
                                  f"({_origin_text(origin, loaded)})")
                continue
            _put(data, segments, value)
        elif edit.op in ("add", "remove"):
            base = list(mine if here and isinstance(mine, list) else (effective or []))
            item = edit.value
            if edit.op == "add" and item in base:
                plan.notes.append(f"nothing changed: {key} has {item} already ({_origin_text(origin, loaded)})")
                continue
            if edit.op == "remove" and item not in base:
                plan.notes.append(f"nothing changed: {key} does not have {item} ({_origin_text(origin, loaded)})")
                continue
            _put(data, segments, base + [item] if edit.op == "add" else [x for x in base if x != item])
        else:
            if not here and edit.strict and not replace:
                raise _nothing_to_take_out(loaded, drop_in, edit)
            if not here:
                plan.notes.append(f"nothing to unset: {key} comes from {_origin_text(origin, loaded)}")
                continue
            _delete(data, segments)
        plan.changed.append(edit)
    return plan


def _plan(loaded: LoadedConfig, *, drop_in: str, edits: Sequence[Edit], replace: bool, head: str) -> _Plan:
    plan = _edited(loaded, drop_in=drop_in, edits=edits, replace=replace)
    data = plan.data
    if not plan.changed and not replace:
        return plan
    directory = drop_in_dir(loaded.inputs.path if loaded.inputs is not None else loaded.path)
    target = directory / drop_in
    environ = loaded.inputs.environ if loaded.inputs is not None else {}
    overrides = loaded.inputs.overrides if loaded.inputs is not None else ()
    for _ in range(2):                    # the second pass writes the model's typed values (D10)
        plan.text = render(data, head)
        layer = parse_layer(target, plan.text, drop_in=True)
        after = build(loaded.path, _layers_with(loaded, layer), environ=environ, overrides=overrides,
                      inputs=loaded.inputs)
        typed = False
        for edit in plan.changed:
            if edit.op == "set" and after.origin_of(edit.path.segments).file == target:
                value = after.value_of(edit.path.segments)
                if _get(data, edit.path.segments)[1] != value:
                    _put(data, edit.path.segments, value)
                    typed = True
        if not typed:
            break
    plan.loaded = after
    plan.changes = _changes(loaded, after, plan, replace)
    return plan


def _changes(before: LoadedConfig, after: LoadedConfig, plan: _Plan, replace: bool) -> tuple[Change, ...]:
    # A list's += and -= may name it more than once: one change per key.
    keys: list[tuple[str, ...]] = list(dict.fromkeys(edit.path.segments for edit in plan.changed))
    if replace:
        keys += [k for k in _data_leaves(plan.old) if k not in keys]
    found = []
    for segments in keys:
        was, now = before.value_of(segments), after.value_of(segments)
        was_from, now_from = before.origin_of(segments), after.origin_of(segments)
        if was != now or (was_from.kind, was_from.file) != (now_from.kind, now_from.file):
            found.append(Change(".".join(segments), was, now, was_from, now_from))
    return tuple(found)


def _sections(changes: Sequence[Change]) -> tuple[str, ...]:
    """The top-level sections whose effective values ``changes`` changed, in model order
    (``digest.touches_init`` takes them): a value that only moved to another file changes nothing run does."""
    tops = {change.dotted.split(".", 1)[0] for change in changes if change.before != change.after}
    return tuple(name for name in ReplicatorConfig.model_fields if name in tops)


def plan(loaded: LoadedConfig, *, drop_in: str, edits: Sequence[Edit], replace: bool = False
         ) -> tuple[dict[str, Any], LoadedConfig, tuple[Change, ...]]:
    """The drop-in's new data, the configuration as it would load with it, and what would change.
    Validates the whole merged model with the candidate file and writes nothing; ConfigError (with
    the candidate's file and lines) when it would be invalid. ``replace``: the file is written whole
    from ``edits`` alone (``50-clone.yaml``)."""
    found = _plan(loaded, drop_in=drop_in, edits=edits, replace=replace,
                  head=header("dfr config set", datetime.now(timezone.utc), None))
    return found.data, found.loaded, found.changes


@dataclass(frozen=True)
class Preview:
    """What ``write()`` would do, found without writing anything (the question's preview, S17)."""

    file: Path                             # the drop-in it would write
    writes: bool                           # False: no edit changes anything (``notes`` says so)
    changes: tuple[Change, ...]            # what would change: the effective values, or their file
    inverse: tuple[Command, ...]           # what would undo it ("to undo:"); () for 50-clone.yaml
    notes: tuple[str, ...] = ()            # one line per edit that would change nothing
    exists: bool = False                   # the drop-in is there already (the write keeps it as .bak)


def preview(loaded: LoadedConfig, *, drop_in: str, edits: Sequence[Edit], replace: bool = False) -> Preview:
    """What ``write(loaded, drop_in=…, edits=…, replace=…)`` would change, found as ``write`` finds
    it, with nothing written (no ``config.d``, no lock). The refusals ``write`` would make come
    here, before the question: a strict ``KEY=`` with nothing to take out (ConfigError, exit 2),
    a configuration that would be invalid (ConfigError), and a value a later layer would replace
    (D11: ReplicatorError, exit 1, "nothing was written")."""
    directory = drop_in_dir(loaded.inputs.path if loaded.inputs is not None else loaded.path)
    target = directory / drop_in
    exists = loaded.layer(drop_in) is not None
    planned = _plan(loaded, drop_in=drop_in, edits=edits, replace=replace,
                    head=header("dfr config set", datetime.now(timezone.utc), None))
    notes = list(planned.notes)
    if not planned.changed or (replace and planned.data == planned.old):
        if planned.changed:
            notes.append(f"nothing changed: {directory.name}/{drop_in} has these values already")
        return Preview(target, False, (), (), tuple(notes), exists)
    refused = _not_in_effect(planned.loaded, target, planned.changed, written=False)
    if refused is not None:
        raise refused
    if planned.data == planned.old:     # edits that cancel out (k+=x k-=x): the file as it is, nothing to ask
        notes.append(f"nothing changed: {directory.name}/{drop_in} has these values already")
        return Preview(target, False, (), (), tuple(notes), exists)
    inverse = () if replace or drop_in == CLONE_DROP_IN else _inverse(planned)
    return Preview(target, True, planned.changes, inverse, tuple(notes), exists)


# An edit as dfr config set writes it: the operator before the =.
_SET_FORM = {"set": "=", "add": "+=", "remove": "-=", "unset": "="}


def _commands(steps: Sequence[tuple[Op, str, Optional[str]]]) -> tuple[Command, ...]:
    """The printed command for ``steps`` (op, key, value text): one ``dfr config set`` with every
    argument (``K=V``, ``K+=I``, ``K-=I``, ``K=``), in order (checked as a whole), none dropped:
    ``K+=a K-=a K+=a`` is not ``K+=a K-=a``."""
    arguments = [f"{key}{_SET_FORM[op]}{value if op != 'unset' else ''}" for op, key, value in steps]
    return (dfr("config", "set", *arguments),) if arguments else ()


def _inverse(plan: _Plan) -> tuple[Command, ...]:
    """The command that puts the drop-in back as it was, key by key, last edit first (D24), as
    ``dfr config set`` takes it, even when an alias was typed (``dfr config set
    baseline.cutover_at= baseline.start=``): every argument in one command, checked as a whole, as
    keys that depend on each other (``baseline.start: at-timestamp`` needs ``cutover_at``) would
    fail one by one."""
    steps: list[tuple[Op, str, Optional[str]]] = []
    for edit in reversed(plan.changed):
        key, segments = edit.dotted, edit.path.segments
        had, old = _get(plan.old, segments)
        if edit.op == "set":
            steps.append(("set", key, value_text(old)) if had else ("unset", key, None))
        elif edit.op == "add":
            steps.append(("remove", key, value_text(edit.value)))
        elif edit.op == "remove":
            steps.append(("add", key, value_text(edit.value)))
        elif isinstance(old, list):
            now = plan.loaded.value_of(segments) or []
            steps += [("add", key, value_text(item)) for item in old if item not in now]
            steps += [("remove", key, value_text(item)) for item in now if item not in old]
        else:
            steps.append(("set", key, value_text(old)))
    return _commands(steps)


# --------------------------------------------------------------------------- writing

@contextmanager
def _locked(directory: Path) -> Iterator[None]:
    fd = os.open(directory / LOCK_NAME, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)                    # closing drops the lock


def make_dir(directory: Path, owner: Optional[tuple[int, int]]) -> None:
    """A drop-in directory, 0750 with ``owner`` (the service's, root:dfr, when None and root),
    unless it is there; what the first write into it makes (and ``configure --rehearsal``)."""
    if directory.is_dir():
        return
    try:
        os.mkdir(directory, 0o750)
    except FileExistsError:                # another writer made it first
        return
    owner = owner if owner is not None else envfile.service_owner()
    if owner is not None:
        os.chown(directory, *owner)
    os.chmod(directory, 0o750)
    envfile.sync_dir(directory.parent)


def _restore(target: Path, backup: Optional[Path], owner: Optional[tuple[int, int]]) -> None:
    """Put the previous file back (none: take the new one out)."""
    if backup is None:
        try:
            target.unlink()
        except FileNotFoundError:
            pass
        envfile.sync_dir(target.parent)
        return
    envfile.atomic_write(target, backup.read_bytes(), mode=0o640, owner=owner)


def _not_in_effect(after: LoadedConfig, target: Path, edits: Sequence[Edit], *,
                   written: bool = True) -> Optional[ReplicatorError]:
    """D11: each value written must be the effective one. The error names the layer that wins, with
    the ``dfr config set KEY=`` that takes the key out of 90-local.yaml when that is the one.
    ``written`` False: the preview found it, before anything was written."""
    lost = [(edit, after.origin_of(edit.path.segments)) for edit in edits if edit.op != "unset"]
    lost = [(edit, origin) for edit, origin in lost if origin.kind != "file" or origin.file != target]
    if not lost:
        return None
    edit, winner = lost[0]
    label = winner.label(after.base)
    commands: list[Command] = []
    if winner.drop_in == LOCAL_DROP_IN:
        action = f"{LOCAL_DROP_IN} sets it too and comes later: take it out there, then write it again"
        keys = dict.fromkeys(e.dotted for e, o in lost if o.drop_in == LOCAL_DROP_IN)     # each taken out once
        commands = list(_commands([("unset", key, None) for key in keys]))
    elif winner.kind == "environment" and winner.file is not None:
        action = (f"the variable {winner.name} in {winner.file} (line {winner.line}) replaces it: take that line "
                  "out, then write it again")
        commands = [Command(f"sudoedit {quote(str(winner.file))}")]
    elif winner.kind == "environment":
        action = f"the variable {winner.name} of this shell replaces it: unset it, then write it again"
        commands = [Command(f"unset {winner.name}")]
    elif winner.kind == "set":
        action = f"{winner.name} on this command line replaces it: leave it out"
    else:
        action = f"{label} replaces it"
    others = "" if len(lost) == 1 else f"; also not in effect: {', '.join(e.dotted for e, _ in lost[1:])}"
    why = f"the previous {target.name} was put back: nothing changed" if written else "nothing was written"
    return ReplicatorError(f"{edit.dotted} is not in effect: {label} sets it and comes later",
                           why=f"{why}{others}",
                           action=action, commands=commands, exit_code=ExitCode.RUNTIME_ERROR)


def write(loaded: LoadedConfig, *, drop_in: str, edits: Sequence[Edit], replace: bool = False,
          written_by: str, user: Optional[str], now: Optional[datetime] = None,
          owner: Optional[tuple[int, int]] = None) -> WriteResult:
    """Write the drop-in ``drop_in`` (``90-local.yaml`` merged into, or ``50-clone.yaml`` whole with
    ``replace``) with ``edits``, the steps of the module's docstring. ``written_by``: the header's
    command (``dfr config set``, ``dfr setup clone``); ``user``: ``SUDO_USER`` (the header says
    ``as <user>``, or ``through Session Manager`` for none or root). ``owner``: (uid, gid) of the
    files instead of root:dfr.
    Nothing is written when no edit changes anything (``notes`` says so); a strict ``KEY=`` for a
    key the drop-in does not set is refused before anything is written, ``config.d`` included."""
    if loaded.inputs is None or loaded.inputs.candidate:
        raise ValueError("write() needs a configuration loaded from its own file (not a candidate)")
    inputs = loaded.inputs
    directory = drop_in_dir(inputs.path)
    target = directory / drop_in
    head = header(written_by, now or datetime.now(timezone.utc), user)
    _edited(loaded, drop_in=drop_in, edits=edits, replace=replace)    # S17's refusal before config.d is made
    make_dir(directory, owner)
    with _locked(directory):
        fresh = load_layers(inputs.path, environ=inputs.environ, overrides=inputs.overrides,
                            check_permissions=inputs.check_permissions)
        planned = _plan(fresh, drop_in=drop_in, edits=edits, replace=replace, head=head)
        # The file is written when its data changes, even when a later layer keeps the effective
        # value the same: the check below then says which one wins (D11).
        if not planned.changed or (replace and planned.data == planned.old):
            if planned.changed:            # replace: the file has these values already
                planned.notes.append(f"nothing changed: {directory.name}/{drop_in} has these values already")
            return WriteResult(target, None, (), (), fresh, (), tuple(planned.notes))
        backup: Optional[Path] = None
        if target.exists():
            backup = target.with_name(target.name + BACKUP_SUFFIX)
            envfile.atomic_write(backup, target.read_bytes(), mode=0o640, owner=owner)
        envfile.atomic_write(target, planned.text.encode("utf-8"), mode=0o640, owner=owner)
        try:
            after = load_layers(inputs.path, environ=inputs.environ, overrides=inputs.overrides,
                                check_permissions=inputs.check_permissions)
        except ConfigError:
            _restore(target, backup, owner)
            raise
        refused = _not_in_effect(after, target, planned.changed)
        if refused is not None:
            _restore(target, backup, owner)
            raise refused
    inverse = () if replace or drop_in == CLONE_DROP_IN else _inverse(planned)
    changes = _changes(fresh, after, planned, replace)
    return WriteResult(target, backup, changes, inverse, after, _sections(changes), tuple(planned.notes))


# --------------------------------------------------------------------------- the first configuration

def _unlink(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        pass


def install_main(path: Path | str, text: str, *, mode: int = 0o640, owner: Optional[tuple[int, int]],
                 environ: Optional[Mapping[str, str]] = None, check_permissions: bool = True) -> LoadedConfig:
    """Install ``text`` as the configuration ``path``, never over a file there (S16, §6.2 step 4).

    A temporary file in the same directory (``O_CREAT|O_EXCL``, never through a symlink), written,
    with ``mode`` and ``owner`` ((uid, gid), root:dfr under the wrapper; None: the caller's, no
    chown), fsynced; then ``os.link`` to ``path``, which fails when ``path`` exists (no clobber);
    the temporary file unlinked whatever happens, the directory fsynced; then the configuration
    loaded as run would read it (``environ``: the process's by default). A configuration that does
    not load removes the new file and raises.

    ReplicatorError (exit 1, nothing written) when ``path`` exists, before or by the time of the
    link; an OSError when the directory cannot be written (the caller says where to write instead)."""
    path = Path(path)
    if os.path.lexists(path):
        raise ReplicatorError(f"{path} exists already: nothing was written",
                              why="dfr configure never writes over a configuration", kind="refused",
                              exit_code=ExitCode.RUNTIME_ERROR)
    temp = path.with_name(f".{path.name}.{secrets.token_hex(4)}.dfr-new")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        try:
            if owner is not None:
                os.fchown(fd, *owner)
            os.fchmod(fd, mode)
            view = memoryview(text.encode("utf-8"))
            while view:
                view = view[os.write(fd, view):]
            os.fsync(fd)
        finally:
            os.close(fd)
        try:
            os.link(temp, path)
        except FileExistsError:
            raise ReplicatorError("a configuration appeared meanwhile: nothing was written",
                                  why=f"{path} was written by someone else after dfr configure looked",
                                  kind="refused", exit_code=ExitCode.RUNTIME_ERROR) from None
    finally:
        _unlink(temp)
        envfile.sync_dir(path.parent)
    try:
        return load_layers(path, environ=environ, check_permissions=check_permissions)
    except Exception:
        _unlink(path)
        envfile.sync_dir(path.parent)
        raise
