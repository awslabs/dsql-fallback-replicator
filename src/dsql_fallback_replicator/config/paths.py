# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Key paths of the configuration, as ``dfr config`` takes them (``observability.log_level``).

``dfr config set`` reads a trailing ``+`` or ``-`` of a key as its operator (``KEY+=ITEM``) when the
key without it is a list (``config.write.parse_assignments``).

A path walks the model's sections. The maps of the mapping section are keyed by ``schema.table``,
which takes two dotted segments and is one key (``mapping.exclude_columns.app.orders``); the maps
of a table's columns (``column_overrides``, ``column_expressions``) add one column segment
(``mapping.column_overrides.app.orders.total``).
"""

from __future__ import annotations

import difflib
import types
from dataclasses import dataclass
from typing import Any, Literal, Optional, Union, get_args, get_origin

from pydantic import BaseModel

from ..errors import ConfigError
from ..runnable import dfr
from .model import ReplicatorConfig

Kind = Literal["scalar", "list", "map_list", "map_scalar", "map_map"]


@dataclass(frozen=True)
class FieldPath:
    """A key that holds a value: a scalar, a list, or an entry of a map."""

    segments: tuple[str, ...]              # ("mapping", "exclude_columns", "app.orders")
    kind: Kind
    item_type: Any                         # the annotation of a value (scalar, map entry) or of a list's item
    optional: bool                         # None is a valid value

    @property
    def dotted(self) -> str:
        return ".".join(self.segments)

    @property
    def is_list(self) -> bool:
        """What ``+=`` and ``-=`` (add and remove) work on: a list, or a list in a map of lists."""
        return self.kind in ("list", "map_list")

    @property
    def is_named_value(self) -> bool:
        """A single value whose last segment the operator named (a table of ``table_overrides``, a
        column of ``column_overrides``): a name that may end in ``+`` or ``-``, which ``KEY+=``
        cannot be told from (``dfr config set`` refuses it as ambiguous)."""
        return self.kind in ("map_scalar", "map_map")


def _unwrap(annotation: Any) -> tuple[Any, bool]:
    """``Optional[X]`` -> (X, True); anything else -> (it, False)."""
    if get_origin(annotation) in (Union, types.UnionType):
        args = [arg for arg in get_args(annotation) if arg is not type(None)]
        if len(args) == 1 and len(args) < len(get_args(annotation)):
            return args[0], True
    return annotation, False


def _model(annotation: Any) -> Optional[type[BaseModel]]:
    inner, _ = _unwrap(annotation)
    return inner if isinstance(inner, type) and issubclass(inner, BaseModel) else None


def shape(annotation: Any) -> tuple[str, Any]:
    """What a field holds: ("model", cls), ("list", item), ("map_list", item), ("map_map", item),
    ("map_scalar", value) or ("scalar", annotation)."""
    model = _model(annotation)
    if model is not None:
        return "model", model
    inner, _ = _unwrap(annotation)
    origin = get_origin(inner)
    if origin is list:
        return "list", get_args(inner)[0]
    if origin is dict:
        value = get_args(inner)[1]
        value_origin = get_origin(value)
        if value_origin is list:
            return "map_list", get_args(value)[0]
        if value_origin is dict:
            return "map_map", get_args(value)[1]
        return "map_scalar", value
    return "scalar", annotation


def model_at(segments: tuple[str, ...]) -> Optional[type[BaseModel]]:
    """The section model at ``segments`` (``()`` is the whole configuration), or None."""
    model: type[BaseModel] = ReplicatorConfig
    for segment in segments:
        field = model.model_fields.get(segment)
        if field is None:
            return None
        nested = _model(field.annotation)
        if nested is None:
            return None
        model = nested
    return model


def _key_words(kind: str) -> int:
    """How many dotted words the map key takes after a map field: schema.table, plus the column."""
    return {"map_list": 2, "map_scalar": 2, "map_map": 3}.get(kind, 0)


def split(dotted: str) -> tuple[str, ...]:
    """The key path of ``dotted`` as the files hold it: a map's ``schema.table`` is one segment.
    Walks as far as the model goes; words past a value or an unknown key stay one segment each."""
    words = dotted.split(".")
    model: Optional[type[BaseModel]] = ReplicatorConfig
    segments: list[str] = []
    index = 0
    while index < len(words):
        word = words[index]
        field = model.model_fields.get(word) if model is not None else None
        segments.append(word)
        index += 1
        if field is None:
            model = None
            continue
        kind, inner = shape(field.annotation)
        if kind == "model":
            model = inner
            continue
        model = None
        rest = words[index:]
        if kind in ("map_list", "map_scalar", "map_map") and len(rest) >= 2:
            segments.append(".".join(rest[:2]))
            index += 2
            if kind == "map_map" and index < len(words):
                segments.append(".".join(words[index:]))
                index = len(words)
    return tuple(segments)


def leaf_paths() -> list[str]:
    """Every key that holds a value, in model order; a map is named by its field
    (``mapping.exclude_columns``): its keys are the tables."""
    found: list[str] = []

    def walk(model: type[BaseModel], prefix: str) -> None:
        for name, field in model.model_fields.items():
            kind, inner = shape(field.annotation)
            if kind == "model":
                walk(inner, f"{prefix}{name}.")
            else:
                found.append(f"{prefix}{name}")

    walk(ReplicatorConfig, "")
    return found


def closest(dotted: str, candidates: Optional[list[str]] = None) -> Optional[str]:
    """The key most like ``dotted`` (difflib, cutoff 0.6), or None."""
    matches = difflib.get_close_matches(dotted, candidates if candidates is not None else leaf_paths(), n=1,
                                        cutoff=0.6)
    return matches[0] if matches else None


def unknown(what: str, dotted: str) -> ConfigError:
    """``what``, for a key no setting has: the closest key when there is one; else the sections and
    the command that lists a section's settings with their values (the typed key's section when
    its first word is one, target as the example otherwise), never the 304 lines of ``configure
    --example`` for one name (the 2026-12-07 output review, finding CFG-3). dfr config KEY and dfr
    config set KEY=VALUE say it alike."""
    near = closest(dotted)
    if near is not None:
        return ConfigError(what, why=f"did you mean {near}?")
    first = dotted.split(".", 1)[0]
    if first in ReplicatorConfig.model_fields:
        return ConfigError(what, why="check the spelling", action=f"the settings of {first}, with their values",
                           commands=(dfr("config", first),))
    return ConfigError(what, why=f"the sections are {', '.join(ReplicatorConfig.model_fields)}",
                       action="a section's settings, with their values", commands=(dfr("config", "target"),))


def _unknown(dotted: str) -> ConfigError:
    return unknown(f"{dotted} is not a configuration key", dotted)


def resolve(dotted: str) -> FieldPath:
    """The key ``dotted`` names. ConfigError for an unknown key (with the closest one), a section,
    a map without its table, or a table key that is not schema.table."""
    dotted = dotted.strip()
    if not dotted or any(not word for word in dotted.split(".")):
        raise ConfigError(f"{dotted or '(empty)'} is not a configuration key", why="a key is section.key")
    words = dotted.split(".")
    model: type[BaseModel] = ReplicatorConfig
    segments: list[str] = []
    index = 0
    while index < len(words):
        word = words[index]
        field = model.model_fields.get(word)
        if field is None:
            raise _unknown(dotted)
        segments.append(word)
        index += 1
        kind, inner = shape(field.annotation)
        if kind == "model":
            if index == len(words):
                raise ConfigError(f"{dotted} is a section, not a key",
                                  why=f"name one of its keys: {', '.join(inner.model_fields)}")
            model = inner
            continue
        rest = words[index:]
        need = _key_words(kind)
        if kind in ("scalar", "list"):
            if rest:
                raise _unknown(dotted)
            _, optional = _unwrap(field.annotation)
            item = inner if kind == "list" else field.annotation
            return FieldPath(tuple(segments), kind, item, optional)   # type: ignore[arg-type]
        if len(rest) != need:
            form = "<schema.table>.<column>" if kind == "map_map" else "<schema.table>"
            raise ConfigError(f"{dotted} does not name an entry of {'.'.join(segments)}",
                              why=f"its keys are tables: {'.'.join(segments)}.{form}")
        segments.append(".".join(rest[:2]))
        if kind == "map_map":
            segments.append(rest[2])
        return FieldPath(tuple(segments), kind, inner, False)          # type: ignore[arg-type]
    raise _unknown(dotted)


def parse_assignment(text: str) -> tuple[FieldPath, str]:
    """``a.b=c`` -> (the path of a.b, "c"). The ``=`` is required; the value is kept as typed."""
    key, sep, value = text.partition("=")
    if not sep:
        raise ConfigError(f"{text} is not KEY=VALUE", why="write the key, =, and its value: concurrency.workers=8")
    return resolve(key), value
