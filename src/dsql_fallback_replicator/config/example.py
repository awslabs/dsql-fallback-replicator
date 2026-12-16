# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Render a commented example configuration from the model (``configure --example``)."""

from __future__ import annotations

import textwrap
import types
from typing import Any, Literal, Optional, Union, get_args, get_origin

import yaml
from pydantic import BaseModel

from .model import ReplicatorConfig

_WIDTH = 92

# Sections written commented out, and why. baseline: dfr setup clone's script writes cutover_at and
# start: at-timestamp into config.d/50-clone.yaml, and the defaults (declared, trim-horizon, no
# cutover_at) are what init refuses for a clone.
COMMENTED_OUT = {
    "baseline": "Commented out on purpose: on the cut over day the script of dfr setup clone writes cutover_at "
                "and start: at-timestamp into config.d/50-clone.yaml, which comes after this file. A declared "
                "baseline without them fails init. Write it yourself only for a clone made by hand (cutover_at "
                "and start: at-timestamp) or a snapshot baseline (mode: snapshot).",
}


def render_example_config() -> str:
    lines = [
        "# dsql-fallback-replicator configuration",
        "# Generated from the configuration model by dfr configure --example.",
        "# Fill in every value marked REQUIRED. Everything else has a conservative default;",
        "# change a default only for the reason given in its comment.",
        "# Once it is installed, the tool never rewrites this file: dfr config set section.key=value",
        "# writes config.d/90-local.yaml, which comes after it (dfr config section.key says",
        "# which file sets a value). DFR__SECTION__KEY=value and --set section.key=value override both.",
    ]
    _render(ReplicatorConfig, 0, lines)
    return "\n".join(lines) + "\n"


def _render(model: type[BaseModel], indent: int, out: list[str]) -> None:
    pad = " " * indent
    for name, field in model.model_fields.items():
        if indent == 0:
            out.append("")
        for line in textwrap.wrap(field.description or "", width=max(40, _WIDTH - indent - 2)):
            out.append(f"{pad}# {line}")
        choices = _literal_choices(field.annotation)
        if choices:
            out.append(f"{pad}# one of: {' | '.join(choices)}")
        nested = _model_type(field.annotation)
        if field.is_required():
            out.append(f"{pad}{name}:  # REQUIRED")
            if nested is not None:
                _render(nested, indent + 2, out)
            continue
        default = field.get_default(call_default_factory=True)
        if indent == 0 and name in COMMENTED_OUT:
            for line in textwrap.wrap(COMMENTED_OUT[name], width=_WIDTH - 2):
                out.append(f"# {line}")
            section = [f"{name}:"]
            _render(nested, 2, section)                 # type: ignore[arg-type]
            out += [f"# {line}" for line in section]
        elif nested is not None and default is not None:
            out.append(f"{pad}{name}:")
            _render(nested, indent + 2, out)
        else:
            out.append(f"{pad}{name}: {_scalar(default)}")


def _unwrap_optional(annotation: Any) -> Any:
    if get_origin(annotation) in (Union, types.UnionType):
        args = [arg for arg in get_args(annotation) if arg is not type(None)]
        if len(args) == 1:
            return args[0]
    return annotation


def _model_type(annotation: Any) -> Optional[type[BaseModel]]:
    inner = _unwrap_optional(annotation)
    if isinstance(inner, type) and issubclass(inner, BaseModel):
        return inner
    return None


def _literal_choices(annotation: Any) -> Optional[list[str]]:
    inner = _unwrap_optional(annotation)
    if get_origin(inner) is Literal:
        return [str(arg) for arg in get_args(inner)]
    return None


def _scalar(value: Any) -> str:
    dumped = yaml.safe_dump(value, default_flow_style=True, width=1000)
    return dumped.removesuffix("\n...\n").strip()
