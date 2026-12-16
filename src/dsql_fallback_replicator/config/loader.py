# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Load the configuration: the file, its drop-ins (``config.d``), ``DFR__*`` environment variables
and ``--set`` values.

Precedence, lowest to highest: file < drop-ins (name order) < environment < ``--set``
(``config/layers.py`` says how the layers merge and where each value comes from).

Environment variables use double underscores between path segments:
``DFR__CONCURRENCY__WORKERS=2`` sets ``concurrency.workers``. ``--set`` uses dots:
``--set concurrency.workers=2``. Both carry scalar values only; lists and maps belong in
the files. Values stay strings and the model converts them, so YAML 1.1 surprises
(``on`` becoming ``true``) cannot happen.

A validation error that an override caused names the override, never its value: the file
it would otherwise blame does not contain the key. With drop-ins, each problem names the file and
line that set the key. A key given twice in one file is refused, because YAML keeps only the last
and the first would be ignored without a word; the same key in two files is what drop-ins are for.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Optional

from .layers import (
    ENV_PREFIX,
    EXAMPLE_COMMAND,
    EXAMPLE_NOTE,
    ConfigInvalid,
    LoadedConfig,
    Problem,
    build,
    format_validation_error,
    last_loaded,
    load_layers,
    write_commands,
)
from .model import ReplicatorConfig

__all__ = ["ENV_PREFIX", "EXAMPLE_COMMAND", "EXAMPLE_NOTE", "ConfigInvalid", "LoadedConfig", "Problem",
           "format_validation_error", "last_loaded", "load_config", "write_commands", "write_hint"]


def write_hint(path: Path | str) -> str:
    """A missing file, in prose, for a channel that cannot hold commands (a log field): write it
    from a few questions where it was looked for (S16: it shows the file and installs it after a
    typed word). Screens use ``write_commands(path)``, one command per line."""
    command = " ".join(command.text for command in write_commands(path))
    return (f"To write it from a few questions (it shows the file, then asks): {command}. Every setting, "
            "explained: dfr configure --example.")


def load_config(
    path: Optional[Path | str],
    *,
    environ: Optional[Mapping[str, str]] = None,
    overrides: Sequence[str] = (),
) -> ReplicatorConfig:
    """Build a validated configuration or raise ConfigError explaining every problem.

    ``load_layers(path, ...).config``; ``last_loaded()`` then has the layers and the origins. Without
    a path, the configuration comes from the environment and ``--set`` alone (no file)."""
    if path is None:
        return build(None, [], environ=os.environ if environ is None else environ, overrides=overrides).config
    return load_layers(path, environ=environ, overrides=overrides).config
