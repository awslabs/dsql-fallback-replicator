# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Digests of the configuration's sections: what init checked, and what run runs with.

INIT_KEY records ``section_digests`` of the configuration init checked (design D4), so the start
judgement can tell when the configuration changed after init passed. The status document records
``all_digests`` of what run loaded, so status can tell when the files changed after run started.

A digest is the first 16 hex digits of sha256 over the section's canonical JSON: the model's typed
values (``model_dump(mode="json")``) with sorted keys. Values equal to the model's defaults are left
out, so a later version that adds a setting with a default, or a file that spells out a default,
gives the same digest: only a value an operator chose changes it. Callers pass the configuration as
configured, before ``with_cdc_stream`` fills in the stream id it found.

The two kinds are not comparable with each other: ``policy`` in ``section_digests`` covers only
``POLICY_KEYS``, in ``all_digests`` the whole section.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from typing import Any, Optional

from .model import ReplicatorConfig

INIT_SECTIONS: tuple[str, ...] = ("source", "target", "mapping", "baseline", "policy")
POLICY_KEYS: tuple[str, ...] = ("lossy", "fractional_seconds", "zero_date", "triggers")
DIGEST_LENGTH = 16
# The target's keys no digest covers (batch F, NC-06): the database that exists now and the access
# script's record. Neither changes what init checked or what run writes (the host and the
# credentials do); so the access script run again while replication runs asks for no restart.
# Teardown, drop and rollback read the mode from target.existing or from init's mode record.
UNDIGESTED_TARGET_KEYS: frozenset[str] = frozenset({"existing", "access"})


def _digest(value: Any) -> str:
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:DIGEST_LENGTH]


def _dump(cfg: ReplicatorConfig, section: str, keys: Optional[Sequence[str]] = None) -> Any:
    value = getattr(cfg, section)
    if value is None:
        return None
    # exclude_defaults drops None already: a configuration without the target's undigested keys
    # dumps as before (clone mode byte for byte).
    exclude = set(UNDIGESTED_TARGET_KEYS) if section == "target" else None
    return value.model_dump(mode="json", exclude_defaults=True, include=set(keys) if keys is not None else None,
                            exclude=exclude)


def section_digests(cfg: ReplicatorConfig, sections: Sequence[str] = INIT_SECTIONS) -> dict[str, str]:
    """The digest of each section init checks, in ``sections``' order. ``policy`` covers
    ``POLICY_KEYS`` only: the other policy settings are run's, and init does not check them."""
    unknown = [s for s in sections if s not in ReplicatorConfig.model_fields]
    if unknown:
        raise ValueError(f"not a configuration section: {', '.join(unknown)}")
    return {s: _digest(_dump(cfg, s, POLICY_KEYS if s == "policy" else None)) for s in sections}


def all_digests(cfg: ReplicatorConfig) -> dict[str, str]:
    """The digest of every top-level section, each whole (status: what run loaded)."""
    return {s: _digest(_dump(cfg, s)) for s in ReplicatorConfig.model_fields}


def changed(recorded: Mapping[str, str], current: Mapping[str, str]) -> list[str]:
    """The sections whose digests differ, in ``current``'s order. A section only one side has is
    not compared: an earlier version may have recorded fewer, and an empty record (an init of an
    earlier version) has none to compare; the caller says that one apart (``config_unrecorded``)."""
    return [s for s, digest in current.items() if s in recorded and recorded[s] != digest]


def touches_init(sections: Sequence[str]) -> bool:
    """Whether a change of these sections or keys is one init checks: a section of
    ``INIT_SECTIONS``, or a key under one (``baseline.cutover_at``). Under ``policy`` only
    ``POLICY_KEYS`` count (``policy.lossy`` does, ``policy.dlq_threshold.count`` does not); the
    bare section ``policy`` counts, as it may hold them. ``target.existing`` and ``target.access``
    (and the keys under it) do not count (``UNDIGESTED_TARGET_KEYS``)."""
    for name in sections:
        section, _, rest = name.partition(".")
        if section == "target" and rest.split(".", 1)[0] in UNDIGESTED_TARGET_KEYS:
            continue
        if section not in INIT_SECTIONS:
            continue
        if section != "policy" or not rest or rest.split(".", 1)[0] in POLICY_KEYS:
            return True
    return False
