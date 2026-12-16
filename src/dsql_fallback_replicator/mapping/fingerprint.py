# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A short, stable print of how a table is mapped.

``run`` publishes the prints of the mappings it applies changes with, and a resync compares its
own before it writes a table (``meta/run_mapping.py``): a resync must write a table the way run
applies the changes after it, or those changes are dropped or written without new columns. The
progress row of a resync keeps its table's print, so a resync whose mapping or key changed since
is not resumed (``meta/snapshot_progress.resume_blockers``).

The print covers what decides which rows and values reach the target: the classification, the
target table, its key, and per written column its name, the DSQL column and type, the target's
full type, the conversion and the column expression; plus the target columns left out, the
DSQL columns ignored, and how a row is written (MySQL's separate upsert for a non-key UNIQUE,
PostgreSQL's OVERRIDING SYSTEM VALUE for an identity column). It is the first 16 hex digits of a sha256 over canonical JSON, so it is
the same in every process and on every host.
"""

from __future__ import annotations

import hashlib
import json

from .model import MappingSet, TableMapping

DIGITS = 16


def table_fingerprint(m: TableMapping) -> str:
    """The print of one table's mapping. A changed key is a changed print."""
    document = {
        "classification": m.classification.value,
        "target_key": m.target_key,
        "pk": list(m.pk),
        "columns": [[c.name, c.source_name, c.source_type, c.target.full_type, c.conversion.kind, c.sql_expr]
                    for c in m.columns],
        "excluded_target_columns": list(m.excluded_target_columns),
        "ignored_source_columns": list(m.ignored_source_columns),
        "upsert_strategy": m.upsert_strategy,
        "overriding_system_value": m.overriding_system_value,
    }
    text = json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(text.encode("ascii")).hexdigest()[:DIGITS]


def fingerprints(mappings: MappingSet) -> dict[str, str]:
    """The prints of the replicable tables, by DSQL ``schema.table``."""
    return {key: table_fingerprint(m) for key, m in sorted(mappings.tables.items()) if m.replicable}
