# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Immutable table mappings (requirements 6, 17; design §5.2).

Workers share one ``MappingSet``. The supervisor replaces the reference after a catalog
refresh; nothing mutates a mapping in place (requirement 6-6).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from functools import cached_property
from enum import Enum
from typing import Literal, Optional

from ..target.catalog import ColumnInfo


class Classification(str, Enum):
    OK = "ok"
    OK_WITH_WARNINGS = "ok-with-warnings"
    INFEASIBLE = "infeasible"
    EXCLUDED = "excluded"
    UNMAPPED_NEW = "unmapped-new"

    @property
    def replicable(self) -> bool:
        return self in (Classification.OK, Classification.OK_WITH_WARNINGS)


@dataclass(frozen=True)
class Conversion:
    """How one DSQL column type becomes one target column type.

    ``exact``: every value is either written unchanged or rejected. Only exact
    conversions are allowed for target primary key columns (design §6.2).
    """

    kind: str
    exact: bool
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True)
class ColumnMapping:
    target: ColumnInfo
    source_name: str
    source_type: str          # DSQL udt_name, the decoding type
    conversion: Conversion
    is_pk: bool = False
    sql_expr: Optional[str] = None   # contains "{value}" exactly once (mapping.column_expressions)

    @cached_property
    def name(self) -> str:       # read per value of every row: computed once
        return self.target.name


@dataclass(frozen=True)
class TableMapping:
    source_key: str                     # DSQL "schema.table"
    target_key: str                     # target "schema.table" / "database.table"
    classification: Classification
    reasons: tuple[str, ...] = ()       # why the table is infeasible
    warnings: tuple[str, ...] = ()
    target_schema: str = ""
    target_table: str = ""
    columns: tuple[ColumnMapping, ...] = ()        # written columns, target ordinal order
    pk: tuple[str, ...] = ()                       # target PK columns, target PK order
    source_column_types: Mapping[str, str] = field(default_factory=dict)  # every DSQL column -> udt_name
    excluded_target_columns: tuple[str, ...] = ()  # target columns without a DSQL column (6-9)
    excluded_columns: tuple[ColumnInfo, ...] = ()  # the same columns' catalog entries (delete-then-insert, 20-6)
    unique_constraints: tuple[str, ...] = ()       # non-PK UNIQUE constraint and index names (20-5)
    ignored_source_columns: tuple[str, ...] = ()   # DSQL columns without a target column
    # The ones not listed in mapping.exclude_columns: their values would be lost on rollback.
    unreplicated_source_columns: tuple[str, ...] = ()
    # DSQL columns whose target column of the same name is GENERATED: the target computes them from the
    # replicated columns, so nothing is lost and nothing is written (D39). Not in ignored_source_columns.
    computed_source_columns: tuple[str, ...] = ()
    upsert_strategy: Literal["upsert", "separate"] = "upsert"   # MySQL non-PK UNIQUE (11-5)
    overriding_system_value: bool = False          # PostgreSQL GENERATED ALWAYS identity in the mapping

    @property
    def replicable(self) -> bool:
        return self.classification.replicable

    @cached_property
    def pk_columns(self) -> tuple[ColumnMapping, ...]:      # per record: computed once
        by_name = {c.name: c for c in self.columns}
        return tuple(by_name[name] for name in self.pk)

    def column(self, target_name: str) -> Optional[ColumnMapping]:
        for col in self.columns:
            if col.name == target_name:
                return col
        return None


@dataclass(frozen=True)
class MappingSet:
    engine: str
    tables: Mapping[str, TableMapping]   # by DSQL "schema.table"
    derived_at: datetime
    dsql_taken_at: datetime
    target_taken_at: datetime

    def for_source(self, schema: str, table: str) -> Optional[TableMapping]:
        return self.tables.get(f"{schema}.{table}")

    def counts(self) -> dict[Classification, int]:
        result = {c: 0 for c in Classification}
        for mapping in self.tables.values():
            result[mapping.classification] += 1
        return result

    @property
    def infeasible(self) -> tuple[TableMapping, ...]:
        return tuple(m for m in self.tables.values() if m.classification is Classification.INFEASIBLE)
