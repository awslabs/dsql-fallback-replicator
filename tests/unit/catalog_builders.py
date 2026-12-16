# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Small builders for hand-written catalog snapshots in unit tests."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from dsql_fallback_replicator.target.catalog import CatalogSnapshot, ColumnInfo, TableInfo, UniqueInfo

TAKEN = datetime(2026, 11, 1, tzinfo=timezone.utc)


def col(name: str, type_name: str, *, full_type: str | None = None, nullable: bool = True, **extra: Any) -> ColumnInfo:
    return ColumnInfo(name=name, ordinal=extra.pop("ordinal", 0), type=type_name,
                      full_type=full_type or type_name, nullable=nullable, **extra)


def table(key: str, columns: list[ColumnInfo], pk: tuple[str, ...], **extra: Any) -> TableInfo:
    schema, name = key.split(".")
    ordered = tuple(
        ColumnInfo(**{**c.__dict__, "ordinal": i + 1}) for i, c in enumerate(columns)
    )
    return TableInfo(schema=schema, name=name, columns=ordered, pk=pk, **extra)


def snapshot(side: str, engine: str, *tables: TableInfo) -> CatalogSnapshot:
    return CatalogSnapshot(side=side, engine=engine, tables={t.key: t for t in tables}, taken_at=TAKEN)  # type: ignore[arg-type]


def unique(name: str, *columns: str) -> UniqueInfo:
    return UniqueInfo(name, tuple(columns))
