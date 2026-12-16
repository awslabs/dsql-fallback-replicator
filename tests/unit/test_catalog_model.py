# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Catalog snapshot model (task 3.4): JSON round trip and MySQL label parsing."""

from __future__ import annotations

import pytest

from dsql_fallback_replicator.target.catalog import CatalogSnapshot, ForeignKeyInfo, TriggerInfo, UniqueInfo
from dsql_fallback_replicator.target.mysql import parse_enum_labels

from .catalog_builders import col, snapshot, table


def test_json_round_trip_keeps_every_field() -> None:
    original = snapshot(
        "target", "aurora-mysql",
        table("shop.orders",
              [col("id", "bigint", full_type="bigint unsigned", nullable=False, unsigned=True, auto_increment=True),
               col("status", "enum", full_type="enum('a','b')", enum_labels=("a", "b"), charset="utf8mb4"),
               col("total", "decimal", full_type="decimal(12,2)", numeric_precision=12, numeric_scale=2)],
              ("id",),
              unique=(UniqueInfo("uq", ("status",)), UniqueInfo("uq_expr", None)),
              foreign_keys=(ForeignKeyInfo("fk", ("id",), "shop.parent", ("id",), "CASCADE", "NO ACTION"),),
              triggers=(TriggerInfo("t", "BEFORE", ("INSERT",), "origin", "SET NEW.x = 1", "root@%"),)),
    )
    restored = CatalogSnapshot.from_json(original.to_json())
    assert restored == original
    assert restored.tables["shop.orders"].columns[1].enum_labels == ("a", "b")


def test_unknown_cache_format_is_rejected() -> None:
    with pytest.raises(ValueError):
        CatalogSnapshot.from_json('{"format": 99}')


@pytest.mark.parametrize(
    "column_type, labels",
    [
        ("enum('new','paid')", ("new", "paid")),
        ("enum('it''s','a,b')", ("it's", "a,b")),
        ("set('x','y','z')", ("x", "y", "z")),
        ("enum('')", ("",)),
        ("varchar(10)", None),
        ("int", None),
    ],
)
def test_mysql_enum_labels(column_type: str, labels) -> None:
    assert parse_enum_labels(column_type) == labels
