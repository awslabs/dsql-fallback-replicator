# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A table mapping's fingerprint: the same in every process, and changed by what changes the
rows a resync or run writes (a column, a type, a conversion, the key, the classification)."""

from __future__ import annotations

import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.fingerprint import fingerprints, table_fingerprint
from dsql_fallback_replicator.mapping.model import Classification, Conversion, MappingSet, TableMapping

from .catalog_builders import col, snapshot, table

PG = "aurora-postgresql"
ROOT = Path(__file__).resolve().parents[2]


def mappings(*, extra_dsql: tuple[Any, ...] = (), extra_target: tuple[Any, ...] = (), qty_type: str = "int8",
             pk: tuple[str, ...] = ("id",)) -> MappingSet:
    dsql = [table("app.orders", [col("id", "int8", nullable=False), col("qty", "int8"), *extra_dsql], pk),
            table("app.notes", [col("id", "int8", nullable=False), col("body", "text")], ("id",))]
    target = [table("app.orders", [col("id", "int8", nullable=False, cast_type="bigint"),
                                   col("qty", qty_type, cast_type=qty_type), *extra_target], pk),
              table("app.notes", [col("id", "int8", nullable=False, cast_type="bigint")], ())]
    return derive_mappings(snapshot("dsql", "aurora-dsql", *dsql), snapshot("target", PG, *target),
                           MappingConfig(), PG)


def orders(**kwargs: Any) -> TableMapping:
    return mappings(**kwargs).tables["app.orders"]


_PRINT = """
from tests.unit.test_fingerprint import orders
from dsql_fallback_replicator.mapping.fingerprint import table_fingerprint
print(table_fingerprint(orders()))
"""


def test_the_print_is_short_hex_and_the_same_in_other_processes() -> None:
    here = table_fingerprint(orders())
    assert len(here) == 16 and int(here, 16) >= 0
    for seed in ("1", "2"):
        done = subprocess.run([sys.executable, "-c", _PRINT], cwd=ROOT, capture_output=True, text=True, check=True,
                              env={"PYTHONHASHSEED": seed, "PATH": "/usr/bin:/bin"})
        assert done.stdout.strip() == here
    assert table_fingerprint(orders()) == here


def test_a_column_changes_the_print() -> None:
    base = table_fingerprint(orders())
    added = orders(extra_dsql=(col("note", "text"),), extra_target=(col("note", "text", cast_type="text"),))
    assert table_fingerprint(added) != base
    # A DSQL column the target lacks is ignored, and that is in the print too.
    ignored = orders(extra_dsql=(col("note", "text"),))
    assert ignored.ignored_source_columns == ("note",)
    assert table_fingerprint(ignored) not in (base, table_fingerprint(added))


def test_a_type_changes_the_print() -> None:
    assert table_fingerprint(orders(qty_type="numeric")) != table_fingerprint(orders())


def test_a_conversion_changes_the_print() -> None:
    m = orders()
    qty = m.columns[1]
    other = replace(m, columns=(m.columns[0], replace(qty, conversion=Conversion("text", exact=False))))
    assert qty.conversion.kind != "text"
    assert table_fingerprint(other) != table_fingerprint(m)
    expression = replace(m, columns=(m.columns[0], replace(qty, sql_expr="({value})::bigint")))
    assert table_fingerprint(expression) != table_fingerprint(m)


def test_the_key_changes_the_print() -> None:
    m = orders()
    assert table_fingerprint(replace(m, pk=("id", "qty"))) != table_fingerprint(m)
    assert table_fingerprint(orders(pk=("id", "qty"))) != table_fingerprint(m)


def test_the_classification_and_the_target_table_change_the_print() -> None:
    m = orders()
    assert table_fingerprint(replace(m, classification=Classification.OK_WITH_WARNINGS)) != table_fingerprint(m)
    assert table_fingerprint(replace(m, target_key="app.orders_v2")) != table_fingerprint(m)


def test_the_left_out_target_columns_and_the_way_rows_are_written_change_the_print() -> None:
    m = orders()
    base = table_fingerprint(m)
    assert table_fingerprint(replace(m, excluded_target_columns=("audit_at",))) != base
    assert table_fingerprint(replace(m, upsert_strategy="separate")) != base
    assert table_fingerprint(replace(m, overriding_system_value=True)) != base


def test_what_does_not_change_the_rows_does_not_change_the_print() -> None:
    m = orders()
    assert table_fingerprint(replace(m, warnings=("a warning",), unique_constraints=("u1",))) == table_fingerprint(m)


def test_fingerprints_lists_only_the_replicable_tables() -> None:
    every = mappings()
    assert every.tables["app.notes"].classification is Classification.INFEASIBLE
    assert fingerprints(every) == {"app.orders": table_fingerprint(every.tables["app.orders"])}
