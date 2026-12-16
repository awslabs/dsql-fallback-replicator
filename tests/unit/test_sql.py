# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Data statement builders (task 5.3): SQL text and parameters."""

from __future__ import annotations

from decimal import Decimal

from dsql_fallback_replicator.apply.batch import RowChange
from dsql_fallback_replicator.apply.encoding import USE_DEFAULT
from dsql_fallback_replicator.apply import sql
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

from .catalog_builders import col, snapshot, table, unique

DSQL = snapshot("dsql", "aurora-dsql",
                table("s.t", [col("id", "int8", nullable=False), col("v", "numeric"), col("w", "text")], ("id",)),
                table("s.k", [col("a", "int4", nullable=False), col("b", "text", nullable=False)], ("a", "b")))
PG = derive_mappings(DSQL, snapshot(
    "target", "aurora-postgresql",
    table("s.t", [col("id", "int8", nullable=False, cast_type="bigint"), col("v", "numeric", cast_type="numeric"),
                  col("w", "text", cast_type="text")], ("id",)),
    table("s.k", [col("a", "int4", nullable=False, cast_type="integer"),
                  col("b", "text", nullable=False, cast_type="text")], ("a", "b"))),
    MappingConfig(), "aurora-postgresql")
MY = derive_mappings(DSQL, snapshot(
    "target", "aurora-mysql",
    table("s.t", [col("id", "bigint", nullable=False), col("v", "decimal", full_type="decimal(10,2)",
                                                           numeric_precision=10, numeric_scale=2),
                  col("w", "text")], ("id",), unique=(unique("uq_w", "w"),)),
    table("s.k", [col("a", "int", nullable=False), col("b", "varchar", full_type="varchar(9)", char_max_length=9,
                                                     nullable=False, collation="utf8mb4_bin")], ("a", "b"))),
    MappingConfig(), "aurora-mysql")


def row(pk: int, columns=("id", "v", "w"), values=None, op="upsert", table_key="s.t") -> RowChange:
    values = values if values is not None else (pk, Decimal("1.5"), "x")
    return RowChange("s.t", table_key, str(pk), 1, op, (pk,), columns if op == "upsert" else (),  # type: ignore[arg-type]
                     values if op == "upsert" else (), "tx", None, 0)


def test_postgresql_upsert_casts_every_placeholder() -> None:
    [statement] = sql.upsert_statements(POSTGRESQL, PG.tables["s.t"], [row(1), row(2)])
    assert statement.sql == (
        'INSERT INTO "s"."t" ("id", "v", "w") VALUES (%s::bigint, %s::numeric, %s::text), '
        '(%s::bigint, %s::numeric, %s::text) ON CONFLICT ("id") DO UPDATE SET "v" = EXCLUDED."v", "w" = EXCLUDED."w"')
    assert statement.params == (1, Decimal("1.5"), "x", 2, Decimal("1.5"), "x")


def test_rows_with_different_column_sets_get_separate_statements() -> None:
    statements = sql.upsert_statements(POSTGRESQL, PG.tables["s.t"], [row(1), row(2, ("id", "w"), (2, "y"))])
    assert len(statements) == 2 and '"v"' not in statements[1].sql


def test_key_only_upsert_does_nothing_on_conflict() -> None:
    k = RowChange("s.k", "s.k", "1", 1, "upsert", (1, "x"), ("a", "b"), (1, "x"), "tx", None, 0)
    [pg] = sql.upsert_statements(POSTGRESQL, PG.tables["s.k"], [k])
    assert pg.sql.endswith('ON CONFLICT ("a", "b") DO NOTHING')
    [my] = sql.upsert_statements(MYSQL, MY.tables["s.k"], [k])
    assert my.sql.endswith("ON DUPLICATE KEY UPDATE `a` = `s`.`k`.`a`")


def test_parameter_limit_splits_statements() -> None:
    rows = [row(i) for i in range(30_000)]
    statements = sql.upsert_statements(POSTGRESQL, PG.tables["s.t"], rows)
    assert len(statements) == 2 and all(len(s.params) <= sql.PG_MAX_PARAMS for s in statements)


def test_deletes_use_row_comparison_for_composite_keys() -> None:
    k = RowChange("s.k", "s.k", "1", 1, "delete", (1, "x"), (), (), "tx", None, 0)
    [pg] = sql.delete_statements(POSTGRESQL, PG.tables["s.k"], [k, k])
    assert pg.sql == 'DELETE FROM "s"."k" WHERE ("a", "b") IN ((%s::integer, %s::text), (%s::integer, %s::text))'
    [single] = sql.delete_statements(MYSQL, MY.tables["s.t"], [row(1, op="delete"), row(2, op="delete")])
    assert single.sql == "DELETE FROM `s`.`t` WHERE `id` IN (%s, %s)" and single.params == (1, 2)


def test_mysql_upsert_and_default_marker() -> None:
    [statement] = sql.upsert_statements(MYSQL, MY.tables["s.t"], [row(1, values=(1, USE_DEFAULT, "x"))])
    assert statement.sql == ("INSERT INTO `s`.`t` (`id`, `v`, `w`) VALUES (%s, DEFAULT, %s) AS new "
                             "ON DUPLICATE KEY UPDATE `v` = new.`v`, `w` = new.`w`")
    assert statement.params == (1, "x")
    assert MY.tables["s.t"].upsert_strategy == "separate"


def test_mysql_separate_path_statements() -> None:
    mapping = MY.tables["s.t"]
    probe = sql.existing_keys_statement(MYSQL, mapping, [row(1)])
    assert probe.sql == "SELECT `id` FROM `s`.`t` WHERE `id` IN (%s) FOR UPDATE" and probe.params == (1,)
    update = sql.update_statement(MYSQL, mapping, row(1))
    assert update.sql == "UPDATE `s`.`t` SET `v` = %s, `w` = %s WHERE `id` IN (%s)"
    assert update.params == (Decimal("1.5"), "x", 1)
    [insert] = sql.insert_statements(MYSQL, mapping, [row(2)])
    assert insert.sql == "INSERT INTO `s`.`t` (`id`, `v`, `w`) VALUES (%s, %s, %s)"


def test_identifiers_are_quoted() -> None:
    assert POSTGRESQL.ident('we"ird') == '"we""ird"' and MYSQL.ident("we`ird") == "`we``ird`"
