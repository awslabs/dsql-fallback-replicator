# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Mapping derivation from the two catalogs (task 3.5, requirements 6-7, 6-9, 6-15, 17-3, 17-4)."""

from __future__ import annotations

import pytest

from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.model import Classification

from .catalog_builders import col, snapshot, table, unique

PG = "aurora-postgresql"
MY = "aurora-mysql"


def dsql(*tables):
    return snapshot("dsql", "aurora-dsql", *tables)


def target(engine, *tables):
    return snapshot("target", engine, *tables)


def derive(source, tgt, engine=PG, **config):
    return derive_mappings(source, tgt, MappingConfig(**config), engine)


ORDERS_DSQL = table("app.orders", [
    col("id", "int8", nullable=False), col("total", "numeric", full_type="numeric(12,2)", numeric_precision=12,
                                           numeric_scale=2), col("note", "text")], ("id",))


def test_identical_tables_are_ok() -> None:
    tgt = table("app.orders", [
        col("id", "int8", nullable=False, cast_type="bigint"),
        col("total", "numeric", full_type="numeric(12,2)", numeric_precision=12, numeric_scale=2),
        col("note", "text")], ("id",))
    result = derive(dsql(ORDERS_DSQL), target(PG, tgt)).tables["app.orders"]
    assert result.classification is Classification.OK, result.warnings
    assert result.pk == ("id",) and [c.name for c in result.columns] == ["id", "total", "note"]
    assert result.pk_columns[0].is_pk and result.pk_columns[0].conversion.exact
    assert result.source_column_types == {"id": "int8", "total": "numeric", "note": "text"}


def test_composite_key_strategy_target_pk_subset_of_dsql_pk() -> None:
    source = table("app.items", [col("tenant", "int4", nullable=False), col("id", "int8", nullable=False),
                                 col("qty", "int4")], ("tenant", "id"))
    tgt = table("app.items", [col("id", "int8", nullable=False), col("qty", "int4")], ("id",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.items"]
    assert result.replicable and result.pk == ("id",)
    assert any("subset of the DSQL primary key" in w for w in result.warnings)
    assert result.ignored_source_columns == ("tenant",)


def test_composite_key_without_warning_when_dsql_enforces_uniqueness() -> None:
    source = table("app.items", [col("tenant", "int4", nullable=False), col("id", "int8", nullable=False)],
                   ("tenant", "id"), unique=(unique("items_id_key", "id"),))
    tgt = table("app.items", [col("id", "int8", nullable=False)], ("id",))
    result = derive(dsql(source), target(PG, tgt), on_unknown_column="ignore").tables["app.items"]
    assert not any("subset" in w for w in result.warnings)


def test_convert_to_uuid_strategy_is_infeasible() -> None:
    source = table("app.users", [col("id", "uuid", nullable=False), col("name", "text")], ("id",))
    tgt = table("app.users", [col("id", "int8", nullable=False), col("name", "text")], ("id",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.users"]
    assert result.classification is Classification.INFEASIBLE
    assert any("no conversion" in r and "id" in r for r in result.reasons)


def test_target_pk_column_outside_dsql_pk_is_infeasible() -> None:
    source = table("app.t", [col("id", "int8", nullable=False), col("code", "text", nullable=False)], ("id",))
    tgt = table("app.t", [col("id", "int8", nullable=False), col("code", "text", nullable=False)], ("code",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.t"]
    assert result.classification is Classification.INFEASIBLE
    assert any("not in the DSQL primary key" in r for r in result.reasons)


def test_missing_primary_keys_are_infeasible() -> None:
    source = table("app.log", [col("msg", "text")], ())
    tgt = table("app.log", [col("msg", "text")], ())
    result = derive(dsql(source), target(PG, tgt)).tables["app.log"]
    assert result.classification is Classification.INFEASIBLE
    assert len([r for r in result.reasons if "no primary key" in r]) == 2


def test_excluded_column_nullable_or_defaulted_is_a_warning() -> None:
    source = table("app.t", [col("id", "int8", nullable=False)], ("id",))
    tgt = table("app.t", [col("id", "int8", nullable=False), col("blob", "bytea"),
                          col("created", "timestamptz", nullable=False, default="now()")], ("id",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.t"]
    assert result.classification is Classification.OK_WITH_WARNINGS
    assert result.excluded_target_columns == ("blob", "created")
    assert [c.name for c in result.columns] == ["id"]


def test_excluded_column_not_null_without_default_is_infeasible() -> None:
    source = table("app.t", [col("id", "int8", nullable=False)], ("id",))
    tgt = table("app.t", [col("id", "int8", nullable=False), col("must", "text", nullable=False)], ("id",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.t"]
    assert result.classification is Classification.INFEASIBLE
    assert any("must" in r and "NOT NULL" in r for r in result.reasons)


def test_generated_target_columns_are_skipped() -> None:
    source = table("app.t", [col("id", "int8", nullable=False), col("a", "int4")], ("id",))
    tgt = table("app.t", [col("id", "int8", nullable=False), col("a", "int4"),
                          col("double_a", "int4", generated=True)], ("id",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.t"]
    assert result.classification is Classification.OK
    assert [c.name for c in result.columns] == ["id", "a"]


@pytest.mark.parametrize("engine", [PG, MY])
def test_a_dsql_column_whose_target_column_is_generated_is_computed_not_lost(engine: str) -> None:
    """D39 (H17): the target computes full_name from the replicated columns. Before, the DSQL column of
    that name was "not replicated, lost on rollback" and needed a hand-made exclude_columns entry."""
    source = table("app.customers", [col("id", "int8", nullable=False), col("first", "text"), col("last", "text"),
                                     col("full_name", "text")], ("id",))
    tgt = table("app.customers", [col("id", "int8", nullable=False, cast_type="bigint"), col("first", "text"),
                                  col("last", "text"), col("full_name", "text", generated=True)], ("id",))
    result = derive(dsql(source), target(engine, tgt)).tables["app.customers"]
    assert result.classification is Classification.OK, result.warnings
    assert result.computed_source_columns == ("full_name",)
    assert result.ignored_source_columns == () and result.unreplicated_source_columns == ()
    assert [c.name for c in result.columns] == ["id", "first", "last"]
    # on_unknown_column: fail does not refuse it either: it has a target column.
    strict = derive(dsql(source), target(engine, tgt), on_unknown_column="fail").tables["app.customers"]
    assert strict.classification is Classification.OK


def test_an_override_names_the_dsql_column_a_generated_column_stands_for() -> None:
    source = table("app.t", [col("id", "int8", nullable=False), col("label", "text")], ("id",))
    tgt = table("app.t", [col("id", "int8", nullable=False, cast_type="bigint"), col("title", "text", generated=True)],
                ("id",))
    result = derive(dsql(source), target(PG, tgt), column_overrides={"app.t": {"title": "label"}}).tables["app.t"]
    assert result.computed_source_columns == ("label",) and result.warnings == ()


def test_a_dsql_column_without_any_target_column_is_still_lost_on_rollback() -> None:
    source = table("app.t", [col("id", "int8", nullable=False), col("extra", "text")], ("id",))
    tgt = table("app.t", [col("id", "int8", nullable=False, cast_type="bigint"),
                          col("other", "text", generated=True)], ("id",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.t"]
    assert result.computed_source_columns == () and result.unreplicated_source_columns == ("extra",)
    assert any("DSQL column extra has no target column" in w for w in result.warnings)


def test_table_and_column_overrides() -> None:
    source = table("public.orders", [col("id", "int8", nullable=False), col("amt", "int4")], ("id",))
    tgt = table("sales.orders", [col("id", "int8", nullable=False), col("amount", "int4")], ("id",))
    result = derive(dsql(source), target(PG, tgt), table_overrides={"public.orders": "sales.orders"},
                    column_overrides={"sales.orders": {"amount": "amt"}}).tables["public.orders"]
    assert result.classification is Classification.OK, result.reasons + result.warnings
    assert result.target_key == "sales.orders"
    assert result.column("amount").source_name == "amt"


def test_mysql_schema_maps_to_database_and_case_is_folded_with_a_warning() -> None:
    source = table("shop.orders", [col("id", "int8", nullable=False), col("status", "text")], ("id",))
    tgt = table("shop.Orders", [col("id", "bigint", full_type="bigint", nullable=False),
                                col("Status", "enum", full_type="enum('new','paid')", enum_labels=("new", "paid"))],
                ("id",))
    result = derive(dsql(source), target(MY, tgt), engine=MY).tables["shop.orders"]
    assert result.replicable, result.reasons
    assert result.target_key == "shop.Orders"
    assert any("ignoring case" in w for w in result.warnings)
    assert result.column("Status").source_name == "status"


def test_missing_target_table_is_infeasible_at_init_and_unmapped_new_later() -> None:
    source = table("app.new_table", [col("id", "int8", nullable=False)], ("id",))
    at_init = derive_mappings(dsql(source), target(PG), MappingConfig(), PG)
    assert at_init.tables["app.new_table"].classification is Classification.INFEASIBLE
    later = derive_mappings(dsql(source), target(PG), MappingConfig(), PG, known_source_tables={"app.other"})
    assert later.tables["app.new_table"].classification is Classification.UNMAPPED_NEW


def test_exclude_tables_and_canary() -> None:
    source = table("app.audit", [col("id", "int8", nullable=False)], ("id",))
    canary = table("public._dfr_canary", [col("id", "int4", nullable=False)], ("id",))
    result = derive(dsql(source, canary), target(PG), exclude_tables=["app.audit"])
    assert result.tables["app.audit"].classification is Classification.EXCLUDED
    assert "public._dfr_canary" not in result.tables
    assert result.counts()[Classification.EXCLUDED] == 1


def test_two_dsql_tables_onto_one_target_table_are_both_infeasible() -> None:
    a = table("x.t", [col("id", "int8", nullable=False)], ("id",))
    b = table("y.t", [col("id", "int8", nullable=False)], ("id",))
    tgt = table("x.t", [col("id", "int8", nullable=False)], ("id",))
    result = derive(dsql(a, b), target(PG, tgt), table_overrides={"y.t": "x.t"})
    assert all(m.classification is Classification.INFEASIBLE for m in result.tables.values())
    assert len(result.infeasible) == 2


def test_non_pk_unique_switches_mysql_to_the_separate_path() -> None:
    source = table("app.u", [col("id", "int8", nullable=False), col("email", "text")], ("id",))
    tgt = table("app.u", [col("id", "bigint", nullable=False), col("email", "varchar", char_max_length=255)],
                ("id",), unique=(unique("uq_email", "email"),))
    my = derive(dsql(source), target(MY, tgt), engine=MY).tables["app.u"]
    assert my.upsert_strategy == "separate" and my.classification is Classification.OK_WITH_WARNINGS
    pg = derive(dsql(source), target(PG, table("app.u", [col("id", "int8", nullable=False), col("email", "text")],
                                                  ("id",), unique=(unique("uq_email", "email"),)))).tables["app.u"]
    assert pg.upsert_strategy == "upsert" and any("uq_email" in w for w in pg.warnings)


_TEXT = col("v", "text")
_VARCHAR = {n: col("v", "varchar", full_type=f"varchar({n})", char_max_length=n) for n in (63, 64, 200, 300, 16_383,
                                                                                        20_000)}
# MySQL's TEXT types give their length in bytes (information_schema's character_maximum_length).
_MY_TEXT = {name: col("v", name, char_max_length=size) for name, size in (
    ("tinytext", 255), ("text", 65_535), ("mediumtext", 16_777_215), ("longtext", 4_294_967_295))}


@pytest.mark.parametrize(("engine", "source", "target_column", "warned"), [
    (MY, _TEXT, _MY_TEXT["mediumtext"], False),
    (MY, _TEXT, _MY_TEXT["longtext"], False),
    (PG, _TEXT, col("v", "varchar", full_type="varchar(10485760)", char_max_length=10_485_760), False),
    (MY, _VARCHAR[16_383], _MY_TEXT["text"], False),
    (MY, _VARCHAR[63], _MY_TEXT["tinytext"], False),
    (PG, _TEXT, col("v", "text"), False),
    (MY, _TEXT, _MY_TEXT["text"], True),
    (MY, _VARCHAR[200], col("v", "varchar", full_type="varchar(100)", char_max_length=100), True),
    (MY, _VARCHAR[20_000], _MY_TEXT["text"], True),
    (MY, _VARCHAR[64], _MY_TEXT["tinytext"], True),
    (PG, _VARCHAR[300], col("v", "varchar", full_type="varchar(255)", char_max_length=255), True),
])
def test_a_target_length_is_compared_in_characters_up_to_a_rows_size(engine, source, target_column, warned) -> None:
    """A target that holds a whole DSQL row (2 MiB) holds any value; MySQL's TEXT types count 4
    bytes to a utf8mb4 character (re-test Q-59 and B4's review)."""
    key = col("id", "bigint" if engine == MY else "int8", nullable=False)
    tgt = table("app.t", [key, target_column], ("id",))
    m = derive(dsql(table("app.t", [col("id", "int8", nullable=False), source], ("id",))), target(engine, tgt),
               engine=engine).tables["app.t"]
    assert any("is shorter than" in w for w in m.warnings) is warned, m.warnings
    assert m.classification is (Classification.OK_WITH_WARNINGS if warned else Classification.OK), m.warnings


def test_unknown_source_column_policy_fail() -> None:
    source = table("app.t", [col("id", "int8", nullable=False), col("extra", "text")], ("id",))
    tgt = table("app.t", [col("id", "int8", nullable=False)], ("id",))
    ignored = derive(dsql(source), target(PG, tgt)).tables["app.t"]
    assert ignored.classification is Classification.OK_WITH_WARNINGS
    failed = derive(dsql(source), target(PG, tgt), on_unknown_column="fail").tables["app.t"]
    assert failed.classification is Classification.INFEASIBLE


def test_inexact_conversion_is_refused_for_a_primary_key() -> None:
    source = table("app.t", [col("id", "float8", nullable=False)], ("id",))
    tgt = table("app.t", [col("id", "float4", nullable=False)], ("id",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.t"]
    assert result.classification is Classification.INFEASIBLE
    assert any("not exact" in r for r in result.reasons)


def test_a_key_columns_lossy_note_says_it_is_rejected() -> None:
    """resolve_lossy rejects a key column's lossy value whatever policy.lossy says, so its note says
    so; a value column's note keeps policy.lossy (re-test P-10 (7))."""
    source = table("app.t", [col("id", "int8", nullable=False), col("day", "date", nullable=False), col("v", "int8")],
                   ("id", "day"))
    tgt = table("app.t", [col("id", "int", nullable=False), col("day", "date", nullable=False), col("v", "int")],
                ("id", "day"))
    m = derive(dsql(source), target(MY, tgt), engine=MY).tables["app.t"]
    assert m.replicable and m.classification is Classification.OK_WITH_WARNINGS
    assert "column id: target int is narrower than DSQL int8; values out of range are rejected" in m.warnings
    assert "column day: dates outside 1000-01-01..9999-12-31 and ±infinity are rejected" in m.warnings
    assert "column v: target int is narrower than DSQL int8; values out of range follow policy.lossy" in m.warnings
    keys = [w for w in m.warnings if w.startswith(("column id:", "column day:"))]
    assert len(keys) == 2 and not any("policy.lossy" in w for w in keys)
    # A timestamp key and a float8 key to a DECIMAL key, both exact pairs, so replicable (the review's B4-C7).
    source = table("app.t", [col("at", "timestamp", nullable=False), col("x", "float8", nullable=False)],
                   ("at", "x"))
    tgt = table("app.t", [col("at", "datetime", full_type="datetime(6)", nullable=False, datetime_precision=6),
                          col("x", "decimal", full_type="decimal(30,10)", nullable=False)], ("at", "x"))
    m = derive(dsql(source), target(MY, tgt), engine=MY).tables["app.t"]
    assert m.replicable, m.reasons
    assert "column at: ±infinity and out-of-range values are rejected" in m.warnings
    assert "column x: NaN and Infinity are rejected" in m.warnings
    assert not any("policy.lossy" in w for w in m.warnings)


def test_a_mysql_float_primary_key_is_refused() -> None:
    """MySQL compares a FLOAT with the value in a WHERE as a double: DELETE ... WHERE k IN
    (0.33333334) matched no row while upserts found it, so deletes were lost without an error."""
    source = table("app.t", [col("k", "float4", nullable=False), col("v", "float4")], ("k",))
    for full_type in ("float", "float unsigned", "float(7,4)"):
        tgt = table("app.t", [col("k", "float", full_type=full_type, nullable=False), col("v", "float")], ("k",))
        result = derive(dsql(source), target(MY, tgt), engine=MY).tables["app.t"]
        assert result.classification is Classification.INFEASIBLE, full_type
        assert any(r.startswith("primary key column k: MySQL compares a FLOAT key") and "make the column DOUBLE" in r
                   for r in result.reasons), result.reasons
    # A FLOAT value column, a DOUBLE key (FLOAT(p) with p > 24 too) and PostgreSQL's real key are fine.
    tgt = table("app.t", [col("k", "double", full_type="float(30)", nullable=False), col("v", "float")], ("k",))
    assert derive(dsql(source), target(MY, tgt), engine=MY).tables["app.t"].replicable
    tgt = table("app.t", [col("k", "float4", nullable=False), col("v", "float4")], ("k",))
    assert derive(dsql(source), target(PG, tgt)).tables["app.t"].replicable


def test_undecodable_dsql_type_is_infeasible() -> None:
    source = table("app.t", [col("id", "int8", nullable=False), col("v", "tsvector")], ("id",))
    tgt = table("app.t", [col("id", "int8", nullable=False), col("v", "tsvector")], ("id",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.t"]
    assert any("cannot be decoded" in r for r in result.reasons)


def test_custom_expression_makes_an_unsupported_pair_possible() -> None:
    source = table("app.t", [col("id", "int8", nullable=False), col("took", "interval")], ("id",))
    tgt = table("app.t", [col("id", "bigint", nullable=False), col("took", "time", full_type="time(6)")], ("id",))
    without = derive(dsql(source), target(MY, tgt), engine=MY).tables["app.t"]
    assert without.classification is Classification.INFEASIBLE
    with_expr = derive(dsql(source), target(MY, tgt), engine=MY,
                       column_expressions={"app.t": {"took": "SEC_TO_TIME({value} / 1000000)"}}).tables["app.t"]
    assert with_expr.replicable
    took = with_expr.column("took")
    assert took.sql_expr is not None and took.conversion.kind == "raw"


def test_identity_always_requires_overriding_system_value() -> None:
    source = table("app.t", [col("id", "int8", nullable=False)], ("id",))
    tgt = table("app.t", [col("id", "int8", nullable=False, identity="always")], ("id",))
    assert derive(dsql(source), target(PG, tgt)).tables["app.t"].overriding_system_value


@pytest.mark.parametrize("collation, ignores", [
    ("utf8mb4_0900_ai_ci", "case, accents"),
    ("utf8mb4_0900_as_ci", "case"),
    ("utf8mb4_general_ci", "case, accents, trailing spaces"),
    ("utf8mb4_bin", "trailing spaces"),           # PAD SPACE: 'a' = 'a '
    ("latin1_general_cs", "trailing spaces"),
    ("utf8mb4_0900_as_cs", None),
    ("utf8mb4_0900_bin", None),
])
def test_mysql_key_collations_that_merge_dsql_keys_are_reported(collation: str, ignores: str | None) -> None:
    source = table("app.codes", [col("code", "text", nullable=False)], ("code",))
    tgt = table("app.codes", [col("code", "varchar", full_type="varchar(20)", char_max_length=20, nullable=False,
                                  collation=collation)], ("code",))
    result = derive(dsql(source), target(MY, tgt), engine=MY).tables["app.codes"]
    found = [w for w in result.warnings if "compares values ignoring" in w]
    if ignores is None:
        assert not found, found
    else:
        assert found and f"ignoring {ignores}:" in found[0]


def test_postgresql_citext_key_is_reported() -> None:
    source = table("app.users", [col("email", "text", nullable=False)], ("email",))
    tgt = table("app.users", [col("email", "citext", cast_type="citext", nullable=False)], ("email",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.users"]
    assert any("ignoring case:" in w for w in result.warnings)
    plain = table("app.users", [col("email", "text", cast_type="text", nullable=False)], ("email",))
    assert not derive(dsql(source), target(PG, plain)).tables["app.users"].warnings


def test_a_dsql_column_the_target_lacks_is_reported_unless_excluded() -> None:
    """Typically added in DSQL by a release after the cut over: its values would be lost on rollback."""
    source = table("app.orders", [col("id", "int8", nullable=False), col("note", "text"),
                                  col("nickname", "text")], ("id",))
    tgt = table("app.orders", [col("id", "int8", nullable=False, cast_type="bigint"),
                               col("note", "text", cast_type="text")], ("id",))
    result = derive(dsql(source), target(PG, tgt)).tables["app.orders"]
    assert result.replicable and result.unreplicated_source_columns == ("nickname",)
    assert any("lost on rollback" in w for w in result.warnings)
    accepted = derive(dsql(source), target(PG, tgt), exclude_columns={"app.orders": ["NickName"]}).tables["app.orders"]
    assert accepted.ignored_source_columns == ("nickname",) and accepted.unreplicated_source_columns == ()
    assert not any("nickname" in w for w in accepted.warnings)
