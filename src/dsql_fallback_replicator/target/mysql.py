# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Catalog queries for the Aurora MySQL target (design §5.1).

Tables are keyed ``database.table``. MySQL has no schemas inside a database, so a DSQL
``schema.table`` maps to MySQL ``database.table`` (requirement 11-3).
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Optional

from .catalog import CatalogSnapshot, ColumnInfo, ForeignKeyInfo, TableInfo, TriggerInfo, UniqueInfo, now_utc
from .db import TargetDb
from .dialect import META_SCHEMA

SYSTEM_DATABASES = ("mysql", "information_schema", "performance_schema", "sys", META_SCHEMA)


def _text(value: Any) -> Any:
    """information_schema columns can come back as bytes with some server collations."""
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8")
    return value


def _rows(db: TargetDb, sql: str, params: tuple[Any, ...]) -> list[tuple[Any, ...]]:
    return [tuple(_text(v) for v in row) for row in db.fetchall(sql, params)]


def _filter(column: str, schemas: Optional[Iterable[str]]) -> tuple[str, tuple[Any, ...]]:
    excluded = ", ".join(["%s"] * len(SYSTEM_DATABASES))
    sql = f"{column} NOT IN ({excluded})"
    params: tuple[Any, ...] = SYSTEM_DATABASES
    if schemas is not None:
        wanted = sorted(set(schemas))
        if not wanted:
            return sql + " AND FALSE", params
        sql += f" AND {column} IN ({', '.join(['%s'] * len(wanted))})"
        params += tuple(wanted)
    return sql, params


def parse_enum_labels(column_type: str) -> Optional[tuple[str, ...]]:
    """Labels of ``enum('a','it''s')`` or ``set(...)``; None for other types."""
    lowered = column_type.lower()
    if not (lowered.startswith("enum(") or lowered.startswith("set(")) or not column_type.endswith(")"):
        return None
    body = column_type[column_type.index("(") + 1:-1]
    labels: list[str] = []
    i = 0
    while i < len(body):
        if body[i] != "'":
            i += 1  # comma between labels
            continue
        i += 1
        label: list[str] = []
        while i < len(body):
            ch = body[i]
            if ch == "'" and i + 1 < len(body) and body[i + 1] == "'":
                label.append("'")
                i += 2
            elif ch == "\\" and i + 1 < len(body):
                label.append(body[i + 1])
                i += 2
            elif ch == "'":
                i += 1
                break
            else:
                label.append(ch)
                i += 1
        labels.append("".join(label))
    return tuple(labels)


def collect(db: TargetDb, schemas: Optional[Iterable[str]] = None) -> CatalogSnapshot:
    where, params = _filter("table_schema", schemas)
    tables = _rows(db, "SELECT table_schema, table_name FROM information_schema.tables "
                       f"WHERE table_type = 'BASE TABLE' AND {where} ORDER BY 1, 2", params)

    columns: dict[tuple[str, str], list[ColumnInfo]] = {}
    for (schema, table, name, ordinal, is_nullable, data_type, column_type, char_len, precision, scale,
         dt_precision, default, extra, charset, collation) in _rows(
            db,
            "SELECT table_schema, table_name, column_name, ordinal_position, is_nullable, data_type, column_type, "
            "character_maximum_length, numeric_precision, numeric_scale, datetime_precision, column_default, extra, "
            f"character_set_name, collation_name FROM information_schema.columns WHERE {where} "
            "ORDER BY table_schema, table_name, ordinal_position",
            params):
        data_type = data_type.lower()
        extra_l = (extra or "").lower()
        is_decimal = data_type == "decimal"
        columns.setdefault((schema, table), []).append(ColumnInfo(
            name=name,
            ordinal=int(ordinal),
            type=data_type,
            full_type=column_type,
            nullable=is_nullable == "YES",
            default=default,
            generated="generated" in extra_l and "default_generated" not in extra_l,
            auto_increment="auto_increment" in extra_l,
            auto_update="on update" in extra_l,
            char_max_length=int(char_len) if char_len is not None else None,
            numeric_precision=int(precision) if is_decimal and precision is not None else None,
            numeric_scale=int(scale) if is_decimal and scale is not None else None,
            datetime_precision=int(dt_precision) if dt_precision is not None else None,
            unsigned="unsigned" in column_type.lower(),
            enum_labels=parse_enum_labels(column_type),
            charset=charset,
            collation=collation,
        ))

    pks: dict[tuple[str, str], list[str]] = {}
    uniques: dict[tuple[str, str, str], dict[str, Any]] = {}
    for schema, table, index_name, column, expression in _rows(
            db,
            "SELECT table_schema, table_name, index_name, column_name, expression FROM information_schema.statistics "
            f"WHERE non_unique = 0 AND {where} ORDER BY table_schema, table_name, index_name, seq_in_index",
            params):
        if index_name == "PRIMARY":
            pks.setdefault((schema, table), []).append(column)
            continue
        entry = uniques.setdefault((schema, table, index_name), {"columns": [], "expression": False})
        if column is None or expression is not None:
            entry["expression"] = True
        else:
            entry["columns"].append(column)
    unique_by_table: dict[tuple[str, str], list[UniqueInfo]] = {}
    for (schema, table, name), entry in uniques.items():
        cols = None if entry["expression"] else tuple(entry["columns"])
        unique_by_table.setdefault((schema, table), []).append(UniqueInfo(name, cols))

    fk_where, fk_params = _filter("k.table_schema", schemas)
    fks: dict[tuple[str, str, str], dict[str, Any]] = {}
    for schema, table, name, column, ref_schema, ref_table, ref_column, on_delete, on_update in _rows(
            db,
            "SELECT k.table_schema, k.table_name, k.constraint_name, k.column_name, k.referenced_table_schema, "
            "k.referenced_table_name, k.referenced_column_name, r.delete_rule, r.update_rule "
            "FROM information_schema.key_column_usage k JOIN information_schema.referential_constraints r "
            "ON r.constraint_schema = k.constraint_schema AND r.constraint_name = k.constraint_name "
            "AND r.table_name = k.table_name "
            f"WHERE k.referenced_table_name IS NOT NULL AND {fk_where} "
            "ORDER BY k.table_schema, k.table_name, k.constraint_name, k.ordinal_position",
            fk_params):
        entry = fks.setdefault((schema, table, name), {
            "columns": [], "ref_columns": [], "ref_table": f"{ref_schema}.{ref_table}",
            "on_delete": on_delete, "on_update": on_update})
        entry["columns"].append(column)
        entry["ref_columns"].append(ref_column)
    fk_by_table: dict[tuple[str, str], list[ForeignKeyInfo]] = {}
    for (schema, table, name), entry in fks.items():
        fk_by_table.setdefault((schema, table), []).append(ForeignKeyInfo(
            name, tuple(entry["columns"]), entry["ref_table"], tuple(entry["ref_columns"]),
            entry["on_delete"], entry["on_update"]))

    tr_where, tr_params = _filter("event_object_schema", schemas)
    triggers: dict[tuple[str, str], list[TriggerInfo]] = {}
    for schema, table, name, timing, event, statement, definer in _rows(
            db,
            "SELECT event_object_schema, event_object_table, trigger_name, action_timing, event_manipulation, "
            f"action_statement, definer FROM information_schema.triggers WHERE {tr_where} "
            "ORDER BY event_object_schema, event_object_table, action_order",
            tr_params):
        triggers.setdefault((schema, table), []).append(
            TriggerInfo(name, timing, (event,), "origin", statement, definer))

    result: dict[str, TableInfo] = {}
    for schema, table in tables:
        info = TableInfo(
            schema=schema,
            name=table,
            columns=tuple(columns.get((schema, table), [])),
            pk=tuple(pks.get((schema, table), [])),
            unique=tuple(unique_by_table.get((schema, table), [])),
            foreign_keys=tuple(fk_by_table.get((schema, table), [])),
            triggers=tuple(triggers.get((schema, table), [])),
        )
        result[info.key] = info
    return CatalogSnapshot(side="target", engine="aurora-mysql", tables=result, taken_at=now_utc(),
                           server=_server(db))


def _server(db: TargetDb) -> dict[str, Any]:
    row = db.fetchone("SELECT @@version, @@lower_case_table_names, @@sql_mode")
    if not row:
        return {}
    version, lctn, sql_mode = (_text(v) for v in row)
    return {"version": version, "lower_case_table_names": int(lctn), "sql_mode": sql_mode}
