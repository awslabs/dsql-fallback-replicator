# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Catalog queries for PostgreSQL-compatible databases (design §5.1).

Two levels:
- ``information_schema`` queries work on both Aurora DSQL and Aurora PostgreSQL. The DSQL
  collector uses only these.
- ``pg_catalog`` queries add what the target needs and ``information_schema`` lacks:
  ``format_type()`` for casts, enum labels, unique indexes that are not constraints,
  foreign keys keyed by table (constraint names are not unique per schema), triggers
  with their enable state, identity and owned sequences.

Queries avoid literal ``%`` characters because the driver treats them as placeholders.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import replace
from typing import Any, Optional

from .catalog import (
    CatalogSnapshot,
    ColumnInfo,
    ForeignKeyInfo,
    TableInfo,
    TriggerInfo,
    UniqueInfo,
    now_utc,
)
from .db import TargetDb
from .dialect import META_SCHEMA

SYSTEM_SCHEMAS = ("pg_catalog", "information_schema", "pg_toast", "sys", META_SCHEMA)

_FK_ACTIONS = {"a": "NO ACTION", "r": "RESTRICT", "c": "CASCADE", "n": "SET NULL", "d": "SET DEFAULT"}
_TRIGGER_STATE = {"O": "origin", "D": "disabled", "R": "replica", "A": "always"}


def _schema_filter(column: str) -> str:
    excluded = ", ".join(f"'{name}'" for name in SYSTEM_SCHEMAS)
    return (f"{column} NOT IN ({excluded}) AND left({column}, 3) <> 'pg_' "
            f"AND (%s::text[] IS NULL OR {column} = ANY(%s::text[]))")


def _schema_params(schemas: Optional[Iterable[str]]) -> tuple[Any, Any]:
    wanted = None if schemas is None else sorted(set(schemas))
    return wanted, wanted


def info_full_type(udt: str, char_len: Optional[int], precision: Optional[int], scale: Optional[int],
                   dt_precision: Optional[int]) -> str:
    """A ``format_type()``-like name built from ``information_schema`` (DSQL has no casts to build)."""
    if udt in ("varchar", "bpchar") and char_len is not None:
        return f"{udt}({char_len})"
    if udt == "numeric" and precision is not None:
        return f"numeric({precision},{scale or 0})"
    if udt in ("timestamp", "timestamptz", "time", "timetz") and dt_precision is not None and dt_precision != 6:
        return f"{udt}({dt_precision})"
    return udt


# --------------------------------------------------------------------------- information_schema level


def collect_columns(db: TargetDb, schemas: Optional[Iterable[str]] = None) -> dict[tuple[str, str], list[ColumnInfo]]:
    rows = db.fetchall(
        "SELECT table_schema, table_name, column_name, ordinal_position, is_nullable, udt_name, "
        "character_maximum_length, numeric_precision, numeric_scale, numeric_precision_radix, datetime_precision, "
        "column_default, is_generated, is_identity, identity_generation "
        "FROM information_schema.columns c "
        "WHERE EXISTS (SELECT 1 FROM information_schema.tables t WHERE t.table_schema = c.table_schema "
        "AND t.table_name = c.table_name AND t.table_type = 'BASE TABLE') AND "
        + _schema_filter("table_schema")
        + " ORDER BY table_schema, table_name, ordinal_position",
        _schema_params(schemas),
    )
    columns: dict[tuple[str, str], list[ColumnInfo]] = {}
    for (schema, table, name, ordinal, is_nullable, udt, char_len, precision, scale, radix, dt_precision,
         default, is_generated, is_identity, identity_generation) in rows:
        decimal_numeric = udt == "numeric" and radix == 10
        identity = None
        if is_identity == "YES":
            identity = "always" if identity_generation == "ALWAYS" else "by-default"
        columns.setdefault((schema, table), []).append(
            ColumnInfo(
                name=name,
                ordinal=int(ordinal),
                type=udt,
                full_type=info_full_type(udt, char_len, precision if decimal_numeric else None,
                                         scale if decimal_numeric else None, dt_precision),
                nullable=is_nullable == "YES",
                default=default,
                generated=is_generated == "ALWAYS",
                identity=identity,
                char_max_length=char_len,
                numeric_precision=precision if decimal_numeric else None,
                numeric_scale=scale if decimal_numeric else None,
                datetime_precision=dt_precision if udt in ("time", "timetz", "timestamp", "timestamptz") else None,
            )
        )
    return columns


_FK_ACTIONS = {"a": "NO ACTION", "r": "RESTRICT", "c": "CASCADE", "n": "SET NULL", "d": "SET DEFAULT"}


def collect_constraints(db: TargetDb, schemas: Optional[Iterable[str]] = None) -> tuple[
        dict[tuple[str, str], tuple[str, ...]],
        dict[tuple[str, str], list[UniqueInfo]],
        dict[tuple[str, str], list[ForeignKeyInfo]]]:
    """PK, UNIQUE (constraints and unique indexes) and foreign keys from ``pg_catalog`` (the DSQL path).

    Not ``information_schema``: ``table_constraints`` lists only tables the role owns or holds a
    privilege other than SELECT on, so the replicator's SELECT-only DSQL role saw no primary key
    and every table was infeasible (found on a real cluster). Not ``pg_index.indisprimary`` either:
    DSQL's primary index lists every column in ``indkey``. ``pg_constraint.conkey`` is exact."""
    key_rows = db.fetchall(
        "SELECT n.nspname, cl.relname, c.contype, c.conname, a.attname "
        "FROM pg_constraint c JOIN pg_class cl ON cl.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = cl.relnamespace "
        "CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord) "
        "JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum "
        "WHERE c.contype IN ('p', 'u') AND " + _schema_filter("n.nspname")
        + " ORDER BY n.nspname, cl.relname, c.conname, k.ord",
        _schema_params(schemas),
    )
    pks: dict[tuple[str, str], list[str]] = {}
    uniques: dict[tuple[str, str, str], Optional[list[str]]] = {}
    for schema, table, kind, name, column in key_rows:
        if kind == "p":
            pks.setdefault((schema, table), []).append(column)
        else:
            uniques.setdefault((schema, table, name), []).append(column)   # type: ignore[union-attr]
    # Unique indexes without a constraint (CREATE UNIQUE INDEX): only the key columns, not INCLUDE.
    index_rows = db.fetchall(
        "SELECT n.nspname, t.relname, ic.relname, a.attname, k.attnum, i.indpred IS NOT NULL "
        "FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid JOIN pg_class ic ON ic.oid = i.indexrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) "
        "LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum "
        "WHERE i.indisunique AND NOT i.indisprimary AND k.ord <= i.indnkeyatts "
        "AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = i.indexrelid) AND "
        + _schema_filter("n.nspname") + " ORDER BY n.nspname, t.relname, ic.relname, k.ord",
        _schema_params(schemas),
    )
    partial: set[tuple[str, str, str]] = set()
    for schema, table, name, column, attnum, has_predicate in index_rows:
        if has_predicate:
            partial.add((schema, table, name))
        current = uniques.setdefault((schema, table, name), [])
        if current is None:
            continue
        if attnum == 0 or column is None:
            uniques[(schema, table, name)] = None      # an expression index
        else:
            current.append(column)
    unique_by_table: dict[tuple[str, str], list[UniqueInfo]] = {}
    for (schema, table, name), cols in uniques.items():
        unique_by_table.setdefault((schema, table), []).append(
            UniqueInfo(name, tuple(cols) if cols is not None else None, partial=(schema, table, name) in partial))

    fk_rows = db.fetchall(
        "SELECT n.nspname, cl.relname, c.conname, a.attname, rn.nspname, rcl.relname, ra.attname, "
        "c.confdeltype, c.confupdtype "
        "FROM pg_constraint c JOIN pg_class cl ON cl.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = cl.relnamespace "
        "JOIN pg_class rcl ON rcl.oid = c.confrelid JOIN pg_namespace rn ON rn.oid = rcl.relnamespace "
        "CROSS JOIN LATERAL unnest(c.conkey, c.confkey) WITH ORDINALITY AS k(attnum, refnum, ord) "
        "JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum "
        "JOIN pg_attribute ra ON ra.attrelid = c.confrelid AND ra.attnum = k.refnum "
        "WHERE c.contype = 'f' AND " + _schema_filter("n.nspname")
        + " ORDER BY n.nspname, cl.relname, c.conname, k.ord",
        _schema_params(schemas),
    )
    fks: dict[tuple[str, str, str], dict[str, Any]] = {}
    for schema, table, name, column, ref_schema, ref_table, ref_column, on_delete, on_update in fk_rows:
        entry = fks.setdefault((schema, table, name), {
            "columns": [], "ref_columns": [], "ref_table": f"{ref_schema}.{ref_table}",
            "on_delete": _FK_ACTIONS.get(str(on_delete), "NO ACTION"),
            "on_update": _FK_ACTIONS.get(str(on_update), "NO ACTION"),
        })
        entry["columns"].append(column)
        entry["ref_columns"].append(ref_column)
    fk_by_table: dict[tuple[str, str], list[ForeignKeyInfo]] = {}
    for (schema, table, name), entry in fks.items():
        fk_by_table.setdefault((schema, table), []).append(ForeignKeyInfo(
            name, tuple(entry["columns"]), entry["ref_table"], tuple(entry["ref_columns"]),
            entry["on_delete"], entry["on_update"]))
    return {k: tuple(v) for k, v in pks.items()}, unique_by_table, fk_by_table


# --------------------------------------------------------------------------- pg_catalog level (target only)


def _attnames(array_column: str, relid_column: str, limit: Optional[str] = None) -> str:
    bound = f" AND k.ord <= {limit}" if limit else ""
    return (f"ARRAY(SELECT a.attname::text FROM unnest({array_column}) WITH ORDINALITY AS k(attnum, ord) "
            f"JOIN pg_attribute a ON a.attrelid = {relid_column} AND a.attnum = k.attnum "
            f"WHERE true{bound} ORDER BY k.ord)")


def _relation_filter() -> str:
    return "c.relkind IN ('r', 'p') AND NOT c.relispartition AND " + _schema_filter("n.nspname")


def collect(db: TargetDb, schemas: Optional[Iterable[str]] = None) -> CatalogSnapshot:
    """The Aurora PostgreSQL target catalog."""
    params = _schema_params(schemas)
    tables = [(s, t) for s, t in db.fetchall(
        "SELECT n.nspname::text, c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE " + _relation_filter() + " ORDER BY 1, 2", params)]
    base_columns = collect_columns(db, schemas)

    extras = {
        (s, t, col): rest for s, t, col, *rest in db.fetchall(
            "SELECT n.nspname::text, c.relname::text, a.attname::text, format_type(a.atttypid, a.atttypmod), "
            # -1, not NULL: format_type(bpchar, NULL) is "character", which is char(1), and an explicit
            # cast to it truncates silently ("bit" is bit(1)). With -1 it is "bpchar" ("bit" quoted).
            "format_type(a.atttypid, -1), t.typtype::text, t.typname::text, bt.typname::text, "
            "CASE WHEN t.typtype = 'e' THEN ARRAY(SELECT e.enumlabel::text FROM pg_enum e "
            "WHERE e.enumtypid = t.oid ORDER BY e.enumsortorder) END, "
            "a.attidentity::text, a.attgenerated::text, "
            "pg_get_serial_sequence(quote_ident(n.nspname) || '.' || quote_ident(c.relname), a.attname) "
            "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_type t ON t.oid = a.atttypid "
            "LEFT JOIN pg_type bt ON t.typtype = 'd' AND bt.oid = t.typbasetype "
            "WHERE a.attnum > 0 AND NOT a.attisdropped AND " + _relation_filter(), params)
    }

    keys = db.fetchall(
        "SELECT n.nspname::text, c.relname::text, coalesce(con.conname, i.relname)::text, x.indisprimary, "
        "x.indpred IS NOT NULL, x.indexprs IS NOT NULL, "
        + _attnames("x.indkey", "x.indrelid", "x.indnkeyatts") + " "
        "FROM pg_index x JOIN pg_class c ON c.oid = x.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
        "JOIN pg_class i ON i.oid = x.indexrelid "
        "LEFT JOIN pg_constraint con ON con.conindid = x.indexrelid AND con.contype IN ('p', 'u') "
        "WHERE x.indisunique AND " + _relation_filter() + " ORDER BY 1, 2, 3", params)
    pks: dict[tuple[str, str], tuple[str, ...]] = {}
    uniques: dict[tuple[str, str], list[UniqueInfo]] = {}
    for schema, table, name, primary, partial, has_expr, cols in keys:
        if primary:
            pks[(schema, table)] = tuple(cols)
        else:
            uniques.setdefault((schema, table), []).append(
                UniqueInfo(name, None if has_expr else tuple(cols), bool(partial)))

    fks: dict[tuple[str, str], list[ForeignKeyInfo]] = {}
    for schema, table, name, cols, ref_schema, ref_table, ref_cols, on_delete, on_update in db.fetchall(
            "SELECT n.nspname::text, c.relname::text, con.conname::text, "
            + _attnames("con.conkey", "con.conrelid") + ", rn.nspname::text, rc.relname::text, "
            + _attnames("con.confkey", "con.confrelid") + ", con.confdeltype::text, con.confupdtype::text "
            "FROM pg_constraint con JOIN pg_class c ON c.oid = con.conrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_class rc ON rc.oid = con.confrelid JOIN pg_namespace rn ON rn.oid = rc.relnamespace "
            "WHERE con.contype = 'f' AND " + _relation_filter() + " ORDER BY 1, 2, 3", params):
        fks.setdefault((schema, table), []).append(ForeignKeyInfo(
            name, tuple(cols), f"{ref_schema}.{ref_table}", tuple(ref_cols),
            _FK_ACTIONS.get(on_delete, on_delete), _FK_ACTIONS.get(on_update, on_update)))

    triggers: dict[tuple[str, str], list[TriggerInfo]] = {}
    for schema, table, name, enabled, tgtype, definition in db.fetchall(
            "SELECT n.nspname::text, c.relname::text, t.tgname::text, t.tgenabled::text, t.tgtype::int, "
            "pg_get_triggerdef(t.oid) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE NOT t.tgisinternal AND " + _relation_filter() + " ORDER BY 1, 2, 3", params):
        triggers.setdefault((schema, table), []).append(TriggerInfo(
            name, _trigger_timing(tgtype), _trigger_events(tgtype), _TRIGGER_STATE.get(enabled, enabled), definition))

    result: dict[str, TableInfo] = {}
    for schema, table in tables:
        columns = []
        for col in base_columns.get((schema, table), []):
            extra = extras.get((schema, table, col.name))
            if extra is not None:
                (full_type, cast_type, typtype, typname, base_typname, labels, attidentity, attgenerated,
                 sequence) = extra
                col = _with_pg_extras(col, full_type, cast_type, typtype, typname, base_typname, labels,
                                      attidentity, attgenerated, sequence)
            columns.append(col)
        info = TableInfo(
            schema=schema,
            name=table,
            columns=tuple(columns),
            pk=pks.get((schema, table), ()),
            unique=tuple(uniques.get((schema, table), [])),
            foreign_keys=tuple(fks.get((schema, table), [])),
            triggers=tuple(triggers.get((schema, table), [])),
        )
        result[info.key] = info
    return CatalogSnapshot(side="target", engine="aurora-postgresql", tables=result, taken_at=now_utc(),
                           server=_server(db))


def _with_pg_extras(col: ColumnInfo, full_type: str, cast_type: str, typtype: str, typname: str,
                    base_typname: Optional[str], labels: Optional[list[str]], attidentity: str, attgenerated: str,
                    sequence: Optional[str]) -> ColumnInfo:
    type_name = col.type
    if typtype == "d" and base_typname:
        type_name = base_typname  # a domain: decode and convert as its base type, cast to the domain
    elif typtype == "e":
        type_name = typname
    identity = {"a": "always", "d": "by-default"}.get(attidentity or "", col.identity)
    return replace(
        col,
        type=type_name,
        full_type=full_type,
        cast_type=cast_type,
        enum_labels=tuple(labels) if labels is not None else None,
        identity=identity,
        generated=col.generated or attgenerated == "s",
        sequence=sequence,
    )


def _trigger_timing(tgtype: int) -> str:
    if tgtype & (1 << 6):
        return "INSTEAD OF"
    return "BEFORE" if tgtype & (1 << 1) else "AFTER"


def _trigger_events(tgtype: int) -> tuple[str, ...]:
    events = []
    for bit, name in ((2, "INSERT"), (3, "DELETE"), (4, "UPDATE"), (5, "TRUNCATE")):
        if tgtype & (1 << bit):
            events.append(name)
    return tuple(events)


def _server(db: TargetDb) -> dict[str, Any]:
    row = db.fetchone("SELECT current_setting('server_version_num')::int, current_setting('server_version')")
    return {"version_num": int(row[0]), "version": row[1]} if row else {}
