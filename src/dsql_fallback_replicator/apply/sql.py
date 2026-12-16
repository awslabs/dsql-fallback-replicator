# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Data statements for one table (requirements 6-1~3, 6-5, 6-11, 6-12, 9-2, 9-3-2, 11-5; design §3.5).

Values are always bound; only quoted identifiers and the placeholders (with casts and
configured expressions) are written into the SQL text. Rows are grouped by their column
set (a row may lack a column that was dropped in DSQL) and split to stay inside the
PostgreSQL bind-parameter limit and a conservative MySQL statement size.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from itertools import chain, repeat
from operator import is_
from typing import Any

from ..mapping.model import ColumnMapping, TableMapping
from ..target.db import FIXED_SIZE_TYPES
from ..target.dialect import Dialect
from . import encode_mysql, encode_pg
from .batch import RowChange
from .encoding import USE_DEFAULT

PG_MAX_PARAMS = 65_535
MYSQL_MAX_STATEMENT_BYTES = 4 * 1024 * 1024    # far below Aurora's max_allowed_packet (init warns < 32 MiB)


@dataclass(frozen=True)
class Statement:
    sql: str
    params: tuple[Any, ...]


def _value_size(value: Any) -> int:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return 2 * len(value) + 8
    if isinstance(value, str):
        return 4 * len(value) + 8
    return 32


def _row_size(values: Sequence[Any]) -> int:
    """``_value_size`` of every value plus 16. Every MySQL data row is sized, so text and the
    fixed-size types skip the call (any other type, a subclass too, takes it: same sizes)."""
    size = 16
    for value in values:
        kind = type(value)
        if kind is str:
            size += 4 * len(value) + 8
        elif kind in FIXED_SIZE_TYPES:
            size += 32
        else:
            size += _value_size(value)
    return size


def _has_default(values: Sequence[Any]) -> bool:
    """Whether a value is the USE_DEFAULT marker itself (identity, as ``is``; a C loop)."""
    return any(map(is_, values, repeat(USE_DEFAULT)))


def _placeholder(dialect: Dialect, column: ColumnMapping, value: Any) -> tuple[str, bool]:
    """SQL for one value and whether it consumes a bind parameter."""
    if value is USE_DEFAULT:
        return "DEFAULT", False
    if dialect.is_mysql:
        return encode_mysql.placeholder(column), True
    return encode_pg.placeholder(column), True


def _table(dialect: Dialect, mapping: TableMapping) -> str:
    return f"{dialect.ident(mapping.target_schema)}.{dialect.ident(mapping.target_table)}"


def _groups(rows: Sequence[RowChange]) -> Iterator[tuple[tuple[str, ...], list[RowChange]]]:
    groups: dict[tuple[str, ...], list[RowChange]] = {}
    for row in rows:
        groups.setdefault(row.columns, []).append(row)
    yield from groups.items()


def _split(dialect: Dialect, rows: list[RowChange], params_per_row: int) -> Iterator[list[RowChange]]:
    if dialect.is_mysql:
        # A row that would pass the size starts the next statement (a larger row goes alone).
        start = size = 0
        for end, row in enumerate(rows):
            n = _row_size(row.values)
            if end > start and size + n > MYSQL_MAX_STATEMENT_BYTES:
                yield rows[start:end]
                start, size = end, 0
            size += n
        if start < len(rows):
            yield rows[start:]
        return
    per_statement = max(1, PG_MAX_PARAMS // max(1, params_per_row))
    for i in range(0, len(rows), per_statement):
        yield rows[i:i + per_statement]


def _values_clause(dialect: Dialect, by_name: dict[str, ColumnMapping], columns: tuple[str, ...],
                   rows: Sequence[RowChange]) -> tuple[str, list[Any]]:
    """The VALUES tuples and their parameters. Placeholders depend only on the column, so one
    template serves every row; a row with a USE_DEFAULT value is written out on its own."""
    template = "(" + ", ".join(_placeholder(dialect, by_name[name], None)[0] for name in columns) + ")"
    params = list(chain.from_iterable([row.values for row in rows]))
    if not _has_default(params):         # the usual case, no DEFAULT anywhere: every row is the template
        return ", ".join([template] * len(rows)), params
    tuples: list[str] = []
    params = []
    for row in rows:
        if not _has_default(row.values):
            tuples.append(template)
            params.extend(row.values)
            continue
        parts: list[str] = []
        for name, value in zip(columns, row.values):
            text, bound = _placeholder(dialect, by_name[name], value)
            parts.append(text)
            if bound:
                params.append(value)
        tuples.append("(" + ", ".join(parts) + ")")
    return ", ".join(tuples), params


def upsert_statements(dialect: Dialect, mapping: TableMapping, rows: Sequence[RowChange]) -> list[Statement]:
    """Multi-row upserts. With strategy ``separate`` (MySQL, non-PK UNIQUE) use ``separate_statements``."""
    by_name = {c.name: c for c in mapping.columns}
    table = _table(dialect, mapping)
    pk = mapping.pk
    statements: list[Statement] = []
    for columns, group in _groups(rows):
        column_list = ", ".join(dialect.ident(c) for c in columns)
        others = [c for c in columns if c not in pk]
        for chunk in _split(dialect, group, len(columns)):
            values, params = _values_clause(dialect, by_name, columns, chunk)
            if dialect.is_mysql:
                if others:
                    updates = ", ".join(f"{dialect.ident(c)} = new.{dialect.ident(c)}" for c in others)
                else:  # every written column is in the key: nothing to update
                    # With "AS new", an unqualified column is ambiguous: name the stored row by its table.
                    updates = f"{dialect.ident(pk[0])} = {table}.{dialect.ident(pk[0])}"
                sql = f"INSERT INTO {table} ({column_list}) VALUES {values} AS new ON DUPLICATE KEY UPDATE {updates}"
            else:
                overriding = " OVERRIDING SYSTEM VALUE" if mapping.overriding_system_value else ""
                conflict = ", ".join(dialect.ident(c) for c in pk)
                if others:
                    updates = ", ".join(f"{dialect.ident(c)} = EXCLUDED.{dialect.ident(c)}" for c in others)
                    action = f"DO UPDATE SET {updates}"
                else:
                    action = "DO NOTHING"
                sql = (f"INSERT INTO {table} ({column_list}){overriding} VALUES {values} "
                       f"ON CONFLICT ({conflict}) {action}")
            statements.append(Statement(sql, tuple(params)))
    return statements


def _key_clause(dialect: Dialect, mapping: TableMapping, rows: Sequence[RowChange]) -> tuple[str, list[Any]]:
    pk_columns = mapping.pk_columns
    params: list[Any] = []
    keys: list[str] = []
    texts = [_placeholder(dialect, column, None)[0] for column in pk_columns]   # key values are never DEFAULT
    key = texts[0] if len(texts) == 1 else "(" + ", ".join(texts) + ")"
    for row in rows:
        params.extend(row.pk_values)
        keys.append(key)
    names = [dialect.ident(c.name) for c in pk_columns]
    target = names[0] if len(names) == 1 else "(" + ", ".join(names) + ")"
    return f"{target} IN ({', '.join(keys)})", params


def delete_statements(dialect: Dialect, mapping: TableMapping, rows: Sequence[RowChange]) -> list[Statement]:
    """``DELETE ... WHERE pk IN (...)``. Zero affected rows is not an error (6-2)."""
    table = _table(dialect, mapping)
    statements: list[Statement] = []
    per_row = len(mapping.pk)
    for chunk in _split(dialect, list(rows), per_row) if not dialect.is_mysql else _key_chunks(rows):
        where, params = _key_clause(dialect, mapping, chunk)
        statements.append(Statement(f"DELETE FROM {table} WHERE {where}", tuple(params)))
    return statements


def _key_chunks(rows: Sequence[RowChange], size: int = 1_000) -> Iterator[Sequence[RowChange]]:
    for i in range(0, len(rows), size):
        yield rows[i:i + size]


def existing_keys_statement(dialect: Dialect, mapping: TableMapping, rows: Sequence[RowChange]) -> Statement:
    """MySQL separate path: which of these keys exist now (latest committed, locked)."""
    where, params = _key_clause(dialect, mapping, rows)
    names = ", ".join(dialect.ident(c) for c in mapping.pk)
    return Statement(f"SELECT {names} FROM {_table(dialect, mapping)} WHERE {where} FOR UPDATE", tuple(params))


def update_statement(dialect: Dialect, mapping: TableMapping, row: RowChange) -> Statement:
    """MySQL separate path: one existing row."""
    by_name = {c.name: c for c in mapping.columns}
    sets: list[str] = []
    params: list[Any] = []
    for name, value in zip(row.columns, row.values):
        if name in mapping.pk:
            continue
        text, bound = _placeholder(dialect, by_name[name], value)
        sets.append(f"{dialect.ident(name)} = {text}")
        if bound:
            params.append(value)
    where, key_params = _key_clause(dialect, mapping, [row])
    if not sets:
        sets.append(f"{dialect.ident(mapping.pk[0])} = {dialect.ident(mapping.pk[0])}")
    return Statement(f"UPDATE {_table(dialect, mapping)} SET {', '.join(sets)} WHERE {where}",
                     tuple(params + key_params))


def insert_statements(dialect: Dialect, mapping: TableMapping, rows: Sequence[RowChange]) -> list[Statement]:
    """Plain inserts for keys known not to exist (MySQL separate path, delete-then-insert).
    A UNIQUE violation here is a non-PK conflict."""
    by_name = {c.name: c for c in mapping.columns}
    table = _table(dialect, mapping)
    overriding = " OVERRIDING SYSTEM VALUE" if mapping.overriding_system_value and not dialect.is_mysql else ""
    statements: list[Statement] = []
    for columns, group in _groups(rows):
        column_list = ", ".join(dialect.ident(c) for c in columns)
        for chunk in _split(dialect, group, len(columns)):
            values, params = _values_clause(dialect, by_name, columns, chunk)
            statements.append(Statement(f"INSERT INTO {table} ({column_list}){overriding} VALUES {values}",
                                        tuple(params)))
    return statements


# --------------------------------------------------------------------------- delete-then-insert (20-6a)


def excluded_values_statement(dialect: Dialect, mapping: TableMapping, row: RowChange) -> Statement:
    """Values of the columns DSQL does not have, read before the row is deleted and re-inserted.

    PostgreSQL reads them as text and casts them back on insert, so any column type survives.
    MySQL reads a FLOAT as a DOUBLE: its text has about six significant digits, and the row would
    be re-inserted rounded to them (0.33333334 became 0.333333)."""
    columns = mapping.excluded_columns
    if dialect.is_mysql:
        select = ", ".join(dialect.stored_value(dialect.ident(c.name), c.type) for c in columns)
    else:
        select = ", ".join(f"{dialect.ident(c.name)}::text" for c in columns)
    where, params = _key_clause(dialect, mapping, [row])
    return Statement(f"SELECT {select} FROM {_table(dialect, mapping)} WHERE {where} FOR UPDATE", tuple(params))


def insert_with_excluded(dialect: Dialect, mapping: TableMapping, row: RowChange,
                         excluded: Sequence[Any]) -> Statement:
    """Re-insert one row with its preserved excluded-column values."""
    by_name = {c.name: c for c in mapping.columns}
    columns = [dialect.ident(c) for c in row.columns] + [dialect.ident(c.name) for c in mapping.excluded_columns]
    parts: list[str] = []
    params: list[Any] = []
    for name, value in zip(row.columns, row.values):
        text, bound = _placeholder(dialect, by_name[name], value)
        parts.append(text)
        if bound:
            params.append(value)
    for column, value in zip(mapping.excluded_columns, excluded):
        parts.append("%s" if dialect.is_mysql else f"%s::{column.cast_type or column.full_type}")
        params.append(value)
    overriding = " OVERRIDING SYSTEM VALUE" if mapping.overriding_system_value and not dialect.is_mysql else ""
    return Statement(f"INSERT INTO {_table(dialect, mapping)} ({', '.join(columns)}){overriding} "
                     f"VALUES ({', '.join(parts)})", tuple(params))
