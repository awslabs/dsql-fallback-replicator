# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""verify tells a MySQL zero date from NULL and from other dates Python cannot hold.

With ``policy.zero_date: zero-date`` replication writes 0000-00-00 for DSQL's NULL in a NOT NULL
column. The driver returns None for it, so verify compared '0000-00-00' with None and called every
such row different. ``read_by_key`` asks MySQL which values are zero dates. MySQL is modelled here:
the stored text goes through the driver's own converter.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Optional

import pytest
from mysql.connector.conversion import MySQLConverter

from dsql_fallback_replicator.apply import encode_mysql
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.mapping.model import Classification, ColumnMapping, TableMapping
from dsql_fallback_replicator.target import rows as target_rows
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

from .catalog_builders import col
from .test_float_reads import column, my

ZERO = EncodePolicy(zero_date="zero-date")
DEFAULT = EncodePolicy(zero_date="default")
TYPES = [("date", "date", "date"), ("timestamp", "datetime", "datetime(6)"), ("timestamptz", "timestamp", "timestamp")]
KEY = column("id", col("id", "int8"), col("id", "bigint"), "aurora-mysql", is_pk=True)


class _Mysql:
    """One row (id 1) with the value ``stored`` (MySQL's text for it, None for NULL) in column ``c``."""

    dialect = MYSQL

    def __init__(self, stored: Optional[str], ttype: str) -> None:
        self.stored, self.ttype = stored, ttype

    def _value(self, expression: str) -> Any:
        if expression == "`id`":
            return 1
        if expression == "`c` + 0 = 0":
            return None if self.stored is None else int(not self.stored.strip("0-:. "))
        assert expression == "`c`"
        if self.stored is None:
            return None
        convert = MySQLConverter._date_to_python if self.ttype == "date" else MySQLConverter._datetime_to_python
        return convert(self.stored.encode())

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        return [tuple(self._value(e) for e in sql[len("SELECT "):sql.index(" FROM ")].split(", "))]


def differing(mapping: ColumnMapping, value: Any, stored: Optional[str], policy: EncodePolicy) -> list[str]:
    """What verify reports for DSQL's ``value`` when the target holds ``stored``."""
    table = TableMapping("app.m", "app.m", Classification.OK, target_schema="app", target_table="m",
                         columns=(KEY, mapping), pk=("id",))
    db = _Mysql(stored, mapping.target.type)
    [got] = target_rows.read_by_key(db, table, [(1,)], [mapping]).values()       # type: ignore[arg-type]
    assert len(got) == 1
    expected = [encode_mysql.encode_value(mapping, value, policy)]
    result = target_rows.Comparer([mapping]).differing(expected, got)
    assert target_rows.differing_columns(expected, got, [mapping]) == result
    return result


def texts(ttype: str, day: str) -> str:
    return day if ttype == "date" else f"{day} 00:00:00" + (".000000" if ttype == "datetime" else "")


@pytest.mark.parametrize("source, ttype, full", TYPES)
def test_a_zero_date_in_a_not_null_column(source: str, ttype: str, full: str) -> None:
    mapping = my("c", source, ttype, full, nullable=False)
    real = date(2024, 1, 2) if ttype == "date" else datetime(2024, 1, 2)
    zero, stored = texts(ttype, "0000-00-00"), texts(ttype, "2024-01-02")
    assert differing(mapping, None, zero, ZERO) == []              # what replication wrote for NULL
    assert differing(mapping, None, stored, ZERO) == ["c"]
    # Dates Python cannot hold either, but not the zero date.
    assert differing(mapping, None, texts(ttype, "2024-00-00"), ZERO) == ["c"]
    assert differing(mapping, None, texts(ttype, "2024-02-31"), ZERO) == ["c"]
    for policy in (EncodePolicy(), ZERO, DEFAULT):
        assert differing(mapping, real, zero, policy) == ["c"]
        assert differing(mapping, real, stored, policy) == []
    assert differing(mapping, None, zero, DEFAULT) == []           # DEFAULT is not compared


@pytest.mark.parametrize("source, ttype, full", TYPES)
def test_a_nullable_column_is_compared_as_before(source: str, ttype: str, full: str) -> None:
    """NULL is written as NULL there under every policy; a zero date the migration read as NULL
    still counts as NULL."""
    mapping = my("c", source, ttype, full)
    for policy in (EncodePolicy(), ZERO, DEFAULT):
        assert differing(mapping, None, None, policy) == []
        assert differing(mapping, None, texts(ttype, "0000-00-00"), policy) == []
        assert differing(mapping, None, texts(ttype, "2024-01-02"), policy) == ["c"]


def test_only_not_null_mysql_dates_are_asked_about() -> None:
    statements: list[str] = []

    class Db:
        def __init__(self, dialect: Any) -> None:
            self.dialect = dialect

        def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
            statements.append(sql)
            return []

    table = TableMapping("app.m", "app.m", Classification.OK, target_schema="app", target_table="m",
                         columns=(KEY,), pk=("id",))
    columns = [my("a", "date", "date"), my("b", "date", "date", nullable=False), my("n", "int4", "int", nullable=False)]
    target_rows.read_by_key(Db(MYSQL), table, [(1,)], columns)                   # type: ignore[arg-type]
    pg = column("b", col("b", "date"), col("b", "date", nullable=False, cast_type="date"), "aurora-postgresql")
    target_rows.read_by_key(Db(POSTGRESQL), table, [(1,)], [pg])                 # type: ignore[arg-type]
    assert statements[0].startswith("SELECT `id`, `a`, `b`, `n`, `b` + 0 = 0 FROM ")
    assert statements[1].startswith('SELECT "id", "b" FROM ')
