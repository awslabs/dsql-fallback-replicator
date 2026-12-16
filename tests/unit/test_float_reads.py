# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""verify, and delete-then-insert, read a MySQL FLOAT column as a DOUBLE.

MySQL's text protocol sends a FLOAT with about six significant digits: 0.33333334 (the single
of 1/3) comes back as 0.333333, which is another single, so verify called every such row
different (a benchmark: 188,045 of 300,000 rows of value/3 data), and delete-then-insert wrote
the columns DSQL does not have back rounded. ``CAST(col AS DOUBLE)`` gives the stored single
exactly. DOUBLE comes back exactly as it is, and so does PostgreSQL's real (extra_float_digits 1,
which the target connection sets).

The tests of the SELECT text are the ones that fail without the change. The rest hold the
comparison to what a read as a DOUBLE gives (they model MySQL in Python, so they pass on either
code); tests/integration/test_encode_roundtrip.py and test_snapshot_verify.py run it on MySQL.
"""

from __future__ import annotations

import math
import struct
from decimal import Decimal
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.apply import encode_mysql
from dsql_fallback_replicator.apply import sql as apply_sql
from dsql_fallback_replicator.apply.batch import RowChange
from dsql_fallback_replicator.apply.encoding import EncodePolicy, LossyConversionError
from dsql_fallback_replicator.mapping.conversions import choose_conversion
from dsql_fallback_replicator.mapping.model import Classification, ColumnMapping, TableMapping
from dsql_fallback_replicator.record.decode import decode_value
from dsql_fallback_replicator.target import rows as target_rows
from dsql_fallback_replicator.target.catalog import ColumnInfo
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

from .catalog_builders import col
from .float_values import pg_text, single

FAIL = EncodePolicy()
NULL = EncodePolicy(lossy="null")
CLAMP = EncodePolicy(lossy="clamp")


def as_text(stored: float) -> float:
    """What MySQL's text protocol gives for a stored FLOAT (six significant digits)."""
    return float(f"{stored:.6g}")


def column(name: str, source: ColumnInfo, target: ColumnInfo, engine: str, *, is_pk: bool = False) -> ColumnMapping:
    conversion = choose_conversion(source, target, engine)
    assert conversion is not None
    return ColumnMapping(target=target, source_name=name, source_type=source.type, conversion=conversion, is_pk=is_pk)


def my(name: str, source_type: str, target_type: str, full_type: Optional[str] = None, **extra: Any) -> ColumnMapping:
    return column(name, col(name, source_type), col(name, target_type, full_type=full_type, **extra), "aurora-mysql")


class _Db:
    def __init__(self, dialect: Any) -> None:
        self.dialect = dialect
        self.statements: list[str] = []

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        self.statements.append(sql)
        return []


def _select_list(dialect: Any, columns: list[ColumnMapping]) -> str:
    engine = "aurora-mysql" if dialect is MYSQL else "aurora-postgresql"
    key = column("id", col("id", "int8"), col("id", "bigint" if dialect is MYSQL else "int8"), engine, is_pk=True)
    mapping = TableMapping("app.m", "app.m", Classification.OK, target_schema="app", target_table="m",
                           columns=(key, *columns), pk=("id",))
    db = _Db(dialect)
    assert target_rows.read_by_key(db, mapping, [(1,)], columns) == {}       # type: ignore[arg-type]
    [sql] = db.statements
    return sql[len("SELECT "):sql.index(" FROM ")]


def test_mysql_float_columns_are_read_as_double() -> None:
    columns = [
        my("f", "float4", "float"),
        my("fu", "float4", "float", "float unsigned", unsigned=True),
        my("fmd", "float4", "float", "float(7,4)"),
        my("n", "float8", "float"),                 # a double rounded to FLOAT is compared as a single too
        my("d", "float8", "double"),
        my("p", "float4", "double"),                # FLOAT(30): MySQL stores it as DOUBLE and says so
        my("q", "int4", "int"),
    ]
    assert _select_list(MYSQL, columns) == ("`id`, CAST(`f` AS DOUBLE), CAST(`fu` AS DOUBLE), CAST(`fmd` AS DOUBLE), "
                                            "CAST(`n` AS DOUBLE), `d`, `p`, `q`")


def test_delete_then_insert_reads_a_mysql_float_column_dsql_lacks_as_double() -> None:
    """The values are written back after the delete: the six-digit text would round the column."""
    key = my("id", "int8", "bigint")
    key = ColumnMapping(target=key.target, source_name="id", source_type="int8", conversion=key.conversion, is_pk=True)
    excluded = (col("f", "float", full_type="float"), col("p", "double", full_type="float(30)"),
                col("t", "varchar", full_type="varchar(9)"))
    mapping = TableMapping("app.m", "app.m", Classification.OK, target_schema="app", target_table="m",
                           columns=(key,), pk=("id",), excluded_target_columns=("f", "p", "t"), excluded_columns=excluded)
    change = RowChange("app.m", "app.m", "1", 1, "upsert", (1,), ("id",), (1,), "tx", None, 0)
    statement = apply_sql.excluded_values_statement(MYSQL, mapping, change)
    assert statement.sql.startswith("SELECT CAST(`f` AS DOUBLE), `p`, `t` FROM `app`.`m` WHERE ")
    # PostgreSQL reads every one as text and casts it back on insert.
    statement = apply_sql.excluded_values_statement(POSTGRESQL, mapping, change)
    assert statement.sql.startswith('SELECT "f"::text, "p"::text, "t"::text FROM "app"."m" WHERE ')


def test_postgresql_real_columns_are_read_as_they_are() -> None:
    # PostgreSQL prints a real with as many digits as it takes to read it back (extra_float_digits).
    real = column("f", col("f", "float4"), col("f", "float4", cast_type="real"), "aurora-postgresql")
    double = column("d", col("d", "float8"), col("d", "float8", cast_type="double precision"), "aurora-postgresql")
    assert _select_list(POSTGRESQL, [real, double]) == '"id", "f", "d"'


# 1/3-like values, a value of one decimal digit, integers above 2**24, large singles, the largest
# one, the smallest normal one, subnormals, zero, and negative zero (replication sends it as
# -0e0, which a FLOAT keeps: the converter's -0.0 is a DECIMAL to MySQL and was stored as 0).
EDGES = [1 / 3, 2 / 3, -1 / 3, 10 / 3, 1e7 / 3, 0.1, 16777217.0, 123456789.0, 3.3e38, -3.3e38,
         3.4028234663852886e38, -3.4028234663852886e38, 1.1754943508222875e-38, 1.401298464324817e-45, 5e-39,
         -5e-39, 1e-10, 0.0, -0.0]


def _expected(mapping: ColumnMapping, value: float, policy: EncodePolicy = FAIL) -> Any:
    """What replication writes for a DSQL real: the CDC record's number, decoded and encoded."""
    decoded = decode_value("float4", Decimal(pg_text(value)), column=mapping.name)
    return encode_mysql.encode_value(mapping, decoded, policy)


@pytest.mark.parametrize("value", EDGES)
def test_the_stored_float_read_as_double_equals_what_replication_wrote(value: float) -> None:
    mapping = my("f", "float4", "float")
    expected = _expected(mapping, value)
    read = single(float(expected))          # the column holds a single; CAST(... AS DOUBLE) gives exactly it
    comparer = target_rows.Comparer([mapping])
    assert comparer.differing([expected], [read]) == []
    assert target_rows.differing_columns([expected], [read], [mapping]) == []
    assert target_rows.canonical(read, mapping) == target_rows.canonical(expected, mapping)


def test_the_text_form_was_another_single() -> None:
    """Why the column is cast: the six-digit text of 1/3's single reads as another single."""
    mapping = my("f", "float4", "float")
    expected = _expected(mapping, 1 / 3)
    assert as_text(single(expected)) == 0.333333
    assert target_rows.Comparer([mapping]).differing([expected], [as_text(single(expected))]) == ["f"]
    # A value whose single needs no more than six digits was equal either way.
    assert target_rows.Comparer([mapping]).differing([_expected(mapping, 0.1)], [as_text(single(0.1))]) == []


def test_a_double_rounded_to_float_compares_at_single_precision() -> None:
    mapping = my("n", "float8", "float")
    expected = encode_mysql.encode_value(mapping, 1 / 3, FAIL)
    assert expected == 1 / 3
    assert target_rows.Comparer([mapping]).differing([expected], [single(1 / 3)]) == []


def test_values_float_cannot_hold() -> None:
    """NaN and Infinity: policy.lossy decides what replication writes, and the stored result equals it."""
    mapping = my("f", "float4", "float")
    comparer = target_rows.Comparer([mapping])
    largest = single(encode_mysql.FLOAT_MAX)
    for value in (math.inf, -math.inf):
        clamped = encode_mysql.encode_value(mapping, value, CLAMP)
        assert abs(clamped) == encode_mysql.FLOAT_MAX
        assert comparer.differing([clamped], [math.copysign(largest, value)]) == []
        with pytest.raises(LossyConversionError):
            encode_mysql.encode_value(mapping, value, FAIL)          # dead-lettered: not compared
    assert encode_mysql.encode_value(mapping, math.nan, NULL) is None
    assert comparer.differing([None], [None]) == []
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(mapping, math.nan, CLAMP)
    assert largest == encode_mysql.FLOAT_MAX == FLT_MAX


# --------------------------------------------------------------------------- the edges of FLOAT's range

FLT_MAX = 3.4028234663852886e38                 # the largest single
FLT_MIN = 1.1754943508222875e-38                # the smallest normal single
FLT_TRUE_MIN = 1.401298464324817e-45            # the smallest subnormal single
POLICIES = [pytest.param(FAIL, id="fail"), pytest.param(NULL, id="null"), pytest.param(CLAMP, id="clamp")]
SINGLES = [FLT_MAX, -FLT_MAX, 3.4028232635611926e38, FLT_MIN, -FLT_MIN, 5.877471754111438e-39, FLT_TRUE_MIN,
           -FLT_TRUE_MIN, 0.0, -0.0]


def _same(a: float, b: float) -> bool:
    return a == b and math.copysign(1.0, a) == math.copysign(1.0, b)


def _encoded(mapping: ColumnMapping, decoded: Any, policy: EncodePolicy) -> Any:
    """``encode_value``, checked against the compiled encoder the batch builder uses."""
    value = encode_mysql.encode_value(mapping, decoded, policy)
    compiled = encode_mysql.encoder(mapping, policy)(decoded)
    assert repr(compiled) == repr(value)
    return value


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("value", SINGLES)
def test_every_dsql_real_reaches_a_mysql_float(value: float, policy: EncodePolicy) -> None:
    """DSQL prints its largest real as 3.4028235e+38, the shortest decimal that reads back as it.
    As a double that is above FLOAT's range, so replication dead-lettered the change under the
    default ``lossy: fail`` (and null wrote NULL, clamp 3.402823466e38) although FLOAT holds the
    value exactly. It is sent as the single itself; every other single as DSQL printed it."""
    mapping = my("f", "float4", "float")
    written = _encoded(mapping, decode_value("float4", Decimal(pg_text(value)), column="f"), policy)
    assert type(written) is float and abs(written) <= FLT_MAX        # MySQL refuses a FLOAT above FLT_MAX
    assert _same(single(written), value)
    assert _same(written, value if abs(value) == FLT_MAX else float(pg_text(value)))
    # verify reads the column as a DOUBLE, which gives the stored single exactly.
    comparer = target_rows.Comparer([mapping])
    assert comparer.differing([written], [single(written)]) == []
    assert target_rows.differing_columns([written], [single(written)], [mapping]) == []


def test_the_largest_real_in_every_form_dsql_prints_it() -> None:
    """With extra_float_digits = 3 PostgreSQL prints nine digits: 3.40282347e+38, above FLT_MAX too."""
    mapping = my("f", "float4", "float")
    assert pg_text(FLT_MAX) == "3.4028235e+38"
    for text in ("3.4028235e+38", "3.40282347e+38", "3.4028235677973362e+38", "-3.4028235e+38"):
        decoded = decode_value("float4", Decimal(text), column="f")
        assert abs(decoded) > FLT_MAX
        assert encode_mysql.encode_value(mapping, decoded, FAIL) == math.copysign(FLT_MAX, decoded)


# Beyond a single's range, whatever the source: from the midpoint between FLT_MAX and 2**128 up
# (rounded to even, it is the infinite single), 2**128 itself (the next power of two above the
# largest single), larger numbers, and any double above FLT_MAX, which MySQL refuses.
OUT_OF_RANGE = [("float4", "3.4028235677973366e+38"), ("float4", "3.402823669209385e+38"),
                ("float4", "3.4028237e+38"), ("float4", "-3.4028237e+38"), ("float4", "1e+39"),
                ("float8", "3.4028235e+38"), ("float8", "-3.4028235e+38"), ("float8", "3.402823466385289e+38"),
                ("numeric", "3.4028235E+38")]


@pytest.mark.parametrize("source, text", OUT_OF_RANGE)
def test_numbers_above_the_largest_single_follow_policy_lossy(source: str, text: str) -> None:
    mapping = my("f", source, "float")
    decoded = decode_value(source, Decimal(text) if source != "numeric" else text, column="f")
    with pytest.raises(LossyConversionError, match="cannot be stored in float"):
        _encoded(mapping, decoded, FAIL)
    assert _encoded(mapping, decoded, NULL) is None
    clamped = _encoded(mapping, decoded, CLAMP)
    assert clamped == math.copysign(FLT_MAX, float(decoded))
    assert target_rows.Comparer([mapping]).differing([clamped], [single(clamped)]) == []


@pytest.mark.parametrize("policy", POLICIES)
def test_a_double_that_is_a_single_reaches_float_and_double_columns_are_unchanged(policy: EncodePolicy) -> None:
    """A DSQL double precision holding the largest single was refused too (3.402823466e38 was the
    bound); MySQL stores it. DOUBLE columns get the number as it is, a real's decimal included."""
    assert _encoded(my("n", "float8", "float"), FLT_MAX, policy) == FLT_MAX
    assert _encoded(my("n", "float8", "float"), -FLT_MAX, policy) == -FLT_MAX
    real = decode_value("float4", Decimal("3.4028235e+38"), column="d")
    assert _encoded(my("d", "float4", "double"), real, policy) == 3.4028235e38
    assert _encoded(my("d", "float8", "double"), 3.4028235e38, policy) == 3.4028235e38
    assert _encoded(my("p", "float4", "double", "float(30)"), real, policy) == 3.4028235e38


def test_null_and_a_real_difference() -> None:
    mapping = my("f", "float4", "float")
    comparer = target_rows.Comparer([mapping])
    expected = _expected(mapping, 1 / 3)
    assert comparer.differing([None], [None]) == []
    assert comparer.differing([expected], [None]) == ["f"]
    after = struct.unpack("f", struct.pack("I", struct.unpack("I", struct.pack("f", expected))[0] + 1))[0]
    assert comparer.differing([expected], [after]) == ["f"]            # the next single is a difference


@pytest.mark.parametrize("value, text", [
    (0.3333333432674408, "0.33333334"), (0.33333334, "0.33333334"), (1 / 3, "0.33333334"), (0.1, "0.1"),
    (16777216.0, "16777216.0"), (1.401298464324817e-45, "1e-45"), (3.4028234663852886e38, "3.4028235e+38"),
    (-0.0, "-0.0"), (0.0, "0.0"), (math.inf, "inf"), (1e39, "1e+39"), (None, "None"), (Decimal("1.5"), "Decimal('1.5')"),
])
def test_show_values_gives_a_single_by_its_shortest_form(value: Any, text: str) -> None:
    """``verify --show-values``: a FLOAT read as a DOUBLE looked unlike the equal value
    replication writes (0.3333333432674408 next to 0.33333334)."""
    assert target_rows.shown(value, my("f", "float4", "float")) == text


def test_show_values_gives_other_columns_as_they_are() -> None:
    assert target_rows.shown(1 / 3, my("d", "float8", "double")) == "0.3333333333333333"
    assert target_rows.shown(0.3333333432674408, my("d", "float4", "double")) == "0.3333333432674408"
    assert target_rows.shown("x", my("t", "text", "text")) == "'x'"
