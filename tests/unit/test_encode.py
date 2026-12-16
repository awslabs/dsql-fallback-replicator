# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Encoders and conversion choice (task 3.6, requirements 10-1~6, 11-1, 11-6, 11-7)."""

from __future__ import annotations

import math
import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pytest

from dsql_fallback_replicator.apply import encode_mysql, encode_pg
from dsql_fallback_replicator.apply.encoding import USE_DEFAULT, EncodeError, EncodePolicy, LossyConversionError
from dsql_fallback_replicator.mapping.conversions import choose_conversion
from dsql_fallback_replicator.mapping.model import ColumnMapping, Conversion
from dsql_fallback_replicator.record.decode import END_OF_DAY, INFINITY, NEG_INFINITY, JsonText
from dsql_fallback_replicator.target.catalog import ColumnInfo

from .catalog_builders import col

FAIL = EncodePolicy()
NULL = EncodePolicy(lossy="null")
CLAMP = EncodePolicy(lossy="clamp")


def mapping(source: ColumnInfo, target: ColumnInfo, engine: str, *, is_pk: bool = False,
            sql_expr: str | None = None) -> ColumnMapping:
    conversion = choose_conversion(source, target, engine)
    assert conversion is not None, f"{source.type} -> {target.full_type} unsupported"
    return ColumnMapping(target=target, source_name=source.name, source_type=source.type, conversion=conversion,
                         is_pk=is_pk, sql_expr=sql_expr)


def my(source_type: str, target_type: str, full_type: str | None = None, **target_extra) -> ColumnMapping:
    source_extra = target_extra.pop("source", {})
    is_pk = target_extra.pop("is_pk", False)
    return mapping(col("c", source_type, **source_extra), col("c", target_type, full_type=full_type, **target_extra),
                   "aurora-mysql", is_pk=is_pk)


def pg(source_type: str, target_type: str, cast: str, **target_extra) -> ColumnMapping:
    source_extra = target_extra.pop("source", {})
    return mapping(col("c", source_type, **source_extra),
                   col("c", target_type, cast_type=cast, **target_extra), "aurora-postgresql")


# --------------------------------------------------------------------------- conversion choice


@pytest.mark.parametrize(
    "source, target, full_type, kind",
    [
        ("bool", "tinyint", "tinyint(1)", "bool-int"),
        ("text", "enum", "enum('a','b')", "text"),
        ("text", "set", "set('a','b')", "text"),
        ("int4", "bit", "bit(8)", "int-bit"),
        ("int2", "year", "year", "int-year"),
        ("int4", "mediumint", "mediumint", "int"),
        ("numeric", "bigint", "bigint unsigned", "numeric-int"),
        ("timestamp", "datetime", "datetime(6)", "datetime"),
        ("timestamptz", "timestamp", "timestamp(6)", "datetime"),
        ("bytea", "blob", "blob", "bytes"),
        ("numeric", "decimal", "decimal(12,2)", "decimal"),
        ("uuid", "char", "char(36)", "uuid-text"),
        ("jsonb", "json", "json", "json"),
        ("interval", "bigint", "bigint", "interval-us"),
        ("timetz", "time", "time(6)", "time"),
    ],
)
def test_mysql_reverse_conversions_follow_the_migration_tool(source: str, target: str, full_type: str,
                                                            kind: str) -> None:
    extra = {"char_max_length": 36} if target == "char" else {}
    conversion = choose_conversion(col("c", source), col("c", target, full_type=full_type, **extra), "aurora-mysql")
    assert conversion is not None and conversion.kind == kind


@pytest.mark.parametrize(
    "source, target, engine",
    [
        ("uuid", "int8", "aurora-postgresql"),
        ("int8", "uuid", "aurora-postgresql"),
        ("bool", "int", "aurora-mysql"),
        ("oidvector", "oidvector", "aurora-postgresql"),
        ("timestamp", "date", "aurora-mysql"),
        ("bytea", "varchar", "aurora-mysql"),
    ],
)
def test_unsupported_pairs(source: str, target: str, engine: str) -> None:
    assert choose_conversion(col("c", source), col("c", target), engine) is None


def test_narrowing_produces_init_warnings() -> None:
    conversion = choose_conversion(
        col("c", "numeric", full_type="numeric(18,6)", numeric_precision=18, numeric_scale=6),
        col("c", "numeric", full_type="numeric(10,2)", numeric_precision=10, numeric_scale=2), "aurora-postgresql")
    assert conversion is not None and any("narrower" in w for w in conversion.warnings)
    conversion = choose_conversion(col("c", "numeric"), col("c", "decimal", full_type="decimal(65,10)",
                                                            numeric_precision=65, numeric_scale=10), "aurora-mysql")
    assert conversion is not None and any("1000" in w for w in conversion.warnings)


def test_exactness() -> None:
    assert not choose_conversion(col("c", "float8"), col("c", "float4"), "aurora-postgresql").exact
    assert not choose_conversion(col("c", "text"), col("c", "inet", full_type="inet"), "aurora-postgresql").exact
    assert choose_conversion(col("c", "int4"), col("c", "int8"), "aurora-postgresql").exact
    assert choose_conversion(col("c", "uuid"), col("c", "binary", full_type="binary(16)", char_max_length=16),
                             "aurora-mysql").exact


# --------------------------------------------------------------------------- PostgreSQL encoder


def test_pg_placeholders_cast_without_typmod() -> None:
    column = pg("varchar", "varchar", "character varying", full_type="varchar(3)", char_max_length=3)
    assert encode_pg.placeholder(column) == "%s::character varying"


def test_pg_markers_and_wrappers() -> None:
    ts = pg("timestamptz", "timestamptz", "timestamp with time zone")
    assert encode_pg.encode_value(ts, INFINITY) == "infinity"
    assert encode_pg.encode_value(ts, NEG_INFINITY) == "-infinity"
    d = pg("date", "date", "date")
    assert encode_pg.encode_value(d, INFINITY) == "infinity"
    t = pg("time", "time", "time without time zone")
    assert encode_pg.encode_value(t, END_OF_DAY) == "24:00:00"
    j = pg("json", "jsonb", "jsonb")
    assert encode_pg.encode_value(j, JsonText('{"a":1}')) == '{"a":1}'
    u = pg("uuid", "text", "text")
    assert encode_pg.encode_value(u, uuid.UUID(int=1)) == "00000000-0000-0000-0000-000000000001"
    assert encode_pg.encode_value(ts, None) is None


def test_pg_numeric_scale_is_checked_instead_of_rounded() -> None:
    column = pg("numeric", "numeric", "numeric", full_type="numeric(10,2)", numeric_precision=10, numeric_scale=2)
    assert encode_pg.encode_value(column, Decimal("1.20")) == Decimal("1.20")
    assert encode_pg.encode_value(column, Decimal("NaN")).is_nan()
    assert encode_pg.encode_value(column, Decimal("Infinity")) == Decimal("Infinity")
    with pytest.raises(LossyConversionError):
        encode_pg.encode_value(column, Decimal("1.005"))
    # 1000 integer digits: the scale check must not round at the default 28-digit precision
    assert encode_pg.encode_value(column, Decimal("1" * 1000 + ".50")) == Decimal("1" * 1000 + ".50")
    with pytest.raises(LossyConversionError):
        encode_pg.encode_value(column, Decimal("1" * 1000 + ".505"))


def test_pg_numeric_to_integer_rejects_fractions() -> None:
    column = pg("numeric", "int8", "bigint")
    assert encode_pg.encode_value(column, Decimal("42.000")) == 42
    with pytest.raises(LossyConversionError):
        encode_pg.encode_value(column, Decimal("42.5"))
    with pytest.raises(LossyConversionError):
        encode_pg.encode_value(column, Decimal("NaN"))


def test_pg_fractional_seconds_are_checked() -> None:
    column = pg("timestamp", "timestamp", "timestamp without time zone", full_type="timestamp(3)",
                datetime_precision=3)
    assert encode_pg.encode_value(column, datetime(2026, 1, 1, 0, 0, 0, 123000)) == datetime(2026, 1, 1, 0, 0, 0, 123000)
    with pytest.raises(LossyConversionError):
        encode_pg.encode_value(column, datetime(2026, 1, 1, 0, 0, 0, 123456))


def test_pg_expression_placeholder_escapes_percent() -> None:
    target = col("c", "text", cast_type="text")
    column = mapping(col("c", "text"), target, "aurora-postgresql", sql_expr="format('%s!', {value})")
    assert encode_pg.placeholder(column) == "format('%%s!', %s::text)"


# --------------------------------------------------------------------------- MySQL encoder


def test_mysql_bool_and_ints() -> None:
    assert encode_mysql.encode_value(my("bool", "tinyint", "tinyint(1)"), True) == 1
    tiny = my("int4", "tinyint", "tinyint")
    assert encode_mysql.encode_value(tiny, 127) == 127
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(tiny, 128)
    assert encode_mysql.encode_value(tiny, 128, CLAMP) == 127
    assert encode_mysql.encode_value(tiny, -200, CLAMP) == -128
    unsigned = my("int8", "bigint", "bigint unsigned", unsigned=True)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(unsigned, -1)


def test_mysql_null_policy_needs_a_nullable_column() -> None:
    nullable = my("int4", "tinyint", "tinyint", nullable=True)
    assert encode_mysql.encode_value(nullable, 1000, NULL) is None
    required = my("int4", "tinyint", "tinyint", nullable=False)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(required, 1000, NULL)


def test_mysql_primary_key_columns_always_fail() -> None:
    column = my("int4", "tinyint", "tinyint", is_pk=True, nullable=False)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, 1000, CLAMP)


def test_mysql_bit_and_year() -> None:
    bit = my("int4", "bit", "bit(4)")
    assert encode_mysql.encode_value(bit, 15) == 15
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(bit, 16)
    assert encode_mysql.encode_value(bit, -1, CLAMP) == 0
    year = my("int2", "year", "year")
    assert encode_mysql.encode_value(year, 2026) == 2026 and encode_mysql.encode_value(year, 0) == 0
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(year, 1900)


def test_mysql_decimal() -> None:
    column = my("numeric", "decimal", "decimal(5,2)", numeric_precision=5, numeric_scale=2)
    assert encode_mysql.encode_value(column, Decimal("123.40")) == Decimal("123.40")
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, Decimal("1.005"))
    assert encode_mysql.encode_value(column, Decimal("1.005"), CLAMP) == Decimal("1.01")
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, Decimal("1000"))
    assert encode_mysql.encode_value(column, Decimal("1000"), CLAMP) == Decimal("999.99")
    assert encode_mysql.encode_value(column, Decimal("-Infinity"), CLAMP) == Decimal("-999.99")
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, Decimal("NaN"), CLAMP)   # NaN has no nearest value
    huge = my("numeric", "decimal", "decimal(65,0)", numeric_precision=65, numeric_scale=0)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(huge, Decimal("9" * 70))


def test_mysql_numeric_to_bigint_unsigned() -> None:
    column = my("numeric", "bigint", "bigint unsigned", unsigned=True)
    assert encode_mysql.encode_value(column, Decimal("18446744073709551615")) == 2**64 - 1
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, Decimal("18446744073709551616"))
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, Decimal("1.5"))


def test_mysql_float_specials() -> None:
    column = my("float8", "double", "double")
    assert encode_mysql.encode_value(column, 1.5) == 1.5
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, math.nan, CLAMP)
    assert encode_mysql.encode_value(column, math.inf, CLAMP) == encode_mysql.DOUBLE_MAX
    single = my("float8", "float", "float")
    assert encode_mysql.encode_value(single, 1e39, CLAMP) == encode_mysql.FLOAT_MAX


def test_mysql_dates() -> None:
    column = my("date", "date", "date")
    assert encode_mysql.encode_value(column, date(2026, 11, 1)) == date(2026, 11, 1)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, date(999, 1, 1))
    assert encode_mysql.encode_value(column, INFINITY, CLAMP) == date(9999, 12, 31)
    assert encode_mysql.encode_value(column, NEG_INFINITY, CLAMP) == date(1000, 1, 1)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, INFINITY)


def test_mysql_datetime_and_timestamp() -> None:
    dt = my("timestamptz", "datetime", "datetime(6)", datetime_precision=6)
    aware = datetime(2026, 11, 1, 9, 0, tzinfo=timezone(timedelta(hours=9)))
    assert encode_mysql.encode_value(dt, aware) == datetime(2026, 11, 1, 0, 0)
    wall = my("timestamp", "datetime", "datetime(0)", datetime_precision=0)
    assert encode_mysql.encode_value(wall, datetime(2026, 11, 1, 9, 0)) == datetime(2026, 11, 1, 9, 0)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(wall, datetime(2026, 11, 1, 9, 0, 0, 500))
    ts = my("timestamptz", "timestamp", "timestamp(6)", datetime_precision=6)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(ts, datetime(2040, 1, 1, tzinfo=timezone.utc))
    assert encode_mysql.encode_value(ts, INFINITY, CLAMP) == encode_mysql.TIMESTAMP_MAX


def test_mysql_times() -> None:
    column = my("timetz", "time", "time(6)", datetime_precision=6)
    assert encode_mysql.encode_value(column, time(1, 2, 3, tzinfo=timezone.utc)) == time(1, 2, 3)
    end = my("time", "time", "time(0)", datetime_precision=0)
    assert encode_mysql.encode_value(end, END_OF_DAY) == timedelta(hours=24)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(end, time(1, 2, 3, 4))


def test_mysql_zero_date_policy() -> None:
    column = my("timestamp", "datetime", "datetime", nullable=False)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, None)
    assert encode_mysql.encode_value(column, None, EncodePolicy(zero_date="zero-date")) == "0000-00-00 00:00:00"
    assert encode_mysql.encode_value(column, None, EncodePolicy(zero_date="default")) is USE_DEFAULT
    date_column = my("date", "date", "date", nullable=False)
    assert encode_mysql.encode_value(date_column, None, EncodePolicy(zero_date="zero-date")) == "0000-00-00"
    other = my("text", "varchar", "varchar(10)", nullable=False)
    assert encode_mysql.encode_value(other, None) is None   # MySQL rejects it; dead-lettered (20-12)


def test_mysql_uuid_json_bytes_interval() -> None:
    value = uuid.UUID("550e8400-e29b-41d4-a716-446655440000")
    assert encode_mysql.encode_value(my("uuid", "char", "char(36)", char_max_length=36), value) == str(value)
    assert encode_mysql.encode_value(my("uuid", "binary", "binary(16)", char_max_length=16), value) == value.bytes
    assert encode_mysql.encode_value(my("json", "json", "json"), JsonText("[1]")) == "[1]"
    assert encode_mysql.encode_value(my("bytea", "blob", "blob"), b"\x00") == b"\x00"
    assert encode_mysql.encode_value(my("interval", "bigint", "bigint"), timedelta(days=1)) == 86_400_000_000


def test_mysql_wrong_python_type_is_an_encode_error() -> None:
    with pytest.raises(EncodeError):
        encode_mysql.encode_value(my("int4", "int", "int"), "1")
    with pytest.raises(EncodeError):
        encode_mysql.encode_value(my("date", "date", "date"), datetime(2026, 1, 1))


def test_mysql_raw_expression_value() -> None:
    target = col("took", "time", full_type="time(6)")
    assert choose_conversion(col("took", "interval"), target, "aurora-mysql") is None
    column = ColumnMapping(target=target, source_name="took", source_type="interval",
                           conversion=Conversion("raw", False), sql_expr="SEC_TO_TIME({value} / 1000000)")
    assert encode_mysql.placeholder(column) == "SEC_TO_TIME(%s / 1000000)"
    assert encode_mysql.encode_value(column, timedelta(seconds=2)) == 2_000_000


# --------------------------------------------------------------------------- policy.fractional_seconds


def test_fractions_round_half_up_like_the_database() -> None:
    from datetime import datetime as dt, time as tm

    from dsql_fallback_replicator.apply.encoding import round_fraction

    assert round_fraction(dt(2026, 11, 6, 12, 0, 0, 499_999), 0) == dt(2026, 11, 6, 12, 0, 0)
    assert round_fraction(dt(2026, 11, 6, 12, 0, 0, 500_000), 0) == dt(2026, 11, 6, 12, 0, 1)
    assert round_fraction(dt(2026, 12, 31, 23, 59, 59, 999_999), 3) == dt(2027, 1, 1)
    assert round_fraction(dt(2026, 11, 6, 12, 0, 0, 123_456), 3) == dt(2026, 11, 6, 12, 0, 0, 123_000)
    assert round_fraction(tm(10, 0, 0, 600_000), 0) == tm(10, 0, 1)
    assert round_fraction(tm(23, 59, 59, 600_000), 0) is None          # would be 24:00:00
    assert round_fraction(dt(9999, 12, 31, 23, 59, 59, 999_999), 0) is None


ROUND = EncodePolicy(fractional_seconds="round")


def test_mysql_datetime_0_rounds_dsql_microseconds_only_when_asked() -> None:
    """DSQL now() fills 6 digits; a MySQL DATETIME keeps 0: every such change was dead-lettered."""
    column = my("timestamp", "datetime", "datetime", datetime_precision=0)
    value = datetime(2026, 11, 6, 15, 30, 0, 734_912)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(column, value, EncodePolicy())
    assert encode_mysql.encode_value(column, value, ROUND) == datetime(2026, 11, 6, 15, 30, 1)
    assert encode_mysql.encode_value(column, datetime(2026, 11, 6, 15, 30, 0), ROUND) == datetime(2026, 11, 6, 15, 30)
    # clamp now also gives the stored (rounded) value, so verify compares what the target holds
    assert encode_mysql.encode_value(column, value, EncodePolicy(lossy="clamp")) == datetime(2026, 11, 6, 15, 30, 1)
    key = my("timestamp", "datetime", "datetime", datetime_precision=0, is_pk=True)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(key, value, ROUND)                      # keys never round


def test_extra_fractional_seconds_name_the_way_out() -> None:
    """The dead letter's reason says what to change: the policy where a rounded value exists, the
    column type for a key or a value whose rounding leaves the range. The code stays the same."""
    value = datetime(2026, 11, 6, 15, 30, 0, 734_912)
    policy_hint = "; policy.fractional_seconds: round stores it rounded"
    type_hint = "; declare the target column with more fractional digits"
    cases = [
        (encode_mysql, my("timestamp", "datetime", "datetime", datetime_precision=0), value, FAIL, policy_hint),
        (encode_mysql, my("timestamp", "datetime", "datetime", datetime_precision=0, is_pk=True), value, ROUND,
         type_hint),
        (encode_mysql, my("timestamp", "datetime", "datetime", datetime_precision=0),
         datetime(9999, 12, 31, 23, 59, 59, 700_000), ROUND, type_hint),            # rounds past the range
        (encode_mysql, my("time", "time", "time", datetime_precision=0), time(10, 0, 0, 250_000), FAIL, policy_hint),
        (encode_mysql, my("time", "time", "time", datetime_precision=0), time(23, 59, 59, 600_000), ROUND,
         type_hint),                                                                  # would be 24:00:00
        (encode_pg, pg("timestamp", "timestamp", "timestamp without time zone", full_type="timestamp(3)",
                       datetime_precision=3), value, FAIL, policy_hint),
    ]
    for module, column, given, policy, hint in cases:
        with pytest.raises(LossyConversionError) as raised:
            module.encode_value(column, given, policy)
        assert str(raised.value).endswith(hint), (column.target.full_type, given, str(raised.value))
        assert raised.value.code == "lossy_conversion"
    # the fast path of a compiled encoder hands extra digits to the same check
    with pytest.raises(LossyConversionError, match="round stores it rounded"):
        encode_mysql.encoder(cases[0][1], FAIL)(value)


def test_lossy_null_never_writes_null_for_extra_fractional_seconds() -> None:
    """lossy: null used to store NULL in a nullable DATETIME for every DSQL now() value. verify
    compares under the same policy, so it reported a match, and the timestamps were gone only
    after a rollback. Extra digits fail under null; clamp keeps the rounded value."""
    column = my("timestamptz", "datetime", "datetime", datetime_precision=0)
    assert column.target.nullable
    value = datetime(2026, 11, 6, 15, 30, 0, 734_912, tzinfo=timezone.utc)
    with pytest.raises(LossyConversionError, match="round stores it rounded"):
        encode_mysql.encode_value(column, value, NULL)
    with pytest.raises(LossyConversionError):
        encode_mysql.encoder(column, NULL)(value)
    clock = my("time", "time", "time", datetime_precision=0)
    with pytest.raises(LossyConversionError):
        encode_mysql.encode_value(clock, time(10, 0, 0, 250_000), NULL)
    assert encode_mysql.encode_value(column, value, CLAMP) == datetime(2026, 11, 6, 15, 30, 1)
    assert encode_mysql.encode_value(clock, time(10, 0, 0, 250_000), CLAMP) == time(10, 0, 0)
    # The other lossy cases keep null: an out-of-range date is still written as NULL.
    assert encode_mysql.encode_value(column, datetime(1, 1, 1, tzinfo=timezone.utc), NULL) is None


def test_pg_rounds_fractional_seconds_only_when_asked() -> None:
    column = pg("timestamp", "timestamp", "timestamp without time zone", full_type="timestamp(3)",
                datetime_precision=3)
    assert encode_pg.encode_value(column, datetime(2026, 1, 1, 0, 0, 0, 123_456), ROUND) == datetime(2026, 1, 1, 0, 0, 0, 123_000)


@pytest.mark.parametrize("kind, warning", [("interval", "30.4375 days"), ("timetz", "offset is lost")])
def test_postgresql_target_warns_what_the_cdc_format_loses(kind: str, warning: str) -> None:
    """Found in the Seoul E2E run: '2 years' arrived as '-731 days +12:00:00', '12:00+05:30' as '06:30+00'."""
    conversion = choose_conversion(col("c", kind), col("c", kind), "aurora-postgresql")
    assert conversion is not None and any(warning in w for w in conversion.warnings)
