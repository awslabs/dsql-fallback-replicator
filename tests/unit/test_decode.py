# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""DSQL CDC value decoding (task 3.2). Values follow the CDC record format documentation."""

from __future__ import annotations

import math
import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pytest

from dsql_fallback_replicator.record.decode import (
    DATE_NEG_INFINITY,
    DATE_POS_INFINITY,
    DATE_POS_INFINITY_WRAPPED,
    END_OF_DAY,
    INFINITY,
    NEG_INFINITY,
    PG_DATE_MAX_DAYS,
    PG_DATE_MIN_DAYS,
    SUPPORTED_TYPES,
    DecodeError,
    DecodeWarning,
    JsonText,
    UnsupportedType,
    decode_image,
    decode_value,
    dump_json,
)


@pytest.mark.parametrize(
    "type_name, raw, expected",
    [
        ("int2", 42, 42),
        ("int4", 1001, 1001),
        ("int8", 9223372036854775807, 9223372036854775807),
        ("int8", -9223372036854775808, -9223372036854775808),
        ("oid", 16384, 16384),
        ("float8", Decimal("3.141592653589793"), 3.141592653589793),
        ("float4", Decimal("3.14159"), 3.14159),
        ("float8", 7, 7.0),
        ("numeric", "123.45", Decimal("123.45")),
        ("numeric", "-0.000001", Decimal("-0.000001")),
        ("numeric", "1e-5", Decimal("0.00001")),
        ("bool", True, True),
        ("bool", False, False),
        ("text", "Hello, world!", "Hello, world!"),
        ("varchar", "", ""),
        ("bpchar", "ABC", "ABC"),
        ("name", "pg_class", "pg_class"),
        ("char", "A", "A"),
        ("bytea", "SGVsbG8gV29ybGQh", b"Hello World!"),
        ("date", 19797, date(2024, 3, 15)),
        ("date", 0, date(1970, 1, 1)),
        ("date", -1, date(1969, 12, 31)),
        ("time", 52200123456, time(14, 30, 0, 123456)),
        ("time", 0, time(0, 0)),
        ("timetz", 52200123456, time(14, 30, 0, 123456, tzinfo=timezone.utc)),
        ("timestamp", 1710510600123456, datetime(2024, 3, 15, 13, 50, 0, 123456)),
        ("timestamptz", 1710510600123456, datetime(2024, 3, 15, 13, 50, 0, 123456, tzinfo=timezone.utc)),
        ("timestamp", -1, datetime(1969, 12, 31, 23, 59, 59, 999999)),
        ("interval", 2802603000000, timedelta(microseconds=2802603000000)),
        ("interval", -1, timedelta(microseconds=-1)),
        ("uuid", "550e8400-e29b-41d4-a716-446655440000", uuid.UUID("550e8400-e29b-41d4-a716-446655440000")),
        ("uuid", "550E8400-E29B-41D4-A716-446655440000", uuid.UUID("550e8400-e29b-41d4-a716-446655440000")),
        ("json", '{"key": "value"}', JsonText('{"key": "value"}')),
        ("jsonb", "[1, 2]", JsonText("[1, 2]")),
        ("oidvector", [], ()),
    ],
)
def test_documented_representations(type_name: str, raw, expected) -> None:
    assert decode_value(type_name, raw) == expected


def test_null_decodes_to_none_for_every_type() -> None:
    for type_name in SUPPORTED_TYPES:
        assert decode_value(type_name, None) is None


@pytest.mark.parametrize("type_name", ["float4", "float8"])
def test_float_special_values(type_name: str) -> None:
    assert math.isnan(decode_value(type_name, "NaN"))
    assert decode_value(type_name, "Infinity") == math.inf
    assert decode_value(type_name, "-Infinity") == -math.inf


def test_numeric_special_values() -> None:
    assert decode_value("numeric", "NaN").is_nan()
    assert decode_value("numeric", "Infinity") == Decimal("Infinity")
    assert decode_value("numeric", "-Infinity") == Decimal("-Infinity")


def test_numeric_keeps_up_to_1000_digits() -> None:
    digits = "9" * 1000
    assert decode_value("numeric", digits) == Decimal(digits)


def test_numeric_beyond_dsql_range_is_a_decode_error() -> None:
    """Aurora DSQL numeric: precision up to 1000, scale -1000 to 1000, so at most 2000 integer and
    1000 fraction digits. A string beyond that (an exponent the regex accepts) used to reach the
    encoders, whose decimal arithmetic raised InvalidOperation or whose int() hit Python's digit
    limit for the whole batch (or ran for minutes); now it is this record's error (a dead letter)."""
    import time

    for text in ("1e2000", "-1E+2000", "1e-1001", "0.5e-1000", "9.99e100000000", "1e-100000000"):
        started = time.monotonic()
        with pytest.raises(DecodeError, match="outside Aurora DSQL's numeric range"):
            decode_value("numeric", text)
        assert time.monotonic() - started < 0.1
    widest = "9" * 1000 + "0" * 1000                     # numeric(1000, -1000)
    assert decode_value("numeric", widest) == Decimal(widest)
    assert decode_value("numeric", "9.99e1999") == Decimal("9.99e1999")
    deepest = "0." + "0" * 999 + "1"                    # numeric(1000, 1000)
    assert decode_value("numeric", deepest) == Decimal(deepest)


def test_timestamp_sentinels() -> None:
    for type_name in ("timestamp", "timestamptz"):
        assert decode_value(type_name, 9223372036825200000) is INFINITY
        assert decode_value(type_name, -9223372036832400000) is NEG_INFINITY


def test_date_sentinels_are_recognized_defensively() -> None:
    assert DATE_POS_INFINITY == 2147494604 and DATE_NEG_INFINITY == -2147472691
    assert decode_value("date", DATE_POS_INFINITY) is INFINITY
    assert decode_value("date", DATE_NEG_INFINITY) is NEG_INFINITY
    # +infinity after an int32 wrap must not be read as -infinity
    assert decode_value("date", DATE_POS_INFINITY_WRAPPED) is INFINITY
    assert decode_value("date", PG_DATE_MAX_DAYS + 1) is INFINITY
    assert decode_value("date", PG_DATE_MIN_DAYS - 1) is NEG_INFINITY


def test_dates_inside_postgres_range_but_outside_python_range_fail() -> None:
    with pytest.raises(DecodeError):
        decode_value("date", PG_DATE_MAX_DAYS)       # year 5874897
    with pytest.raises(DecodeError):
        decode_value("date", PG_DATE_MIN_DAYS)       # 4714 BC


def test_postgres_end_of_day_time() -> None:
    assert decode_value("time", 86_400_000_000) is END_OF_DAY
    with pytest.raises(DecodeError):
        decode_value("timetz", 86_400_000_000)       # timetz wraps to [0, 24h)


def test_timestamp_outside_python_range_fails() -> None:
    with pytest.raises(DecodeError):
        decode_value("timestamptz", 253402300800000000)   # 10000-01-01


@pytest.mark.parametrize(
    "type_name, raw",
    [
        ("int4", "1"),
        ("int4", True),
        ("int4", Decimal("1.0")),
        ("int2", 40000),
        ("int4", 2**31),
        ("oid", -1),
        ("float8", "1.5"),
        ("float8", True),
        ("float8", Decimal("1e400")),
        ("numeric", 1),
        ("numeric", Decimal("1.5")),
        ("numeric", "inf"),
        ("numeric", "sNaN"),
        ("numeric", "1,000"),
        ("bool", 1),
        ("bool", "true"),
        ("text", 1),
        ("bytea", "not base64!"),
        ("bytea", "SGVsbG8\nV29ybGQh"),
        ("date", "2024-03-15"),
        ("time", -1),
        ("time", 86_400_000_001),
        ("timetz", -1),
        ("timestamp", "2024-03-15T00:00:00"),
        ("interval", "1 day"),
        ("uuid", "550e8400e29b41d4a716446655440000"),
        ("uuid", "{550e8400-e29b-41d4-a716-446655440000}"),
        ("oidvector", "1 2"),
    ],
)
def test_wrong_json_kind_is_rejected(type_name: str, raw) -> None:
    with pytest.raises(DecodeError):
        decode_value(type_name, raw, column="c")


def test_unsupported_type() -> None:
    with pytest.raises(UnsupportedType):
        decode_value("tsvector", "x")


def test_jsonb_value_that_is_not_a_string_is_reserialized_with_a_warning() -> None:
    warnings: list[DecodeWarning] = []
    value = decode_value("jsonb", {"a": [1, Decimal("2.50"), None, True]}, column="doc", warn=warnings.append)
    assert value == JsonText('{"a":[1,2.50,null,true]}')
    assert warnings and warnings[0].column == "doc"


def test_dump_json_escapes_and_keeps_unicode() -> None:
    assert dump_json({"k\"ey": "한글\n"}) == '{"k\\"ey":"한글\\n"}'


def test_decode_image_reports_unknown_columns() -> None:
    image = {"order_id": 1001, "price": "29.99", "added_later": 5}
    decoded = decode_image(image, {"order_id": "int4", "price": "numeric"})
    assert decoded.values == {"order_id": 1001, "price": Decimal("29.99")}
    assert decoded.unknown_columns == ("added_later",)


def test_decode_error_names_the_column() -> None:
    with pytest.raises(DecodeError) as caught:
        decode_image({"qty": "five"}, {"qty": "int4"})
    assert caught.value.column == "qty" and "qty" in str(caught.value)
