# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Rows read from DSQL become the CDC record's JSON values (task 10; design §8, §12).

A PostgreSQL database stands in for DSQL: the types and their text forms are PostgreSQL's.
Each value is read, converted, decoded with the CDC decoder, and compared with the value the
decoder yields for the documented CDC serialization of the same value.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pytest

from dsql_fallback_replicator.record import decode
from dsql_fallback_replicator.record.decode import JsonText, decode_value
from dsql_fallback_replicator.source import dsql_rows
from dsql_fallback_replicator.source.dsql_catalog import collect_dsql_catalog
from dsql_fallback_replicator.target.db import TargetDb

from .conftest import CLUSTER_ID

pytestmark = pytest.mark.integration

MONTH_US = 2_629_800_000_000

CASES = [
    # column, DDL type, SQL literal, decoded value
    ("i2", "smallint", "-7", -7),
    ("i8", "bigint", "9223372036854775807", 9223372036854775807),
    ("n", "numeric(30,10)", "'11112222333334567890.1234567890'", Decimal("11112222333334567890.1234567890")),
    ("n_nan", "numeric", "'NaN'", Decimal("NaN")),
    ("n_inf", "numeric", "'-Infinity'", Decimal("-Infinity")),
    ("f8", "double precision", "0.1", 0.1),
    ("f8_inf", "double precision", "'Infinity'", float("inf")),
    ("f4", "real", "1.1", float(Decimal(repr(1.1)))),
    ("b", "boolean", "true", True),
    ("t", "text", "'한글 😀 \"q\"'", "한글 😀 \"q\""),
    ("c", "char(5)", "'ab'", "ab"),     # stripped, as the CDC record carries it
    ("by", "bytea", "'\\x00ff10'", b"\x00\xff\x10"),
    ("d", "date", "'2026-11-01'", date(2026, 11, 1)),
    ("d_inf", "date", "'infinity'", decode.INFINITY),
    ("d_ninf", "date", "'-infinity'", decode.NEG_INFINITY),
    ("tm", "time", "'13:14:15.123456'", time(13, 14, 15, 123456)),
    ("tm24", "time", "'24:00:00'", decode.END_OF_DAY),
    ("ttz", "timetz", "'01:00:00+09'", time(16, 0, tzinfo=timezone.utc)),
    ("ts", "timestamp", "'2026-11-01 01:02:03.000004'", datetime(2026, 11, 1, 1, 2, 3, 4)),
    ("ts_inf", "timestamp", "'infinity'", decode.INFINITY),
    ("tstz", "timestamptz", "'2026-11-01 09:00:00+09'", datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)),
    ("tstz_ninf", "timestamptz", "'-infinity'", decode.NEG_INFINITY),
    ("iv", "interval", "'1 year 2 mons 3 days 04:05:06.000007'",
     timedelta(microseconds=14 * MONTH_US + 3 * 86_400_000_000 + ((4 * 60 + 5) * 60 + 6) * 1_000_000 + 7)),
    ("iv_neg", "interval", "'-1 mons -00:00:01'", timedelta(microseconds=-MONTH_US - 1_000_000)),
    ("u", "uuid", "'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'", uuid.UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")),
    ("j", "json", "'{\"b\": 1.10, \"a\": [1, 2]}'", JsonText('{"b": 1.10, "a": [1, 2]}')),
    ("jb", "jsonb", "'{\"b\": 1.10}'", JsonText('{"b": 1.10}')),
    ("nul", "integer", "NULL", None),
]


def test_values_match_the_cdc_serialization(dsql_standin: Callable[[], TargetDb]) -> None:
    db = dsql_standin()
    try:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.all_types (id int PRIMARY KEY, "
                   + ", ".join(f"{name} {ddl}" for name, ddl, *_ in CASES) + ")")
        db.execute("INSERT INTO app.all_types VALUES (1, " + ", ".join(literal for _, _, literal, _ in CASES) + ")")
        db.commit()
        dsql_rows.install_loaders(db.raw)
        info = collect_dsql_catalog(db, CLUSTER_ID, ["app"]).tables["app.all_types"]
        chunk = dsql_rows.read_chunk(db, info, None, 10)
    finally:
        db.close()
    assert chunk.cursor == ["1"] and len(chunk.rows) == 1
    image = chunk.rows[0]
    types = info.column_types
    for name, _, _, expected in CASES:
        got = decode_value(types[name], image[name], column=name)
        if isinstance(expected, Decimal) and expected.is_nan():
            assert isinstance(got, Decimal) and got.is_nan(), name
            continue
        assert got == expected, (name, image[name], got)


def test_years_outside_python_are_converted_exactly(dsql_standin: Callable[[], TargetDb]) -> None:
    """psycopg cannot hold year 10000 or BC dates; the CDC day count still comes out right, and the
    decoder then rejects them as it would the CDC record (a dead letter, not a crash)."""
    db = dsql_standin()
    try:
        db.execute("CREATE TABLE public.odd (id int PRIMARY KEY, d date, ts timestamptz)")
        db.execute("INSERT INTO public.odd VALUES (1, '0001-01-01 BC', '10000-01-01 00:00:00+00')")
        db.commit()
        dsql_rows.install_loaders(db.raw)
        info = collect_dsql_catalog(db, CLUSTER_ID, ["public"]).tables["public.odd"]
        image = dsql_rows.read_chunk(db, info, None, 10).rows[0]
    finally:
        db.close()
    # 1 BC is astronomical year 0, a leap year: 366 days before 0001-01-01.
    assert image["d"] == (date(1, 1, 1) - date(1970, 1, 1)).days - 366
    assert image["ts"] == 253402300800 * 1_000_000
    with pytest.raises(decode.DecodeError):
        decode_value("date", image["d"])
    with pytest.raises(decode.DecodeError):
        decode_value("timestamptz", image["ts"])


def test_keyset_chunks_cover_composite_keys_in_order(dsql_standin: Callable[[], TargetDb]) -> None:
    db = dsql_standin()
    try:
        db.execute("CREATE TABLE public.pairs (a int, b text, v int, PRIMARY KEY (a, b))")
        values = [(a, b) for a in (2, 1, 3) for b in ("b", "B", "a", "é")]
        db.execute("INSERT INTO public.pairs VALUES " + ", ".join(f"({a}, '{b}', 0)" for a, b in values))
        db.commit()
        info = collect_dsql_catalog(db, CLUSTER_ID, ["public"]).tables["public.pairs"]
        seen, cursor = [], None
        while True:
            chunk = dsql_rows.read_chunk(db, info, cursor, 5)
            seen += [(r["a"], r["b"]) for r in chunk.rows]
            if len(chunk.rows) < 5:
                break
            cursor = chunk.cursor
    finally:
        db.close()
    assert sorted(seen) == sorted(values) and len(seen) == len(set(seen))


def test_a_read_goes_on_across_renewed_connections(dsql_standin: Callable[[], TargetDb]) -> None:
    """DsqlDb with max_age 0 renews before every statement outside a transaction: a chunked read
    still sees every row once, and each new connection has the lenient loaders."""
    from dsql_fallback_replicator.source.dsql_conn import DsqlDb

    setup = dsql_standin()
    try:
        setup.execute("CREATE TABLE public.renew (id int PRIMARY KEY, d date)")
        setup.execute("INSERT INTO public.renew SELECT g, CASE WHEN g = 17 THEN 'infinity'::date "
                      "ELSE DATE '2026-01-01' + g END FROM generate_series(1, 25) g")
        setup.commit()
    finally:
        setup.close()
    db = DsqlDb(lambda: dsql_standin().raw, "dsql stand-in", max_age=0)
    try:
        dsql_rows.install_loaders(db)
        info = collect_dsql_catalog(db, CLUSTER_ID, ["public"]).tables["public.renew"]
        rows, cursor, pids = [], None, set()
        while True:
            chunk = dsql_rows.read_chunk(db, info, cursor, 10)
            pids.add(db.fetchone("SELECT pg_backend_pid()")[0])
            db.commit()
            rows += chunk.rows
            if len(chunk.rows) < 10:
                break
            cursor = chunk.cursor
    finally:
        db.close()
    assert [r["id"] for r in rows] == list(range(1, 26))
    assert decode_value(info.column_types["d"], rows[16]["d"], column="d") == decode.INFINITY
    assert db.renewals >= 3 and len(pids) >= 3
