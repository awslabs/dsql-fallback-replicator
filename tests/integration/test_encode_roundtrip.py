# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Encoder output accepted by the real drivers and servers (task 3.6).

Each case encodes a decoded DSQL value, writes it through the generated placeholder and
reads the stored value back. This catches driver adaptation surprises (Decimal infinity,
TIME '24:00:00', enum casts) before the apply path depends on them.
"""

from __future__ import annotations

import math
import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from dsql_fallback_replicator.apply import encode_mysql, encode_pg
from dsql_fallback_replicator.mapping.conversions import choose_conversion
from dsql_fallback_replicator.mapping.model import ColumnMapping
from dsql_fallback_replicator.record.decode import END_OF_DAY, INFINITY, NEG_INFINITY, JsonText, decode_value
from dsql_fallback_replicator.target.catalog import collect_target_catalog

from .conftest import DbTarget, open_db


def _mappings(catalog_table, source_types: dict[str, str], engine: str) -> dict[str, ColumnMapping]:
    from dsql_fallback_replicator.target.catalog import ColumnInfo

    result = {}
    for column in catalog_table.columns:
        source = ColumnInfo(name=column.name, ordinal=column.ordinal, type=source_types[column.name],
                            full_type=source_types[column.name], nullable=True)
        conversion = choose_conversion(source, column, engine)
        assert conversion is not None, column.name
        result[column.name] = ColumnMapping(target=column, source_name=column.name, source_type=source.type,
                                            conversion=conversion)
    return result


PG_CASES = [
    # column, target DDL, DSQL type, decoded value, value read back
    ("ts", "timestamptz", "timestamptz", INFINITY, "infinity"),
    ("ts_neg", "timestamp", "timestamp", NEG_INFINITY, "-infinity"),
    ("d", "date", "date", INFINITY, "infinity"),
    ("t", "time", "time", END_OF_DAY, "24:00:00"),
    ("n_inf", "numeric", "numeric", decode_value("numeric", "Infinity"), "Infinity"),
    ("n_nan", "numeric(10,2)", "numeric", decode_value("numeric", "NaN"), "NaN"),
    ("n", "numeric(10,2)", "numeric", Decimal("12.30"), "12.30"),
    ("e", "app_status", "text", "paid", "paid"),
    ("j", "jsonb", "json", JsonText('{"b": 1, "a": [1, 2]}'), '{"a": [1, 2], "b": 1}'),
    ("u", "uuid", "uuid", uuid.UUID(int=7), "00000000-0000-0000-0000-000000000007"),
    ("v", "varchar(5)", "text", "abc", "abc"),
    # The cast must not be ``::character`` (char(1)): an explicit cast truncates silently. Found in
    # the Seoul E2E run, where every char(8) value kept only its first character.
    ("ch", "char(8)", "bpchar", "abcdefgh", "abcdefgh"),
    ("ch_inner", "character(8)", "bpchar", " a b", " a b"),
    ("ch_from_text", "char(4)", "text", "ab", "ab"),
    ("bits", "bit(4)", "text", "1010", "1010"),
    ("ip", "inet", "text", "10.0.0.1", "10.0.0.1/32"),
    ("iv", "interval", "interval", timedelta(days=1, microseconds=5), "1 day 00:00:00.000005"),
    ("tz", "timetz", "timetz", time(1, 2, 3, tzinfo=timezone.utc), "01:02:03+00"),
    ("b", "bytea", "bytea", b"\x00\xff", "\\x00ff"),
]


def test_postgresql_bindings(pg_target: DbTarget) -> None:
    db = open_db(pg_target)
    try:
        db.execute("CREATE TYPE public.app_status AS ENUM ('new', 'paid')")
        db.execute("CREATE TABLE public.enc (id int PRIMARY KEY, "
                   + ", ".join(f"{name} {ddl}" for name, ddl, *_ in PG_CASES) + ")")
        db.commit()
        table = collect_target_catalog(db, schemas=["public"]).tables["public.enc"]
        mappings = _mappings(table, {"id": "int4", **{name: src for name, _, src, *_ in PG_CASES}},
                             "aurora-postgresql")
        names = ["id"] + [name for name, *_ in PG_CASES]
        values = [1] + [encode_pg.encode_value(mappings[name], value) for name, _, _, value, _ in PG_CASES]
        placeholders = ", ".join(encode_pg.placeholder(mappings[name]) for name in names)
        db.execute(f"INSERT INTO public.enc ({', '.join(names)}) VALUES ({placeholders})", values)
        db.commit()
        row = db.fetchone("SELECT " + ", ".join(f"{name}::text" for name, *_ in PG_CASES) + " FROM public.enc")
        db.rollback()
    finally:
        db.close()
    assert dict(zip([c[0] for c in PG_CASES], row)) == {name: expected for name, *_, expected in PG_CASES}


def test_postgresql_length_limit_is_enforced_not_truncated(pg_target: DbTarget) -> None:
    import psycopg

    db = open_db(pg_target)
    try:
        db.execute("CREATE TABLE public.short (id int PRIMARY KEY, v varchar(3))")
        db.commit()
        table = collect_target_catalog(db, schemas=["public"]).tables["public.short"]
        mapping = _mappings(table, {"id": "int4", "v": "text"}, "aurora-postgresql")["v"]
        with pytest.raises(psycopg.errors.StringDataRightTruncation):
            db.execute(f"INSERT INTO public.short (id, v) VALUES (1, {encode_pg.placeholder(mapping)})", ["abcdef"])
        db.rollback()
    finally:
        db.close()


MYSQL_CASES = [
    ("flag", "TINYINT(1)", "bool", True, 1),
    ("bits", "BIT(4)", "int4", 9, 9),
    ("yr", "YEAR", "int2", 2026, 2026),
    ("big", "BIGINT UNSIGNED", "numeric", Decimal("18446744073709551615"), 18446744073709551615),
    ("dec", "DECIMAL(12,2)", "numeric", Decimal("12.30"), Decimal("12.30")),
    ("st", "ENUM('new','paid')", "text", "paid", "paid"),
    ("tags", "SET('a','b')", "text", "a,b", "a,b"),
    ("dt", "DATETIME(6)", "timestamptz", datetime(2026, 11, 1, 9, 0, 0, 5, tzinfo=timezone(timedelta(hours=9))),
     datetime(2026, 11, 1, 0, 0, 0, 5)),
    ("wall", "DATETIME(6)", "timestamp", datetime(2026, 11, 1, 9, 0), datetime(2026, 11, 1, 9, 0)),
    ("ts", "TIMESTAMP(6) NULL", "timestamptz", datetime(2026, 11, 1, tzinfo=timezone.utc), datetime(2026, 11, 1)),
    ("d", "DATE", "date", date(2026, 11, 1), date(2026, 11, 1)),
    ("t24", "TIME(0)", "time", END_OF_DAY, timedelta(hours=24)),
    ("tz", "TIME(6)", "timetz", time(1, 2, 3, 4, tzinfo=timezone.utc), timedelta(hours=1, minutes=2, seconds=3,
                                                                                  microseconds=4)),
    ("u36", "CHAR(36)", "uuid", uuid.UUID(int=7), "00000000-0000-0000-0000-000000000007"),
    ("u16", "BINARY(16)", "uuid", uuid.UUID(int=7), uuid.UUID(int=7).bytes),
    ("j", "JSON", "jsonb", JsonText('{"a": 1}'), '{"a": 1}'),
    ("iv", "BIGINT", "interval", timedelta(seconds=2), 2_000_000),
    ("blob", "BLOB", "bytea", b"\x00\xff", b"\x00\xff"),
    ("txt", "VARCHAR(20) CHARACTER SET utf8mb4", "text", "한글 😀", "한글 😀"),
]


def test_mysql_bindings(mysql_target: DbTarget) -> None:
    name = f"dfr_enc_{uuid.uuid4().hex[:10]}"
    db = open_db(mysql_target)
    try:
        db.execute(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4")
        db.execute(f"CREATE TABLE `{name}`.enc (id INT PRIMARY KEY, "
                   + ", ".join(f"`{col}` {ddl}" for col, ddl, *_ in MYSQL_CASES) + ")")
        db.execute("SET SESSION time_zone = '+00:00'")
        table = collect_target_catalog(db, schemas=[name]).tables[f"{name}.enc"]
        mappings = _mappings(table, {"id": "int4", **{col: src for col, _, src, *_ in MYSQL_CASES}}, "aurora-mysql")
        names = ["id"] + [col for col, *_ in MYSQL_CASES]
        values = [1] + [encode_mysql.encode_value(mappings[col], value) for col, _, _, value, _ in MYSQL_CASES]
        db.execute(f"INSERT INTO `{name}`.enc ({', '.join(f'`{n}`' for n in names)}) "
                   f"VALUES ({', '.join(encode_mysql.placeholder(mappings[n]) for n in names)})", values)
        db.commit()
        row = db.fetchone(f"SELECT {', '.join(f'`{col}`' for col, *_ in MYSQL_CASES)} FROM `{name}`.enc")
        db.rollback()
    finally:
        db.execute(f"DROP DATABASE IF EXISTS `{name}`")
        db.close()

    def normalize(value):
        if isinstance(value, (bytearray, memoryview)):
            return bytes(value)
        if isinstance(value, set):
            return ",".join(sorted(value))
        return value

    got = {col: normalize(value) for (col, *_), value in zip(MYSQL_CASES, row)}
    assert got == {col: expected for col, *_, expected in MYSQL_CASES}


def test_postgresql_interval_reads_as_the_cdc_record_counts_it(pg_target: DbTarget) -> None:
    """Verify compares a target interval in CDC microseconds (a month is 30.4375 days).

    Found in the Seoul E2E run: rows copied before the cut over hold '1 mon' exactly, replication
    would write '30 days 10:30:00'; reading '1 mon' as psycopg's 30 days reported them different."""
    from dsql_fallback_replicator.target import rows as target_rows

    db = open_db(pg_target)
    try:
        db.execute("CREATE TABLE public.ivt (id int PRIMARY KEY, iv interval, ivf interval day to second)")
        db.execute("INSERT INTO public.ivt VALUES (1, '1 mon 2 days 03:00:00', '-00:00:01'), "
                   "(2, '-2 years', '1 day 25:00:00'), (3, '30 days 10:30:00', NULL)")
        db.commit()
        table = collect_target_catalog(db, schemas=["public"]).tables["public.ivt"]
        mappings = _mappings(table, {"id": "int4", "iv": "interval", "ivf": "interval"}, "aurora-postgresql")
        mapping = SimpleNamespace(pk_columns=[mappings["id"]], target_schema="public", target_table="ivt")
        columns = [mappings["iv"], mappings["ivf"]]
        found = target_rows.read_by_key(db, mapping, [(1,), (2,), (3,)], columns)
        db.rollback()
    finally:
        db.close()
    # The CDC values DSQL sent for the same intervals (raw records of the E2E run).
    cdc = {1: (2_813_400_000_000, -1_000_000), 2: (-63_115_200_000_000, 176_400_000_000), 3: (2_629_800_000_000, None)}
    for key, (iv, ivf) in cdc.items():
        got = found[target_rows.canonical_key((key,), [mappings["id"]])]
        expected = [None if v is None else decode_value("interval", v) for v in (iv, ivf)]
        assert target_rows.differing_columns(expected, list(got), columns) == [], (key, got)


# 1/3-like values, 0.1, integers above 2**24, large singles, the smallest normal single,
# subnormals, zero, negative zero, NULL and Infinity (FLOAT cannot hold it: clamped to the
# largest FLOAT).
FLOAT_EDGES = [1 / 3, 2 / 3, -1 / 3, 1e7 / 3, 0.1, 16777217.0, 123456789.0, 3.3e38, -3.3e38,
               1.1754943508222875e-38, 1.401298464324817e-45, 5e-39, 0.0, -0.0, None, float("inf"), float("-inf")]


def test_mysql_float_reads_as_the_stored_single(mysql_target: DbTarget) -> None:
    """Verify compares a MySQL FLOAT at the value the column holds.

    Found by a benchmark: the text protocol sends a FLOAT with six significant digits, so a DSQL
    real of 1/3 (0.33333334) came back as 0.333333, another single, and verify called the row
    different. DOUBLE, and FLOAT(p) above 24 (a DOUBLE), come back exactly as they are. A negative
    zero is written as -0e0 and kept: the converter's -0.0 is a DECIMAL to MySQL and was stored as 0."""
    from dsql_fallback_replicator.apply.encoding import EncodePolicy
    from dsql_fallback_replicator.target import rows as target_rows

    from ..unit.float_values import pg_text

    def cdc(source_type: str, value: object) -> object:
        """The decoded CDC value: DSQL prints a real with the fewest digits that read it back."""
        if value is None:
            return None
        if value in (float("inf"), float("-inf")):
            return decode_value(source_type, "Infinity" if value > 0 else "-Infinity")      # type: ignore[operator]
        text = pg_text(value) if source_type == "float4" else repr(value)                  # type: ignore[arg-type]
        return decode_value(source_type, Decimal(text))

    clamp = EncodePolicy(lossy="clamp")
    sources = {"id": "int4", "f": "float4", "fu": "float4", "n": "float8", "d": "float8", "p": "float4"}
    name = f"dfr_flt_{uuid.uuid4().hex[:10]}"
    db = open_db(mysql_target)
    try:
        db.execute(f"CREATE DATABASE `{name}`")
        db.execute(f"CREATE TABLE `{name}`.flt (id INT PRIMARY KEY, f FLOAT, fu FLOAT UNSIGNED, n FLOAT, d DOUBLE, "
                   "p FLOAT(30))")
        table = collect_target_catalog(db, schemas=[name]).tables[f"{name}.flt"]
        assert [c.type for c in table.columns] == ["int", "float", "float", "float", "double", "double"]
        mappings = _mappings(table, sources, "aurora-mysql")
        names = list(sources)
        columns = [mappings[n] for n in names[1:]]
        expected: dict[int, list[object]] = {}
        for key, value in enumerate(FLOAT_EDGES, 1):
            unsigned = None if value is not None and value < 0 else value   # FLOAT UNSIGNED: no negatives
            row = [encode_mysql.encode_value(mappings[n], cdc(sources[n], unsigned if n == "fu" else value), clamp)
                   for n in names[1:]]
            expected[key] = row
            db.execute(f"INSERT INTO `{name}`.flt ({', '.join(names)}) VALUES "
                       f"({', '.join(encode_mysql.placeholder(mappings[n]) for n in names)})", [key, *row])
        db.commit()
        mapping = SimpleNamespace(pk_columns=[mappings["id"]], target_schema=name, target_table="flt")
        found = target_rows.read_by_key(db, mapping, [(k,) for k in expected], columns)
        text = dict(db.fetchall(f"SELECT id, f FROM `{name}`.flt"))
        db.rollback()
    finally:
        db.execute(f"DROP DATABASE IF EXISTS `{name}`")
        db.close()
    comparer = target_rows.Comparer(columns)
    for key, want in expected.items():
        got = list(found[target_rows.canonical_key((key,), [mappings["id"]])])
        assert target_rows.differing_columns(want, got, columns) == [], (FLOAT_EDGES[key - 1], want, got)
        assert comparer.differing(want, got) == [], (FLOAT_EDGES[key - 1], want, got)
    assert text[1] == 0.333333 and found[target_rows.canonical_key((1,), [mappings["id"]])][0] == 0.3333333432674408
    [key] = [k for k, v in enumerate(FLOAT_EDGES, 1) if v == 0.0 and math.copysign(1.0, v) < 0.0]
    negative_zero = found[target_rows.canonical_key((key,), [mappings["id"]])]
    assert [math.copysign(1.0, v) for v in negative_zero] == [-1.0] * 5, negative_zero


# The largest single as DSQL prints it (and negated), the smallest normal one, the smallest
# subnormal one, and negative zero.
FLOAT_RANGE_EDGES = ["3.4028235e+38", "-3.4028235e+38", "1.1754944e-38", "1e-45", "-1e-45", "-0.0"]


def test_the_largest_dsql_real_reaches_a_mysql_float(mysql_target: DbTarget) -> None:
    """DSQL prints its largest real as 3.4028235e+38, the shortest decimal that reads back as it.
    As a double that is above FLOAT's range: the encoder dead-lettered the change under the default
    policy.lossy: fail, and MySQL refuses that double too (1264). The encoder sends the single,
    which FLOAT stores exactly, and verify reads it back equal; a DOUBLE gets the number as it is."""
    from dsql_fallback_replicator.target import rows as target_rows

    from ..unit.float_values import single

    largest = 3.4028234663852886e38
    sources = {"id": "int4", "f": "float4", "fu": "float4", "n": "float8", "d": "float4"}
    name = f"dfr_fmax_{uuid.uuid4().hex[:10]}"
    db = open_db(mysql_target)
    try:
        db.execute(f"CREATE DATABASE `{name}`")
        db.execute(f"CREATE TABLE `{name}`.flt (id INT PRIMARY KEY, f FLOAT, fu FLOAT UNSIGNED, n FLOAT, d DOUBLE)")
        table = collect_target_catalog(db, schemas=[name]).tables[f"{name}.flt"]
        mappings = _mappings(table, sources, "aurora-mysql")
        names = list(sources)
        columns = [mappings[n] for n in names[1:]]
        expected: dict[int, list[object]] = {}
        for key, text in enumerate(FLOAT_RANGE_EDGES, 1):
            real = decode_value("float4", Decimal(text))
            double = decode_value("float8", Decimal(repr(single(float(text)))))  # a double holding the single
            values = {"f": real, "fu": None if text.startswith("-") else real, "n": double, "d": real}
            # The default policy (lossy: fail).
            row = [encode_mysql.encode_value(mappings[n], values[n]) for n in names[1:]]
            expected[key] = row
            db.execute(f"INSERT INTO `{name}`.flt ({', '.join(names)}) VALUES "
                       f"({', '.join(encode_mysql.placeholder(mappings[n]) for n in names)})", [key, *row])
        db.commit()
        mapping = SimpleNamespace(pk_columns=[mappings["id"]], target_schema=name, target_table="flt")
        found = target_rows.read_by_key(db, mapping, [(k,) for k in expected], columns)
        db.rollback()
        # Why: MySQL refuses the shortest decimal as a double, the number the encoder used to compare.
        with pytest.raises(Exception, match="Out of range value for column 'f'"):
            db.execute(f"INSERT INTO `{name}`.flt (id, f) VALUES (99, %s)", [3.4028235e38])
        db.rollback()
    finally:
        db.execute(f"DROP DATABASE IF EXISTS `{name}`")
        db.close()
    comparer = target_rows.Comparer(columns)
    for key, want in expected.items():
        got = list(found[target_rows.canonical_key((key,), [mappings["id"]])])
        assert target_rows.differing_columns(want, got, columns) == [], (FLOAT_RANGE_EDGES[key - 1], want, got)
        assert comparer.differing(want, got) == [], (FLOAT_RANGE_EDGES[key - 1], want, got)
    stored = {FLOAT_RANGE_EDGES[k - 1]: found[target_rows.canonical_key((k,), [mappings["id"]])] for k in expected}
    assert list(stored["3.4028235e+38"]) == [largest, largest, largest, 3.4028235e38]
    assert list(stored["-3.4028235e+38"]) == [-largest, None, -largest, -3.4028235e38]
    assert stored["1e-45"][0] == 1.401298464324817e-45 and stored["-1e-45"][0] == -1.401298464324817e-45
    assert stored["1.1754944e-38"][0] == 1.1754943508222875e-38
    assert [math.copysign(1.0, v) for v in stored["-0.0"] if v is not None] == [-1.0] * 3, stored["-0.0"]


def test_postgresql_target_sessions_print_floats_exactly(pg_target: DbTarget) -> None:
    """A database or role default of extra_float_digits = 0 printed a real with six digits and a
    double with fifteen: verify reported equal values as different, and delete-then-insert wrote
    the columns DSQL does not have back rounded. The target connection sets 1 (the default)."""
    db = open_db(pg_target)
    try:
        db.execute(f'ALTER DATABASE "{pg_target.database}" SET extra_float_digits = 0')   # a fresh database
        db.commit()
    finally:
        db.close()
    db = open_db(pg_target)
    try:
        row = db.fetchone("SELECT current_setting('extra_float_digits'), '0.33333334'::real, (1/3.0)::float8, "
                          "'0.33333334'::real::text")
        db.rollback()
    finally:
        db.close()
    assert row == ("1", 0.33333334, 1 / 3, "0.33333334")
