# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Verify's compiled path gives the reports the per-value path gave (design §8, 13-4).

Verify turns every DSQL row of a table into what replication writes and compares each column with
the target. The compiled path skips the CDC JSON text (``expected_rows`` applies the mapping's plan
to the images), chooses each column's canonical form once (``canonicalizer``, ``Comparer``,
``key_canonicalizer``, ``key_decoder``) and each DSQL column's CDC conversion once
(``cdc_converter``, ``imager``). These tests keep the code as it was (``OldVerifier``,
``old_cdc_value``) and run old and new over generated rows of every DSQL type, edge values, NULLs,
target values that are equal in another form and values that differ, for both engines, and compare
results, errors and whole reports.
"""

from __future__ import annotations

import base64
import itertools
import json
import math
import random
import uuid
from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, Optional
from zoneinfo import ZoneInfo

import pytest

from dsql_fallback_replicator.apply.batch import BufferedRecord, build_batch
from dsql_fallback_replicator.apply.encoding import USE_DEFAULT, EncodePolicy
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.model import MappingSet
from dsql_fallback_replicator.mapping.pk import canonical_pk
from dsql_fallback_replicator.record import decode
from dsql_fallback_replicator.record.decode import END_OF_DAY, INFINITY, NEG_INFINITY, JsonText, decode_value
from dsql_fallback_replicator.source import dsql_rows
from dsql_fallback_replicator.source.dsql_rows import _Civil, cdc_converter, cdc_value, imager
from dsql_fallback_replicator.supervisor import verify as verify_mod
from dsql_fallback_replicator.supervisor.verify import SHARD, TableVerifier, expected_rows
from dsql_fallback_replicator.target import rows as target_rows
from dsql_fallback_replicator.target.catalog import ColumnInfo, TableInfo
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

from .catalog_builders import col, snapshot, table
from .test_column_plans import POLICIES, WIDE, pg

UTC = timezone.utc
PLUS9 = timezone(timedelta(hours=9))
NEW_YORK = ZoneInfo("America/New_York")


def outcome(call: Any) -> Any:
    """A result or an error, comparable: type and repr, so Decimal('1.50') differs from Decimal('1.5')."""
    try:
        value = call()
    except Exception as exc:  # noqa: BLE001 - the error is what is compared
        return "raised", type(exc).__name__, str(exc)
    return "value", type(value).__name__, repr(value)


# --------------------------------------------------------------------------- the code as it was


def old_cdc_value(column: ColumnInfo, value: Any) -> Any:
    """``dsql_rows.cdc_value`` before the per-type table (kept as the reference)."""
    kind = column.type
    if value is None:
        return [] if kind == "oidvector" else None
    if kind in ("float4", "float8"):
        number = float(value)
        if math.isnan(number):
            return "NaN"
        if math.isinf(number):
            return "Infinity" if number > 0 else "-Infinity"
        return Decimal(repr(number))
    if kind == "numeric":
        return str(value) if isinstance(value, Decimal) else str(Decimal(value))
    if kind == "bytea":
        return base64.b64encode(bytes(value)).decode("ascii")
    if kind == "date":
        return dsql_rows._date_days(value)
    if kind == "time":
        if value is decode.END_OF_DAY:
            return dsql_rows._US_PER_DAY
        return dsql_rows._time_micros(value)
    if kind == "timetz":
        micros = dsql_rows._time_micros(value.replace(tzinfo=None))
        offset = value.utcoffset() or timedelta(0)
        return (micros - dsql_rows._timedelta_micros(offset)) % dsql_rows._US_PER_DAY
    if kind in ("timestamp", "timestamptz"):
        return dsql_rows._timestamp_micros(value)
    if kind == "interval":
        micros = int(value)
        return micros if dsql_rows._INT64[0] <= micros <= dsql_rows._INT64[1] else None
    if kind == "uuid":
        return str(value)
    if kind == "bool":
        return bool(value)
    if kind in ("int2", "int4", "int8", "oid"):
        return int(value)
    text = value if isinstance(value, str) else str(value)
    return text.rstrip(" ") if kind == "bpchar" else text


def old_image(info: TableInfo, row: Any, columns: Optional[Any] = None) -> dict[str, Any]:
    cols = list(columns) if columns is not None else list(info.columns)
    return {c.name: old_cdc_value(c, v) for c, v in zip(cols, row)}


class OldVerifier(TableVerifier):
    """``forward``, ``_compare`` and ``backward`` as they were: the CDC JSON text through
    ``build_batch``, ``canonical`` per value. The rest of TableVerifier is shared."""

    def forward(self, cursor: Optional[list[str]], limit: int) -> tuple[Optional[list[str]], bool]:
        ts = self._read_time()
        self.pace()
        chunk = dsql_rows.read_chunk(self.dsql, self.info, cursor, limit)
        report = self.report
        report.chunks += 1
        report.as_of_ts_ns = ts if report.as_of_ts_ns is None else min(report.as_of_ts_ns, ts)
        if not chunk.rows:
            return cursor, False
        arrival = datetime.now(timezone.utc)
        entries = [BufferedRecord(f"{SHARD}:{self.info.key}", arrival, dsql_rows.full_record(self.info, row, ts, "verify"))
                   for row in chunk.rows]
        batch = build_batch(SHARD, entries, self.mappings, self.policy)
        report.unverifiable += len(batch.dlq_items)
        rows = [r for r in batch.rows if r.op == "upsert"]
        report.rows_checked += len(rows)
        suspects = self._compare(rows, ts)
        if suspects and self.wait is not None:
            self._waited()
            suspects = self._compare([r for r, _ in suspects], ts)
        before = report.differences
        for row, result in suspects:
            if result == "changed":
                report.changed += 1
            elif result == "missing":
                report.missing += 1
                report.sample(row.pk, "missing")
            else:
                report.different += 1
                report.sample(row.pk, "different: " + ", ".join(result))
                for name in result:
                    report.columns[name] = report.columns.get(name, 0) + 1
        if report.differences > before:
            report.ranges.append([cursor[0] if cursor else None, chunk.cursor[0] if chunk.cursor else None])
        return chunk.cursor, len(chunk.rows) >= limit

    def _compare(self, rows: list[Any], ts: int) -> list[tuple[Any, Any]]:
        if not rows:
            return []
        pk = self.mapping.pk_columns
        found = target_rows.read_by_key(self.target, self.mapping, [r.pk_values for r in rows], self.columns)
        marks = verify_mod._watermarks(self.target, self.mapping.target_key, [r.pk for r in rows])
        self.target.rollback()
        threshold = ts - self.margin_ns
        out: list[tuple[Any, Any]] = []
        for row in rows:
            got = found.get(target_rows.canonical_key(row.pk_values, pk))
            mark = marks.get(row.pk)
            recent = mark is not None and mark[0] >= threshold
            if got is None:
                out.append((row, "changed" if recent else "missing"))
                continue
            written = dict(zip(row.columns, row.values))
            pairs = [(written[c.name], value, c) for c, value in zip(self.columns, got) if c.name in written]
            differ = target_rows.differing_columns([p[0] for p in pairs], [p[1] for p in pairs], [p[2] for p in pairs])
            if differ:
                out.append((row, "changed" if recent else differ))
        return out

    def backward(self, after: Optional[list[Any]], limit: int) -> tuple[Optional[list[Any]], bool]:
        keys = target_rows.read_keys(self.target, self.mapping, after, limit)
        self.target.rollback()
        if not keys:
            return after, False
        try:
            decoded = [target_rows.decoded_key(k, self.mapping, self.engine) for k in keys]
        except target_rows.KeyRoundTripError as exc:
            self.report.reverse_skipped = exc.what
            return after, False
        ts = self._read_time()
        self.pace()
        names = [c.source_name for c in self.mapping.pk_columns]
        types = {c.source_name: c.source_type for c in self.mapping.pk_columns}
        images = dsql_rows.read_rows_by_key(self.dsql, self.info, names, decoded, columns=names)
        present = {canonical_pk([decode_value(types[n], image[n], column=n) for n in names]) for image in images}
        self.report.keys_checked += len(keys)
        pk = self.mapping.pk_columns
        encoded = [tuple(target_rows.encode(c, v, self.engine, self.policy) for c, v in zip(pk, d)) for d in decoded]
        absent = [(k, d) for k, d in zip(encoded, decoded) if canonical_pk(d) not in present]
        if absent:
            self._waited()
            still = target_rows.read_by_key(self.target, self.mapping, [k for k, _ in absent], [])
            marks = verify_mod._watermarks(self.target, self.mapping.target_key, [canonical_pk(d) for _, d in absent])
            self.target.rollback()
            for key, values in absent:
                canon = canonical_pk(values)
                if target_rows.canonical_key(key, pk) not in still:
                    self.report.changed += 1
                    continue
                mark = marks.get(canon)
                if mark is not None and mark[0] >= ts - self.margin_ns:
                    self.report.changed += 1
                    continue
                self.report.extra += 1
                self.report.sample(canon, "extra")
        return list(encoded[-1]), len(keys) >= limit


# --------------------------------------------------------------------------- generated DSQL rows

# What psycopg returns for each DSQL type read with select_expression and the lenient loaders.
DSQL_RAW: dict[str, list[Any]] = {
    "int2": [0, 1, -1, 127, 128, 255, 256, -129, 1901, 2155, 2156, 32767, -32768, 15, 16],
    "int4": [0, 7, -1, 15, 16, 1000, 99999, 2**31 - 1, -(2**31), 32768, -32769],
    "int8": [0, 7, -1, 2**63 - 1, -(2**63), 2**32, -200, 2**31],
    "oid": [0, 16384, 2**32 - 1, 2**31],
    "float4": [0.0, -0.0, 1.5, 0.1, 3.4028234663852886e38, 1e-45, float("nan"), float("inf"), float("-inf"), 7.0],
    "float8": [0.0, -0.0, 0.1, 1 / 3, 1e300, -1e-300, 2.5, 123.4565, float("nan"), float("inf"), 1e16, 5e-324],
    "numeric": [Decimal("0"), Decimal("-0.00"), Decimal("1.50"), Decimal("1.5"), Decimal("123.456"), Decimal("1.005"),
                Decimal("NaN"), Decimal("1E+20"), Decimal("99999.99"), Decimal("999.99"), Decimal("-1000"),
                Decimal("18446744073709551616"), Decimal("42.000"), Decimal("1e-5"), Decimal("12.34")],
    "bool": [True, False],
    "text": ["", "abc", "a  ", "한글", "x" * 12, "\x1f", "\\", "1.2.3.4"],
    "varchar": ["a", "b", "abcd", "", "ab "],
    "bpchar": ["ab   ", "a", "", "abcde", "  "],
    "name": ["n1", "n2 ", "abcdef"],
    "bytea": [b"", b"\x00\x01", b"Hello", b"\x00\x01\x02\x03", b"\xff" * 5],
    "date": [date(2024, 3, 15), date(1, 1, 1), date(9999, 12, 31), date(1000, 1, 1), date(999, 12, 31), INFINITY,
             NEG_INFINITY, _Civil(days=-800000), _Civil(days=3000000)],
    "time": [time(0), time(23, 59, 59, 999999), time(12, 0, 0, 500000), time(14, 30, 0, 123456), END_OF_DAY,
             time(1, 2, 3)],
    "timetz": [time(12, tzinfo=UTC), time(1, tzinfo=PLUS9), time(23, 30, 0, 123456, tzinfo=timezone(timedelta(hours=-5))),
               time(0, 0, 0, 999, tzinfo=UTC)],
    "timestamp": [datetime(2024, 3, 15, 1, 2, 3, 123456), datetime(1970, 1, 1), datetime(9999, 12, 31, 23, 59, 59, 999999),
                  datetime(2024, 1, 1, 0, 0, 0, 500), datetime(2038, 1, 19, 3, 14, 8), datetime(999, 1, 1), INFINITY,
                  NEG_INFINITY, _Civil(days=3000000, micros=5)],
    "timestamptz": [datetime(2024, 3, 15, 1, 2, 3, 123456, tzinfo=UTC), datetime(2024, 3, 15, 10, 2, 3, tzinfo=PLUS9),
                    datetime(1970, 1, 1, 0, 0, 1, tzinfo=UTC), datetime(2038, 1, 19, 3, 14, 8, tzinfo=UTC),
                    datetime(2024, 6, 1, 0, 0, 0, 999, tzinfo=UTC), INFINITY, NEG_INFINITY,
                    _Civil(days=-800000, micros=1)],
    "interval": [Decimal("2802603000000"), Decimal("0"), Decimal("-1"), Decimal("86400000000.000000"),
                 Decimal(2**63), Decimal(-(2**63)), Decimal("12")],
    "uuid": [uuid.UUID("550e8400-e29b-41d4-a716-446655440000"), uuid.UUID(int=0), uuid.UUID(int=2**128 - 1)],
    "json": ['{"key": "value"}', "[1, 2.50]", '{"b": {"c": null}, "a": [true, 1e2]}', "5", '"s"'],
    "jsonb": ['{"a": 1, "b": [true, false]}', "[]", '{"n": 1.0}'],
}
TYPICAL = {"int2": 7, "int4": 7, "int8": 7, "oid": 16384, "float4": 1.25, "float8": 1.25, "numeric": Decimal("12.34"),
           "bool": True, "text": "a", "varchar": "a", "bpchar": "ab  ", "name": "n", "bytea": b"\x00\x01\x02\x03",
           "date": date(2024, 3, 15), "time": time(14, 30), "timetz": time(14, 30, tzinfo=UTC),
           "timestamp": datetime(2024, 3, 15, 14, 30), "timestamptz": datetime(2024, 3, 15, 14, 30, tzinfo=UTC),
           "interval": Decimal("2802603000000"), "uuid": uuid.UUID("550e8400-e29b-41d4-a716-446655440000"),
           "json": '{"a": 1}', "jsonb": '{"a": 1}'}
# Typical values that every conversion of the column writes (numeric to an integer, int2 to YEAR).
COLUMN_TYPICAL = {"ni": Decimal("12"), "nw": Decimal("12"), "i2b": 2024}
ENGINES = ["aurora-postgresql", "aurora-mysql"]


def dsql_info() -> TableInfo:
    return table("app.wide", [c[0] for c in WIDE] + [col("ov", "oidvector")], ("id",))


def wide(engine: str) -> MappingSet:
    target = [c[1 if engine == "aurora-postgresql" else 2] for c in WIDE]
    return derive_mappings(snapshot("dsql", "aurora-dsql", dsql_info()),
                           snapshot("target", engine, table("app.wide", target, ("id",))),
                           MappingConfig(exclude_columns={"app.wide": ["ov"]}), engine)


def dsql_rows_of(rng: random.Random, count: int) -> list[tuple[Any, ...]]:
    """Rows as psycopg reads them: typical values, one or two edge values per row, NULLs."""
    info = dsql_info()
    rows = []
    for i in range(count):
        edged = set(rng.sample([c.name for c in info.columns[1:]], rng.choice([0, 1, 2])))
        row: list[Any] = [i * 3]
        for column in info.columns[1:]:
            if column.type == "oidvector":
                row.append(None)            # select_expression reads NULL::text
            elif rng.random() < 0.06:
                row.append(None)
            else:
                row.append(rng.choice(DSQL_RAW[column.type]) if column.name in edged
                           else COLUMN_TYPICAL.get(column.name, TYPICAL[column.type]))
        rows.append(tuple(row))
    return rows


# --------------------------------------------------------------------------- DSQL values to CDC values


def test_cdc_converters_equal_the_old_cdc_value() -> None:
    columns = [col(f"c_{name}", name) for name in sorted(DSQL_RAW)] + [col("ov", "oidvector")]
    compared = 0
    for column in columns:
        convert = cdc_converter(column)
        for value in [None, *DSQL_RAW.get(column.type, ["1 2"])]:
            want = outcome(lambda: old_cdc_value(column, value))
            assert outcome(lambda: cdc_value(column, value)) == want, (column.type, value)
            assert outcome(lambda: convert(value)) == want, (column.type, value)
            compared += 1
    assert compared > 150
    empty = cdc_converter(col("ov", "oidvector"))
    assert empty(None) == [] and empty(None) is not empty(None)      # a list of its own, as before


def test_images_equal_the_old_images() -> None:
    info = dsql_info()
    for row in dsql_rows_of(random.Random("images"), 300):
        assert outcome(lambda: imager(info.columns)(row + ("key text",))) == outcome(lambda: old_image(info, row))
        assert outcome(lambda: dsql_rows.image(info, row)) == outcome(lambda: old_image(info, row))
    key = [info.columns[0]]
    assert imager(key)((7, "x")) == old_image(info, (7,), key) == {"id": 7}


# --------------------------------------------------------------------------- DSQL rows to what replication writes


def images_of(rng: random.Random, count: int) -> list[dict[str, Any]]:
    """Images of generated rows, and images no DSQL read gives (missing or NULL key, a missing
    column, a value of the wrong JSON kind, a repeated key) to follow every branch."""
    info = dsql_info()
    images = [old_image(info, row) for row in dsql_rows_of(rng, count)]
    for image in rng.sample(images, count // 10):
        fault = rng.choice(["no key", "null key", "missing column", "wrong kind", "repeat"])
        if fault == "no key":
            del image["id"]
        elif fault == "null key":
            image["id"] = None
        elif fault == "missing column":
            del image[rng.choice([c.name for c in info.columns[1:]])]
        elif fault == "wrong kind":
            image[rng.choice([c.name for c in info.columns[1:]])] = rng.choice(["x", 5, True, [1]])
        else:
            images.append(dict(image, t="the later row of a repeated key"))
    return images


def old_expected(images: list[dict[str, Any]], info: TableInfo, mappings: MappingSet,
                 policy: EncodePolicy) -> tuple[list[Any], int]:
    arrival = datetime.now(timezone.utc)
    entries = [BufferedRecord(f"{SHARD}:{info.key}", arrival, dsql_rows.full_record(info, image, 5, "verify"))
               for image in images]
    batch = build_batch(SHARD, entries, mappings, policy)
    return [r for r in batch.rows if r.op == "upsert"], len(batch.dlq_items)


def comparable(rows: list[Any]) -> list[Any]:
    return [(r.pk, outcome(lambda: r.pk_values), r.columns, outcome(lambda: r.values)) for r in rows]


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("policy", [POLICIES[0], POLICIES[2], POLICIES[6]])
def test_expected_rows_equal_build_batch(engine: str, policy: EncodePolicy) -> None:
    mappings, info = wide(engine), dsql_info()
    assert mappings.tables["app.wide"].replicable, mappings.tables["app.wide"].reasons
    images = images_of(random.Random(f"{engine}{policy}"), 800)
    want_rows, want_failed = old_expected(images, info, mappings, policy)
    rows, failed = expected_rows(images, info, mappings, policy)
    assert (comparable(rows), failed) == (comparable(want_rows), want_failed)
    assert len(rows) > 200 and failed > 50
    assert any(len(r.columns) < len(rows[0].columns) for r in rows)       # a missing column is not written


def test_expected_rows_of_a_table_replication_does_not_write() -> None:
    info, mappings = dsql_info(), wide("aurora-postgresql")
    images = [old_image(info, row) for row in dsql_rows_of(random.Random(1), 20)]
    unmapped = replace(mappings, tables={})
    excluded = derive_mappings(snapshot("dsql", "aurora-dsql", info), snapshot("target", "aurora-postgresql"),
                               MappingConfig(exclude_tables=["app.wide"]), "aurora-postgresql")
    canary = replace(info, name="_dfr_canary")      # never mapped; build_batch would keep it apart if it were
    with_canary = replace(mappings, tables={canary.key: mappings.tables["app.wide"]})
    for args in [(info, unmapped), (info, excluded), (canary, with_canary)]:
        assert expected_rows(images, args[0], args[1], EncodePolicy()) == ([], 0)
        want_rows, want_failed = old_expected(images, args[0], args[1], EncodePolicy())
        assert (want_rows, want_failed) == ([], 0)


# --------------------------------------------------------------------------- canonical forms and comparison


def target_columns() -> list[Any]:
    """Every target column of both engines in the wide table, as key and non-key column, and the
    types whose canonical form has a rule of its own."""
    columns = []
    for engine in ENGINES:
        for column in wide(engine).tables["app.wide"].columns:
            columns += [column, replace(column, is_pk=not column.is_pk)]
    extra = [(col("j", "json"), pg("j", "json", "json")), (col("s", "text"), col("s", "set", full_type="set('a','b')")),
             (col("b", "bytea"), col("b", "binary", full_type="binary(6)", char_max_length=6)),
             (col("c", "bpchar"), pg("c", "bpchar", "bpchar")), (col("f", "float8"), pg("f", "float4", "real")),
             (col("d", "timestamptz"), pg("d", "timestamptz", "timestamp with time zone"))]
    for source, target in extra:
        for engine in ENGINES:
            mapping = derive_mappings(snapshot("dsql", "aurora-dsql", table("app.x", [col("id", "int8"), source], ("id",))),
                                      snapshot("target", engine, table("app.x", [col("id", "bigint"), target], ("id",))),
                                      MappingConfig(), engine).tables["app.x"]
            columns += [c for c in mapping.columns if c.name != "id"]
    return columns


AMBIGUOUS = datetime(2024, 11, 3, 1, 30, tzinfo=NEW_YORK)      # 01:30 happens twice in New York that day
VALUES: list[Any] = [
    None, True, False, 0, 1, -1, 7, 2**63, 10**2100 - 1, 10**2100, -(10**2100) + 1, -(10**2100), 10**2200,
    10**2150 + 7, -(10**2150) - 7,          # more digits than canonical's 2,100: rounded there, not by str()
    Decimal("0"), Decimal("-0"), Decimal("0.00"), Decimal("1.5"), Decimal("1.50"), Decimal("1E+2"), Decimal("100"),
    Decimal("NaN"), Decimal("sNaN"), Decimal("Infinity"), Decimal("-Infinity"), Decimal("7"),
    Decimal("1." + "0" * 2200 + "1"), Decimal("11112222333334567890.123"), Decimal("1E+1000000"),
    Decimal("9" * 2101 + "E+997899"),       # adjusted() is Emax: normalize() rounds it up past Emax
    0.0, -0.0, 1.5, 0.1, 1 / 3, 7.0, float("nan"), float("inf"), float("-inf"), 1e300, 3.4028234663852886e38, 1e-46,
    "", "a", "a  ", " a", "infinity", "-infinity", "24:00:00", '{"a": 1, "b": [1, 2.50]}', '{"b":[1,2.5],"a":1}',
    "not json", "a,b", "b,a", "1.5", "t", "7", "100", "2024-03-15", "550e8400-e29b-41d4-a716-446655440000",
    "[" * 300 + "]" * 300, "[1e1000000]", '{"a": 1E+999999}', "[" + "9" * 2101 + "e997899]",   # Overflow in JSON
    b"", b"\x00", b"ab", b"ab\x00\x00\x00\x00", bytearray(b"ab"), memoryview(b"ab"),
    uuid.UUID("550e8400-e29b-41d4-a716-446655440000"), uuid.UUID(int=1),
    datetime(2024, 3, 15, 1, 2, 3, 123456), datetime(2024, 3, 15, 1, 2, 3, 123456, tzinfo=UTC),
    datetime(2024, 3, 15, 10, 2, 3, 123456, tzinfo=PLUS9), datetime(2024, 3, 15, 1, 2, 3, 123456, tzinfo=ZoneInfo("UTC")),
    datetime(2024, 3, 15, 1, 2, 3, 123456, fold=1), AMBIGUOUS, AMBIGUOUS.replace(fold=1),
    datetime(1, 1, 1, tzinfo=PLUS9), datetime(9999, 12, 31, 23, tzinfo=timezone(-timedelta(hours=9))),  # no UTC time
    date(2024, 3, 15), date(1, 1, 1),
    time(12, 0), time(12, 0, tzinfo=UTC), time(21, 0, tzinfo=PLUS9), time(1, 30, fold=1), time(23, 59, 59, 999999),
    timedelta(0), timedelta(days=1, microseconds=5), timedelta(microseconds=-1), timedelta(hours=12),
    INFINITY, NEG_INFINITY, END_OF_DAY, JsonText('{"a":1}'), USE_DEFAULT, {"a", "b"}, frozenset({"b", "a"}),
]


def test_canonicalizer_equals_canonical() -> None:
    compared = 0
    for column in target_columns():
        canon = target_rows.canonicalizer(column)
        for value in VALUES:
            assert outcome(lambda: canon(value)) == outcome(lambda: target_rows.canonical(value, column)), \
                (column.name, column.target.type, value)
            compared += 1
    assert compared > 10_000


def distinct_columns() -> list[Any]:
    """One column for each set of what ``canonical`` looks at: conversion, type, binary width."""
    seen: dict[tuple[Any, ...], Any] = {}
    for column in target_columns():
        seen.setdefault((column.conversion.kind, column.target.type, column.target.char_max_length), column)
    return list(seen.values())


def test_comparer_equals_differing_columns() -> None:
    """Every pair of values of one type (only those can skip canonical forms) and a sample of the
    others in every kind of column, alone and as rows."""
    rng = random.Random("rows")
    pairs = [(want, got) for want in VALUES for got in VALUES if type(want) is type(got)]
    compared = 0
    for column in distinct_columns():
        comparer = target_rows.Comparer([column])
        for want, got in pairs + [(rng.choice(VALUES), rng.choice(VALUES)) for _ in range(500)]:
            assert outcome(lambda: comparer.differing([want], [got])) == \
                outcome(lambda: target_rows.differing_columns([want], [got], [column])), \
                (column.name, column.target.type, want, got)
            compared += 1
    assert compared > 50_000
    columns = target_columns()
    for _ in range(2000):
        chosen = rng.sample(columns, 6)
        want = [rng.choice(VALUES) for _ in chosen]
        got = [w if rng.random() < 0.6 else rng.choice(VALUES) for w in want][:rng.choice([5, 6])]
        assert outcome(lambda: target_rows.Comparer(chosen).differing(want, got)) == \
            outcome(lambda: target_rows.differing_columns(want, got, chosen))


def test_equal_json_text_too_deep_to_parse_still_fails_the_comparison() -> None:
    """Equal JSON texts are equal without parsing them only when they cannot be nested deeper than
    the recursion limit: deeper text raises RecursionError as before (the table fails, D72)."""
    column = next(c for c in target_columns() if c.target.type == "jsonb")
    comparer = target_rows.Comparer([column])
    for text in ["[" * 5000 + "]" * 5000, "[" * 300 + "]" * 300, "[" + "{}," * 400 + "1]", '{"a": [1, {"b": 2}]}']:
        assert outcome(lambda: comparer.differing([text], [text])) == \
            outcome(lambda: target_rows.differing_columns([text], [text], [column]))
    with pytest.raises(RecursionError):
        comparer.differing(["[" * 5000 + "]" * 5000] * 2, ["[" * 5000 + "]" * 5000] * 2)


def test_key_functions_equal_the_per_value_ones() -> None:
    composite = derive_mappings(
        snapshot("dsql", "aurora-dsql", table("app.k", [col("a", "text"), col("b", "int4"), col("c", "timestamptz"),
                                                        col("d", "uuid"), col("e", "numeric")], ("a", "b", "c", "d", "e"))),
        snapshot("target", "aurora-mysql", table("app.k", [col("a", "varchar", full_type="varchar(9)"), col("b", "int"),
                                                           col("c", "datetime", full_type="datetime(6)"),
                                                           col("d", "binary", full_type="binary(16)", char_max_length=16),
                                                           col("e", "decimal", full_type="decimal(10,2)",
                                                               numeric_precision=10, numeric_scale=2)],
                                                 ("a", "b", "c", "d", "e"))),
        MappingConfig(), "aurora-mysql").tables["app.k"]
    assert composite.replicable, composite.reasons
    cases = [(wide(engine).tables["app.wide"], engine) for engine in ENGINES] + [(composite, "aurora-mysql")]
    rng = random.Random("keys")
    # int() of a Decimal with a million digits takes minutes, in the old function as in the new one
    values_of_keys = [v for v in VALUES if not (isinstance(v, Decimal) and v.is_finite() and v.adjusted() > 5000)]
    for mapping, engine in cases:
        key_of = target_rows.key_canonicalizer(mapping.pk_columns)
        decode_key = target_rows.key_decoder(mapping, engine)
        width = len(mapping.pk_columns)
        for _ in range(3000):
            values = tuple(rng.choice(values_of_keys) for _ in range(width + rng.choice([0, 0, 1, -1])))
            assert outcome(lambda: key_of(values)) == outcome(lambda: target_rows.canonical_key(values, mapping.pk_columns))
            assert outcome(lambda: decode_key(values)) == outcome(lambda: target_rows.decoded_key(values, mapping, engine))
    # Composite keys a MySQL target holds, most of them valid.
    mapping = composite
    key_of, decode_key = target_rows.key_canonicalizer(mapping.pk_columns), target_rows.key_decoder(mapping, "aurora-mysql")
    decoded = 0
    for key in itertools.product(["ab", "", "a  ", "한글"], [7, -1, 2**31 - 1, 2**31],
                                 [datetime(2024, 3, 15, 1, 2, 3, 5), datetime(1, 1, 1), date(2024, 3, 15)],
                                 [uuid.UUID(int=5).bytes, bytearray(uuid.UUID(int=6).bytes), b"short"],
                                 [Decimal("1.50"), Decimal("1.005"), Decimal("-0.00"), 3]):
        want = outcome(lambda: target_rows.decoded_key(key, mapping, "aurora-mysql"))
        assert outcome(lambda: decode_key(key)) == want, key
        assert outcome(lambda: key_of(key)) == outcome(lambda: target_rows.canonical_key(key, mapping.pk_columns))
        decoded += want[0] == "value"
    assert decoded > 50


# --------------------------------------------------------------------------- whole reports


class _Db:
    raw = None

    def rollback(self) -> None:
        pass

    def commit(self) -> None:
        pass


class World:
    """A DSQL table and its target copy in memory, behind the functions verify reads with."""

    def __init__(self, engine: str, policy: EncodePolicy, rng: random.Random, count: int) -> None:
        self.engine, self.policy = engine, policy
        self.info, self.mappings = dsql_info(), wide(engine)
        self.mapping = self.mappings.tables["app.wide"]
        self.dsql = dsql_rows_of(rng, count)
        self.old = False
        self.ts = 10**18
        written, _ = old_expected([old_image(self.info, row) for row in self.dsql], self.info, self.mappings, policy)
        compared = [c for c in self.mapping.columns if target_rows.compared(c)]
        self.target: dict[tuple[Any, ...], tuple[tuple[Any, ...], dict[str, Any]]] = {}
        self.marks: dict[str, tuple[int, bool]] = {}
        pk = self.mapping.pk_columns
        for row in written:
            if rng.random() < 0.03:
                continue                                            # missing on the target
            values = dict(zip(row.columns, row.values))
            for c in compared:
                if c.name in values and not c.is_pk:
                    values[c.name] = target_value(rng, values[c.name])
            self.target[target_rows.canonical_key(row.pk_values, pk)] = (row.pk_values, values)
            if rng.random() < 0.3:
                self.marks[row.pk] = (self.ts + rng.choice([-10**10, -10**9 - 1, -10**9, 0, 5]), False)
        for i in range(count // 30):                                # extra rows
            key = (10**6 + i,)
            self.target[target_rows.canonical_key(key, pk)] = (key, {c.name: None for c in compared})
            if rng.random() < 0.3:
                self.marks[str(key[0])] = (self.ts - rng.choice([0, 10**10]), False)
        self.order = sorted((pk_values for pk_values, _ in self.target.values()), key=lambda k: k[0])

    def patch(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(verify_mod.dsql_rows, "now_ns", lambda dsql: self.ts)
        monkeypatch.setattr(verify_mod.dsql_rows, "read_chunk", self.read_chunk)
        monkeypatch.setattr(verify_mod.dsql_rows, "read_rows_by_key", self.read_rows_by_key)
        monkeypatch.setattr(verify_mod.target_rows, "read_by_key", self.read_by_key)
        monkeypatch.setattr(verify_mod.target_rows, "read_keys", self.read_keys)
        monkeypatch.setattr(verify_mod, "_watermarks", self.watermarks)

    def read_chunk(self, dsql: Any, info: TableInfo, cursor: Optional[list[str]], limit: int) -> Any:
        start = int(cursor[0]) + 1 if cursor else 0
        rows = self.dsql[start:start + limit]
        build = (lambda row: old_image(info, row)) if self.old else imager(info.columns)
        return dsql_rows.Chunk([build(row) for row in rows], [str(start + len(rows) - 1)] if rows else None)

    def read_rows_by_key(self, dsql: Any, info: TableInfo, names: list[str], keys: list[Any],
                         columns: Optional[list[str]] = None) -> list[dict[str, Any]]:
        wanted = {canonical_pk(k) for k in keys}
        cols = [c for c in info.columns if c.name in names]
        out = []
        for row in self.dsql:
            image = old_image(info, row, info.columns)
            key = canonical_pk([decode_value(c.type, image[c.name]) for c in cols])
            if key in wanted:
                out.append({c.name: image[c.name] for c in cols})
        return out

    def read_by_key(self, db: Any, mapping: Any, keys: list[Any], columns: list[Any]) -> dict[Any, Any]:
        found = {}
        for key in keys:
            hit = self.target.get(target_rows.canonical_key(key, mapping.pk_columns))
            if hit is not None:
                pk_values, values = hit
                found[target_rows.canonical_key(pk_values, mapping.pk_columns)] = tuple(values.get(c.name)
                                                                                       for c in columns)
        return found

    def read_keys(self, db: Any, mapping: Any, after: Optional[list[Any]], limit: int) -> list[tuple[Any, ...]]:
        start = self.order.index(tuple(after)) + 1 if after else 0
        return self.order[start:start + limit]

    def watermarks(self, db: Any, table_key: str, keys: list[str]) -> dict[str, tuple[int, bool]]:
        return {k: self.marks[k] for k in keys if k in self.marks}

    def report(self, verifier: type, chunk_rows: int, wait: bool) -> dict[str, Any]:
        self.old = verifier is OldVerifier
        document = verifier(dsql=_Db(), target=_Db(), info=self.info, mapping=self.mapping, mappings=self.mappings,
                            engine=self.engine, policy=self.policy,
                            wait=(lambda ts: True) if wait else None).run(chunk_rows).as_json()
        # Which differences are on keys the replicator wrote came after the old verifier: kept out
        # of the comparison, and checked for their bounds here (test_verify_record renders them).
        written = (document.pop("rows_written_by_replicator"), document.pop("differences_on_written_rows"))
        if not self.old:
            assert 0 <= written[1] <= document["missing"] + document["different"] + document["extra"]
            assert 0 <= written[0] <= document["rows_checked"]
        return document


def target_value(rng: random.Random, value: Any) -> Any:
    """What the target may hold for a written value: the same, the same in another form, or not
    the same."""
    roll = rng.random()
    if roll < 0.55:
        return value
    if roll < 0.85:
        return equal_form(rng, value)
    return rng.choice([None, "x", 0, -0.0, Decimal("1"), value]) if roll < 0.9 else differing(value)


def equal_form(rng: random.Random, value: Any) -> Any:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, Decimal) and value.is_finite():
        widened = value.quantize(Decimal("0.000001")) if value.adjusted() < 15 else value   # 28 digits
        return rng.choice([value.normalize(), widened, +value])
    if isinstance(value, float):
        return rng.choice([value, -value if value == 0 else value, Decimal(repr(value))])
    if isinstance(value, datetime):
        return value.astimezone(PLUS9) if value.tzinfo else value.replace(fold=1)
    if isinstance(value, time):
        return value.replace(fold=1)
    if isinstance(value, timedelta):
        return (value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds
    if isinstance(value, (bytes, bytearray)):
        return bytearray(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, str):
        try:
            return json.dumps(json.loads(value), indent=1, sort_keys=True)
        except ValueError:
            return value + "  "
    return value


def differing(value: Any) -> Any:
    if isinstance(value, bool):
        return not value
    if isinstance(value, (int, Decimal, float)):
        return value + 1
    if isinstance(value, datetime):
        return value - timedelta(microseconds=1) if value.year > 1 else value + timedelta(microseconds=1)
    if isinstance(value, str):
        return value + "x"
    return None if value is not None else "x"


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("policy", [POLICIES[0], POLICIES[6]])
@pytest.mark.parametrize("chunk_rows, wait", [(64, False), (500, True)])
def test_reports_equal_the_old_verifier(monkeypatch: pytest.MonkeyPatch, engine: str, policy: EncodePolicy,
                                        chunk_rows: int, wait: bool) -> None:
    world = World(engine, policy, random.Random(f"{engine}{policy}{chunk_rows}"), 1500)
    world.patch(monkeypatch)
    old = world.report(OldVerifier, chunk_rows, wait)
    new = world.report(TableVerifier, chunk_rows, wait)
    assert new == old
    assert old["missing"] and old["different"] and old["extra"] and old["changed_after_read"] and old["unverifiable"]
    assert len(old["differing_columns"]) > 10 and old["rows_checked"] > 700


@pytest.mark.parametrize("engine", ENGINES)
def test_reports_equal_the_old_verifier_when_dsql_lacks_a_mapped_column(monkeypatch: pytest.MonkeyPatch,
                                                                         engine: str) -> None:
    """A column dropped in DSQL while the mapping still has it: the rows do not write every
    compared column, so they take the per-column comparison, which does not compare that one."""
    world = World(engine, POLICIES[0], random.Random(f"dropped{engine}"), 900)
    compared = {c.source_name for c in world.mapping.columns if target_rows.compared(c) and not c.is_pk}
    dropped = next(i for i, c in enumerate(world.info.columns) if c.name in compared)
    name = world.info.columns[dropped].name
    world.info = table("app.wide", [c for i, c in enumerate(world.info.columns) if i != dropped], ("id",))
    world.dsql = [row[:dropped] + row[dropped + 1:] for row in world.dsql]
    world.patch(monkeypatch)
    old = world.report(OldVerifier, 64, False)
    new = world.report(TableVerifier, 64, False)
    assert new == old
    assert old["different"] and old["missing"] and old["rows_checked"] > 400
    assert name not in old["differing_columns"]


class _Reads:
    """A database that answers every SELECT with the rows given: the readers' own row handling."""

    raw = None

    def __init__(self, dialect: Any, rows: list[tuple[Any, ...]]) -> None:
        self.dialect, self.rows = dialect, rows

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        return list(self.rows)

    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        pass


def test_the_readers_give_the_old_images_and_keys() -> None:
    """``read_chunk`` and ``read_rows_by_key`` build images with ``imager``, ``read_by_key`` keys its
    rows with ``key_canonicalizer``: the same as the per-value functions (the report tests replace
    these readers)."""
    info = dsql_info()
    rows = dsql_rows_of(random.Random("readers"), 300)
    chunk = dsql_rows.read_chunk(_Reads(POSTGRESQL, [row + (str(row[0]),) for row in rows]), info, None, 300)
    assert chunk.rows == [old_image(info, row) for row in rows]
    assert chunk.cursor == [str(rows[-1][0])]
    by_key = dsql_rows.read_rows_by_key(_Reads(POSTGRESQL, rows), info, ["id"], [[row[0]] for row in rows])
    assert by_key == [old_image(info, row, info.columns) for row in rows]
    for engine, dialect in zip(ENGINES, [POSTGRESQL, MYSQL]):
        mapping = wide(engine).tables["app.wide"]
        columns = [c for c in mapping.columns if target_rows.compared(c)]
        pk = mapping.pk_columns
        found = [(key,) + tuple(range(len(columns))) for key in [0, 3, Decimal("6"), Decimal("9.000"), 2**63, True]]
        got = target_rows.read_by_key(_Reads(dialect, found), mapping, [row[:1] for row in found], columns)
        assert got == {target_rows.canonical_key(row[:1], pk): tuple(row[1:]) for row in found}
        assert len(got) == len(found)
