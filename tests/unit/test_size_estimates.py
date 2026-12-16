# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The statement-size estimates and record sizes computed with fewer calls give what the plain
versions gave: the same sizes for every value type, the same MySQL statement boundaries (D77),
the same VALUES text and parameters, the same record sizes. The ``_old_*`` functions are the
code before the change, kept here as the reference."""

from __future__ import annotations

import copy
import dataclasses
import enum
import pickle
import uuid
from collections.abc import Callable, Iterator, Sequence
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Optional
from unittest import mock

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dsql_fallback_replicator.apply import sql
from dsql_fallback_replicator.apply.batch import BufferedRecord, RowChange
from dsql_fallback_replicator.apply.encoding import USE_DEFAULT
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.record.decode import END_OF_DAY, INFINITY, NEG_INFINITY
from dsql_fallback_replicator.source.kinesis import KinesisRecord
from dsql_fallback_replicator.target import db
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

from .catalog_builders import col, snapshot, table

T0 = datetime(2026, 11, 9, tzinfo=timezone.utc)


# --------------------------------------------------------------------------- the code before


def _old_row_bytes(row: Sequence[Any]) -> int:
    return sum(db.value_size(v) for v in row) + 16


def _old_statement_chunks(rows: Sequence[Any], params_per_row: int, is_mysql: bool, *, max_rows: int,
                          row_size: Optional[Callable[[Any], int]], max_bytes: int) -> Iterator[Sequence[Any]]:
    limit = max(1, min(max_rows, (65_535 - 1) // max(1, params_per_row)))
    if not is_mysql or row_size is None:
        for start in range(0, len(rows), limit):
            yield rows[start:start + limit]
        return
    chunk: list[Any] = []
    size = 0
    for row in rows:
        n = row_size(row)
        if chunk and (len(chunk) >= limit or size + n > max_bytes):
            yield chunk
            chunk, size = [], 0
        chunk.append(row)
        size += n
    if chunk:
        yield chunk


def _old_split_mysql(rows: list[RowChange], max_bytes: int) -> Iterator[list[RowChange]]:
    chunk: list[RowChange] = []
    size = 0
    for row in rows:
        row_size = sum(sql._value_size(v) for v in row.values) + 16
        if chunk and size + row_size > max_bytes:
            yield chunk
            chunk, size = [], 0
        chunk.append(row)
        size += row_size
    if chunk:
        yield chunk


def _old_values_clause(dialect: Any, by_name: Any, columns: tuple[str, ...],
                       rows: Sequence[RowChange]) -> tuple[str, list[Any]]:
    template = "(" + ", ".join(sql._placeholder(dialect, by_name[name], None)[0] for name in columns) + ")"
    tuples: list[str] = []
    params: list[Any] = []
    for row in rows:
        if not any(value is USE_DEFAULT for value in row.values):
            tuples.append(template)
            params.extend(row.values)
            continue
        parts: list[str] = []
        for name, value in zip(columns, row.values):
            text, bound = sql._placeholder(dialect, by_name[name], value)
            parts.append(text)
            if bound:
                params.append(value)
        tuples.append("(" + ", ".join(parts) + ")")
    return ", ".join(tuples), params


# --------------------------------------------------------------------------- inputs


class _Text(str):
    pass


class _Blob(bytes):
    pass


class _Flag(enum.IntEnum):
    ON = 1


class _Opaque:
    pass


# Every kind of bound value an encoder, the ledger or a hold can produce, and others besides:
# subclasses and unknown objects must take the general path and still count the same.
SCALARS = st.one_of(
    st.none(), st.booleans(), st.integers(), st.floats(), st.decimals(),
    st.datetimes(), st.datetimes(timezones=st.just(timezone.utc)), st.dates(), st.times(), st.timedeltas(),
    st.uuids(), st.text(max_size=40), st.text(alphabet="é한😀", max_size=8), st.binary(max_size=40),
    st.binary(max_size=20).map(bytearray), st.binary(max_size=20).map(memoryview),
    st.text(max_size=10).map(_Text), st.binary(max_size=10).map(_Blob), st.just(_Flag.ON),
    st.just(USE_DEFAULT), st.sampled_from([INFINITY, NEG_INFINITY, END_OF_DAY]), st.builds(_Opaque),
    st.just(Decimal("NaN")), st.dictionaries(st.text(max_size=3), st.integers(), max_size=2),
    st.frozensets(st.integers(), max_size=3),
)
VALUES = st.recursive(SCALARS, lambda inner: st.lists(inner, max_size=3) | st.lists(inner, max_size=3).map(tuple),
                      max_leaves=8)
ROWS = st.lists(st.lists(VALUES, max_size=8).map(tuple), max_size=40)

DSQL = snapshot("dsql", "aurora-dsql",
                table("s.t", [col("id", "int8", nullable=False), col("v", "numeric"), col("w", "text")], ("id",)))
PG = derive_mappings(DSQL, snapshot(
    "target", "aurora-postgresql",
    table("s.t", [col("id", "int8", nullable=False, cast_type="bigint"), col("v", "numeric", cast_type="numeric"),
                  col("w", "text", cast_type="text")], ("id",))),
    MappingConfig(), "aurora-postgresql")
MY = derive_mappings(DSQL, snapshot(
    "target", "aurora-mysql",
    table("s.t", [col("id", "bigint", nullable=False), col("v", "decimal", full_type="decimal(10,2)",
                                                           numeric_precision=10, numeric_scale=2),
                  col("w", "text")], ("id",))),
    MappingConfig(), "aurora-mysql")


def _change(values: tuple[Any, ...]) -> RowChange:
    return RowChange("s.t", "s.t", "1", 1, "upsert", (1,), ("id", "v", "w")[:len(values)], values, "tx", None, 0)


def _ids(values: Sequence[Any]) -> list[int]:
    """The very objects, in order (a NaN is not equal to itself; comparing an sNaN raises)."""
    return [id(v) for v in values]


# --------------------------------------------------------------------------- sizes


@given(st.lists(VALUES, max_size=12))
def test_row_sizes_are_the_sum_of_the_value_sizes(row: list[Any]) -> None:
    assert db.row_bytes(row) == _old_row_bytes(row)
    assert db.row_bytes(tuple(row)) == _old_row_bytes(row)
    assert sql._row_size(tuple(row)) == sum(sql._value_size(v) for v in row) + 16


def test_the_fixed_size_types_are_exactly_the_ones_counted_as_32() -> None:
    samples = [None, True, 1, 1.5, Decimal("1"), T0, T0.date(), T0.time(), T0 - T0, uuid.uuid4()]
    assert {type(v) for v in samples} == db.FIXED_SIZE_TYPES
    assert all(db.value_size(v) == 32 and sql._value_size(v) == 32 for v in samples)
    # text, bytes and lists are sized by length: none of them may take the fixed path
    assert not db.FIXED_SIZE_TYPES & {str, bytes, bytearray, memoryview, list, tuple}


def test_lists_keep_their_different_estimates_in_the_two_modules() -> None:
    # target.db counts the elements (the ledger's JSON lists are text by then); apply/sql always
    # counted a list as 32: kept, so data statements split where they did
    row = (["abc", b"xy"], ("d",))
    assert db.row_bytes(row) == _old_row_bytes(row) == 16 + (20 + 12 + 8) + (12 + 8)
    assert sql._row_size(row) == 16 + 32 + 32


# --------------------------------------------------------------------------- statement boundaries


@settings(max_examples=300)
@given(ROWS, st.integers(1, 9), st.integers(1, 12), st.integers(0, 3_000))
def test_mysql_chunks_of_meta_rows_are_cut_where_they_were(rows: list[tuple[Any, ...]], params_per_row: int,
                                                           max_rows: int, max_bytes: int) -> None:
    with mock.patch.object(db, "MYSQL_STATEMENT_BYTES", max_bytes):
        new = [list(c) for c in db.statement_chunks(rows, params_per_row, MYSQL, max_rows=max_rows,
                                                    row_size=db.row_bytes)]
        by_value = [list(c) for c in db.statement_chunks([r[0] for r in rows if r], 1, MYSQL, max_rows=max_rows,
                                                         row_size=db.value_size)]
    old = [list(c) for c in _old_statement_chunks(rows, params_per_row, True, max_rows=max_rows,
                                                  row_size=_old_row_bytes, max_bytes=max_bytes)]
    assert new == old
    assert by_value == [list(c) for c in _old_statement_chunks([r[0] for r in rows if r], 1, True, max_rows=max_rows,
                                                               row_size=db.value_size, max_bytes=max_bytes)]
    for dialect, size in ((POSTGRESQL, db.row_bytes), (MYSQL, None)):     # the count-only paths
        assert ([list(c) for c in db.statement_chunks(rows, params_per_row, dialect, max_rows=max_rows,
                                                      row_size=size)]
                == [list(c) for c in _old_statement_chunks(rows, params_per_row, dialect.is_mysql,
                                                           max_rows=max_rows, row_size=size, max_bytes=max_bytes)])


@settings(max_examples=300)
@given(st.lists(st.integers(0, 5_000), max_size=60), st.integers(1, 70), st.integers(0, 6_000))
def test_mysql_chunks_by_size_alone_are_cut_where_they_were(sizes: list[int], max_rows: int, max_bytes: int) -> None:
    with mock.patch.object(db, "MYSQL_STATEMENT_BYTES", max_bytes):
        new = [list(c) for c in db.statement_chunks(sizes, 1, MYSQL, max_rows=max_rows, row_size=int)]
    assert new == [list(c) for c in _old_statement_chunks(sizes, 1, True, max_rows=max_rows, row_size=int,
                                                          max_bytes=max_bytes)]


def test_mysql_chunks_at_the_exact_limits() -> None:
    limit = db.MYSQL_STATEMENT_BYTES

    def chunks(sizes: list[int], max_rows: int = 2_000) -> list[list[int]]:
        return [list(c) for c in db.statement_chunks(sizes, 1, MYSQL, max_rows=max_rows, row_size=int)]

    assert chunks([]) == []
    assert chunks([limit // 2, limit - limit // 2]) == [[limit // 2, limit - limit // 2]]      # exactly the limit
    assert chunks([limit // 2, limit - limit // 2 + 1]) == [[limit // 2], [limit - limit // 2 + 1]]
    assert chunks([limit + 1, 1, limit + 1]) == [[limit + 1], [1], [limit + 1]]              # a larger row alone
    assert chunks([1] * 5, max_rows=2) == [[1, 1], [1, 1], [1]]
    assert chunks([1] * 4, max_rows=2) == [[1, 1], [1, 1]]


@settings(max_examples=300)
@given(st.lists(st.lists(VALUES, min_size=1, max_size=3).map(tuple), max_size=40), st.integers(0, 3_000))
def test_mysql_data_statements_are_cut_where_they_were(values: list[tuple[Any, ...]], max_bytes: int) -> None:
    rows = [_change(v) for v in values]
    with mock.patch.object(sql, "MYSQL_MAX_STATEMENT_BYTES", max_bytes):
        new = list(sql._split(MYSQL, rows, 3))
    assert new == list(_old_split_mysql(rows, max_bytes))
    assert all(type(chunk) is list for chunk in new)


def test_mysql_data_statements_at_the_exact_limit() -> None:
    limit = sql.MYSQL_MAX_STATEMENT_BYTES
    text = (limit - 16 - 8) // 4                       # one value: 4 * len + 8, plus 16 for the row
    whole = _change(("x" * text,))
    assert sql._row_size(whole.values) == limit
    assert list(sql._split(MYSQL, [whole], 1)) == [[whole]]
    small = _change(("",))
    assert list(sql._split(MYSQL, [small, whole], 1)) == [[small], [whole]]
    assert list(sql._split(MYSQL, [], 1)) == []


# --------------------------------------------------------------------------- statement text


@settings(max_examples=300)
@given(st.lists(st.tuples(VALUES, VALUES, VALUES), max_size=30))
def test_values_clauses_are_the_same(values: list[tuple[Any, Any, Any]]) -> None:
    rows = [_change(v) for v in values]
    columns = ("id", "v", "w")
    for dialect, mapping in ((POSTGRESQL, PG.tables["s.t"]), (MYSQL, MY.tables["s.t"])):
        by_name = {c.name: c for c in mapping.columns}
        text, params = sql._values_clause(dialect, by_name, columns, rows)
        old_text, old_params = _old_values_clause(dialect, by_name, columns, rows)
        assert text == old_text
        assert _ids(params) == _ids(old_params)


def test_a_default_in_one_row_writes_only_that_row_out() -> None:
    mapping = MY.tables["s.t"]
    by_name = {c.name: c for c in mapping.columns}
    rows = [_change((1, Decimal("1"), "a")), _change((2, USE_DEFAULT, "b")), _change((3, None, "c"))]
    assert sql._values_clause(MYSQL, by_name, ("id", "v", "w"), rows) == (
        "(%s, %s, %s), (%s, DEFAULT, %s), (%s, %s, %s)", [1, Decimal("1"), "a", 2, "b", 3, None, "c"])


# --------------------------------------------------------------------------- record sizes


@pytest.mark.parametrize("key", ["", "orders-42", "주문-42", "😀"])
def test_kinesis_record_size_is_data_and_utf8_key_bytes(key: str) -> None:
    record = KinesisRecord(sequence_number="1", data=b"payload", arrival=T0, partition_key=key)
    assert record.size == len(b"payload") + len(key.encode("utf-8"))
    assert KinesisRecord("1", b"payload", T0, key) == record
    assert hash(KinesisRecord("1", b"payload", T0, key)) == hash(record)


@given(st.binary(max_size=64), st.text(max_size=20))
def test_kinesis_record_size_matches_the_property_it_replaces(data: bytes, key: str) -> None:
    assert KinesisRecord("1", data, T0, key).size == len(data) + len(key.encode("utf-8"))


def test_kinesis_record_is_the_same_dataclass_as_before() -> None:
    record = KinesisRecord("1", b"ab", T0)
    assert record.size == 2 and record.partition_key == ""
    assert repr(record) == f"KinesisRecord(sequence_number='1', data=b'ab', arrival={T0!r}, partition_key='')"
    assert dataclasses.replace(record, data=b"abcd", partition_key="k").size == 5
    assert pickle.loads(pickle.dumps(record)).size == 2 and copy.deepcopy(record) == record
    with pytest.raises(dataclasses.FrozenInstanceError):
        record.size = 0                                   # type: ignore[misc]


def test_buffered_record_size_is_the_data_length() -> None:
    record = BufferedRecord.of(KinesisRecord("7", b"\x00\xffabc", T0, "key"))
    assert record.size == 5
    same = BufferedRecord("7", T0, b"\x00\xffabc")
    assert record == same and hash(record) == hash(same)
    assert repr(record) == f"BufferedRecord(sequence_number='7', arrival={T0!r}, data=b'\\x00\\xffabc')"
    assert BufferedRecord(sequence_number="hold:1", arrival=T0, data=b"").size == 0
    assert dataclasses.replace(record, data=b"x").size == 1
    assert pickle.loads(pickle.dumps(record)).size == 5
    with pytest.raises(dataclasses.FrozenInstanceError):
        record.size = 0                                   # type: ignore[misc]


def test_the_written_out_initialisers_take_exactly_the_init_fields() -> None:
    """KinesisRecord and BufferedRecord write __init__ out (to store size once): a field added
    later must be added there too, with the same default."""
    import inspect

    from dsql_fallback_replicator.apply.batch import BufferedRecord
    from dsql_fallback_replicator.source.kinesis import KinesisRecord

    for cls in (KinesisRecord, BufferedRecord):
        params = list(inspect.signature(cls.__init__).parameters.values())[1:]
        wanted = [f for f in dataclasses.fields(cls) if f.init]
        assert [p.name for p in params] == [f.name for f in wanted], cls
        for p, f in zip(params, wanted):
            default = inspect.Parameter.empty if f.default is dataclasses.MISSING else f.default
            assert p.default == default, (cls, f.name)
