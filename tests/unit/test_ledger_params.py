# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The ledger's list parameters (design §3.7). record_ids and table_keys go to PostgreSQL as one
array-literal string each instead of a Python list (psycopg dumps a list in pure Python, several
microseconds per list, two per transaction in every batch) and to MySQL as the JSON text
json.dumps made, built without a JSON encoder per call. These tests hold the new parameters
against the old ones: PostgreSQL is sent a parameter of the same type and format that reads as
the same array (checked here with psycopg's own array parser, and once against PostgreSQL 16 with
3,360 lists of awkward strings), MySQL is sent the same text, and the MySQL statements are split
where they were."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
from hypothesis import given
from hypothesis import strategies as st
from psycopg import DataError, pq
from psycopg.adapt import PyFormat, Transformer

from dsql_fallback_replicator.apply.batch import LedgerDelta
from dsql_fallback_replicator.apply.errors import classify
from dsql_fallback_replicator.meta import ledger
from dsql_fallback_replicator.target.db import Pending, row_bytes, statement_chunks
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

T0 = datetime(2026, 11, 9, 12, 0, 0, 123456, tzinfo=timezone.utc)
TEXT_ARRAY = psycopg.adapters.types["text"].array_oid
# strings PostgreSQL's array syntax gives a meaning to, and a few that only look like it does
AWKWARD = ["", " ", "  ", "\t", "\n", "\r\n", "\x0b", "\x0c", "a ", " a", " a b ", "NULL", "null", "Null", " NULL",
           "NULL ", '"NULL"', "{}", "{", "}", "{a,b}", "a,b", ",", ",,", '"', '""', "\\", "\\\\", '\\"', 'a"b',
           "a\\b", "a\\", "\\n", "\\N", "'", "''", "$1", "%s", "%%", "ñ", "日本語", "😀", " ", " ", "　",
           "﻿", "\x7f", "\x01", "\x1f", "x" * 3000, "[1:2]={a,b}", "{{a}}", "a}b{c", "ARRAY[1]",
           "public.order_items", "8f14e45fceea167a5a36dedd4bea2543"]
# every code point, surrogates too (they fail to encode: the same error class is what counts)
lists_of_text = st.lists(st.text(alphabet=st.characters(codec=None, exclude_categories=())), max_size=6)


def _old_list_param(dialect: Any, values: list[str]) -> object:
    """What merge bound before (ledger._list_param)."""
    return json.dumps(list(values)) if dialect.is_mysql else list(values)


def _pg_sent(value: object) -> tuple[Any, ...]:
    """What psycopg sends for one parameter: (data, type oid, format), or the error it raises."""
    tx = Transformer()
    try:
        [data] = tx.dump_sequence([value], [PyFormat.AUTO])
    except Exception as exc:  # noqa: BLE001 - the error is what is compared
        return ("error", type(exc), str(exc))
    return (bytes(data) if data is not None else None, tx.types[0], tx.formats[0])


def _pg_read(data: bytes) -> list[Any]:
    """The array PostgreSQL's text form ``data`` is, read by psycopg's array parser."""
    return list(Transformer().get_loader(TEXT_ARRAY, pq.Format.TEXT).load(data))


def _assert_same_pg_parameter(values: list[str]) -> None:
    old, new = _pg_sent(list(values)), _pg_sent(ledger._pg_array(values))
    if old[0] == "error":
        if new[:2] != old[:2]:
            # The list is dumped element by element and reports the first element's problem; the
            # literal is encoded whole, so an unencodable character is reported before an earlier
            # NUL. Both fail, and both are classified alike (see the test below).
            assert old[1] is DataError and new[1] is UnicodeEncodeError and any("\x00" in v for v in values)
        else:
            assert new[:2] == old[:2]           # the same error class from the same C dumper
        return
    assert new[1:] == old[1:] == (0, pq.Format.TEXT)     # unknown type, text: the column's type decides
    assert _pg_read(new[0]) == _pg_read(old[0]) == values


@given(lists_of_text)
def test_a_pg_array_literal_is_sent_and_read_as_the_list_it_replaces(values: list[str]) -> None:
    _assert_same_pg_parameter(values)


def test_awkward_strings_survive_the_pg_array_literal() -> None:
    for value in AWKWARD:
        _assert_same_pg_parameter([value])
    _assert_same_pg_parameter(AWKWARD)
    _assert_same_pg_parameter([])
    _assert_same_pg_parameter(sorted(AWKWARD))
    assert ledger._pg_array([]) == "{}"
    assert ledger._pg_array(["a", 'b"c', "d\\e"]) == '{"a","b\\"c","d\\\\e"}'


def _pg_error(value: object) -> Exception:
    try:
        Transformer().dump_sequence([value], [PyFormat.AUTO])
    except Exception as exc:  # noqa: BLE001 - the error is what is compared
        return exc
    raise AssertionError(f"{value!r} was dumped")


def test_strings_postgresql_cannot_store_fail_as_before() -> None:
    """A NUL fails with the same DataError; an unencodable character with the same error (its
    message gives the position in the literal instead of the element), so it is classified the same."""
    for values in (["a\x00b"], ["ok", "\ud800"]):
        old, new = _pg_error(list(values)), _pg_error(ledger._pg_array(values))
        assert type(new) is type(old)
        assert (classify(new).cls, classify(new).code) == (classify(old).cls, classify(old).code)
    # A NUL before an unencodable character: the list reports the NUL, the literal the character
    # (the list does the same with the two the other way round). Both are transient (retried and
    # bisected down to the record), as before.
    old, new = _pg_error(["\x00", "\ud800"]), _pg_error(ledger._pg_array(["\x00", "\ud800"]))
    assert (type(old), type(new)) == (DataError, UnicodeEncodeError)
    assert classify(new).cls is classify(old).cls
    assert str(_pg_error(["a\x00b"])) == str(_pg_error(ledger._pg_array(["a\x00b"])))


@given(lists_of_text)
def test_a_mysql_json_list_is_the_text_json_dumps_made(values: list[str]) -> None:
    assert ledger._json_list(values) == json.dumps(list(values))


def test_mysql_json_lists_of_awkward_or_odd_values() -> None:
    for values in ([], AWKWARD, ["\ud800", "\udfff", "a\x00b", " "], ["é", "😀"]):
        assert ledger._json_list(values) == json.dumps(list(values))
    for values in ([1, "a"], [None], ["a", None]):         # never sent, but as json.dumps did
        assert ledger._json_list(values) == json.dumps(list(values))   # type: ignore[arg-type]


def test_stored_lists_read_as_before() -> None:
    for text in ("[]", '["a", "b"]', '["\\u00e9", "x\\"y"]', "[ ]"):
        assert ledger._list_value(text) == list(json.loads(text))
        assert ledger._list_value(text.encode("utf-8")) == list(json.loads(text))
    assert ledger._list_value(None) == []
    stored = ["a", "b"]
    assert ledger._list_value(stored) == stored and ledger._list_value(stored) is not stored


merged_rows = st.tuples(st.text(max_size=128), st.integers(0, 2**31 - 1), st.integers(0, 2**31 - 1),
                        st.lists(st.text(), max_size=5).map(ledger._json_list),
                        st.lists(st.text(), max_size=3).map(ledger._json_list),
                        st.datetimes(), st.sampled_from(ledger.STATUSES))


@given(merged_rows)
def test_merged_row_size_is_row_bytes(row: tuple[Any, ...]) -> None:
    assert ledger._merged_bytes(row) == row_bytes(row)


# ------------------------------------------------------------------ merge, both engines


class _Db:
    def __init__(self, dialect: Any, stored: dict[str, tuple[Any, ...]]) -> None:
        self.dialect = dialect
        self.statements: list[tuple[str, list[Any]]] = []
        self._stored = stored

    def send(self, sql: str, params: Any = (), *, fetch: bool = False) -> Pending:
        params = list(params)
        assert sql.count("%s") == len(params)
        self.statements.append((sql, params))
        rows = [self._stored[tx] for tx in params if tx in self._stored] if fetch else []
        return Pending(rowcount=len(rows), rows=rows)

    def upserts(self) -> list[list[Any]]:
        return [p for sql, p in self.statements if "received_count = " in sql or "`received_count` = " in sql]


def _stored_row(dialect: Any, tx: str, total: int, received: int, ids: list[str], tables: list[str],
                first: datetime, status: str) -> tuple[Any, ...]:
    """A row as the driver returns it: text[] as lists (PostgreSQL), JSON as text (MySQL)."""
    if dialect.is_mysql:
        return (tx, total, received, json.dumps(ids), json.dumps(tables), first.replace(tzinfo=None), status)
    return (tx, total, received, ids, tables, first, status)


def _case() -> tuple[dict[str, LedgerDelta], list[tuple[Any, ...]]]:
    """Deltas of one batch and the rows already there (args of _stored_row but the dialect)."""
    deltas = {
        "tx-new": LedgerDelta(2, T0, {"r1", "r2"}, {"app.orders"}),
        "tx-split": LedgerDelta(3, T0 + timedelta(seconds=5), {"r3"}, {"app.items"}),
        "tx-awkward": LedgerDelta(len(AWKWARD) + 1, T0, set(AWKWARD), {'odd"schema.t,1', "a\\b.c"}),
        "tx-large": LedgerDelta(ledger.LARGE_TRANSACTION + 1, T0, {"r9"}, {"app.big"}),
        "tx-late": LedgerDelta(2, T0, {"r5"}, {"app.orders"}),
        "tx-dup": LedgerDelta(1, T0 + timedelta(hours=1), {"r6"}, {"app.orders"}),
    }
    existing = [
        ("tx-new", 2, 0, [], [], T0, "open"),
        ("tx-split", 3, 1, ["r0"], ["app.orders"], T0 + timedelta(seconds=1), "open"),
        ("tx-awkward", len(AWKWARD) + 1, 1, ["NULL ,{}"], [], T0, "open"),
        ("tx-large", ledger.LARGE_TRANSACTION + 1, 7, [], ["app.big"], T0, "open"),
        ("tx-late", 2, 1, ["r4"], ["app.orders"], T0 - timedelta(minutes=20), "incomplete"),
        ("tx-dup", 1, 1, ["r6"], ["app.orders"], T0, "complete"),
    ]
    return deltas, existing


def test_merge_sends_the_values_it_sent_before_on_both_engines() -> None:
    for dialect in (POSTGRESQL, MYSQL):
        deltas, existing = _case()
        db = _Db(dialect, {r[0]: _stored_row(dialect, *r) for r in existing})
        sent = ledger.send_open(db, deltas)           # type: ignore[arg-type]
        assert ledger.merge(db, deltas, sent) == 3    # type: ignore[arg-type]  # new, late, awkward
        [params] = db.upserts()
        rows = [params[i:i + 7] for i in range(0, len(params), 7)]
        for (tx, total, received, ids, tables, first, status), row in zip(sorted(existing), rows):
            delta = deltas[tx]
            kept = [] if total > ledger.LARGE_TRANSACTION else sorted(set(ids) | delta.record_ids)
            count = received + len(delta.record_ids) if total > ledger.LARGE_TRANSACTION else len(kept)
            keys = sorted(set(tables) | delta.table_keys)
            when = min(first, delta.first_arrival)
            expected = [tx, total, count, _old_list_param(dialect, kept), _old_list_param(dialect, keys),
                        when.replace(tzinfo=None) if dialect.is_mysql else when,
                        "complete" if count >= total else status]
            if dialect.is_mysql:
                assert row == expected                        # the same text
            else:
                assert row[:3] + row[5:] == expected[:3] + expected[5:]
                for new, old in ((row[3], expected[3]), (row[4], expected[4])):
                    assert isinstance(new, str)
                    assert _pg_sent(new)[1:] == _pg_sent(old)[1:]
                    assert _pg_read(_pg_sent(new)[0]) == _pg_read(_pg_sent(old)[0]) == old


def test_mysql_merge_statements_split_where_row_bytes_split_them() -> None:
    """Large record_ids lists push the merge upsert over MYSQL_STATEMENT_BYTES: the statements
    hold the rows statement_chunks with row_bytes gives (the split before this change)."""
    ids = [f"{i:032x}" for i in range(3000)]
    deltas = {f"tx{n:03d}": LedgerDelta(5000, T0, {f"new{n}"}, {"app.orders"}) for n in range(60)}
    stored = {tx: _stored_row(MYSQL, tx, 5000, 3000, ids, ["app.orders"], T0, "open") for tx in deltas}
    db = _Db(MYSQL, stored)
    ledger.merge(db, deltas, ledger.send_open(db, deltas))     # type: ignore[arg-type]
    upserts = db.upserts()
    assert len(upserts) > 1
    rows = [tuple(p[i:i + 7]) for p in upserts for i in range(0, len(p), 7)]
    split = list(statement_chunks(rows, 7, MYSQL, max_rows=ledger.TX_PER_STATEMENT, row_size=row_bytes))
    assert [len(p) // 7 for p in upserts] == [len(c) for c in split]
