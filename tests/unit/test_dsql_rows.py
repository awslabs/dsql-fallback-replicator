# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""DSQL rows read directly must give the values (and keys) a CDC record gives (design §8)."""

import datetime as dt
import uuid
from decimal import Decimal
from typing import Any

import pytest
from psycopg.types.datetime import DateLoader, TimeLoader, TimestampLoader, TimestamptzLoader

from dsql_fallback_replicator.mapping.pk import canonical_pk
from dsql_fallback_replicator.record import decode
from dsql_fallback_replicator.record.decode import decode_value
from dsql_fallback_replicator.source.dsql_rows import _parse_civil, _register_loaders, cdc_value

from .catalog_builders import col


def test_char_padding_is_stripped_like_the_cdc_record() -> None:
    # The CDC record carries char(n) without trailing blanks; psycopg returns them padded.
    column = col("code", "bpchar", full_type="character(5)")
    assert cdc_value(column, "ab   ") == "ab"
    assert cdc_value(column, " a b ") == " a b"     # leading and inner blanks are data


def test_char_key_from_a_direct_read_matches_the_cdc_key() -> None:
    column = col("code", "bpchar", full_type="character(5)")
    from_cdc = canonical_pk([decode_value("bpchar", "ab")])
    from_read = canonical_pk([decode_value("bpchar", cdc_value(column, "ab   "))])
    assert from_read == from_cdc


def test_other_text_keeps_trailing_blanks() -> None:
    for kind in ("text", "varchar"):
        assert cdc_value(col("t", kind), "ab  ") == "ab  "


def test_lenient_loaders_give_what_looking_up_the_special_values_first_gave() -> None:
    """The loaders try psycopg's own loader first: right only because it raises for every special
    value. Checked here with psycopg's loaders, against the loaders as they were."""
    class Adapters:
        def __init__(self) -> None:
            self.loaders: dict[str, Any] = {}

        def register_loader(self, name: str, cls: Any) -> None:
            self.loaders[name] = cls

    class Raw:
        adapters = Adapters()

    _register_loaders(Raw)
    infinite = {b"infinity": decode.INFINITY, b"-infinity": decode.NEG_INFINITY}
    cases = {
        "date": (DateLoader, infinite, [b"2024-03-15", b"0001-01-01", b"9999-12-31", b"10000-01-01",
                                        b"0044-03-15 BC"]),
        "timestamp": (TimestampLoader, infinite, [b"2024-03-15 01:02:03.123456", b"10000-01-01 00:00:00",
                                                  b"0001-01-01 00:00:00 BC"]),
        "timestamptz": (TimestamptzLoader, infinite, [b"2024-03-15 01:02:03.123456+00", b"2024-03-15 10:02:03+09",
                                                      b"10000-01-01 00:00:00+00", b"0001-01-01 00:00:00+00 BC"]),
        "time": (TimeLoader, {b"24:00:00": decode.END_OF_DAY}, [b"00:00:00", b"23:59:59.999999", b"12:30:00.5"]),
    }

    def old(base: Any, special: dict[bytes, Any], data: Any) -> Any:
        text = bytes(data)
        if text in special:
            return special[text]
        try:
            return base(0, None).load(data)
        except Exception:  # noqa: BLE001 - psycopg raises DataError for years outside 1..9999
            return _parse_civil(text.decode("ascii"))

    for name, (base, special, values) in cases.items():
        loader = Raw.adapters.loaders[name](0, None)
        for data in special:
            with pytest.raises(Exception):      # what the order relies on
                base(0, None).load(data)
        for data in [*special, *values]:
            for given in (data, memoryview(data)):
                assert repr(loader.load(given)) == repr(old(base, special, given)), (name, data)


# --------------------------------------------------------------------------- a resync's tombstones and its advice


@pytest.mark.parametrize(("kind", "value"), [
    ("int8", 9_000_001), ("text", "a b"), ("bpchar", "ab"), ("numeric", Decimal("12.50")),
    ("uuid", uuid.UUID("12345678-1234-5678-1234-567812345678")), ("date", dt.date(2026, 12, 3)),
    ("date", decode.INFINITY), ("timestamptz", dt.datetime(2026, 12, 3, 9, 0, 1, 5, tzinfo=dt.timezone.utc)),
    ("timestamp", dt.datetime(2026, 12, 3, 9, 0)), ("bool", True), ("interval", dt.timedelta(days=2, microseconds=7)),
    ("bytea", b"\x00\xff"),
])
def test_a_decoded_key_becomes_the_cdc_value_that_decodes_to_it_again(kind: str, value: Any) -> None:
    """D45: a tombstone is stored as the DSQL delete record of its key; the record must decode to
    the very key it deletes, or dlq replay would delete another row."""
    from dsql_fallback_replicator.source.dsql_rows import key_image

    from .catalog_builders import table

    info = table("app.t", [col("k", kind, nullable=False)], ("k",))
    image = key_image(info, ["k"], [value])
    assert canonical_pk([decode_value(kind, image["k"])]) == canonical_pk([value])


def test_only_a_transaction_limit_or_a_timeout_is_a_limit() -> None:
    from dsql_fallback_replicator.source.dsql_rows import limit_error, read_error

    class Driver(Exception):
        def __init__(self, message: str, sqlstate: str | None) -> None:
            super().__init__(message)
            self.sqlstate = sqlstate

    assert limit_error(Driver("canceling statement due to statement timeout", "57014"))
    assert limit_error(Driver("transaction exceeded its maximum allowed time", "54000"))
    assert not limit_error(Driver('column "x" does not exist', "42703"))
    assert not limit_error(Driver("server closed the connection unexpectedly", "08006"))
    assert limit_error(Exception("the transaction timed out")) and not limit_error(Exception("access denied"))
    error = read_error("cannot read app.t from DSQL", Driver("canceling statement due to statement timeout", "57014"))
    assert error.limit and error.why == "canceling statement due to statement timeout" and error.commands == ()


def test_the_index_leads_are_read_from_pg_indexes() -> None:
    from dsql_fallback_replicator.source.dsql_rows import index_leads

    from .catalog_builders import table

    class Dsql:
        def __init__(self, rows: Any) -> None:
            self.rows = rows

        def fetchall(self, sql: str, params: Any) -> Any:
            if isinstance(self.rows, Exception):
                raise self.rows
            return [(r,) for r in self.rows]

        def commit(self) -> None:
            pass

        def rollback(self) -> None:
            pass

    info = table("app.audit", [col("id", "int8")], ("id",))
    found = index_leads(Dsql(["CREATE UNIQUE INDEX audit_pkey ON app.audit USING btree_index (tenant_id, id)",
                              'CREATE INDEX a ON app.audit USING btree_index ("Id", b DESC) INCLUDE (c)',
                              "CREATE INDEX e ON app.audit USING btree_index (lower(name))"]), info)
    assert found == [("tenant_id", "id"), ("Id", "b")]
    assert index_leads(Dsql(RuntimeError("no pg_indexes")), info) is None
