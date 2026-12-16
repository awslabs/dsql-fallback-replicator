# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Compiled column plans give what the per-value functions give (design §3.2, §6.1, §6.2).

``build_batch`` chooses every column's decoder and encoder once per mapping instead of per value.
These tests run the compiled path and ``decode_value`` / ``encode_value`` / ``canonical_pk`` over
the edge values of test_decode.py and test_encode.py, for both engines and every policy, and
compare results and errors (type, code and message).
"""

from __future__ import annotations

import gc
import json
import random
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from typing import Any

import pytest

from dsql_fallback_replicator.apply import batch as batch_module
from dsql_fallback_replicator.apply import encode_mysql, encode_pg
from dsql_fallback_replicator.apply.batch import BufferedRecord, build_batch
from dsql_fallback_replicator.apply.encoding import EncodeError, EncodePolicy, passthrough
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.model import MappingSet, TableMapping
from dsql_fallback_replicator.mapping.pk import PkError, _escape, canonical_pk, canonical_value
from dsql_fallback_replicator.record.decode import (
    DATE_NEG_INFINITY,
    DATE_POS_INFINITY,
    DATE_POS_INFINITY_WRAPPED,
    PG_DATE_MAX_DAYS,
    PG_DATE_MIN_DAYS,
    SUPPORTED_TYPES,
    DecodeError,
    DecodeWarning,
    decode_value,
    decoder,
    dump_json,
)
from dsql_fallback_replicator.record.envelope import EnvelopeError, parse_record

from .catalog_builders import TAKEN, col, snapshot, table


def entries(*payloads: bytes) -> list[BufferedRecord]:
    return [BufferedRecord(str(1000 + i), TAKEN + timedelta(seconds=i), p) for i, p in enumerate(payloads)]


INTS = [0, 1, -1, 42, 127, 128, -128, -129, 255, 256, 1000, -200, 1900, 1901, 2026, 2155, 2156, 15, 16, 32767,
        32768, -32768, -32769, 2**31 - 1, 2**31, -(2**31) - 1, 2**32 - 1, 2**32, 2**63 - 1, 2**63, -(2**63),
        -(2**63) - 1, 2**64 - 1, 2**64]
TIMESTAMPS = [1710510600123456, -1, 0, 9223372036825200000, -9223372036832400000, 253402300800000000,
              253402300799999999, 253402300799500000, 999_999, 1_000_000, 2147483647999999, 2147483648000000,
              -30610224000000001, -62135596800000001, 1710510600500000, 1710510600123000, 1710510600000000]
TIMES = [52200123456, 0, 1, 86_400_000_000, -1, 86_400_000_001, 52200500000, 86_399_999_999, 86_399_500_000,
         52200123000]
# JSON values per DSQL type: the documented ones, the edge values and wrong JSON kinds of the unit tests.
RAW: dict[str, list[Any]] = {
    "int": INTS + [True, "1", Decimal("1.0"), [1]],
    "oid": [0, -1, 16384, 2**32 - 1, 2**32],
    "float": [Decimal("3.141592653589793"), Decimal("3.14159"), 7, 0, Decimal("-0.0"), Decimal("1e400"),
              Decimal("1e-400"), Decimal("3.5e38"), Decimal("-1e39"), Decimal("1.7976931348623157e308"), 2**63,
              "NaN", "Infinity", "-Infinity", "1.5", True],
    "numeric": ["123.45", "-0.000001", "1e-5", "NaN", "Infinity", "-Infinity", "inf", "sNaN", "1,000", "1.20",
                "1.005", "1.5", "1000", "999.99", "-1000", "0", "-0", "42.000", "42.5", "18446744073709551615",
                "18446744073709551616", "9" * 70, "9" * 1000, "1" * 1000 + ".50", "1" * 1000 + ".505", ".5", "+3",
                "1E-2", "123.45675", 1, Decimal("1.5")],
    "bool": [True, False, 1, "true"],
    "text": ["", "abc", "x" * 12, "한글", "\x1f", "\\", "a", 1, True],
    "bytea": ["SGVsbG8gV29ybGQh", "", "AAEC", "not base64!", "SGVsbG8\nV29ybGQh", 5],
    "date": [19797, 0, -1, DATE_POS_INFINITY, DATE_NEG_INFINITY, DATE_POS_INFINITY_WRAPPED, PG_DATE_MAX_DAYS + 1,
             PG_DATE_MIN_DAYS - 1, PG_DATE_MAX_DAYS, -719162, 2932896, 2932897, -354285, -354286, "2024-03-15",
             True],
    "time": TIMES + ["12:00"],
    "timestamp": TIMESTAMPS + ["2024-03-15T00:00:00", True],
    "interval": [2802603000000, -1, 0, 2**63 - 1, -(2**63), 10**20, "1 day"],
    "uuid": ["550e8400-e29b-41d4-a716-446655440000", "550E8400-E29B-41D4-A716-446655440000",
             "550e8400e29b41d4a716446655440000", "{550e8400-e29b-41d4-a716-446655440000}", 5],
    "json": ['{"key": "value"}', "[1, 2]", {"a": [1, Decimal("2.50"), None, True]}, [1, 2], 5, True],
    "oidvector": [[], [1, 2], "1 2"],
}
POOL = {"int2": "int", "int4": "int", "int8": "int", "oid": "oid", "float4": "float", "float8": "float",
        "numeric": "numeric", "bool": "bool", "text": "text", "varchar": "text", "bpchar": "text", "name": "text",
        "char": "text", "bytea": "bytea", "date": "date", "time": "time", "timetz": "time", "timestamp": "timestamp",
        "timestamptz": "timestamp", "interval": "interval", "uuid": "uuid", "json": "json", "jsonb": "json",
        "oidvector": "oidvector"}
TYPICAL = {"int": 7, "oid": 16384, "float": Decimal("1.25"), "numeric": "12.34", "bool": True, "text": "a",
           "bytea": "AAEC", "date": 19797, "time": 52200000000, "timestamp": 1710510600000000,
           "interval": 2802603000000, "uuid": "550e8400-e29b-41d4-a716-446655440000", "json": '{"a": 1}',
           "oidvector": [1]}
POLICIES = [EncodePolicy(), EncodePolicy(lossy="null"), EncodePolicy(lossy="clamp"),
            EncodePolicy(zero_date="zero-date"), EncodePolicy(zero_date="default"),
            EncodePolicy(fractional_seconds="round"),
            EncodePolicy(lossy="clamp", zero_date="zero-date", fractional_seconds="round")]


def pg(name: str, type_name: str, cast: str, **extra: Any):
    return col(name, type_name, cast_type=cast, **extra)


def num(type_name: str, precision: int, scale: int, **extra: Any):
    return {"full_type": f"{type_name}({precision},{scale})", "numeric_precision": precision, "numeric_scale": scale,
            **extra}


# (DSQL column, PostgreSQL target, MySQL target): one or more conversions of every DSQL type.
WIDE = [
    (col("id", "int8", nullable=False), pg("id", "int8", "bigint", nullable=False),
     col("id", "bigint", nullable=False)),
    (col("i2", "int2"), pg("i2", "int2", "smallint"), col("i2", "tinyint")),
    (col("i2b", "int2"), pg("i2b", "int4", "integer"), col("i2b", "year")),
    (col("i4", "int4"), pg("i4", "int2", "smallint"), col("i4", "bit", full_type="bit(4)")),
    (col("i4n", "int4"), pg("i4n", "numeric", "numeric", **num("numeric", 10, 2)),
     col("i4n", "decimal", **num("decimal", 5, 2))),
    (col("i8", "int8"), pg("i8", "float4", "real"), col("i8", "bigint", full_type="bigint unsigned", unsigned=True)),
    (col("oid", "oid"), pg("oid", "oid", "oid"), col("oid", "int", full_type="int unsigned", unsigned=True)),
    (col("f4", "float4"), pg("f4", "float4", "real"), col("f4", "float")),
    (col("f8", "float8"), pg("f8", "numeric", "numeric", **num("numeric", 12, 3)),
     col("f8", "decimal", **num("decimal", 10, 3))),
    (col("f8d", "float8"), pg("f8d", "float8", "double precision"), col("f8d", "double")),
    (col("n", "numeric"), pg("n", "numeric", "numeric", **num("numeric", 10, 2)),
     col("n", "decimal", **num("decimal", 5, 2))),
    (col("nw", "numeric"), pg("nw", "numeric", "numeric"), col("nw", "decimal", **num("decimal", 65, 0))),
    (col("ni", "numeric"), pg("ni", "int8", "bigint"), col("ni", "bigint", full_type="bigint unsigned", unsigned=True)),
    (col("nf", "numeric"), pg("nf", "float8", "double precision"), col("nf", "double")),
    (col("nu", "numeric"), pg("nu", "numeric", "numeric", **num("numeric", 30, 10)),
     col("nu", "decimal", **num("decimal", 12, 2, unsigned=True))),
    (col("b", "bool"), pg("b", "bool", "boolean"), col("b", "tinyint", full_type="tinyint(1)")),
    (col("t", "text"), pg("t", "text", "text"), col("t", "varchar", full_type="varchar(10)", char_max_length=10)),
    (col("vc", "varchar"), pg("vc", "varchar", "character varying", full_type="varchar(3)", char_max_length=3),
     col("vc", "enum", full_type="enum('a','b')", enum_labels=("a", "b"))),
    (col("bp", "bpchar"), pg("bp", "bpchar", "bpchar"), col("bp", "datetime", nullable=False)),
    (col("tc", "text"), pg("tc", "inet", "inet"), col("tc", "text")),
    (col("nm", "name"), pg("nm", "text", "text"), col("nm", "char", full_type="char(5)", char_max_length=5)),
    (col("by", "bytea"), pg("by", "bytea", "bytea"), col("by", "binary", full_type="binary(4)", char_max_length=4)),
    (col("d", "date"), pg("d", "date", "date"), col("d", "date")),
    (col("dn", "date"), pg("dn", "date", "date", nullable=False), col("dn", "date", nullable=False)),
    (col("tm0", "time"), pg("tm0", "time", "time without time zone", full_type="time(0)", datetime_precision=0),
     col("tm0", "time", full_type="time(0)", datetime_precision=0)),
    (col("tm", "time"), pg("tm", "time", "time without time zone", datetime_precision=6),
     col("tm", "time", full_type="time(6)", datetime_precision=6)),
    (col("tz", "timetz"), pg("tz", "timetz", "time with time zone", datetime_precision=6),
     col("tz", "time", full_type="time(3)", datetime_precision=3)),
    (col("ts3", "timestamp"), pg("ts3", "timestamp", "timestamp without time zone", full_type="timestamp(3)",
                                 datetime_precision=3),
     col("ts3", "datetime", full_type="datetime(0)", datetime_precision=0)),
    (col("ts", "timestamp"), pg("ts", "timestamp", "timestamp without time zone", datetime_precision=6),
     col("ts", "datetime", full_type="datetime(6)", datetime_precision=6)),
    (col("tsn", "timestamp"), pg("tsn", "timestamp", "timestamp without time zone"),
     col("tsn", "datetime", full_type="datetime(3)", datetime_precision=3, nullable=False)),
    (col("tt0", "timestamptz"), pg("tt0", "timestamptz", "timestamp with time zone", datetime_precision=0),
     col("tt0", "timestamp", full_type="timestamp(6)", datetime_precision=6)),
    (col("tt", "timestamptz"), pg("tt", "timestamptz", "timestamp with time zone", datetime_precision=6),
     col("tt", "datetime", full_type="datetime(6)", datetime_precision=6, nullable=False)),
    (col("iv", "interval"), pg("iv", "interval", "interval"), col("iv", "bigint")),
    (col("ivd", "interval"), pg("ivd", "interval", "interval"), col("ivd", "decimal", **num("decimal", 30, 0))),
    (col("u", "uuid"), pg("u", "uuid", "uuid"), col("u", "char", full_type="char(36)", char_max_length=36)),
    (col("ut", "uuid"), pg("ut", "text", "text"), col("ut", "binary", full_type="binary(16)", char_max_length=16)),
    (col("j", "json"), pg("j", "jsonb", "jsonb"), col("j", "json")),
    (col("jb", "jsonb"), pg("jb", "text", "text"), col("jb", "text")),
]


def wide_mapping(engine: str) -> MappingSet:
    target = [c[1 if engine == "aurora-postgresql" else 2] for c in WIDE]
    return derive_mappings(snapshot("dsql", "aurora-dsql", table("app.wide", [c[0] for c in WIDE], ("id",))),
                           snapshot("target", engine, table("app.wide", target, ("id",))), MappingConfig(), engine)


def outcome(call: Any) -> Any:
    """A result or an error, comparable: type and repr, so Decimal('1.50') differs from Decimal('1.5')."""
    try:
        value = call()
    except (DecodeError, EncodeError, PkError, ValueError, ArithmeticError) as exc:
        return "raised", type(exc).__name__, getattr(exc, "code", None), str(exc)
    return "value", type(value).__name__, repr(value)


ENGINES = [("aurora-postgresql", encode_pg), ("aurora-mysql", encode_mysql)]


def test_the_wide_table_is_replicated_on_both_engines() -> None:
    for engine, _ in ENGINES:
        mapping = wide_mapping(engine).tables["app.wide"]
        assert mapping.replicable, mapping.reasons
        assert len(mapping.columns) == len(WIDE)


@pytest.mark.parametrize("type_name", sorted(SUPPORTED_TYPES))
def test_decoder_equals_decode_value(type_name: str) -> None:
    decode = decoder(type_name)
    assert decode is not None
    for raw in RAW[POOL[type_name]]:
        seen: list[DecodeWarning] = []
        expected: list[DecodeWarning] = []
        assert outcome(lambda: decode(raw, "c", seen.append)) == \
            outcome(lambda: decode_value(type_name, raw, column="c", warn=expected.append)), raw
        assert seen == expected
    assert decoder("tsvector") is None


@pytest.mark.parametrize("engine, module", ENGINES)
def test_compiled_encoders_equal_encode_value(engine: str, module: Any) -> None:
    """Every conversion, as key and non-key column, every policy, every decodable edge value and NULL."""
    compared = 0
    for column in wide_mapping(engine).tables["app.wide"].columns:
        decoded = [None]
        for raw in RAW[POOL[column.source_type]]:
            try:
                decoded.append(decode_value(column.source_type, raw))
            except DecodeError:
                pass
        for variant in (column, replace(column, is_pk=True)):
            for policy in POLICIES:
                encode = module.encoder(variant, policy)
                for value in decoded:
                    assert outcome(lambda: encode(value)) == \
                        outcome(lambda: module.encode_value(variant, value, policy)), (column.name, policy, value)
                    compared += 1
    assert compared > 5000


def test_passthrough_only_where_values_are_already_bind_values() -> None:
    pg_columns = {c.name: c for c in wide_mapping("aurora-postgresql").tables["app.wide"].columns}
    my_columns = {c.name: c for c in wide_mapping("aurora-mysql").tables["app.wide"].columns}
    assert encode_pg.encoder(pg_columns["id"]) is passthrough
    assert encode_pg.encoder(pg_columns["t"]) is passthrough
    assert encode_pg.encoder(pg_columns["d"]) is not passthrough        # markers
    assert encode_pg.encoder(pg_columns["j"]) is not passthrough        # JsonText
    assert encode_mysql.encoder(my_columns["t"]) is passthrough
    assert encode_mysql.encoder(my_columns["id"]) is not passthrough    # range check


# --------------------------------------------------------------------------- build_batch


def expected(payloads: list[bytes], mapping: TableMapping, module: Any, policy: EncodePolicy) -> tuple[dict, dict]:
    """Rows and dead letters by entry, from the per-value functions alone: every key and column is
    ``encode_value(decode_value(...))``, columns in mapping order, the first failure dead-letters."""
    rows: dict[int, tuple] = {}
    dlq: dict[int, tuple] = {}
    for entry, payload in enumerate(payloads):
        record = parse_record(payload)
        image = record.before if record.op == "d" else record.after
        try:
            keys = []
            for c in mapping.pk_columns:
                if c.source_name not in image:
                    raise DecodeError(f"primary key column {c.source_name} is missing from the record", c.source_name)
                keys.append(decode_value(c.source_type, image[c.source_name], column=c.source_name))
            pk = canonical_pk(keys)
            pk_values = tuple(module.encode_value(c, v, policy) for c, v in zip(mapping.pk_columns, keys))
            if record.op == "d":
                rows[entry] = ("delete", pk, outcome(lambda: pk_values), (), outcome(lambda: ()))
                continue
            names, values = [], []
            for c in mapping.columns:
                if c.name in mapping.pk:
                    value = pk_values[mapping.pk.index(c.name)]
                elif c.source_name not in record.after:
                    continue
                else:
                    value = module.encode_value(c, decode_value(c.source_type, record.after[c.source_name],
                                                                column=c.source_name, warn=lambda w: None), policy)
                names.append(c.name)
                values.append(value)
        except PkError as exc:
            dlq[entry] = ("pk_invalid", str(exc))
            continue
        except (DecodeError, EncodeError) as exc:
            dlq[entry] = (exc.code, str(exc))
            continue
        rows[entry] = ("upsert", pk, outcome(lambda: pk_values), tuple(names), outcome(lambda: tuple(values)))
    return rows, dlq


def wide_records(rng: random.Random, count: int) -> list[bytes]:
    """Distinct keys (no in-batch reduction); typical values with one or two edge values per record,
    NULLs and missing columns."""
    out = []
    for i in range(count):
        op = rng.choice("cud")
        image: dict[str, Any] = {"id": rng.choice([i, i, i, None, "x"]) if rng.random() < 0.05 else i}
        if op != "d":
            edged = set(rng.sample([c[0].name for c in WIDE[1:]], rng.choice([0, 1, 2])))
            for source, _, _ in WIDE[1:]:
                if rng.random() < 0.03:
                    continue
                pool = POOL[source.type]
                image[source.name] = None if rng.random() < 0.05 else \
                    rng.choice(RAW[pool]) if source.name in edged else TYPICAL[pool]
        document = {"type": "full", "op": op, "before": image if op == "d" else None,
                    "after": None if op == "d" else image,
                    "source": {"version": "1.1", "ts_ns": 1_000 + i, "txId": f"t{i}", "schema": "app",
                               "table": "wide"}, "transaction": {"total_records": 1, "record_id": f"r{i}"}}
        out.append(dump_json(document).encode("utf-8"))
    return out


@pytest.mark.parametrize("engine, module", ENGINES)
@pytest.mark.parametrize("policy", [POLICIES[0], POLICIES[2], POLICIES[6]])
def test_build_batch_rows_equal_the_per_value_functions(engine: str, module: Any, policy: EncodePolicy) -> None:
    mappings = wide_mapping(engine)
    mapping = mappings.tables["app.wide"]
    payloads = wide_records(random.Random(f"{engine}{policy}"), 600)
    want_rows, want_dlq = expected(payloads, mapping, module, policy)
    got = build_batch("s0", entries(*payloads), mappings, policy)
    got_rows = {r.entry: (r.op, r.pk, outcome(lambda: r.pk_values), r.columns, outcome(lambda: r.values))
                for r in got.rows}
    assert {d.entry: (d.error_code, d.message) for d in got.dlq_items} == want_dlq
    assert got_rows == want_rows
    assert len(want_rows) > 150 and len({code for code, _ in want_dlq.values()}) >= 3


def test_a_plan_lives_as_long_as_its_mapping_object() -> None:
    mapping = replace(wide_mapping("aurora-postgresql").tables["app.wide"])
    strict, clamp = EncodePolicy(), EncodePolicy(lossy="clamp")
    plan = batch_module._plan(mapping, False, strict)
    assert batch_module._plan(mapping, False, strict) is plan
    assert batch_module._plan(mapping, False, clamp) is not plan
    assert batch_module._plan(mapping, True, strict) is not plan
    assert batch_module._plan(replace(mapping), False, strict) is not plan     # an equal but new mapping
    key = (id(mapping), False, strict)
    assert key in batch_module._PLANS
    del mapping
    gc.collect()
    assert key not in batch_module._PLANS


def test_a_rebuilt_batch_uses_the_refreshed_mapping() -> None:
    """A catalog refresh replaces the mapping: the plan of the old one must not be reused."""
    source = table("app.t", [col("id", "int8", nullable=False), col("v", "numeric")], ("id",))

    def mappings(full_type: str, scale: int) -> MappingSet:
        target = table("app.t", [col("id", "int8", nullable=False, cast_type="bigint"),
                                 col("v", "numeric", full_type=full_type, numeric_precision=10, numeric_scale=scale,
                                     cast_type="numeric")], ("id",))
        return derive_mappings(snapshot("dsql", "aurora-dsql", source), snapshot("target", "aurora-postgresql",
                                                                                 target),
                               MappingConfig(), "aurora-postgresql")

    payload = dump_json({"type": "full", "op": "u", "before": None, "after": {"id": 1, "v": "1.005"},
                         "source": {"ts_ns": 1, "txId": "t", "schema": "app", "table": "t"}}).encode()
    narrow = build_batch("s0", entries(payload), mappings("numeric(10,2)", 2), EncodePolicy())
    assert narrow.dlq_items[0].error_code == "lossy_conversion" and not narrow.rows
    wide = batch_module.rebuild(narrow, mappings("numeric(10,3)", 3), EncodePolicy(), "ignore")
    assert not wide.dlq_items and wide.rows[0].values == (1, Decimal("1.005"))


# --------------------------------------------------------------------------- envelope and key


@pytest.mark.parametrize("payload", ['\ufeff{"type": "fragment", "chunk_id": "c", "index": 0, "data": "x"}',
                                     b'\xef\xbb\xbf{"type": "fragment", "chunk_id": "c", "index": 0, "data": "x"}'])
def test_a_byte_order_mark_is_rejected_as_json_loads_rejects_it(payload: Any) -> None:
    with pytest.raises(json.JSONDecodeError) as reference:
        json.loads("\ufeff{}")
    with pytest.raises(EnvelopeError) as caught:
        parse_record(payload)
    assert str(caught.value) == f"record is not valid JSON: {reference.value}"


def test_buffer_payloads_parse_like_bytes() -> None:
    data = b'{"type": "fragment", "chunk_id": "c", "index": 2, "data": "x"}'
    assert parse_record(bytearray(data)) == parse_record(memoryview(data)) == parse_record(data)
    with pytest.raises(EnvelopeError, match="not UTF-8"):
        parse_record(memoryview(b"\xff"))


def test_a_malformed_version_is_rejected_every_time() -> None:
    document = {"type": "full", "op": "c", "after": {"id": 1},
                "source": {"version": "1.x", "ts_ns": 1, "txId": "t", "schema": "a", "table": "b"}}
    for _ in range(2):                         # the version cache keeps results, never errors
        with pytest.raises(EnvelopeError, match="is not MAJOR.MINOR"):
            parse_record(json.dumps(document))


@pytest.mark.parametrize("value", [0, -1, 2**63, 10**700, True, False, "", "a", "a\x1fb", "\\", "x\x1e", "한글",
                                   Decimal("1.0"), 1.5])
def test_key_columns_skip_the_type_chain_with_the_same_text(value: Any) -> None:
    assert canonical_pk([value]) == _escape(canonical_value(value)) or len(_escape(canonical_value(value))) > 640
    assert canonical_pk([value, value]) == "\x1f".join([_escape(canonical_value(value))] * 2) \
        or canonical_pk([value, value]).startswith("\x1esha256:")
