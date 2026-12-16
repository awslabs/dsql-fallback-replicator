# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""CDC envelope parsing (task 3.1). Fixtures are the examples from the CDC record format documentation."""

from __future__ import annotations

import json
from decimal import Decimal

import pytest

from dsql_fallback_replicator.record.envelope import (
    ChangeRecord,
    EnvelopeError,
    Fragment,
    UnknownRecordType,
    UnsupportedEnvelopeVersion,
    parse_record,
)

INSERT = """{
    "type": "full", "op": "c", "before": null,
    "after": {"order_id": 1001, "item_id": 42, "quantity": 5, "price": "29.99"},
    "source": {"version": "1.1", "ts_ms": 1705318200000, "ts_ns": 1705318200000000000,
               "txId": "exampletxid000000000000001", "schema": "public", "table": "order_items",
               "db": "postgres", "cluster": "exampleclusterid0123456789"},
    "ts_ms": 1705318200125, "ts_ns": 1705318200125483291,
    "transaction": {"total_records": 1, "record_id": "8f14e45fceea167a5a36dedd4bea2543"}
}"""

UPDATE = """{
    "type": "full", "op": "u", "before": null,
    "after": {"order_id": 1001, "item_id": 42, "quantity": 10, "price": "29.99"},
    "source": {"version": "1.1", "ts_ms": 1705318300000, "ts_ns": 1705318300000000000,
               "txId": "exampletxid000000000000002", "schema": "public", "table": "order_items",
               "db": "postgres", "cluster": "exampleclusterid0123456789"},
    "ts_ms": 1705318300125, "ts_ns": 1705318300125483291,
    "transaction": {"total_records": 1, "record_id": "c9f0f895fb98ab9159f51fd0297e236d"}
}"""

DELETE = """{
    "type": "full", "op": "d", "before": {"order_id": 1001, "item_id": 42}, "after": null,
    "source": {"version": "1.1", "ts_ms": 1705318400000, "ts_ns": 1705318400000000000,
               "txId": "xyzabc123def456ghi789jklmno", "schema": "public", "table": "order_items",
               "db": "postgres", "cluster": "exampleclusterid0123456789"},
    "ts_ms": 1705318400125, "ts_ns": 1705318400125483291,
    "transaction": {"total_records": 1, "record_id": "45c48cce2e2d7fbdea1afc51c7c6ad26"}
}"""

CHUNKED = """{
    "type": "chunked", "op": "c", "before": null, "after": null,
    "source": {"version": "1.1", "ts_ms": 1705318200000, "ts_ns": 1705318200000000000,
               "txId": "exampletxid000000000000001", "schema": "public", "table": "order_items",
               "db": "postgres", "cluster": "cluster-id"},
    "chunked": {"after": {"chunk_id": "chunk-id", "total_fragments": 3, "crc32c": "2073618257"}},
    "ts_ms": 1705318200125, "ts_ns": 1705318200125483291,
    "transaction": {"total_records": 1, "record_id": "8f14e45fceea167a5a36dedd4bea2543"}
}"""

FRAGMENT = '{"type": "fragment", "chunk_id": "chunk-id", "index": 0, "data": "partial-JSON-text"}'


def doc(text: str) -> dict:
    return json.loads(text)


def encode(document: dict) -> bytes:
    return json.dumps(document).encode("utf-8")


def test_insert_example() -> None:
    record = parse_record(INSERT.encode("utf-8"))
    assert isinstance(record, ChangeRecord)
    assert (record.type, record.op, record.before) == ("full", "c", None)
    assert record.after == {"order_id": 1001, "item_id": 42, "quantity": 5, "price": "29.99"}
    assert record.source.table_key == "public.order_items"
    assert (record.source.major, record.source.minor, record.source.version) == (1, 1, "1.1")
    assert record.source.tx_id == "exampletxid000000000000001"
    assert record.transaction is not None and record.transaction.total_records == 1
    assert record.is_complete and record.chunk_refs == ()


def test_lww_key_is_the_commit_time_not_the_processing_time() -> None:
    record = parse_record(INSERT)
    assert isinstance(record, ChangeRecord)
    assert record.ts_ns == 1705318200000000000
    assert record.processed_ts_ns == 1705318200125483291


def test_update_and_delete_examples() -> None:
    update = parse_record(UPDATE)
    delete = parse_record(DELETE)
    assert isinstance(update, ChangeRecord) and update.op == "u" and update.after["quantity"] == 10
    assert isinstance(delete, ChangeRecord) and delete.op == "d"
    assert delete.before == {"order_id": 1001, "item_id": 42} and delete.after is None


def test_chunked_main_record() -> None:
    record = parse_record(CHUNKED)
    assert isinstance(record, ChangeRecord)
    assert record.type == "chunked" and not record.is_complete
    assert record.chunked_before is None
    ref = record.chunked_after
    assert ref is not None and (ref.chunk_id, ref.total_fragments, ref.crc32c) == ("chunk-id", 3, 2073618257)
    assert [image for image, _ in record.chunk_refs] == ["after"]


def test_chunked_update_with_both_images() -> None:
    document = doc(CHUNKED)
    document["op"] = "d"
    document["chunked"] = {"before": {"chunk_id": "b", "total_fragments": 2, "crc32c": "1"}}
    record = parse_record(encode(document))
    assert isinstance(record, ChangeRecord) and record.chunked_before is not None and record.chunked_after is None


def test_fragment_example() -> None:
    assert parse_record(FRAGMENT) == Fragment(chunk_id="chunk-id", index=0, data="partial-JSON-text")


def test_record_without_transaction_is_accepted() -> None:
    """Streams created before 2026-10-01 may omit the transaction object (requirement 4-9)."""
    document = doc(INSERT)
    del document["transaction"]
    document["source"]["version"] = "1.0"
    record = parse_record(encode(document))
    assert isinstance(record, ChangeRecord) and record.transaction is None


def test_record_without_version_is_treated_as_the_original_format() -> None:
    document = doc(INSERT)
    del document["source"]["version"]
    del document["transaction"]
    record = parse_record(encode(document))
    assert isinstance(record, ChangeRecord)
    assert (record.source.major, record.source.minor, record.source.version) == (1, 0, "")


def test_newer_minor_version_and_unknown_fields_are_ignored() -> None:
    document = doc(INSERT)
    document["source"]["version"] = "1.7"
    document["source"]["new_field"] = {"x": 1}
    document["future"] = [1, 2, 3]
    record = parse_record(encode(document))
    assert isinstance(record, ChangeRecord) and record.source.minor == 7


@pytest.mark.parametrize("version", ["2.0", "0.9", "3"])
def test_unknown_major_version_is_rejected(version: str) -> None:
    document = doc(INSERT)
    document["source"]["version"] = version
    with pytest.raises(UnsupportedEnvelopeVersion):
        parse_record(encode(document))


@pytest.mark.parametrize("version", ["one", "", "1.x", "-1.0"])
def test_malformed_version(version: str) -> None:
    document = doc(INSERT)
    document["source"]["version"] = version
    with pytest.raises(EnvelopeError):
        parse_record(encode(document))


def test_unknown_type_and_op_are_reported_as_unknown_enum_values() -> None:
    document = doc(INSERT)
    document["type"] = "heartbeat"
    with pytest.raises(UnknownRecordType):
        parse_record(encode(document))
    document = doc(INSERT)
    document["op"] = "t"
    with pytest.raises(UnknownRecordType):
        parse_record(encode(document))


def test_numbers_with_fractions_keep_their_digits() -> None:
    document = doc(INSERT)
    document["after"]["ratio"] = 0.1
    record = parse_record(json.dumps(document).replace("0.1", "0.10000000000000000001"))
    assert isinstance(record, ChangeRecord)
    assert record.after["ratio"] == Decimal("0.10000000000000000001")


def test_delete_without_before_is_a_valid_envelope() -> None:
    """A table without a primary key; the batch builder dead-letters it (4-8)."""
    document = doc(DELETE)
    document["before"] = None
    record = parse_record(encode(document))
    assert isinstance(record, ChangeRecord) and record.before is None


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d.pop("source"),
        lambda d: d["source"].pop("ts_ns"),
        lambda d: d["source"].__setitem__("ts_ns", "1705318200000000000"),
        lambda d: d["source"].__setitem__("ts_ns", True),
        lambda d: d["source"].__setitem__("ts_ns", 1.5),
        lambda d: d["source"].pop("txId"),
        lambda d: d["source"].__setitem__("txId", ""),
        lambda d: d["source"].pop("table"),
        lambda d: d.__setitem__("after", None),
        lambda d: d.__setitem__("after", [1, 2]),
        lambda d: d.__setitem__("transaction", {"total_records": 0, "record_id": "x"}),
        lambda d: d.__setitem__("transaction", {"total_records": 1}),
        lambda d: d.__setitem__("transaction", "x"),
    ],
)
def test_invalid_change_records(mutate) -> None:
    document = doc(INSERT)
    mutate(document)
    with pytest.raises(EnvelopeError):
        parse_record(encode(document))


def test_delete_with_after_image_is_invalid() -> None:
    document = doc(DELETE)
    document["after"] = {"order_id": 1}
    with pytest.raises(EnvelopeError):
        parse_record(encode(document))


@pytest.mark.parametrize(
    "chunked",
    [
        {},
        {"after": {"chunk_id": "", "total_fragments": 1, "crc32c": "1"}},
        {"after": {"chunk_id": "c", "total_fragments": 0, "crc32c": "1"}},
        {"after": {"chunk_id": "c", "total_fragments": 1, "crc32c": 1}},
        {"after": {"chunk_id": "c", "total_fragments": 1, "crc32c": "-1"}},
        {"after": {"chunk_id": "c", "total_fragments": 1, "crc32c": "4294967296"}},
    ],
)
def test_invalid_chunk_references(chunked: dict) -> None:
    document = doc(CHUNKED)
    document["chunked"] = chunked
    with pytest.raises(EnvelopeError):
        parse_record(encode(document))


def test_chunked_image_also_inline_is_invalid() -> None:
    document = doc(CHUNKED)
    document["after"] = {"order_id": 1}
    with pytest.raises(EnvelopeError):
        parse_record(encode(document))


@pytest.mark.parametrize(
    "payload",
    [
        b"\xff\xfe",
        b"not json",
        b"[1, 2]",
        b'{"type": "full"',
        b'{"op": "c"}',
        b'{"type": "fragment", "chunk_id": "c", "index": -1, "data": "x"}',
        b'{"type": "fragment", "chunk_id": "c", "index": 0}',
        b'{"type": "fragment", "chunk_id": "c", "index": 0, "data": 5}',
        b'{"type": "full", "op": "c", "after": {"x": NaN}, "source": {}}',
    ],
)
def test_malformed_payloads(payload: bytes) -> None:
    with pytest.raises(EnvelopeError):
        parse_record(payload)
