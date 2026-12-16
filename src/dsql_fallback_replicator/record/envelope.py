# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Aurora DSQL CDC envelope parsing (requirements 4-1, 4-7, 4-9; design §3.2).

One Kinesis record carries one JSON document of ``type`` ``full``, ``chunked`` or
``fragment``. This module turns the bytes into typed objects and validates the envelope.
It does not interpret column values; that needs the DSQL catalog (``record/decode.py``).

Rules taken from the CDC record format documentation:

- ``source.ts_ns`` is the transaction commit time and the only ordering key (LWW).
  The top-level ``ts_ns``/``ts_ms`` is when the CDC system processed the record.
- ``transaction`` (``total_records``, ``record_id``) appears from envelope 1.1 on
  ``full`` and ``chunked`` records only. Streams created before 2026-10-01 keep the
  original format, so it may be missing.
- A minor version bump only adds fields or enum values: unknown fields are ignored.
  An unknown major version is rejected.
- ``fragment`` records carry only ``chunk_id``, ``index`` and ``data``.

Errors raised here are permanent for that record: the caller sends it to the
dead-letter queue with the raw text preserved (requirement 8-4).
"""

from __future__ import annotations

import functools
import json
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Literal, Optional, TypeGuard, Union

SUPPORTED_MAJOR_VERSION = 1

RecordType = Literal["full", "chunked", "fragment"]
Op = Literal["c", "u", "d"]
_OPS: frozenset[str] = frozenset({"c", "u", "d"})


class EnvelopeError(ValueError):
    """The record is not a valid CDC envelope. Permanent for this record."""

    code = "envelope_invalid"


class UnsupportedEnvelopeVersion(EnvelopeError):
    """``source.version`` has a major version this replicator does not understand (4-7)."""

    code = "envelope_version_unsupported"


class UnknownRecordType(EnvelopeError):
    """``type`` or ``op`` carries a value added by a newer envelope minor version."""

    code = "envelope_enum_unknown"


@dataclass(frozen=True)
class Source:
    version: str            # "" when the record has no source.version
    major: int
    minor: int
    ts_ns: int              # transaction commit time, ns since epoch (UTC)
    ts_ms: Optional[int]
    tx_id: str
    schema: str
    table: str
    db: Optional[str]
    cluster: Optional[str]

    @property
    def table_key(self) -> str:
        return f"{self.schema}.{self.table}"


@dataclass(frozen=True)
class TransactionInfo:
    total_records: int
    record_id: str


@dataclass(frozen=True)
class ChunkRef:
    """Reassembly metadata for one image of a ``chunked`` main record."""

    chunk_id: str
    total_fragments: int
    crc32c: int             # CRC32C of the reassembled image text (sent as a decimal string)


@dataclass(frozen=True)
class ChangeRecord:
    """A ``full`` or ``chunked`` main record: one changed row of one transaction."""

    type: Literal["full", "chunked"]
    op: Op
    before: Optional[dict[str, Any]]
    after: Optional[dict[str, Any]]
    source: Source
    transaction: Optional[TransactionInfo]
    processed_ts_ns: Optional[int]
    chunked_before: Optional[ChunkRef] = None
    chunked_after: Optional[ChunkRef] = None

    @property
    def ts_ns(self) -> int:
        """The LWW ordering key: commit time, never the processing time."""
        return self.source.ts_ns

    @property
    def is_complete(self) -> bool:
        """True when no image is waiting for fragments."""
        return self.chunked_before is None and self.chunked_after is None

    @property
    def chunk_refs(self) -> tuple[tuple[Literal["before", "after"], ChunkRef], ...]:
        refs: list[tuple[Literal["before", "after"], ChunkRef]] = []
        if self.chunked_before is not None:
            refs.append(("before", self.chunked_before))
        if self.chunked_after is not None:
            refs.append(("after", self.chunked_after))
        return tuple(refs)


@dataclass(frozen=True)
class Fragment:
    chunk_id: str
    index: int
    data: str


Record = Union[ChangeRecord, Fragment]


def parse_record(payload: Union[bytes, str]) -> Record:
    """Parse one Kinesis ``Data`` blob."""
    document = _load_json(payload)
    if not isinstance(document, dict):
        raise EnvelopeError("record is not a JSON object")
    record_type = _required(document, "type", str, "type")
    if record_type == "fragment":
        return _parse_fragment(document)
    if record_type in ("full", "chunked"):
        return _parse_change(document, record_type)
    raise UnknownRecordType(f"unknown record type {record_type!r}")


def _parse_fragment(document: dict[str, Any]) -> Fragment:
    chunk_id = _required(document, "chunk_id", str, "chunk_id")
    if not chunk_id:
        raise EnvelopeError("fragment chunk_id is empty")
    index = _required_int(document, "index", "index")
    if index < 0:
        raise EnvelopeError(f"fragment index {index} is negative")
    data = _required(document, "data", str, "data")
    return Fragment(chunk_id=chunk_id, index=index, data=data)


def _parse_change(document: dict[str, Any], record_type: Literal["full", "chunked"]) -> ChangeRecord:
    source = _parse_source(_required(document, "source", dict, "source"))
    op = _required(document, "op", str, "op")
    if op not in _OPS:
        raise UnknownRecordType(f"unknown op {op!r}")
    before = _optional_image(document, "before")
    after = _optional_image(document, "after")

    chunked_before: Optional[ChunkRef] = None
    chunked_after: Optional[ChunkRef] = None
    if record_type == "chunked":
        chunked = _required(document, "chunked", dict, "chunked")
        chunked_before = _optional_chunk_ref(chunked, "before")
        chunked_after = _optional_chunk_ref(chunked, "after")
        if chunked_before is None and chunked_after is None:
            raise EnvelopeError("chunked record references no image")
        if chunked_before is not None and before is not None:
            raise EnvelopeError("chunked record has both an inline and a chunked before image")
        if chunked_after is not None and after is not None:
            raise EnvelopeError("chunked record has both an inline and a chunked after image")
        if chunked_before is not None and chunked_after is not None \
                and chunked_before.chunk_id == chunked_after.chunk_id:
            raise EnvelopeError("chunked before and after images share one chunk_id")

    has_after = after is not None or chunked_after is not None
    if op in ("c", "u") and not has_after:
        raise EnvelopeError(f"op {op!r} record has no after image")
    if op == "d" and has_after:
        raise EnvelopeError("delete record has an after image")
    # A delete with a null before image comes from a table without a primary key. It is a
    # valid envelope; the batch builder sends it to the dead-letter queue (4-8).

    return ChangeRecord(
        type=record_type,
        op=op,  # type: ignore[arg-type]  # checked against _OPS above
        before=before,
        after=after,
        source=source,
        transaction=_parse_transaction(document.get("transaction")),
        processed_ts_ns=_optional_int(document, "ts_ns", "ts_ns"),
        chunked_before=chunked_before,
        chunked_after=chunked_after,
    )


def _parse_source(source: dict[str, Any]) -> Source:
    version = source.get("version")
    if version is None:
        # Streams created before 2026-10-01 use the original envelope format. Treat a record
        # without a version as the original major version rather than rejecting the stream.
        version_text, major, minor = "", SUPPORTED_MAJOR_VERSION, 0
    else:
        if not isinstance(version, str):
            raise EnvelopeError("source.version is not a string")
        version_text = version
        major, minor = _parse_version_cached(version) if len(version) <= 16 else _parse_version(version)
    if major != SUPPORTED_MAJOR_VERSION:
        raise UnsupportedEnvelopeVersion(
            f"source.version {version_text!r} has major version {major}; "
            f"this replicator understands major version {SUPPORTED_MAJOR_VERSION}"
        )
    ts_ns = _required_int(source, "ts_ns", "source.ts_ns")
    tx_id = _required(source, "txId", str, "source.txId")
    if not tx_id:
        raise EnvelopeError("source.txId is empty")
    schema = _required(source, "schema", str, "source.schema")
    table = _required(source, "table", str, "source.table")
    if not schema or not table:
        raise EnvelopeError("source.schema or source.table is empty")
    return Source(
        version=version_text,
        major=major,
        minor=minor,
        ts_ns=ts_ns,
        ts_ms=_optional_int(source, "ts_ms", "source.ts_ms"),
        tx_id=tx_id,
        schema=schema,
        table=table,
        db=_optional_str(source, "db", "source.db"),
        cluster=_optional_str(source, "cluster", "source.cluster"),
    )


def _parse_version(version: str) -> tuple[int, int]:
    parts = version.split(".")
    try:
        major = int(parts[0])
        minor = int(parts[1]) if len(parts) > 1 and parts[1] != "" else 0
    except ValueError:
        raise EnvelopeError(f"source.version {version!r} is not MAJOR.MINOR") from None
    if major < 0 or minor < 0 or not parts[0].isdigit():
        raise EnvelopeError(f"source.version {version!r} is not MAJOR.MINOR")
    return major, minor


# A stream carries one or two versions; errors are not cached. Only short strings: a forged record
# with a long version must not keep it in memory after its batch is gone.
_parse_version_cached = functools.lru_cache(maxsize=64)(_parse_version)


def _parse_transaction(value: Any) -> Optional[TransactionInfo]:
    if value is None:
        return None  # envelope before 1.1 (requirement 4-9)
    if not isinstance(value, dict):
        raise EnvelopeError("transaction is not an object")
    total = _required_int(value, "total_records", "transaction.total_records")
    if total < 1:
        raise EnvelopeError(f"transaction.total_records {total} is not positive")
    record_id = _required(value, "record_id", str, "transaction.record_id")
    if not record_id:
        raise EnvelopeError("transaction.record_id is empty")
    return TransactionInfo(total_records=total, record_id=record_id)


def _optional_image(document: dict[str, Any], name: str) -> Optional[dict[str, Any]]:
    value = document.get(name)
    if value is None:
        return None
    if not isinstance(value, dict):
        raise EnvelopeError(f"{name} image is not an object")
    return value


# A DSQL row is at most 2 MiB; its JSON image (escaped text, hex bytea) is a few times that. Larger
# claims are not DSQL's: they would only make the replicator hold a forged image in memory.
MAX_FRAGMENTS = 4096
MAX_IMAGE_BYTES = 64 * 1024 * 1024


def _optional_chunk_ref(chunked: dict[str, Any], image: str) -> Optional[ChunkRef]:
    value = chunked.get(image)
    if value is None:
        return None
    if not isinstance(value, dict):
        raise EnvelopeError(f"chunked.{image} is not an object")
    chunk_id = _required(value, "chunk_id", str, f"chunked.{image}.chunk_id")
    if not chunk_id:
        raise EnvelopeError(f"chunked.{image}.chunk_id is empty")
    total = _required_int(value, "total_fragments", f"chunked.{image}.total_fragments")
    if total < 1:
        raise EnvelopeError(f"chunked.{image}.total_fragments {total} is not positive")
    if total > MAX_FRAGMENTS:
        raise EnvelopeError(f"chunked.{image}.total_fragments {total} is above {MAX_FRAGMENTS}: no DSQL row "
                            "(2 MiB at most) needs that many")
    crc_text = _required(value, "crc32c", str, f"chunked.{image}.crc32c")
    if not crc_text.isdigit() or int(crc_text) > 0xFFFFFFFF:
        raise EnvelopeError(f"chunked.{image}.crc32c {crc_text!r} is not an unsigned 32-bit decimal")
    return ChunkRef(chunk_id=chunk_id, total_fragments=total, crc32c=int(crc_text))


# --------------------------------------------------------------------------- JSON helpers


def _reject_constant(name: str) -> Any:
    # DSQL writes NaN and Infinity as strings. A bare NaN token is not JSON.
    raise EnvelopeError(f"record contains the non-JSON token {name}")


def _load_json(payload: Union[bytes, str]) -> Any:
    if type(payload) is bytes:
        text = _utf8(payload)               # exact bytes skip the buffer-type check
    elif isinstance(payload, (bytes, bytearray, memoryview)):
        text = _utf8(bytes(payload))
    else:
        text = payload
    try:
        return _parse_json(text)
    except EnvelopeError:
        raise
    except (ValueError, RecursionError) as exc:
        raise EnvelopeError(f"record is not valid JSON: {exc}") from None


def _utf8(data: bytes) -> str:
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise EnvelopeError(f"record is not UTF-8: {exc}") from None


# Decimal keeps the exact digits of JSON numbers with a fraction or exponent; the decoder decides
# the Python type from the DSQL column type. json.loads would build this decoder for every record.
_JSON = json.JSONDecoder(parse_float=Decimal, parse_constant=_reject_constant)


def _parse_json(text: Any) -> Any:
    if type(text) is str and not text.startswith("\ufeff"):
        return _JSON.decode(text)
    # json.loads raises the same errors for a byte order mark and for what is not text.
    return json.loads(text, parse_float=Decimal, parse_constant=_reject_constant)


# The helpers below run for every field of every record. ``type(value) is kind`` is the common
# case and skips the full check; anything else takes the full check and its error.


def is_json_int(value: Any) -> TypeGuard[int]:
    """A JSON integer. ``bool`` is a subclass of ``int`` in Python and is excluded."""
    return type(value) is int or (isinstance(value, int) and not isinstance(value, bool))


def _required(document: dict[str, Any], key: str, kind: type, label: str) -> Any:
    value = document.get(key)
    if type(value) is kind:
        return value
    if value is None:
        raise EnvelopeError(f"{label} is missing")
    if not isinstance(value, kind) or (kind is int and isinstance(value, bool)):
        raise EnvelopeError(f"{label} has type {type(value).__name__}, expected {kind.__name__}")
    return value


def _required_int(document: dict[str, Any], key: str, label: str) -> int:
    value = document.get(key)
    if type(value) is int:
        return value
    if value is None:
        raise EnvelopeError(f"{label} is missing")
    if not is_json_int(value):
        raise EnvelopeError(f"{label} is not an integer")
    return int(value)


def _optional_int(document: dict[str, Any], key: str, label: str) -> Optional[int]:
    value = document.get(key)
    if value is None or type(value) is int:
        return value
    if not is_json_int(value):
        raise EnvelopeError(f"{label} is not an integer")
    return int(value)


def _optional_str(document: dict[str, Any], key: str, label: str) -> Optional[str]:
    value = document.get(key)
    if value is None or type(value) is str:
        return value
    if not isinstance(value, str):
        raise EnvelopeError(f"{label} is not a string")
    return value
