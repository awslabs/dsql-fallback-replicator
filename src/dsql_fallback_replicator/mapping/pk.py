# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Canonical primary key serialization (requirement 5-2-3; design §6.3).

The watermark table keys every row by ``(table_key, pk)`` where ``pk`` is the text built
here. Two rules matter for correctness:

- Equal values must give equal keys, whatever their representation (``Decimal('1.0')``
  and ``1``; upper- and lower-case UUID text; the same instant in two time zones).
  Otherwise one row gets two watermarks and last-writer-wins stops working.
- Different values must give different keys. Column values are escaped so that the
  column separator cannot appear inside a value.

Input values are DSQL-side values (decoder output). A key read from the target (snapshot,
verify) must first be converted back to the DSQL-side representation.
"""

from __future__ import annotations

import hashlib
import math
import uuid
from collections.abc import Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import Context, Decimal, localcontext
from typing import Any

from ..record.decode import END_OF_DAY, INFINITY, NEG_INFINITY

_EXACT = Context(prec=2100)

SEPARATOR = "\x1f"        # between columns
HASH_PREFIX = "\x1esha256:"
MAX_CHARS = 640           # MySQL watermark.pk VARCHAR(640) (design §2.3)
MAX_UTF8_BYTES = 2048     # PostgreSQL btree entry limit (~2704 bytes) minus table_key


class PkError(ValueError):
    """A primary key value cannot be serialized (NULL, or an unsupported type)."""


def _escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\x1f", "\\u001f").replace("\x1e", "\\u001e")


def _decimal(value: Decimal) -> str:
    if value.is_nan():
        return "NaN"
    if value.is_infinite():
        return "Infinity" if value > 0 else "-Infinity"
    if value == 0:
        return "0"
    # normalize() rounds to the context precision (28 digits by default), which would merge
    # distinct keys. DSQL numeric has up to 1000 digits.
    with localcontext(_EXACT):
        return format(value.normalize(), "f")


def _datetime(value: datetime) -> str:
    if value.tzinfo is None:
        return value.strftime("%Y-%m-%dT%H:%M:%S.%f")
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _time(value: time) -> str:
    text = value.replace(tzinfo=None).strftime("%H:%M:%S.%f")
    if value.tzinfo is None:
        return text
    offset = value.utcoffset()
    if offset:  # the decoder always yields UTC; normalize anything else the same way
        moment = datetime.combine(date(2000, 1, 1), value.replace(tzinfo=None)) - offset
        text = moment.strftime("%H:%M:%S.%f")
    return text + "Z"


def canonical_value(value: Any) -> str:
    """One column value as canonical text (not yet escaped)."""
    if value is None:
        raise PkError("primary key column is NULL")
    if value is INFINITY:
        return "infinity"
    if value is NEG_INFINITY:
        return "-infinity"
    if value is END_OF_DAY:
        return "24:00:00"
    if isinstance(value, bool):  # before int: bool is an int subclass
        return "t" if value else "f"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, Decimal):
        return _decimal(value)
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return "0" if value == 0 else repr(value)
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, datetime):  # before date: datetime is a date subclass
        return _datetime(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, time):
        return _time(value)
    if isinstance(value, timedelta):
        return str((value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds)
    raise PkError(f"primary key value of type {type(value).__name__} is not supported")


def canonical_pk(values: Sequence[Any]) -> str:
    """The watermark key for one row: target PK columns in target PK order."""
    if not values:
        raise PkError("primary key has no columns")
    if len(values) == 1:
        text = _part(values[0])
    else:
        text = SEPARATOR.join([_part(v) for v in values])
    if len(text) > MAX_CHARS or len(text.encode("utf-8")) > MAX_UTF8_BYTES:
        return HASH_PREFIX + hashlib.sha256(text.encode("utf-8")).hexdigest()
    return text


def _part(value: Any) -> str:
    """One column of the key, canonical and escaped. Built for every record: int and str keys,
    the common ones, skip the type chain of ``canonical_value`` (an int has nothing to escape)."""
    kind = type(value)
    if kind is int:
        return str(value)
    if kind is str:
        return _escape(value)
    return _escape(canonical_value(value))


def display_pk(key: str) -> str:
    """Operator-facing form of a key: visible separators instead of control characters."""
    return key.replace(SEPARATOR, " | ").replace("\x1e", "#")
