# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""DSQL CDC column values to Python values (requirements 10-1, 10-7, 1.4; design §6.1).

The decoder looks only at the DSQL column type (``information_schema.columns.udt_name``
from the DSQL catalog cache). The target type is the encoder's concern.

Strictness: a JSON value of the wrong kind for its column type is a ``DecodeError``
(permanent, the record goes to the dead-letter queue). Nothing is coerced silently.
"""

from __future__ import annotations

import base64
import binascii
import json
import re
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

from .envelope import is_json_int


class DecodeError(ValueError):
    """A column value does not match its DSQL type. Permanent for this record."""

    code = "decode_failed"

    def __init__(self, message: str, column: Optional[str] = None) -> None:
        super().__init__(f"column {column}: {message}" if column else message)
        self.column = column
        self.detail = message


class UnsupportedType(DecodeError):
    """The DSQL type has no decoding rule. Mapping derivation reports it as infeasible."""

    code = "type_unsupported"


@dataclass(frozen=True)
class DecodeWarning:
    column: Optional[str]
    message: str


Warn = Callable[[DecodeWarning], None]


class _Marker:
    """A value with no Python equivalent. Encoders handle each marker per engine."""

    __slots__ = ("name",)

    def __init__(self, name: str) -> None:
        self.name = name

    def __repr__(self) -> str:
        return self.name

    def __reduce__(self) -> str:
        return self.name  # pickles as the module-level singleton


INFINITY = _Marker("INFINITY")          # date/timestamp +infinity
NEG_INFINITY = _Marker("NEG_INFINITY")  # date/timestamp -infinity
END_OF_DAY = _Marker("END_OF_DAY")      # PostgreSQL time '24:00:00'

Marker = _Marker


@dataclass(frozen=True)
class JsonText:
    """Raw JSON text of a json/jsonb column, passed through without parsing."""

    text: str


# --------------------------------------------------------------------------- constants

_EPOCH_DATE_ORDINAL = date(1970, 1, 1).toordinal()
_EPOCH_NAIVE = datetime(1970, 1, 1)
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MIN_DATE_DAYS = date.min.toordinal() - _EPOCH_DATE_ORDINAL   # 0001-01-01
_MAX_DATE_DAYS = date.max.toordinal() - _EPOCH_DATE_ORDINAL   # 9999-12-31
_MICROS_PER_DAY = 86_400_000_000

# timestamp/timestamptz ±infinity, from the CDC record format documentation.
TIMESTAMP_POS_INFINITY = 9223372036825200000
TIMESTAMP_NEG_INFINITY = -9223372036832400000

# date ±infinity: not documented (requirements §4 item 10). PostgreSQL stores dates as int32
# days since 2000-01-01 with INT32_MAX/INT32_MIN for ±infinity; DSQL shifts by the
# 10957-day epoch difference. If that addition wrapped in int32, +infinity would arrive
# as -2147472692, which the sign alone would misread as -infinity.
_PG_EPOCH_SHIFT_DAYS = 10957
DATE_POS_INFINITY = 2**31 - 1 + _PG_EPOCH_SHIFT_DAYS            # 2147494604
DATE_NEG_INFINITY = -(2**31) + _PG_EPOCH_SHIFT_DAYS             # -2147472691
DATE_POS_INFINITY_WRAPPED = DATE_POS_INFINITY - 2**32           # -2147472692
# PostgreSQL's finite date range in days since 1970-01-01 (4714-11-24 BC .. 5874897-12-31).
PG_DATE_MIN_DAYS = -2440588
PG_DATE_MAX_DAYS = 2145042905

_INT_RANGES: dict[str, tuple[int, int]] = {
    "int2": (-(2**15), 2**15 - 1),
    "int4": (-(2**31), 2**31 - 1),
    "int8": (-(2**63), 2**63 - 1),
    "oid": (0, 2**32 - 1),
}
_TEXT_TYPES = frozenset({"text", "varchar", "bpchar", "name", "char"})
_FLOAT_SPECIALS = {"NaN": float("nan"), "Infinity": float("inf"), "-Infinity": float("-inf")}
_NUMERIC_SPECIALS = {"NaN": Decimal("NaN"), "Infinity": Decimal("Infinity"), "-Infinity": Decimal("-Infinity")}
_NUMERIC_LITERAL = re.compile(r"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$")
# Aurora DSQL numeric: precision up to 1000, scale -1000 to 1000 (numeric(1000, -1000) holds 2000
# integer digits, numeric(1000, 1000) 1000 fraction digits).
_NUMERIC_INTEGER_DIGITS = 2000
_NUMERIC_FRACTION_DIGITS = 1000
_UUID_TEXT = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

SUPPORTED_TYPES: frozenset[str] = frozenset(
    {*_INT_RANGES, "float4", "float8", "numeric", "bool", *_TEXT_TYPES, "bytea", "date", "time", "timetz",
     "timestamp", "timestamptz", "interval", "uuid", "json", "jsonb", "oidvector"}
)
# Types whose decoded values are plain Python values, never a marker or JsonText, and the types that
# always decode to str. Encoders compiled for one column use them to skip checks that cannot fail.
PLAIN_TYPES: frozenset[str] = frozenset(
    {*_INT_RANGES, "float4", "float8", "numeric", "bool", *_TEXT_TYPES, "bytea", "interval", "uuid", "oidvector"}
)
STR_TYPES: frozenset[str] = _TEXT_TYPES
_INFINITIES = (float("inf"), float("-inf"))


# --------------------------------------------------------------------------- per-type decoders
#
# ``type(value) is int`` comes before ``is_json_int``: JSON integers are exact ints, and the decoders
# run for every column of every record. Anything else takes the full check and its error.


def _kind(value: Any) -> str:
    return "boolean" if isinstance(value, bool) else type(value).__name__


def _decode_int(type_name: str) -> Callable[[Any, Optional[str], Optional[Warn]], Any]:
    low, high = _INT_RANGES[type_name]

    def decode(value: Any, column: Optional[str], warn: Optional[Warn]) -> int:
        if type(value) is int and low <= value <= high:
            return value
        if not is_json_int(value):
            raise DecodeError(f"{type_name} value has JSON type {_kind(value)}", column)
        if not low <= value <= high:
            raise DecodeError(f"{value} is outside the {type_name} range", column)
        return int(value)

    return decode


def _decode_float(value: Any, column: Optional[str], warn: Optional[Warn]) -> float:
    if isinstance(value, str):
        if value in _FLOAT_SPECIALS:
            return _FLOAT_SPECIALS[value]
        raise DecodeError(f"float string {value!r} is not NaN, Infinity or -Infinity", column)
    if isinstance(value, bool) or not isinstance(value, (int, Decimal)):
        raise DecodeError(f"float value has JSON type {_kind(value)}", column)
    result = float(value)
    if result in _INFINITIES:
        raise DecodeError(f"{value} does not fit a double precision value", column)
    return result


def _decode_numeric(value: Any, column: Optional[str], warn: Optional[Warn]) -> Decimal:
    if not isinstance(value, str):
        raise DecodeError(f"numeric value has JSON type {_kind(value)}, expected string", column)
    if value in _NUMERIC_SPECIALS:
        return _NUMERIC_SPECIALS[value]
    if not _NUMERIC_LITERAL.match(value):
        raise DecodeError(f"numeric string {value!r} is not a decimal number", column)
    try:
        number = Decimal(value)
    except InvalidOperation:  # pragma: no cover - the regex already rejects these
        raise DecodeError(f"numeric string {value!r} is not a decimal number", column) from None
    exponent = number.as_tuple().exponent              # an int: the special values returned above
    if number.adjusted() >= _NUMERIC_INTEGER_DIGITS or (isinstance(exponent, int)
                                                         and exponent < -_NUMERIC_FRACTION_DIGITS):
        # an exponent the regex accepts: beyond this the encoders' decimal arithmetic fails for
        # the whole batch (or int() runs for minutes); DSQL cannot hold such a value
        raise DecodeError(f"numeric string {value[:40]!r} is outside Aurora DSQL's numeric range "
                          f"({_NUMERIC_INTEGER_DIGITS} integer and {_NUMERIC_FRACTION_DIGITS} fraction digits)", column)
    return number


def _decode_bool(value: Any, column: Optional[str], warn: Optional[Warn]) -> bool:
    if not isinstance(value, bool):
        raise DecodeError(f"boolean value has JSON type {_kind(value)}", column)
    return value


def _decode_text(value: Any, column: Optional[str], warn: Optional[Warn]) -> str:
    if not isinstance(value, str):
        raise DecodeError(f"text value has JSON type {_kind(value)}", column)
    return value


def _decode_bytea(value: Any, column: Optional[str], warn: Optional[Warn]) -> bytes:
    if not isinstance(value, str):
        raise DecodeError(f"bytea value has JSON type {_kind(value)}, expected Base64 string", column)
    try:
        return base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError):
        raise DecodeError("bytea value is not valid Base64", column) from None


def _decode_date(value: Any, column: Optional[str], warn: Optional[Warn]) -> Any:
    if type(value) is not int and not is_json_int(value):
        raise DecodeError(f"date value has JSON type {_kind(value)}", column)
    if value in (DATE_POS_INFINITY, DATE_POS_INFINITY_WRAPPED) or value > PG_DATE_MAX_DAYS:
        return INFINITY
    if value == DATE_NEG_INFINITY or value < PG_DATE_MIN_DAYS:
        return NEG_INFINITY
    if not _MIN_DATE_DAYS <= value <= _MAX_DATE_DAYS:
        raise DecodeError(f"date {value} days from 1970-01-01 is outside years 1..9999", column)
    return date.fromordinal(_EPOCH_DATE_ORDINAL + value)


def _time_of_day(micros: int) -> time:
    seconds, us = divmod(micros, 1_000_000)
    minutes, s = divmod(seconds, 60)
    h, m = divmod(minutes, 60)
    return time(h, m, s, us)


def _decode_time(value: Any, column: Optional[str], warn: Optional[Warn]) -> Any:
    if type(value) is not int and not is_json_int(value):
        raise DecodeError(f"time value has JSON type {_kind(value)}", column)
    if value == _MICROS_PER_DAY:
        return END_OF_DAY
    if not 0 <= value < _MICROS_PER_DAY:
        raise DecodeError(f"time {value} µs is outside one day", column)
    return _time_of_day(value)


def _decode_timetz(value: Any, column: Optional[str], warn: Optional[Warn]) -> time:
    if type(value) is not int and not is_json_int(value):
        raise DecodeError(f"timetz value has JSON type {_kind(value)}", column)
    if not 0 <= value < _MICROS_PER_DAY:
        raise DecodeError(f"timetz {value} µs is outside one day", column)
    return _time_of_day(value).replace(tzinfo=timezone.utc)


def _decode_timestamp(aware: bool) -> Callable[[Any, Optional[str], Optional[Warn]], Any]:
    epoch = _EPOCH_UTC if aware else _EPOCH_NAIVE
    label = "timestamptz" if aware else "timestamp"

    def decode(value: Any, column: Optional[str], warn: Optional[Warn]) -> Any:
        if type(value) is not int and not is_json_int(value):
            raise DecodeError(f"{label} value has JSON type {_kind(value)}", column)
        if value == TIMESTAMP_POS_INFINITY:
            return INFINITY
        if value == TIMESTAMP_NEG_INFINITY:
            return NEG_INFINITY
        try:
            return epoch + timedelta(0, 0, value)   # microseconds; positional is the cheaper call
        except OverflowError:
            raise DecodeError(f"{label} {value} µs is outside years 1..9999", column) from None

    return decode


def _decode_interval(value: Any, column: Optional[str], warn: Optional[Warn]) -> timedelta:
    if type(value) is not int and not is_json_int(value):
        raise DecodeError(f"interval value has JSON type {_kind(value)}", column)
    try:
        return timedelta(0, 0, value)
    except OverflowError:  # pragma: no cover - int64 µs always fits a timedelta
        raise DecodeError(f"interval {value} µs does not fit", column) from None


def _decode_uuid(value: Any, column: Optional[str], warn: Optional[Warn]) -> uuid.UUID:
    if not isinstance(value, str) or not _UUID_TEXT.match(value):
        raise DecodeError(f"uuid value {value!r} is not in 8-4-4-4-12 form", column)
    return uuid.UUID(value)


def _decode_json(value: Any, column: Optional[str], warn: Optional[Warn]) -> JsonText:
    if isinstance(value, str):
        return JsonText(value)
    # The CDC type table lists only json as a JSON string. If jsonb (or a future version)
    # sends the parsed value instead, keep it, as JSON text (requirement 10-7).
    if warn is not None:
        warn(DecodeWarning(column, "json/jsonb value arrived as a JSON value, not a JSON string; re-serialized"))
    return JsonText(dump_json(value))


def _decode_oidvector(value: Any, column: Optional[str], warn: Optional[Warn]) -> tuple[Any, ...]:
    if not isinstance(value, list):
        raise DecodeError(f"oidvector value has JSON type {_kind(value)}", column)
    return tuple(value)


_DECODERS: dict[str, Callable[[Any, Optional[str], Optional[Warn]], Any]] = {
    **{name: _decode_int(name) for name in _INT_RANGES},
    "float4": _decode_float,
    "float8": _decode_float,
    "numeric": _decode_numeric,
    "bool": _decode_bool,
    **{name: _decode_text for name in _TEXT_TYPES},
    "bytea": _decode_bytea,
    "date": _decode_date,
    "time": _decode_time,
    "timetz": _decode_timetz,
    "timestamp": _decode_timestamp(aware=False),
    "timestamptz": _decode_timestamp(aware=True),
    "interval": _decode_interval,
    "uuid": _decode_uuid,
    "json": _decode_json,
    "jsonb": _decode_json,
    "oidvector": _decode_oidvector,
}
assert frozenset(_DECODERS) == SUPPORTED_TYPES


# --------------------------------------------------------------------------- public API


def decode_value(type_name: str, value: Any, *, column: Optional[str] = None, warn: Optional[Warn] = None) -> Any:
    """Decode one JSON value of DSQL type ``type_name`` (a ``udt_name``)."""
    decoder = _DECODERS.get(type_name)
    if decoder is None:
        raise UnsupportedType(f"DSQL type {type_name!r} has no decoding rule", column)
    if value is None:
        # NULL, or an interval whose total overflows 64-bit µs (requirement 1.4).
        return None
    return decoder(value, column, warn)


Decoder = Callable[[Any, Optional[str], Optional[Warn]], Any]


def decoder(type_name: str) -> Optional[Decoder]:
    """The decoding function of one DSQL type, called as ``decode(value, column, warn)``.

    For callers that decode every value of one column (the batch builder): the type is looked up
    once. It does not handle None; ``decode_value`` returns None for it. None when the type has no
    rule: ``decode_value`` raises ``UnsupportedType`` for every value of such a column, NULL too.
    """
    return _DECODERS.get(type_name)


@dataclass(frozen=True)
class DecodedImage:
    values: dict[str, Any]
    unknown_columns: tuple[str, ...]   # in the record but not in the DSQL catalog cache


def decode_image(image: Mapping[str, Any], column_types: Mapping[str, str], *,
                 warn: Optional[Warn] = None) -> DecodedImage:
    """Decode a before/after image with the column types from the DSQL catalog cache.

    Columns the cache does not know are reported, not guessed: the caller asks for a
    catalog refresh (design §5.3).
    """
    values: dict[str, Any] = {}
    unknown: list[str] = []
    for name, raw in image.items():
        type_name = column_types.get(name)
        if type_name is None:
            unknown.append(name)
            continue
        values[name] = decode_value(type_name, raw, column=name, warn=warn)
    return DecodedImage(values=values, unknown_columns=tuple(unknown))


def dump_json(value: Any) -> str:
    """Compact JSON text that keeps Decimal numbers exactly as parsed."""
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise DecodeError(f"JSON number {value} is not finite")
        return str(value)
    if isinstance(value, float):
        return json.dumps(value, allow_nan=False)
    if isinstance(value, list):
        return "[" + ",".join(dump_json(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{" + ",".join(f"{json.dumps(str(k), ensure_ascii=False)}:{dump_json(v)}" for k, v in value.items()) + "}"
    raise DecodeError(f"cannot serialize {type(value).__name__} as JSON")
