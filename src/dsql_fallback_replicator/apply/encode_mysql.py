# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Python values to Aurora MySQL bind values (requirement 11; design §6.2).

The session runs with ``time_zone = '+00:00'`` and a strict ``sql_mode`` (11-2), so MySQL
rejects most bad values itself. This module handles what MySQL would change silently or
cannot represent: NaN/Infinity, out-of-range dates, ±infinity timestamps, extra
fractional digits, decimal rounding, integer ranges, BIT widths and YEAR. Those follow
``policy.lossy``; primary key columns always fail.
"""

from __future__ import annotations

import functools
import math
import struct
import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import ROUND_HALF_UP, Context, Decimal, localcontext
from typing import Any, Optional

from ..mapping.conversions import MYSQL_INT_RANGES, mysql_bit_width
from ..mapping.model import ColumnMapping
from ..record.decode import END_OF_DAY, INFINITY, NEG_INFINITY, STR_TYPES, JsonText, Marker
from .encoding import (
    STRICT,
    USE_DEFAULT,
    EncodeError,
    Encoder,
    EncodePolicy,
    LossyConversionError,
    expression_placeholder,
    extra_fraction_error,
    fraction_fits,
    passthrough,
    round_fraction,
    generic_value,
    resolve_lossy,
    total_microseconds,
)

# Decoded numerics have at most 2000 integer and 1000 fraction digits (record/decode.py, the
# Aurora DSQL range); quantizing them to a target scale up to 1000 needs at most 3000.
_WIDE = Context(prec=3100)
DATE_MIN = date(1000, 1, 1)
DATE_MAX = date(9999, 12, 31)
DATETIME_MIN = datetime(1000, 1, 1)
DATETIME_MAX = datetime(9999, 12, 31, 23, 59, 59, 999999)
TIMESTAMP_MIN = datetime(1970, 1, 1, 0, 0, 1)
TIMESTAMP_MAX = datetime(2038, 1, 19, 3, 14, 7, 999999)
# The largest single (FLT_MAX), exactly: MySQL refuses a FLOAT value above it as a double, and
# stores this one. Its rounded decimal 3.402823466e38 lay below it, so the single itself failed.
FLOAT_MAX = float.fromhex("0x1.fffffep+127")
DOUBLE_MAX = 1.7976931348623157e308
_SINGLE = struct.Struct("<f")        # standard size: packing raises beyond a single's range
_TEMPORAL_NOT_NULL = frozenset({"date", "datetime", "timestamp"})


def placeholder(column: ColumnMapping) -> str:
    return expression_placeholder(column, "%s", double_percent=False)


def encode_value(column: ColumnMapping, value: Any, policy: EncodePolicy = STRICT) -> Any:
    if value is None:
        return _null(column, policy)
    kind = column.conversion.kind
    encoder = _ENCODERS.get(kind)
    if encoder is None:
        raise EncodeError(column.name, f"conversion {kind!r} is not supported for aurora-mysql")
    return encoder(column, value, policy)


def encoder(column: ColumnMapping, policy: EncodePolicy = STRICT) -> Encoder:
    """``encode_value`` for one column, with the per-column choices made once.

    The batch builder encodes every value of a column with it. It equals ``encode_value(column,
    value, policy)`` for None and for every value the decoder of ``column.source_type`` yields:
    the common values skip checks that cannot fail for them, the others (and every error, clamp
    and policy decision) go through ``encode_value``.
    """
    generic = functools.partial(encode_value, column, policy=policy)
    kind = column.conversion.kind
    if kind in ("text", "text-cast") and column.source_type in STR_TYPES and _keeps_null(column):
        return passthrough                  # _text returns str values unchanged; NULL stays NULL
    if kind == "int":
        return _int_encoder(column, generic)
    if kind == "bool-int":
        return _bool_encoder(generic)
    if kind == "decimal":
        return _decimal_encoder(column, generic)
    if kind == "datetime":
        return _datetime_encoder(column, generic)
    convert = _ENCODERS.get(kind)
    if convert is None:
        return generic                      # raises for every value but None
    return lambda value: _null(column, policy) if value is None else convert(column, value, policy)


def _keeps_null(column: ColumnMapping) -> bool:
    """NULL is written as NULL; otherwise ``policy.zero_date`` decides (11-7)."""
    target = column.target
    return target.nullable or target.type not in _TEMPORAL_NOT_NULL or column.is_pk


def zero_date(column: ColumnMapping) -> Optional[str]:
    """MySQL's zero date as written to ``column`` (a NOT NULL date or time stamp, not a key) for
    DSQL's NULL under ``policy.zero_date: zero-date``; None for a column that gets NULL as NULL."""
    if _keeps_null(column):
        return None
    return "0000-00-00" if column.target.type == "date" else "0000-00-00 00:00:00"


def _null(column: ColumnMapping, policy: EncodePolicy) -> Any:
    target = column.target
    if _keeps_null(column):
        return None  # a NOT NULL violation is reported by MySQL and dead-lettered (20-12)
    # A zero date that the migration turned into NULL (requirement 11-7, policy.zero_date).
    if policy.zero_date == "zero-date":
        return zero_date(column)
    if policy.zero_date == "default":
        return USE_DEFAULT
    raise LossyConversionError(column.name, f"NULL for NOT NULL {target.full_type} (policy.zero_date: fail)")


# --------------------------------------------------------------------------- numbers


def _int_bounds(column: ColumnMapping) -> tuple[int, int]:
    smin, smax, umax = MYSQL_INT_RANGES[column.target.type]
    return (0, umax) if column.target.unsigned else (smin, smax)


def _check_int(column: ColumnMapping, value: int, policy: EncodePolicy) -> Any:
    low, high = _int_bounds(column)
    if value < low:
        return resolve_lossy(column, policy, f"{value} is below the {column.target.full_type} range", low)
    if value > high:
        return resolve_lossy(column, policy, f"{value} is above the {column.target.full_type} range", high)
    return value


def _require_int(column: ColumnMapping, value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise EncodeError(column.name, f"{type(value).__name__} value for an integer conversion")
    return value


def _bool_int(column: ColumnMapping, value: Any, policy: EncodePolicy) -> int:
    if not isinstance(value, bool):
        raise EncodeError(column.name, f"{type(value).__name__} value for a boolean column")
    return 1 if value else 0


# encoder() has a fast path for the common values of this conversion: change both together.
def _int(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    return _check_int(column, _require_int(column, value), policy)


def _int_encoder(column: ColumnMapping, generic: Encoder) -> Encoder:
    try:
        low, high = _int_bounds(column)
    except KeyError:
        return generic                      # not an integer target: encode_value reports it per value

    def encode(value: Any) -> Any:
        if type(value) is int and low <= value <= high:
            return value
        return generic(value)               # None, bool and other types, out of range

    return encode


def _bool_encoder(generic: Encoder) -> Encoder:
    def encode(value: Any) -> Any:
        if value is True:
            return 1
        if value is False:
            return 0
        return generic(value)

    return encode


def _int_bit(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    number = _require_int(column, value)
    width = mysql_bit_width(column.target)
    high = 2**width - 1
    if number < 0:
        return resolve_lossy(column, policy, f"{number} is negative; {column.target.full_type} holds 0..{high}", 0)
    if number > high:
        return resolve_lossy(column, policy, f"{number} does not fit {column.target.full_type}", high)
    return number


def _int_year(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    number = _require_int(column, value)
    if number == 0 or 1901 <= number <= 2155:
        return number
    return resolve_lossy(column, policy, f"{number} is outside YEAR (1901..2155)", 1901 if number < 1901 else 2155)


def _to_decimal(column: ColumnMapping, value: Any) -> Decimal:
    if isinstance(value, bool):
        raise EncodeError(column.name, "boolean value for a numeric conversion")
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        if math.isnan(value):
            return Decimal("NaN")
        if math.isinf(value):
            return Decimal("Infinity") if value > 0 else Decimal("-Infinity")
        return Decimal(repr(value))
    raise EncodeError(column.name, f"{type(value).__name__} value for a numeric conversion")


# encoder() has a fast path for the common values of this conversion: change both together.
def _decimal(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    number = _to_decimal(column, value)
    target = column.target
    precision = target.numeric_precision or 10
    scale = target.numeric_scale or 0
    with localcontext(_WIDE):
        limit = Decimal(10) ** (precision - scale) - Decimal(1).scaleb(-scale)
        low = Decimal(0) if target.unsigned else -limit
        if number.is_nan():
            return resolve_lossy(column, policy, f"NaN does not fit {target.full_type}")
        if number.is_infinite():
            return resolve_lossy(column, policy, f"{number} does not fit {target.full_type}",
                                 limit if number > 0 else low)
        rounded = number.quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)
        if rounded > limit or rounded < low:
            return resolve_lossy(column, policy, f"{number} is outside {target.full_type}",
                                 limit if rounded > limit else low)
        if rounded != number:
            return resolve_lossy(column, policy, f"{number} has more than {scale} decimal places", rounded)
        return rounded


def _decimal_encoder(column: ColumnMapping, generic: Encoder) -> Encoder:
    """``_decimal`` with the bounds computed once, quantized with ``_WIDE`` directly: a
    ``localcontext`` per value costs more than the check."""
    target = column.target
    precision = target.numeric_precision or 10
    scale = target.numeric_scale or 0
    try:
        with localcontext(_WIDE):
            quantum = Decimal(1).scaleb(-scale)
            limit = Decimal(10) ** (precision - scale) - quantum
            low = Decimal(0) if target.unsigned else -limit
    except (ArithmeticError, TypeError):
        return generic                      # encode_value reports it for each value

    def encode(value: Any) -> Any:
        if type(value) is Decimal and value.is_finite():
            rounded = value.quantize(quantum, ROUND_HALF_UP, _WIDE)
            if rounded == value and low <= rounded <= limit:
                return rounded
        return generic(value)               # None, other types, NaN, ±Infinity, rounding, range

    return encode


def _numeric_int(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    number = _to_decimal(column, value)
    low, high = _int_bounds(column)
    if number.is_nan():
        return resolve_lossy(column, policy, f"NaN does not fit {column.target.full_type}")
    if number.is_infinite():
        return resolve_lossy(column, policy, f"{number} does not fit {column.target.full_type}",
                             high if number > 0 else low)
    with localcontext(_WIDE):
        integral = number.to_integral_value(rounding=ROUND_HALF_UP)
    if integral != number:
        clamped = min(max(int(integral), low), high)
        return resolve_lossy(column, policy, f"{number} is not an integer", clamped)
    return _check_int(column, int(integral), policy)


def _float(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        raise EncodeError(column.name, f"{type(value).__name__} value for a floating-point column")
    if isinstance(value, Decimal) and value.is_nan():
        number = math.nan
    else:
        number = float(value)
    single = column.target.type == "float"
    largest = FLOAT_MAX if single else DOUBLE_MAX
    if math.isnan(number):
        return resolve_lossy(column, policy, f"NaN cannot be stored in {column.target.full_type}")
    if single and column.source_type == "float4" and FLOAT_MAX < abs(number) < math.inf:
        # A DSQL real arrives as the shortest decimal that reads back as it: the largest single's,
        # 3.4028235e+38, is above FLT_MAX as a double. Send the single it denotes; a number
        # beyond a single's range stays out of range.
        number = _single(number)
    if math.isinf(number) or abs(number) > largest:
        return resolve_lossy(column, policy, f"{value} cannot be stored in {column.target.full_type}",
                             largest if number > 0 else -largest)
    return number


def _single(number: float) -> float:
    """The single nearest ``number``, widened back to a double; ``number`` itself when that
    single would be infinite."""
    try:
        return float(_SINGLE.unpack(_SINGLE.pack(number))[0])
    except OverflowError:
        return number


# --------------------------------------------------------------------------- text, bytes, uuid, json


# encoder() has a fast path for the common values of this conversion: change both together.
def _text(column: ColumnMapping, value: Any, policy: EncodePolicy) -> str:
    if isinstance(value, JsonText):
        return value.text
    if not isinstance(value, str):
        raise EncodeError(column.name, f"{type(value).__name__} value for a text conversion")
    return value


def _bytes(column: ColumnMapping, value: Any, policy: EncodePolicy) -> bytes:
    if not isinstance(value, (bytes, bytearray, memoryview)):
        raise EncodeError(column.name, f"{type(value).__name__} value for a binary column")
    return bytes(value)


def _uuid_text(column: ColumnMapping, value: Any, policy: EncodePolicy) -> str:
    if not isinstance(value, uuid.UUID):
        raise EncodeError(column.name, f"{type(value).__name__} value for a uuid conversion")
    return str(value)


def _uuid_bytes(column: ColumnMapping, value: Any, policy: EncodePolicy) -> bytes:
    if not isinstance(value, uuid.UUID):
        raise EncodeError(column.name, f"{type(value).__name__} value for a uuid conversion")
    return value.bytes


def _json(column: ColumnMapping, value: Any, policy: EncodePolicy) -> str:
    if not isinstance(value, JsonText):
        raise EncodeError(column.name, f"{type(value).__name__} value for a json conversion")
    return value.text


# --------------------------------------------------------------------------- dates and times


def _date(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    if value is INFINITY:
        return resolve_lossy(column, policy, "date +infinity cannot be stored in MySQL", DATE_MAX)
    if value is NEG_INFINITY:
        return resolve_lossy(column, policy, "date -infinity cannot be stored in MySQL", DATE_MIN)
    if isinstance(value, datetime) or not isinstance(value, date):
        raise EncodeError(column.name, f"{type(value).__name__} value for a date column")
    if value < DATE_MIN:
        return resolve_lossy(column, policy, f"{value.isoformat()} is before 1000-01-01", DATE_MIN)
    return value


def _time(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    if value is END_OF_DAY:
        return timedelta(hours=24)  # TIME '24:00:00' is inside MySQL's TIME range
    if not isinstance(value, time):
        raise EncodeError(column.name, f"{type(value).__name__} value for a time column")
    naive = value.replace(tzinfo=None)  # timetz arrives in UTC (requirement 1.4)
    if not fraction_fits(naive.microsecond, column.target.datetime_precision):
        return _extra_fraction(column, policy, naive, round_fraction(naive, column.target.datetime_precision))
    return naive


# encoder() has a fast path for the common values of this conversion: change both together.
def _datetime(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    target = column.target
    low, high = (TIMESTAMP_MIN, TIMESTAMP_MAX) if target.type == "timestamp" else (DATETIME_MIN, DATETIME_MAX)
    if value is INFINITY:
        return resolve_lossy(column, policy, "timestamp +infinity cannot be stored in MySQL", high)
    if value is NEG_INFINITY:
        return resolve_lossy(column, policy, "timestamp -infinity cannot be stored in MySQL", low)
    if not isinstance(value, datetime):
        raise EncodeError(column.name, f"{type(value).__name__} value for a datetime column")
    # timestamptz is aware UTC; timestamp is a wall-clock value written as is (11-7).
    naive = value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
    if naive < low:
        return resolve_lossy(column, policy, f"{naive.isoformat()} is before the {target.full_type} range", low)
    if naive > high:
        return resolve_lossy(column, policy, f"{naive.isoformat()} is after the {target.full_type} range", high)
    if not fraction_fits(naive.microsecond, target.datetime_precision):
        rounded = round_fraction(naive, target.datetime_precision)
        return _extra_fraction(column, policy, naive, None if rounded is not None and rounded > high else rounded)
    return naive


def _extra_fraction(column: ColumnMapping, policy: EncodePolicy, value: Any, rounded: Any) -> Any:
    """A value with more fractional digits than the column keeps. ``rounded`` is what the column
    would store, None when rounding leaves the type's range. round and lossy: clamp give the
    rounded value (clamp the value as it is when there is none, which MySQL rounds itself), so
    verify compares what the target holds. lossy: null does not apply: a nullable timestamp
    written as NULL would match in verify (it compares under the same policy) and the loss would
    show only after a rollback. Keys always fail: a rounded key could merge two rows."""
    if not column.is_pk:
        if rounded is not None and policy.fractional_seconds == "round":
            return rounded
        if policy.lossy == "clamp":
            return value if rounded is None else rounded
    raise extra_fraction_error(column, value, rounded)


def _datetime_encoder(column: ColumnMapping, generic: Encoder) -> Encoder:
    target = column.target
    low, high = (TIMESTAMP_MIN, TIMESTAMP_MAX) if target.type == "timestamp" else (DATETIME_MIN, DATETIME_MAX)
    precision = target.datetime_precision
    every_fraction_fits = precision is None or precision == 6

    def encode(value: Any) -> Any:
        if type(value) is datetime:
            naive = value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
            if low <= naive <= high and (every_fraction_fits or fraction_fits(naive.microsecond, precision)):
                return naive
        return generic(value)               # None, markers, other types, out of range, extra digits

    return encode


def _interval_us(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    if not isinstance(value, timedelta):
        raise EncodeError(column.name, f"{type(value).__name__} value for an interval conversion")
    micros = total_microseconds(value)
    if column.target.type == "decimal":
        return _decimal(column, Decimal(micros), policy)
    return _check_int(column, micros, policy)


def _raw(column: ColumnMapping, value: Any, policy: EncodePolicy) -> Any:
    if isinstance(value, Marker):
        raise EncodeError(column.name, f"{value!r} cannot be passed to an expression")
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return generic_value(column, value)


_ENCODERS = {
    "bool-int": _bool_int,
    "int": _int,
    "int-bit": _int_bit,
    "int-year": _int_year,
    "decimal": _decimal,
    "numeric-int": _numeric_int,
    "float": _float,
    "text": _text,
    "text-cast": _text,
    "bytes": _bytes,
    "date": _date,
    "time": _time,
    "datetime": _datetime,
    "interval-us": _interval_us,
    "uuid-text": _uuid_text,
    "uuid-bytes": _uuid_bytes,
    "json": _json,
    "raw": _raw,
}
