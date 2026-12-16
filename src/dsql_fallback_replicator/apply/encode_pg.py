# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Python values to Aurora PostgreSQL bind values (requirement 10; design §6.2).

Every placeholder carries a cast to the target column type without its type modifier
(``%s::character varying``, ``%s::bpchar``; never ``::character``, which is char(1)). The server
then reads each bound value as the column's type, and assignment to the column still enforces
length limits. Values that the server
would change silently (numeric scale, fractional seconds, numeric to integer) are
checked here and rejected: PostgreSQL targets always use the ``fail`` policy.
"""

from __future__ import annotations

import functools
import math
import uuid
from datetime import datetime, time
from decimal import Context, Decimal, localcontext
from typing import Any

from ..mapping.model import ColumnMapping
from ..record.decode import END_OF_DAY, INFINITY, NEG_INFINITY, PLAIN_TYPES, JsonText, Marker
from .encoding import (
    EncodeError,
    Encoder,
    LossyConversionError,
    expression_placeholder,
    STRICT,
    EncodePolicy,
    extra_fraction_error,
    fraction_fits,
    passthrough,
    round_fraction,
    generic_value,
)

# Decoded numerics have at most 2000 integer and 1000 fraction digits (record/decode.py, the
# Aurora DSQL range); quantizing them to a target scale up to 1000 needs at most 3000.
_WIDE = Context(prec=3100)


def placeholder(column: ColumnMapping) -> str:
    target = column.target
    cast = target.cast_type or target.full_type
    return expression_placeholder(column, f"%s::{cast}", double_percent=True)


def encode_value(column: ColumnMapping, value: Any, policy: EncodePolicy = STRICT) -> Any:
    if value is None:
        return None
    kind = column.conversion.kind
    encoder = _ENCODERS.get(kind)
    if encoder is None:
        raise EncodeError(column.name, f"conversion {kind!r} is not supported for aurora-postgresql")
    if kind == "temporal":
        return _temporal(column, value, policy)
    return encoder(column, value)


def encoder(column: ColumnMapping, policy: EncodePolicy = STRICT) -> Encoder:
    """``encode_value`` for one column, with the per-column choices made once.

    The batch builder encodes every value of a column with it. It equals ``encode_value(column,
    value, policy)`` for None and for every value the decoder of ``column.source_type`` yields:
    the common values skip checks that cannot fail for them, the others (and every error) go
    through the same functions as ``encode_value``.
    """
    kind = column.conversion.kind
    if kind == "same" and column.source_type in PLAIN_TYPES:
        return passthrough                  # _same only rewrites markers and JsonText
    if kind == "temporal" and column.target.datetime_precision in (None, 6):
        return _markers_only(column)        # every fraction fits; only markers change
    if kind == "numeric" and column.target.numeric_scale is not None:
        return _numeric_encoder(column, policy)
    convert = _ENCODERS.get(kind)
    if convert is None:
        return functools.partial(encode_value, column, policy=policy)   # raises for every value but None
    if kind == "temporal":
        return lambda value: None if value is None else _temporal(column, value, policy)
    return lambda value: None if value is None else convert(column, value)


def _markers_only(column: ColumnMapping) -> Encoder:
    def encode(value: Any) -> Any:
        return _marker(column, value) if isinstance(value, Marker) else value

    return encode


def _numeric_encoder(column: ColumnMapping, policy: EncodePolicy) -> Encoder:
    """``_numeric`` with the scale's quantum computed once, quantized by ``_WIDE`` directly: a
    ``localcontext`` per value costs more than the check."""
    scale = column.target.numeric_scale
    generic = functools.partial(encode_value, column, policy=policy)
    try:
        with localcontext(_WIDE):
            quantum = Decimal(1).scaleb(-scale)   # type: ignore[operator]
    except (ArithmeticError, TypeError):
        return generic                      # encode_value reports it for each value

    def encode(value: Any) -> Any:
        if type(value) is Decimal and (not value.is_finite() or value == _WIDE.quantize(value, quantum)):
            return value
        return generic(value)               # None, other types, more decimal places than the scale

    return encode


def _marker(column: ColumnMapping, value: Marker) -> str:
    if value is INFINITY:
        return "infinity"
    if value is NEG_INFINITY:
        return "-infinity"
    if value is END_OF_DAY:
        return "24:00:00"
    raise EncodeError(column.name, f"unknown marker {value!r}")  # pragma: no cover


# encoder() has a fast path for the common values of this conversion: change both together.
def _same(column: ColumnMapping, value: Any) -> Any:
    if isinstance(value, Marker):
        return _marker(column, value)
    if isinstance(value, JsonText):
        return value.text
    return value


# encoder() has a fast path for the common values of this conversion: change both together.
def _temporal(column: ColumnMapping, value: Any, policy: EncodePolicy = STRICT) -> Any:
    if isinstance(value, Marker):
        return _marker(column, value)
    if isinstance(value, (datetime, time)) and not fraction_fits(value.microsecond, column.target.datetime_precision):
        rounded = round_fraction(value, column.target.datetime_precision)
        if rounded is not None and policy.fractional_seconds == "round" and not column.is_pk:
            return rounded          # what PostgreSQL itself stores; verify compares this value
        raise extra_fraction_error(column, value, rounded)
    return value


def _to_decimal(column: ColumnMapping, value: Any) -> Decimal:
    if isinstance(value, bool):
        raise EncodeError(column.name, "boolean value for a numeric column")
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
    raise EncodeError(column.name, f"{type(value).__name__} value for a numeric column")


# encoder() has a fast path for the common values of this conversion: change both together.
def _numeric(column: ColumnMapping, value: Any) -> Decimal:
    number = _to_decimal(column, value)
    scale = column.target.numeric_scale
    if scale is not None and number.is_finite():
        with localcontext(_WIDE):
            if number != number.quantize(Decimal(1).scaleb(-scale)):
                raise LossyConversionError(column.name, f"{number} has more than {scale} decimal places "
                                                        f"({column.target.full_type})")
    return number


def _numeric_int(column: ColumnMapping, value: Any) -> int:
    number = _to_decimal(column, value)
    if not number.is_finite() or number != number.to_integral_value():
        raise LossyConversionError(column.name, f"{number} is not an integer")
    return int(number)


def _float(column: ColumnMapping, value: Any) -> float:
    if isinstance(value, bool):
        raise EncodeError(column.name, "boolean value for a floating-point column")
    if isinstance(value, (int, float, Decimal)):
        return float(value)
    raise EncodeError(column.name, f"{type(value).__name__} value for a floating-point column")


def _text(column: ColumnMapping, value: Any) -> str:
    if isinstance(value, JsonText):
        return value.text
    if isinstance(value, uuid.UUID):
        return str(value)
    if not isinstance(value, str):
        raise EncodeError(column.name, f"{type(value).__name__} value for a text conversion")
    return value


def _raw(column: ColumnMapping, value: Any) -> Any:
    return generic_value(column, value)


_ENCODERS = {
    "same": _same,
    "temporal": _temporal,
    "numeric": _numeric,
    "numeric-int": _numeric_int,
    "float": _float,
    "text": _text,
    "text-cast": _text,
    "json": _text,
    "uuid-text": _text,
    "raw": _raw,
}
