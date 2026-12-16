# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Shared encoder types (design §6.2)."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Literal, Optional

from ..record.decode import JsonText, Marker
from ..mapping.model import ColumnMapping

LossyPolicy = Literal["fail", "null", "clamp"]
ZeroDatePolicy = Literal["fail", "zero-date", "default"]
FractionalPolicy = Literal["fail", "round"]


class EncodeError(ValueError):
    """The decoded value does not fit the chosen conversion (catalog drift). Permanent."""

    code = "encode_failed"

    def __init__(self, column: str, message: str) -> None:
        super().__init__(f"column {column}: {message}")
        self.column = column
        self.detail = message


class LossyConversionError(EncodeError):
    """The target type cannot hold the value exactly and the policy is ``fail`` (11-1). Permanent."""

    code = "lossy_conversion"


class _UseDefault:
    __slots__ = ()

    def __repr__(self) -> str:
        return "USE_DEFAULT"


# MySQL policy.zero_date = default: the SQL builder writes DEFAULT instead of a placeholder.
USE_DEFAULT = _UseDefault()


@dataclass(frozen=True)
class EncodePolicy:
    lossy: LossyPolicy = "fail"
    zero_date: ZeroDatePolicy = "fail"
    fractional_seconds: FractionalPolicy = "fail"

    @classmethod
    def of(cls, policy: Any) -> "EncodePolicy":
        """From the configuration's ``policy`` section."""
        return cls(lossy=policy.lossy, zero_date=policy.zero_date, fractional_seconds=policy.fractional_seconds)


STRICT = EncodePolicy()

Encoder = Callable[[Any], Any]


def passthrough(value: Any) -> Any:
    """The encoder of a column whose decoded values are already its bind values.

    ``encode_pg.encoder`` and ``encode_mysql.encoder`` return this function itself, so a caller can
    skip the call by identity (``encoder is passthrough``).
    """
    return value


_NO_CLAMP = object()


def resolve_lossy(column: ColumnMapping, policy: EncodePolicy, reason: str, clamped: Any = _NO_CLAMP) -> Any:
    """Apply ``policy.lossy`` to a value the target cannot hold exactly.

    Primary key columns always fail: a clamped or nulled key would merge distinct rows.
    """
    mode = "fail" if column.is_pk else policy.lossy
    if mode == "null" and column.target.nullable:
        return None
    if mode == "clamp" and clamped is not _NO_CLAMP:
        return clamped
    raise LossyConversionError(column.name, reason)


def extra_fraction_error(column: ColumnMapping, value: Any, rounded: Any) -> LossyConversionError:
    """A timestamp or time with more fractional digits than the target column keeps, under
    ``policy.fractional_seconds: fail``. The reason names the way out, because the usual cause is
    DSQL ``now()`` (6 digits) in a column declared without them: the policy for a value that has
    a rounded form, the column type for a key (keys never round) or a value whose rounding
    leaves the type's range (``rounded`` is None)."""
    hint = ("policy.fractional_seconds: round stores it rounded" if rounded is not None and not column.is_pk
            else "declare the target column with more fractional digits")
    return LossyConversionError(column.name, f"{value.isoformat()} has more fractional digits than "
                                             f"{column.target.full_type}; {hint}")


def round_fraction(value: Any, precision: Optional[int]) -> Any:
    """``value`` (datetime or time) rounded half up to ``precision`` fractional digits, as MySQL
    and PostgreSQL round on assignment; None when the carry leaves the type's range."""
    digits = 6 if precision is None else precision
    step = 10 ** (6 - digits)
    remainder = value.microsecond % step
    if remainder == 0:
        return value
    carry = timedelta(microseconds=step) if remainder * 2 >= step else timedelta(0)
    try:
        if isinstance(value, datetime):
            return value.replace(microsecond=value.microsecond - remainder) + carry
        moment = datetime.combine(date(2000, 1, 1), value.replace(microsecond=value.microsecond - remainder,
                                                                  tzinfo=None)) + carry
    except OverflowError:
        return None
    if moment.date() != date(2000, 1, 1):
        return None                      # 23:59:59.5 would become 24:00:00
    return moment.time().replace(tzinfo=value.tzinfo)


def fraction_fits(microsecond: int, precision: Optional[int]) -> bool:
    digits = 6 if precision is None else precision
    return microsecond % (10 ** (6 - digits)) == 0


def total_microseconds(value: timedelta) -> int:
    return (value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds


def generic_value(column: ColumnMapping, value: Any) -> Any:
    """Bind form for a custom expression with no built-in conversion ("raw")."""
    if isinstance(value, Marker):
        raise EncodeError(column.name, f"{value!r} has no generic form; handle it in the expression's source type")
    if isinstance(value, JsonText):
        return value.text
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, timedelta):
        return total_microseconds(value)
    return value


def expression_placeholder(column: ColumnMapping, placeholder: str, *, double_percent: bool) -> str:
    """Wrap a placeholder in the configured expression. ``double_percent``: the statement goes through
    ``numbered`` (PostgreSQL), which reads ``%%`` as ``%``. MySQL Connector/Python replaces ``%s`` and
    leaves ``%%`` as it is, so there a literal % stays single (and ``%s`` is refused at mapping time)."""
    if column.sql_expr is None:
        return placeholder
    text = column.sql_expr.replace("%", "%%") if double_percent else column.sql_expr
    return text.replace("{value}", placeholder)
