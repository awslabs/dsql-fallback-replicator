# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read target rows and compare them with what replication would write
(requirements 12-6-1, 13-2, 13-4, 13-7; design §8, §12).

``canonical`` turns a target value, either one read back from the target or one the encoder
produced for it, into a plain comparable form, so the comparison follows the column's type:
numbers by value, JSON by value with sorted keys, times in UTC, ``CHAR`` without trailing
blanks, ``SET`` labels as a set, ``REAL``/``FLOAT`` at single precision. ``read_by_key`` reads a
MySQL ``FLOAT`` value column as a ``DOUBLE``, because its text form drops digits the comparison
needs (key columns are read as they are: the mapping refuses a MySQL ``FLOAT`` primary key).
It also gives a MySQL zero date in a NOT NULL column as the text replication writes for it: the
driver returns None for it, as for every date Python cannot hold.

``decoded_key`` turns a primary key read from the target back into the DSQL-side values that
the watermark key is built from. It is checked by encoding the result again: when that does not
give back exactly what the target holds, the key cannot be trusted and the caller stops, because
a wrong watermark key would let a delete bypass last-writer-wins (12-6-1-1).
"""

from __future__ import annotations

import json
import math
import re
import struct
import uuid
from collections.abc import Callable, Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import Context, Decimal, localcontext
from typing import Any, Optional, overload

from ..apply import encode_mysql, encode_pg
from ..apply.encoding import USE_DEFAULT, EncodeError, EncodePolicy
from ..errors import ReplicatorError
from ..mapping.model import ColumnMapping, TableMapping
from ..record.decode import END_OF_DAY, INFINITY, NEG_INFINITY, JsonText, Marker
from .db import TargetDb, row_bytes, statement_chunks

_EXACT = Context(prec=2100)
SKIP = object()     # a value that cannot be compared (an encoder placeholder such as DEFAULT)
NOT_COMPARED_KINDS = frozenset({"text-cast", "raw"})
_SINGLE = frozenset({"float4", "float"})
_FIXED_CHAR = frozenset({"bpchar", "char"})
_INT_TYPES = frozenset({"int2", "int4", "int8", "oid"})
_TEXT_TYPES = frozenset({"text", "varchar", "bpchar", "name", "char"})


class KeyRoundTripError(ReplicatorError):
    """A target primary key does not map back to one DSQL key."""


# --------------------------------------------------------------------------- comparison


def compared(column: ColumnMapping) -> bool:
    """Columns compared by verify. Text the server parses (inet, arrays) and expressions are not."""
    return column.conversion.kind not in NOT_COMPARED_KINDS and column.sql_expr is None


def _number(value: Decimal) -> str:
    if value.is_nan():
        return "NaN"
    if value.is_infinite():
        return "Infinity" if value > 0 else "-Infinity"
    if value == 0:
        return "0"
    with localcontext(_EXACT):
        return format(value.normalize(), "f")


def _micros(value: Any) -> int:
    if isinstance(value, timedelta):
        return (value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds
    offset = value.utcoffset() if value.tzinfo is not None else None
    micros = ((value.hour * 60 + value.minute) * 60 + value.second) * 1_000_000 + value.microsecond
    if offset:
        micros = (micros - _micros(offset)) % 86_400_000_000
    return micros


def _json(value: Any) -> str:
    if isinstance(value, JsonText):
        value = value.text
    if isinstance(value, (bytes, bytearray)):
        value = bytes(value).decode("utf-8")
    if isinstance(value, str):
        value = json.loads(value, parse_float=Decimal, parse_int=Decimal)
    return _json_value(value)


def _json_value(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float, Decimal)):
        return _number(Decimal(repr(value)) if isinstance(value, float) else Decimal(value))
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, list):
        return "[" + ",".join(_json_value(v) for v in value) + "]"
    if isinstance(value, dict):
        return "{" + ",".join(f"{json.dumps(str(k), ensure_ascii=False)}:{_json_value(v)}"
                              for k, v in sorted(value.items())) + "}"
    raise ValueError(f"unexpected JSON value {type(value).__name__}")


# canonicalizer() and _sameness() make the same decisions once per column: change them together.
def canonical(value: Any, column: ColumnMapping) -> Any:
    target = column.target
    kind, ttype = column.conversion.kind, target.type
    if value is None:
        return None
    if value is USE_DEFAULT:
        return SKIP
    if isinstance(value, Marker):
        return {INFINITY: "infinity", NEG_INFINITY: "-infinity", END_OF_DAY: "24:00:00"}[value]
    if kind == "json" or ttype in ("json", "jsonb"):
        try:
            return _json(value)
        except (ValueError, TypeError):
            return value if isinstance(value, str) else repr(value)
    if ttype == "set" or isinstance(value, (set, frozenset)):
        labels = value if isinstance(value, (set, frozenset)) else [v for v in str(value).split(",") if v != ""]
        return ",".join(sorted(labels))
    if isinstance(value, bool):
        return "t" if value else "f"
    if isinstance(value, float) or (ttype in ("float4", "float8", "float", "double")
                                    and isinstance(value, (int, Decimal))):
        number = float(value)
        if math.isnan(number):
            return "NaN"
        if math.isinf(number):
            return "Infinity" if number > 0 else "-Infinity"
        if ttype in _SINGLE:
            number = struct.unpack("f", struct.pack("f", number))[0]
        return repr(number)
    if isinstance(value, (int, Decimal)):
        return _number(Decimal(value))
    if isinstance(value, str):
        if value in ("infinity", "-infinity", "24:00:00") and ttype in (
                "date", "timestamp", "timestamptz", "time", "datetime"):
            return value
        return value.rstrip(" ") if ttype in _FIXED_CHAR else value
    if isinstance(value, (bytes, bytearray, memoryview)):
        data = bytes(value)
        if ttype == "binary" and target.char_max_length:
            data = data.ljust(target.char_max_length, b"\0")
        return data.hex()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, datetime):
        moment = value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
        return moment.isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (time, timedelta)):
        return str(_micros(value))
    return str(value)


def differing_columns(expected: Sequence[Any], actual: Sequence[Any], columns: Sequence[ColumnMapping]) -> list[str]:
    differ = []
    for want, got, column in zip(expected, actual, columns):
        a, b = canonical(want, column), canonical(got, column)
        if a is SKIP or b is SKIP:
            continue
        if a != b:
            differ.append(column.name)
    return differ


def shown(value: Any, column: ColumnMapping) -> str:
    """``repr`` of a value for ``verify --show-values``. A float in a single-precision column
    is shown as the shortest number with the same single, the value the comparison uses: a MySQL
    FLOAT read as a DOUBLE is 0.3333333432674408, which would look unlike an equal 0.33333334."""
    if type(value) is float and column.target.type in _SINGLE and math.isfinite(value):
        try:
            stored = struct.unpack("f", struct.pack("f", value))[0]
            if math.isfinite(stored):           # not beyond a single's range
                for digits in range(1, 10):
                    text = f"{stored:.{digits}g}"
                    if struct.unpack("f", struct.pack("f", float(text)))[0] == stored:
                        return repr(float(text))
        except OverflowError:
            pass
    return repr(value)


# --------------------------------------------------------------------------- compiled comparison
#
# verify compares every column of every row of every table: ``canonical``'s chain of isinstance
# checks, twice per value, took about a third of its CPU. ``canonicalizer`` makes the column's
# choices once and picks the branch by exact type; ``Comparer`` does not compute canonical forms
# for equal values of a type where equal means indistinguishable, within bounds where
# ``canonical`` cannot raise for them. Both give exactly what ``canonical`` and
# ``differing_columns`` give, errors too (tests/unit/test_verify_equivalence.py).

_FLOAT_TYPES = frozenset({"float4", "float8", "float", "double"})
_INT_TEXT = 10 ** 2100      # below this, an int's canonical form is str(): _number does not round it
# Exact types whose equal values no function can tell apart, so ``canonical`` gives them equal
# forms in every column, and raises for none of them (not float: 0.0 == -0.0; not Decimal:
# 1.0 == 1.00; not datetime: one instant in two time zones; int, str and bytes have bounds below).
_IDENTICAL_IF_EQUAL = frozenset({type(None), bool, date, timedelta, uuid.UUID})
# JSON text ``canonical`` cannot raise for: fewer brackets than can reach Python's recursion
# limit (two frames per level), and no number whose normalize() overflows the context's Emax
# (999,999): that needs an exponent of six or more digits, or about 900,000 digits of coefficient.
_JSON_BRACKETS = 250
_JSON_LONG = 500_000
_JSON_BIG_EXPONENT = re.compile(r"[eE][+-]?\d{6}")
# Native struct.pack("f") does not raise (it gives inf above float32's range); kept below the
# range so the fast path never depends on that.
_FLOAT32_SAFE = 3e38


def _whole_column(column: ColumnMapping) -> bool:
    """Columns whose every value takes ``canonical`` itself: JSON and SET parse their values."""
    return column.conversion.kind == "json" or column.target.type in ("json", "jsonb", "set")


# canonical() decides the same per value: change both together.
def canonicalizer(column: ColumnMapping) -> Callable[[Any], Any]:
    """``canonical(value, column)`` for one column, with the per-column choices made once."""
    if _whole_column(column):
        return lambda value: canonical(value, column)
    target = column.target
    ttype = target.type
    single = ttype in _SINGLE
    pad = target.char_max_length if ttype == "binary" and target.char_max_length else 0

    def as_float(value: Any) -> str:
        number = float(value)
        if math.isnan(number):
            return "NaN"
        if math.isinf(number):
            return "Infinity" if number > 0 else "-Infinity"
        if single:
            number = struct.unpack("f", struct.pack("f", number))[0]
        return repr(number)

    def as_hex(value: Any) -> str:
        data = bytes(value)
        return (data.ljust(pad, b"\0") if pad else data).hex()

    floats = ttype in _FLOAT_TYPES
    handlers: dict[type, Callable[[Any], Any]] = {
        type(None): lambda value: None,
        bool: lambda value: "t" if value else "f",
        int: as_float if floats else _int_text,
        Decimal: as_float if floats else _number,
        float: as_float,
        str: (lambda value: value.rstrip(" ")) if ttype in _FIXED_CHAR else (lambda value: value),
        bytes: as_hex,
        bytearray: as_hex,
        memoryview: as_hex,
        uuid.UUID: str,
        datetime: _moment,
        date: date.isoformat,
        time: _micros_text,
        timedelta: _micros_text,
    }
    handler_of = handlers.get

    def canon(value: Any) -> Any:
        handler = handler_of(type(value))
        return canonical(value, column) if handler is None else handler(value)   # markers, subclasses

    return canon


def _int_text(value: int) -> str:
    return str(value) if -_INT_TEXT < value < _INT_TEXT else _number(Decimal(value))


def _moment(value: datetime) -> str:
    moment = value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
    return moment.isoformat(timespec="microseconds")


def _micros_text(value: Any) -> str:
    return str(_micros(value))


def _sameness(column: ColumnMapping) -> Callable[[Any, Any], bool]:
    """``True`` when ``differing_columns`` would not name ``column`` for this pair of values."""
    canon = canonicalizer(column)
    ttype = column.target.type
    json_text = column.conversion.kind == "json" or ttype in ("json", "jsonb")
    floats, single = ttype in _FLOAT_TYPES, ttype in _SINGLE
    identical = _IDENTICAL_IF_EQUAL if json_text else _IDENTICAL_IF_EQUAL | {str, bytes}
    # canonical() raises for no int below these: float() overflows near 2**1024, and an int of
    # more than 4,300 digits has no str() (the float4 bound is just conservative).
    int_bound = 2**100 if single else 2**1000 if floats else _INT_TEXT
    float_bound = _FLOAT32_SAFE if single else math.inf
    # A Decimal's canonical form is then _number of its value (normalized, exact): equal values,
    # equal forms. In a float column it goes through float(), where 0 and -0 differ.
    decimal_by_value = not _whole_column(column) and not floats
    emax = _EXACT.Emax          # normalize() overflows above it; rounding to prec adds at most 1

    def same(want: Any, got: Any) -> bool:
        kind = type(want)
        if kind is type(got):
            if kind in identical:
                if want == got:
                    return True
            elif kind is int:
                if want == got and -int_bound < want < int_bound:
                    return True
            elif kind is float:
                if want == got and want != 0.0 and -float_bound < want < float_bound:   # the same bits
                    return True
            elif kind is datetime or kind is time:
                # One tzinfo: == compares the fields (not fold), so nothing else is left. UTC or none:
                # astimezone cannot overflow.
                zone = want.tzinfo
                if (zone is None or zone is timezone.utc) and got.tzinfo is zone and want.fold == got.fold \
                        and want == got:
                    return True
            elif kind is Decimal and decimal_by_value:
                # is_finite first: == raises for a signaling NaN
                if want.is_finite() and got.is_finite() and want == got and want.adjusted() < emax:
                    return True
            elif kind is str:       # JSON text
                if want == got and len(want) < _JSON_LONG \
                        and want.count("[") + want.count("{") < _JSON_BRACKETS \
                        and _JSON_BIG_EXPONENT.search(want) is None:
                    return True
        a, b = canon(want), canon(got)
        return a is SKIP or b is SKIP or a == b

    return same


class Comparer:
    """``differing_columns(expected, actual, columns)`` for one list of columns, compiled once."""

    def __init__(self, columns: Sequence[ColumnMapping]) -> None:
        self._checks = [(c.name, _sameness(c)) for c in columns]

    def differing(self, expected: Sequence[Any], actual: Sequence[Any]) -> list[str]:
        return [name for (name, same), want, got in zip(self._checks, expected, actual) if not same(want, got)]


def key_canonicalizer(pk: Sequence[ColumnMapping]) -> Callable[[Sequence[Any]], tuple[Any, ...]]:
    """``canonical_key(values, pk)`` for one primary key, compiled once."""
    canons = [canonicalizer(c) for c in pk]
    return lambda values: tuple([canon(v) for canon, v in zip(canons, values)])


# --------------------------------------------------------------------------- keys back to DSQL values


def decoded_value(value: Any, column: ColumnMapping) -> Any:
    """One target primary key value as the decoder would have produced it from the CDC record."""
    st, tt = column.source_type, column.target.type
    if value is None:
        raise KeyRoundTripError(f"primary key column {column.name} is NULL on the target")
    if isinstance(value, Marker):
        return value
    if st in _INT_TYPES:
        if isinstance(value, bool):
            raise KeyRoundTripError(f"{column.name}: boolean value for an integer key")
        number = Decimal(value) if not isinstance(value, int) else value
        if isinstance(number, Decimal):
            if number != number.to_integral_value():
                raise KeyRoundTripError(f"{column.name}: {number} is not an integer")
            return int(number)
        return number
    if st == "numeric":
        return value if isinstance(value, Decimal) else Decimal(value)
    if st in _TEXT_TYPES:
        if tt in _FIXED_CHAR and st != "bpchar":
            # A fixed-length target drops trailing blanks that a DSQL text key may have had.
            raise KeyRoundTripError(f"{column.name}: DSQL {st} key stored in a fixed-length {tt} column")
        text = value if isinstance(value, str) else str(value)
        return text.rstrip(" ") if st == "bpchar" else text
    if st == "bool":
        if isinstance(value, bool):
            return value
        if value in (0, 1):
            return bool(value)
        raise KeyRoundTripError(f"{column.name}: {value!r} is not a boolean")
    if st == "uuid":
        if isinstance(value, uuid.UUID):
            return value
        if isinstance(value, (bytes, bytearray, memoryview)):
            return uuid.UUID(bytes=bytes(value))
        return uuid.UUID(str(value))
    if st == "bytea":
        return bytes(value)
    if st in ("float4", "float8"):
        return float(value)
    if st == "date":
        if isinstance(value, datetime) or not isinstance(value, date):
            raise KeyRoundTripError(f"{column.name}: {value!r} is not a date")
        return value
    if st == "timestamp":
        if not isinstance(value, datetime):
            raise KeyRoundTripError(f"{column.name}: {value!r} is not a timestamp")
        return value.replace(tzinfo=None) if value.tzinfo is None else value.astimezone(timezone.utc).replace(tzinfo=None)
    if st == "timestamptz":
        if not isinstance(value, datetime):
            raise KeyRoundTripError(f"{column.name}: {value!r} is not a timestamp")
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if st in ("time", "timetz"):
        micros = _micros(value)
        if micros == 86_400_000_000 and st == "time":
            return END_OF_DAY
        if not 0 <= micros < 86_400_000_000:
            raise KeyRoundTripError(f"{column.name}: {value!r} is outside one day")
        seconds, us = divmod(micros, 1_000_000)
        result = time(seconds // 3600, seconds // 60 % 60, seconds % 60, us)
        return result.replace(tzinfo=timezone.utc) if st == "timetz" else result
    raise KeyRoundTripError(f"{column.name}: DSQL {st} keys are not supported by snapshot and verify")


def encode(column: ColumnMapping, value: Any, engine: str, policy: EncodePolicy = EncodePolicy()) -> Any:
    if engine == "aurora-mysql":
        return encode_mysql.encode_value(column, value, policy)
    return encode_pg.encode_value(column, value, policy)


# key_decoder() is this function compiled for one table: change both together.
def decoded_key(values: Sequence[Any], mapping: TableMapping, engine: str) -> list[Any]:
    """The DSQL-side key of a target row, checked by encoding it again."""
    result = []
    for value, column in zip(values, mapping.pk_columns):
        decoded = decoded_value(value, column)
        try:
            again = encode(column, decoded, engine)
        except EncodeError as exc:
            raise KeyRoundTripError(f"{column.name}: {exc}") from None
        if canonical(again, column) != canonical(value, column):
            raise KeyRoundTripError(f"{column.name}: target value {value!r} does not map back to one DSQL value")
        result.append(decoded)
    return result


def key_decoder(mapping: TableMapping, engine: str) -> Callable[[Sequence[Any]], list[Any]]:
    """``decoded_key(values, mapping, engine)`` for every key of a table, the key columns'
    canonical forms compiled once (verify's reverse pass decodes every target key)."""
    checks = [(column, canonicalizer(column)) for column in mapping.pk_columns]

    def decode_key(values: Sequence[Any]) -> list[Any]:
        result = []
        for value, (column, canon) in zip(values, checks):
            decoded = decoded_value(value, column)
            try:
                again = encode(column, decoded, engine)
            except EncodeError as exc:
                raise KeyRoundTripError(f"{column.name}: {exc}") from None
            if canon(again) != canon(value):
                raise KeyRoundTripError(f"{column.name}: target value {value!r} does not map back to one DSQL value")
            result.append(decoded)
        return result

    return decode_key


# --------------------------------------------------------------------------- reads


def _ident(db: TargetDb, name: str) -> str:
    return db.dialect.ident(name)


def _table(db: TargetDb, mapping: TableMapping) -> str:
    return f"{_ident(db, mapping.target_schema)}.{_ident(db, mapping.target_table)}"


def _placeholder(db: TargetDb, column: ColumnMapping) -> str:
    if db.dialect.is_mysql:
        return "%s"
    return f"%s::{column.target.cast_type or column.target.full_type}"


def _select(db: TargetDb, column: ColumnMapping) -> str:
    name = _ident(db, column.name)
    if db.dialect.is_mysql:
        # A FLOAT as a DOUBLE: its six-digit text is another single, and verify would call the row
        # different (0.33333334 came back as 0.333333).
        return db.dialect.stored_value(name, column.target.type)
    if column.target.type in ("json", "jsonb"):
        return f"{name}::text"     # psycopg would parse JSON into floats and lose digits
    if column.target.type == "interval":
        # As the CDC record counts it (a month is 30.4375 days), like the DSQL side: an interval the
        # target holds exactly ('1 mon', copied before the cut over) equals what replication writes.
        from ..source.dsql_rows import select_expression

        return f"({select_expression(column.target)})::bigint"
    return name


def install_loaders(db: TargetDb) -> None:
    """PostgreSQL targets can hold ``infinity`` and ``24:00:00``, which Python cannot."""
    if not db.dialect.is_mysql:
        from ..source.dsql_rows import install_loaders as install

        install(db.raw)


KEYS_PER_STATEMENT = 5_000     # at most; fewer when PostgreSQL's parameter limit needs it


def read_by_key(db: TargetDb, mapping: TableMapping, keys: Sequence[Sequence[Any]],
                columns: Sequence[ColumnMapping]) -> dict[tuple[Any, ...], tuple[Any, ...]]:
    """Target rows by encoded primary key. Result keys are canonical PK tuples.

    A zero date in a NOT NULL MySQL column is its text (``encode_mysql.zero_date``), which
    ``policy.zero_date: zero-date`` writes for DSQL's NULL. MySQL says which values are zero dates:
    the driver's None may also be another date Python cannot hold (2024-00-00), and that stays None,
    which differs from everything replication writes to the column. A nullable column's is None."""
    if not keys:
        return {}
    pk = mapping.pk_columns
    one = "(" + ", ".join(_placeholder(db, c) for c in pk) + ")"
    zeros = [(i, text) for i, c in enumerate(columns) if (text := encode_mysql.zero_date(c)) is not None] \
        if db.dialect.is_mysql else []
    # + 0 makes the date a number: sql_mode's NO_ZERO_DATE does not refuse the comparison
    select = ", ".join([_ident(db, c.name) for c in pk] + [_select(db, c) for c in columns]
                       + [f"{_ident(db, columns[i].name)} + 0 = 0" for i, _ in zeros])
    width = len(pk)
    end = width + len(columns)

    def values_of(row: Sequence[Any]) -> tuple[Any, ...]:
        if not any(row[end:]):
            return tuple(row[width:end])
        values = list(row[width:end])
        for (i, text), is_zero in zip(zeros, row[end:]):
            if is_zero:
                values[i] = text
        return tuple(values)

    key_of = key_canonicalizer(pk)          # the leading ``width`` values: zip stops there
    found: dict[tuple[Any, ...], tuple[Any, ...]] = {}
    # verify.chunk_rows (up to 1,000,000) keys at a time: split for PostgreSQL's parameter limit
    for chunk in statement_chunks(keys, width, db.dialect, max_rows=KEYS_PER_STATEMENT, row_size=row_bytes):
        rows = db.fetchall(
            f"SELECT {select} FROM {_table(db, mapping)} WHERE ({', '.join(_ident(db, c.name) for c in pk)}) "
            f"IN ({', '.join([one] * len(chunk))})", [v for key in chunk for v in key])
        found.update({key_of(row): values_of(row) for row in rows})
    return found


def canonical_key(values: Sequence[Any], pk: Sequence[ColumnMapping]) -> tuple[Any, ...]:
    return tuple(canonical(v, c) for v, c in zip(values, pk))


def read_keys(db: TargetDb, mapping: TableMapping, after: Optional[Sequence[Any]], limit: int) -> list[tuple[Any, ...]]:
    """The next ``limit`` target primary keys after ``after``, in the target's key order."""
    pk = mapping.pk_columns
    names = ", ".join(_ident(db, c.name) for c in pk)
    where, params = "1=1", []
    if after:
        where = f"({names}) > ({', '.join(_placeholder(db, c) for c in pk)})"
        params = list(after)
    return [tuple(r) for r in db.fetchall(
        f"SELECT {names} FROM {_table(db, mapping)} WHERE {where} ORDER BY {names} LIMIT {int(limit)}", params)]


def count(db: TargetDb, mapping: TableMapping) -> int:
    row = db.fetchone(f"SELECT count(*) FROM {_table(db, mapping)}")
    return int(row[0]) if row else 0


# --------------------------------------------------------------------------- cursors


@overload
def pack(values: None) -> None: ...
@overload
def pack(values: Sequence[Any]) -> str: ...
def pack(values: Optional[Sequence[Any]]) -> Optional[str]:
    """Target key values as JSON, for a resumable cursor."""
    if values is None:
        return None
    return json.dumps([_pack(v) for v in values])


def _pack(value: Any) -> list[Any]:
    if isinstance(value, bool):
        return ["bool", value]
    if isinstance(value, int):
        return ["int", str(value)]
    if isinstance(value, Decimal):
        return ["dec", str(value)]
    if isinstance(value, str):
        return ["str", value]
    if isinstance(value, (bytes, bytearray, memoryview)):
        return ["bytes", bytes(value).hex()]
    if isinstance(value, uuid.UUID):
        return ["uuid", str(value)]
    if isinstance(value, datetime):
        return ["dt", value.isoformat()]
    if isinstance(value, date):
        return ["date", value.isoformat()]
    if isinstance(value, time):
        return ["time", value.isoformat()]
    if isinstance(value, timedelta):
        return ["td", str(_micros(value))]
    if isinstance(value, Marker):
        return ["marker", repr(value)]
    raise ValueError(f"cannot store a {type(value).__name__} key in a cursor")


_UNPACK: dict[str, Callable[[Any], Any]] = {
    "bool": lambda r: r, "int": int, "dec": Decimal, "str": lambda r: r, "bytes": bytes.fromhex,
    "uuid": uuid.UUID, "dt": datetime.fromisoformat, "date": date.fromisoformat, "time": time.fromisoformat,
    "td": lambda r: timedelta(microseconds=int(r)),
    "marker": lambda r: {"INFINITY": INFINITY, "NEG_INFINITY": NEG_INFINITY, "END_OF_DAY": END_OF_DAY}[r],
}


def unpack(text: Optional[str]) -> Optional[list[Any]]:
    if text is None:
        return None
    return [_UNPACK[kind](raw) for kind, raw in json.loads(text)]
