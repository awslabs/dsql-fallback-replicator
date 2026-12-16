# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Which DSQL type converts to which target type (requirements 10, 11; design §6.2).

``choose_conversion`` only decides whether a pair is supported, how, and what ``init``
should warn about. Per-value work happens in ``apply/encode_pg.py`` and
``apply/encode_mysql.py``, keyed by ``Conversion.kind``.

The pairs follow the migration tool's forward conversions (requirement 1.5) in reverse:
TINYINT(1) <- boolean, ENUM/SET <- text, BIT(n)/YEAR <- integers, BIGINT UNSIGNED <- numeric,
DATETIME <- timestamp, TIMESTAMP <- timestamptz, and the same types for PostgreSQL.
"""

from __future__ import annotations

import re
from typing import Optional

from ..target.catalog import ColumnInfo
from .model import Conversion

INT_TYPES = frozenset({"int2", "int4", "int8", "oid"})
FLOAT_TYPES = frozenset({"float4", "float8"})
TEXT_TYPES = frozenset({"text", "varchar", "bpchar", "name", "char", "citext"})
JSON_TYPES = frozenset({"json", "jsonb"})

_INT_BITS = {"int2": 16, "int4": 32, "int8": 64, "oid": 33}  # oid is unsigned 32-bit
_FLOAT_EXACT_INT_BITS = {"float4": 24, "float8": 53}

MYSQL_INT_RANGES: dict[str, tuple[int, int, int]] = {
    # type: (signed min, signed max, unsigned max)
    "tinyint": (-(2**7), 2**7 - 1, 2**8 - 1),
    "smallint": (-(2**15), 2**15 - 1, 2**16 - 1),
    "mediumint": (-(2**23), 2**23 - 1, 2**24 - 1),
    "int": (-(2**31), 2**31 - 1, 2**32 - 1),
    "bigint": (-(2**63), 2**63 - 1, 2**64 - 1),
}
MYSQL_TEXT = frozenset({"char", "varchar", "tinytext", "text", "mediumtext", "longtext"})
MYSQL_BINARY = frozenset({"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"})
_MYSQL_FLOATS = frozenset({"float", "double"})
_BIT_WIDTH = re.compile(r"^bit\((\d+)\)", re.IGNORECASE)


def mysql_bit_width(column: ColumnInfo) -> int:
    match = _BIT_WIDTH.match(column.full_type)
    return int(match.group(1)) if match else 1


def _source_int_range(type_name: str) -> tuple[int, int]:
    if type_name == "oid":
        return 0, 2**32 - 1
    bits = _INT_BITS[type_name]
    return -(2 ** (bits - 1)), 2 ** (bits - 1) - 1


def _narrower_numeric(source: ColumnInfo, target: ColumnInfo) -> Optional[str]:
    tp, ts = target.numeric_precision, target.numeric_scale
    if tp is None:
        return None
    sp, ss = source.numeric_precision, source.numeric_scale
    if sp is None:
        return f"DSQL {source.full_type} has no declared precision; target {target.full_type} rejects or loses " \
               "values that do not fit"
    if sp - (ss or 0) > tp - (ts or 0) or (ss or 0) > (ts or 0):
        return f"target {target.full_type} is narrower than DSQL {source.full_type}"
    return None


# A DSQL row is at most 2 MiB (record/envelope.py): a target that holds that much holds any value.
DSQL_ROW_BYTES = 2 * 1024 * 1024
# MySQL's TEXT types give their length in bytes (character_maximum_length), utf8mb4's 4 to a
# character at most; char and varchar, and every PostgreSQL type, in characters.
MYSQL_TEXT_BYTES = frozenset({"tinytext", "text", "mediumtext", "longtext"})
UTF8MB4_BYTES = 4


def _narrower_length(source: ColumnInfo, target: ColumnInfo) -> Optional[str]:
    """The note on a target shorter than the DSQL column, both in characters (re-test Q-59)."""
    room = target.char_max_length
    if room is None or room >= DSQL_ROW_BYTES:
        return None
    if target.type in MYSQL_TEXT_BYTES:
        room //= UTF8MB4_BYTES
    if source.char_max_length is None or source.char_max_length > room:
        return f"target {target.full_type} is shorter than DSQL {source.full_type}; longer values are rejected"
    return None


def fractional_digits(column: ColumnInfo) -> int:
    """Fractional second digits a timestamp or time column keeps: 6 when none are declared."""
    return 6 if column.datetime_precision is None else column.datetime_precision


# The end of the note on a column with fewer fractional digits. init reports those columns in
# one item of its own and leaves this note out of its per-table lines. "the policy": with
# aurora-mysql, lossy: clamp rounds them too.
NARROWER_TIME = "values with more digits are rejected unless the policy rounds them (a key never rounds)"


def _narrower_time(source: ColumnInfo, target: ColumnInfo) -> Optional[str]:
    sp, tp = fractional_digits(source), fractional_digits(target)
    if tp < sp:
        return f"target {target.full_type} keeps {tp} fractional digits, DSQL {source.full_type} keeps {sp}; " \
               + NARROWER_TIME
    return None


# What the CDC record format itself loses (requirement 1.4); the target cannot get it back.
CDC_INTERVAL = ("intervals arrive as total microseconds: a month becomes 30.4375 days and days are not kept "
                "apart from hours ('1 mon' is written as '30 days 10:30:00')")
CDC_TIMETZ = "timetz arrives in UTC: the original offset is lost ('12:00+05:30' is written as '06:30+00')"


def _warnings(*items: Optional[str]) -> tuple[str, ...]:
    return tuple(item for item in items if item)


def choose_conversion(source: ColumnInfo, target: ColumnInfo, engine: str) -> Optional[Conversion]:
    """The conversion for one column pair, or None when the pair is not supported."""
    if engine == "aurora-mysql":
        return _choose_mysql(source, target)
    return _choose_pg(source, target)


# --------------------------------------------------------------------------- PostgreSQL target


def _choose_pg(s: ColumnInfo, t: ColumnInfo) -> Optional[Conversion]:
    st, tt = s.type, t.type
    if t.enum_labels is not None:
        if st in TEXT_TYPES:
            return Conversion("text", True, ("labels outside the target enum are rejected",))
        return None
    if st == tt and st == "numeric":
        return Conversion("numeric", True, _warnings(_narrower_numeric(s, t)))
    if st == tt and st in ("time", "timetz", "timestamp", "timestamptz"):
        return Conversion("temporal", True, _warnings(_narrower_time(s, t), CDC_TIMETZ if st == "timetz" else None))
    if st == tt and st in TEXT_TYPES:
        return Conversion("same", True, _warnings(_narrower_length(s, t)))
    if st == tt and st == "interval":
        return Conversion("same", True, (CDC_INTERVAL,))
    if st == tt and st != "oidvector":
        return Conversion("same", True)
    if st in INT_TYPES and tt in INT_TYPES:
        lo, hi = _source_int_range(st)
        tlo, thi = _source_int_range(tt)
        narrower = lo < tlo or hi > thi
        return Conversion("same", True, _warnings(
            f"target {tt} is narrower than DSQL {st}; values out of range are rejected" if narrower else None))
    if st in INT_TYPES | {"numeric"} | FLOAT_TYPES and tt == "numeric":
        return Conversion("numeric", True, _warnings(_narrower_numeric(s, t) if st == "numeric" else None))
    if st == "numeric" and tt in INT_TYPES:
        return Conversion("numeric-int", True, ("values with a fraction or out of range are rejected",))
    if st in INT_TYPES | {"numeric"} | FLOAT_TYPES and tt in FLOAT_TYPES:
        return Conversion("float", False, _float_warning(s, tt))
    if st in TEXT_TYPES and tt in TEXT_TYPES:
        return Conversion("same", True, _warnings(_narrower_length(s, t)))
    if st in JSON_TYPES and tt in JSON_TYPES:
        return Conversion("json", tt == st, _warnings(
            "json text is normalized by jsonb (whitespace, key order, duplicate keys)" if tt == "jsonb" else None))
    if st in JSON_TYPES and tt in TEXT_TYPES:
        return Conversion("json", True, _warnings(_narrower_length(s, t)))
    if st == "uuid" and tt in TEXT_TYPES:
        return Conversion("uuid-text", True, _warnings(
            "target is shorter than 36 characters" if (t.char_max_length or 36) < 36 else None))
    if st in TEXT_TYPES and tt not in TEXT_TYPES:
        # e.g. inet, arrays or xml that the migration stored as text in DSQL.
        return Conversion("text-cast", False, (f"text is parsed by PostgreSQL as {t.full_type}; "
                                               "text it cannot parse is rejected",))
    return None


def _float_warning(s: ColumnInfo, target_type: str) -> tuple[str, ...]:
    if s.type in FLOAT_TYPES:
        if target_type == "float4" and s.type == "float8":
            return ("double precision values are rounded to real",)
        return ()
    if s.type in INT_TYPES:
        lo, hi = _source_int_range(s.type)
        if max(abs(lo), hi) <= 2 ** _FLOAT_EXACT_INT_BITS[target_type]:
            return ()
    return (f"DSQL {s.full_type} values may be rounded by target {target_type}",)


# --------------------------------------------------------------------------- MySQL target


def _choose_mysql(s: ColumnInfo, t: ColumnInfo) -> Optional[Conversion]:
    st, tt = s.type, t.type
    if st == "bool":
        if tt == "tinyint":
            return Conversion("bool-int", True)
        return None
    if st in INT_TYPES:
        if tt in MYSQL_INT_RANGES:
            return Conversion("int", True, _warnings(_mysql_int_narrower(s, t)))
        if tt == "bit":
            return Conversion("int-bit", True, (f"values outside 0..2^{mysql_bit_width(t)}-1 follow policy.lossy",))
        if tt == "year":
            return Conversion("int-year", True, ("values outside 1901..2155 follow policy.lossy",))
        if tt == "decimal":
            return Conversion("decimal", True)
        if tt in _MYSQL_FLOATS:
            return Conversion("float", False, _float_warning(s, "float4" if tt == "float" else "float8"))
        return None
    if st == "numeric":
        if tt == "decimal":
            return Conversion("decimal", True, _warnings(
                _narrower_numeric(s, t),
                "DSQL numeric allows precision up to 1000; MySQL DECIMAL holds 65 digits" if s.numeric_precision is None
                or s.numeric_precision > 65 else None))
        if tt in MYSQL_INT_RANGES:
            return Conversion("numeric-int", True, ("values with a fraction or out of range follow policy.lossy",))
        if tt in _MYSQL_FLOATS:
            return Conversion("float", False, ("numeric values may be rounded by a binary floating-point column",))
        return None
    if st in FLOAT_TYPES:
        if tt in _MYSQL_FLOATS:
            narrow = st == "float8" and tt == "float"
            return Conversion("float", not narrow, ("NaN and Infinity follow policy.lossy",)
                              + (("double precision values are rounded to FLOAT",) if narrow else ()))
        if tt == "decimal":
            return Conversion("decimal", True, ("NaN and Infinity follow policy.lossy",))
        return None
    if st in TEXT_TYPES:
        if tt in MYSQL_TEXT or tt in ("enum", "set", "json"):
            notes = _warnings(_narrower_length(s, t) if tt in MYSQL_TEXT else None,
                              "labels outside the target ENUM/SET are rejected" if tt in ("enum", "set") else None)
            return Conversion("text", True, notes)
        return Conversion("text-cast", False, (f"text is converted by MySQL to {t.full_type}; "
                                               "text it cannot convert is rejected",))
    if st == "bytea":
        if tt in MYSQL_BINARY:
            if tt == "binary":
                return Conversion("bytes", False, ("BINARY pads short values with zero bytes",))
            return Conversion("bytes", True)
        return None
    if st == "date" and tt == "date":
        return Conversion("date", True, ("dates outside 1000-01-01..9999-12-31 and ±infinity follow policy.lossy",))
    if st in ("time", "timetz") and tt == "time":
        notes = _warnings(_narrower_time(s, t), "the time zone is dropped; values are UTC" if st == "timetz" else None)
        return Conversion("time", True, notes)
    if st in ("timestamp", "timestamptz") and tt in ("datetime", "timestamp"):
        notes = _warnings(
            _narrower_time(s, t),
            "±infinity and out-of-range values follow policy.lossy",
            "a wall-clock DSQL timestamp is stored in a UTC TIMESTAMP column" if st == "timestamp" and tt == "timestamp"
            else None)
        return Conversion("datetime", True, notes)
    if st == "interval" and (tt in MYSQL_INT_RANGES or tt == "decimal"):
        return Conversion("interval-us", True, ("intervals are approximate microseconds (a month is 30.4375 days)",))
    if st == "uuid":
        if tt in ("char", "varchar") and (t.char_max_length or 0) >= 36:
            return Conversion("uuid-text", True)
        if (tt == "binary" and t.char_max_length == 16) or (tt == "varbinary" and (t.char_max_length or 0) >= 16):
            return Conversion("uuid-bytes", True)
        return None
    if st in JSON_TYPES and (tt == "json" or tt in MYSQL_TEXT):
        return Conversion("json", tt != "json", _warnings(
            "MySQL JSON normalizes the text (whitespace, key order, duplicate keys)" if tt == "json" else None))
    return None


def _mysql_int_narrower(s: ColumnInfo, t: ColumnInfo) -> Optional[str]:
    lo, hi = _source_int_range(s.type)
    smin, smax, umax = MYSQL_INT_RANGES[t.type]
    tlo, thi = (0, umax) if t.unsigned else (smin, smax)
    if lo < tlo or hi > thi:
        return f"target {t.full_type} is narrower than DSQL {s.type}; values out of range follow policy.lossy"
    return None
