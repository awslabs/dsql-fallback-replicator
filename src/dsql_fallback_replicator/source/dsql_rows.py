# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read rows from Aurora DSQL in the CDC record format (requirements 12, 13; design §8, §12).

``snapshot`` and ``verify`` read DSQL rows directly. Each row is turned into exactly the JSON
values the CDC stream would carry for it (the documented serialization: numeric as a string,
bytea as Base64, date as epoch days, time as microseconds after midnight, timestamps as epoch
microseconds UTC, interval as approximate microseconds with a 30.4375-day month, json as its
text). The rows then go through the same decoder, mapping and encoders as replicated changes,
so a snapshot writes what replication would write, and verify compares by the same rules (13-4).

Values Python cannot hold (``infinity`` dates and timestamps, ``24:00:00``, years outside
1..9999) are read through lenient loaders and still converted exactly; the decoder then
decides what it decided for the CDC record (a marker, or a dead letter).

Every read runs in its own short transaction: DSQL limits transaction duration. Each ends with
a rollback: it wrote nothing, and a read-only command's connection records a commit as a
refusal (design S2, §3.3; O2 A11, B7).
"""

from __future__ import annotations

import base64
import math
import re
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, Optional

from ..errors import ReplicatorError
from ..record import decode
from ..record.decode import dump_json
from ..target.catalog import ColumnInfo, TableInfo
from ..target.db import TargetDb, statement_chunks

_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
_EPOCH_NAIVE = datetime(1970, 1, 1)
_US_PER_DAY = 86_400_000_000
_US_PER_MONTH = 2_629_800_000_000          # 30.4375 days, the CDC interval approximation
_INT64 = (-(2**63), 2**63 - 1)


class DsqlReadError(ReplicatorError):
    """A DSQL read failed. ``limit``: DSQL ended it at a transaction limit or a timeout, which a
    smaller chunk avoids (the caller names ``--chunk-rows`` then, and only then)."""

    limit: bool = False


# What DSQL (PostgreSQL's codes) says when a read ran into a transaction limit or a timeout: a
# statement or transaction timeout, a program limit, too many resources.
_LIMIT_CODES = frozenset({"57014", "54000", "54001", "53000", "53200", "53400", "25P04"})
_LIMIT_WORDS = re.compile(r"time ?out|timed out|time limit|too long|exceed|limit", re.I)


def limit_error(exc: BaseException) -> bool:
    """Whether a driver error is a transaction limit or a timeout (not a missing column, a refused
    login or a lost connection)."""
    code = getattr(exc, "sqlstate", None) or getattr(getattr(exc, "diag", None), "sqlstate", None)
    if code:
        return str(code) in _LIMIT_CODES
    return bool(_LIMIT_WORDS.search(str(exc)))


def read_error(what: str, exc: BaseException) -> DsqlReadError:
    """``what`` with the driver's message, and ``limit`` set when a smaller chunk would help."""
    error = DsqlReadError(what, why=str(exc).strip() or type(exc).__name__)
    error.limit = limit_error(exc)
    return error


# --------------------------------------------------------------------------- lenient loaders


@dataclass(frozen=True)
class _Civil:
    """A date or timestamp outside Python's range, kept as an exact count."""

    days: int = 0
    micros: int = 0


def _days_from_civil(y: int, m: int, d: int) -> int:
    """Days since 1970-01-01 in the proleptic Gregorian calendar, any year (H. Hinnant)."""
    y -= m <= 2
    era = (y if y >= 0 else y - 399) // 400
    yoe = y - era * 400
    doy = (153 * (m + (-3 if m > 2 else 9)) + 2) // 5 + d - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


_CIVIL = re.compile(r"^(\d+)-(\d\d)-(\d\d)(?: (\d\d):(\d\d):(\d\d)(?:\.(\d{1,6}))?)?([+-]\d\d(?::?\d\d){0,2})?( BC)?$")


def _parse_civil(text: str) -> _Civil:
    match = _CIVIL.match(text)
    if match is None:
        raise DsqlReadError(f"cannot read the DSQL date/time value {text!r}")
    year = int(match.group(1))
    if match.group(9):
        year = 1 - year          # 1 BC is astronomical year 0
    days = _days_from_civil(year, int(match.group(2)), int(match.group(3)))
    micros = 0
    if match.group(4):
        fraction = (match.group(7) or "").ljust(6, "0")
        micros = ((int(match.group(4)) * 60 + int(match.group(5))) * 60 + int(match.group(6))) * 1_000_000 \
            + int(fraction or 0)
    offset = match.group(8)
    if offset:
        sign = -1 if offset[0] == "-" else 1
        parts = offset[1:].replace(":", "")
        seconds = int(parts[0:2]) * 3600 + int(parts[2:4] or 0) * 60 + int(parts[4:6] or 0)
        micros -= sign * seconds * 1_000_000
    return _Civil(days, micros)


def install_loaders(target: Any) -> None:
    """Register lenient text loaders on a psycopg connection or a ``TargetDb``. A DSQL connection
    that renews itself (``DsqlDb``) gets them again on every new connection."""
    on_connect = getattr(target, "on_connect", None)
    if on_connect is not None:
        on_connect(_register_loaders)
    else:
        _register_loaders(getattr(target, "raw", target))


def _register_loaders(raw: Any) -> None:
    from psycopg.types.datetime import DateLoader, TimeLoader, TimestampLoader, TimestamptzLoader

    def lenient(base: Any, special: dict[bytes, Any]) -> type:
        load_exact = base.load

        class Loader(base):  # type: ignore[valid-type,misc]
            def load(self, data: Any) -> Any:
                # psycopg's loader first: it raises for every special value (none is a Python
                # value), so this returns what looking them up first returned, without a copy and
                # a lookup for every value of every row (test_dsql_rows.py checks that it raises).
                try:
                    return load_exact(self, data)
                except Exception:  # noqa: BLE001 - psycopg raises DataError for years outside 1..9999
                    text = bytes(data)
                    if text in special:
                        return special[text]
                    return _parse_civil(text.decode("ascii"))

        return Loader

    infinite = {b"infinity": decode.INFINITY, b"-infinity": decode.NEG_INFINITY}
    raw.adapters.register_loader("date", lenient(DateLoader, infinite))
    raw.adapters.register_loader("timestamp", lenient(TimestampLoader, infinite))
    raw.adapters.register_loader("timestamptz", lenient(TimestamptzLoader, infinite))
    raw.adapters.register_loader("time", lenient(TimeLoader, {b"24:00:00": decode.END_OF_DAY}))


# --------------------------------------------------------------------------- SELECT list


_TYPE_NAME = re.compile(r"[a-z_][a-z0-9_]*")


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def table_name(table: TableInfo) -> str:
    return f"{quote(table.schema)}.{quote(table.name)}"


def select_expression(column: ColumnInfo) -> str:
    """How one column is read so that its CDC JSON value can be computed exactly."""
    name = quote(column.name)
    if column.type == "interval":
        # Months, days and time as the CDC record counts them (a month is 30.4375 days).
        return (f"((EXTRACT(YEAR FROM {name})::numeric * 12 + EXTRACT(MONTH FROM {name})) * {_US_PER_MONTH} "
                f"+ EXTRACT(DAY FROM {name})::numeric * {_US_PER_DAY} "
                f"+ (EXTRACT(HOUR FROM {name})::numeric * 60 + EXTRACT(MINUTE FROM {name})) * 60000000 "
                f"+ EXTRACT(MICROSECONDS FROM {name}))")
    if column.type in ("json", "jsonb"):
        return f"{name}::text"
    if column.type == "oidvector":
        return "NULL::text"     # the CDC record carries an empty array (design §6.1)
    return name


def select_list(table: TableInfo, columns: Optional[Sequence[str]] = None) -> str:
    wanted = [c for c in table.columns if columns is None or c.name in columns]
    return ", ".join(select_expression(c) for c in wanted)


# --------------------------------------------------------------------------- values


def cdc_value(column: ColumnInfo, value: Any) -> Any:
    """A value read with ``select_expression`` as the CDC record's JSON value."""
    if value is None:
        return [] if column.type == "oidvector" else None
    return _CDC.get(column.type, _cdc_text)(value)


def cdc_converter(column: ColumnInfo) -> Callable[[Any], Any]:
    """``cdc_value`` for one column, with its type looked up once: verify converts every value
    of every chunk."""
    convert = _CDC.get(column.type, _cdc_text)
    if column.type == "oidvector":
        return lambda value: [] if value is None else convert(value)
    return lambda value: None if value is None else convert(value)


# The CDC JSON value of each DSQL type from a value read with select_expression (never None).


def _cdc_float(value: Any) -> Any:
    number = float(value)
    if math.isnan(number):
        return "NaN"
    if math.isinf(number):
        return "Infinity" if number > 0 else "-Infinity"
    return Decimal(repr(number))


def _cdc_numeric(value: Any) -> str:
    return str(value) if isinstance(value, Decimal) else str(Decimal(value))


def _cdc_bytea(value: Any) -> str:
    return base64.b64encode(bytes(value)).decode("ascii")


def _cdc_time(value: Any) -> int:
    if value is decode.END_OF_DAY:
        return _US_PER_DAY
    return _time_micros(value)


def _cdc_timetz(value: Any) -> int:
    micros = _time_micros(value.replace(tzinfo=None))
    offset = value.utcoffset() or timedelta(0)
    return (micros - _timedelta_micros(offset)) % _US_PER_DAY


def _cdc_interval(value: Any) -> Optional[int]:
    micros = int(value)
    return micros if _INT64[0] <= micros <= _INT64[1] else None   # CDC sends null on overflow


def _cdc_text(value: Any) -> str:
    return value if isinstance(value, str) else str(value)


def _cdc_bpchar(value: Any) -> str:
    # The CDC record carries char(n) without its blank padding; a direct read keeps it. Without
    # this, snapshot and verify key a char(n) row differently from CDC and from the target.
    return _cdc_text(value).rstrip(" ")


def _date_days(value: Any) -> int:
    if value is decode.INFINITY:
        return decode.DATE_POS_INFINITY
    if value is decode.NEG_INFINITY:
        return decode.DATE_NEG_INFINITY
    if isinstance(value, _Civil):
        return value.days
    return value.toordinal() - _EPOCH_ORDINAL


def _time_micros(value: time) -> int:
    return ((value.hour * 60 + value.minute) * 60 + value.second) * 1_000_000 + value.microsecond


def _timedelta_micros(value: timedelta) -> int:
    return (value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds


def _timestamp_micros(value: Any) -> int:
    if value is decode.INFINITY:
        return decode.TIMESTAMP_POS_INFINITY
    if value is decode.NEG_INFINITY:
        return decode.TIMESTAMP_NEG_INFINITY
    if isinstance(value, _Civil):
        return value.days * _US_PER_DAY + value.micros
    if value.tzinfo is not None:
        return _timedelta_micros(value - _EPOCH_UTC)
    return _timedelta_micros(value - _EPOCH_NAIVE)


_CDC: dict[str, Callable[[Any], Any]] = {   # any other type: _cdc_text (oidvector too, when not NULL)
    "float4": _cdc_float,
    "float8": _cdc_float,
    "numeric": _cdc_numeric,
    "bytea": _cdc_bytea,
    "date": _date_days,
    "time": _cdc_time,
    "timetz": _cdc_timetz,
    "timestamp": _timestamp_micros,
    "timestamptz": _timestamp_micros,
    "interval": _cdc_interval,
    "uuid": str,
    "bool": bool,
    "int2": int,
    "int4": int,
    "int8": int,
    "oid": int,
    "bpchar": _cdc_bpchar,
}


def image(table: TableInfo, row: Sequence[Any], columns: Optional[Sequence[ColumnInfo]] = None) -> dict[str, Any]:
    cols = list(columns) if columns is not None else list(table.columns)
    return {c.name: cdc_value(c, v) for c, v in zip(cols, row)}


def imager(columns: Sequence[ColumnInfo]) -> Callable[[Sequence[Any]], dict[str, Any]]:
    """``image(table, row, columns)`` for every row of a read, with the columns' converters
    chosen once. A row may be longer (read_chunk appends the key texts): zip stops at the columns."""
    names = [c.name for c in columns]
    converters = [cdc_converter(c) for c in columns]
    return lambda row: dict(zip(names, [convert(v) for convert, v in zip(converters, row)]))


def key_image(table: TableInfo, names: Sequence[str], values: Sequence[Any]) -> dict[str, Any]:
    """Decoded DSQL-side key values (``target.rows.decoded_key``) as the CDC record's JSON values of
    those columns: the ``before`` image of a delete record (a resync's tombstone, D45). An interval
    decodes to a timedelta; every other key type reads back as a direct read gives it."""
    by_name = {c.name: c for c in table.columns}
    image: dict[str, Any] = {}
    for name, value in zip(names, values):
        if isinstance(value, timedelta):
            value = _timedelta_micros(value)
        image[name] = cdc_value(by_name[name], value)
    return image


def full_record(table: TableInfo, after: dict[str, Any], ts_ns: int, tx_id: str) -> bytes:
    """A ``full`` CDC record without ``transaction``: snapshot rows are not counted in tx_ledger."""
    return _record(table, "u", None, after, ts_ns, tx_id)


def delete_record(table: TableInfo, before: dict[str, Any], ts_ns: int, tx_id: str) -> bytes:
    return _record(table, "d", before, None, ts_ns, tx_id)


def _record(table: TableInfo, op: str, before: Any, after: Any, ts_ns: int, tx_id: str) -> bytes:
    document = {
        "type": "full", "op": op, "before": before, "after": after,
        "source": {"version": "1.1", "ts_ms": ts_ns // 1_000_000, "ts_ns": ts_ns, "txId": tx_id,
                   "schema": table.schema, "table": table.name, "db": "postgres"},
        "ts_ms": ts_ns // 1_000_000, "ts_ns": ts_ns,
    }
    return dump_json(document).encode("utf-8")


# --------------------------------------------------------------------------- reads


def now_ns(dsql: TargetDb) -> int:
    """DSQL's clock, in a transaction of its own: a lower bound for any later read (design §12)."""
    row = dsql.fetchone("SELECT now()")
    dsql.rollback()
    assert row is not None
    return _timedelta_micros(row[0].astimezone(timezone.utc) - _EPOCH_UTC) * 1000


@dataclass(frozen=True)
class Chunk:
    rows: list[dict[str, Any]]          # CDC JSON images
    cursor: Optional[list[str]]         # PK values of the last row as DSQL text; None when empty


def _pk_columns(table: TableInfo) -> list[ColumnInfo]:
    by_name = {c.name: c for c in table.columns}
    return [by_name[name] for name in table.pk]


def keyset_condition(table: TableInfo, cursor: Optional[Sequence[str]]) -> tuple[str, list[Any]]:
    if not cursor:
        return "TRUE", []
    columns = _pk_columns(table)
    odd = [c.type for c in columns if not _TYPE_NAME.fullmatch(c.type)]
    if odd:     # the type goes into the statement as a cast: only plain catalog names (DSQL has no CREATE TYPE)
        raise DsqlReadError(f"{table.key}: primary key type {odd[0]!r} is not a plain type name",
                            action="exclude the table and report the type")
    left = ", ".join(quote(c.name) for c in columns)
    right = ", ".join(f"%s::{c.type}" for c in columns)
    return f"({left}) > ({right})", list(cursor)


def read_chunk(dsql: TargetDb, table: TableInfo, cursor: Optional[Sequence[str]], limit: int) -> Chunk:
    """The next ``limit`` rows in DSQL primary key order after ``cursor``."""
    if not table.pk:
        raise DsqlReadError(f"{table.key} has no primary key", action="a table without a primary key cannot be "
                                                                      "read in chunks: exclude it")
    where, params = keyset_condition(table, cursor)
    order = ", ".join(f"{table_name(table)}.{quote(name)}" for name in table.pk)
    texts = ", ".join(f"{quote(name)}::text AS {quote(f'__dfr_key{i}')}" for i, name in enumerate(table.pk))
    try:
        rows = dsql.fetchall(f"SELECT {select_list(table)}, {texts} FROM {table_name(table)} WHERE {where} "
                             f"ORDER BY {order} LIMIT {int(limit)}", params)
        dsql.rollback()
    except Exception as exc:  # noqa: BLE001 - the caller says what to do (limit: a smaller chunk)
        dsql.rollback()
        raise read_error(f"cannot read {table.key} from DSQL", exc) from None
    width = len(table.columns)
    build = imager(table.columns)
    images = [build(row) for row in rows]
    cursor_out = [str(v) for v in rows[-1][width:]] if rows else None
    return Chunk(images, cursor_out)


def read_rows_by_key(dsql: TargetDb, table: TableInfo, key_columns: Sequence[str], keys: Sequence[Sequence[Any]],
                     columns: Optional[Sequence[str]] = None) -> list[dict[str, Any]]:
    """Rows whose ``key_columns`` equal one of ``keys`` (decoded DSQL-side values)."""
    if not keys:
        return []
    by_name = {c.name: c for c in table.columns}
    pk = [by_name[name] for name in key_columns]
    cols = [c for c in table.columns if columns is None or c.name in columns]
    one = "(" + ", ".join(f"%s::{c.type}" for c in pk) + ")"
    rows: list[Any] = []
    # a verify chunk of keys at a time (verify.chunk_rows up to 1,000,000): within 65,535 parameters
    for chunk in statement_chunks(keys, len(pk), dsql.dialect, max_rows=5_000):
        params = [_bind(c, v) for key in chunk for c, v in zip(pk, key)]
        rows += dsql.fetchall(
            f"SELECT {', '.join(select_expression(c) for c in cols)} FROM {table_name(table)} "
            f"WHERE ({', '.join(quote(c.name) for c in pk)}) IN ({', '.join([one] * len(chunk))})", params)
    dsql.rollback()
    build = imager(cols)
    return [build(row) for row in rows]


def typed_values(dsql: TargetDb, table: TableInfo, texts: Sequence[str]) -> dict[str, Any]:
    """Primary key values given as text, cast by DSQL and returned as CDC JSON values."""
    pk = _pk_columns(table)
    if len(texts) != len(pk):
        from ..cli.output import count     # no "(s)" (STYLE rule 3, X15)

        given = "was" if len(texts) == 1 else "were"
        raise DsqlReadError(f"{table.key} has {count(len(pk), 'primary key column')} ({', '.join(table.pk)}); "
                            f"{count(len(texts), 'value')} {given} given")
    exprs: list[str] = []
    params: list[str] = []
    for column, text in zip(pk, texts):
        expression = select_expression(column)
        params += [text] * expression.count(quote(column.name))
        exprs.append(expression.replace(quote(column.name), f"(%s::{column.type})"))
    try:
        row = dsql.fetchone(f"SELECT {', '.join(exprs)}", params)
        dsql.rollback()
    except Exception as exc:  # noqa: BLE001
        dsql.rollback()
        raise DsqlReadError("DSQL rejected the primary key value", why=str(exc).strip()) from None
    assert row is not None
    return {c.name: cdc_value(c, v) for c, v in zip(pk, row)}


def _bind(column: ColumnInfo, value: Any) -> Any:
    """A decoded (DSQL-side) value as a bind parameter for a ``::type`` cast."""
    if value is decode.INFINITY:
        return "infinity"
    if value is decode.NEG_INFINITY:
        return "-infinity"
    if value is decode.END_OF_DAY:
        return "24:00:00"
    if isinstance(value, uuid.UUID):
        return str(value)
    return value


_INDEX_COLUMNS = re.compile(r"\bUSING\s+\w+\s*\((?P<columns>[^()]*)\)", re.I)


def index_leads(dsql: TargetDb, table: TableInfo) -> Optional[list[tuple[str, ...]]]:
    """The columns of each index of ``table`` in DSQL, in index order (``pg_indexes``), the primary
    key's included; None when DSQL does not say. An expression index is left out."""
    try:
        rows = dsql.fetchall("SELECT indexdef FROM pg_indexes WHERE schemaname = %s AND tablename = %s",
                             (table.schema, table.name))
        dsql.rollback()
    except Exception:  # noqa: BLE001 - only advice depends on it
        dsql.rollback()
        return None
    found = []
    for (definition,) in rows:
        match = _INDEX_COLUMNS.search(str(definition))
        if match is None:
            continue
        names = []
        for part in match.group("columns").split(","):
            word = part.strip().split(" ")[0]
            if word.startswith('"') and word.endswith('"') and len(word) > 1:
                word = word[1:-1].replace('""', '"')
            elif not _TYPE_NAME.fullmatch(word):
                break               # an expression: the columns after it are not a key's start
            names.append(word)
        if names:
            found.append(tuple(names))
    return found


def count_rows(dsql: TargetDb, table: TableInfo) -> int:
    row = dsql.fetchone(f"SELECT count(*) FROM {table_name(table)}")
    dsql.rollback()
    return int(row[0]) if row else 0
