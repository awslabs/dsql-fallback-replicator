# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A thin, engine-neutral wrapper over one target connection.

Both drivers use ``%s`` placeholders. Values are always bound, never formatted into
SQL (requirement 6-12). Autocommit is off: every statement runs in a transaction that
the caller ends with commit() or rollback().
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from datetime import time as time_of_day
from decimal import Decimal
from itertools import chain
from math import copysign
from typing import Any, Optional, TypeVar
from uuid import UUID

from .dialect import Dialect

_PG_MAX_PARAMS = 65_535
_LABELS = [f"${i}" for i in range(1, _PG_MAX_PARAMS + 1)]
MYSQL_STATEMENT_BYTES = 4 * 1024 * 1024    # far below Aurora's max_allowed_packet (init warns < 32 MiB)
_T = TypeVar("_T")
# Exact types that value_size (and apply/sql's estimate) counts as 32: none is text, bytes or a
# list. The row loops add them without a call per value; any other type, a subclass too, takes
# the call, so the sizes stay the same.
FIXED_SIZE_TYPES = frozenset({type(None), bool, int, float, Decimal, datetime, date, time_of_day, timedelta, UUID})


def value_size(value: Any) -> int:
    """About what a bound value adds to a MySQL statement (escaped text, hex bytes)."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return 2 * len(value) + 8
    if isinstance(value, str):
        return 4 * len(value) + 8
    if isinstance(value, (list, tuple)):
        return sum(value_size(v) for v in value) + 8
    return 32


def statement_chunks(rows: Sequence[_T], params_per_row: int, dialect: Dialect, *, max_rows: int,
                     row_size: Optional[Callable[[_T], int]] = None) -> Iterator[Sequence[_T]]:
    """Consecutive slices of ``rows``, one statement each, in their order (so locks taken in key
    order stay in key order): at most ``max_rows``, within PostgreSQL's 65,535 bind parameters,
    and on MySQL within ``MYSQL_STATEMENT_BYTES`` by ``row_size`` (a larger row goes alone)."""
    limit = max(1, min(max_rows, (_PG_MAX_PARAMS - 1) // max(1, params_per_row)))
    if not dialect.is_mysql or row_size is None:
        for start in range(0, len(rows), limit):
            yield rows[start:start + limit]
        return
    # Slices at the same boundaries as appending row by row: a row that would pass either limit
    # starts the next statement.
    start = size = 0
    for end, n in enumerate(map(row_size, rows)):
        if end > start and (end - start >= limit or size + n > MYSQL_STATEMENT_BYTES):
            yield rows[start:end]
            start, size = end, 0
        size += n
    if start < len(rows):
        yield rows[start:]


def row_bytes(row: Sequence[Any]) -> int:
    """``value_size`` of every value plus 16. Every MySQL batch sizes its ledger rows this way
    (D77), so text and the fixed-size types skip the call."""
    size = 16
    for value in row:
        kind = type(value)
        if kind is str:
            size += 4 * len(value) + 8
        elif kind in FIXED_SIZE_TYPES:
            size += 32
        else:
            size += value_size(value)
    return size


def numbered(sql: str) -> str:
    """``%s`` placeholders as PostgreSQL's ``$1, $2, ...`` and ``%%`` as ``%``: what psycopg does
    before sending a query with parameters, without its per-placeholder parsing (D73). A batch
    statement has thousands of placeholders and is new every time, so psycopg's query cache never
    helps; parsing it took about a third of the replicator's CPU, inside the transaction."""
    parts = sql.replace("%%", "\x00").split("%s")
    if len(parts) > len(_LABELS) + 1:
        raise ValueError(f"{len(parts) - 1} placeholders: PostgreSQL allows {_PG_MAX_PARAMS}")
    text = parts[0] + "".join(chain.from_iterable(zip(_LABELS, parts[1:])))
    return text.replace("\x00", "%")



def mysql_statement(raw: Any, sql: str, params: Sequence[Any]) -> bytes:
    """The bytes mysql-connector's cursor.execute(sql, params) sends: every value through the
    connection's converter (to_mysql, escape for the session's sql_mode, quote except Decimal), in
    place of each %s, with the same errors (ProgrammingError). Only the DELIMITER handling the
    cursor runs afterwards is left out (``TargetDb._run_mysql``), and a negative zero is sent as
    ``-0e0``: the converter writes ``-0.0``, which MySQL reads as a DECIMAL, and a DECIMAL has no
    negative zero, so FLOAT and DOUBLE columns stored 0 (a double literal keeps the sign)."""
    from mysql.connector.errors import ProgrammingError as MySQLProgrammingError

    statement = sql.encode(raw.python_charset)
    if not params:
        return statement
    to_mysql, escape, quote = raw.converter.to_mysql, raw.converter.escape, raw.converter.quote
    sql_mode = raw.sql_mode
    # A value repeated in the statement (the table key, the writer tag, a status: about half of a
    # batch's values) goes through the converter once. Only exact types whose equal values convert
    # to the same bytes: not float (0.0 == -0.0), Decimal (1.0 == 1.00), datetime (one instant in
    # two time zones) or a subclass (JsonText, an Enum).
    memo: dict[tuple[type, Any], bytes] = {}
    values: list[bytes] = []
    try:
        for value in params:
            kind = type(value)
            if kind in _MEMO_KINDS:
                key = (kind, value)
                literal = memo.get(key)
                if literal is None:
                    literal = memo[key] = bytes(quote(escape(to_mysql(value), sql_mode)))
            elif kind is float and value == 0.0 and copysign(1.0, value) < 0.0:
                literal = _NEGATIVE_ZERO
            else:
                converted = escape(to_mysql(value), sql_mode)
                literal = bytes(converted if isinstance(value, Decimal) else quote(converted))
            values.append(literal)
    except Exception as err:
        raise MySQLProgrammingError(f"Failed processing format-parameters; {err}") from err
    parts = statement.split(b"%s")
    if len(parts) - 1 > len(values):
        raise MySQLProgrammingError("Not enough parameters for the SQL statement")
    if len(parts) - 1 < len(values):
        raise MySQLProgrammingError("Not all parameters were used in the SQL statement")
    out = [parts[0]]
    for literal, part in zip(values, parts[1:]):
        out.append(literal)
        out.append(part)
    return b"".join(out)


_MEMO_KINDS = frozenset({str, int, bool, bytes, type(None)})
_NEGATIVE_ZERO = b"-0e0"


class Pending:
    """A statement sent with ``TargetDb.send``: ``rowcount`` and ``rows`` once the pipeline synced."""

    __slots__ = ("_cursor", "_fetch", "_done", "_rowcount", "_rows")

    def __init__(self, cursor: Any = None, fetch: bool = False, *, rowcount: int = -1,
                 rows: Optional[list[tuple[Any, ...]]] = None) -> None:
        self._cursor, self._fetch = cursor, fetch
        self._done = cursor is None
        self._rowcount, self._rows = rowcount, rows if rows is not None else []

    def _resolve(self) -> None:
        if self._done:
            return
        cursor, self._done = self._cursor, True
        try:
            self._rowcount = cursor.rowcount
            if self._fetch and cursor.description:
                self._rows = [tuple(row) for row in cursor.fetchall()]
        finally:
            cursor.close()
            self._cursor = None

    @property
    def rowcount(self) -> int:
        if not self._done:
            raise RuntimeError("the pipeline has not been synced yet")
        return self._rowcount

    @property
    def rows(self) -> list[tuple[Any, ...]]:
        if not self._done:
            raise RuntimeError("the pipeline has not been synced yet")
        return self._rows


class TargetDb:
    def __init__(self, raw: Any, dialect: Dialect, description: str, *, read_only: bool = False) -> None:
        self.raw = raw
        self.dialect = dialect
        self.description = description
        self._pipeline: Any = None
        self._pending: list[Pending] = []
        self._idle_after_commit = False        # MySQL: a COMMIT returned and nothing was sent since
        # Opened while a read-only command runs (readonly.active(); set by the opener): the session
        # is read-only at the server, and commit() rolls back instead (design S2, §3.3).
        self.read_only = read_only

    # ------------------------------------------------------------------ pipelining (PostgreSQL)

    @contextmanager
    def pipeline(self) -> Iterator["TargetDb"]:
        """Statements given to ``send`` go to the server without waiting for each result; ``sync``
        waits for all of them. The server runs them in order, in the current transaction, so a
        batch needs a round trip only where a later statement depends on a result. MySQL has no
        pipeline: there ``send`` runs the statement at once and the block changes nothing."""
        if self.dialect.is_mysql or self._pipeline is not None:
            yield self
            return
        with self.raw.pipeline() as pipe:
            self._pipeline = pipe
            try:
                yield self
                self.sync()
            finally:
                self._pipeline = None
                self._pending.clear()

    def send(self, sql: str, params: Sequence[Any] = (), *, fetch: bool = False) -> Pending:
        """Send a statement; read ``rowcount`` and ``rows`` of the result after ``sync``."""
        if self._pipeline is None:
            rowcount, rows = self._run(sql, params, fetch)
            return Pending(rowcount=rowcount, rows=rows)
        cursor = self._pg_cursor()
        cursor.execute(numbered(sql) if params else sql, tuple(params) if params else None)
        pending = Pending(cursor, fetch)
        self._pending.append(pending)
        return pending

    def sync(self) -> None:
        """Wait for every statement sent so far. Raises the first error of them; the transaction
        is then failed and the caller rolls back (the later statements were not run)."""
        if self._pipeline is None:
            return
        try:
            self._pipeline.sync()
            for pending in self._pending:
                pending._resolve()
        finally:
            self._pending.clear()

    # ------------------------------------------------------------------ statements

    def _pg_cursor(self) -> Any:
        """A cursor that sends ``$n`` placeholders as they are (``numbered``)."""
        import psycopg

        return psycopg.RawCursor(self.raw)

    def _run(self, sql: str, params: Sequence[Any], fetch: bool) -> tuple[int, list[tuple[Any, ...]]]:
        if self.dialect.is_mysql:
            return self._run_mysql(sql, params)
        cursor = self._pg_cursor()
        if params:
            sql = numbered(sql)
        try:
            cursor.execute(sql, tuple(params) if params else None)
            if self._pipeline is not None:     # inside a pipeline the result arrives with a sync
                self.sync()
            rows: list[tuple[Any, ...]] = []
            if fetch and cursor.description:
                rows = [tuple(row) for row in cursor.fetchall()]
            return cursor.rowcount, rows
        finally:
            cursor.close()

    def _run_mysql(self, sql: str, params: Sequence[Any]) -> tuple[int, list[tuple[Any, ...]]]:
        """Send the statement as built (``mysql_statement``), with cmd_query: no cursor.

        cursor.execute scans the finished statement for DELIMITER and splits it with a tracker that
        does not know \\' in a value: a text value with a quote and that word was stored changed or
        failed without an errno (a "lost connection", retried without end). cursor() also pinged
        the server before every statement (is_connected): one round trip more each time. The rows
        and counts are what a buffered cursor returns (get_rows converts them the same way)."""
        raw = self.raw
        statement = mysql_statement(raw, sql, params)      # before any I/O: its errors leave the stream clean
        self._idle_after_commit = False
        try:
            result = raw.cmd_query(statement)
            if "columns" not in result:
                return int(result.get("affected_rows") or 0), []
            rows, _ = raw.get_rows()
            return len(rows), [tuple(row) for row in rows]
        except BaseException as exc:
            self._close_unless_answered(exc)
            raise

    def _close_unless_answered(self, exc: BaseException) -> None:
        """MySQL: close the connection unless the server answered with an error. An ERR packet
        always carries a SQLSTATE; a read or write timeout, a short read or an exception while the
        rows were read leaves replies on the socket that the next command would read as its own
        (one reply behind). A deadlock (40001) or a duplicate key keeps the connection. The error
        and its classification do not change: a read timeout is still counted and promoted, since
        it is also the only bound on a slow statement on MySQL."""
        from mysql.connector.errors import Error as MySQLError

        if not isinstance(exc, MySQLError) or getattr(exc, "sqlstate", None) is None:
            self.close()

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        """Run a statement and return the affected row count."""
        return self._run(sql, params, fetch=False)[0]

    def fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[tuple[Any, ...]]:
        return self._run(sql, params, fetch=True)[1]

    def fetchone(self, sql: str, params: Sequence[Any] = ()) -> Optional[tuple[Any, ...]]:
        rows = self.fetchall(sql, params)
        return rows[0] if rows else None

    def commit(self) -> None:
        """A read-only connection's commit (design S2, §3.3) rolls back instead and records a
        refusal: the server refused any write already, and the read-only commands end their reads
        with rollback(), so a commit there is a bug to report (one note), never a write."""
        if self.read_only:
            self.rollback()
            from .. import readonly

            readonly.record(f"a commit on {self.description}", outer=1)
            return
        if not self.dialect.is_mysql:
            self.raw.commit()
            return
        self._idle_after_commit = False
        try:
            self.raw.commit()
        except BaseException as exc:
            self._close_unless_answered(exc)
            raise
        self._idle_after_commit = True

    def rollback(self) -> None:
        """MySQL sends a ROLLBACK even when nothing is open (psycopg does not): after a COMMIT that
        returned, with nothing sent since, there is nothing to roll back and the round trip is
        skipped (the pool rolls back every connection it gets back)."""
        if not self.dialect.is_mysql:
            self.raw.rollback()
            return
        if self._idle_after_commit:
            return
        try:
            self.raw.rollback()
        except BaseException as exc:
            self._close_unless_answered(exc)
            raise

    def set_session(self, statements: Sequence[str]) -> None:
        """Session settings (``SET`` statements) that outlast this call with no commit, as a
        read-only connection needs them (``pool.apply_session``, O2 B12): PostgreSQL runs them
        outside a transaction (autocommit, then autocommit as it was), since a rollback would undo
        them; MySQL's session variables outlast the ROLLBACK that ends the call. An open
        transaction is rolled back first."""
        if self._pipeline is not None:
            raise RuntimeError("set_session inside a pipeline")
        self.rollback()
        if self.dialect.is_mysql:
            for statement in statements:
                self._run(statement, (), False)
            self.rollback()
            return
        import psycopg

        before = bool(self.raw.autocommit)
        self.raw.autocommit = True
        try:
            for statement in statements:
                self._run(statement, (), False)
        finally:
            try:
                self.raw.autocommit = before
            except psycopg.Error:
                pass                # a broken connection: the error that broke it goes on

    def close(self) -> None:
        try:
            self.raw.close()
        except Exception:  # noqa: BLE001 - closing a broken connection must not mask the real error
            pass

    @contextmanager
    def transaction(self) -> Iterator["TargetDb"]:
        try:
            yield self
        except BaseException:
            self.rollback()
            raise
        self.commit()


def as_utc(value: Optional[datetime]) -> Optional[datetime]:
    """MySQL DATETIME(6) columns hold UTC as naive values; PostgreSQL returns aware values."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def to_db_time(value: datetime, dialect: Dialect) -> datetime:
    """Bind form of a timestamp: naive UTC for MySQL, aware UTC for PostgreSQL."""
    utc = as_utc(value)
    assert utc is not None
    return utc.replace(tzinfo=None) if dialect.is_mysql else utc
