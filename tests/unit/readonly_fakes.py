# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Recording fakes for the enforcement tests (design §3.7, §3.8): every command runs through
``main.main`` with the production code down to the drivers, and these record what reached them.

- **The drivers.** ``psycopg.connect``, ``mysql.connector.connect`` and ``aurora_dsql_psycopg.connect``
  return recording connections that answer from a small in-memory ``Database`` per state (a few
  ``_dfr_meta`` tables, ``information_schema.tables``, the server functions the tool reads). The
  connections opened by ``target.connect.open_target`` and ``source.dsql_conn._connect`` are the
  production ones: their read-only settings reach the fake, and a read-only session refuses a write
  as the server does (SQLSTATE 25006, ER 1792). Every statement and commit is recorded.
- **AWS.** Real boto3 clients, behind the production hook (``readonly``'s ``_make_api_call``):
  ``botocore.endpoint.Endpoint.make_request`` answers from a responder per state and records
  ``(service, operation)``; the credentials are fixed, so nothing reaches the network.
- **Processes.** Stand-in programs on ``PATH`` (``systemctl``, ``psql``, ``mysql``, ``mariadb``,
  ``journalctl``, ``runuser``, ``sudo``) that write nothing; an audit hook of these tests records the
  argv and the environment of each process start (the production hook judges them).
- **The host.** The instance metadata answers from a table (``host.imds``).

Nothing here judges the tool's SQL in production: ``TOOL_READ_STARTS`` is for the tests, which
judge the statements the tool itself sends by their first keyword.
"""

from __future__ import annotations

import io
import json
import os
import re
import sys
import threading
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import pytest

STATES = ("unconfigured", "not_prepared", "prepared", "running", "frozen", "cutback_unfinished", "dropped",
          "torn_down", "cdc_failed")

# The first words of a statement the tool may send while a read-only command runs (§3.7). SET is a
# session setting; BEGIN and START TRANSACTION only READ ONLY; EXPLAIN never with ANALYZE.
TOOL_READ_STARTS: frozenset[str] = frozenset({"SELECT", "WITH", "SHOW", "EXPLAIN", "SET", "BEGIN READ ONLY",
                                               "START TRANSACTION READ ONLY", "ROLLBACK", "VALUES", "TABLE"})

NOW = datetime.now(timezone.utc).replace(microsecond=0)
CUTOVER = NOW - timedelta(days=1)
KINESIS_CREATED = NOW - timedelta(days=2)
REGION = "us-east-1"
ACCOUNT = "111122223333"
KINESIS_ARN = f"arn:aws:kinesis:{REGION}:{ACCOUNT}:stream/dfr-cdc"
CLUSTER_ID = "abcdefghijklmnopqrstuvwxyz"
CDC_STREAM_ID = "abcd2345efgh6789ijkl0mnopq"
INSTANCE_ID = "i-0aaaaaaaaaaaaaaaa"
TARGET_HOST = "app-fallback.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
PASSWORD_ENV = "DFR_TEST_TARGET_PASSWORD"
RUN_USER = "dfr_run"
ADMIN_USER = "admin"
SHARD = "shardId-000000000000"
MYSQL_VERSION_LINE = "mysql  Ver 8.0.40 for Linux on x86_64 (MySQL Community Server - GPL)"


# --------------------------------------------------------------------------- the recorder


@dataclass
class Recorder:
    """What one command reached. ``statements`` and ``commits`` from the drivers' fakes, ``aws``
    from the endpoint behind the hook, ``processes`` and ``clients`` from this module's audit hook,
    ``refusals`` from ``readonly.refusals`` after the run."""

    statements: list[tuple[str, str]] = field(default_factory=list)   # (connection, sql)
    values: list[tuple[Any, ...]] = field(default_factory=list)       # each statement's parameters
    commits: list[str] = field(default_factory=list)                  # connections that committed
    commit_sites: list[str] = field(default_factory=list)             # the tool's lines that committed
    aws: list[tuple[str, str]] = field(default_factory=list)          # (service, operation)
    refusals: list[str] = field(default_factory=list)
    processes: list[list[str]] = field(default_factory=list)          # argv of every start in the mode
    written_processes: list[list[str]] = field(default_factory=list)  # and outside it (a write command)
    clients: list[tuple[list[str], dict[str, str]]] = field(default_factory=list)   # shell clients
    connections: list["FakeConnection"] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def writes(self) -> list[tuple[str, str]]:
        """The statements that do not start with a read (``TOOL_READ_STARTS``), but the record of a
        command in progress (``in_progress_writes``): a row kept while it runs, taken away at its
        end, as the activity log's line is kept (rank 2 (2) of the CLI benchmark of 2026-12-09)."""
        kept = set(self.in_progress_writes())
        return [(where, sql) for n, (where, sql) in enumerate(self.statements) if not reads(sql) and n not in kept]

    def in_progress_writes(self) -> list[int]:
        """The positions of the statements that write or delete a row ``in_progress:<kind>`` of
        ``status_cache`` (``meta/operation``)."""
        from dsql_fallback_replicator.meta.operation import KEY_PREFIX

        return [n for n, ((_, sql), values) in enumerate(zip(self.statements, self.values))
                if not reads(sql) and "status_cache" in sql and values and isinstance(values[0], str)
                and values[0].startswith(KEY_PREFIX)]


def _site() -> str:
    """The tool's frames that reached a driver call, innermost last (``cli/init_cmd.py:812 > ...``)."""
    frames = []
    frame = sys._getframe(2)
    marker = f"{os.sep}dsql_fallback_replicator{os.sep}"
    while frame is not None:
        name = frame.f_code.co_filename
        if marker in name and not name.endswith(f"target{os.sep}db.py"):
            frames.append(f"{name.split(marker, 1)[1]}:{frame.f_lineno} {frame.f_code.co_name}")
        frame = frame.f_back  # type: ignore[assignment]
    return " < ".join(frames[:6])


def first_words(sql: str) -> str:
    """The statement's leading keywords, upper case, comments and parentheses skipped."""
    text = re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S).strip().lstrip("(").strip()
    return " ".join(text.split()[:3]).upper()


def reads(sql: str) -> bool:
    """A statement the tool may send in a read-only command: its first keyword is one of
    ``TOOL_READ_STARTS`` (BEGIN and START TRANSACTION only READ ONLY), and EXPLAIN without ANALYZE."""
    words = first_words(sql)
    head = words.split(" ", 1)[0] if words else ""
    if head == "EXPLAIN":
        return "ANALYZE" not in words
    if head in ("BEGIN", "START"):
        return any(words.startswith(start) for start in TOOL_READ_STARTS if start.startswith(head))
    return head in TOOL_READ_STARTS


_current: Optional[Recorder] = None
_hook_installed = False


def _process_hook(event: str, args: tuple[Any, ...]) -> None:
    recorder = _current
    if recorder is None or event != "subprocess.Popen":
        return
    executable, argv, _cwd, env = (tuple(args) + (None, None, None, None))[:4]
    words = [os.fsdecode(a) if isinstance(a, (bytes, os.PathLike)) else str(a)
             for a in (argv if isinstance(argv, (list, tuple)) else [argv] if argv is not None else [])]
    name = os.path.basename(words[0]) if words else str(executable)
    from dsql_fallback_replicator import readonly

    if name in ("psql", "mysql", "mariadb") and not (len(words) == 2 and words[1] == "--version"):
        recorder.clients.append((words, dict(env) if isinstance(env, Mapping) else dict(os.environ)))
    if readonly.active() is not None:     # not main's build lookup before the mode, nor a write's
        recorder.processes.append(words)
    else:
        recorder.written_processes.append(words)


def recording(recorder: Recorder) -> None:
    """Make ``recorder`` the one this module's audit hook records into (installed once)."""
    global _current, _hook_installed
    if not _hook_installed:
        sys.addaudithook(_process_hook)
        _hook_installed = True
    _current = recorder


def stop_recording() -> None:
    global _current
    _current = None


def watchdog(request: pytest.FixtureRequest, seconds: float) -> Iterator[None]:
    """A test that hangs (a question read again and again, a loop that never stops) ends the whole
    run after ``seconds`` with every thread's traceback, written to a copy of the real stderr:
    pytest's capture would swallow it (as ``test_readonly_guard``'s)."""
    import faulthandler

    capture = request.config.pluginmanager.getplugin("capturemanager")
    if capture is None:
        fd = os.dup(2)
    else:
        with capture.global_and_fixture_disabled():
            fd = os.dup(2)
    faulthandler.dump_traceback_later(seconds, exit=True, file=fd)
    try:
        yield
    finally:
        faulthandler.cancel_dump_traceback_later()
        os.close(fd)


def host_files(root: Path) -> dict[str, bytes]:
    """Every file under ``root`` and its bytes, the activity log and the stand-in programs aside:
    what a command changed on the host, judged without the production hook."""
    found: dict[str, bytes] = {}
    for directory, _, names in os.walk(root):
        for name in names:
            path = Path(directory) / name
            if name.startswith("activity.log") or path.parent == root / "bin":
                continue
            found[str(path.relative_to(root))] = path.read_bytes()
    return found


# --------------------------------------------------------------------------- the databases


def _meta_columns() -> dict[str, list[tuple[str, Any]]]:
    """``_dfr_meta``'s tables and their columns with the defaults the DDL gives (0, false, 60)."""
    from dsql_fallback_replicator.meta.schema import ddl_script
    from dsql_fallback_replicator.target.dialect import POSTGRESQL

    tables: dict[str, list[tuple[str, Any]]] = {}
    current: Optional[str] = None
    for line in ddl_script(POSTGRESQL).splitlines():
        found = re.match(r"CREATE TABLE IF NOT EXISTS _dfr_meta\.(\w+)", line)
        if found:
            current = found.group(1)
            tables[current] = []
            continue
        if current is None:
            continue
        if line.startswith(")"):
            current = None
            continue
        column = re.match(r"\s+(\w+)\s+(\S+)", line)
        if not column or column.group(1).upper() in ("PRIMARY", "UNIQUE"):
            continue
        default = re.search(r"DEFAULT (\S+)", line)
        value: Any = None
        if default:
            text = default.group(1).rstrip(",")
            value = {"false": False, "true": True, "'{}'": [], "now()": NOW, "'pending'": "pending"}.get(
                text, int(text) if text.isdigit() else None)
        tables[current].append((column.group(1), value))
    return tables


META_COLUMNS = _meta_columns()


@dataclass
class Database:
    """One server's tables, as rows of column -> value. ``tables`` keys: ``schema.table``."""

    name: str                                   # "target" or "dsql"
    mysql: bool = False
    tables: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    schemas: set[str] = field(default_factory=set)
    version: str = "16.4"
    # The catalog queries (joins of pg_catalog, information_schema.columns ...) answered as given:
    # (a regular expression the statement matches, its rows).
    canned: list[tuple[str, list[tuple[Any, ...]]]] = field(default_factory=list)
    next_id: int = 100                          # the ids a write's RETURNING id gives

    def add_meta(self) -> None:
        self.schemas.add("_dfr_meta")
        for table in META_COLUMNS:
            self.tables.setdefault(f"_dfr_meta.{table}", [])

    def insert(self, table: str, **values: Any) -> dict[str, Any]:
        """A row of ``_dfr_meta.<table>`` (``table`` without the schema) or of ``schema.table``,
        with the DDL's defaults for the columns not given."""
        key = table if "." in table else f"_dfr_meta.{table}"
        row = {name: default for name, default in META_COLUMNS.get(key.split(".", 1)[1], [])} if \
            key.startswith("_dfr_meta.") else {}
        row.update(values)
        self.tables.setdefault(key, []).append(row)
        self.schemas.add(key.split(".", 1)[0])
        return row


class ReadOnlyRefused(Exception):
    """The fake server refused a write on a read-only session."""


# The leading keywords that change something on a server (anything not a read is judged by the
# tests; these are the ones the fake server refuses on a read-only session, as the real one does).
_WRITE_HEADS = frozenset({"INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER", "TRUNCATE", "GRANT", "REVOKE",
                          "REPLACE", "MERGE", "COPY", "CALL", "DO", "VACUUM", "REINDEX", "CLUSTER", "COMMENT",
                          "LOCK", "REFRESH", "SECURITY", "IMPORT", "LOAD", "RENAME", "OPTIMIZE", "REPAIR"})


@dataclass
class _Bound:
    text: str                                   # the statement with each value as \x00N\x00
    values: list[Any]


_LITERAL = re.compile(r"'((?:[^'\\]|\\.|'')*)'")


def _bind(sql: str, params: Sequence[Any], *, mysql: bool) -> _Bound:
    """Placeholders ($n, %s) and quoted literals as value slots, so that the rest can be parsed."""
    values: list[Any] = []

    def slot(value: Any) -> str:
        values.append(value)
        return f"\x00{len(values) - 1}\x00"

    def literal(found: re.Match[str]) -> str:
        body = found.group(1)
        if mysql:
            body = re.sub(r"\\(.)", lambda m: {"n": "\n", "t": "\t", "0": "\0"}.get(m.group(1), m.group(1)), body)
        return slot(body.replace("''", "'"))

    text = _LITERAL.sub(literal, sql)
    if params:
        given = list(params)
        text = re.sub(r"\$(\d+)", lambda m: slot(given[int(m.group(1)) - 1]), text)
        position = iter(given)
        text = re.sub(r"%s", lambda m: slot(next(position)), text)
    return _Bound(" ".join(text.split()), values)


def _value(token: str, bound: _Bound) -> Any:
    token = token.strip()
    found = re.fullmatch(r"\x00(\d+)\x00", token)
    if found:
        return bound.values[int(found.group(1))]
    if re.fullmatch(r"-?\d+", token):
        return int(token)
    if token.upper() in ("TRUE", "FALSE"):
        return token.upper() == "TRUE"
    if token.upper() == "NULL":
        return None
    return token


def _split(text: str, separator: str = ",") -> list[str]:
    """``text`` split at ``separator`` outside parentheses (``separator`` a word: AND)."""
    parts: list[str] = []
    depth, start, i = 0, 0, 0
    word = separator.isalpha()
    while i < len(text):
        char = text[i]
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif depth == 0:
            if word and text[i:i + len(separator) + 2].upper() == f" {separator} ":
                parts.append(text[start:i])
                start = i = i + len(separator) + 2
                continue
            if not word and char == separator:
                parts.append(text[start:i])
                start = i + 1
        i += 1
    parts.append(text[start:])
    return [part.strip() for part in parts if part.strip()]


def _clause(text: str, keyword: str, ends: Sequence[str]) -> tuple[str, str]:
    """The part of ``text`` after ``keyword`` (at depth 0) up to the first of ``ends``; and the rest."""
    upper = text.upper()
    depth = 0
    for i, char in enumerate(text):
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif depth == 0 and upper.startswith(f" {keyword} ", i):
            rest = text[i + len(keyword) + 2:]
            rest_upper = rest.upper()
            cut = len(rest)
            level = 0
            for j, c in enumerate(rest):
                if c == "(":
                    level += 1
                elif c == ")":
                    level -= 1
                elif level == 0 and any(rest_upper.startswith(f" {end} ", j) or rest_upper.startswith(f" {end}", j)
                                        and j + len(end) + 1 == len(rest) for end in ends):
                    cut = j
                    break
            return rest[:cut].strip(), text[:i] + " " + rest[cut:]
    return "", text


def _name(text: str) -> str:
    return re.sub(r'["`]', "", text.strip()).lower()


def _column(expression: str) -> Optional[str]:
    """The column an expression names, when it is one (``t.col``, ``"col"``, ``col AS x``)."""
    found = re.fullmatch(r'(?:[\w"`]+\.)?["`]?(\w+)["`]?', expression.strip())
    return found.group(1).lower() if found else None


def _alias(expression: str) -> tuple[str, str]:
    found = re.fullmatch(r"(.*?)\s+(?:AS\s+)?([A-Za-z_]\w*)", expression.strip(), flags=re.I)
    if found and not re.search(r"\b(?:FROM|AND|OR|DESC|ASC|NULL)$", expression.strip(), flags=re.I) and \
            "(" not in found.group(2) and found.group(1).strip() and not found.group(1).strip().endswith(("(", ",")):
        if found.group(1).count("(") == found.group(1).count(")"):
            return found.group(1).strip(), found.group(2)
    return expression.strip(), expression.strip()


@dataclass
class Session:
    """One connection's server-side state."""

    user: str
    read_only: bool = False                     # the session's setting (PGOPTIONS, SET SESSION ...)
    begin_read_only: bool = False               # psycopg's read_only: each transaction BEGIN READ ONLY
    autocommit: bool = False
    settings: dict[str, Any] = field(default_factory=dict)     # SET name = value, by lower-case name


@dataclass
class Result:
    columns: Optional[list[str]]
    rows: list[tuple[Any, ...]]
    rowcount: int


class Engine:
    """Answers a statement from a ``Database``: simple SELECTs of one table with column lists,
    WHERE equality, IN, IS NULL, ORDER BY, LIMIT, count/max/min; information_schema.tables and
    schemata; the server functions the tool reads. Anything else reads nothing."""

    def __init__(self, database: Database) -> None:
        self.db = database

    def run(self, sql: str, params: Sequence[Any], session: Session) -> Result:
        words = first_words(sql)
        head = words.split(" ", 1)[0] if words else ""
        if head in _WRITE_HEADS or (head == "WITH" and re.search(r"\b(INSERT|UPDATE|DELETE)\b", sql, re.I)):
            if session.read_only or session.begin_read_only:
                raise ReadOnlyRefused(head)
            # Not applied: a write command's statement is recorded; RETURNING answers one row
            # (a new id for "id"), as a write of one row would.
            returning = re.search(r"\bRETURNING\s+(.+)$", sql, flags=re.I | re.S)
            if returning:
                self.db.next_id += 1
                names = [_column(part) or part for part in _split(returning.group(1))]
                return Result(names, [tuple(self.db.next_id if n == "id" else None for n in names)], 1)
            return Result(None, [], 1)
        if head == "SET":
            if re.search(r"SESSION\s+TRANSACTION\s+READ\s+ONLY", sql, re.I) or \
                    re.search(r"default_transaction_read_only\s*(=|TO)\s*'?on", sql, re.I):
                session.read_only = True
            bound = _bind(sql, params, mysql=self.db.mysql)
            body = re.sub(r"^\s*SET\s+(SESSION\s+|LOCAL\s+)?", "", bound.text, flags=re.I)
            for part in _split(body):
                found = re.fullmatch(r"(?:@@(?:session\.)?)?([\w.]+)\s*(?:=|\s+TO\s+)\s*(.+)", part, flags=re.I)
                if found:
                    session.settings[found.group(1).lower()] = _value(found.group(2), bound)
            return Result(None, [], 0)
        if head in ("BEGIN", "START", "ROLLBACK", "COMMIT", "SAVEPOINT", "RELEASE"):
            return Result(None, [], 0)
        if head == "SHOW":
            return self._show(sql, session)
        if head == "EXPLAIN":
            return Result(["QUERY PLAN"], [("Result",)], 1)
        if head in ("SELECT", "WITH", "VALUES", "TABLE"):
            for pattern, rows in self.db.canned:
                if re.search(pattern, sql):
                    width = len(rows[0]) if rows else 1
                    return Result([f"c{i}" for i in range(width)], list(rows), len(rows))
            return self._select(_bind(sql, params, mysql=self.db.mysql), session)
        return Result(None, [], 0)

    def _show(self, sql: str, session: Session) -> Result:
        text = sql.strip().lower()
        if "transaction_read_only" in text:
            return Result(["transaction_read_only"], [("on" if session.read_only else "off",)], 1)
        if "ssl_cipher" in text:
            return Result(["Variable_name", "Value"], [("Ssl_cipher", "TLS_AES_256_GCM_SHA384")], 1)
        if "server_version" in text:
            return Result(["server_version"], [(self.db.version,)], 1)
        return Result(["value"], [], 0)

    # ------------------------------------------------------------------ SELECT

    def _select(self, bound: _Bound, session: Session) -> Result:
        text = " " + bound.text.strip().rstrip(";")
        if text.upper().startswith(" WITH ") or re.search(r"\(\s*SELECT\b", text, re.I) or \
                re.search(r"\bUNION\b", text, re.I):
            return Result(["?"], [], 0)
        body = re.sub(r"^\s*SELECT\s+(DISTINCT\s+)?", " ", text, flags=re.I)
        ends = ("FROM", "WHERE", "GROUP BY", "ORDER BY", "LIMIT", "FOR UPDATE", "FOR SHARE", "LOCK IN", "OFFSET",
                "HAVING")
        select_list, rest = self._head(body, ends)
        source, rest = _clause(rest, "FROM", ends[1:])
        where, rest = _clause(rest, "WHERE", ends[2:])
        group, rest = _clause(rest, "GROUP BY", ends[3:])
        order, rest = _clause(rest, "ORDER BY", ends[4:])
        limit, rest = _clause(rest, "LIMIT", ends[5:])
        expressions = [_alias(part) for part in _split(select_list)]
        columns = [alias for _, alias in expressions]
        if not source:
            row = tuple(self._scalar(expr, {}, bound, session) for expr, _ in expressions)
            return Result(columns, [row], 1)
        rows = self._rows(source, where, bound)
        if rows is None:
            return Result(columns, [], 0)
        aggregate = any(re.match(r"(count|max|min|sum|bool_or|bool_and|coalesce\(\s*(max|min|sum|count))\s*\(",
                                 expr, re.I) for expr, _ in expressions)
        if group:
            keys = [_column(part) for part in _split(group)]
            groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
            for row in rows:
                groups.setdefault(tuple(row.get(k or "") for k in keys), []).append(row)
            out = [tuple(self._aggregate(expr, members, bound, session) for expr, _ in expressions)
                   for members in groups.values()]
        elif aggregate:
            out = [tuple(self._aggregate(expr, rows, bound, session) for expr, _ in expressions)]
        else:
            if order:
                for part in reversed(_split(order)):
                    name = _column(re.sub(r"\s+(ASC|DESC)$", "", part, flags=re.I))
                    descending = part.upper().endswith(" DESC")
                    rows = sorted(rows, key=lambda r: (r.get(name or "") is None, r.get(name or "") or 0),
                                  reverse=descending)
            out = [tuple(self._scalar(expr, row, bound, session) for expr, _ in expressions) for row in rows]
        if limit:
            count = _value(_split(limit)[0].split()[0], bound)
            if isinstance(count, int):
                out = out[:count]
        return Result(columns, out, len(out))

    @staticmethod
    def _head(body: str, ends: Sequence[str]) -> tuple[str, str]:
        upper, depth = body.upper(), 0
        for i, char in enumerate(body):
            if char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
            elif depth == 0 and any(upper.startswith(f" {end} ", i) for end in ends):
                return body[:i].strip(), body[i:]
        return body.strip(), ""

    def _rows(self, source: str, where: str, bound: _Bound) -> Optional[list[dict[str, Any]]]:
        if re.search(r"\bJOIN\b|,", source, re.I):
            return None
        parts = source.split()
        name = _name(parts[0]) if parts else ""
        if name in ("information_schema.tables", "information_schema.schemata"):
            rows: list[dict[str, Any]] = (
                [{"table_schema": key.split(".", 1)[0], "table_name": key.split(".", 1)[1], "table_type": "BASE TABLE"}
                 for key in self.db.tables] if name.endswith("tables")
                else [{"schema_name": schema} for schema in sorted(self.db.schemas)])
        elif "." in name and not name.startswith(("information_schema.", "pg_catalog.", "performance_schema.",
                                                   "mysql.", "sys.")):
            found = self.db.tables.get(name)
            if found is None:
                return []
            rows = found
        else:
            return None
        return [row for row in rows if self._matches(where, row, bound)]

    def _matches(self, where: str, row: Mapping[str, Any], bound: _Bound) -> bool:
        if not where:
            return True
        for predicate in _split(where, "AND"):
            found = re.fullmatch(r"(.+?)\s*(=|<>|!=)\s*(.+)", predicate)
            if found and _column(found.group(1)) is not None and not found.group(3).strip().startswith("("):
                name = _column(found.group(1)) or ""
                if name not in row:
                    continue
                left, right = row.get(name), _value(found.group(3), bound)
                if isinstance(right, str) and not re.fullmatch(r"\x00\d+\x00", found.group(3).strip()) and \
                        _column(right) is not None and right.lower() not in row:
                    continue            # a function or an expression: not judged
                if isinstance(left, bool) or isinstance(right, bool):
                    equal = bool(left) == bool(right)
                else:
                    equal = left == right or str(left) == str(right)
                if equal != (found.group(2) == "="):
                    return False
                continue
            found = re.fullmatch(r"(.+?)\s+(NOT\s+)?IN\s*\((.*)\)", predicate, flags=re.I)
            if found and _column(found.group(1)) in row:
                values = [_value(v, bound) for v in _split(found.group(3))]
                inside = row.get(_column(found.group(1)) or "") in values
                if inside == bool(found.group(2)):
                    return False
                continue
            found = re.fullmatch(r"(.+?)\s+IS\s+(NOT\s+)?NULL", predicate, flags=re.I)
            if found and _column(found.group(1)) in row:
                missing = row.get(_column(found.group(1)) or "") is None
                if missing == bool(found.group(2)):
                    return False
        return True

    def _aggregate(self, expression: str, rows: Sequence[Mapping[str, Any]], bound: _Bound, session: Session) -> Any:
        found = re.fullmatch(r"(?:coalesce\(\s*)?(count|max|min|sum)\s*\((.*?)\)(?:\s*,\s*(.+?)\))?", expression,
                             flags=re.I)
        if not found:
            return self._scalar(expression, rows[0] if rows else {}, bound, session)
        kind, inner = found.group(1).lower(), found.group(2).strip()
        if kind == "count":
            if inner in ("*", "1"):
                return len(rows)
            name = _column(re.sub(r"^DISTINCT\s+", "", inner, flags=re.I))
            return sum(1 for row in rows if row.get(name or "") is not None)
        name = _column(inner)
        values = [row.get(name or "") for row in rows if row.get(name or "") is not None]
        if not values:
            fallback = found.group(3)
            return _value(fallback, bound) if fallback else (0 if kind == "sum" else None)
        return {"max": max, "min": min, "sum": sum}[kind](values)

    def _scalar(self, expression: str, row: Mapping[str, Any], bound: _Bound, session: Session) -> Any:
        expression = expression.strip()
        while expression.startswith("(") and expression.endswith(")") and \
                _split(expression[1:-1]) == [expression[1:-1].strip()] and expression[1:-1].count("(") == \
                expression[1:-1].count(")"):
            expression = expression[1:-1].strip()
        cast_to = re.search(r"::([\w ]+)(\[\])?$", expression)
        cast = re.fullmatch(r"CAST\((.*)\s+AS\s+([\w() ]+)\)", expression, flags=re.I)
        if cast_to:
            expression, kind = expression[:cast_to.start()].strip(), cast_to.group(1).strip().lower()
        elif cast:
            expression, kind = cast.group(1).strip(), cast.group(2).strip().lower()
        else:
            kind = ""
        value = self._uncast(expression, row, bound, session)
        if kind in ("int", "int2", "int4", "int8", "integer", "bigint", "smallint", "signed") and value is not None:
            try:
                return int(value)
            except (TypeError, ValueError):
                return value
        if kind in ("text", "varchar", "char", "char(36)") and value is not None and not isinstance(value, str):
            return str(value)
        return value

    def _uncast(self, expression: str, row: Mapping[str, Any], bound: _Bound, session: Session) -> Any:
        name = _column(expression)
        if name is not None and name in row:
            return row[name]
        slot = re.fullmatch(r"\x00(\d+)\x00", expression)
        if slot:
            return bound.values[int(slot.group(1))]
        if re.fullmatch(r"-?\d+", expression):
            return int(expression)
        lower = expression.lower()
        found = re.fullmatch(r"to_regclass\((.+)\)", lower)
        if found:
            target = _value(expression[expression.index("(") + 1:-1], bound)
            return target if isinstance(target, str) and _name(target) in self.db.tables else None
        found = re.search(r"(?:now\(\)\s*-\s*|microsecond,\s*)(\w+)", lower)
        if found and ("epoch" in lower or "timestampdiff" in lower):
            moment = row.get(found.group(1))
            if not isinstance(moment, datetime):
                return None
            return ((NOW.replace(tzinfo=None) if moment.tzinfo is None else NOW) - moment).total_seconds()
        if re.fullmatch(r"(now|utc_timestamp|current_timestamp|clock_timestamp|statement_timestamp|"
                        r"transaction_timestamp|localtimestamp|sysdate)(\(\d*\))?", lower):
            return NOW if not self.db.mysql else NOW.replace(tzinfo=None)
        if lower == "last_insert_id()":
            return self.db.next_id
        if lower in ("pg_is_in_recovery()",):
            return False
        if lower.startswith("@@global.read_only") or lower.startswith("@@global.innodb_read_only") or \
                lower.startswith("@@read_only") or lower.startswith("@@innodb_read_only"):
            return 0
        if "transaction_read_only" in lower:
            return (1 if self.db.mysql else "on") if session.read_only else (0 if self.db.mysql else "off")
        if lower.startswith(("current_user", "session_user", "user()", "current_role")):
            return session.user
        if lower in ("version()", "@@version", "@@global.version"):
            return (self.db.version if self.db.mysql else f"PostgreSQL {self.db.version} on x86_64")
        if lower.startswith(("@@aurora_version", "aurora_version(")):
            return "3.08.0"
        if lower.startswith(("pg_try_advisory_lock", "pg_advisory_lock", "get_lock", "release_lock",
                             "pg_advisory_unlock", "is_free_lock")):
            return True if not self.db.mysql else 1
        if lower in ("pg_backend_pid()", "connection_id()"):
            return 4242                          # the session that holds a command's lock (meta/operation)
        if lower.startswith("is_used_lock("):
            return None                          # no other session holds it
        if lower.startswith(("has_", "pg_has_role")):
            return True
        if lower.startswith(("current_database()", "database()", "schema()")):
            return "app" if not self.db.mysql else None
        if lower.startswith("current_setting("):
            setting = _value(expression[expression.index("(") + 1:-1].split(",")[0], bound)
            if str(setting).lower() in session.settings:
                return str(session.settings[str(setting).lower()])
            return {"transaction_read_only": "on" if session.read_only else "off", "timezone": "UTC",
                    "server_version_num": "160004", "server_version": self.db.version,
                    "extra_float_digits": "1", "session_replication_role": "origin",
                    "transaction_isolation": "read committed"}.get(str(setting).lower())
        if lower.startswith("@@"):
            name = re.sub(r"^@@(session\.)?", "", lower)
            if name in session.settings:
                return session.settings[name]
            return {"@@session.time_zone": "+00:00", "@@time_zone": "+00:00", "@@autocommit": 0,
                    "@@character_set_client": "utf8mb4", "@@lower_case_table_names": 0,
                    "@@global.binlog_format": "ROW", "@@binlog_format": "ROW", "@@log_bin": 1,
                    "@@global.log_bin": 1, "@@log_bin_trust_function_creators": 0,
                    "@@max_allowed_packet": 67108864, "@@global.max_allowed_packet": 67108864,
                    "@@sql_mode": "STRICT_TRANS_TABLES", "@@session.sql_mode": "STRICT_TRANS_TABLES",
                    "@@session.transaction_isolation": "READ-COMMITTED",
                    "@@transaction_isolation": "READ-COMMITTED",
                    "@@session.foreign_key_checks": 1, "@@session.autocommit": 0, "@@global.foreign_key_checks": 1,
                    "@@session.character_set_client": "utf8mb4"}.get(lower)
        if lower.startswith("pg_postmaster_start_time"):
            return NOW - timedelta(days=3)
        if lower in ("1", "true"):
            return 1
        return None


# --------------------------------------------------------------------------- the connections


class FakeCursor:
    """A psycopg cursor's surface as ``TargetDb`` uses it."""

    def __init__(self, connection: "FakeConnection") -> None:
        self.connection = connection
        self.description: Optional[list[tuple[str]]] = None
        self.rowcount = -1
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: Any, params: Any = None) -> "FakeCursor":
        result = self.connection.run(sql if isinstance(sql, str) else bytes(sql).decode(), tuple(params or ()))
        self.description = [(name,) for name in result.columns] if result.columns is not None else None
        self._rows, self.rowcount = list(result.rows), result.rowcount
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows, self._rows = self._rows, []
        return rows

    def fetchone(self) -> Optional[tuple[Any, ...]]:
        return self._rows.pop(0) if self._rows else None

    def close(self) -> None:
        pass

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


class _Info:
    def __init__(self, connection: "FakeConnection") -> None:
        self._connection = connection

    @property
    def transaction_status(self) -> Any:
        import psycopg

        return psycopg.pq.TransactionStatus.IDLE

    server_version = 160004

    def parameter_status(self, name: str) -> Optional[bytes]:
        return {"TimeZone": b"UTC", "server_version": b"16.4"}.get(name)


class _Adapters:
    def register_loader(self, *args: Any) -> None:
        pass

    def register_dumper(self, *args: Any) -> None:
        pass


class _Pipeline:
    def __enter__(self) -> "_Pipeline":
        return self

    def __exit__(self, *exc: Any) -> None:
        pass

    def sync(self) -> None:
        pass


class FakeConnection:
    """A recording driver connection (psycopg's or mysql-connector's surface, as ``TargetDb`` uses
    it) on a ``Database``. A read-only session refuses a write as the server does."""

    def __init__(self, recorder: Recorder, database: Database, label: str, kwargs: Mapping[str, Any]) -> None:
        self.recorder, self.database, self.label, self.kwargs = recorder, database, label, dict(kwargs)
        self.session = Session(user=str(kwargs.get("user") or ""), autocommit=bool(kwargs.get("autocommit", False)))
        options = str(kwargs.get("options") or "")
        if re.search(r"default_transaction_read_only\s*=\s*on", options):
            self.session.read_only = True
        self.engine = Engine(database)
        self.closed = False
        self.info = _Info(self)
        self.adapters = _Adapters()
        # mysql-connector's surface.
        from mysql.connector.conversion import MySQLConverter

        self.python_charset = "utf8"
        self.converter = MySQLConverter("utf8mb4")
        self.sql_mode = ""
        self._mysql_rows: list[tuple[Any, ...]] = []
        recorder.connections.append(self)

    # psycopg's read_only and autocommit attributes
    @property
    def read_only(self) -> bool:
        return self.session.begin_read_only

    @read_only.setter
    def read_only(self, value: bool) -> None:
        self.session.begin_read_only = bool(value)

    @property
    def autocommit(self) -> bool:
        return self.session.autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self.session.autocommit = bool(value)

    @property
    def read_only_session(self) -> bool:
        """What the server would answer to SHOW transaction_read_only (or the transaction's read only)."""
        return self.session.read_only or self.session.begin_read_only

    def run(self, sql: str, params: Sequence[Any]) -> Result:
        with self.recorder.lock:
            self.recorder.statements.append((self.label, sql))
            self.recorder.values.append(tuple(params))
        try:
            return self.engine.run(sql, params, self.session)
        except ReadOnlyRefused:
            if self.database.mysql:
                from mysql.connector.errors import DatabaseError

                raise DatabaseError(msg="Cannot execute statement in a READ ONLY transaction.", errno=1792,
                                    sqlstate="25006") from None
            import psycopg

            raise psycopg.errors.ReadOnlySqlTransaction(
                f"cannot execute {first_words(sql).split(' ')[0]} in a read-only transaction") from None

    def cursor(self, *args: Any, **kwargs: Any) -> FakeCursor:
        return FakeCursor(self)

    def execute(self, sql: str, params: Any = None) -> FakeCursor:
        return self.cursor().execute(sql, params)

    def pipeline(self) -> _Pipeline:
        return _Pipeline()

    def commit(self) -> None:
        with self.recorder.lock:
            self.recorder.commits.append(self.label)
            self.recorder.commit_sites.append(_site())

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True

    # mysql-connector
    def cmd_query(self, statement: bytes) -> dict[str, Any]:
        result = self.run(bytes(statement).decode("utf8"), ())
        if result.columns is None:
            return {"affected_rows": result.rowcount}
        self._mysql_rows = list(result.rows)
        return {"columns": [(name,) for name in result.columns]}

    def get_rows(self) -> tuple[list[tuple[Any, ...]], dict[str, Any]]:
        rows, self._mysql_rows = self._mysql_rows, []
        return rows, {}

    def is_connected(self) -> bool:
        return not self.closed

    def ping(self, *args: Any, **kwargs: Any) -> None:
        pass


# --------------------------------------------------------------------------- AWS


class _Http:
    def __init__(self, status: int) -> None:
        self.status_code = status
        self.headers: dict[str, str] = {}
        self.content = b""
        self.text = ""
        self.raw = None


@dataclass
class Aws:
    """The answers of the AWS reads (by operation); an operation not here answers an error."""

    kinesis_status: str = "ACTIVE"
    cdc_status: str = "ACTIVE"
    kinesis_missing: bool = False
    records_served: bool = False                # the one CDC record went out (GetRecords)

    def answer(self, service: str, operation: str, params: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        if service == "kinesis":
            if self.kinesis_missing:
                return 400, {"Error": {"Code": "ResourceNotFoundException", "Message": "Stream dfr-cdc not found"}}
            if operation == "DescribeStreamSummary":
                return 200, {"StreamDescriptionSummary": {
                    "StreamName": "dfr-cdc", "StreamARN": KINESIS_ARN, "StreamStatus": self.kinesis_status,
                    "StreamModeDetails": {"StreamMode": "PROVISIONED"}, "RetentionPeriodHours": 168,
                    "StreamCreationTimestamp": KINESIS_CREATED, "EnhancedMonitoring": [], "EncryptionType": "KMS",
                    "OpenShardCount": 1, "ConsumerCount": 0, "MaxRecordSizeInKiB": 10240}}
            if operation == "ListShards":
                return 200, {"Shards": [{"ShardId": SHARD, "HashKeyRange": {
                    "StartingHashKey": "0", "EndingHashKey": "340282366920938463463374607431768211455"},
                    "SequenceNumberRange": {"StartingSequenceNumber": "1"}}]}
            if operation == "GetShardIterator":
                self.records_served = False         # each read of the shard finds the record again
                return 200, {"ShardIterator": "iterator-1"}
            if operation == "GetRecords":
                # One change of app.orders after the cut over, then nothing new.
                if not self.records_served:
                    self.records_served = True
                    from .cdc_records import change

                    data = change("app.orders", "u", {"id": 2, "note": "changed"}, int(NOW.timestamp() * 1e9))
                    data = data.replace(b'"exampleclusterid0123456789"', f'"{CLUSTER_ID}"'.encode())
                    return 200, {"Records": [{"SequenceNumber": "49650000000000000002", "Data": data,
                                              "PartitionKey": "app.orders", "ApproximateArrivalTimestamp": NOW}],
                                 "NextShardIterator": "iterator-2", "MillisBehindLatest": 0}
                return 200, {"Records": [], "NextShardIterator": "iterator-2", "MillisBehindLatest": 0}
            if operation == "ListStreamConsumers":
                return 200, {"Consumers": []}
        if service == "dsql":
            stream = {"clusterIdentifier": CLUSTER_ID, "streamIdentifier": CDC_STREAM_ID,
                      "arn": f"arn:aws:dsql:{REGION}:{ACCOUNT}:cluster/{CLUSTER_ID}/stream/{CDC_STREAM_ID}",
                      "status": self.cdc_status, "creationTime": KINESIS_CREATED, "ordering": "UNORDERED",
                      "format": "JSON", "targetDefinition": {"kinesis": {"streamArn": KINESIS_ARN}}}
            if self.cdc_status == "FAILED":
                stream["statusReason"] = {"error": "the Kinesis stream's key policy denies DSQL"}
            if operation == "GetStream":
                return 200, stream
            if operation == "ListStreams":
                return 200, {"streams": [{key: stream[key] for key in
                                          ("clusterIdentifier", "streamIdentifier", "arn", "status", "creationTime")}]}
            if operation == "GetCluster":
                return 200, {"identifier": CLUSTER_ID, "arn": f"arn:aws:dsql:{REGION}:{ACCOUNT}:cluster/{CLUSTER_ID}",
                             "status": "ACTIVE", "creationTime": KINESIS_CREATED, "deletionProtectionEnabled": True}
        if service == "sts" and operation == "GetCallerIdentity":
            return 200, {"UserId": "AROAEXAMPLE:i", "Account": ACCOUNT,
                         "Arn": f"arn:aws:sts::{ACCOUNT}:assumed-role/dfr-host/{INSTANCE_ID}"}
        if service == "secretsmanager" and operation == "GetSecretValue":
            return 200, {"ARN": "arn", "Name": "dfr", "SecretString": json.dumps({"username": RUN_USER,
                                                                                  "password": "secret"})}
        return 400, {"Error": {"Code": "AccessDeniedException", "Message": f"{operation} is not in this fake"}}


def install_aws(monkeypatch: pytest.MonkeyPatch, recorder: Recorder, aws: Aws) -> None:
    """Real boto3 clients whose endpoint answers from ``aws``, behind the production hook; fixed
    credentials, so nothing reaches the network or a credential provider."""
    import botocore.credentials
    import botocore.endpoint
    import botocore.session

    def make_request(self: Any, operation_model: Any, request_dict: Any) -> tuple[_Http, dict[str, Any]]:
        service = operation_model.service_model.service_name
        operation = operation_model.name
        with recorder.lock:
            recorder.aws.append((service, operation))
        status, parsed = aws.answer(service, operation, request_dict.get("body") or {})
        parsed.setdefault("ResponseMetadata", {"HTTPStatusCode": status, "RequestId": "fake", "HTTPHeaders": {}})
        return _Http(status), parsed

    monkeypatch.setattr(botocore.endpoint.Endpoint, "make_request", make_request)
    monkeypatch.setattr(botocore.session.Session, "get_credentials",
                        lambda self: botocore.credentials.Credentials("AKIDEXAMPLE", "example-secret"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)


# --------------------------------------------------------------------------- the world of one state


@dataclass
class World:
    """One state of the host: the configuration file, the state directory, the databases, AWS and
    the unit, with the recorder that records what a command reached."""

    state: str
    engine: str                                   # aurora-postgresql | aurora-mysql
    root: Path
    recorder: Recorder
    target: Database
    dsql: Database
    aws: Aws
    unit: dict[str, str]
    config: Path
    state_dir: Path
    activity: Path
    bin_dir: Path

    @property
    def mysql(self) -> bool:
        return self.engine == "aurora-mysql"

    def activity_lines(self) -> list[str]:
        return self.activity.read_text().splitlines() if self.activity.exists() else []


def config_text(engine: str, *, activity_log: Path) -> str:
    return f"""\
source:
  cluster_id: {CLUSTER_ID}
  cdc_stream_id: {CDC_STREAM_ID}
  kinesis_stream_arn: {KINESIS_ARN}
target:
  engine: {engine}
  host: {TARGET_HOST}
  database: app
  credentials:
    username: {RUN_USER}
    password_env: {PASSWORD_ENV}
  admin_credentials:
    username: {ADMIN_USER}
    password_env: {PASSWORD_ENV}
baseline:
  mode: declared
  start: at-timestamp
  cutover_at: {CUTOVER.isoformat().replace('+00:00', 'Z')}
observability:
  activity_log: {activity_log}
  activity_log_verbose: true
verify:
  isolation: thread
"""


_STUBS = {
    # systemctl show prints the unit the test chose ($DFR_FAKE_UNIT); every other verb does nothing.
    "systemctl": '#!/bin/sh\nif [ "$1" = show ]; then printf "%b" "$DFR_FAKE_UNIT"; fi\n'
                 'if [ "$1" = is-active ]; then echo inactive; exit 3; fi\nexit 0\n',
    "psql": "#!/bin/sh\nexit 0\n",
    "mysql": f'#!/bin/sh\nif [ "$1" = --version ]; then echo "{MYSQL_VERSION_LINE}"; fi\nexit 0\n',
    "journalctl": "#!/bin/sh\nexit 0\n",
    "runuser": "#!/bin/sh\nexit 0\n",
    "sudo": "#!/bin/sh\nexit 0\n",
}


def unit_text(active: str, sub: str, *, load: str = "loaded", enabled: str = "enabled", code: str = "",
              pid: str = "0") -> str:
    since = (NOW - timedelta(hours=2)).strftime("%a %Y-%m-%d %H:%M:%S UTC")
    return "\\n".join([f"LoadState={load}", f"ActiveState={active}", f"SubState={sub}", "Result=success",
                       f"ExecMainCode={'1' if code else '0'}", f"ExecMainStatus={code or '0'}", f"MainPID={pid}",
                       "NRestarts=0", f"ActiveEnterTimestamp={since}", f"InactiveEnterTimestamp={since}",
                       "ExecMainExitTimestamp=", f"UnitFileState={enabled}"]) + "\\n"


def _identity(cfg: Any, db: Database) -> None:
    db.insert("stream_identity", id=1, dsql_cluster_id=CLUSTER_ID, cdc_stream_id=CDC_STREAM_ID,
              kinesis_arn=KINESIS_ARN, kinesis_created_at=_stored(KINESIS_CREATED, db), target_engine=cfg.target.engine,
              recorded_at=_stored(CUTOVER, db))


def _stored(moment: datetime, db: Database) -> datetime:
    """A time as the server returns it: naive UTC from MySQL's DATETIME(6), aware from PostgreSQL."""
    return moment.replace(tzinfo=None) if db.mysql else moment


def _offline(database: Database) -> Any:
    """A ``TargetDb`` on ``database`` for the world's own setup (nothing recorded)."""
    from dsql_fallback_replicator.target.db import TargetDb
    from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

    raw = FakeConnection(Recorder(), database, "setup", {"user": "setup"})
    db = TargetDb(raw, MYSQL if database.mysql else POSTGRESQL, "setup")
    db._pg_cursor = raw.cursor  # type: ignore[method-assign]
    return db


def _catalogs(cfg: Any, db: Database, dsql: Database) -> None:
    """The catalog caches as init leaves them: both collectors run on the fake databases."""
    from dataclasses import replace

    from dsql_fallback_replicator.source.dsql_catalog import collect_dsql_catalog
    from dsql_fallback_replicator.target.catalog import collect_target_catalog

    for snapshot in (collect_dsql_catalog(_offline(dsql), CLUSTER_ID), collect_target_catalog(_offline(db))):
        snapshot = replace(snapshot, taken_at=CUTOVER)
        db.insert("catalog_cache", side=snapshot.side, snapshot_json=snapshot.to_json(),
                  taken_at=_stored(CUTOVER, db))


_PG_COLUMNS = [("app", "orders", "id", 1, "NO", "int8", None, 64, 0, 2, None, None, "NEVER", "NO", None),
               ("app", "orders", "note", 2, "YES", "text", None, None, None, None, None, None, "NEVER", "NO", None)]


def add_orders(db: Database, *, dsql: bool) -> None:
    """``app.orders (id bigint primary key, note text)`` with two rows, and the catalog queries'
    answers for it (DSQL's information_schema and pg_constraint; the target's pg_catalog or
    MySQL's information_schema)."""
    db.tables["app.orders"] = [{"id": 1, "note": "one"}, {"id": 2, "note": "two"}]
    db.schemas.add("app")
    if dsql or not db.mysql:
        db.canned += [(r"FROM information_schema\.columns c", list(_PG_COLUMNS))]
    if dsql:
        db.canned += [(r"contype IN \('p', 'u'\)", [("app", "orders", "p", "orders_pkey", "id")])]
        return
    if db.mysql:
        db.canned += [
            (r"FROM information_schema\.columns WHERE", [
                ("app", "orders", "id", 1, "NO", "bigint", "bigint", None, 19, 0, None, None, "", None, None),
                ("app", "orders", "note", 2, "YES", "text", "text", 65535, None, None, None, None, "", "utf8mb4",
                 "utf8mb4_0900_ai_ci")]),
            (r"FROM information_schema\.statistics", [("app", "orders", "PRIMARY", "id", None)])]
        return
    db.canned += [
        (r"SELECT n\.nspname::text, c\.relname::text FROM pg_class", [("app", "orders")]),
        (r"format_type\(a\.atttypid, a\.atttypmod\)", [
            ("app", "orders", "id", "bigint", "bigint", "b", "int8", None, None, "", "", None),
            ("app", "orders", "note", "text", "text", "b", "text", None, None, "", "", None)]),
        (r"FROM pg_index x JOIN", [("app", "orders", "orders_pkey", True, False, False, ["id"])])]


def _prepared(cfg: Any, db: Database, dsql: Database) -> None:
    from dsql_fallback_replicator import __version__
    from dsql_fallback_replicator.config.digest import section_digests
    from dsql_fallback_replicator.meta.init_record import INIT_KEY
    from dsql_fallback_replicator.meta.schema import latest_version

    db.add_meta()
    db.insert("meta_version", id=1, schema_version=latest_version(), replicator_version=__version__,
              installed_at=_stored(CUTOVER, db), updated_at=_stored(CUTOVER, db))
    db.insert("lease", id=1)
    _identity(cfg, db)
    _catalogs(cfg, db, dsql)
    db.insert("status_cache", cache_key=INIT_KEY, updated_at=_stored(CUTOVER, db), value_json=json.dumps(
        {"passed_at": CUTOVER.isoformat(), "version": __version__, "build": None, "digests": section_digests(cfg)}))


def _started(db: Database, *, owner: Optional[str]) -> None:
    db.insert("checkpoint", shard_id=SHARD, parent_shard_ids=[], sequence_number="49650000000000000001",
              last_ts_ns=int(NOW.timestamp() * 1e9), last_arrival_at=_stored(NOW - timedelta(seconds=5), db),
              caught_up_at=_stored(NOW - timedelta(seconds=5), db), closed=False, lease_owner=owner,
              committed_at=_stored(NOW - timedelta(seconds=5), db))
    db.insert("canary", id=1, seq=7, written_at=_stored(NOW - timedelta(seconds=20), db),
              applied_at=_stored(NOW - timedelta(seconds=19), db))
    db.insert("verify_log", table_key="app.orders", last_match_at=_stored(NOW - timedelta(hours=1), db),
              last_match_ts_ns=int((NOW - timedelta(hours=1)).timestamp() * 1e9))
    lease = db.tables["_dfr_meta.lease"][0]
    if owner is not None:
        lease.update(owner_id=owner, instance_id=INSTANCE_ID, acquired_at=_stored(NOW - timedelta(hours=2), db),
                     heartbeat_at=_stored(NOW - timedelta(seconds=3), db), heartbeat_seq=4000)


def _frozen(db: Database) -> None:
    lease = db.tables["_dfr_meta.lease"][0]
    lease.update(owner_id=None, frozen_at=_stored(NOW - timedelta(minutes=30), db), frozen_by="ops",
                 frozen_reason="incident 42")
    report = json.dumps({"verdict": "rollback applied", "reason": "incident 42"})
    db.insert("cutback_log", id=1, kind="apply", started_at=_stored(NOW - timedelta(minutes=31), db),
              finished_at=_stored(NOW - timedelta(minutes=30), db), report_json=report, actions_json="[]")


def make_world(state: str, engine: str, root: Path, monkeypatch: pytest.MonkeyPatch, *, service: bool = True
               ) -> World:
    """The host in ``state`` for ``engine``: files under ``root``, the fakes installed on
    ``monkeypatch``. ``service``: the configuration is the service's (``commands.DEFAULT_CONFIG``)."""
    from dsql_fallback_replicator import host, host_state
    from dsql_fallback_replicator.cli import commands
    from dsql_fallback_replicator.config import load_config

    assert state in STATES, state
    recorder = Recorder()
    root.mkdir(parents=True, exist_ok=True)
    state_dir = root / "state"
    state_dir.mkdir()
    etc = root / "etc"
    etc.mkdir()
    activity_log = root / "activity.log"
    config = etc / "config.yaml"
    env_file = etc / "dfr.env"
    env_file.write_text("")
    env_file.chmod(0o640)
    bin_dir = root / "bin"
    bin_dir.mkdir()
    for name, text in _STUBS.items():
        (bin_dir / name).write_text(text)
        (bin_dir / name).chmod(0o755)
    mysql = engine == "aurora-mysql"
    target = Database("target", mysql=mysql, version="8.0.40" if mysql else "16.4")
    target.schemas.add("app")
    dsql = Database("dsql")
    dsql.schemas.update({"app", "dfr"})
    add_orders(target, dsql=False)
    add_orders(dsql, dsql=True)
    aws = Aws()
    unit = unit_text("inactive", "dead", enabled="disabled")
    if state != "unconfigured":
        config.write_text(config_text(engine, activity_log=activity_log))
        monkeypatch.setenv(PASSWORD_ENV, "secret")
        cfg = load_config(str(config), environ={PASSWORD_ENV: "secret"})
        if state in ("prepared", "running", "frozen", "cutback_unfinished", "cdc_failed"):
            _prepared(cfg, target, dsql)
            dsql.insert("dfr.dfr_canary", id=1, seq=7, written_at=CUTOVER)
        if state == "running":
            _started(target, owner=f"{INSTANCE_ID}:4242:{int(NOW.timestamp())}")
            unit = unit_text("active", "running", pid="4242")
        if state in ("frozen", "cutback_unfinished"):
            _started(target, owner=None)
            _frozen(target)
            unit = unit_text("inactive", "dead", code="4")
        if state == "cutback_unfinished":
            log = target.tables["_dfr_meta.cutback_log"]
            log.append({**log[0], "id": 2, "started_at": _stored(NOW - timedelta(minutes=10), target),
                        "finished_at": None, "actions_json": json.dumps(
                            [{"action": "sequences", "ok": False, "error": "permission denied"}])})
        if state == "dropped":
            host_state.write_drop_marker(state_dir, host_state.DropMarker(
                dropped_at=NOW - timedelta(hours=1), by="ops", frozen=True, host=TARGET_HOST,
                port=3306 if mysql else 5432, database="app"))
        if state == "torn_down":
            from dsql_fallback_replicator.cli.teardown_cmd import TEARDOWN_RECORD, TeardownRecord, record_json

            record = TeardownRecord(host_done_at=NOW - timedelta(hours=1), by="ops", rolled_back=True,
                                    delete_clone=False, clone="app-fallback", original="app", region=REGION,
                                    kinesis_stream_arn=KINESIS_ARN, cdc_stream_id=CDC_STREAM_ID,
                                    instance_id=INSTANCE_ID, role="dfr-host")
            (state_dir / TEARDOWN_RECORD).write_text(json.dumps(record_json(record)))
            unit = unit_text("inactive", "dead", load="not-found", enabled="")
        if state == "cdc_failed":
            aws.cdc_status = "FAILED"
    activity_log.write_text("")
    # The files are older than the unit's start (two hours ago): a running run has nothing to apply.
    older = (NOW - timedelta(hours=3)).timestamp()
    for path in (config, env_file):
        if path.exists():
            os.utime(path, (older, older))
    from dsql_fallback_replicator import activity

    monkeypatch.setattr(activity.current, "path", str(activity_log))
    monkeypatch.setattr(activity.current, "verbose", False)
    monkeypatch.setattr(activity, "DEFAULT_PATH", str(activity_log))
    monkeypatch.setenv("DFR_WRAPPER", "1")
    monkeypatch.setenv("DFR_STATE_DIR", str(state_dir))
    monkeypatch.setenv("DFR_ENV_FILE", str(env_file))
    monkeypatch.setenv("DFR_FAKE_UNIT", unit)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}/usr/bin{os.pathsep}/bin")
    monkeypatch.delenv("INVOCATION_ID", raising=False)
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    monkeypatch.delenv("DFR_CONFIG", raising=False)
    monkeypatch.delenv("DFR_ACTIVITY", raising=False)
    monkeypatch.delenv("PGOPTIONS", raising=False)
    if service:
        monkeypatch.setattr(commands, "DEFAULT_CONFIG", str(config))
    world = World(state=state, engine=engine, root=root, recorder=recorder, target=target, dsql=dsql, aws=aws,
                  unit={"text": unit}, config=config, state_dir=state_dir, activity=activity_log, bin_dir=bin_dir)
    install_drivers(monkeypatch, world)
    install_aws(monkeypatch, recorder, aws)
    imds = {"meta-data/instance-id": INSTANCE_ID, "meta-data/placement/region": REGION,
            "meta-data/placement/availability-zone": f"{REGION}a",
            "meta-data/iam/security-credentials/": "dfr-host", "meta-data/iam/info": json.dumps(
                {"InstanceProfileArn": f"arn:aws:iam::{ACCOUNT}:instance-profile/dfr-host"}),
            "meta-data/mac": "0e:00:00:00:00:01",
            "meta-data/network/interfaces/macs/0e:00:00:00:00:01/security-group-ids": "sg-0123456789abcdef0",
            "dynamic/instance-identity/document": json.dumps({"region": REGION, "accountId": ACCOUNT,
                                                             "instanceId": INSTANCE_ID})}
    monkeypatch.setattr(host, "imds", lambda path, environ=None, timeout=1.0: imds.get(path))
    return world


def no_direct_drivers(monkeypatch: pytest.MonkeyPatch) -> None:
    """The drivers' own connection classes fail: a connection that does not come through a
    recorded factory (``install_drivers``) never reaches a server."""
    import mysql.connector.connection
    import psycopg

    def refused(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a connection was made around the recorded factories")

    monkeypatch.setattr(psycopg.Connection, "connect", classmethod(lambda cls, *a, **k: refused()))
    monkeypatch.setattr(mysql.connector.connection.MySQLConnection, "connect", refused)
    try:
        import aurora_dsql_psycopg.connection_class as dsql_class

        monkeypatch.setattr(dsql_class.DSQLConnection, "connect", classmethod(lambda cls, *a, **k: refused()))
    except ImportError:
        pass


def install_drivers(monkeypatch: pytest.MonkeyPatch, world: World) -> None:
    """The three drivers' connect functions return recording connections on the world's databases."""
    import aurora_dsql_psycopg
    import mysql.connector
    import psycopg

    from dsql_fallback_replicator.target.db import TargetDb

    no_direct_drivers(monkeypatch)
    recorder = world.recorder

    def target_label(kwargs: Mapping[str, Any]) -> str:
        return f"target as {kwargs.get('user')}"

    def pg_connect(*args: Any, **kwargs: Any) -> FakeConnection:
        if world.mysql:
            raise psycopg.OperationalError("connection refused: the target is MySQL")
        return FakeConnection(recorder, world.target, target_label(kwargs), kwargs)

    def mysql_connect(*args: Any, **kwargs: Any) -> FakeConnection:
        if not world.mysql:
            raise mysql.connector.errors.InterfaceError("connection refused: the target is PostgreSQL", errno=2003)
        return FakeConnection(recorder, world.target, target_label(kwargs), kwargs)

    def dsql_connect(*args: Any, **kwargs: Any) -> FakeConnection:
        return FakeConnection(recorder, world.dsql, f"dsql as {kwargs.get('user')}", kwargs)

    monkeypatch.setattr(psycopg, "connect", pg_connect)
    monkeypatch.setattr(mysql.connector, "connect", mysql_connect)
    monkeypatch.setattr(aurora_dsql_psycopg, "connect", dsql_connect)
    original = TargetDb._pg_cursor

    def pg_cursor(self: TargetDb) -> Any:
        if isinstance(self.raw, FakeConnection):
            return self.raw.cursor()
        return original(self)

    monkeypatch.setattr(TargetDb, "_pg_cursor", pg_cursor)


def recording_services(world: World) -> Any:
    """The production ``Services`` of a world, as ``main`` builds them (``default_services``): the
    fakes ``make_world`` installed are under them (the drivers, the AWS endpoint, the metadata),
    and ``world.recorder`` records what they reach."""
    from dsql_fallback_replicator.config import load_config
    from dsql_fallback_replicator.services import default_services

    return default_services(load_config(str(world.config)))


# --------------------------------------------------------------------------- terminals


class Terminal(io.StringIO):
    """A stream that says it is a terminal."""

    def isatty(self) -> bool:
        return True

    def fileno(self) -> int:
        raise io.UnsupportedOperation("fileno")


class Piped(io.StringIO):
    """A stream that is not a terminal (standard input from a pipe, a file)."""

    def isatty(self) -> bool:
        return False


@dataclass
class Ran:
    code: int
    out: str
    err: str


def run_main(world: World, argv: Sequence[str], *, stdin: Optional[io.StringIO] = None, terminal: bool = False,
             monkeypatch: Optional[pytest.MonkeyPatch] = None) -> Ran:
    """``main.main([CONFIG, *argv])`` with the world's recorder recording, standard input ``stdin``
    (a pipe with nothing by default) and, with ``terminal``, standard output a terminal too.
    ``readonly.refusals`` after the run go into the recorder."""
    from dsql_fallback_replicator import readonly
    from dsql_fallback_replicator.cli import main as cli_main

    out = Terminal() if terminal else Piped()
    err = Piped()
    given = stdin if stdin is not None else (Terminal() if terminal else Piped())
    saved = sys.stdin, sys.stdout, sys.stderr
    recording(world.recorder)
    readonly.refusals.clear()
    sys.stdin, sys.stdout, sys.stderr = given, out, err
    try:
        try:
            code = cli_main.main([str(world.config), *argv])
        except SystemExit as exit_:
            code = int(exit_.code or 0) if not isinstance(exit_.code, str) else 2
    finally:
        sys.stdin, sys.stdout, sys.stderr = saved
        stop_recording()
        readonly.leave()
    world.recorder.refusals.extend(f"{r.what} at {r.where}" for r in readonly.refusals)
    readonly.refusals.clear()
    return Ran(code, out.getvalue(), err.getvalue())


@dataclass(frozen=True)
class Case:
    """One command line of the enforcement tests."""

    argv: tuple[str, ...]
    stdin: Optional[str] = None                 # standard input, a pipe (None: nothing)
    terminal: bool = False                      # standard input and output are terminals
    engines: tuple[str, ...] = ("aurora-postgresql", "aurora-mysql")
    alias: bool = False                         # an old name (its notice is printed)

    @property
    def id(self) -> str:
        words = " ".join(self.argv) or "(dfr alone)"
        return words + (" [terminal]" if self.terminal else "") + (" [stdin]" if self.stdin is not None else "")


def stdin_for(case: Case) -> io.StringIO:
    if case.terminal:
        return Terminal(case.stdin or "")
    return Piped(case.stdin or "")


__all__ = ["Aws", "Case", "Database", "FakeConnection", "Piped", "Ran", "Recorder", "STATES", "TOOL_READ_STARTS",
           "Terminal", "World", "first_words", "host_files", "make_world", "no_direct_drivers", "reads", "recording",
           "recording_services", "run_main", "stdin_for", "stop_recording", "watchdog"]
