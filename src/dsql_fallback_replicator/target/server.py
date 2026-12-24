# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What ``init`` needs to know about the target server and the replicator's account
(requirements 1-9, 2-2, 9-3-2, 11-4, 20-3; design §18).

Read-only queries. Everything that may be missing on a non-Aurora server (the local test
containers) or without a privilege is read defensively and left ``None``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Optional

from .db import TargetDb
from .dialect import META_SCHEMA


@dataclass(frozen=True)
class ServerFacts:
    engine: str
    version: str                                    # as the server reports it
    version_tuple: tuple[int, ...]
    aurora_version: Optional[str] = None            # None: not Aurora (or not readable)
    inactive_slots: tuple[tuple[str, Optional[int]], ...] = ()   # PostgreSQL: (name, retained WAL bytes)
    binlog: Optional[str] = None                    # MySQL: "OFF" or the binlog_format
    log_bin_trust_function_creators: Optional[bool] = None
    max_allowed_packet: Optional[int] = None
    lower_case_table_names: Optional[int] = None


@dataclass(frozen=True)
class AccountFacts:
    user: str
    superuser: bool = False                         # PostgreSQL rolsuper
    rds_superuser: bool = False                     # member of rds_superuser


def _version_tuple(text: str) -> tuple[int, ...]:
    match = re.match(r"(\d+)(?:\.(\d+))?(?:\.(\d+))?", text)
    if match is None:
        return ()
    return tuple(int(part) for part in match.groups() if part is not None)


def _optional(db: TargetDb, sql: str) -> Optional[tuple[Any, ...]]:
    """A query that fails on some servers (an Aurora-only function). Never leaves the transaction broken."""
    try:
        row = db.fetchone(sql)
        db.rollback()
        return row
    except Exception:  # noqa: BLE001 - absent on this server
        db.rollback()
        return None


def read_server(db: TargetDb) -> ServerFacts:
    if db.dialect.is_mysql:
        row = db.fetchone("SELECT VERSION(), @@log_bin, @@binlog_format, @@log_bin_trust_function_creators, "
                          "@@max_allowed_packet, @@lower_case_table_names")
        db.rollback()
        assert row is not None
        version, log_bin, binlog_format, trust, packet, lctn = row
        aurora = _optional(db, "SELECT @@aurora_version")
        return ServerFacts(
            engine=db.dialect.engine, version=str(version), version_tuple=_version_tuple(str(version)),
            aurora_version=str(aurora[0]) if aurora and aurora[0] else None,
            binlog=str(binlog_format) if int(log_bin or 0) else "OFF",
            log_bin_trust_function_creators=bool(int(trust or 0)),
            max_allowed_packet=int(packet) if packet is not None else None,
            lower_case_table_names=int(lctn) if lctn is not None else None)
    row = db.fetchone("SELECT current_setting('server_version_num')::int, current_setting('server_version')")
    db.rollback()
    assert row is not None
    number, text = int(row[0]), str(row[1])
    aurora = _optional(db, "SELECT aurora_version()")
    slots = _optional_all(db, "SELECT slot_name::text, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint "
                              "FROM pg_replication_slots WHERE NOT active ORDER BY slot_name")
    return ServerFacts(
        engine=db.dialect.engine, version=text, version_tuple=(number // 10000, number % 10000),
        aurora_version=str(aurora[0]) if aurora and aurora[0] else None,
        inactive_slots=tuple((r[0], int(r[1]) if r[1] is not None else None) for r in slots))


def _optional_all(db: TargetDb, sql: str) -> list[tuple[Any, ...]]:
    try:
        rows = db.fetchall(sql)
        db.rollback()
        return rows
    except Exception:  # noqa: BLE001
        db.rollback()
        return []


def read_account(db: TargetDb) -> AccountFacts:
    if db.dialect.is_mysql:
        row = db.fetchone("SELECT CURRENT_USER()")
        db.rollback()
        return AccountFacts(str(row[0]) if row else "?")
    row = db.fetchone(
        "SELECT current_user::text, r.rolsuper, EXISTS (SELECT 1 FROM pg_auth_members m "
        "JOIN pg_roles g ON g.oid = m.roleid WHERE g.rolname = 'rds_superuser' AND m.member = r.oid) "
        "FROM pg_roles r WHERE r.rolname = current_user")
    db.rollback()
    if row is None:
        return AccountFacts("?")
    return AccountFacts(str(row[0]), bool(row[1]), bool(row[2]))


def estimated_rows(db: TargetDb, tables: Iterable[tuple[str, str]]) -> Optional[int]:
    """The server's row estimates for (schema, table) pairs; None when they cannot be read."""
    wanted = sorted(set(tables))
    if not wanted:
        return 0
    each = estimated_rows_each(db, wanted)
    if each is None:
        return None
    return sum(each.values())


def estimated_rows_each(db: TargetDb, tables: Iterable[tuple[str, str]]) -> Optional[dict[tuple[str, str], int]]:
    """Each (schema, table) pair's row estimate (0 for one the server does not list); None when
    they cannot be read."""
    wanted = sorted(set(tables))
    if not wanted:
        return {}
    if db.dialect.is_mysql:
        rows = _optional_all(db, "SELECT table_schema, table_name, table_rows FROM information_schema.tables "
                                 "WHERE table_type = 'BASE TABLE'")
    else:
        rows = _optional_all(db, "SELECT n.nspname::text, c.relname::text, greatest(c.reltuples, 0)::bigint "
                                 "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind = 'r'")
    if not rows:
        return None
    by_key = {(r[0], r[1]): int(r[2] or 0) for r in rows}
    return {key: by_key.get(key, 0) for key in wanted}


def tables_with_rows(db: TargetDb, tables: Iterable[tuple[str, str]]) -> list[tuple[str, str]]:
    """The (schema, table) pairs that hold a row: one ``SELECT 1 FROM <table> LIMIT 1`` each,
    read-only, under the session's statement timeout (target.existing's first init, NC-37)."""
    found = []
    for schema, table in sorted(set(tables)):
        name = f"{db.dialect.ident(schema)}.{db.dialect.ident(table)}"
        if db.fetchone(f"SELECT 1 FROM {name} LIMIT 1") is not None:
            found.append((schema, table))
    return found


@dataclass(frozen=True)
class ForeignKeyChild:
    """A foreign key of a table outside the replication to a replicated one (NC-60)."""

    child: str                                      # schema.table
    parent: str                                     # schema.table
    on_delete: str                                  # CASCADE, SET NULL, RESTRICT, NO ACTION, SET DEFAULT


_PG_ACTIONS = {"a": "NO ACTION", "r": "RESTRICT", "c": "CASCADE", "n": "SET NULL", "d": "SET DEFAULT"}


def foreign_key_children(db: TargetDb, replicated: Iterable[tuple[str, str]]) -> list[ForeignKeyChild]:
    """The foreign keys whose child table is not replicated and whose parent is, read-only from
    ``information_schema`` (MySQL) or ``pg_constraint`` (PostgreSQL)."""
    wanted = set(replicated)
    if not wanted:
        return []
    if db.dialect.is_mysql:
        rows = db.fetchall(
            "SELECT DISTINCT k.table_schema, k.table_name, k.referenced_table_schema, k.referenced_table_name, "
            "r.delete_rule FROM information_schema.referential_constraints r "
            "JOIN information_schema.key_column_usage k ON k.constraint_schema = r.constraint_schema "
            "AND k.constraint_name = r.constraint_name AND k.table_name = r.table_name "
            "WHERE k.referenced_table_name IS NOT NULL")
    else:
        rows = [(r[0], r[1], r[2], r[3], _PG_ACTIONS.get(str(r[4]), str(r[4]))) for r in db.fetchall(
            "SELECT cn.nspname::text, c.relname::text, pn.nspname::text, p.relname::text, k.confdeltype::text "
            "FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid "
            "JOIN pg_namespace cn ON cn.oid = c.relnamespace JOIN pg_class p ON p.oid = k.confrelid "
            "JOIN pg_namespace pn ON pn.oid = p.relnamespace WHERE k.contype = 'f'")]
    found = {ForeignKeyChild(f"{r[0]}.{r[1]}", f"{r[2]}.{r[3]}", str(r[4]).upper())
             for r in rows if (r[2], r[3]) in wanted and (r[0], r[1]) not in wanted}
    return sorted(found, key=lambda fk: (fk.child, fk.parent, fk.on_delete))


# ------------------------------------------------------------------- the replicator's account privileges

_PG_DENIED = "42501"
_MYSQL_DENIED = {1142, 1143, 1044}          # table, column, database access denied


def _denied(exc: BaseException) -> bool:
    if getattr(exc, "sqlstate", None) == _PG_DENIED:
        return True
    return getattr(exc, "errno", None) in _MYSQL_DENIED


_MYSQL_WORDS: tuple[tuple[int, "re.Pattern[str]", str], ...] = (
    (1142, re.compile(r"(\w+) command denied to user .* for table '([^']+)'"), "{0} on table {1}"),
    (1143, re.compile(r"(\w+) command denied to user .* for column '([^']+)' in table '([^']+)'"),
     "{0} on column {1} of table {2}"),
    (1044, re.compile(r"Access denied for user .* to database '([^']+)'"), "access to database {0}"),
    (1227, re.compile(r"you need \(at least one of\) the (.+?) privilege"), "the {0} privilege"),
)


def denied_privilege(exc: BaseException) -> Optional[str]:
    """The privilege a driver's "permission denied" names, in words (``INSERT on table lease``,
    ``permission denied for schema _dfr_meta``); None for any other error (C23)."""
    text = str(getattr(exc, "msg", None) or exc).strip()       # msg: MySQL's, without the code prefix
    message = text.splitlines()[0] if text else ""
    if getattr(exc, "sqlstate", None) == _PG_DENIED:
        return message or "a privilege"
    errno = getattr(exc, "errno", None)
    for code, pattern, words in _MYSQL_WORDS:
        if errno == code:
            found = pattern.search(message)
            return words.format(*found.groups()) if found else message
    return None


def meta_tables(db: TargetDb) -> list[tuple[str, str, str]]:
    """``(schema, table, first column)`` of every ``_dfr_meta`` table."""
    rows = db.fetchall("SELECT table_schema, table_name, column_name FROM information_schema.columns "
                       "WHERE table_schema = %s AND ordinal_position = 1 ORDER BY table_name", (META_SCHEMA,))
    db.rollback()
    return [(str(r[0]), str(r[1]), str(r[2])) for r in rows]


@dataclass(frozen=True)
class MissingPrivilege:
    schema: str
    name: str
    privileges: tuple[str, ...]
    kind: str = "table"                         # table | sequence


def missing_privileges(db: TargetDb, tables: Iterable[tuple[str, str, str]]) -> list[MissingPrivilege]:
    """What the connected account cannot do that ``run`` does: SELECT, INSERT, UPDATE and DELETE on
    each ``(schema, table, column)``, and on PostgreSQL USAGE on the ``_dfr_meta`` sequences.

    Each statement is EXPLAINed, never executed: both engines check privileges when they plan a
    statement, so no row is read, locked or written and no trigger fires. Only access-denied
    errors count; any other error (an identity column that cannot be updated) says nothing about
    privileges and is ignored."""
    d = db.dialect
    missing: list[MissingPrivilege] = []
    for schema_name, table, column in sorted(set(tables)):
        name, col = f"{d.ident(schema_name)}.{d.ident(table)}", d.ident(column)
        probes = (("SELECT", f"SELECT {col} FROM {name} WHERE 1 = 0"),
                  ("INSERT", f"INSERT INTO {name} ({col}) SELECT {col} FROM {name} WHERE 1 = 0"),
                  ("UPDATE", f"UPDATE {name} SET {col} = {col} WHERE 1 = 0"),
                  ("DELETE", f"DELETE FROM {name} WHERE 1 = 0"))
        denied = []
        for privilege, statement in probes:
            try:
                db.fetchall(f"EXPLAIN {statement}")
            except Exception as exc:  # noqa: BLE001 - only access denied is reported
                if _denied(exc):
                    denied.append(privilege)
            finally:
                db.rollback()
        if denied:
            missing.append(MissingPrivilege(schema_name, table, tuple(denied)))
    if not d.is_mysql:
        # has_sequence_privilege in the select list: in WHERE it may run before the relkind filter.
        rows = _optional_all(db, "SELECT c.relname::text, has_sequence_privilege(c.oid, 'USAGE') FROM pg_class c "
                                 "JOIN pg_namespace n ON n.oid = c.relnamespace "
                                 f"WHERE n.nspname = '{META_SCHEMA}' AND c.relkind = 'S' ORDER BY 1")
        missing += [MissingPrivilege(META_SCHEMA, str(r[0]), ("USAGE",), "sequence") for r in rows if not r[1]]
    return missing


def describe_missing(missing: Sequence[MissingPrivilege], tables: Iterable[tuple[str, str, str]]) -> list[str]:
    """One line per schema when every table there lacks the same privileges, else one per object."""
    per_schema: dict[str, int] = {}
    for schema_name, _, _ in set(tables):
        per_schema[schema_name] = per_schema.get(schema_name, 0) + 1
    groups: dict[tuple[str, str, tuple[str, ...]], list[str]] = {}
    for item in missing:
        groups.setdefault((item.schema, item.kind, item.privileges), []).append(item.name)
    lines = []
    for (schema_name, kind, privileges), names in sorted(groups.items()):
        wanted = ", ".join(privileges)
        if kind == "table" and len(names) > 1 and len(names) == per_schema.get(schema_name):
            lines.append(f"{schema_name}: {wanted} on every table ({len(names)})")
        else:
            label = " (sequence)" if kind == "sequence" else ""
            lines += [f"{schema_name}.{name}{label}: {wanted}" for name in names]
    return lines
