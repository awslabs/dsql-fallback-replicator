# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A target server as ``meta/operation`` sees it, for unit tests: the session locks (PostgreSQL's
two-int advisory locks, MySQL's named ones), each session's id, and ``status_cache``'s rows. Every
session of one ``Server`` shares them, so that one command's lock is another's refusal; a session
that ``close``s (or ``die``s, as a killed process) loses its locks, as on a real server. The
integration tests (tests/integration/test_operation_locks.py) run the same on real servers."""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any, Optional

from dsql_fallback_replicator.meta import operation

_PG_TRY = re.compile(r"pg_try_advisory_lock\((\d+), (\d+)\)")
_PG_UNLOCK = re.compile(r"pg_advisory_unlock\((\d+), (\d+)\)")
_MY_TRY = re.compile(r"GET_LOCK\('_dfr_meta\.(\w+)', 0\)")
_MY_UNLOCK = re.compile(r"RELEASE_LOCK\('_dfr_meta\.(\w+)'\)")


class Server:
    """``mysql``: the dialect its sessions speak. ``rows``: ``status_cache``, key to JSON text;
    ``locks``: kind to the session that holds it. ``cache``: False for an older store without
    ``status_cache`` (a read of it raises). ``version``: ``_dfr_meta``'s schema version (0: none;
    default this build's, or 1 without ``status_cache``). ``refuse``: raised by a write of
    ``status_cache`` (a privilege the role lacks)."""

    def __init__(self, *, mysql: bool = False, cache: bool = True, version: Optional[int] = None,
                 refuse: Optional[Exception] = None) -> None:
        from dsql_fallback_replicator.meta import schema

        self.mysql = mysql
        self.cache = cache
        self.version = (schema.latest_version() if cache else 1) if version is None else version
        self.refuse = refuse
        self.rows: dict[str, str] = {}
        self.locks: dict[str, int] = {}
        self.next_id = 100

    def session(self) -> Session:
        self.next_id += 1
        return Session(self, self.next_id)


class Session:
    """One connection: the statements it ran in ``sql``; ``commits`` and ``rollbacks`` counted."""

    def __init__(self, server: Server, number: int) -> None:
        self.server = server
        self.id = number
        self.sql: list[str] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        mysql = server.mysql
        self.dialect = SimpleNamespace(is_mysql=mysql, meta=lambda name: f"_dfr_meta.{name}",
                                       ident=lambda name: f"`{name}`" if mysql else f'"{name}"')

    # --------------------------------------------------------------------------- the server's side

    def _kind(self, number: int) -> str:
        return next(kind for kind, n in operation.KINDS.items() if n == number)

    def _take(self, kind: str) -> tuple[int]:
        holder = self.server.locks.get(kind)
        if holder is None or holder == self.id:
            self.server.locks[kind] = self.id
            return (1,)
        return (0,)

    def _give(self, kind: str) -> tuple[Optional[int]]:
        if self.server.locks.get(kind) == self.id:
            del self.server.locks[kind]
            return (1,)
        return (0,)

    def _cache(self) -> None:
        if not self.server.cache:
            raise RuntimeError('relation "_dfr_meta.status_cache" does not exist')

    def fetchone(self, sql: str, params: Any = None) -> Any:
        self.sql.append(sql)
        if found := _PG_TRY.search(sql):
            return self._take(self._kind(int(found.group(2))))
        if found := _PG_UNLOCK.search(sql):
            return self._give(self._kind(int(found.group(2))))
        if found := _MY_TRY.search(sql):
            return self._take(found.group(1))
        if found := _MY_UNLOCK.search(sql):
            return self._give(found.group(1))
        if "pg_backend_pid()" in sql or "CONNECTION_ID()" in sql:
            return (self.id,)
        if "to_regclass" in sql or "information_schema.tables" in sql and "meta_version" in sql:
            return ("_dfr_meta.meta_version",) if self.server.version else None
        if "SELECT schema_version FROM" in sql:
            return (self.server.version,) if self.server.version else None
        if "status_cache" in sql and "WHERE cache_key = %s" in sql:
            self._cache()
            value = self.server.rows.get(params[0])
            return None if value is None else (value,)
        return None

    def fetchall(self, sql: str, params: Any = None) -> list[Any]:
        self.sql.append(sql)
        if "IS_USED_LOCK" in sql:
            return [tuple(self.server.locks.get(kind) for kind in operation.KINDS)]
        if "pg_locks" in sql:
            return [(operation.KINDS[kind], holder) for kind, holder in self.server.locks.items()]
        if "status_cache" in sql and "cache_key IN" in sql:
            self._cache()
            return [(key, self.server.rows[key]) for key in params if key in self.server.rows]
        return []

    def execute(self, sql: str, params: Any = None) -> None:
        self.sql.append(sql)
        if "status_cache" in sql and sql.startswith("INSERT"):
            self._cache()
            if self.server.refuse is not None:
                raise self.server.refuse
            self.server.rows[params[0]] = params[1]
        elif "status_cache" in sql and sql.startswith("DELETE"):
            self._cache()
            self.server.rows.pop(params[0], None)

    def rollback(self) -> None:
        self.rollbacks += 1

    def commit(self) -> None:
        self.commits += 1

    def close(self) -> None:
        """The connection ends: its locks go with it; its rows stay (they read as stale)."""
        self.closed = True
        for kind in [kind for kind, holder in self.server.locks.items() if holder == self.id]:
            del self.server.locks[kind]

    die = close


__all__ = ["Server", "Session"]
