# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""SQL differences between Aurora PostgreSQL and Aurora MySQL."""

from __future__ import annotations

from dataclasses import dataclass
from functools import cached_property
from typing import Literal

Engine = Literal["aurora-postgresql", "aurora-mysql"]

# PostgreSQL schema or MySQL database holding the replicator's state (requirement 7-2).
META_SCHEMA = "_dfr_meta"


@dataclass(frozen=True)
class Dialect:
    engine: Engine

    @cached_property
    def is_mysql(self) -> bool:      # per value in batch statements: computed once
        return self.engine == "aurora-mysql"

    def ident(self, name: str) -> str:
        if self.is_mysql:
            return "`" + name.replace("`", "``") + "`"
        return '"' + name.replace('"', '""') + '"'

    def meta(self, table: str) -> str:
        return f"{self.ident(META_SCHEMA)}.{self.ident(table)}"

    def stored_value(self, name: str, column_type: str) -> str:
        """The quoted column ``name`` in a SELECT list, read so the value comes back as stored.

        MySQL's text protocol sends a FLOAT with about six significant digits: 0.33333334, the
        single-precision value of 1/3, comes back as 0.333333, which is another single. As a
        DOUBLE it is the stored value exactly, and written back to a FLOAT it rounds to the same
        single. ``column_type`` is the catalog type: MySQL lists ``FLOAT(p)`` with p > 24 as
        ``double``, and a DOUBLE's text is exact already."""
        if self.is_mysql and column_type == "float":
            return f"CAST({name} AS DOUBLE)"
        return name

    def delete_by_key(self, table: str) -> str:
        """``DELETE FROM`` a ``_dfr_meta`` table, for a WHERE of primary-key values the caller has
        locked already. MySQL plans a DELETE of most of a small table as a table scan, and a
        DELETE (unlike an UPDATE, which reads semi-consistently) then waits for every row another
        transaction holds, not only the ones it deletes; the hint keeps it on the keys (MySQL
        8.0.20+, Aurora MySQL 3)."""
        if self.is_mysql:
            return f"DELETE /*+ INDEX({table} PRIMARY) */ FROM {self.meta(table)}"
        return f"DELETE FROM {self.meta(table)}"

    @property
    def now(self) -> str:
        """The database clock. Lease and heartbeat logic uses only this (requirement 7-12)."""
        return "UTC_TIMESTAMP(6)" if self.is_mysql else "now()"

    def seconds_since(self, column: str) -> str:
        if self.is_mysql:
            return f"TIMESTAMPDIFF(MICROSECOND, {column}, UTC_TIMESTAMP(6)) / 1000000"
        return f"EXTRACT(EPOCH FROM (now() - {column}))"


POSTGRESQL = Dialect("aurora-postgresql")
MYSQL = Dialect("aurora-mysql")


def dialect_for(engine: str) -> Dialect:
    if engine == "aurora-mysql":
        return MYSQL
    if engine == "aurora-postgresql":
        return POSTGRESQL
    raise ValueError(f"unknown engine {engine!r}")
