# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A small replication setup on a test database: target tables, catalogs, mapping, pool, applier."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from dsql_fallback_replicator.apply.applier import Applier, RetryPolicy
from dsql_fallback_replicator.apply.batch import Batch, BufferedRecord, build_batch
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.apply.holds import HoldRetrier
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.host import ProcessIdentity
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.model import MappingSet
from dsql_fallback_replicator.meta import checkpoint, lease, schema
from dsql_fallback_replicator.source.kinesis import ShardInfo
from dsql_fallback_replicator.target.catalog import CatalogSnapshot, ColumnInfo, TableInfo, UniqueInfo, collect_target_catalog
from dsql_fallback_replicator.target.db import TargetDb
from dsql_fallback_replicator.target.pool import TargetPool, settings_for

from .conftest import CLUSTER_ID, DbTarget, open_db

ME = ProcessIdentity("i-0aaaaaaaaaaaaaaaa", 4242, 1_800_000_000)
T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)


def target_ddl(engine: str, s: str) -> list[str]:
    if engine == "aurora-mysql":
        return [
            f"CREATE DATABASE `{s}` CHARACTER SET utf8mb4",
            f"CREATE TABLE `{s}`.orders (id BIGINT PRIMARY KEY, qty INT, note TEXT, price DECIMAL(10,2), "
            "placed DATETIME(6))",
            f"CREATE TABLE `{s}`.users (id BIGINT PRIMARY KEY, email VARCHAR(100) UNIQUE, name TEXT, "
            "tag VARCHAR(20) DEFAULT 'new')",
            f"CREATE TABLE `{s}`.pairs (a INT, b VARCHAR(50) COLLATE utf8mb4_bin, v INT, PRIMARY KEY (a, b))",
        ]
    return [
        f'CREATE SCHEMA "{s}"',
        f'CREATE TABLE "{s}".orders (id bigint PRIMARY KEY, qty integer, note text, price numeric(10,2), '
        "placed timestamptz)",
        f'CREATE TABLE "{s}".users (id bigint PRIMARY KEY, email varchar(100) UNIQUE, name text, '
        "tag varchar(20) DEFAULT 'new')",
        f'CREATE TABLE "{s}".pairs (a integer, b text, v integer, PRIMARY KEY (a, b))',
    ]


def dsql_ddl(s: str) -> list[str]:
    """The DSQL side of the same tables, for a PostgreSQL stand-in."""
    return [
        f'CREATE SCHEMA "{s}"',
        f'CREATE TABLE "{s}".orders (id bigint PRIMARY KEY, qty integer, note text, price numeric(10,2), '
        "placed timestamptz)",
        f'CREATE TABLE "{s}".users (id bigint PRIMARY KEY, email varchar(100) UNIQUE, name text)',
        f'CREATE TABLE "{s}".pairs (a integer, b text, v integer, PRIMARY KEY (a, b))',
    ]


def _col(name: str, type_name: str, nullable: bool = True, **extra: Any) -> ColumnInfo:
    return ColumnInfo(name=name, ordinal=extra.pop("ordinal"), type=type_name, full_type=extra.pop("full", type_name),
                      nullable=nullable, **extra)


def dsql_tables(s: str) -> tuple[TableInfo, ...]:
    return (
        TableInfo(s, "orders", (
            _col("id", "int8", False, ordinal=1), _col("qty", "int4", ordinal=2), _col("note", "text", ordinal=3),
            _col("price", "numeric", ordinal=4, full="numeric(10,2)", numeric_precision=10, numeric_scale=2),
            _col("placed", "timestamptz", ordinal=5)), ("id",)),
        TableInfo(s, "users", (
            _col("id", "int8", False, ordinal=1), _col("email", "varchar", ordinal=2, char_max_length=100),
            _col("name", "text", ordinal=3)), ("id",), unique=(UniqueInfo("users_email_key", ("email",)),)),
        TableInfo(s, "pairs", (
            _col("a", "int4", False, ordinal=1), _col("b", "text", False, ordinal=2), _col("v", "int4", ordinal=3)),
            ("a", "b")),
    )


def dsql_catalog(s: str) -> CatalogSnapshot:
    tables = dsql_tables(s)
    return CatalogSnapshot("dsql", "aurora-dsql", {t.key: t for t in tables}, T0, {"cluster_id": CLUSTER_ID})


@dataclass
class ApplyEnv:
    target: DbTarget
    schema: str
    db: TargetDb
    pool: TargetPool
    mappings: MappingSet
    applier: Applier
    shard: str = "shardId-000000000000"

    @property
    def engine(self) -> str:
        return self.target.engine

    def q(self, table: str) -> str:
        return f"{self.db.dialect.ident(self.schema)}.{self.db.dialect.ident(table)}"

    def batch(self, *payloads: bytes, policy: EncodePolicy = EncodePolicy(), first_seq: int = 1, **kwargs: Any) -> Batch:
        entries = [BufferedRecord(str(first_seq + i), T0 + timedelta(seconds=first_seq + i), p)
                   for i, p in enumerate(payloads)]
        return build_batch(self.shard, entries, self.mappings, policy, **kwargs)

    def rows(self, table: str, order: str = "1") -> list[tuple[Any, ...]]:
        rows = self.db.fetchall(f"SELECT * FROM {self.q(table)} ORDER BY {order}")
        self.db.rollback()
        return rows

    def watermark(self, table: str, pk: str) -> Optional[tuple[int, bool]]:
        row = self.db.fetchone(f"SELECT ts_ns, deleted FROM {self.db.dialect.meta('watermark')} "
                               "WHERE table_key = %s AND pk = %s", (f"{self.schema}.{table}", pk))
        self.db.rollback()
        return (int(row[0]), bool(row[1])) if row else None

    def count(self, meta_table: str, where: str = "1=1", params: tuple[Any, ...] = ()) -> int:
        row = self.db.fetchone(f"SELECT count(*) FROM {self.db.dialect.meta(meta_table)} WHERE {where}", params)
        self.db.rollback()
        return int(row[0]) if row else 0

    def make_holds_due(self) -> None:
        d = self.db.dialect
        self.db.execute(f"UPDATE {d.meta('hold')} SET next_attempt_at = {d.now}")
        self.db.commit()

    def holds(self) -> "HoldRetrier":
        return HoldRetrier(self.pool, self.applier, lambda: self.mappings, EncodePolicy())

    def checkpoint_row(self) -> tuple[Any, ...]:
        row = self.db.fetchone(f"SELECT sequence_number, last_ts_ns, last_arrival_at, caught_up_at, closed, lease_owner "
                               f"FROM {self.db.dialect.meta('checkpoint')} WHERE shard_id = %s", (self.shard,))
        self.db.rollback()
        assert row is not None
        return row


@contextmanager
def apply_env(target: DbTarget, *, pool_size: int = 2, kill_point: Any = None, connect: Any = None,
              extra_ddl: Callable[[Callable[[str], str]], Sequence[str]] = lambda q: (),
              **applier_options: Any) -> Iterator[ApplyEnv]:
    """``extra_ddl`` gets a function that quotes a table name and returns more target DDL, run
    before the mapping is derived (a column DSQL does not have, for example)."""
    s = f"app_{uuid.uuid4().hex[:8]}"
    db = open_db(target)
    pool: Optional[TargetPool] = None
    try:
        for statement in target_ddl(target.engine, s):
            db.execute(statement)
        for statement in extra_ddl(lambda table: f"{db.dialect.ident(s)}.{db.dialect.ident(table)}"):
            db.execute(statement)
        db.commit()
        schema.migrate(db)
        lease.acquire(db, ME, 60)
        checkpoint.ensure_shards(db, [ShardInfo("shardId-000000000000", None, None, "0", None)])
        mappings = derive_mappings(dsql_catalog(s), collect_target_catalog(db, [s]), MappingConfig(), target.engine)
        db.rollback()
        assert not mappings.infeasible, [m.reasons for m in mappings.infeasible]
        pool = TargetPool(connect or (lambda: open_db(target)), settings_for(target.engine, "fail"),
                          size=pool_size, acquire_timeout=10)
        applier_options.setdefault("retry", RetryPolicy(0.01, 0.05, 3))
        applier = Applier(pool, ME.owner_id, lambda: mappings, kill_point=kill_point or (lambda name: None),
                          **applier_options)
        yield ApplyEnv(target, s, db, pool, mappings, applier)
    finally:
        if pool is not None:
            pool.close()
        if target.engine == "aurora-mysql":
            db.rollback()
            db.execute(f"DROP DATABASE IF EXISTS `{s}`")
        db.close()
