# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The ``_dfr_meta`` state store: DDL, migrations and version checks (requirements 7-2, 1-11).

The state store lives in the target database so that data changes and replication
progress commit in one transaction (design appendix B).

Migrations only move forward. Each one is idempotent (``IF NOT EXISTS``, ignore-on-conflict
seeds) because MySQL DDL commits implicitly and a migration can stop half way.
"""

from __future__ import annotations

import re

import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Optional

from .. import __version__
from ..errors import ReplicatorError
from ..runnable import dfr, init_command
from ..target.db import TargetDb
from ..target.dialect import META_SCHEMA, Dialect

_PG_V1: tuple[str, ...] = (
    f"CREATE SCHEMA IF NOT EXISTS {META_SCHEMA}",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.meta_version (
  id                 smallint PRIMARY KEY CHECK (id = 1),
  schema_version     integer NOT NULL,
  replicator_version text NOT NULL,
  installed_at       timestamptz NOT NULL DEFAULT now(),
  updated_at         timestamptz NOT NULL DEFAULT now()
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.stream_identity (
  id                 smallint PRIMARY KEY CHECK (id = 1),
  dsql_cluster_id    text NOT NULL,
  cdc_stream_id      text NOT NULL,
  kinesis_arn        text NOT NULL,
  kinesis_created_at timestamptz NOT NULL,
  target_engine      text NOT NULL,
  recorded_at        timestamptz NOT NULL
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.lease (
  id                 smallint PRIMARY KEY CHECK (id = 1),
  owner_id           text,
  instance_id        text,
  acquired_at        timestamptz,
  heartbeat_at       timestamptz,
  heartbeat_seq      bigint NOT NULL DEFAULT 0,
  ttl_seconds        integer NOT NULL DEFAULT 60,
  frozen_at          timestamptz,
  frozen_by          text,
  frozen_reason      text
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.checkpoint (
  shard_id           text PRIMARY KEY,
  parent_shard_ids   text[] NOT NULL DEFAULT '{{}}',
  sequence_number    text,
  last_ts_ns         bigint,
  last_arrival_at    timestamptz,
  caught_up_at       timestamptz,
  closed             boolean NOT NULL DEFAULT false,
  lease_owner        text,
  committed_at       timestamptz,
  reset_position     text,
  reset_at           timestamptz
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.watermark (
  table_key          text NOT NULL,
  pk                 text NOT NULL,
  ts_ns              bigint NOT NULL,
  deleted            boolean NOT NULL DEFAULT false,
  writer_tag         char(36),
  PRIMARY KEY (table_key, pk)
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.01, autovacuum_analyze_scale_factor = 0.02)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.fragment_buffer (
  chunk_id           text NOT NULL,
  idx                integer NOT NULL,
  data               text NOT NULL,
  total_fragments    integer,
  crc32c             text,
  image              text,
  arrived_at         timestamptz NOT NULL,
  first_seen_at      timestamptz NOT NULL,
  PRIMARY KEY (chunk_id, idx)
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.dlq (
  id                 bigserial PRIMARY KEY,
  shard_id           text,
  sequence_number    text,
  table_key          text,
  pk                 text,
  ts_ns              bigint,
  raw_json           text NOT NULL,
  error_class        text NOT NULL,
  error_code         text,
  error_message      text,
  attempts           integer NOT NULL,
  received_at        timestamptz NOT NULL,
  status             text NOT NULL DEFAULT 'pending',
  replayed_at        timestamptz
)""",
    f"CREATE INDEX IF NOT EXISTS dlq_status_idx ON {META_SCHEMA}.dlq (status, received_at)",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.hold (
  id                 bigserial PRIMARY KEY,
  table_key          text NOT NULL,
  pk                 text NOT NULL,
  ts_ns              bigint NOT NULL,
  raw_json           text NOT NULL,
  constraint_name    text,
  held_since         timestamptz NOT NULL,
  attempts           integer NOT NULL DEFAULT 0,
  next_attempt_at    timestamptz NOT NULL,
  UNIQUE (table_key, pk)
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.catalog_cache (
  side               text PRIMARY KEY,
  snapshot_json      text NOT NULL,
  taken_at           timestamptz NOT NULL
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.saved_objects (
  object_type        text NOT NULL,
  object_name        text NOT NULL,
  table_key          text NOT NULL,
  definition         text NOT NULL,
  saved_at           timestamptz NOT NULL,
  restored_at        timestamptz,
  PRIMARY KEY (object_type, object_name)
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.tx_ledger (
  tx_id              text PRIMARY KEY,
  total_records      integer NOT NULL,
  received_count     integer NOT NULL DEFAULT 0,
  record_ids         text[] NOT NULL DEFAULT '{{}}',
  table_keys         text[] NOT NULL DEFAULT '{{}}',
  first_seen_at      timestamptz NOT NULL,
  last_seen_at       timestamptz NOT NULL,
  first_arrival_at   timestamptz NOT NULL,
  status             text NOT NULL
)""",
    f"CREATE INDEX IF NOT EXISTS tx_ledger_status_idx ON {META_SCHEMA}.tx_ledger (status, first_arrival_at)",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.canary (
  id                 smallint PRIMARY KEY,
  seq                bigint NOT NULL,
  written_at         timestamptz NOT NULL,
  applied_at         timestamptz NOT NULL
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.verify_log (
  table_key          text PRIMARY KEY,
  last_match_at      timestamptz,
  last_match_ts_ns   bigint,
  last_mismatch_at   timestamptz,
  mismatch_detail    text
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.cutback_log (
  id                 bigserial PRIMARY KEY,
  kind               text NOT NULL,
  started_at         timestamptz NOT NULL,
  finished_at        timestamptz,
  report_json        text NOT NULL,
  actions_json       text
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.status_cache (
  cache_key          text PRIMARY KEY,
  value_json         text NOT NULL,
  updated_at         timestamptz NOT NULL
)""",
    f"""CREATE TABLE IF NOT EXISTS {META_SCHEMA}.snapshot_progress (
  table_key          text PRIMARY KEY,
  phase              text NOT NULL,
  cursor_json        text,
  rows_upserted      bigint NOT NULL DEFAULT 0,
  rows_deleted       bigint NOT NULL DEFAULT 0,
  started_at         timestamptz NOT NULL,
  updated_at         timestamptz NOT NULL,
  completed_at       timestamptz
)""",
    f"INSERT INTO {META_SCHEMA}.lease (id) VALUES (1) ON CONFLICT (id) DO NOTHING",
)

_M = f"`{META_SCHEMA}`"
_COLLATION = "utf8mb4_0900_bin"
_InnoDB = f"ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE={_COLLATION}"
_UTC = "(UTC_TIMESTAMP(6))"

# Key columns are VARCHAR because MySQL cannot index TEXT without a prefix length. The
# collation must compare keys exactly (design §2.3): the default *_ai_ci collation would treat
# 'abc' and 'ABC' as one primary key, and utf8mb4_bin (PAD SPACE) would treat 'a' and 'a ' as
# one. Either silently breaks last-writer-wins. utf8mb4_0900_bin is binary and NO PAD.
_MYSQL_V1: tuple[str, ...] = (
    f"CREATE DATABASE IF NOT EXISTS {_M} CHARACTER SET utf8mb4 COLLATE {_COLLATION}",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`meta_version` (
  `id`                 SMALLINT NOT NULL PRIMARY KEY,
  `schema_version`     INT NOT NULL,
  `replicator_version` VARCHAR(64) NOT NULL,
  `installed_at`       DATETIME(6) NOT NULL DEFAULT {_UTC},
  `updated_at`         DATETIME(6) NOT NULL DEFAULT {_UTC},
  CONSTRAINT `meta_version_singleton` CHECK (`id` = 1)
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`stream_identity` (
  `id`                 SMALLINT NOT NULL PRIMARY KEY,
  `dsql_cluster_id`    VARCHAR(128) NOT NULL,
  `cdc_stream_id`      VARCHAR(128) NOT NULL,
  `kinesis_arn`        VARCHAR(512) NOT NULL,
  `kinesis_created_at` DATETIME(6) NOT NULL,
  `target_engine`      VARCHAR(32) NOT NULL,
  `recorded_at`        DATETIME(6) NOT NULL,
  CONSTRAINT `stream_identity_singleton` CHECK (`id` = 1)
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`lease` (
  `id`                 SMALLINT NOT NULL PRIMARY KEY,
  `owner_id`           VARCHAR(255),
  `instance_id`        VARCHAR(255),
  `acquired_at`        DATETIME(6),
  `heartbeat_at`       DATETIME(6),
  `heartbeat_seq`      BIGINT NOT NULL DEFAULT 0,
  `ttl_seconds`        INT NOT NULL DEFAULT 60,
  `frozen_at`          DATETIME(6),
  `frozen_by`          VARCHAR(255),
  `frozen_reason`      TEXT,
  CONSTRAINT `lease_singleton` CHECK (`id` = 1)
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`checkpoint` (
  `shard_id`           VARCHAR(128) NOT NULL PRIMARY KEY,
  `parent_shard_ids`   JSON NOT NULL DEFAULT (JSON_ARRAY()),
  `sequence_number`    VARCHAR(128),
  `last_ts_ns`         BIGINT,
  `last_arrival_at`    DATETIME(6),
  `caught_up_at`       DATETIME(6),
  `closed`             TINYINT(1) NOT NULL DEFAULT 0,
  `lease_owner`        VARCHAR(255),
  `committed_at`       DATETIME(6),
  `reset_position`     VARCHAR(16),
  `reset_at`           DATETIME(6)
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`watermark` (
  `table_key`          VARCHAR(128) NOT NULL,
  `pk`                 VARCHAR(640) NOT NULL,
  `ts_ns`              BIGINT NOT NULL,
  `deleted`            TINYINT(1) NOT NULL DEFAULT 0,
  `writer_tag`         CHAR(36),
  PRIMARY KEY (`table_key`, `pk`)
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`fragment_buffer` (
  `chunk_id`           VARCHAR(128) NOT NULL,
  `idx`                INT NOT NULL,
  `data`               LONGTEXT NOT NULL,
  `total_fragments`    INT,
  `crc32c`             VARCHAR(16),
  `image`              VARCHAR(8),
  `arrived_at`         DATETIME(6) NOT NULL,
  `first_seen_at`      DATETIME(6) NOT NULL,
  PRIMARY KEY (`chunk_id`, `idx`)
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`dlq` (
  `id`                 BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  `shard_id`           VARCHAR(128),
  `sequence_number`    VARCHAR(128),
  `table_key`          VARCHAR(128),
  `pk`                 VARCHAR(640),
  `ts_ns`              BIGINT,
  `raw_json`           LONGTEXT NOT NULL,
  `error_class`        VARCHAR(64) NOT NULL,
  `error_code`         VARCHAR(64),
  `error_message`      TEXT,
  `attempts`           INT NOT NULL,
  `received_at`        DATETIME(6) NOT NULL,
  `status`             VARCHAR(16) NOT NULL DEFAULT 'pending',
  `replayed_at`        DATETIME(6),
  KEY `dlq_status_idx` (`status`, `received_at`)
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`hold` (
  `id`                 BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  `table_key`          VARCHAR(128) NOT NULL,
  `pk`                 VARCHAR(640) NOT NULL,
  `ts_ns`              BIGINT NOT NULL,
  `raw_json`           LONGTEXT NOT NULL,
  `constraint_name`    VARCHAR(255),
  `held_since`         DATETIME(6) NOT NULL,
  `attempts`           INT NOT NULL DEFAULT 0,
  `next_attempt_at`    DATETIME(6) NOT NULL,
  UNIQUE KEY `hold_table_pk` (`table_key`, `pk`)
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`catalog_cache` (
  `side`               VARCHAR(16) NOT NULL PRIMARY KEY,
  `snapshot_json`      LONGTEXT NOT NULL,
  `taken_at`           DATETIME(6) NOT NULL
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`saved_objects` (
  `object_type`        VARCHAR(32) NOT NULL,
  `object_name`        VARCHAR(192) NOT NULL,
  `table_key`          VARCHAR(128) NOT NULL,
  `definition`         LONGTEXT NOT NULL,
  `saved_at`           DATETIME(6) NOT NULL,
  `restored_at`        DATETIME(6),
  PRIMARY KEY (`object_type`, `object_name`)
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`tx_ledger` (
  `tx_id`              VARCHAR(128) NOT NULL PRIMARY KEY,
  `total_records`      INT NOT NULL,
  `received_count`     INT NOT NULL DEFAULT 0,
  `record_ids`         JSON NOT NULL DEFAULT (JSON_ARRAY()),
  `table_keys`         JSON NOT NULL DEFAULT (JSON_ARRAY()),
  `first_seen_at`      DATETIME(6) NOT NULL,
  `last_seen_at`       DATETIME(6) NOT NULL,
  `first_arrival_at`   DATETIME(6) NOT NULL,
  `status`             VARCHAR(16) NOT NULL,
  KEY `tx_ledger_status_idx` (`status`, `first_arrival_at`)
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`canary` (
  `id`                 SMALLINT NOT NULL PRIMARY KEY,
  `seq`                BIGINT NOT NULL,
  `written_at`         DATETIME(6) NOT NULL,
  `applied_at`         DATETIME(6) NOT NULL
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`verify_log` (
  `table_key`          VARCHAR(128) NOT NULL PRIMARY KEY,
  `last_match_at`      DATETIME(6),
  `last_match_ts_ns`   BIGINT,
  `last_mismatch_at`   DATETIME(6),
  `mismatch_detail`    TEXT
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`cutback_log` (
  `id`                 BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  `kind`               VARCHAR(16) NOT NULL,
  `started_at`         DATETIME(6) NOT NULL,
  `finished_at`        DATETIME(6),
  `report_json`        LONGTEXT NOT NULL,
  `actions_json`       LONGTEXT
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`status_cache` (
  `cache_key`          VARCHAR(128) NOT NULL PRIMARY KEY,
  `value_json`         LONGTEXT NOT NULL,
  `updated_at`         DATETIME(6) NOT NULL
) {_InnoDB}""",
    f"""CREATE TABLE IF NOT EXISTS {_M}.`snapshot_progress` (
  `table_key`          VARCHAR(128) NOT NULL PRIMARY KEY,
  `phase`              VARCHAR(16) NOT NULL,
  `cursor_json`        LONGTEXT,
  `rows_upserted`      BIGINT NOT NULL DEFAULT 0,
  `rows_deleted`       BIGINT NOT NULL DEFAULT 0,
  `started_at`         DATETIME(6) NOT NULL,
  `updated_at`         DATETIME(6) NOT NULL,
  `completed_at`       DATETIME(6)
) {_InnoDB}""",
    f"INSERT IGNORE INTO {_M}.`lease` (`id`) VALUES (1)",
)


@dataclass(frozen=True)
class Migration:
    version: int
    description: str
    postgresql: tuple[str, ...]
    mysql: tuple[str, ...]

    def statements(self, dialect: Dialect) -> tuple[str, ...]:
        return self.mysql if dialect.is_mysql else self.postgresql


_MYSQL_TABLES = tuple(re.findall(rf"CREATE TABLE IF NOT EXISTS {re.escape(_M)}\.`(\w+)`", "\n".join(_MYSQL_V1)))

# Version 2: stores created by version 1 used utf8mb4_bin, which pads spaces ('a' = 'a ').
# Converting to a NO PAD collation only makes more keys distinct, so it cannot fail on a
# duplicate. Each statement commits on its own and can be repeated. apply_log is gone on both
# engines (D60).
_PG_V2: tuple[str, ...] = (f"DROP TABLE IF EXISTS {META_SCHEMA}.apply_log",)
_MYSQL_V2: tuple[str, ...] = (
    f"DROP TABLE IF EXISTS {_M}.`apply_log`",
    f"ALTER DATABASE {_M} CHARACTER SET utf8mb4 COLLATE {_COLLATION}",
    *(f"ALTER TABLE {_M}.`{t}` CONVERT TO CHARACTER SET utf8mb4 COLLATE {_COLLATION}" for t in _MYSQL_TABLES),
)

MIGRATIONS: tuple[Migration, ...] = (
    Migration(1, "initial schema", _PG_V1, _MYSQL_V1),
    Migration(2, "MySQL: NO PAD binary collation for keys; drop apply_log", _PG_V2, _MYSQL_V2),
)


def latest_version(migrations: Sequence[Migration] = MIGRATIONS) -> int:
    return migrations[-1].version


@dataclass(frozen=True)
class MigrationResult:
    before: int
    after: int

    @property
    def changed(self) -> bool:
        return self.before != self.after


def schema_version(db: TargetDb) -> int:
    """Current schema version; 0 when ``_dfr_meta`` does not exist yet."""
    if db.dialect.is_mysql:
        exists = db.fetchone(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = 'meta_version'",
            (META_SCHEMA,),
        )
    else:
        exists = db.fetchone("SELECT to_regclass(%s)", (f"{META_SCHEMA}.meta_version",))
        exists = exists if exists and exists[0] is not None else None
    if not exists:
        return 0
    row = db.fetchone(f"SELECT schema_version FROM {db.dialect.meta('meta_version')} WHERE id = 1")
    return int(row[0]) if row else 0


class StateStoreVersionError(ReplicatorError):
    """``_dfr_meta`` is missing, or at a schema version this build does not use. Exit 1 like any
    error of a command; ``run`` makes it a configuration error, which systemd does not restart."""


def pending_migrations(current: int, migrations: Sequence[Migration] = MIGRATIONS) -> list[Migration]:
    """The migrations ``migrate`` would apply to a store at ``current`` (0: none yet), in order;
    reads nothing, so init's check phase says what it would change before it changes it (S14).
    ``StateStoreVersionError`` for a store newer than this build."""
    newest = latest_version(migrations)
    if current > newest:
        raise StateStoreVersionError(
            f"_dfr_meta is at schema version {current}, newer than this replicator understands ({newest})",
            why=f"a newer dsql-fallback-replicator created or migrated it; this is version {__version__}",
            action="run the newer replicator version: the state store cannot be downgraded",
        )
    return [m for m in migrations if m.version > current]


# How a migration's change begins (``change_text``): start's question knows from it that the word
# also migrates the store, which an older version cannot read after (qw13 of the 2026-12-09 CLI
# benchmark).
MIGRATE_PREFIX = f"migrate {META_SCHEMA} from "


def change_text(current: int, migrations: Sequence[Migration] = MIGRATIONS) -> Optional[str]:
    """What ``migrate`` would do, as init's would-change list says it: ``create _dfr_meta (schema
    version 2)``, ``migrate _dfr_meta from 1 to 2, one way: an older version cannot read it
    after`` (there is no downgrade: ``pending_migrations``); None when the store is current."""
    pending = pending_migrations(current, migrations)
    if not pending:
        return None
    newest = latest_version(migrations)
    if current == 0:
        return f"create {META_SCHEMA} (schema version {newest})"
    return f"{MIGRATE_PREFIX}{current} to {newest}, one way: an older version cannot read it after"


def migrate(db: TargetDb, migrations: Sequence[Migration] = MIGRATIONS) -> MigrationResult:
    """Apply pending migrations under a migration lock. Requires DDL privileges."""
    _lock(db)
    try:
        before = schema_version(db)
        for migration in pending_migrations(before, migrations):
            for statement in migration.statements(db.dialect):
                db.execute(statement)
            _record_version(db, migration.version)
            db.commit()
        after = schema_version(db)
        db.commit()
    except BaseException:
        db.rollback()
        raise
    finally:
        _unlock(db)
    return MigrationResult(before, after)


def require_current(db: TargetDb, migrations: Sequence[Migration] = MIGRATIONS) -> int:
    """For ``run``: the state store must exist and be exactly the version this build expects."""
    current = schema_version(db)
    db.rollback()
    newest = latest_version(migrations)
    if current == newest:
        return current
    if current == 0:
        raise StateStoreVersionError(
            "_dfr_meta does not exist on the target",
            action="init creates it",
            commands=(init_command(),),
        )
    pending_migrations(current, migrations)  # raises when the store is newer
    raise StateStoreVersionError(
        f"_dfr_meta is at schema version {current}; this replicator needs {newest}",
        why="the replicator was upgraded and the state store has not been migrated",
        action="stop replication, then init migrates the state store, one way: an older version cannot read it "
               "after; then start replication",
        commands=(dfr("stop"), dfr("init"), dfr("start")),
    )


def ddl_script(dialect: Dialect, migrations: Sequence[Migration] = MIGRATIONS) -> str:
    """Every migration as one script, for a DBA to review and apply (``setup ddl``)."""
    meta_version = dialect.meta("meta_version")
    lines = [
        f"-- dsql-fallback-replicator {__version__}: _dfr_meta for {dialect.engine}",
        f"-- Schema version {latest_version(migrations)}. Safe to re-run.",
    ]
    for migration in migrations:
        lines.append(f"\n-- migration {migration.version}: {migration.description}")
        lines.extend(f"{statement};" for statement in migration.statements(dialect))
        lines.append(_version_upsert_sql(dialect, meta_version, literal=(migration.version, __version__)) + ";")
    return "\n".join(lines) + "\n"


def _record_version(db: TargetDb, version: int) -> None:
    db.execute(_version_upsert_sql(db.dialect, db.dialect.meta("meta_version")), (version, __version__))


def _version_upsert_sql(dialect: Dialect, table: str, literal: Optional[tuple[int, str]] = None) -> str:
    if literal is None:
        values = "1, %s, %s"
    else:
        version, release = literal
        values = f"1, {int(version)}, '{release}'"
    if dialect.is_mysql:
        return (
            f"INSERT INTO {table} (`id`, `schema_version`, `replicator_version`) VALUES ({values}) AS new "
            "ON DUPLICATE KEY UPDATE `schema_version` = new.`schema_version`, "
            "`replicator_version` = new.`replicator_version`, `updated_at` = UTC_TIMESTAMP(6)"
        )
    return (
        f"INSERT INTO {table} (id, schema_version, replicator_version) VALUES ({values}) "
        "ON CONFLICT (id) DO UPDATE SET schema_version = EXCLUDED.schema_version, "
        "replicator_version = EXCLUDED.replicator_version, updated_at = now()"
    )


_PG_LOCK_KEY = 0x64667200  # "dfr\0": session advisory lock id for migrations
_LOCK_WAIT_SECONDS = 30


def _lock(db: TargetDb) -> None:
    if db.dialect.is_mysql:
        row = db.fetchone("SELECT GET_LOCK('_dfr_meta.migrate', %s)", (_LOCK_WAIT_SECONDS,))
        acquired = bool(row and row[0] == 1)
    else:
        deadline = time.monotonic() + _LOCK_WAIT_SECONDS
        while True:
            row = db.fetchone("SELECT pg_try_advisory_lock(%s)", (_PG_LOCK_KEY,))
            acquired = bool(row and row[0])
            if acquired or time.monotonic() >= deadline:
                break
            time.sleep(0.5)
    if not acquired:
        raise ReplicatorError(
            "another init is migrating _dfr_meta",
            why=f"the migration lock was not released within {_LOCK_WAIT_SECONDS} seconds",
            action="wait for the other init to finish, then run init again",
            commands=(dfr("init"),),
        )


def _unlock(db: TargetDb) -> None:
    try:
        if db.dialect.is_mysql:
            db.fetchone("SELECT RELEASE_LOCK('_dfr_meta.migrate')")
        else:
            db.execute("SELECT pg_advisory_unlock(%s)", (_PG_LOCK_KEY,))
        db.commit()
    except Exception:  # noqa: BLE001 - the lock dies with the session anyway
        pass
