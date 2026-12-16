# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import os
import re

import pytest

from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.host import ProcessIdentity, detect_instance_id, parse_owner_id, pid_alive
from dsql_fallback_replicator.meta.schema import MIGRATIONS, Migration, ddl_script, latest_version, pending_migrations
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

TABLES = {
    "meta_version", "stream_identity", "lease", "checkpoint", "watermark", "fragment_buffer", "dlq", "hold",
    "catalog_cache", "saved_objects", "tx_ledger", "canary", "verify_log", "cutback_log", "status_cache",
    "snapshot_progress",
}


def test_owner_id_round_trip() -> None:
    me = ProcessIdentity("i-0123456789abcdef0", 4123, 1_800_000_000)
    assert me.owner_id == "i-0123456789abcdef0:4123:1800000000"
    assert parse_owner_id(me.owner_id) == ("i-0123456789abcdef0", 4123)
    assert parse_owner_id("host:my:mac:12:34") == ("host:my:mac", 12)
    assert parse_owner_id("garbage") == ("garbage", None)


def test_pid_alive() -> None:
    assert pid_alive(os.getpid()) is True
    assert pid_alive(0) is False
    assert pid_alive(2**22 + 12345) is False


def test_instance_id_falls_back_to_hostname_when_metadata_is_disabled() -> None:
    assert detect_instance_id({"AWS_EC2_METADATA_DISABLED": "true"}).startswith("host:")


@pytest.mark.parametrize("dialect", [POSTGRESQL, MYSQL], ids=["postgresql", "mysql"])
def test_ddl_creates_every_table_idempotently(dialect) -> None:
    script = ddl_script(dialect)
    created = set(re.findall(r"CREATE TABLE IF NOT EXISTS \S*?[`.]?(\w+)[`]? \(", script))
    assert created == TABLES
    for statement in MIGRATIONS[0].statements(dialect):
        assert re.match(r"(CREATE (SCHEMA|DATABASE|TABLE|INDEX) IF NOT EXISTS|INSERT (IGNORE )?INTO)", statement)


def test_mysql_meta_uses_a_no_pad_binary_collation() -> None:
    # utf8mb4_bin is PAD SPACE: 'a' and 'a ' would share a watermark row.
    script = ddl_script(MYSQL)
    assert "CREATE DATABASE IF NOT EXISTS `_dfr_meta` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin" in script
    assert script.count("COLLATE=utf8mb4_0900_bin") == len(TABLES)
    assert "utf8mb4_bin" not in script.replace("utf8mb4_0900_bin", "")
    converted = re.findall(r"ALTER TABLE `_dfr_meta`.`(\w+)` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin",
                           script)
    assert set(converted) == TABLES       # version 2 converts stores made by version 1
    assert MIGRATIONS[1].statements(POSTGRESQL) == ("DROP TABLE IF EXISTS _dfr_meta.apply_log",)


def test_mysql_key_columns_fit_the_index_limit() -> None:
    # InnoDB: 3072 bytes per index, 4 bytes per utf8mb4 character.
    assert (128 + 640) * 4 <= 3072
    assert "`table_key`          VARCHAR(128) NOT NULL,\n  `pk`                 VARCHAR(640)" in ddl_script(MYSQL)


def test_watermark_has_no_ts_index_on_postgresql() -> None:
    script = ddl_script(POSTGRESQL)
    assert "watermark (ts_ns)" not in script
    assert "fillfactor = 70" in script


def test_newer_state_store_is_refused() -> None:
    with pytest.raises(ReplicatorError) as caught:
        pending_migrations(latest_version() + 1)
    assert "newer than this replicator" in caught.value.what


def test_pending_migrations_are_ordered() -> None:
    assert [m.version for m in MIGRATIONS] == list(range(1, len(MIGRATIONS) + 1))
    nxt = len(MIGRATIONS) + 1
    extra = (*MIGRATIONS, Migration(nxt, "x", ("SELECT 1",), ("SELECT 1",)))
    assert [m.version for m in pending_migrations(0, extra)] == list(range(1, nxt + 1))
    assert [m.version for m in pending_migrations(nxt - 1, extra)] == [nxt]
    assert pending_migrations(nxt, extra) == []
