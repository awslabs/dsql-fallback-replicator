# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import pytest

from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.meta import schema
from dsql_fallback_replicator.meta.schema import MIGRATIONS, Migration
from dsql_fallback_replicator.target.db import TargetDb
from dsql_fallback_replicator.target.dialect import META_SCHEMA

from ..unit.test_host_and_schema import TABLES

pytestmark = pytest.mark.integration


def meta_tables(db: TargetDb) -> set[str]:
    rows = db.fetchall("SELECT table_name FROM information_schema.tables WHERE table_schema = %s", (META_SCHEMA,))
    db.rollback()
    return {str(row[0]) for row in rows}


def test_migrate_creates_every_table_and_the_lease_row(db: TargetDb) -> None:
    assert schema.schema_version(db) == 0
    result = schema.migrate(db)
    assert (result.before, result.after) == (0, schema.latest_version())
    assert meta_tables(db) == TABLES
    assert db.fetchone(f"SELECT id, owner_id, heartbeat_seq FROM {db.dialect.meta('lease')}") == (1, None, 0)
    assert db.fetchone(f"SELECT schema_version FROM {db.dialect.meta('meta_version')}") == (schema.latest_version(),)


def test_migrate_is_safe_to_rerun(db: TargetDb) -> None:
    schema.migrate(db)
    again = schema.migrate(db)
    assert not again.changed
    assert db.fetchone(f"SELECT count(*) FROM {db.dialect.meta('lease')}") == (1,)


def test_printed_ddl_applies_cleanly_and_twice(db: TargetDb) -> None:
    """What `setup ddl` gives a DBA must work as-is, and re-running it must be harmless."""
    script = schema.ddl_script(db.dialect)
    without_comments = "\n".join(line for line in script.splitlines() if not line.startswith("--"))
    statements = [s.strip() for s in without_comments.split(";\n") if s.strip()]
    for _ in range(2):
        for statement in statements:
            db.execute(statement.removesuffix(";"))
        db.commit()
    assert schema.schema_version(db) == schema.latest_version()
    assert not schema.migrate(db).changed


def test_a_later_migration_is_applied_in_order(db: TargetDb) -> None:
    schema.migrate(db)
    d = db.dialect
    current = schema.latest_version()
    later = Migration(
        current + 1, "test table",
        (f"CREATE TABLE IF NOT EXISTS {META_SCHEMA}.extra (id integer PRIMARY KEY)",),
        (f"CREATE TABLE IF NOT EXISTS `{META_SCHEMA}`.`extra` (`id` INT PRIMARY KEY)",),
    )
    result = schema.migrate(db, (*MIGRATIONS, later))
    assert (result.before, result.after) == (current, current + 1)
    assert "extra" in meta_tables(db)
    # This build does not know the later version: run must refuse the newer store.
    with pytest.raises(ReplicatorError) as caught:
        schema.require_current(db)
    assert "newer than this replicator" in caught.value.what
    db.execute(f"DROP TABLE {d.meta('extra')}")
    db.commit()


def test_run_requires_the_current_schema(db: TargetDb) -> None:
    with pytest.raises(ReplicatorError) as caught:
        schema.require_current(db)
    assert "does not exist" in caught.value.what
    schema.migrate(db)
    assert schema.require_current(db) == schema.latest_version()


def test_watermark_keys_are_case_accent_and_trailing_space_sensitive(db: TargetDb) -> None:
    """A case-insensitive or PAD SPACE collation would merge two primary keys and break last-writer-wins."""
    schema.migrate(db)
    table = db.dialect.meta("watermark")
    for pk in ("abc", "ABC", "abç", "abc "):
        db.execute(f"INSERT INTO {table} (table_key, pk, ts_ns) VALUES (%s, %s, %s)", ("public.t", pk, 1))
    db.commit()
    assert db.fetchone(f"SELECT count(*) FROM {table}") == (4,)


def test_version_1_mysql_store_is_converted_to_a_no_pad_collation(db: TargetDb) -> None:
    """Stores created by version 1 used utf8mb4_bin (PAD SPACE); version 2 converts them."""
    if not db.dialect.is_mysql:
        pytest.skip("MySQL only")
    v1 = MIGRATIONS[0]
    old = Migration(1, v1.description, v1.postgresql,
                    tuple(st.replace("utf8mb4_0900_bin", "utf8mb4_bin") for st in v1.mysql))
    schema.migrate(db, (old,))
    table = db.dialect.meta("watermark")
    db.execute(f"INSERT INTO {table} (table_key, pk, ts_ns) VALUES ('public.t', 'a', 1)")
    db.commit()
    result = schema.migrate(db)
    assert (result.before, result.after) == (1, schema.latest_version())
    rows = db.fetchall("SELECT DISTINCT collation_name FROM information_schema.columns "
                       "WHERE table_schema = %s AND collation_name IS NOT NULL", (META_SCHEMA,))
    assert {r[0] for r in rows} == {"utf8mb4_0900_bin"}
    db.execute(f"INSERT INTO {table} (table_key, pk, ts_ns) VALUES ('public.t', 'a ', 1)")
    db.commit()
    assert db.fetchone(f"SELECT count(*) FROM {table}") == (2,)


def test_watermark_accepts_the_longest_key(db: TargetDb) -> None:
    schema.migrate(db)
    table = db.dialect.meta("watermark")
    db.execute(f"INSERT INTO {table} (table_key, pk, ts_ns) VALUES (%s, %s, %s)", ("s" * 128, "é" * 640, 1))
    db.commit()
    assert db.fetchone(f"SELECT length(pk) FROM {table}") in {(640,), (1280,)}
