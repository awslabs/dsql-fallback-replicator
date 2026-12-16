# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Catalog refresh during run, the target-drift retry, watermark GC and the Aurora check
(tasks 8.1, 8.5; requirements 5-9, 17-7~9, 17-11-1, 17-11-2, 17-11-4)."""

from __future__ import annotations

import io
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import pytest

from dsql_fallback_replicator.apply.applier import Applier, RetryPolicy
from dsql_fallback_replicator.apply.batch import BufferedRecord, build_batch, rebuild
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.model import Classification
from dsql_fallback_replicator.source.dsql_catalog import collect_dsql_catalog
from dsql_fallback_replicator.supervisor import gc
from dsql_fallback_replicator.supervisor.catalog_refresh import KNOWN_TABLES, CatalogRefresher, CatalogState
from dsql_fallback_replicator.target.catalog import collect_target_catalog, load_catalog
from dsql_fallback_replicator.target.db import TargetDb
from dsql_fallback_replicator.target.triggers import TriggerGuardError

from ..unit.cdc_records import change
from .apply_env import ME, ApplyEnv, apply_env
from .conftest import CLUSTER_ID, DbTarget

pytestmark = pytest.mark.integration


def standin_ddl(schema: str) -> list[str]:
    """The DSQL side of apply_env's tables."""
    return [
        f'CREATE SCHEMA "{schema}"',
        f'CREATE TABLE "{schema}".orders (id bigint PRIMARY KEY, qty integer, note text, price numeric(10,2), '
        "placed timestamptz)",
        f'CREATE TABLE "{schema}".users (id bigint PRIMARY KEY, email varchar(100) UNIQUE, name text)',
        f'CREATE TABLE "{schema}".pairs (a integer, b text, v integer, PRIMARY KEY (a, b))',
    ]


def run_sql(connect: Callable[[], TargetDb], *statements: str) -> None:
    db = connect()
    try:
        for statement in statements:
            db.execute(statement)
        db.commit()
    finally:
        db.close()


@contextmanager
def refresh_env(target: DbTarget, dsql_standin: Callable[[], TargetDb], *, on_infeasible: str = "fail",
                open_dsql: Callable[[], TargetDb] | None = None,
                triggers: str | None = None) -> Iterator[tuple[ApplyEnv, CatalogRefresher, io.StringIO]]:
    with apply_env(target) as env:
        run_sql(dsql_standin, *standin_ddl(env.schema))
        db = dsql_standin()
        try:
            dsql = collect_dsql_catalog(db, CLUSTER_ID)
        finally:
            db.close()
        target_catalog = collect_target_catalog(env.db, [env.schema])
        env.db.rollback()
        cfg = target.config(mapping={"on_infeasible": on_infeasible}, policy={"triggers": triggers})
        mappings = derive_mappings(dsql, target_catalog, cfg.mapping, target.engine, known_source_tables=dsql.tables)
        out = io.StringIO()
        state = CatalogState(dsql, target_catalog, mappings)
        published: list[CatalogState] = []
        refresher = CatalogRefresher(cfg, state=state, publish=published.append, open_dsql=open_dsql or dsql_standin,
                                     pool=env.pool, owner_id=ME.owner_id, log=configure_logging("INFO", out))
        yield env, refresher, out


def alter_target(env: ApplyEnv, statement: str) -> None:
    env.db.execute(statement.format(t=env.q("orders")))
    env.db.commit()


def test_columns_added_on_both_sides_join_the_mapping(target: DbTarget, dsql_standin: Callable[[], TargetDb]) -> None:
    with refresh_env(target, dsql_standin) as (env, refresher, out):
        assert refresher.refresh(reason="test").changes == ()
        run_sql(dsql_standin, f'ALTER TABLE "{env.schema}".orders ADD COLUMN extra integer')
        alter_target(env, "ALTER TABLE {t} ADD COLUMN extra integer")
        result = refresher.refresh(reason="test", force=True)
        assert f"dsql {env.schema}.orders: column extra added (int4)" in result.changes
        assert any(c.startswith(f"target {env.schema}.orders: column extra added") for c in result.changes)
        orders = refresher.state.mappings.tables[f"{env.schema}.orders"]
        assert orders.column("extra") is not None
        cached = load_catalog(env.db, "dsql")
        env.db.rollback()
        assert cached is not None and "extra" in cached.tables[f"{env.schema}.orders"].column_types
        assert sorted(cached.server[KNOWN_TABLES]) == sorted(refresher.state.dsql.server[KNOWN_TABLES])
        assert '"msg": "catalog changed"' in out.getvalue()


def test_a_new_dsql_table_without_a_target_table_is_unmapped_new(target: DbTarget,
                                                               dsql_standin: Callable[[], TargetDb]) -> None:
    with refresh_env(target, dsql_standin) as (env, refresher, out):
        run_sql(dsql_standin, f'CREATE TABLE "{env.schema}".events (id bigint PRIMARY KEY, body text)')
        result = refresher.refresh(reason="test")
        key = f"{env.schema}.events"
        assert result.unmapped_new == (key,)
        assert refresher.state.mappings.tables[key].classification is Classification.UNMAPPED_NEW
        assert "rollback would lose it" in out.getvalue()
        # Records of the new table are counted, not applied (17-11-4).
        batch = env.batch(change(key, "c", {"id": 1, "body": "x"}, 10))
        assert batch.stats.unmapped == {key: 1}          # the old mapping did not know the table
        rebuilt = rebuild(batch, refresher.state.mappings, EncodePolicy(), "ignore")
        assert rebuilt.stats.skipped == {key: 1} and not rebuilt.rows


@pytest.mark.parametrize("policy", ["fail", "exclude-table"])
def test_a_table_that_becomes_infeasible_follows_the_policy(target: DbTarget, dsql_standin: Callable[[], TargetDb],
                                                           policy: str) -> None:
    with refresh_env(target, dsql_standin, on_infeasible=policy) as (env, refresher, out):
        drop_pk = ("ALTER TABLE {t} DROP PRIMARY KEY" if env.engine == "aurora-mysql"
                   else "ALTER TABLE {t} DROP CONSTRAINT orders_pkey")
        alter_target(env, drop_pk)
        if policy == "fail":
            with pytest.raises(ReplicatorError, match="cannot be replicated"):
                refresher.refresh(reason="test")
            return
        result = refresher.refresh(reason="test")
        assert result.excluded == (f"{env.schema}.orders",)
        assert refresher.state.mappings.tables[f"{env.schema}.orders"].classification is Classification.EXCLUDED
        assert '"msg": "table is no longer replicated: it became infeasible"' in out.getvalue()


def test_dsql_down_keeps_the_cache_and_still_reads_the_target(target: DbTarget,
                                                            dsql_standin: Callable[[], TargetDb]) -> None:
    def unreachable() -> TargetDb:
        raise ReplicatorError("cannot connect to Aurora DSQL", why="timeout")

    with refresh_env(target, dsql_standin, open_dsql=unreachable) as (env, refresher, out):
        before = refresher.state.dsql
        alter_target(env, "ALTER TABLE {t} ADD COLUMN extra integer")
        result = refresher.refresh(reason="test")
        assert result.dsql_error == "cannot connect to Aurora DSQL"
        assert refresher.state.dsql is before
        assert any("column extra added" in c for c in result.changes)
        assert '"msg": "DSQL catalog refresh failed; using the cached catalog"' in out.getvalue()


def test_refresh_is_rate_limited_unless_forced(target: DbTarget, dsql_standin: Callable[[], TargetDb]) -> None:
    with refresh_env(target, dsql_standin) as (env, refresher, out):
        assert refresher.refresh(reason="a").ran
        assert not refresher.refresh(reason="b").ran
        assert refresher.refresh(reason="c", force=True).ran


def test_a_column_dropped_on_the_target_is_retried_after_a_refresh(target: DbTarget,
                                                                 dsql_standin: Callable[[], TargetDb]) -> None:
    """17-11-2: unknown column -> re-read the target catalog -> rebuild -> apply once more."""
    with refresh_env(target, dsql_standin) as (env, refresher, out):
        stale = refresher.state.mappings
        alter_target(env, "ALTER TABLE {t} DROP COLUMN note")

        def on_error(batch):  # type: ignore[no-untyped-def]
            refresher.refresh(reason="target rejected", dsql=False, force=True)
            return rebuild(batch, refresher.state.mappings, EncodePolicy(), "ignore")

        applier = Applier(env.pool, ME.owner_id, lambda: refresher.state.mappings, kill_point=lambda n: None,
                          retry=RetryPolicy(0.01, 0.05, 2), on_catalog_error=on_error)
        row = {"id": 1, "qty": 2, "note": "gone on the target", "price": "1.00", "placed": None}
        batch = build_batch(env.shard, [BufferedRecord("1", datetime.now(timezone.utc),
                                                       change(f"{env.schema}.orders", "c", row, 10))],
                            stale, EncodePolicy())
        result = applier.apply(batch)
        assert result.winners == 1 and result.dlq == 0
        assert [r[:2] for r in env.rows("orders")] == [(1, 2)]
        assert env.count("dlq") == 0


def test_watermark_gc_walks_the_key_in_ranges_and_resumes(target: DbTarget) -> None:
    with apply_env(target) as env:
        d = env.db.dialect
        now = datetime(2026, 11, 1, tzinfo=timezone.utc)
        cutoff = gc.cutoff_ns(now, timedelta(hours=168))
        rows = [("app.t", f"{i:02d}", cutoff - 1 if i % 2 else cutoff + 1) for i in range(1, 8)]
        rows += [("app.u", "01", cutoff - 5)]
        for key, pk, ts in rows:
            env.db.execute(f"INSERT INTO {d.meta('watermark')} (table_key, pk, ts_ns, deleted) VALUES (%s, %s, %s, %s)",
                           (key, pk, ts, True))
        env.db.commit()
        positions = []
        deleted = 0
        for _ in range(10):
            step = gc.watermark_step(env.db, cutoff, gc.load_position(env.db), rows=3)
            gc.save_position(env.db, step.position)
            env.db.commit()
            positions.append(step.position)
            deleted += step.deleted
            if step.position is None:
                break
        assert positions == [("app.t", "03"), ("app.t", "06"), None]
        assert deleted == 5
        left = env.db.fetchall(f"SELECT table_key, pk FROM {d.meta('watermark')} ORDER BY table_key, pk")
        env.db.rollback()
        assert left == [("app.t", "02"), ("app.t", "04"), ("app.t", "06")]
        assert gc.load_position(env.db) is None      # the next run starts over
        env.db.rollback()


def test_watermark_gc_keeps_keys_a_dead_letter_or_hold_still_needs(target: DbTarget) -> None:
    # A replayed dead letter carries its old ts_ns: without the newer watermark it would win.
    with apply_env(target) as env:
        d = env.db.dialect
        cutoff = gc.cutoff_ns(datetime(2026, 11, 1, tzinfo=timezone.utc), timedelta(hours=168))
        for pk in ("dead", "held", "replayed", "free"):
            env.db.execute(f"INSERT INTO {d.meta('watermark')} (table_key, pk, ts_ns, deleted) VALUES (%s, %s, %s, %s)",
                           ("app.t", pk, cutoff - 10, True))
        for pk, status in (("dead", "pending"), ("replayed", "replayed")):
            env.db.execute(f"INSERT INTO {d.meta('dlq')} (shard_id, sequence_number, table_key, pk, ts_ns, raw_json, "
                           f"error_class, attempts, received_at, status) VALUES (%s, %s, %s, %s, %s, %s, %s, 1, {d.now}, %s)",
                           ("s", "1", "app.t", pk, cutoff - 20, "{}", "permanent", status))
        env.db.execute(f"INSERT INTO {d.meta('hold')} (table_key, pk, ts_ns, raw_json, held_since, next_attempt_at) "
                       f"VALUES (%s, %s, %s, %s, {d.now}, {d.now})", ("app.t", "held", cutoff - 20, "{}"))
        env.db.commit()
        step = gc.watermark_step(env.db, cutoff, None)
        env.db.commit()
        assert step.deleted == 2
        left = env.db.fetchall(f"SELECT pk FROM {d.meta('watermark')} ORDER BY pk")
        env.db.rollback()
        assert [r[0] for r in left] == ["dead", "held"]


def test_aurora_check_reads_slots_or_binlog(target: DbTarget) -> None:
    with apply_env(target) as env:
        check = gc.aurora_check(env.db)
        env.db.rollback()
        if env.engine == "aurora-mysql":
            assert check.binlog in {"OFF", "ROW", "MIXED", "STATEMENT"}
        else:
            assert check.inactive_slots == [] and check.error is None


def test_a_mysql_trigger_created_during_run_stops_it(mysql_target: DbTarget,
                                                     dsql_standin: Callable[[], TargetDb]) -> None:
    with refresh_env(mysql_target, dsql_standin, triggers="drop-and-restore") as (env, refresher, out):
        alter_target(env, f"CREATE TRIGGER `{env.schema}`.orders_bi BEFORE INSERT ON {{t}} FOR EACH ROW "
                          "SET NEW.qty = NEW.qty + 1")
        before = refresher.state
        with pytest.raises(TriggerGuardError) as caught:
            refresher.refresh(reason="test", force=True)
        assert f"{env.schema}.orders_bi" in caught.value.what
        assert refresher.state is before                 # the new catalog was not published



# --------------------------------------------------------------------------- the mapping run applies (D42)


def test_a_refresh_publishes_the_mapping_run_adopts(target: DbTarget, dsql_standin: Callable[[], TargetDb]) -> None:
    """A resync compares its mapping with run's fingerprints: each mapping run adopts is published, and
    a forced refresh that changed nothing publishes again (run's answer to a refresh request)."""
    from dsql_fallback_replicator.mapping.fingerprint import fingerprints
    from dsql_fallback_replicator.meta import run_mapping

    with refresh_env(target, dsql_standin) as (env, refresher, out):
        assert run_mapping.published(env.db) is None
        env.db.rollback()
        run_sql(dsql_standin, f'ALTER TABLE "{env.schema}".orders ADD COLUMN extra integer')
        alter_target(env, "ALTER TABLE {t} ADD COLUMN extra integer")
        refresher.refresh(reason="test", force=True)
        first = run_mapping.published(env.db)
        env.db.rollback()
        assert first is not None and first.owner == ME.owner_id
        assert dict(first.fingerprints) == fingerprints(refresher.state.mappings)
        assert f"{env.schema}.orders" in first.fingerprints
        # Nothing to read again (neither side): the forced refresh still answers with a new publication.
        result = refresher.refresh(reason="asked by admin mapping refresh", dsql=False, target=False, force=True)
        again = run_mapping.published(env.db)
        env.db.rollback()
        assert result.ran and result.changes == () and again is not None and again.at >= first.at
        assert dict(again.fingerprints) == dict(first.fingerprints)
