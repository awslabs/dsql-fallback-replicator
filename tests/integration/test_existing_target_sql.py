# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Batch F's SQL on a database that exists now (``target.existing``) against MySQL 8.0 and
PostgreSQL 16 (F-05 of batch F's review; plan section 7, step 4). A fake cannot show these: the
PostgreSQL drop counted ``_dfr_meta``'s own TOAST tables as outside dependents and refused every
time (F-1).

- the rows a replicated table already holds and the foreign keys of tables outside the
  replication to replicated ones (``tables_with_rows``, ``foreign_key_children``), on both engines;
- PostgreSQL: ``_dfr_meta`` dropped when nothing outside it depends on it, and refused (nothing
  dropped) while a view or a foreign key outside it does;
- MySQL: a trigger's drop behind an open transaction waits only its lock wait, deletes only that
  trigger's saved row and leaves the trigger, and the session's lock_wait_timeout is as before;
  the same for an AUTO_INCREMENT advance; a restore as the triggers' definers keeps their
  DEFINER and their FOLLOWS order; one as another definer without SET_USER_ID (1227) stays
  pending, and its statement, from the statements file, creates it as its definer."""

from __future__ import annotations

import random
import stat
from collections.abc import Iterator
from pathlib import Path

import pytest

from dsql_fallback_replicator.cli import admin_meta
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.meta import schema
from dsql_fallback_replicator.target import sequences, triggers
from dsql_fallback_replicator.target.catalog import TriggerInfo
from dsql_fallback_replicator.target.db import TargetDb
from dsql_fallback_replicator.target.server import ForeignKeyChild, foreign_key_children, tables_with_rows

from .conftest import DbTarget, open_db
from .test_baseline import Setup
from .test_init_triggers import connect_as, mysql_setup, mysql_user, scalar, sql  # noqa: F401  (the fixture)

pytestmark = pytest.mark.integration


def _name() -> str:
    return f"ex_{random.Random().randrange(16**8):08x}"


# --------------------------------------------------------------------------- rows and foreign keys (both engines)


@pytest.fixture
def outside(target: DbTarget) -> Iterator[tuple[DbTarget, str]]:
    """A schema (a database on MySQL) with replicated tables (orders with a row, users empty, items
    a child of orders) and two tables outside the replication: audit, whose foreign key to orders
    deletes its rows with them, and notes, whose key to users restricts."""
    s = _name()
    if target.engine == "aurora-mysql":
        statements = [f"CREATE DATABASE `{s}`",
                      f"CREATE TABLE `{s}`.orders (id BIGINT PRIMARY KEY) ENGINE=InnoDB",
                      f"CREATE TABLE `{s}`.users (id BIGINT PRIMARY KEY) ENGINE=InnoDB",
                      f"CREATE TABLE `{s}`.items (id BIGINT PRIMARY KEY, o BIGINT, FOREIGN KEY (o) REFERENCES "
                      f"`{s}`.orders (id)) ENGINE=InnoDB",
                      f"CREATE TABLE `{s}`.audit (id BIGINT PRIMARY KEY, o BIGINT, FOREIGN KEY (o) REFERENCES "
                      f"`{s}`.orders (id) ON DELETE CASCADE) ENGINE=InnoDB",
                      f"CREATE TABLE `{s}`.notes (id BIGINT PRIMARY KEY, u BIGINT, FOREIGN KEY (u) REFERENCES "
                      f"`{s}`.users (id) ON DELETE RESTRICT) ENGINE=InnoDB",
                      f"INSERT INTO `{s}`.orders VALUES (1)"]
        drop = [f"DROP DATABASE IF EXISTS `{s}`"]
    else:
        statements = [f'CREATE SCHEMA "{s}"',
                      f'CREATE TABLE "{s}".orders (id bigint PRIMARY KEY)',
                      f'CREATE TABLE "{s}".users (id bigint PRIMARY KEY)',
                      f'CREATE TABLE "{s}".items (id bigint PRIMARY KEY, o bigint REFERENCES "{s}".orders (id))',
                      f'CREATE TABLE "{s}".audit (id bigint PRIMARY KEY, o bigint REFERENCES "{s}".orders (id) '
                      "ON DELETE CASCADE)",
                      f'CREATE TABLE "{s}".notes (id bigint PRIMARY KEY, u bigint REFERENCES "{s}".users (id) '
                      "ON DELETE RESTRICT)",
                      f'INSERT INTO "{s}".orders VALUES (1)']
        drop = [f'DROP SCHEMA IF EXISTS "{s}" CASCADE']
    sql(target, *statements)
    try:
        yield target, s
    finally:
        sql(target, *drop)


def test_the_rows_a_replicated_table_holds_and_the_keys_of_tables_outside_it(outside: tuple[DbTarget, str]) -> None:
    target, s = outside
    replicated = [(s, "orders"), (s, "users"), (s, "items")]
    db = open_db(target)
    try:
        assert tables_with_rows(db, replicated) == [(s, "orders")]
        db.rollback()
        assert foreign_key_children(db, replicated) == [ForeignKeyChild(f"{s}.audit", f"{s}.orders", "CASCADE"),
                                                        ForeignKeyChild(f"{s}.notes", f"{s}.users", "RESTRICT")]
        db.rollback()
        # A child that is replicated is no outside one; nothing replicated, nothing to say.
        assert foreign_key_children(db, [*replicated, (s, "audit")]) == [
            ForeignKeyChild(f"{s}.notes", f"{s}.users", "RESTRICT")]
        assert foreign_key_children(db, []) == []
        db.rollback()
    finally:
        db.close()


# --------------------------------------------------------------------------- PostgreSQL: the drop of _dfr_meta


def _meta_exists(db: TargetDb) -> bool:
    found = scalar(db, "SELECT count(*) FROM pg_namespace WHERE nspname = '_dfr_meta'")
    return bool(found)


def test_pg_meta_is_dropped_only_when_nothing_outside_it_depends_on_it(pg_target: DbTarget) -> None:
    """F-1: _dfr_meta's own TOAST tables (and its other internal dependencies) never count; a view
    and a foreign key outside it do, and refuse the drop with nothing dropped."""
    db = open_db(pg_target)
    try:
        schema.migrate(db)
        db.commit()
        admin_meta._pg_drop_existing(db)
        assert not _meta_exists(db)
        schema.migrate(db)
        db.commit()
        s = _name()
        for statement in (f'CREATE SCHEMA "{s}"',
                          f'CREATE VIEW "{s}".leases AS SELECT id, owner_id FROM _dfr_meta.lease'):
            db.execute(statement)
        db.commit()
        with pytest.raises(ReplicatorError) as refused:
            admin_meta._pg_drop_existing(db)
        assert refused.value.what == f"_dfr_meta not dropped: 1 object outside it depends on it ({s}.leases)"
        assert _meta_exists(db)
        db.execute(f'DROP VIEW "{s}".leases')
        db.execute(f'CREATE TABLE "{s}".holders (id smallint REFERENCES _dfr_meta.lease (id))')
        db.commit()
        with pytest.raises(ReplicatorError) as refused:
            admin_meta._pg_drop_existing(db)
        assert refused.value.what == ("_dfr_meta not dropped: 1 object outside it depends on it "
                                      f"({s}.holders (holders_id_fkey))")
        assert _meta_exists(db) and scalar(db, f"SELECT count(*) FROM \"{s}\".holders") == 0
        db.execute(f'DROP TABLE "{s}".holders')
        db.commit()
        admin_meta._pg_drop_existing(db)
        assert not _meta_exists(db)
        db.execute(f'DROP SCHEMA "{s}"')
        db.commit()
    finally:
        db.close()


# --------------------------------------------------------------------------- MySQL: the lock wait and the definers


def _trigger(setup: Setup, name: str) -> triggers.MappedTrigger:
    return triggers.MappedTrigger(f"{setup.schema}.orders", TriggerInfo(name, "BEFORE", ("INSERT",)))


def _on_table(setup: Setup) -> list[tuple[str, str, int]]:
    """The triggers on orders: (name, definer, action_order), in firing order."""
    db = open_db(setup.target)
    try:
        rows = db.fetchall("SELECT trigger_name, definer, action_order FROM information_schema.triggers "
                           "WHERE trigger_schema = %s AND event_object_table = 'orders' ORDER BY action_order",
                           (setup.schema,))
        db.rollback()
    finally:
        db.close()
    return [(str(r[0]), str(r[1]), int(r[2])) for r in rows]


class Holder:
    """Another session in a transaction that read the table: its metadata lock makes a DROP
    TRIGGER, a CREATE TRIGGER or an ALTER TABLE on it wait until the transaction ends."""

    def __init__(self, setup: Setup) -> None:
        self.db = open_db(setup.target)
        self.db.execute("START TRANSACTION")
        self.db.fetchall(f"SELECT * FROM `{setup.schema}`.orders")

    def release(self) -> None:
        self.db.rollback()
        self.db.close()


@pytest.fixture
def meta(mysql_setup: Setup) -> Iterator[Setup]:  # noqa: F811
    db = open_db(mysql_setup.target)
    try:
        schema.migrate(db)
        db.commit()
    finally:
        db.close()
    yield mysql_setup


def test_a_drop_behind_an_open_transaction_waits_its_lock_wait_and_keeps_the_trigger(meta: Setup) -> None:
    meta.target_sql("CREATE TRIGGER {s}.orders_bi BEFORE INSERT ON {s}.orders FOR EACH ROW SET NEW.qty = NEW.qty + 1")
    db = open_db(meta.target)
    try:
        before = scalar(db, "SELECT @@SESSION.lock_wait_timeout")
        holder = Holder(meta)
        try:
            with pytest.raises(triggers.TriggerLockWait) as waited:
                triggers.save_and_drop(db, [_trigger(meta, "orders_bi")], lock_wait=1)
        finally:
            holder.release()
        assert (waited.value.name, waited.value.seconds, waited.value.kept) == (f"{meta.schema}.orders_bi", 1, 0)
        assert scalar(db, "SELECT @@SESSION.lock_wait_timeout") == before
        assert triggers.saved(db) == []                          # its saved row deleted: it is still there
        db.rollback()
        assert [name for name, _, _ in _on_table(meta)] == ["orders_bi"]
        assert triggers.save_and_drop(db, [_trigger(meta, "orders_bi")], lock_wait=1) == [f"{meta.schema}.orders_bi"]
        [saved] = triggers.saved(db)
        db.rollback()
        assert (saved.timing, saved.event, saved.action_order) == ("BEFORE", "INSERT", 1)
        assert _on_table(meta) == []
    finally:
        db.close()


def test_an_auto_increment_advance_behind_an_open_transaction_fails_alone(meta: Setup) -> None:
    """The rollback's advance of an AUTO_INCREMENT waits its lock wait too (sequences.apply): a
    failed step, the session's lock_wait_timeout as before; run again on a quiet table, done."""
    meta.target_sql("CREATE TABLE {s}.counted (id BIGINT AUTO_INCREMENT PRIMARY KEY)",
                    "INSERT INTO {s}.counted VALUES (NULL)")
    table = f"{meta.schema}.counted"
    generator = sequences.Generator(table, "id", "auto_increment", None, 1, 2, 1000)
    db = open_db(meta.target)
    try:
        before = scalar(db, "SELECT @@SESSION.lock_wait_timeout")
        hold = open_db(meta.target)
        try:
            hold.execute("START TRANSACTION")
            hold.fetchall(f"SELECT * FROM `{meta.schema}`.counted")
            [action] = sequences.apply(db, [generator], lock_wait=True)
        finally:
            hold.rollback()
            hold.close()
        assert not action["ok"] and action["error"].startswith(f"waited {triggers.LOCK_WAIT_SECONDS}s for a "
                                                               f"transaction on {table}"), action
        assert scalar(db, "SELECT @@SESSION.lock_wait_timeout") == before
        [action] = sequences.apply(db, [generator], lock_wait=True)
        assert action["ok"], action
    finally:
        db.close()


def test_a_restore_as_their_definers_keeps_each_definer_and_the_firing_order(meta: Setup) -> None:
    """Two BEFORE INSERT triggers, the second FOLLOWS the first, their names in the other order:
    saved and dropped in name order, created again in their firing order, as their definer."""
    meta.target_sql("CREATE TRIGGER {s}.z_first BEFORE INSERT ON {s}.orders FOR EACH ROW SET NEW.qty = NEW.qty * 10",
                    "CREATE TRIGGER {s}.a_second BEFORE INSERT ON {s}.orders FOR EACH ROW FOLLOWS z_first "
                    "SET NEW.qty = NEW.qty + 1")
    shown = _on_table(meta)
    assert [(name, order) for name, _, order in shown] == [("z_first", 1), ("a_second", 2)]
    db = open_db(meta.target)
    try:
        triggers.save_and_drop(db, [_trigger(meta, "a_second"), _trigger(meta, "z_first")], lock_wait=10)
        assert _on_table(meta) == []
        actions = triggers.restore(db, keep_definer=True)
        assert [(a.trigger, a.restored, a.taken, a.error) for a in actions] == [
            (f"{meta.schema}.z_first", True, False, None), (f"{meta.schema}.a_second", True, False, None)]
        assert all(a.definer_after == a.definer_before and not a.definer_changed for a in actions)
        assert _on_table(meta) == shown
        db.execute(f"INSERT INTO `{meta.schema}`.orders (id, qty) VALUES (1, 1)")
        db.commit()
        assert scalar(db, f"SELECT qty FROM `{meta.schema}`.orders WHERE id = 1") == 11     # (1 * 10) + 1
        assert triggers.restore(db, keep_definer=True) == []
    finally:
        db.close()


def test_a_restore_as_another_definer_without_set_user_id_stays_pending_for_its_owner(meta: Setup,
                                                                                     tmp_path: Path) -> None:
    """1227: the rollback's account may not name another definer. The trigger stays saved and
    pending and is not created as that account; the statements file holds its statement, which
    its owner (here the test's admin, who may) runs to create it as its definer."""
    s = meta.schema
    other = mysql_user(meta, "dfr_owner", f"GRANT SELECT, INSERT, UPDATE ON `{s}`.* TO {{u}}")
    meta.target_sql(f"CREATE DEFINER = '{other}'@'%' TRIGGER {{s}}.orders_bi BEFORE INSERT ON {{s}}.orders "
                    "FOR EACH ROW SET NEW.qty = NEW.qty + 1000")
    db = open_db(meta.target)
    try:
        triggers.save_and_drop(db, [_trigger(meta, "orders_bi")], lock_wait=10)
    finally:
        db.close()
    rollback = mysql_user(meta, "dfr_rb", f"GRANT SELECT, UPDATE, TRIGGER ON `{s}`.* TO {{u}}",
                          "GRANT SELECT, INSERT, UPDATE, DELETE ON `_dfr_meta`.* TO {u}")
    db = connect_as(meta.target, rollback)
    try:
        [action] = triggers.restore(db, keep_definer=True)
        assert not action.restored and not action.lock_wait, action
        assert "1227" in (action.error or "") and ("SET_USER_ID" in (action.error or "")
                                                   or "SUPER" in (action.error or "")), action.error
        assert action.statement is not None and f"DEFINER=`{other}`@`%`" in action.statement
        [pending] = triggers.saved(db, pending_only=True)
        db.rollback()
    finally:
        db.close()
    assert _on_table(meta) == []                                  # never created as dfr_rb
    path = admin_meta.pending_statements_path(tmp_path, "/etc/dsql-fallback-replicator/config.yaml")
    admin_meta.write_statements(path, "reporting-db", [pending])
    assert stat.S_IMODE(path.stat().st_mode) == 0o600 and admin_meta.statements_hold(path, [pending])
    text = path.read_text(encoding="utf-8")
    assert f"USE `{s}`;" in text and f"{pending.statement};;" in text
    # The owner's run of the file's block (the mysql client's DELIMITER aside).
    mode = text.split("SET SESSION sql_mode = '", 1)[1].split("';", 1)[0]
    db = open_db(meta.target)
    try:
        db.execute(f"USE `{s}`")
        db.execute("SET SESSION sql_mode = %s", (mode,))
        db.execute(pending.statement)
        db.commit()
    finally:
        db.close()
    assert [(name, definer) for name, definer, _ in _on_table(meta)] == [("orders_bi", f"{other}@%")]


def test_a_restore_behind_an_open_transaction_waits_its_lock_wait_and_stays_pending(meta: Setup) -> None:
    meta.target_sql("CREATE TRIGGER {s}.orders_bi BEFORE INSERT ON {s}.orders FOR EACH ROW SET NEW.qty = NEW.qty + 1")
    db = open_db(meta.target)
    try:
        triggers.save_and_drop(db, [_trigger(meta, "orders_bi")], lock_wait=10)
        before = scalar(db, "SELECT @@SESSION.lock_wait_timeout")
        holder = Holder(meta)
        try:
            [action] = triggers.restore(db, keep_definer=True)
        finally:
            holder.release()
        assert not action.restored and action.lock_wait, action
        assert action.error == f"waited {triggers.LOCK_WAIT_SECONDS}s for a transaction on {meta.schema}.orders"
        assert scalar(db, "SELECT @@SESSION.lock_wait_timeout") == before
        assert len(triggers.saved(db, pending_only=True)) == 1
        db.rollback()
        assert _on_table(meta) == []
        [action] = triggers.restore(db, keep_definer=True)           # run again, the table quiet
        assert action.restored, action
    finally:
        db.close()
    assert [name for name, _, _ in _on_table(meta)] == ["orders_bi"]
