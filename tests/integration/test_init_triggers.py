# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``init``: target triggers, the replicator's account and the Aurora checks against real databases
(tasks 11.1, 11.2; requirements 15-4, 20-3, 20-13~15; design §18.2, D17)."""

from __future__ import annotations

import random
from collections.abc import Iterator
from typing import Any

import pytest

from dsql_fallback_replicator.apply.replication import load_catalogs
from dsql_fallback_replicator.cli import init_cmd
from dsql_fallback_replicator.cli.init_cmd import InitOptions
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.target import triggers
from dsql_fallback_replicator.target.db import TargetDb

from .conftest import PASSWORD_ENV, DbTarget, make_services, open_db
from .test_baseline import Setup

pytestmark = pytest.mark.integration

DROP = {"policy": {"triggers": "drop-and-restore"}}


def _suffix() -> str:
    return f"{random.Random().randrange(16**8):08x}"


def as_user(target: DbTarget, user: str, admin: bool = False) -> dict[str, Any]:
    """Configuration sections that run as ``user`` (with the test password); init keeps the test admin."""
    run = {"username": user, "password_env": PASSWORD_ENV}
    section: dict[str, Any] = {"credentials": run}
    if not admin:
        section["admin_credentials"] = {"username": target.user, "password_env": PASSWORD_ENV}
    return {"target": section}


def connect_as(target: DbTarget, user: str) -> TargetDb:
    return make_services(target).open_target(target.config(**as_user(target, user)))


def sql(target: DbTarget, *statements: str) -> None:
    db = open_db(target)
    try:
        for statement in statements:
            db.execute(statement)
        db.commit()
    finally:
        db.close()


def scalar(db: TargetDb, statement: str, params: tuple[Any, ...] = ()) -> Any:
    row = db.fetchone(statement, params)
    db.rollback()
    return row[0] if row else None


# --------------------------------------------------------------------------- MySQL triggers


@pytest.fixture
def mysql_setup(mysql_target: DbTarget) -> Iterator[Setup]:
    """A MySQL target whose binlog is on (the test container's default), with
    log_bin_trust_function_creators on so triggers can be re-created without SUPER."""
    db = open_db(mysql_target)
    before = scalar(db, "SELECT @@GLOBAL.log_bin_trust_function_creators")
    db.execute("SET GLOBAL log_bin_trust_function_creators = 1")
    db.close()
    setup = Setup(mysql_target)
    setup.users: list[str] = []  # type: ignore[attr-defined]
    try:
        yield setup
    finally:
        setup.drop()
        cleanup = [f"DROP USER IF EXISTS '{u}'@'%'" for u in setup.users]  # type: ignore[attr-defined]
        sql(mysql_target, *cleanup, f"SET GLOBAL log_bin_trust_function_creators = {int(before)}")


def mysql_user(setup: Setup, prefix: str, *grants: str) -> str:
    user = f"{prefix}_{_suffix()}"
    setup.users.append(user)  # type: ignore[attr-defined]
    sql(setup.target, f"CREATE USER '{user}'@'%' IDENTIFIED BY '{setup.target.password}'",
        *[g.replace("{u}", f"'{user}'@'%'") for g in grants])
    return user


def triggers_on(setup: Setup) -> list[tuple[str, str, str]]:
    db = open_db(setup.target)
    try:
        rows = db.fetchall("SELECT trigger_name, definer, sql_mode FROM information_schema.triggers "
                           "WHERE trigger_schema = %s ORDER BY trigger_name", (setup.schema,))
        db.rollback()
    finally:
        db.close()
    return [(str(r[0]), str(r[1]), mode(r[2])) for r in rows]


def mode(value: Any) -> str:
    """sql_mode in one form: the connector returns information_schema's SET column as a Python set."""
    parts = value if isinstance(value, (set, frozenset)) else str(value).split(",")
    return ",".join(sorted(p for p in parts if p))


def qty_after_insert(setup: Setup, db: TargetDb, pk: int, qty: int) -> int:
    q = f"`{setup.schema}`.orders"
    db.execute(f"INSERT INTO {q} (id, qty) VALUES (%s, %s)", (pk, qty))
    db.commit()
    return int(scalar(db, f"SELECT qty FROM {q} WHERE id = %s", (pk,)))


def test_mysql_triggers_are_saved_and_dropped_without_any_setting(mysql_setup: Setup) -> None:
    """drop-and-restore is the only policy and the default: DSQL's CDC records already carry every
    effect, so a trigger firing for replicated changes would apply it twice."""
    mysql_setup.target_sql("CREATE TRIGGER {s}.orders_bi BEFORE INSERT ON {s}.orders FOR EACH ROW "
                           "SET NEW.qty = NEW.qty + 1000")
    code, text = mysql_setup.init()
    assert code == ExitCode.OK, text
    assert "saved and dropped 1 trigger; rollback --apply creates it again" in text
    assert triggers_on(mysql_setup) == []


def test_drop_and_restore_round_trip_with_another_definer(mysql_setup: Setup) -> None:
    s = mysql_setup.schema
    other = mysql_user(mysql_setup, "dfr_other")
    mysql_setup.target_sql(f"CREATE DEFINER = '{other}'@'%' TRIGGER {{s}}.orders_bi BEFORE INSERT ON {{s}}.orders "
                           "FOR EACH ROW SET NEW.qty = NEW.qty + 1000")
    [(_, definer, sql_mode)] = triggers_on(mysql_setup)
    assert definer == f"{other}@%"

    # A failed init changes nothing (S14). Only the migration's confirmation is missing: the triggers
    # wait for it, and the would-change list (the digest start's init child is held to) names them.
    code, text = mysql_setup.init(InitOptions(), **DROP)
    assert code == ExitCode.RUNTIME_ERROR and "will be saved and dropped once the migration is confirmed" in text
    assert len(triggers_on(mysql_setup)) == 1

    code, text = mysql_setup.init(**DROP)
    assert code == ExitCode.OK, text
    assert "saved and dropped 1 trigger; rollback --apply creates it again" in text
    assert triggers_on(mysql_setup) == []
    db = open_db(mysql_setup.target)
    try:
        [saved] = triggers.saved(db)
        db.rollback()
        assert (saved.name, saved.table_key, saved.restored_at) == (f"{s}.orders_bi", f"{s}.orders", None)
        assert saved.definer == f"`{other}`@`%`" and mode(saved.sql_mode) == sql_mode
        assert "SET NEW.qty = NEW.qty + 1000" in saved.statement
    finally:
        db.close()

    code, text = mysql_setup.init(**DROP)       # re-run: nothing left to drop
    assert code == ExitCode.OK and "1 trigger saved and dropped; rollback --apply creates it again" in text

    # rollback restores as an account without SUPER: the DEFINER clause is dropped (D17).
    admin = mysql_user(mysql_setup, "dfr_adm", f"GRANT SELECT, UPDATE, TRIGGER ON `{s}`.* TO {{u}}",
                       "GRANT SELECT, INSERT, UPDATE, DELETE ON `_dfr_meta`.* TO {u}")
    db = connect_as(mysql_setup.target, admin)
    try:
        [action] = triggers.restore(db)
        assert action.restored and action.error is None, action
        assert (action.definer_before, action.definer_after) == (f"`{other}`@`%`", f"`{admin}`@`%`")
        assert action.definer_changed
        assert triggers.restore(db) == []                   # nothing pending any more
        [saved] = triggers.saved(db)
        db.rollback()
        assert saved.restored_at is not None
    finally:
        db.close()
    assert triggers_on(mysql_setup) == [("orders_bi", f"{admin}@%", sql_mode)]
    db = open_db(mysql_setup.target)
    try:
        assert qty_after_insert(mysql_setup, db, 1, 1) == 1001       # the trigger works again
    finally:
        db.close()


def test_restore_keeps_a_trigger_that_cannot_be_created(mysql_setup: Setup) -> None:
    mysql_setup.target_sql("CREATE TRIGGER {s}.orders_bi BEFORE INSERT ON {s}.orders FOR EACH ROW "
                           "SET NEW.qty = NEW.qty + 1000")
    assert mysql_setup.init(**DROP)[0] == ExitCode.OK
    mysql_setup.target_sql("ALTER TABLE {s}.orders DROP COLUMN qty")
    db = open_db(mysql_setup.target)
    try:
        [action] = triggers.restore(db)
        assert not action.restored and action.error and "qty" in action.error
        [saved] = triggers.saved(db, pending_only=True)
        db.rollback()
        assert saved.name == f"{mysql_setup.schema}.orders_bi"
    finally:
        db.close()


def test_run_refuses_a_trigger_created_after_init(mysql_setup: Setup) -> None:
    assert mysql_setup.init(**DROP)[0] == ExitCode.OK
    cfg = mysql_setup.target.config(**DROP)
    db = open_db(mysql_setup.target)
    try:
        load_catalogs(cfg, db)                                   # no trigger: fine
        mysql_setup.target_sql("CREATE TRIGGER {s}.users_bu BEFORE UPDATE ON {s}.users FOR EACH ROW "
                               "SET NEW.name = NEW.name")
        with pytest.raises(triggers.TriggerGuardError) as caught:
            load_catalogs(cfg, db)
    finally:
        db.close()
    assert f"{mysql_setup.schema}.users_bu" in caught.value.what
    assert "init saves and drops them" in (caught.value.action or "")
    assert [c.text for c in caught.value.commands] == ["dfr init", "dfr start"]


def test_mysql_run_account_privileges(mysql_setup: Setup) -> None:
    s = mysql_setup.schema
    run = mysql_user(mysql_setup, "dfr_run")
    code, text = mysql_setup.init(**as_user(mysql_setup.target, run))
    assert code == ExitCode.RUNTIME_ERROR, text
    assert f"{run}@% lacks privileges that the replicator needs" in text
    # _dfr_meta does not exist yet: the check phase creates nothing, and its part is checked once the
    # apply phase has created it (S14).
    assert "_dfr_meta: SELECT" not in text
    assert f"{s}: SELECT, INSERT, UPDATE, DELETE on every table (3)" in text
    sql(mysql_setup.target, f"GRANT SELECT, INSERT, UPDATE, DELETE ON `_dfr_meta`.* TO '{run}'@'%'",
        f"GRANT SELECT, INSERT, UPDATE ON `{s}`.* TO '{run}'@'%'", f"GRANT DELETE ON `{s}`.users TO '{run}'@'%'")
    code, text = mysql_setup.init(**as_user(mysql_setup.target, run))
    assert code == ExitCode.RUNTIME_ERROR
    listed = text.split("lacks privileges that the replicator needs:")[1].split("→")[0]
    assert f"{s}.orders: DELETE" in listed and f"{s}.pairs: DELETE" in listed
    assert "users" not in listed and "_dfr_meta" not in listed
    sql(mysql_setup.target, f"GRANT DELETE ON `{s}`.* TO '{run}'@'%'")
    code, text = mysql_setup.init(**as_user(mysql_setup.target, run))
    assert code == ExitCode.OK, text
    # The tables only: _dfr_meta's own line is the apply phase's (re-test Q-50).
    assert f"{run}@% can read and write 3 replicated tables" in text
    assert f"{run}@% can read and write _dfr_meta" in text      # after the apply phase created it
    code, text = mysql_setup.init(**as_user(mysql_setup.target, run))
    assert code == ExitCode.OK and f"{run}@% can read and write _dfr_meta and 3 replicated tables" in text


# --------------------------------------------------------------------------- PostgreSQL


@pytest.fixture
def pg_setup(pg_target: DbTarget) -> Iterator[Setup]:
    setup = Setup(pg_target)
    setup.roles: list[str] = []  # type: ignore[attr-defined]
    try:
        yield setup
    finally:
        for role in setup.roles:  # type: ignore[attr-defined]
            sql(pg_target, f"DROP OWNED BY {role}", f"DROP ROLE IF EXISTS {role}")


def pg_role(setup: Setup) -> str:
    role = f"dfr_run_{_suffix()}"
    setup.roles.append(role)  # type: ignore[attr-defined]
    sql(setup.target, f"CREATE ROLE {role} LOGIN PASSWORD '{setup.target.password}'")
    return role


def test_postgresql_triggers_that_fire_for_replicated_changes_warn(pg_setup: Setup) -> None:
    pg_setup.target_sql("CREATE FUNCTION {s}.bump() RETURNS trigger LANGUAGE plpgsql AS "
                        "$$ BEGIN NEW.qty = NEW.qty + 1000; RETURN NEW; END $$",
                        "CREATE TRIGGER orders_bi BEFORE INSERT ON {s}.orders FOR EACH ROW EXECUTE FUNCTION {s}.bump()")
    code, text = pg_setup.init()
    assert code == ExitCode.OK, text
    assert "1 trigger; replication sessions skip it (session_replication_role = replica)" in text
    pg_setup.target_sql("ALTER TABLE {s}.orders ENABLE ALWAYS TRIGGER orders_bi")
    code, text = pg_setup.init()
    assert code == ExitCode.OK
    assert "! triggers" in text and "1 trigger fires even for replicated changes" in text and "orders_bi" in text


def test_postgresql_run_account_privileges(pg_setup: Setup) -> None:
    """init, as the admin that creates _dfr_meta, grants the replicator's account DML on it from the
    first init on: only the grants on the replicated tables are the operator's (`setup sql`)."""
    s = pg_setup.schema
    role = pg_role(pg_setup)
    config = as_user(pg_setup.target, role)
    code, text = pg_setup.init(**config)
    assert code == ExitCode.RUNTIME_ERROR, text
    assert f"{role} cannot apply the replication session settings" in text
    assert f"GRANT SET ON PARAMETER session_replication_role TO {role};" in text
    assert "granted DML on _dfr_meta" not in text         # a failing check phase writes nothing (S14)

    pg_setup.target_sql(f"GRANT SET ON PARAMETER session_replication_role TO {role}")
    code, text = pg_setup.init(**config)
    assert code == ExitCode.RUNTIME_ERROR
    assert f"{role} applies the replication session settings" in text
    listed = text.split("lacks privileges that the replicator needs:")[1].split("→")[0]
    assert f"{s}: SELECT, INSERT, UPDATE, DELETE on every table (3)" in listed
    assert "_dfr_meta" not in listed                    # the tables and the dlq_id sequence

    pg_setup.target_sql(f"GRANT USAGE ON SCHEMA {{s}} TO {role}",
                        f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {{s}} TO {role}")
    code, text = pg_setup.init(**config)
    assert code == ExitCode.OK, text
    assert f"{role} granted DML on _dfr_meta" in text      # the apply phase, right after creating it
    assert f"{role} can read and write _dfr_meta" in text
    assert "superuser" not in text
    code, text = pg_setup.init(**config)
    assert code == ExitCode.OK and f"{role} can read and write _dfr_meta and 3 replicated tables" in text
    # A table a later migration creates is covered by the default privileges.
    pg_setup.target_sql("CREATE TABLE _dfr_meta.later (id int PRIMARY KEY)")
    db = connect_as(pg_setup.target, role)
    try:
        db.execute("INSERT INTO _dfr_meta.later VALUES (1)")
        db.rollback()
    finally:
        db.close()


def test_meta_grants_by_an_admin_that_does_not_own_dfr_meta_print_the_statements(pg_setup: Setup) -> None:
    """An admin with DML on _dfr_meta but not its owner: PostgreSQL only warns that its GRANTs
    granted nothing. init says so and prints the statements for the owner, and they work. What the
    replicator's account holds afterwards decides, so one that kept schema USAGE but lost a table
    privilege gets no false "granted". And one that has it all is not failed by an admin whose GRANT
    would raise: init grants only what is missing."""
    run, admin = pg_role(pg_setup), pg_role(pg_setup)
    pg_setup.target_sql(f"GRANT SET ON PARAMETER session_replication_role TO {run}",
                        f"GRANT USAGE ON SCHEMA {{s}} TO {run}, {admin}",
                        f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {{s}} TO {run}",
                        f"GRANT SELECT ON ALL TABLES IN SCHEMA {{s}} TO {admin}")
    code, text = pg_setup.init(**as_user(pg_setup.target, run))      # the test superuser creates _dfr_meta
    assert code == ExitCode.OK, text
    assert f"{run} granted DML on _dfr_meta" in text
    config = {"target": {"credentials": {"username": run, "password_env": PASSWORD_ENV},
                         "admin_credentials": {"username": admin, "password_env": PASSWORD_ENV}}}
    # An admin with only part of _dfr_meta: its GRANT ... ON ALL TABLES raises (permission denied
    # for table dlq). The replicator's account has it all, so nothing is granted and nothing fails.
    pg_setup.target_sql(f"GRANT USAGE ON SCHEMA _dfr_meta TO {admin}",
                        f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA _dfr_meta TO {admin}",
                        f"GRANT USAGE ON ALL SEQUENCES IN SCHEMA _dfr_meta TO {admin}",
                        f"REVOKE ALL ON _dfr_meta.dlq FROM {admin}")
    code, text = pg_setup.init(**config)
    assert code == ExitCode.OK, text
    assert "cannot grant" not in text and "granted DML on _dfr_meta" not in text
    assert f"{run} can read and write _dfr_meta and 3 replicated tables" in text

    pg_setup.target_sql(f"GRANT SELECT, INSERT, UPDATE, DELETE ON _dfr_meta.dlq TO {admin}")
    for revoke in (f"REVOKE DELETE ON _dfr_meta.dlq FROM {run}", f"REVOKE USAGE ON SCHEMA _dfr_meta FROM {run}"):
        pg_setup.target_sql(revoke)
        code, text = pg_setup.init(**config)
        assert code == ExitCode.RUNTIME_ERROR, text
        assert "granted DML on _dfr_meta" not in text
        assert (f"cannot grant {run} DML on _dfr_meta: {admin} does not own _dfr_meta, so its GRANTs did not grant "
                "it all") in text
        assert f"as {pg_setup.target.user} run GRANT USAGE ON SCHEMA _dfr_meta TO {run};" in text
        # The GRANTs are a step of the apply phase: it stops there, before the privilege probe.
        assert "init stopped: account" in text and "written before it stopped:" in text
        assert text.count(f"as {pg_setup.target.user} run") == 1
        # The first stop withdraws the pass of the init before it; the second finds none to withdraw.
        withdrawn = "is withdrawn: replication does not start until init passes" in text
        assert withdrawn is revoke.startswith("REVOKE DELETE")
    pg_setup.target_sql(*init_cmd.meta_grants(run))
    code, text = pg_setup.init(**config)
    assert code == ExitCode.OK, text
