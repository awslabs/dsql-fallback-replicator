# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Catalog collectors against real databases (task 3.4, requirements 17-1, 17-2).

The DSQL collector runs against the PostgreSQL container: it uses only information_schema,
which DSQL also provides. Its behavior on a real DSQL cluster is checked in task 15.
"""

from __future__ import annotations

import uuid

import pytest

from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.model import Classification
from dsql_fallback_replicator.meta.schema import migrate
from dsql_fallback_replicator.source.dsql_catalog import collect_dsql_catalog
from dsql_fallback_replicator.target.catalog import collect_target_catalog, load_catalog, save_catalog

from .conftest import CLUSTER_ID, DbTarget, open_db

PG_SCHEMA = [
    "CREATE SCHEMA app",
    "CREATE TYPE app.status AS ENUM ('new', 'paid')",
    "CREATE DOMAIN app.positive AS integer CHECK (VALUE > 0)",
    "CREATE TABLE app.customers (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "
    "email varchar(255) NOT NULL UNIQUE, name text)",
    "CREATE TABLE app.orders (tenant integer NOT NULL, id bigserial, "
    "customer_id bigint REFERENCES app.customers (id) ON DELETE CASCADE, "
    "status app.status NOT NULL DEFAULT 'new', qty app.positive, total numeric(12,2), placed_at timestamptz(3), "
    "doubled integer GENERATED ALWAYS AS (qty * 2) STORED, PRIMARY KEY (tenant, id))",
    "CREATE UNIQUE INDEX orders_expr ON app.orders ((tenant + id))",
    "CREATE UNIQUE INDEX orders_partial ON app.orders (customer_id) WHERE status = 'paid'",
    "CREATE FUNCTION app.noop() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$",
    "CREATE TRIGGER orders_noop BEFORE INSERT OR UPDATE ON app.orders FOR EACH ROW EXECUTE FUNCTION app.noop()",
    "ALTER TABLE app.orders ENABLE REPLICA TRIGGER orders_noop",
]


def _create(db, statements) -> None:
    for statement in statements:
        db.execute(statement)
    db.commit()


def test_postgresql_target_catalog(pg_target: DbTarget) -> None:
    db = open_db(pg_target)
    try:
        _create(db, PG_SCHEMA)
        migrate(db)  # _dfr_meta must not appear in the catalog
        catalog = collect_target_catalog(db)
        db.rollback()
    finally:
        db.close()

    assert set(catalog.tables) == {"app.customers", "app.orders"}
    assert catalog.server["version_num"] >= 150000

    customers = catalog.tables["app.customers"]
    assert customers.pk == ("id",)
    assert customers.column("id").identity == "always"
    assert customers.column("email").char_max_length == 255
    assert customers.column("email").cast_type == "character varying"
    assert [(u.name, u.columns) for u in customers.unique] == [("customers_email_key", ("email",))]

    orders = catalog.tables["app.orders"]
    assert orders.pk == ("tenant", "id")
    cols = {c.name: c for c in orders.columns}
    assert [c.name for c in orders.columns] == ["tenant", "id", "customer_id", "status", "qty", "total",
                                                "placed_at", "doubled"]
    assert (cols["id"].type, cols["id"].sequence) == ("int8", "app.orders_id_seq")
    assert cols["status"].type == "status" and cols["status"].enum_labels == ("new", "paid")
    assert cols["status"].cast_type == "app.status" and not cols["status"].nullable
    assert cols["qty"].type == "int4" and cols["qty"].cast_type == "app.positive"   # domain over integer
    assert (cols["total"].numeric_precision, cols["total"].numeric_scale) == (12, 2)
    assert cols["total"].full_type == "numeric(12,2)" and cols["total"].cast_type == "numeric"
    assert cols["placed_at"].datetime_precision == 3
    assert cols["doubled"].generated
    uniques = {u.name: u for u in orders.unique}
    assert uniques["orders_expr"].columns is None
    assert uniques["orders_partial"].columns == ("customer_id",) and uniques["orders_partial"].partial
    [fk] = orders.foreign_keys
    assert (fk.columns, fk.ref_table, fk.ref_columns, fk.on_delete) == (
        ("customer_id",), "app.customers", ("id",), "CASCADE")
    [trigger] = orders.triggers
    assert (trigger.name, trigger.timing, trigger.events, trigger.enabled) == (
        "orders_noop", "BEFORE", ("INSERT", "UPDATE"), "replica")


def test_dsql_catalog_reads_keys_from_pg_catalog(pg_target: DbTarget) -> None:
    db = open_db(pg_target)
    try:
        _create(db, PG_SCHEMA)
        catalog = collect_dsql_catalog(db, CLUSTER_ID, schemas=["app"])
    finally:
        db.close()

    assert catalog.side == "dsql" and catalog.server == {"cluster_id": CLUSTER_ID}
    orders = catalog.tables["app.orders"]
    assert orders.pk == ("tenant", "id")
    assert orders.column_types == {
        "tenant": "int4", "id": "int8", "customer_id": "int8", "status": "status", "qty": "int4",
        "total": "numeric", "placed_at": "timestamptz", "doubled": "int4"}
    assert orders.column("total").full_type == "numeric(12,2)"
    assert orders.column("placed_at").full_type == "timestamptz(3)"
    [fk] = orders.foreign_keys
    assert (fk.ref_table, fk.on_delete) == ("app.customers", "CASCADE")
    assert [u.columns for u in catalog.tables["app.customers"].unique] == [("email",)]
    by_name = {u.name: u for u in orders.unique}           # unique indexes without a constraint
    assert by_name["orders_expr"].columns is None and by_name["orders_partial"].partial


def test_dsql_catalog_sees_keys_as_a_select_only_role(pg_target: DbTarget) -> None:
    """The replicator's DSQL role has SELECT only, and information_schema.table_constraints shows
    no constraint of a table the role does not own: every table looked keyless (real cluster)."""
    db = open_db(pg_target)
    role = f"dfr_ro_{uuid.uuid4().hex[:8]}"
    try:
        _create(db, PG_SCHEMA + [f"CREATE ROLE {role}", f"GRANT USAGE ON SCHEMA app TO {role}",
                                 f"GRANT SELECT ON ALL TABLES IN SCHEMA app TO {role}"])
        db.execute(f"SET ROLE {role}")          # undone by the catalog read's rollback
        hidden = db.fetchone("SELECT count(*) FROM information_schema.table_constraints "
                             "WHERE table_schema = 'app' AND constraint_type = 'PRIMARY KEY'")
        catalog = collect_dsql_catalog(db, CLUSTER_ID, schemas=["app"])
        assert hidden == (0,)
        assert catalog.tables["app.orders"].pk == ("tenant", "id")
        assert catalog.tables["app.customers"].pk == ("id",)
        assert [u.columns for u in catalog.tables["app.customers"].unique] == [("email",)]
        [fk] = catalog.tables["app.orders"].foreign_keys
        assert (fk.columns, fk.ref_table, fk.ref_columns, fk.on_delete) == (("customer_id",), "app.customers",
                                                                            ("id",), "CASCADE")
    finally:
        db.rollback()
        db.execute(f"DROP OWNED BY {role}")
        db.execute(f"DROP ROLE {role}")
        db.commit()
        db.close()


DSQL_SHAPED = [
    # What the migration produced in DSQL: no enums or domains (DSQL has no CREATE TYPE).
    "CREATE SCHEMA dsql_app",
    "CREATE TABLE dsql_app.customers (id bigint PRIMARY KEY, email varchar(255) NOT NULL UNIQUE, name text)",
    "CREATE TABLE dsql_app.orders (tenant integer NOT NULL, id bigint NOT NULL, customer_id bigint, "
    "status text NOT NULL, qty integer, total numeric(12,2), placed_at timestamptz(3), PRIMARY KEY (tenant, id))",
]


def test_catalog_cache_round_trip_and_derivation(pg_target: DbTarget) -> None:
    db = open_db(pg_target)
    try:
        _create(db, PG_SCHEMA + DSQL_SHAPED)
        migrate(db)
        dsql_side = collect_dsql_catalog(db, CLUSTER_ID, schemas=["dsql_app"])
        target_side = collect_target_catalog(db, schemas=["app"])
        save_catalog(db, dsql_side)
        save_catalog(db, target_side)
        db.commit()
        assert load_catalog(db, "dsql") == dsql_side
        assert load_catalog(db, "target") == target_side
        save_catalog(db, dsql_side)  # upsert
        db.commit()
        db.rollback()
    finally:
        db.close()

    overrides = {"dsql_app.customers": "app.customers", "dsql_app.orders": "app.orders"}
    mappings = derive_mappings(dsql_side, target_side, MappingConfig(table_overrides=overrides),
                               "aurora-postgresql")
    orders = mappings.tables["dsql_app.orders"]
    assert orders.classification is Classification.OK_WITH_WARNINGS, orders.reasons
    assert [c.name for c in orders.columns] == ["tenant", "id", "customer_id", "status", "qty", "total", "placed_at"]
    assert orders.column("status").conversion.kind == "text"          # text -> enum
    assert orders.column("qty").conversion.kind == "same"             # integer -> domain over integer
    assert any("orders_expr" in w for w in orders.warnings) and any("orders_partial" in w for w in orders.warnings)
    customers = mappings.tables["dsql_app.customers"]
    assert customers.replicable and customers.overriding_system_value


@pytest.fixture
def mysql_database(mysql_target: DbTarget):
    name = f"dfr_cat_{uuid.uuid4().hex[:10]}"
    db = open_db(mysql_target)
    db.execute(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4")
    try:
        yield db, name
    finally:
        db.execute(f"DROP DATABASE IF EXISTS `{name}`")
        db.close()


def test_mysql_target_catalog(mysql_database) -> None:
    db, name = mysql_database
    _create(db, [
        f"CREATE TABLE `{name}`.customers (id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, "
        "email VARCHAR(255) NOT NULL, flag TINYINT(1) NOT NULL DEFAULT 0, UNIQUE KEY uq_email (email))",
        f"CREATE TABLE `{name}`.orders (tenant INT NOT NULL, id BIGINT NOT NULL, customer_id BIGINT UNSIGNED, "
        "status ENUM('new','it''s paid') NOT NULL, bits BIT(4), yr YEAR, total DECIMAL(12,2), placed DATETIME(3), "
        "updated TIMESTAMP(6) NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6), "
        "doubled INT GENERATED ALWAYS AS (tenant * 2) VIRTUAL, PRIMARY KEY (tenant, id), "
        "UNIQUE KEY uq_expr ((tenant + id)), "
        f"CONSTRAINT fk_customer FOREIGN KEY (customer_id) REFERENCES `{name}`.customers (id) ON DELETE CASCADE)",
        f"CREATE TRIGGER `{name}`.orders_bi BEFORE INSERT ON `{name}`.orders FOR EACH ROW SET NEW.yr = NEW.yr",
    ])
    migrate(db)
    catalog = collect_target_catalog(db, schemas=[name])
    db.rollback()

    assert set(catalog.tables) == {f"{name}.customers", f"{name}.orders"}
    assert catalog.server["lower_case_table_names"] in (0, 1, 2)
    customers = catalog.tables[f"{name}.customers"]
    assert customers.pk == ("id",)
    cid = customers.column("id")
    assert (cid.type, cid.unsigned, cid.auto_increment) == ("bigint", True, True)
    assert customers.column("flag").full_type == "tinyint(1)"
    assert [(u.name, u.columns) for u in customers.unique] == [("uq_email", ("email",))]

    orders = catalog.tables[f"{name}.orders"]
    cols = {c.name: c for c in orders.columns}
    assert orders.pk == ("tenant", "id")
    assert cols["status"].enum_labels == ("new", "it's paid") and not cols["status"].nullable
    assert cols["bits"].full_type == "bit(4)" and cols["yr"].type == "year"
    assert (cols["total"].numeric_precision, cols["total"].numeric_scale) == (12, 2)
    assert cols["placed"].datetime_precision == 3
    assert cols["updated"].auto_update and not cols["updated"].generated
    assert cols["doubled"].generated
    assert cols["status"].charset == "utf8mb4"
    [unique] = orders.unique
    assert unique.name == "uq_expr" and unique.columns is None
    [fk] = orders.foreign_keys
    assert (fk.name, fk.columns, fk.ref_table, fk.on_delete) == (
        "fk_customer", ("customer_id",), f"{name}.customers", "CASCADE")
    [trigger] = orders.triggers
    assert (trigger.name, trigger.timing, trigger.events) == ("orders_bi", "BEFORE", ("INSERT",))
    assert "NEW.yr" in (trigger.definition or "") and trigger.definer


def test_mysql_catalog_excludes_system_databases(mysql_database) -> None:
    db, _ = mysql_database
    migrate(db)
    catalog = collect_target_catalog(db)
    db.rollback()
    assert not any(key.split(".")[0] in ("mysql", "sys", "_dfr_meta", "performance_schema") for key in catalog.tables)
