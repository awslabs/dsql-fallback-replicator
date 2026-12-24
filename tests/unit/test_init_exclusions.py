# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``init --exclude-unsupported-tables`` is recorded and honoured (whole review, finding 36).

The option only relaxed init's verdict: the replicator derived the mapping again with
``on_infeasible: fail`` and refused to start, telling the operator to run init again, which passed
again (a crash loop under systemd). init now records the tables it excluded in ``status_cache``, as
it records accepted row count differences, and every mapping derived from the catalogs leaves them
out."""

from __future__ import annotations

import copy
import logging
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, Iterator

import pytest

from dsql_fallback_replicator.apply import replication
from dsql_fallback_replicator.cli import init_cmd
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.mapping.model import Classification, TableMapping
from dsql_fallback_replicator.supervisor import catalog_refresh
from dsql_fallback_replicator.supervisor.catalog_refresh import (EXCLUDED_AT_INIT, EXCLUDED_AT_INIT_KEY,
                                                                 CatalogRefresher, CatalogState, exclude_at_init)

from .catalog_builders import col, snapshot, table
from .test_init_checks import _mapping_step, config, mapping, mapping_set, states
from .test_status import CACHE, CFG, render, report

MISSING = "target table app.orders does not exist"


def missing(key: str = "app.orders") -> TableMapping:
    return TableMapping(key, key, Classification.INFEASIBLE, reasons=(f"target table {key} does not exist",))


# --------------------------------------------------------------------------- init


def test_the_option_records_the_excluded_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    stored: dict[str, Any] = {}
    dsql = snapshot("dsql", "aurora-dsql")
    checks, went_on = _mapping_step(monkeypatch, config(), mapping_set(missing(), mapping("app.users", "app.users")),
                                    dsql, init_cmd.InitOptions(allow_infeasible=True), stored=stored)
    assert went_on
    assert stored[EXCLUDED_AT_INIT_KEY]["tables"] == {"app.orders": MISSING}
    assert stored[EXCLUDED_AT_INIT_KEY]["accepted_at"]
    items = [c for c in checks.items if c.label == "mapping"]
    # The counts are those the replicator will use: the table is excluded, not infeasible. The
    # summary is a pass; the item below says what a rollback loses.
    assert items[0].state == "ok"
    assert items[0].detail.startswith("1 replicated · 1 excluded")       # startup.tables_text's words
    assert items[1].state == "warn" and items[1].detail.splitlines() == [
        "1 table excluded at init (--exclude-unsupported-tables): the replicator leaves it out and a rollback "
        "loses its changes; later inits keep it out while it cannot be replicated",
        f"app.orders: {MISSING}"]


def test_a_later_init_keeps_the_record_without_the_option(monkeypatch: pytest.MonkeyPatch) -> None:
    stored: dict[str, Any] = {}
    dsql = snapshot("dsql", "aurora-dsql")
    tables = mapping_set(missing(), mapping("app.users", "app.users"))
    checks, went_on = _mapping_step(monkeypatch, config(), tables, dsql, recorded=("app.orders",), stored=stored)
    assert went_on and stored == {}                  # unchanged: nothing written
    assert ("fail", "mapping") not in states(checks)
    assert any("excluded at init" in c.detail for c in checks.items)


def test_a_table_that_newly_cannot_be_replicated_still_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    stored: dict[str, Any] = {}
    dsql = snapshot("dsql", "aurora-dsql")
    tables = mapping_set(missing(), missing("app.refunds"), mapping("app.users", "app.users"))
    checks, went_on = _mapping_step(monkeypatch, config(), tables, dsql, recorded=("app.orders",), stored=stored)
    assert not went_on and stored == {}              # the record is left as it was
    [item] = [c for c in checks.items if c.label == "mapping"]
    assert item.state == "fail"
    # The default screen shows the first line: it names the table; the reasons follow with --verbose.
    assert item.detail.splitlines()[0] == "1 table cannot be replicated: app.refunds"
    assert "app.refunds: target table app.refunds does not exist" in item.detail
    assert "app.orders:" not in item.detail          # recorded: not asked about again
    assert item.code == "infeasible"
    assert [c.text for c in item.commands] == ["dfr init --exclude-unsupported-tables"]   # re-test P-20
    # With the option again, both are recorded.
    checks, went_on = _mapping_step(monkeypatch, config(), tables, dsql, init_cmd.InitOptions(allow_infeasible=True),
                                    recorded=("app.orders",), stored=stored)
    assert went_on and sorted(stored[EXCLUDED_AT_INIT_KEY]["tables"]) == ["app.orders", "app.refunds"]


def test_infeasible_tables_do_not_hide_the_checks_of_the_others(monkeypatch: pytest.MonkeyPatch) -> None:
    """F39: the infeasible table is reported once; the other tables still get every check (a DSQL column
    a rollback would lose, the privileges, the triggers), and nothing is recorded or cached."""
    stored: dict[str, Any] = {}
    dsql = snapshot("dsql", "aurora-dsql")
    users = mapping("app.users", "app.users")
    users = TableMapping(users.source_key, users.target_key, users.classification, target_schema="app",
                         target_table="users", columns=users.columns, pk=users.pk,
                         unreplicated_source_columns=("nickname",))
    checks, went_on = _mapping_step(monkeypatch, config(), mapping_set(missing(), users), dsql, stored=stored)
    assert not went_on and stored == {}              # catalogs not cached, nothing recorded
    assert [c.code for c in checks.items if c.state in ("fail", "warn")] == ["infeasible", "columns_not_replicated"]
    assert {"_check_run_privileges", "_check_triggers"} <= {c.label for c in checks.items}
    assert sum("app.orders" in c.detail for c in checks.items) == 1


@pytest.mark.parametrize("started", [False, True])
def test_a_recorded_table_that_can_be_replicated_leaves_the_record(monkeypatch: pytest.MonkeyPatch,
                                                                    started: bool) -> None:
    stored: dict[str, Any] = {}
    dsql = snapshot("dsql", "aurora-dsql")
    tables = mapping_set(mapping("app.orders", "app.orders"), mapping("app.users", "app.users"))
    checks, went_on = _mapping_step(monkeypatch, config(), tables, dsql, recorded=("app.orders",), stored=stored,
                                    consumed=started)
    assert went_on and stored[EXCLUDED_AT_INIT_KEY]["tables"] == {}
    [item] = [c for c in checks.items if "no longer" in c.detail]
    assert item.state == "info"
    assert item.detail == "1 table excluded at init can be replicated now and is no longer excluded: app.orders"
    if started:     # replication started without it: a start replicates it, and its rows are behind
        assert item.action == "they missed the changes since replication started: start replication, then copy them"
        assert [c.text for c in item.commands] == ["dfr start", "dfr admin resync --tables app.orders"]
    else:
        assert item.action is None and item.commands == ()


def test_no_table_on_the_target_fails_even_when_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    dsql = snapshot("dsql", "aurora-dsql")
    checks, went_on = _mapping_step(monkeypatch, config(), mapping_set(missing(), missing("app.users")), dsql,
                                    recorded=("app.orders", "app.users"))
    assert not went_on and states(checks) == [("fail", "mapping")]


# --------------------------------------------------------------------------- the replicator


DSQL = snapshot("dsql", "aurora-dsql",
                table("app.orders", [col("id", "int8", nullable=False)], ("id",)),
                table("app.users", [col("id", "int8", nullable=False)], ("id",)))
TARGET = snapshot("target", "aurora-postgresql",
                  table("app.users", [col("id", "int8", nullable=False, cast_type="bigint")], ("id",)))


def _load(monkeypatch: pytest.MonkeyPatch, recorded: tuple[str, ...]) -> CatalogState:
    monkeypatch.setattr(replication, "load_catalog", lambda db, side: DSQL)
    monkeypatch.setattr(replication, "collect_target_catalog", lambda db, schemas: TARGET)
    monkeypatch.setattr(replication, "init_exclusions", lambda db: recorded)
    cfg = config(source={"cluster_id": DSQL.server.get("cluster_id") or "exampleclusterid0123456789"})
    return replication.load_catalogs(cfg, SimpleNamespace(rollback=lambda: None),  # type: ignore[arg-type]
                                     check_triggers=False)


def test_run_starts_with_the_tables_init_excluded(monkeypatch: pytest.MonkeyPatch) -> None:
    """The crash loop: init passed with the option, the replicator refused the same table."""
    with pytest.raises(ReplicatorError) as refused:
        _load(monkeypatch, ())
    # The remedy's commands are in the commands field (w1-startup, 1b): see why, leave them out at init.
    assert [c.text for c in refused.value.commands] == [
        "dfr status --tables app.orders", "dfr init --exclude-unsupported-tables", "dfr start"]
    state = _load(monkeypatch, ("app.orders",))
    orders = state.mappings.tables["app.orders"]
    assert orders.classification is Classification.EXCLUDED
    assert orders.warnings[0].startswith(f"{EXCLUDED_AT_INIT}: target table")
    assert state.mappings.tables["app.users"].replicable and state.excluded_at_init == ("app.orders",)


def test_the_catalog_refresh_keeps_them_out_even_once_they_could_be_replicated(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Replicating a table from the middle of its history would leave it behind without a word:
    only a later init takes it off the record (and says to resync it)."""
    state = _load(monkeypatch, ("app.orders",))
    fixed = snapshot("target", "aurora-postgresql", *TARGET.tables.values(),
                     table("app.orders", [col("id", "int8", nullable=False, cast_type="bigint")], ("id",)))
    monkeypatch.setattr(catalog_refresh, "collect_target_catalog", lambda db, schemas: fixed)
    monkeypatch.setattr(catalog_refresh.lease, "check_for_batch", lambda db, owner: None)
    monkeypatch.setattr(catalog_refresh, "save_catalog", lambda db, snapshot: None)
    # The refresh publishes the mapping it adopts for a resync (D42, w1-startup): not this fake's.
    monkeypatch.setattr(catalog_refresh.run_mapping, "publish", lambda db, mappings, owner: None)

    class Pool:
        @contextmanager
        def connection(self) -> Iterator[Any]:
            yield SimpleNamespace(rollback=lambda: None, commit=lambda: None)

    published: list[CatalogState] = []
    refresher = CatalogRefresher(config(), state=state, publish=published.append,
                                 open_dsql=lambda: None,  # type: ignore[arg-type,return-value]
                                 pool=Pool(), owner_id="me", log=logging.getLogger("t"))  # type: ignore[arg-type]
    result = refresher.refresh(reason="test", dsql=False, force=True)
    assert result.ran and published
    assert published[-1].mappings.tables["app.orders"].classification is Classification.EXCLUDED
    assert published[-1].excluded_at_init == ("app.orders",)


def test_exclude_at_init_leaves_other_tables_and_excluded_ones_alone() -> None:
    tables = mapping_set(missing(), mapping("app.users", "app.users"),
                         TableMapping("app.audit", "", Classification.EXCLUDED))
    assert exclude_at_init(tables, ()) is tables
    result = exclude_at_init(tables, ["app.orders", "app.audit", "app.gone"])
    assert result.tables["app.orders"].warnings == (f"{EXCLUDED_AT_INIT}: {MISSING}",)
    assert result.tables["app.audit"] is tables.tables["app.audit"]
    assert result.tables["app.users"] is tables.tables["app.users"]


# --------------------------------------------------------------------------- status


def test_status_lists_them_as_excluded_at_init() -> None:
    cache = copy.deepcopy(CACHE)
    cache["tables"]["listed"] = [
        {"table": "app.audit", "classification": "excluded", "target": None, "reasons": [], "warnings": []},
        {"table": "app.orders", "classification": "excluded", "target": "app.orders", "reasons": [MISSING],
         "warnings": [f"{EXCLUDED_AT_INIT}: {MISSING}"]},
        {"table": "app.notes", "classification": "excluded", "target": "app.notes", "reasons": ["x"],
         "warnings": ["excluded: x"]}]
    cfg = CFG.model_copy(update={"mapping": CFG.mapping.model_copy(update={"include_schemas": ["shop"]})})
    text = render(report(cache=cache, cfg=cfg), verbose=True)
    # Each wraps at 76 columns (S27): the names go on under the line at indent 6. The rule named is
    # the one that left the table out (the hands-on re-test, P-12 (2)), by schema for include_schemas.
    assert "    1 excluded on purpose (mapping.include_schemas): app (1 table)" in text
    assert "    1 excluded at init (--exclude-unsupported-tables): app.orders" in text
    assert "    1 excluded while running (mapping.on_infeasible: exclude-table):\n      app.notes" in text


@pytest.mark.parametrize("running", [False, True])
def test_a_running_run_is_told_to_restart_for_tables_newly_excluded(monkeypatch: pytest.MonkeyPatch,
                                                                     running: bool) -> None:
    """The replicator reads the record when it starts: a running one would still meet the table newly
    excluded."""
    dsql = snapshot("dsql", "aurora-dsql")
    tables = mapping_set(missing(), missing("app.refunds"), mapping("app.users", "app.users"))
    checks, went_on = _mapping_step(monkeypatch, config(), tables, dsql, init_cmd.InitOptions(allow_infeasible=True),
                                    recorded=("app.orders",), stored={}, consumed=True, running=running)
    assert went_on
    notes = [c for c in checks.items if "newly excluded" in c.detail]
    if not running:
        assert notes == []
        return
    [note] = notes
    assert note.state == "info" and note.detail == (
        "1 table newly excluded at init; the running replicator reads that record only when it starts: "
        "app.refunds")
    assert note.action == "restart it" and [c.text for c in note.commands] == ["dfr start"]


# --------------------------------------------------------------------------- dfr tables


def test_dfr_tables_counts_and_explains_the_tables_excluded_at_init(monkeypatch: pytest.MonkeyPatch) -> None:
    import io

    from dsql_fallback_replicator.cli import admin_mapping

    monkeypatch.setattr(admin_mapping, "_cached", lambda cfg, db: DSQL)
    monkeypatch.setattr(admin_mapping, "collect_target_catalog", lambda db, schemas: TARGET)
    monkeypatch.setattr(admin_mapping, "init_exclusions", lambda db: ("app.orders",))
    db = SimpleNamespace(rollback=lambda: None, close=lambda: None)
    services = SimpleNamespace(open_target=lambda cfg, admin=False: db)
    out = io.StringIO()
    # --all: by default dfr tables lists only the tables that need a look, and one left out on
    # purpose at init is not one of them (D34); the summary still counts it.
    admin_mapping.run_show(config(), services, table=None, out=out, every=True)  # type: ignore[arg-type]
    text = out.getvalue()
    assert text.splitlines()[0].startswith("tables: none needs a look; DSQL catalog cached")
    assert "\n  1 ok · 0 with warnings · 0 infeasible · 1 excluded (1 at init) · 0 new\n" in text
    assert "app.orders  excluded" in text.splitlines()        # its block stays: it says why
    # Wrapped at 76 under its text (S27).
    assert f"  warning     {EXCLUDED_AT_INIT}: {MISSING}" in " ".join(
        line.strip() if line.startswith(" " * 14) else line for line in text.splitlines())


def test_verify_and_resync_leave_them_out(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator.cli import admin_tables

    monkeypatch.setattr(admin_tables.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_tables.lease, "read_state", lambda db: SimpleNamespace(frozen_at=None))
    monkeypatch.setattr(admin_tables.target_rows, "install_loaders", lambda db: None)
    monkeypatch.setattr(admin_tables.dsql_rows, "install_loaders", lambda db: None)
    monkeypatch.setattr(admin_tables, "collect_dsql_catalog", lambda db, cluster: DSQL)
    monkeypatch.setattr(admin_tables, "load_catalog", lambda db, side: DSQL)
    monkeypatch.setattr(admin_tables, "collect_target_catalog", lambda db, schemas: TARGET)
    monkeypatch.setattr(admin_tables, "init_exclusions", lambda db: ("app.orders",))
    db = SimpleNamespace(rollback=lambda: None, close=lambda: None)
    services = SimpleNamespace(open_target=lambda cfg: db, open_dsql=lambda cfg: db)
    session = admin_tables.open_session(config(), services)  # type: ignore[arg-type]
    assert session.mappings.tables["app.orders"].classification is Classification.EXCLUDED
    assert admin_tables._table_list(session, None) == ["app.users"]
