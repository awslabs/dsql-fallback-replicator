# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Rollback's look right before the freeze, and a table that cannot be replicated, seen by
rollback and by run's catalog refresh.

- An application that commits every 30-60 s passed the writes check at both looks (each saw its
  last change more than 20 s back), and the freeze went ahead while it still wrote.
- A table seen infeasible while run runs stopped run with exit 2, which systemd never restarts,
  even when the table was only being reloaded (DROP, then CREATE).
- Rollback stopped on such a table with run's start action ("dfr init and dfr start"); on a
  frozen target dfr start exits 4, so the remaining steps could never finish.
"""

from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, Iterator

import pytest

from dsql_fallback_replicator.apply import replication
from dsql_fallback_replicator.cli import run_cmd
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.mapping.model import Classification, TableMapping
from dsql_fallback_replicator.runnable import Command
from dsql_fallback_replicator.supervisor import catalog_refresh
from dsql_fallback_replicator.supervisor.catalog_refresh import CatalogRefresher, CatalogState

from .catalog_builders import col, snapshot, table
from .test_cutback_output import Scenario, checks, cutback, mapping
from .test_init_checks import config
from .runnable_checks import problems
from .test_runnable import problems_in

# --------------------------------------------------------------------------- writes between the looks


def test_a_change_applied_between_two_quiet_looks_refuses_the_freeze(monkeypatch: pytest.MonkeyPatch) -> None:
    """No change in the 60 s before either status document, but the second shows a newer one
    than the first: the application wrote in between. --force accepted nothing of the kind."""
    for force in (True, False):
        code, raw = cutback(monkeypatch, Scenario(quiet=(300.0, 250.0), changes_at="recheck"), "apply",
                            as_json=True, force=force)
        document = json.loads(raw)
        assert code == 1 and document["refused"] and document["actions"] == []
        [(first, _), (now, detail)] = checks(document, "writes")
        assert (first, now) == ("ok", "fail")
        assert detail.startswith("now: the application wrote to DSQL again: a change committed at ")
        assert "; the first look's last was committed at " in detail


def test_the_same_quiet_document_at_both_looks_freezes(monkeypatch: pytest.MonkeyPatch) -> None:
    code, raw = cutback(monkeypatch, Scenario(quiet=(300.0, 300.0), changes_at="recheck"), "apply", as_json=True)
    document = json.loads(raw)
    assert code == 0 and not document["refused"]
    assert [state for state, _ in checks(document, "writes")] == ["ok"]


# --------------------------------------------------------------------------- infeasible tables in rollback


LEGACY = TableMapping("app.legacy", "app.legacy", Classification.INFEASIBLE,
                      reasons=("target table app.legacy does not exist",))


def with_legacy(**kwargs: Any) -> Scenario:
    scenario = Scenario(**kwargs)
    scenario.tables = [*scenario.tables, LEGACY, mapping("app.audit", Classification.EXCLUDED)]
    return scenario


def test_rollback_reports_an_infeasible_table_as_a_check(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exit 1 like any failed check, with rollback's next steps: no bare dfr start, and
    dfr rollback again at the end. --force accepts it like a table DSQL has and the target lacks."""
    code, raw = cutback(monkeypatch, with_legacy(), as_json=True)
    document = json.loads(raw)
    assert code == ExitCode.RUNTIME_ERROR
    tables = [c for c in document["checks"] if c["label"] == "tables"]
    assert [(c["state"], c["detail"]) for c in tables] == [
        ("fail", "1 table cannot be replicated (mapping.on_infeasible: fail): the replicator stops on it, and "
                 "its changes stay in DSQL: app.legacy (target table app.legacy does not exist)"),
        ("info", "1 table is excluded from replication: app.audit")]
    action = tables[0]["action"]
    assert action == ("leave it out, start replication and check again (or fix the target table first); or "
                      "accept the loss with --force")
    assert tables[0]["commands"] == ["dfr init --exclude-unsupported-tables", "dfr start", "dfr rollback"]
    assert problems_in(action) == [] and problems([Command(c) for c in tables[0]["commands"]]) == []
    code, raw = cutback(monkeypatch, with_legacy(), "apply", as_json=True, force=True)
    assert code == 0 and not json.loads(raw)["refused"]


def test_a_frozen_target_finishes_its_remaining_steps_with_an_infeasible_table(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text = cutback(monkeypatch, with_legacy(frozen=True), "apply")
    assert code == 0, text
    assert "dfr start" not in text and "cannot be replicated" not in text


def test_load_catalogs_leaves_infeasible_tables_to_rollback(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run (check_infeasible, the default) refuses them with exit 2; rollback gets them in the
    mapping, still infeasible. Under on_infeasible: exclude-table both get them excluded."""
    dsql = snapshot("dsql", "aurora-dsql", table("app.orders", [col("id", "int8", nullable=False)], ("id",)))
    monkeypatch.setattr(replication, "load_catalog", lambda db, side: dsql)
    monkeypatch.setattr(replication, "collect_target_catalog", lambda db, schemas: snapshot("target",
                                                                                             "aurora-postgresql"))
    monkeypatch.setattr(replication, "init_exclusions", lambda db: ())
    db = SimpleNamespace(rollback=lambda: None)
    cfg = config(source={"cluster_id": dsql.server.get("cluster_id") or "exampleclusterid0123456789"})
    with pytest.raises(ConfigError, match="cannot be replicated"):
        replication.load_catalogs(cfg, db, check_triggers=False)  # type: ignore[arg-type]
    state = replication.load_catalogs(cfg, db, check_triggers=False, check_infeasible=False)  # type: ignore[arg-type]
    assert state.mappings.tables["app.orders"].classification is Classification.INFEASIBLE
    excluding = cfg.model_copy(update={"mapping": cfg.mapping.model_copy(update={"on_infeasible": "exclude-table"})})
    for check in (True, False):
        state = replication.load_catalogs(excluding, db, check_triggers=False,  # type: ignore[arg-type]
                                          check_infeasible=check)
        assert state.mappings.tables["app.orders"].classification is Classification.EXCLUDED


# --------------------------------------------------------------------------- the catalog refresh while run runs


def test_a_table_infeasible_while_run_runs_is_a_restarted_stop(monkeypatch: pytest.MonkeyPatch) -> None:
    """A dump reload drops the table and creates it again; the periodic refresh can read the
    catalog in between. Exit 1: systemd restarts run 10 s later and the table is back. Still
    missing then, the start meets the same check in load_catalogs, which exits 2."""
    dsql = snapshot("dsql", "aurora-dsql", table("app.orders", [col("id", "int8", nullable=False)], ("id",)))
    present = snapshot("target", "aurora-postgresql",
                       table("app.orders", [col("id", "int8", nullable=False, cast_type="bigint")], ("id",)))
    cfg = config(source={"cluster_id": dsql.server.get("cluster_id") or "exampleclusterid0123456789"})
    monkeypatch.setattr(replication, "load_catalog", lambda db, side: dsql)
    monkeypatch.setattr(replication, "collect_target_catalog", lambda db, schemas: present)
    monkeypatch.setattr(replication, "init_exclusions", lambda db: ())
    state = replication.load_catalogs(cfg, SimpleNamespace(rollback=lambda: None),  # type: ignore[arg-type]
                                      check_triggers=False)
    assert state.mappings.tables["app.orders"].replicable

    monkeypatch.setattr(catalog_refresh, "collect_target_catalog",
                        lambda db, schemas: snapshot("target", "aurora-postgresql"))     # between DROP and CREATE

    class Pool:
        @contextmanager
        def connection(self) -> Iterator[Any]:
            yield SimpleNamespace(rollback=lambda: None, commit=lambda: None)

    published: list[CatalogState] = []
    refresher = CatalogRefresher(cfg, state=state, publish=published.append,
                                 open_dsql=lambda: None,  # type: ignore[arg-type,return-value]
                                 pool=Pool(), owner_id="me", log=logging.getLogger("t"))  # type: ignore[arg-type]
    with pytest.raises(ReplicatorError) as stopped:
        refresher.refresh(reason="periodic", dsql=False, force=True)
    error = stopped.value
    assert not isinstance(error, ConfigError) and published == []
    assert error.exit_code == ExitCode.RUNTIME_ERROR and run_cmd._counts_as_crash(error)
    assert error.exit_code not in run_cmd.NOT_RESTARTED
    assert error.what == "1 table cannot be replicated" and "app.orders" in (error.why or "")
    assert error.action is not None and error.action.startswith(catalog_refresh.RESTART_FIRST)
    # The commands are in the commands field (w1-startup, 1b), the note before them is prose.
    assert [c.text for c in error.commands][-2:] == ["dfr init --exclude-unsupported-tables", "dfr start"]
    assert problems_in(error.action) == [] and "dfr " not in error.action.removeprefix(catalog_refresh.RESTART_FIRST)
