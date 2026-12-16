# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Batch F's review (F-6, F-03): on a database others use (target.existing) a change of its
tables or columns is its owner's. What a rollback loses (init and check), ``admin mapping show``
and ``admin mapping refresh`` address it to the owner and print no write shell (STYLE rule 46,
NC-40); the mapping refresh, the copy and the leave-it-out remedies stay dfr's. In clone mode the
write shell stays as before."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from dsql_fallback_replicator.cli import admin_mapping, init_checks, init_cmd
from dsql_fallback_replicator.cli.output import Checklist
from dsql_fallback_replicator.mapping.model import Classification, MappingSet, TableMapping

from .test_tables_screen import EVERY

NOW = datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc)
WRITE = "dfr shell target --write"
LOST = MappingSet("aurora-mysql", {
    "app.orders": TableMapping("app.orders", "app.orders", Classification.OK, target_schema="app",
                               target_table="orders", pk=("id",), unreplicated_source_columns=("note", "tier")),
    "app.new_t": TableMapping("app.new_t", "app.new_t", Classification.UNMAPPED_NEW)}, NOW, NOW, NOW)


def _texts(check: object) -> list[str]:
    return [c.text for _, block in check.remedies for c in block]  # type: ignore[attr-defined]


def _lost(existing: object) -> Checklist:
    checks = Checklist()
    init_cmd._lost_on_rollback(LOST, checks, init_checks.CheckOptions(), existing)  # type: ignore[arg-type]
    return checks


def test_what_a_rollback_loses_on_a_database_others_use_is_its_owner_s_to_add() -> None:
    columns, tables = _lost("reporting-db").items
    assert (columns.code, tables.code) == ("columns_not_replicated", "new_tables")
    assert columns.action == ("to keep their values, reporting-db's owner adds them on reporting-db; then map and "
                              "copy the table")
    assert tables.action == "to keep its rows, reporting-db's owner creates it on reporting-db; then map and copy it"
    for item in (columns, tables):
        texts = _texts(item)
        assert WRITE not in texts, texts
        assert "dfr admin mapping refresh" in texts and any(t.startswith("dfr admin resync") for t in texts), texts


def test_what_a_rollback_loses_on_the_clone_keeps_the_write_shell() -> None:
    columns, tables = _lost(None).items
    assert _texts(columns)[0] == WRITE and _texts(tables)[0] == WRITE
    assert columns.action == "to keep their values, add them on the target, then map and copy the table"


@pytest.mark.parametrize("existing", ["reporting-db", None])
def test_admin_mapping_show_gives_the_owner_the_change_of_the_target(existing: object) -> None:
    looks = admin_mapping.look_items(EVERY, existing)  # type: ignore[arg-type]
    texts = [t for item in looks for t in _texts(item)]
    assert (WRITE in texts) is (existing is None), texts
    assert "dfr admin mapping refresh" in texts
    if existing:
        notes = [item.action or "" for item in looks if item.code in ("infeasible", "unmapped_new",
                                                                      "columns_not_replicated")]
        assert notes and all("reporting-db's owner" in note for note in notes), notes
        assert not any("the target" in note for note in notes), notes


@pytest.mark.parametrize("existing", ["reporting-db", None])
def test_admin_mapping_refresh_gives_the_owner_the_change_of_the_target(existing: object) -> None:
    after = MappingSet("aurora-postgresql", {
        "app.orders": TableMapping("app.orders", "app.orders", Classification.INFEASIBLE,
                                   reasons=("target table app.orders has no primary key",)),
        "app.new": TableMapping("app.new", "app.new", Classification.UNMAPPED_NEW)}, NOW, NOW, NOW)
    moved = [{"table": "app.orders", "before": "ok", "after": "infeasible"},
             {"table": "app.new", "before": "ok", "after": "unmapped_new"}]
    report = admin_mapping.refresh_report([], moved, after, frozen=False, running=True,
                                          existing=existing)  # type: ignore[arg-type]
    texts = [t for item in report.checks for t in _texts(item)]
    assert (WRITE in texts) is (existing is None), texts
    if existing:
        notes = [note for item in report.checks for note, _ in item.remedies][:1]
        assert notes and "reporting-db's owner" in notes[0], notes
