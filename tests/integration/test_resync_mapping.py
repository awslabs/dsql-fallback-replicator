# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A resync writes a table only with the mapping run applies the changes after it with (D42, A1),
against real databases and an in-process run.

The audit's scenario: a column added after init, run still on its older mapping (up to ten
minutes, or until a restart). Records after the resync's T would be applied without the new
column, or dropped, and nothing repairs them. The resync asks run to refresh, waits for its
fingerprint, and only then writes; a run that keeps another mapping is refused with dfr stop, then
dfr start.
"""

from __future__ import annotations

import time
from typing import Any

import pytest

from dsql_fallback_replicator.cli import admin_tables
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import run_mapping
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis

from ..unit.cdc_records import change
from .conftest import KINESIS_CREATED, DbTarget, FakeDsql, make_services, open_db
from .test_resync import dsql_sql, progress_of, q, snapshot, target_sql
from .test_run_replication import drop, dsql_of, prepare
from .test_supervisor_run import FAST, run_with

pytestmark = pytest.mark.integration


def published(target: DbTarget) -> Any:
    db = open_db(target)
    try:
        return run_mapping.published(db)
    finally:
        db.rollback()
        db.close()


def extra_state(target: DbTarget, schema: str) -> dict[int, Any]:
    db = open_db(target)
    try:
        rows = db.fetchall(f"SELECT id, extra FROM {q(target, schema, 'orders')}")
        db.rollback()
        return {int(r[0]): r[1] for r in rows}
    finally:
        db.close()


def test_a_resync_waits_for_run_to_take_a_new_column_and_later_changes_keep_it(
        target: DbTarget, monkeypatch: pytest.MonkeyPatch) -> None:
    schema, cfg = prepare(target)
    try:
        # After init: a column in DSQL and on the target that run's cached catalog does not have.
        dsql_sql(schema, f'ALTER TABLE "{schema}".orders ADD COLUMN extra text',
                 f'INSERT INTO "{schema}".orders (id, qty, extra) VALUES (1, 1, \'e1\'), (2, 2, \'e2\'), '
                 "(3, 3, 'e3')")
        column = "extra TEXT" if target.engine == "aurora-mysql" else "extra text"
        target_sql(target, f"ALTER TABLE {q(target, schema, 'orders')} ADD COLUMN {column}")
        monkeypatch.setattr(admin_tables, "MAPPING_POLL_SECONDS", 0.2)
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        later = time.time_ns() + 3600 * 1_000_000_000
        result: dict[str, Any] = {}
        table = f"{schema}.orders"

        def done() -> bool:
            if "snapshot" not in result and published(target) is not None:
                assert dict(published(target).fingerprints).get(table) is not None
                result["snapshot"] = snapshot(target, schema, cfg)
                # Changes after the resync's T: an insert with the new column, and a delete.
                kinesis.put(change(table, "c", {"id": 4, "qty": 4, "note": None, "price": None, "placed": None,
                                                "extra": "late"}, later, tx="t4", record_id="4"))
                kinesis.put(change(table, "d", {"id": 2}, later, tx="t5", record_id="d2"))
            return "snapshot" in result and extra_state(target, schema) == {1: "e1", 3: "e3", 4: "late"}

        services = make_services(target, kinesis=kinesis, job_intervals=FAST, dsql=FakeDsql(standin=dsql_of(schema)))
        code, error, logs = run_with(cfg, services, done, timeout=60)
        assert error is None and code == ExitCode.OK, logs[-3000:]
        snap_code, text = result["snapshot"]
        assert snap_code == ExitCode.OK, text
        assert text.startswith(f"waiting for the replicator to take the new mapping of {table} (asked at "), text
        assert "done: 1 table equals DSQL as of its read" in text
        assert extra_state(target, schema) == {1: "e1", 3: "e3", 4: "late"}
        assert '"msg": "mapping refresh request answered"' in logs
    finally:
        drop(target, schema)


def test_a_run_that_keeps_another_mapping_is_refused_with_a_restart(target: DbTarget,
                                                                       monkeypatch: pytest.MonkeyPatch) -> None:
    """run derives its mapping at its start from its own configuration: a refresh cannot give it the
    resync's (here the resync's configuration writes a column through an expression). Nothing is
    written."""
    schema, cfg = prepare(target)
    try:
        monkeypatch.setattr(admin_tables, "MAPPING_POLL_SECONDS", 0.2)
        monkeypatch.setattr(admin_tables, "MAPPING_WAIT_SECONDS", 2.0)
        table = f"{schema}.orders"
        expressions = {table: {"note": "upper({value})"}}
        other = cfg.model_copy(update={"mapping": cfg.mapping.model_copy(update={"column_expressions": expressions})})
        result: dict[str, Any] = {}

        def done() -> bool:
            if "error" not in result and published(target) is not None:
                with pytest.raises(ReplicatorError) as refused:
                    snapshot(target, schema, other)
                result["error"] = refused.value
            return "error" in result

        services = make_services(target, job_intervals=FAST, dsql=FakeDsql(standin=dsql_of(schema)))
        code, error, logs = run_with(cfg, services, done, timeout=60)
        assert error is None and code == ExitCode.OK, logs[-3000:]
        refused = result["error"]
        assert refused.what == f"the replicator still replicates {table} with an older mapping"
        assert [c.text for c in refused.commands] == [
            "dfr stop", "dfr start", f"dfr admin resync --tables {table} --chunk-rows 4"]
        assert progress_of(target, table) is None
    finally:
        drop(target, schema)
