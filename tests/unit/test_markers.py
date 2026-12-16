# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The return-to-DSQL marker, derived from cutback_log: the newest unfreeze with no later
rebaselined row."""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.meta import cutback_log, markers
from dsql_fallback_replicator.meta.markers import REBASELINED, ReturnToDsql
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

T0 = datetime(2026, 12, 5, 10, 0, tzinfo=timezone.utc)


class LogDb:
    """``cutback_log`` in memory, through the SQL of ``cutback_log.record`` and ``last``."""

    def __init__(self, dialect: Any = POSTGRESQL) -> None:
        self.dialect = dialect
        self.rows: list[dict[str, Any]] = []
        self.clock = T0
        self.commits = 0
        self.inserts: list[str] = []
        self.updates = 0
        self._last_id = 0

    def add(self, kind: str, report: dict[str, Any], *, finished: bool = True) -> int:
        self.clock += timedelta(minutes=1)
        self.rows.append({"id": len(self.rows) + 1, "kind": kind, "started_at": self.clock,
                          "finished_at": self.clock + timedelta(seconds=1) if finished else None,
                          "report_json": json.dumps(report), "actions_json": None})
        return len(self.rows)

    def fetchone(self, sql: str, params: Any = ()) -> Optional[tuple[Any, ...]]:
        if sql.startswith("SELECT LAST_INSERT_ID()"):
            return (self._last_id,)
        if sql.startswith("INSERT"):
            # start() writes an unfinished row; record() a finished one in the same statement.
            self.inserts.append(sql)
            self._last_id = self.add(params[0], json.loads(params[1]), finished="finished_at" in sql)
            if len(params) > 2 and params[2] is not None:
                self.rows[-1]["actions_json"] = params[2]
            return (self._last_id,)
        if sql.startswith("SELECT max(finished_at)"):
            assert "cutback_log" in sql and "kind IN (%s, %s)" in sql, sql
            ends = [r["finished_at"] for r in self.rows if r["kind"] in params and r["finished_at"] is not None]
            return (max(ends) if ends else None,)
        assert sql.startswith("SELECT id, kind, started_at") and "cutback_log" in sql, sql
        rows = [r for r in self.rows if r["kind"] == params[0]
                and ("finished_at IS NOT NULL" not in sql or r["finished_at"] is not None)]
        if not rows:
            return None
        r = max(rows, key=lambda r: r["id"])
        started, finished = r["started_at"], r["finished_at"]
        if self.dialect.is_mysql:                        # DATETIME(6): naive UTC
            started = started.replace(tzinfo=None)
            finished = finished.replace(tzinfo=None) if finished else None
        return r["id"], r["kind"], started, finished, r["report_json"], r["actions_json"]

    def execute(self, sql: str, params: Any = ()) -> int:
        if sql.startswith("INSERT"):
            self.fetchone(sql, params)
            return 1
        assert sql.startswith("UPDATE") and "cutback_log" in sql, sql
        self.updates += 1
        row = self.rows[params[-1] - 1]
        row.update(finished_at=self.clock + timedelta(seconds=1), report_json=params[0], actions_json=params[1])
        return 1

    def commit(self) -> None:
        self.commits += 1


UNFROZEN = {"frozen_at": "2026-12-04T10:00:00+00:00", "frozen_by": "host-a", "frozen_reason": "DSQL down",
            "unfrozen_by": "ec2-user@host-a"}


@pytest.mark.parametrize("dialect", [POSTGRESQL, MYSQL])
def test_an_unfreeze_waits_for_a_return_to_dsql(dialect: Any) -> None:
    db = LogDb(dialect)
    assert markers.return_to_dsql(db) is None  # type: ignore[arg-type]
    db.add(cutback_log.APPLY, {})
    assert markers.return_to_dsql(db) is None  # type: ignore[arg-type]
    db.add(cutback_log.UNFREEZE, {**UNFROZEN, "reason": "DSQL is back"})
    assert markers.return_to_dsql(db) == ReturnToDsql(  # type: ignore[arg-type]
        unfrozen_at=T0 + timedelta(minutes=2), by="ec2-user@host-a", reason="DSQL is back")


def test_rebaselined_after_the_unfreeze_ends_the_wait() -> None:
    db = LogDb(MYSQL)
    db.add(cutback_log.UNFREEZE, UNFROZEN)
    markers.record_rebaselined(db, by="ec2-user@host-a", tables=14)  # type: ignore[arg-type]
    assert db.commits >= 1
    assert db.rows[-1]["kind"] == REBASELINED and db.rows[-1]["finished_at"] is not None
    assert json.loads(db.rows[-1]["report_json"]) == {"by": "ec2-user@host-a", "tables": 14}
    assert markers.return_to_dsql(db) is None  # type: ignore[arg-type]
    # Rolled back again and unfrozen again: the newer unfreeze waits again.
    db.add(cutback_log.APPLY, {})
    db.add(cutback_log.UNFREEZE, {"unfrozen_by": "admin"})
    found = markers.return_to_dsql(db)  # type: ignore[arg-type]
    assert found is not None and found.unfrozen_at == db.rows[-1]["started_at"]
    assert found.by == "admin" and found.reason is None


def test_a_rebaselined_row_before_the_unfreeze_does_not_count() -> None:
    db = LogDb()
    db.add(REBASELINED, {"by": "x", "tables": 1})
    db.add(cutback_log.UNFREEZE, {})
    found = markers.return_to_dsql(db)  # type: ignore[arg-type]
    assert found == ReturnToDsql(unfrozen_at=T0 + timedelta(minutes=2), by=None, reason=None)


def test_an_unfinished_row_counts_from_when_it_was_written() -> None:
    db = LogDb()
    db.add(cutback_log.UNFREEZE, UNFROZEN, finished=False)        # the freeze was lifted before the row
    assert markers.return_to_dsql(db) is not None  # type: ignore[arg-type]
    db.add(REBASELINED, {}, finished=False)
    assert markers.return_to_dsql(db) is None  # type: ignore[arg-type]


def test_rebaselined_fits_the_mysql_kind_column() -> None:
    schema = (Path(markers.__file__).parent / "schema.py").read_text(encoding="utf-8")
    found = re.search(r"`cutback_log` \(.*?`kind`\s+VARCHAR\((\d+)\)", schema, re.S)
    assert found is not None
    width = int(found.group(1))
    assert width == 16 and len(REBASELINED) <= width
    assert all(len(kind) <= width for kind in (cutback_log.APPLY, cutback_log.DRY_RUN, cutback_log.UNFREEZE))


# --------------------------------------------------------------------------- the dry run's row (S44, S45)


@pytest.mark.parametrize("dialect", [POSTGRESQL, MYSQL])
def test_a_dry_run_is_one_finished_row_of_its_own_kind(dialect: Any) -> None:
    """The rehearsal's audit row: one INSERT, finished, and one commit; nothing updated after it."""
    db = LogDb(dialect)
    entry = cutback_log.record(db, cutback_log.DRY_RUN, {"mode": "dry-run"})  # type: ignore[arg-type]
    [row] = db.rows
    assert (row["id"], row["kind"], row["finished_at"] is not None) == (entry, "dry_run", True)
    assert json.loads(row["report_json"]) == {"mode": "dry-run"}
    assert (len(db.inserts), db.updates, db.commits) == (1, 0, 1)
    assert cutback_log.DRY_RUN == "dry_run" and len(cutback_log.DRY_RUN) <= 16


def test_an_old_drill_row_counts_as_a_dry_run() -> None:
    """S45: no migration; a ``drill`` row a release before wrote clears the reminder as a dry run."""
    db = LogDb()
    assert cutback_log.last_dry_run_at(db) is None  # type: ignore[arg-type]
    db.add("drill", {})
    old = db.rows[-1]["finished_at"]
    assert cutback_log.last_dry_run_at(db) == old  # type: ignore[arg-type]
    db.add(cutback_log.APPLY, {})                                  # an apply is no rehearsal
    assert cutback_log.last_dry_run_at(db) == old  # type: ignore[arg-type]
    cutback_log.record(db, cutback_log.DRY_RUN, {})  # type: ignore[arg-type]
    assert cutback_log.last_dry_run_at(db) == db.rows[-1]["finished_at"] > old  # type: ignore[arg-type]


def test_an_unfreeze_is_recorded_finished_in_one_statement() -> None:
    db = LogDb(MYSQL)
    cutback_log.record(db, cutback_log.UNFREEZE, {"by": "admin"}, [{"action": "unfreeze"}])  # type: ignore[arg-type]
    [row] = db.rows
    assert row["finished_at"] is not None and json.loads(row["actions_json"]) == [{"action": "unfreeze"}]
    assert (len(db.inserts), db.updates) == (1, 0)
