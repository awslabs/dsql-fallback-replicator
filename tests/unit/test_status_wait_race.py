# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The retest of 2026-12-24: ``dfr status --wait`` ended READY 0 on ``comparing tables (7 of 7
done)`` with ``next: wait until every table is compared``, and a plain ``dfr status`` 27 s later
said DEGRADED 1, 6 tables differ. The six re-checks of 0aa47b9 ended together and their records
landed between two status documents (run writes one every 60 s, ``jobs.INTERVALS["status"]``).
Status's own read of the records (``jobs.reloads``, merged over the document by ``assemble``)
saw six tables that differ, so the wait's end test (``_left``) found none left to compare; the
verdict's ``verify_mismatch`` reads ``verify.mismatching``, which only the document had, still 0.
The other way round, a table that differed in the last document and matched on its re-check since
stayed DEGRADED until the next one. The wait's end, plain status, its watch and its JSON must say
what the records say at the look."""

from __future__ import annotations

import copy
import io
from dataclasses import replace
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from dsql_fallback_replicator.cli import status_cmd
from dsql_fallback_replicator.cli.status_cmd import render, to_json
from dsql_fallback_replicator.supervisor import jobs as jobs_mod
from dsql_fallback_replicator.supervisor import verify as verify_mod
from dsql_fallback_replicator.supervisor.health import Verdict

from .runnable_checks import rendered_problems
from .test_snapshot_progress import SqliteDb
from .test_status import CACHE, CFG, LABEL, NOTIFIED, NOW, inputs

VERIFIED = "ecommerce.categories"
DIFFER = ["ecommerce.inventory", "ecommerce.order_items", "ecommerce.orders", "ecommerce.products",
          "ecommerce.reviews", "ecommerce.users"]
KEYS = sorted([VERIFIED, *DIFFER])
STARTED = NOW - timedelta(minutes=6, seconds=16)        # dfr start, 2 s before the wait

# The verifier's state() in the round (ContinuousVerifier.state): comparing, then the six set aside
# and re-checked together after one delay (0aa47b9); and between two rounds.
ROUND = {"round_started_at": STARTED.isoformat(), "first_round_started_at": STARTED.isoformat(),
         "last_round_completed_at": None, "error": None, "round_tables_left": 6, "failing_tables": {},
         "extra_rows_not_checked": {}, "extra_rows_not_checked_count": 0}
COMPARING = {**ROUND, "current_table": "ecommerce.users", "rechecking": None,
             "current": {"table": "ecommerce.users", "rows": 1_200, "estimate": 5_000}}
RECHECKING = {**ROUND, "current_table": None, "current": None,
              "rechecking": {"table": "ecommerce.users", "recheck_at": (NOW - timedelta(seconds=20)).isoformat(),
                             "keys": 3, "tables": 6}}
BETWEEN = {**ROUND, "current_table": None, "current": None, "rechecking": None, "round_tables_left": None}


def document(db: Any, state: dict[str, Any], *, age: float) -> dict[str, Any]:
    """Run's status document (``RunJobs.status_document``'s verify block): verify.summary of the
    records, the trust block merged last, as of ``age`` seconds before the look."""
    cache = copy.deepcopy(CACHE)
    cache["updated_at"] = (NOW - timedelta(seconds=age)).isoformat()
    cache["tables"] = {**cache["tables"], "ok": 7}
    block = verify_mod.summary(db, KEYS, SimpleNamespace(state=lambda: dict(state)), enabled=True)
    block.update(jobs_mod.reloads(db, KEYS)["trust"])
    cache["verify"] = block
    return cache


def look(db: Any, cache: dict[str, Any], *, age: float) -> Any:
    """Status's look (``read_inputs``): run's document, and its own read of the reload and trust
    records at the look (``_reloads``), on a clone whose first init was an hour ago."""
    found = replace(inputs(cache=cache, cache_age=age), reloads=jobs_mod.reloads(db, KEYS),
                    installed_at=NOW - timedelta(hours=1))
    return status_cmd.assemble(NOTIFIED, found, config_label=LABEL, now=NOW)


def record(db: Any, table: str, **counts: Any) -> None:
    """verify.record, as the round's ``_conclude`` calls it (one commit per table)."""
    verify_mod.record(db, verify_mod.TableReport(table, table, complete=True, **counts))


class Ticks:
    """The wait's clock: its sleep moves it on (``wait`` adds 0.1 s for each look's read)."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def wait(monkeypatch: pytest.MonkeyPatch, looks: list[Any]) -> tuple[int, str]:
    """``dfr status --wait`` over ``looks``, one a poll (the last one stays)."""
    seen, ticks = list(looks), Ticks()

    def once(*args: Any, **kwargs: Any) -> Any:
        ticks.now += 0.1
        return seen.pop(0) if len(seen) > 1 else seen[0]

    monkeypatch.setattr(status_cmd, "_once", once)
    out = io.StringIO()
    code = status_cmd.run_status(CFG, SimpleNamespace(), config_label=LABEL, out=out,  # type: ignore[arg-type]
                                 wait=1800.0, err=io.StringIO(), sleep=ticks.sleep, ticks=ticks, now=lambda: NOW)
    return code, out.getvalue()


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> Any:
    # No checkpoint reset and no rollback's unfreeze: SqliteDb has neither table.
    monkeypatch.setattr(jobs_mod.init_record, "reset_at", lambda db: None)
    monkeypatch.setattr(jobs_mod.markers, "return_to_dsql", lambda db: None)
    found = SqliteDb(NOW - timedelta(minutes=5))
    record(found, VERIFIED, extra_searched=True, as_of_ts_ns=1)
    return found


def test_the_wait_ends_degraded_on_tables_that_differ_since_the_last_document(
        monkeypatch: pytest.MonkeyPatch, db: Any) -> None:
    comparing = look(db, document(db, COMPARING, age=30.0), age=30.0)
    before = document(db, RECHECKING, age=40.0)       # run's last document: the six not recorded yet
    rechecking = look(db, before, age=40.0)
    assert status_cmd.live_forms(rechecking, "", 70.0, NOW)[0] == "re-checking (1 of 7 done), 1m 10s · safe to Ctrl-C"
    assert not status_cmd.wait_ended(comparing) and not status_cmd.wait_ended(rechecking)
    # The re-check ends: its six records land (verify.record), all only on rows replication never
    # wrote, seconds after run wrote the document above; the wait's next look reads them.
    db.clock = NOW - timedelta(seconds=5)
    for table in DIFFER:
        record(db, table, extra=2, written_differ=0)
    landed = look(db, before, age=40.0)
    after = look(db, document(db, RECHECKING, age=5.0), age=5.0)      # run's next document has them

    code, out = wait(monkeypatch, [comparing] * 7 + [rechecking] * 30 + [landed])
    live = f"exit {code}:\n{out}"
    assert code == 1, live
    assert out.splitlines() == [
        "DEGRADED  6 tables differ, only in rows replication never wrote (6m 14s)",
        "  ✗ ecommerce.inventory, ecommerce.order_items, ecommerce.orders and 3 more",
        "",
        "next: [host] decide which side is right; read how:",
        "    dfr help verify_mismatch"], live
    assert rendered_problems(out, strict_width=True, tolerate=()) == [], out
    # Plain status, its watch and its JSON say the same at the look, before run's next document
    # and after it: the verdict and the end test read the records of one moment.
    for found in (landed, after):
        assert found.assessment.verdict is Verdict.DEGRADED and found.exit_code == 1, render(found)
        assert render(found).splitlines()[0] == ("DEGRADED  6 tables differ from DSQL, only in rows replication "
                                                 "never wrote")
        assert render(found, watch=True).splitlines()[0] == render(found).splitlines()[0]
        assert to_json(found)["verdict"] == "DEGRADED"
        assert [r["code"] for r in to_json(found)["reasons"]][:1] == ["verify_mismatch"]
    assert render(landed) == render(after)


def test_a_table_that_matches_again_since_the_last_document_is_ready_at_the_look(
        monkeypatch: pytest.MonkeyPatch, db: Any) -> None:
    db.clock = NOW - timedelta(minutes=4)
    for table in DIFFER:
        record(db, table, extra_searched=True, as_of_ts_ns=5)
    db.clock = NOW - timedelta(minutes=3)
    record(db, DIFFER[0], extra=2, written_differ=0)
    before = document(db, BETWEEN, age=40.0)
    assert before["verify"]["mismatching"] == 1          # run's last document: it differed
    # Its re-check matches, seconds after run wrote the document above.
    db.clock = NOW - timedelta(seconds=5)
    record(db, DIFFER[0], extra_searched=True, as_of_ts_ns=20)
    cleared = look(db, before, age=40.0)
    assert cleared.assessment.verdict is Verdict.READY and cleared.exit_code == 0, render(cleared)
    assert render(cleared).splitlines() == ["READY  replication is current; every table matches DSQL"]
    assert to_json(cleared)["verdict"] == "READY" and to_json(cleared)["reasons"] == []
    assert status_cmd.wait_ended(cleared)
    code, out = wait(monkeypatch, [cleared])
    assert code == 0 and out.splitlines()[0] == "READY  replication is current; every table matches DSQL", out


@pytest.mark.parametrize("differ", [0, 2])
def test_line_1_says_re_checking_while_the_wait_s_line_does(differ: int, monkeypatch: pytest.MonkeyPatch) -> None:
    """The retest of 2026-12-24: plain status said ``comparing tables (1 of 7 done)`` in the minutes
    the wait's line said ``re-checking (1 of 7 done)``."""
    monkeypatch.setattr(jobs_mod.init_record, "reset_at", lambda db: None)
    monkeypatch.setattr(jobs_mod.markers, "return_to_dsql", lambda db: None)
    db = SqliteDb(NOW - timedelta(minutes=5))
    record(db, VERIFIED, extra_searched=True, as_of_ts_ns=1)
    for table in DIFFER[:differ]:
        record(db, table, extra=2, written_differ=0)
    counts = "(3 of 7 done, 2 differ)" if differ else "(1 of 7 done)"
    waiting = look(db, document(db, RECHECKING, age=5.0), age=5.0)
    due = datetime.fromisoformat(waiting.doc["verify"]["rechecking"]["recheck_at"])
    at = f"re-checking at {due:%H:%M} UTC {counts}" if due > NOW else f"re-checking {counts}"
    assert at in render(waiting).splitlines()[0]
    assert status_cmd._doing(waiting, 60.0, NOW)[:2] == (at, f"re-checking {counts}")
    comparing = look(db, document(db, COMPARING, age=5.0), age=5.0)
    assert f"comparing tables {counts}" in render(comparing).splitlines()[0]
