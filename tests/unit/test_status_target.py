# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``status`` and the target's identity (D5): what ``rollback --apply`` refuses is never READY's
"safe to roll back". Another cluster is BROKEN (refused even with --force), one the server cannot
name is DEGRADED (refused until --force); each says what resolves it."""

from __future__ import annotations

import copy
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import status_cmd
from dsql_fallback_replicator.cli.status_cmd import WIDTH, assemble, render, target_inputs, to_json
from dsql_fallback_replicator.supervisor.health import Verdict, action_for, commands_for
from dsql_fallback_replicator.target import identity
from dsql_fallback_replicator.target.dialect import POSTGRESQL
from dsql_fallback_replicator.target.identity import ServerIdentity

from .runnable_checks import problems, problems_in, rendered_problems
from .test_status import CACHE, CFG, LABEL, NOTIFIED, NOW, VERIFIED, inputs
from .test_target_identity import PG_INSTANCE, PG_MEMBERS, PG_STARTED, QueryDb

UNSURE = {"state": "unknown", "code": "target_unsure",
          "text": "cannot tell whether this is the cluster the first init recorded: recorded db (db-1), now db-9"}
OTHER = {"state": "other", "code": "target_changed",
         "text": "not the cluster the first init recorded: recorded db (db-1), now app-1, app-2"}
SAME = {"state": "same", "code": "target_same", "text": "the cluster the first init recorded (writer db-1)"}


def ready_cache() -> dict[str, Any]:
    cache = copy.deepcopy(CACHE)
    cache["verify"] = copy.deepcopy(VERIFIED)
    return cache


def report(target: Optional[dict[str, Any]], **kwargs: Any) -> Any:
    return assemble(NOTIFIED, replace(inputs(cache=ready_cache(), **kwargs), target=target), config_label=LABEL,
                    now=NOW)


def test_the_same_cluster_or_none_read_stays_ready() -> None:
    for target in (None, SAME, {"state": "unrecorded", "code": "target_unrecorded", "text": "not recorded yet"}):
        result = report(target)
        assert result.assessment.verdict is Verdict.READY and result.assessment.reasons == (), target
        assert render(result).splitlines() == ["READY  replication is current; every table matches DSQL"]


def test_a_target_the_server_cannot_name_is_not_safe_to_roll_back() -> None:
    """P1 made rollback --apply refuse "unknown" until --force; status said READY "safe to roll back"."""
    result = report(UNSURE)
    assert result.assessment.verdict is Verdict.DEGRADED and result.assessment.codes == ("target_unsure",)
    assert result.exit_code == 1
    text = render(result)
    assert "every table matches" not in text
    assert text.splitlines() == [
        "DEGRADED  cannot tell whether this is the cluster the first init recorded",
        "  ✗ recorded db (db-1), now db-9",
        "",
        "next: [host] check where target.host points:",
        "    dfr config target.host"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_another_cluster_is_broken_and_comes_first() -> None:
    """rollback --apply refuses it even with --force, and run does not start on it."""
    result = report(OTHER, alive=False, holds=2)
    assert result.assessment.verdict is Verdict.BROKEN
    assert result.assessment.codes[0] == "target_changed" and "process_down" in result.assessment.codes
    lines = render(result).splitlines()
    assert lines == [
        "BROKEN  target.host reaches another cluster",
        "  ✗ not the cluster the first init recorded: recorded db (db-1), now",
        "    app-1, app-2",
        "  ✗ replication is not running, last heartbeat 1h ago",
        "  ✗ 2 records wait on a UNIQUE conflict",
        "",
        "next: [host] see which file sets target.host:",
        "    dfr config target.host"]
    assert all(len(line) <= WIDTH for line in lines)


def test_an_unsure_target_is_listed_before_the_other_degraded_reasons() -> None:
    """Five reasons are shown by default: the one that may freeze another database is not under "… more"."""
    cache = ready_cache()
    cache["lag"]["canary_seconds"] = 9.0
    cache["aurora"]["inactive_slots"] = ["dbz"]
    cache["verify"].update(mismatching=1, mismatching_tables=["app.a"])
    result = assemble(NOTIFIED, replace(inputs(cache=cache, holds=1, dlq_pending=1), target=UNSURE),
                      config_label=LABEL, now=NOW)
    assert result.assessment.codes[0] == "target_unsure"


def test_a_frozen_target_is_reported_alone() -> None:
    """After the freeze the target belongs to the application: the rollback has decided."""
    result = report(UNSURE, frozen=True)
    assert result.assessment.verdict is Verdict.FROZEN and "target_unsure" not in result.assessment.codes
    assert not [line for line in render(result, verbose=True).splitlines() if line.startswith("  Target")]


@pytest.mark.parametrize("code", ["target_changed", "target_unsure"])
def test_the_commands_run_as_printed(code: str) -> None:
    doc: dict[str, Any] = {}
    assert [c.text for c in commands_for(code, doc)] == ["dfr config target.host"]
    assert problems(commands_for(code, doc), tolerate=()) == []
    assert problems_in(action_for(code, doc) or "", tolerate=()) == []
    assert "target.host" in status_cmd.STEPS[code]


def test_the_json_and_verbose_screen_carry_the_comparison() -> None:
    unsure = report(UNSURE)
    assert to_json(unsure)["target"] == UNSURE
    assert to_json(unsure)["reasons"][0]["commands"][0]["text"] == "dfr config target.host"
    same = render(report(SAME), verbose=True).splitlines()
    assert "  Target              the cluster the first init recorded (writer db-1)" in same
    assert not [line for line in render(report(None), verbose=True).splitlines() if line.startswith("  Target")]
    assert to_json(report(None))["target"] is None


def _db(record: Optional[ServerIdentity], answers: dict[str, Any]) -> QueryDb:
    db = QueryDb(POSTGRESQL, answers)
    if record is not None:
        identity.save(db, CFG, record)            # as the first init that passed
        db.commits = 0
    return db


RECORDED = ServerIdentity("db-1", ("db-1", "db-2"), None)


def test_target_inputs_compares_as_the_rollback_does() -> None:
    """The record the first init wrote against the server target.host reaches now; reads only."""
    after_failover = _db(RECORDED, {PG_INSTANCE: [("db-2",)], PG_MEMBERS: [], PG_STARTED: []})
    assert target_inputs(CFG, after_failover)["state"] == "same"       # type: ignore[index]
    unsure = _db(RECORDED, {PG_INSTANCE: [("db-9",)], PG_MEMBERS: [], PG_STARTED: []})
    found = target_inputs(CFG, unsure)
    assert found is not None and found["state"] == "unknown" and found["code"] == "target_unsure"
    other = _db(RECORDED, {PG_INSTANCE: [("app-1",)], PG_MEMBERS: [("app-1",), ("app-2",)], PG_STARTED: []})
    assert target_inputs(CFG, other)["code"] == "target_changed"       # type: ignore[index]
    for db in (after_failover, unsure, other):
        assert db.commits == 0 and db.rollbacks >= 1


def test_the_target_row_names_the_clone_and_its_original() -> None:
    """The re-test's P-6 (b): the row named the writer instance only (``the cluster the first init
    recorded (writer dfr-example-fallback-1)``). With clone_of it is the clone and its original; a
    host without a name keeps the identity's words; another state keeps its own."""
    clone = CFG.model_copy(update={"target": CFG.target.model_copy(update={"clone_of": "app"})})
    after_failover = _db(RECORDED, {PG_INSTANCE: [("db-2",)], PG_MEMBERS: [], PG_STARTED: []})
    found = target_inputs(clone, after_failover)
    assert found == {"state": "same", "code": "target_same", "text": "the clone db of app, as the first init recorded"}
    # The row drops the identity's "as the first init recorded": it is the row's whole point (G07).
    assert "  Target              the clone db of app" in render(report(found), verbose=True).splitlines()
    after_failover = _db(RECORDED, {PG_INSTANCE: [("db-2",)], PG_MEMBERS: [], PG_STARTED: []})
    assert target_inputs(CFG, after_failover)["text"] == "the cluster the first init recorded (writer db-2)"  # type: ignore[index]
    unsure = _db(RECORDED, {PG_INSTANCE: [("db-9",)], PG_MEMBERS: [], PG_STARTED: []})
    assert target_inputs(clone, unsure)["text"].startswith("cannot tell whether this is the cluster")  # type: ignore[index]
    other = _db(RECORDED, {PG_INSTANCE: [("app-1",)], PG_MEMBERS: [("app-1",), ("app-2",)], PG_STARTED: []})
    assert target_inputs(clone, other)["text"] == (  # type: ignore[index]
        "not the cluster the first init recorded: recorded db (db-1, db-2), now app-1, app-2")


def test_the_target_heading_shows_only_with_a_line_under_it() -> None:
    """The re-test's P-6 (b): ``Target:`` / ``binlog: OFF`` said nothing to act on. OFF is not
    printed (the JSON keeps it), and the heading only when a line is under it."""
    def verbose(aurora: dict[str, Any]) -> list[str]:
        cache = ready_cache()
        cache["aurora"] = aurora
        result = assemble(NOTIFIED, inputs(cache=cache), config_label=LABEL, now=NOW)
        assert to_json(result)["aurora"] == aurora
        return render(result, verbose=True).splitlines()

    off = verbose({"inactive_slots": [], "binlog": "OFF"})
    assert "  Target:" not in off and not [line for line in off if "binlog" in line]
    on = verbose({"inactive_slots": [], "binlog": "ROW"})
    assert on[on.index("  Target:") + 1] == "    binlog: ROW"
    slots = verbose({"inactive_slots": ["dfr_slot"], "binlog": "OFF"})
    assert slots[slots.index("  Target:") + 1].startswith("    inactive replication slots: dfr_slot")
    assert not [line for line in slots if "binlog" in line]


def test_target_inputs_without_a_record_asks_the_server_nothing() -> None:
    db = _db(None, {})
    found = target_inputs(CFG, db)
    assert found is not None and found["state"] == "unrecorded" and db.asked == []


def test_target_inputs_that_cannot_read_is_no_reason() -> None:
    class Broken(QueryDb):
        def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
            raise ConnectionError("server closed the connection")

    db = Broken(POSTGRESQL, {})
    assert target_inputs(CFG, db) is None and db.commits == 0


def test_status_compares_the_target_and_rollback_s_look_does_not(monkeypatch: pytest.MonkeyPatch) -> None:
    """status reads the identity; rollback --apply has its own target check, so its look leaves it."""
    seen: list[bool] = []

    def collect(*args: Any, check_target: bool = False, **kwargs: Any) -> Any:
        seen.append(check_target)
        return SimpleNamespace(never_started=False)

    class Db:
        def close(self) -> None:
            pass

    services = type("S", (), {"open_target": lambda self, cfg: Db()})()
    monkeypatch.setattr(status_cmd, "collect", collect)
    monkeypatch.setattr(status_cmd, "sentinel_inputs", lambda services, cfg: {})
    monkeypatch.setattr(status_cmd, "host_inputs", lambda: {})
    once = status_cmd._once(CFG, services, config_label=LABEL, verbose=False, now=NOW)  # type: ignore[arg-type]
    assert once.never_started is False
    assert seen == [True]
    monkeypatch.undo()
    read: list[bool] = []
    monkeypatch.setattr(status_cmd, "read_inputs", lambda db, **kw: inputs(cache=ready_cache()))
    monkeypatch.setattr(status_cmd, "target_inputs", lambda cfg, db: read.append(True) or UNSURE)
    plain = status_cmd.collect(NOTIFIED, object(), config_label=LABEL, now=NOW)  # type: ignore[arg-type]
    assert read == [] and plain.assessment.verdict is Verdict.READY
    checked = status_cmd.collect(NOTIFIED, object(), config_label=LABEL, now=NOW,  # type: ignore[arg-type]
                                 check_target=True)
    assert read == [True] and checked.assessment.codes == ("target_unsure",)
