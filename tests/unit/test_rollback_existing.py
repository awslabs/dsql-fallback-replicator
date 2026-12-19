# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Rollback on a database dfr did not make (batch F, target.existing or init's mode record; the
no-clone spec's NC-68, NC-39, D12): the saved triggers come back only as their definers (one that
cannot is printed for the owner, as with ``rollback.restore_triggers: false``); a trigger or a
sequence that waited out the lock wait is a failed step, which the rollback runs again; and the
texts name the database, never the clone. Clone mode is test_cutback_output.py's."""

from __future__ import annotations

import json
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import cutback_cmd
from dsql_fallback_replicator.target import sequences
from dsql_fallback_replicator.target.triggers import RestoreAction

from .test_cutback_output import FakeDb, Scenario, cutback, flat, late, screen_problems, trigger

EXISTING = "reporting-db"


@pytest.fixture
def existing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Init's mode record says the target is a database dfr did not make (NC-63)."""
    monkeypatch.setattr(cutback_cmd.init_record, "effective_existing", lambda cfg, db: EXISTING)


def _restores(monkeypatch: pytest.MonkeyPatch, actions: list[RestoreAction], called: list[bool]) -> None:
    """The restore answers ``actions``, and says in ``called`` whether it was asked to keep the
    definers; put in after the harness's own fakes."""
    from . import test_cutback_output as harness

    def restore(db: Any, *, keep_definer: bool = False) -> list[RestoreAction]:
        called.append(keep_definer)
        return actions

    install = harness.install

    def installed(mp: pytest.MonkeyPatch, s: Scenario) -> None:
        install(mp, s)
        mp.setattr(cutback_cmd.triggers, "restore", restore)

    monkeypatch.setattr(harness, "install", installed)


def _cutback(monkeypatch: pytest.MonkeyPatch, s: Scenario, mode: str = "dry-run", **options: Any) -> tuple[int, str]:
    return cutback(monkeypatch, s, mode, **options)


def test_the_triggers_come_back_only_as_their_definers(monkeypatch: pytest.MonkeyPatch, existing: None) -> None:
    called: list[bool] = []
    statement = trigger("orders_bu").statement
    _restores(monkeypatch, [
        RestoreAction("app.orders_bi", "app.orders", True, "`app`@`%`", "`app`@`%`"),
        RestoreAction("app.orders_bu", "app.orders", False, "`app`@`%`", None,
                      "1227 (42000): Access denied; you need the SET_USER_ID privilege", statement=statement),
        RestoreAction("app.orders_ad", "app.orders", True, "`app`@`%`", None, taken=True)], called)
    s = Scenario(saved=[trigger("orders_bi"), trigger("orders_bu"), trigger("orders_ad")])
    code, text = _cutback(monkeypatch, s, "apply", reason="DSQL incident INC-1", verbose=True)
    assert code == 0, text
    assert called == [True]
    said = flat(text)
    assert "trigger app.orders_bi restored" in said and "DEFINER changed" not in said
    assert ("trigger app.orders_ad is on app.orders already, not as dfr saved it: taken as reporting-db's owner's"
            in said)
    assert "trigger app.orders_bu left for reporting-db's owner: 1227: Access denied" in said
    assert "for its owner: create each as its definer, before the application writes:" in text
    # Said in the past once it ran (F-UX-19).
    assert ("1 trigger was created again as its definer; 1 statement was printed for reporting-db's owner (below)"
            in said) and "will be created again" not in said
    assert "SET NEW.seen = 1" in text.split("for its owner:", 1)[1]
    assert ("reporting-db: target.existing: dfr changed none of its settings; before it takes the load, check "
            "deletion protection, backups, readers and monitoring with its owner (runbook, Rolling back to "
            "Aurora)") in said
    assert "the clone" not in said and screen_problems(text) == [], text
    assert all(len(line) <= 76 for line in text.splitlines())


def test_a_trigger_that_waited_out_the_lock_is_a_step_to_run_again(monkeypatch: pytest.MonkeyPatch,
                                                                   existing: None) -> None:
    called: list[bool] = []
    _restores(monkeypatch, [
        RestoreAction("app.orders_bi", "app.orders", False, "`app`@`%`", None,
                      "waited 10s for a transaction on app.orders", lock_wait=True,
                      statement=trigger("orders_bi").statement)], called)
    code, text = _cutback(monkeypatch, Scenario(saved=[trigger("orders_bi")]), "apply", reason="DSQL incident INC-1")
    assert code == 1 and called == [True]
    assert "trigger app.orders_bi not restored: waited 10s for a transaction on app.orders" in flat(text)
    assert "for its owner" not in text


def test_the_dry_run_says_the_definers_are_kept(monkeypatch: pytest.MonkeyPatch, existing: None) -> None:
    """The definers are kept: no ! row (no trigger would run as the rollback account); the look
    and the plan say so in the full rendering (the log, --verbose)."""
    _, screen = _cutback(monkeypatch, late())
    assert "definer" not in screen and "dfr_admin" not in screen
    _, text = _cutback(monkeypatch, late(), verbose=True)
    said = flat(text)
    assert ("1 trigger will be created again only as its definer (`app`@`%`); if dfr_admin@% may not, its "
            "statement is printed for reporting-db's owner") in said
    assert "re-created as dfr_admin@%" not in said
    # The plan says the same (F-UX-04).
    assert ("· restore trigger app.orders_bi on app.orders as its definer `app`@`%` (if the rollback account may"
            " not, its statement is printed for reporting-db's owner)") in said
    assert "becomes the rollback account" not in said


def test_another_database_is_named_as_the_configured_one(monkeypatch: pytest.MonkeyPatch, existing: None) -> None:
    code, text = _cutback(monkeypatch, Scenario(target="other"))
    assert code == 2
    # next: names it, on one line (its writer endpoint would make the label wrap).
    assert text.endswith("next: [host] point target.host at reporting-db, then check again:\n"
                         "    dfr rollback --dry-run\n")
    _, raw = _cutback(monkeypatch, Scenario(target="other"), as_json=True)
    [target] = [c for c in json.loads(raw)["checks"] if c["label"] == "target"]
    assert target["action"] == "the replicator writes only to reporting-db (target.existing); see what target.host says"
    code, text = _cutback(monkeypatch, Scenario(target="other"), "apply", reason="DSQL incident INC-1")
    assert code == 2 and "next: [host] point target.host at reporting-db, then roll back again:\n" in text
    _, raw = _cutback(monkeypatch, Scenario(target="unknown"), as_json=True)
    [target] = [c for c in json.loads(raw)["checks"] if c["label"] == "target"]
    assert target["action"].endswith("; if it is reporting-db, accept it with --force")


def test_in_clone_mode_the_restore_and_its_texts_are_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Optional[bool]] = []
    _restores(monkeypatch, [RestoreAction("app.orders_bi", "app.orders", True, "`app`@`%`", "`dfr_admin`@`%`")],
              calls)  # type: ignore[arg-type]
    monkeypatch.setattr(cutback_cmd.init_record, "effective_existing", lambda cfg, db: None)
    _, text = _cutback(monkeypatch, late(), "apply", reason="DSQL incident INC-1")
    assert calls == [False] and "target.existing" not in text and "its owner" not in text


class _Locked(FakeDb):
    """A MySQL target whose ALTER TABLE waits out the lock wait (1205)."""

    def __init__(self) -> None:
        super().__init__(True)
        self.statements: list[str] = []

    def fetchone(self, sql: str, params: Any = None) -> Any:
        return (50,) if "lock_wait_timeout" in sql else super().fetchone(sql, params)

    def execute(self, sql: str, params: Any = None) -> None:
        self.statements.append(sql)
        if sql.startswith("ALTER TABLE"):
            error = Exception("Lock wait timeout exceeded")
            error.errno = 1205  # type: ignore[attr-defined]
            raise error


def test_a_sequence_that_waited_out_the_lock_is_a_step_to_run_again() -> None:
    from dsql_fallback_replicator.target.sequences import Generator

    generator = Generator("app.orders", "id", "auto_increment", None, 9, 10, 20)
    db = _Locked()
    [action] = sequences.apply(db, [generator], lock_wait=True)  # type: ignore[arg-type]
    assert not action["ok"] and action["error"] == ("waited 10s for a transaction on app.orders: run the rollback "
                                                    "again when the table is quiet")
    assert db.statements[0] == "SET SESSION lock_wait_timeout = 10" and db.statements[-1].endswith("= 50")
    db = _Locked()
    [action] = sequences.apply(db, [generator])  # type: ignore[arg-type]
    assert action["error"] == "Lock wait timeout exceeded" and "lock_wait_timeout" not in " ".join(db.statements)
