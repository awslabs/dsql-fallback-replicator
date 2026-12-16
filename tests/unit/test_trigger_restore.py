# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""rollback --apply re-creates saved MySQL triggers. Values are bound only under the session's own
sql_mode: the connector escapes them on the client for the mode it knows, and a trigger's saved
mode may be NO_BACKSLASH_ESCAPES (security review before publication)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.target import triggers
from dsql_fallback_replicator.target.dialect import MYSQL

SESSION_MODE = "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION"


class _Db:
    dialect = MYSQL

    def __init__(self) -> None:
        self.mode = SESSION_MODE
        self.bound_under: list[tuple[str, str]] = []      # (statement, sql_mode) of every statement with values

    def fetchone(self, sql: str, params: Any = ()) -> Optional[tuple[Any, ...]]:
        if "CURRENT_USER()" in sql:
            return ("dfr_admin@%", self.mode)
        return None                                         # no trigger with that name exists yet

    def execute(self, sql: str, params: Any = ()) -> int:
        if params and not sql.startswith("SET SESSION sql_mode"):
            self.bound_under.append((sql.split()[0], self.mode))
        if sql.startswith("SET SESSION sql_mode"):
            self.mode = params[0]
        return 1

    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        pass


def _saved(mode: str, name: str = "app.trg_orders") -> triggers.SavedTrigger:
    return triggers.SavedTrigger(name, "app.orders", "CREATE DEFINER=`app`@`%` TRIGGER trg_orders BEFORE INSERT ON "
                                 "orders FOR EACH ROW SET NEW.n = 1", mode, datetime.now(timezone.utc), None)


def test_values_are_bound_only_in_the_sessions_own_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    db = _Db()
    monkeypatch.setattr(triggers, "saved", lambda db, pending_only=False: [
        _saved("NO_BACKSLASH_ESCAPES,STRICT_TRANS_TABLES", name="app.x' OR 1=1 -- ")])
    actions = triggers.restore(db)  # type: ignore[arg-type]
    assert [a.restored for a in actions] == [True]
    assert db.bound_under == [("UPDATE", SESSION_MODE)]
    assert db.mode == SESSION_MODE


def test_a_saved_mode_that_is_not_a_list_of_names_is_not_applied(monkeypatch: pytest.MonkeyPatch) -> None:
    db = _Db()
    monkeypatch.setattr(triggers, "saved", lambda db, pending_only=False: [_saved("ANSI'; DROP TABLE t; --")])
    actions = triggers.restore(db)  # type: ignore[arg-type]
    assert [a.restored for a in actions] == [False] and "not a list of mode names" in (actions[0].error or "")
    assert db.mode == SESSION_MODE


# ----------------------------------------------------------------------------- keep_definer (batch F)
#
# On a database dfr did not make (target.existing; the no-clone spec's NC-45, NC-39): each saved
# trigger is created again as its own definer, its statement run as saved, in its firing order,
# under the lock wait. One that cannot be (1227 without the privilege to name another definer,
# 1205 when the wait ran out) stays saved and pending: never created as the restoring account.


class _Error(Exception):
    def __init__(self, errno: int, text: str) -> None:
        super().__init__(text)
        self.errno = errno


class _OwnersDb(_Db):
    """A MySQL target where ``fails`` maps a trigger's name to the error its CREATE raises, and
    ``there`` to the SHOW CREATE TRIGGER statement of one on the table already."""

    def __init__(self, fails: Optional[dict[str, _Error]] = None, there: Optional[dict[str, str]] = None) -> None:
        super().__init__()
        self.fails = fails or {}
        self.there = there or {}
        self.created: list[str] = []
        self.restored: list[str] = []
        self.waits: list[str] = []          # the lock_wait_timeout set, in order
        self.schema = ""

    def fetchone(self, sql: str, params: Any = ()) -> Optional[tuple[Any, ...]]:
        if "lock_wait_timeout" in sql:
            return (50,)
        if "information_schema.triggers" in sql:
            return (1,) if params[1] in self.there else None
        if sql.startswith("SHOW CREATE TRIGGER"):
            name = sql.rsplit("`.`", 1)[1].rstrip("`")
            return (name, SESSION_MODE, self.there[name])
        return super().fetchone(sql, params)

    def execute(self, sql: str, params: Any = ()) -> int:
        if sql.startswith("SET SESSION lock_wait_timeout"):
            self.waits.append(sql.rsplit(" ", 1)[1])
        elif sql.startswith("CREATE"):
            name = sql.split(" TRIGGER ", 1)[1].split()[0]
            if name in self.fails:
                raise self.fails[name]
            self.created.append(sql)
        elif sql.startswith("UPDATE"):
            self.restored.append(params[1])
        return super().execute(sql, params)


def _definer(name: str, table: str = "orders", *, timing: Optional[str] = "BEFORE", event: Optional[str] = "INSERT",
             order: Optional[int] = 1, definer: str = "`app`@`%`") -> triggers.SavedTrigger:
    statement = (f"CREATE DEFINER={definer} TRIGGER {name} {timing or 'BEFORE'} {event or 'INSERT'} ON {table} "
                 "FOR EACH ROW SET NEW.n = 1")
    return triggers.SavedTrigger(f"app.{name}", f"app.{table}", statement, SESSION_MODE, datetime.now(timezone.utc),
                                 None, timing, event, order)


def test_keep_definer_runs_the_saved_statement_with_its_definer_under_the_lock_wait(
        monkeypatch: pytest.MonkeyPatch) -> None:
    db = _OwnersDb()
    monkeypatch.setattr(triggers, "saved", lambda db, pending_only=False: [_definer("t1")])
    monkeypatch.setattr(triggers, "without_definer", lambda statement: pytest.fail("never without its definer"))
    actions = triggers.restore(db, keep_definer=True)  # type: ignore[arg-type]
    assert [(a.restored, a.definer_before, a.definer_after, a.taken) for a in actions] == [
        (True, "`app`@`%`", "`app`@`%`", False)]
    assert db.created == [_definer("t1").statement] and db.restored == ["app.t1"]
    assert db.waits == [str(triggers.LOCK_WAIT_SECONDS), "50"]           # the wait, then the session's again
    assert db.mode == SESSION_MODE and not actions[0].definer_changed


def test_a_trigger_that_cannot_be_created_as_its_definer_stays_pending_with_its_statement(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """1227 (no SUPER or SET_USER_ID to name another definer): left saved and pending, its
    statement in the action for the owner; never created again as the restoring account."""
    denied = _Error(1227, "Access denied; you need (at least one of) the SUPER or SET_USER_ID privilege(s)")
    db = _OwnersDb(fails={"t2": denied})
    monkeypatch.setattr(triggers, "saved", lambda db, pending_only=False: [_definer("t1"), _definer("t2", order=2)])
    actions = triggers.restore(db, keep_definer=True)  # type: ignore[arg-type]
    assert [(a.trigger, a.restored) for a in actions] == [("app.t1", True), ("app.t2", False)]
    left = actions[1]
    assert left.statement == _definer("t2", order=2).statement and "SET_USER_ID" in (left.error or "")
    assert not left.lock_wait and left.as_json()["restored"] is False and "lock_wait" not in left.as_json()
    assert db.restored == ["app.t1"] and len(db.created) == 1
    assert all("DEFINER=`app`@`%`" in sql for sql in db.created)


def test_keep_definer_creates_them_in_their_firing_order(monkeypatch: pytest.MonkeyPatch) -> None:
    """Per table, BEFORE ahead of AFTER, then by event, each group in ascending action order:
    each goes last among its table's triggers of the same timing and event, so they fire as they
    did. An older save without the order fields keeps the name order."""
    found = [_definer("z_after", timing="AFTER", order=1), _definer("b_second", order=2),
             _definer("a_third", order=3), _definer("y_first", order=1),
             _definer("c_update", event="UPDATE", order=1), _definer("a_other", table="items", order=1)]
    assert [t.name for t in triggers.in_firing_order(found)] == [
        "app.a_other", "app.y_first", "app.b_second", "app.a_third", "app.c_update", "app.z_after"]
    older = [_definer("b", order=None), _definer("a", order=None)]
    assert [t.name for t in triggers.in_firing_order(older)] == ["app.b", "app.a"]       # saved()'s name order
    db = _OwnersDb()
    monkeypatch.setattr(triggers, "saved", lambda db, pending_only=False: found)
    triggers.restore(db, keep_definer=True)  # type: ignore[arg-type]
    assert [sql.split(" TRIGGER ", 1)[1].split()[0] for sql in db.created] == [
        "a_other", "y_first", "b_second", "a_third", "c_update", "z_after"]


def test_one_on_the_table_already_counts_as_restored_and_a_different_one_is_taken(
        monkeypatch: pytest.MonkeyPatch) -> None:
    same, other = _definer("t1"), _definer("t2")
    db = _OwnersDb(there={"t1": same.statement, "t2": other.statement.replace("NEW.n = 1", "NEW.n = 2")})
    monkeypatch.setattr(triggers, "saved", lambda db, pending_only=False: [same, other])
    actions = triggers.restore(db, keep_definer=True)  # type: ignore[arg-type]
    assert [(a.restored, a.taken) for a in actions] == [(True, False), (True, True)]
    assert db.created == [] and db.restored == ["app.t1", "app.t2"]
    assert actions[1].as_json()["taken"] is True and "taken" not in actions[0].as_json()


def test_a_lock_wait_at_the_second_of_three_leaves_it_pending_and_goes_on(monkeypatch: pytest.MonkeyPatch) -> None:
    waited = _Error(1205, "Lock wait timeout exceeded; try restarting transaction")
    db = _OwnersDb(fails={"t2": waited})
    found = [_definer("t1", order=1), _definer("t2", order=2), _definer("t3", order=3)]
    monkeypatch.setattr(triggers, "saved", lambda db, pending_only=False: found)
    actions = triggers.restore(db, keep_definer=True)  # type: ignore[arg-type]
    assert [(a.trigger, a.restored, a.lock_wait) for a in actions] == [
        ("app.t1", True, False), ("app.t2", False, True), ("app.t3", True, False)]
    assert actions[1].error == f"waited {triggers.LOCK_WAIT_SECONDS}s for a transaction on app.orders"
    assert actions[1].as_json()["lock_wait"] is True and db.restored == ["app.t1", "app.t3"]
    assert db.mode == SESSION_MODE


def test_without_keep_definer_the_restore_is_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clone mode: the DEFINER clause removed and the restoring account the definer, as before."""
    db = _OwnersDb()
    monkeypatch.setattr(triggers, "saved", lambda db, pending_only=False: [_definer("t1")])
    actions = triggers.restore(db)  # type: ignore[arg-type]
    assert [(a.restored, a.definer_after) for a in actions] == [(True, "`dfr_admin`@`%`")]
    assert db.created == [triggers.without_definer(_definer("t1").statement)] and db.waits == []
