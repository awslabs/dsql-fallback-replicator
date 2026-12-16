# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The dead-letter purge record (``meta/dlq_purge``; the CLI benchmark of 2026-12-09, rank 5,
batch B's D16).

A purge of pending dead letters records, per DSQL table, when, by whom, how many and the DSQL
times of the changes it deleted; ``"*"`` when a letter's table does not map back or no catalog is
stored. Counts add up. It is written in the DELETE's transaction: a record that cannot be written
deletes nothing. A replayed letter records nothing. The SQL runs on SQLite here (PostgreSQL's,
``FOR UPDATE`` aside) and on PostgreSQL and MySQL in tests/integration/test_dlq_purge_record.py.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import admin_dlq
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import dlq_purge
from dsql_fallback_replicator.meta.dlq_purge import EVERY, Purge

from .test_admin_prompts import PurgeDb, pipe, purge, terminal
from .test_snapshot_progress import NOW, SqliteDb

NAMES = admin_dlq.Names({"shop.orders": "app.orders", "shop.items": "app.items"},
                        {"shop.orders": ("id",), "shop.items": ("id",)})


class Db(SqliteDb):
    """SqliteDb without ``FOR UPDATE``, which SQLite lacks (its writes are serialised anyway)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        # PostgreSQL's statement clock, which the purge reads after its row lock.
        self.conn.create_function("clock_timestamp", 0, lambda: self.clock.isoformat())

    def fetchone(self, sql: str, params: Sequence[Any] = ()) -> Any:
        return super().fetchone(sql.replace(" FOR UPDATE", ""), params)


@pytest.fixture(autouse=True)
def _quiet(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(activity, "note", lambda text: None)
    monkeypatch.setenv("DFR_BY", "alice")
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)


def test_a_record_per_dsql_table_and_every_table_for_one_that_does_not_map() -> None:
    db = Db()
    written = dlq_purge.record(db, [("shop.orders", 30), ("shop.orders", 10), ("shop.items", None), (None, 5),
                                    ("other.table", 7)], NAMES.dsql, by="alice")
    db.commit()
    assert written == {"app.orders": Purge("app.orders", NOW, "alice", 2, 10, 30),
                       "app.items": Purge("app.items", NOW, "alice", 1, None, None),
                       EVERY: Purge(EVERY, NOW, "alice", 2, 5, 7)}
    assert dlq_purge.read(db) == written
    assert dlq_purge.latest(written) is not None


def test_counts_add_up_and_the_latest_purge_is_named() -> None:
    db = Db()
    dlq_purge.record(db, [("shop.orders", 30)], NAMES.dsql, by="alice")
    db.commit()
    db.clock = NOW + timedelta(minutes=5)
    dlq_purge.record(db, [("shop.orders", 20), ("shop.orders", 40)], NAMES.dsql, by="bob")
    db.commit()
    assert dlq_purge.read(db) == {"app.orders": Purge("app.orders", NOW + timedelta(minutes=5), "bob", 3, 20, 40)}


def test_the_purge_time_is_read_after_the_lock_and_never_moves_back() -> None:
    """PostgreSQL's purge time is ``clock_timestamp()`` (the statement's, after the row lock), not
    ``now()`` (the transaction's start). A purge whose clock reads earlier than the entry it adds
    to (a transaction that began before the other's purge) keeps the later time, with its own by
    and count: the table's purge moves forward only."""
    db = Db()
    dlq_purge.record(db, [("shop.orders", 30)], NAMES.dsql, by="alice")
    db.commit()
    asked = []
    fetch = db.fetchone

    def seen(sql: str, params: Sequence[Any] = ()) -> Any:
        asked.append(sql)
        return fetch(sql, params)

    db.fetchone = seen  # type: ignore[method-assign]
    db.clock = NOW - timedelta(seconds=3)
    dlq_purge.record(db, [("shop.orders", 20)], NAMES.dsql, by="bob")
    db.commit()
    assert "SELECT clock_timestamp()" in asked and not any("now()" in sql for sql in asked)
    assert dlq_purge.read(db) == {"app.orders": Purge("app.orders", NOW, "bob", 2, 20, 30)}


def test_no_letter_records_nothing_and_an_unreadable_record_reads_as_none() -> None:
    db = Db()
    assert dlq_purge.record(db, [], NAMES.dsql, by="alice") == {}
    assert db.fetchone("SELECT value_json FROM _dfr_meta.status_cache") is None
    db.execute("INSERT INTO _dfr_meta.status_cache VALUES ('dlq_purges', %s, now())",
               (json.dumps({"app.orders": {"at": "not a time", "count": 1}, "app.items": "x"}),))
    assert dlq_purge.read(db) == {}


def test_without_catalogs_the_purge_counts_for_every_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """PurgeDb has no stored catalog: each pending letter is recorded under "*", and the result
    says every table reads as not verified."""
    db = PurgeDb([(3, "replayed"), (8, "pending", "shop.orders", 11), (9, "pending", "shop.orders", 12)])
    code, text = purge(monkeypatch, db, terminal(""), yes=True, purge_all=True)
    assert code == ExitCode.OK and db.deleted == [3, 8, 9]
    assert db.committed is not None
    record = json.loads(db.committed[1]["dlq_purges"])
    assert list(record) == [EVERY] and record[EVERY]["count"] == 2
    assert (record[EVERY]["by"], record[EVERY]["first_ts_ns"], record[EVERY]["last_ts_ns"]) == ("alice", 11, 12)
    assert " ".join(text.split()) == ("deleted 3 dead letters: 2 pending (changes the target never got; a rollback "
                                      "misses them) · 1 replayed; every table reads as not verified until it is "
                                      "verified again or reloaded")


def test_with_catalogs_the_purge_names_the_dsql_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(admin_dlq, "table_names", lambda cfg, db: NAMES)
    db = PurgeDb([(8, "pending", "shop.orders", 11), (9, "pending", "shop.items", 12)])
    code, preview = purge(monkeypatch, db, pipe(), ids=[8, 9])
    assert code == 2 and db.deleted == [] and db.committed is None
    assert ("after the purge, a rollback reads app.items, app.orders as not verified until they are verified "
            "again or reloaded" in " ".join(preview.split()))
    code, text = purge(monkeypatch, db, terminal("purge\n"), ids=[8, 9])
    assert code == ExitCode.OK and db.deleted == [8, 9]
    assert db.committed is not None and sorted(json.loads(db.committed[1]["dlq_purges"])) == ["app.items",
                                                                                                "app.orders"]
    assert " ".join(text.split()).endswith(
        "Type purge to delete them: deleted 2 dead letters: 2 pending (changes the target never got; a rollback "
        "misses them) · 0 replayed; app.items, app.orders read as not verified until they are verified again or "
        "reloaded")
    one = PurgeDb([(8, "pending", "shop.orders", 11)])
    _, text = purge(monkeypatch, one, terminal(""), yes=True, ids=[8])
    assert "app.orders reads as not verified until it is verified again or reloaded" in " ".join(text.split())


def test_a_record_that_cannot_be_written_deletes_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """The record and the DELETE are one transaction: the record's failure ends the command before
    its commit, and the connection closed without one deletes nothing."""
    db = PurgeDb([(8, "pending", "shop.orders", 11)], fail_record=True)
    with pytest.raises(RuntimeError):
        purge(monkeypatch, db, terminal(""), yes=True, purge_all=True)
    assert db.committed is None


def test_a_replayed_purge_records_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    db = PurgeDb([(3, "replayed"), (4, "replayed")], fail_record=True)       # a record's write would fail
    code, text = purge(monkeypatch, db, terminal(""), yes=True, replayed=True)
    assert code == ExitCode.OK and db.committed is not None and db.committed[1] == {}
    assert text == "deleted 2 dead letters: 2 replayed, none pending\n"


def test_a_pending_letter_replayed_before_the_delete_is_not_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    """What the purge records is what its locked read finds: a letter shown pending and replayed
    before the word was typed is a replayed one."""
    db = PurgeDb([(8, "pending", "shop.orders", 11)])
    stdin, out = terminal("purge\n")
    original = stdin.readline

    def replayed_meanwhile() -> str:
        db.rows = [(8, "replayed", "shop.orders", 11)]
        db._before = (list(db.rows), dict(db.cache))
        return original()

    stdin.readline = replayed_meanwhile  # type: ignore[method-assign]
    code, text = purge(monkeypatch, db, (stdin, out), purge_all=True)
    assert code == ExitCode.OK and db.committed is not None and db.committed[1] == {}
    assert text.endswith("deleted 1 dead letter: 1 replayed, none pending\n")


def test_a_purge_with_names_that_cannot_be_read_counts_for_every_table(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(cfg: Any, db: Any) -> Any:
        raise ValueError("a catalog that does not map")

    monkeypatch.setattr(admin_dlq, "table_names", broken)
    db = PurgeDb([(8, "pending", "shop.orders", 11)])
    purge(monkeypatch, db, terminal(""), yes=True, purge_all=True)
    assert db.committed is not None and list(json.loads(db.committed[1]["dlq_purges"])) == [EVERY]


def test_the_purge_reads_its_names_before_its_transaction(monkeypatch: pytest.MonkeyPatch) -> None:
    """table_names ends its read with a rollback: read after the FOR UPDATE select, it would let
    the locks go. Its read comes first."""
    order: list[str] = []
    db = PurgeDb([(8, "pending", "shop.orders", 11)])
    fetchall = db.fetchall

    def tracked(sql: str, params: Any = ()) -> Any:
        order.append("locked" if "FOR UPDATE" in sql else "read")
        return fetchall(sql, params)

    def names(cfg: Any, db: Any) -> Any:
        order.append("names")
        return NAMES

    db.fetchall = tracked  # type: ignore[method-assign]
    monkeypatch.setattr(admin_dlq, "table_names", names)
    services = SimpleNamespace(open_target=lambda cfg, admin=False: db)
    monkeypatch.setattr(admin_dlq.schema, "require_current", lambda db: None)
    from .test_frozen_target import config

    admin_dlq.run_purge(config(), services, ids=[], purge_all=True, replayed=False,  # type: ignore[arg-type]
                        yes=True, out=pipe()[1])
    assert order == ["names", "locked"]
