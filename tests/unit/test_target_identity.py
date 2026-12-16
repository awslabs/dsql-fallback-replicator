# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The target's identity: what the server says it is, the record of the first init, the
comparison with it, and the first init's check that target.host reaches the clone."""

from __future__ import annotations

import copy
import json
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, Union

import pytest

from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.target import identity
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL
from dsql_fallback_replicator.target.identity import (IDENTITY_KEY, IdentityCheck, IdentityRecord,
                                                       ServerIdentity, compare, first_init_check)

from .conftest import _MINIMAL

UP = datetime(2026, 12, 1, 5, 7, 12, tzinfo=timezone.utc)
CLONE_HOST = "app-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
ORIGINAL_HOST = "app.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"

Answer = Union[list[tuple[Any, ...]], BaseException]


class QueryDb:
    """Answers each identity query from ``answers``; a query it does not know fails as an unknown
    function would. Counts the rollbacks after each one."""

    def __init__(self, dialect: Any, answers: dict[str, Answer], *, rollback_fails: bool = False) -> None:
        self.dialect = dialect
        self.answers = answers
        self.asked: list[str] = []
        self.rollbacks = 0
        self.rollback_fails = rollback_fails
        self.status: dict[str, str] = {}
        self.commits = 0

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        if "status_cache" in sql:
            value = self.status.get(params[0])
            return [(value,)] if value is not None else []
        self.asked.append(sql)
        answer = self.answers.get(sql, RuntimeError(f"function does not exist: {sql}"))
        if isinstance(answer, BaseException):
            raise answer
        return answer

    def fetchone(self, sql: str, params: Any = ()) -> Optional[tuple[Any, ...]]:
        rows = self.fetchall(sql, params)
        return rows[0] if rows else None

    def execute(self, sql: str, params: Any = ()) -> int:
        assert sql.startswith("INSERT") and "status_cache" in sql, sql
        self.status[params[0]] = params[1]
        return 1

    def rollback(self) -> None:
        self.rollbacks += 1
        if self.rollback_fails:
            raise ConnectionError("server closed the connection")

    def commit(self) -> None:
        self.commits += 1


PG_INSTANCE = "SELECT aurora_db_instance_identifier()"
PG_MEMBERS = "SELECT server_id FROM aurora_replica_status()"
PG_STARTED = "SELECT pg_postmaster_start_time()"
MY_INSTANCE = "SELECT @@aurora_server_id"
MY_MEMBERS = "SELECT server_id FROM information_schema.replica_host_status"
MY_UPTIME = "SHOW GLOBAL STATUS LIKE 'Uptime'"


def config(host: str = CLONE_HOST, **target: Any) -> ReplicatorConfig:
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(host=host, **target)
    return ReplicatorConfig.model_validate(data)


def aurora(instance: Optional[str], *members: str) -> ServerIdentity:
    return ServerIdentity(instance=instance, members=tuple(members), started_at=UP)


NOT_AURORA = ServerIdentity(instance=None, members=(), started_at=UP)


def record(server: ServerIdentity, host: str = CLONE_HOST, port: int = 5432,
           database: Optional[str] = "postgres") -> IdentityRecord:
    return IdentityRecord(host=host, port=port, database=database, server=server, recorded_at=UP)


# --------------------------------------------------------------------------- reading the server


def test_aurora_postgresql_names_its_writer_and_members() -> None:
    db = QueryDb(POSTGRESQL, {PG_INSTANCE: [("app-fallback-1",)],
                              PG_MEMBERS: [("app-fallback-2",), ("app-fallback-1",), ("app-fallback-1",)],
                              PG_STARTED: [(datetime(2026, 12, 1, 14, 7, 12, tzinfo=timezone(timedelta(hours=9))),)]})
    server = identity.read_server(db)  # type: ignore[arg-type]
    assert server == ServerIdentity("app-fallback-1", ("app-fallback-1", "app-fallback-2"), UP)
    assert db.asked == [PG_INSTANCE, PG_MEMBERS, PG_STARTED] and db.rollbacks == 3


def test_aurora_mysql_names_its_writer_and_members() -> None:
    db = QueryDb(MYSQL, {MY_INSTANCE: [("app-fallback-1",)], MY_MEMBERS: [("app-fallback-1",)],
                         MY_UPTIME: [("Uptime", "3600")]})
    server = identity.read_server(db)  # type: ignore[arg-type]
    assert server.instance == "app-fallback-1" and server.members == ("app-fallback-1",)
    expected = datetime.now(timezone.utc) - timedelta(hours=1)
    assert server.started_at is not None and abs(server.started_at - expected) < timedelta(seconds=5)
    assert db.asked == [MY_INSTANCE, MY_MEMBERS, MY_UPTIME] and db.rollbacks == 3


@pytest.mark.parametrize("dialect", [POSTGRESQL, MYSQL])
def test_a_server_that_answers_nothing_has_no_identity(dialect: Any) -> None:
    """Each query raising (not Aurora, or not allowed): None and (), and the transaction usable."""
    db = QueryDb(dialect, {})
    assert identity.read_server(db) == ServerIdentity(None, (), None)  # type: ignore[arg-type]
    assert len(db.asked) == 3 and db.rollbacks == 3


@pytest.mark.parametrize(("dialect", "failing"), [(POSTGRESQL, PG_INSTANCE), (POSTGRESQL, PG_MEMBERS),
                                                  (POSTGRESQL, PG_STARTED), (MYSQL, MY_INSTANCE),
                                                  (MYSQL, MY_MEMBERS), (MYSQL, MY_UPTIME)])
def test_each_query_fails_on_its_own(dialect: Any, failing: str) -> None:
    answers: dict[str, Answer] = {
        PG_INSTANCE: [("w",)], PG_MEMBERS: [("w",), ("r",)], PG_STARTED: [(UP,)],
        MY_INSTANCE: [("w",)], MY_MEMBERS: [("w",), ("r",)], MY_UPTIME: [("Uptime", "60")]}
    answers[failing] = PermissionError("permission denied")
    server = identity.read_server(QueryDb(dialect, answers))  # type: ignore[arg-type]
    assert (server.instance is None) is (failing in (PG_INSTANCE, MY_INSTANCE))
    assert (server.members == ()) is (failing in (PG_MEMBERS, MY_MEMBERS))
    assert (server.started_at is None) is (failing in (PG_STARTED, MY_UPTIME))


@pytest.mark.parametrize("answer", [[], [(None,)], [("",)], [("  ",)]])
def test_an_empty_answer_is_no_writer(answer: list[tuple[Any, ...]]) -> None:
    db = QueryDb(MYSQL, {MY_INSTANCE: answer, MY_MEMBERS: [], MY_UPTIME: [("Uptime", "x")]})
    assert identity.read_server(db) == ServerIdentity(None, (), None)  # type: ignore[arg-type]


def test_a_lost_connection_is_not_taken_for_a_missing_function() -> None:
    lost = ConnectionError("lost connection to the server during query")
    db = QueryDb(POSTGRESQL, {PG_INSTANCE: lost}, rollback_fails=True)
    with pytest.raises(ConnectionError) as raised:
        identity.read_server(db)  # type: ignore[arg-type]
    assert raised.value is lost


# --------------------------------------------------------------------------- the record


def test_the_identity_is_saved_and_loaded() -> None:
    db = QueryDb(POSTGRESQL, {})
    assert identity.load(db) is None  # type: ignore[arg-type]
    server = aurora("app-fallback-1", "app-fallback-1", "app-fallback-2")
    saved = identity.save(db, config(port=5433, database="app"), server)  # type: ignore[arg-type]
    assert db.commits == 1
    assert (saved.host, saved.port, saved.database, saved.server) == (CLONE_HOST, 5433, "app", server)
    assert identity.load(db) == saved  # type: ignore[arg-type]
    stored = json.loads(db.status[IDENTITY_KEY])
    assert stored["server"] == {"instance": "app-fallback-1", "members": ["app-fallback-1", "app-fallback-2"],
                                "started_at": UP.isoformat()}
    # The default port is the engine's.
    assert identity.save(db, config(), NOT_AURORA).port == 5432  # type: ignore[arg-type]
    assert identity.save(db, config(engine="aurora-mysql"), NOT_AURORA).port == 3306  # type: ignore[arg-type]


@pytest.mark.parametrize("stored", [{}, {"host": "h"}, {"host": "h", "port": "x"}, {"host": "h", "port": 1,
                                                                                    "server": "w"},
                                    {"host": "h", "port": 1, "server": {"members": "app-fallback-1"}}])
def test_an_unreadable_record_is_none(stored: dict[str, Any]) -> None:
    db = QueryDb(POSTGRESQL, {})
    db.status[IDENTITY_KEY] = json.dumps(stored)
    assert identity.load(db) is None  # type: ignore[arg-type]


def test_a_record_without_a_server_is_one_of_a_server_that_is_not_aurora() -> None:
    db = QueryDb(MYSQL, {})
    db.status[IDENTITY_KEY] = json.dumps({"host": "h", "port": 3306, "database": None})
    loaded = identity.load(db)  # type: ignore[arg-type]
    assert loaded is not None and loaded.server == ServerIdentity(None, (), None) and loaded.database is None


# --------------------------------------------------------------------------- compare


def judged(recorded: Optional[IdentityRecord], now: ServerIdentity, host: str = CLONE_HOST, port: int = 5432,
           database: Optional[str] = "postgres") -> tuple[str, str, str]:
    check = compare(recorded, now, host=host, port=port, database=database)
    return check.state, check.mark, check.code


@pytest.mark.parametrize(("recorded", "now", "expected"), [
    # Nothing recorded yet.
    (None, aurora("app-fallback-1", "app-fallback-1"), ("unrecorded", "info", "target_unrecorded")),
    # Both member lists known: an instance in common is the cluster, none is another one.
    (record(aurora("app-fallback-1", "app-fallback-1")), aurora("app-fallback-1", "app-fallback-1"),
     ("same", "ok", "target_same")),
    (record(aurora("app-fallback-1", "app-fallback-1", "app-fallback-2")),
     aurora("app-fallback-2", "app-fallback-2", "app-fallback-3"), ("same", "ok", "target_same")),   # a failover
    (record(aurora("app-fallback-1", "app-fallback-1")), aurora("app-1", "app-1", "app-2"),
     ("other", "fail", "target_changed")),
    # One list unknown: the writers decide.
    (record(aurora("app-fallback-1")), aurora("app-fallback-2", "app-fallback-1", "app-fallback-2"),
     ("same", "ok", "target_same")),                                     # the recorded writer is a member
    (record(aurora("app-fallback-1", "app-fallback-1", "app-fallback-2")), aurora("app-fallback-2"),
     ("same", "ok", "target_same")),                                     # the current writer was a member
    (record(aurora("app-fallback-1")), aurora("app-fallback-1"), ("same", "ok", "target_same")),
    (record(aurora("app-fallback-1")), aurora("app-fallback-2"), ("unknown", "warn", "target_unsure")),
    (record(aurora("app-fallback-1", "app-fallback-1")), aurora("app-1"), ("unknown", "warn", "target_unsure")),
    (record(aurora("app-fallback-1", "app-fallback-1")), NOT_AURORA, ("unknown", "warn", "target_unsure")),
    (record(aurora(None, "app-fallback-1")), aurora(None, "app-fallback-1"), ("same", "ok", "target_same")),
    # Recorded from a server that is not Aurora: the address decides.
    (record(NOT_AURORA), NOT_AURORA, ("same", "ok", "target_same")),
    (record(NOT_AURORA, host=CLONE_HOST.upper()), NOT_AURORA, ("same", "ok", "target_same")),
    (record(NOT_AURORA), aurora("app-fallback-1", "app-fallback-1"), ("same", "ok", "target_same")),
    (record(NOT_AURORA, host="localhost"), NOT_AURORA, ("unknown", "warn", "target_unsure")),
    (record(NOT_AURORA, port=5433), NOT_AURORA, ("unknown", "warn", "target_unsure")),
    (record(NOT_AURORA, database="other"), NOT_AURORA, ("unknown", "warn", "target_unsure")),
])
def test_compare(recorded: Optional[IdentityRecord], now: ServerIdentity, expected: tuple[str, str, str]) -> None:
    assert judged(recorded, now) == expected


def test_compare_says_what_was_recorded_and_what_answers_now() -> None:
    other = compare(record(aurora("app-fallback-1", "app-fallback-1")), aurora("app-1", "app-1", "app-2"),
                    host=CLONE_HOST, port=5432, database="postgres")
    assert other == IdentityCheck("other", "fail", "target_changed", "not the cluster the first init recorded: "
                                  "recorded app-fallback (app-fallback-1), now app-1, app-2")
    unsure = compare(record(aurora("app-fallback-1")), NOT_AURORA, host=CLONE_HOST, port=5432, database="postgres")
    assert unsure.text == ("cannot tell whether this is the cluster the first init recorded: recorded app-fallback "
                           "(app-fallback-1), now no instance named")
    same = compare(record(aurora("app-fallback-1", "app-fallback-1")), aurora("app-fallback-2", "app-fallback-1"),
                   host=CLONE_HOST, port=5432, database="postgres")
    assert same.text == "the cluster the first init recorded (writer app-fallback-2)"
    local = compare(record(NOT_AURORA, host="127.0.0.1", port=55432), NOT_AURORA, host="localhost", port=55432,
                    database="postgres")
    assert local.text == ("not the address the first init recorded: recorded 127.0.0.1:55432/postgres, now "
                          "localhost:55432/postgres; the server does not say which cluster it is")
    assert compare(None, NOT_AURORA, host="h", port=1, database=None).text == (
        "the cluster is not recorded yet: the first init that passes records it")


def test_the_local_databases_judge_by_address() -> None:
    """The integration databases are not Aurora: the same configuration gives no look."""
    cfg = config(host="127.0.0.1", port=55432, database="postgres")
    saved = identity.save(QueryDb(POSTGRESQL, {}), cfg, NOT_AURORA)  # type: ignore[arg-type]
    check = compare(saved, ServerIdentity(None, (), None), host=cfg.target.host, port=cfg.target.effective_port,
                    database=cfg.target.database)
    assert check.mark == "ok" and check.state == "same"


# --------------------------------------------------------------------------- the first init


@pytest.mark.parametrize(("writer", "expected"), [
    ("app-fallback-1", ("clone", "ok", "target_clone")),
    ("App-Fallback-1", ("clone", "ok", "target_clone")),
    ("app-fallback-2", ("clone", "ok", "target_clone")),               # a failover inside the clone
    ("app-fallback-instance-1", ("clone", "ok", "target_clone")),      # an instance added by hand
    ("app-1", ("not_clone", "fail", "target_not_clone")),              # the original's writer
    ("app-fallbackx-1", ("not_clone", "fail", "target_not_clone")),
    ("app-fallback", ("not_clone", "fail", "target_not_clone")),
])
def test_a_host_from_the_clone_drop_in_must_reach_the_clone(writer: str, expected: tuple[str, str, str]) -> None:
    check = first_init_check(config(), aurora(writer), host_from_clone=True)
    assert check is not None and (check.state, check.mark, check.code) == expected


def test_the_first_init_texts() -> None:
    clone = first_init_check(config(clone_of="app"), aurora("app-fallback-1"), host_from_clone=True)
    assert clone is not None and clone.text == "writer app-fallback-1 (made by dfr setup clone) · clone of app"
    plain = first_init_check(config(), aurora("app-fallback-1"), host_from_clone=True)
    assert plain is not None and plain.text == "writer app-fallback-1 (made by dfr setup clone)"
    other = first_init_check(config(), aurora("app-1"), host_from_clone=True)
    assert other is not None and other.text == ("the writer instance app-1 is not an instance of the clone dfr setup "
                                                "clone made (app-fallback-1): target.host does not reach the clone")
    manual = first_init_check(config(), aurora("app-fallback-1"), host_from_clone=False)
    assert manual == IdentityCheck("manual", "warn", "target_manual",
                                   "target.host was not written by dfr setup clone: check that it is the clone made "
                                   "at the cut over (writer app-fallback-1, up since 2026-12-01 05:07 UTC)")
    unknown_start = first_init_check(config(), ServerIdentity("app-1", (), None), host_from_clone=False)
    assert unknown_start is not None and unknown_start.text.endswith("(writer app-1)")


@pytest.mark.parametrize("host_from_clone", [True, False])
def test_a_server_that_is_not_aurora_gets_no_first_init_check(host_from_clone: bool) -> None:
    assert first_init_check(config(), NOT_AURORA, host_from_clone=host_from_clone) is None
    # Members without a writer name say nothing about the writer either.
    assert first_init_check(config(), aurora(None, "app-fallback-1"), host_from_clone=host_from_clone) is None


def test_the_original_named_by_hand_is_a_look_not_a_block() -> None:
    """Typed by hand, the host is the operator's: init asks for a look, and the original itself is
    refused by the configuration (clone_of) before any of this."""
    check = first_init_check(config(host=ORIGINAL_HOST), aurora("app-1"), host_from_clone=False)
    assert check is not None and check.mark == "warn"
