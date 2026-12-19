# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A DSQL connection replaces itself before DSQL's one-hour limit (DsqlDb); a connection DSQL
refuses says what to check, its next: on one line."""

from __future__ import annotations

import sys
import types
from typing import Any

import psycopg
import pytest

from dsql_fallback_replicator.source import dsql_conn, dsql_rows
from dsql_fallback_replicator.source.dsql_conn import DsqlDb
from dsql_fallback_replicator.target.db import TargetDb

IDLE, INTRANS = psycopg.pq.TransactionStatus.IDLE, psycopg.pq.TransactionStatus.INTRANS


class _Info:
    def __init__(self) -> None:
        self.transaction_status = IDLE


class _Raw:
    def __init__(self, n: int) -> None:
        self.n, self.info, self.closed, self.setup = n, _Info(), False, []

    def close(self) -> None:
        self.closed = True


class _Env:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, max_age: float = 100.0) -> None:
        self.now = 0.0
        self.opened: list[_Raw] = []
        self.ran: list[tuple[int, str]] = []
        env = self

        def run(db: TargetDb, sql: str, params: Any, fetch: bool) -> tuple[int, list[Any]]:
            env.ran.append((db.raw.n, sql))
            return 0, []

        monkeypatch.setattr(TargetDb, "_run", run)
        self.db = DsqlDb(self._connect, "dsql test", max_age=max_age, clock=lambda: self.now)

    def _connect(self) -> _Raw:
        raw = _Raw(len(self.opened) + 1)
        self.opened.append(raw)
        return raw


def test_an_old_idle_connection_is_replaced_before_the_next_statement(monkeypatch: pytest.MonkeyPatch) -> None:
    env = _Env(monkeypatch)
    env.db.execute("SELECT 1")
    env.now = 99.0
    env.db.execute("SELECT 2")
    env.now = 100.0
    env.db.execute("SELECT 3")
    assert env.ran == [(1, "SELECT 1"), (1, "SELECT 2"), (2, "SELECT 3")]
    assert env.opened[0].closed and not env.opened[1].closed
    assert env.db.renewals == 1
    env.now = 150.0                     # the age counts from the new connection
    env.db.execute("SELECT 4")
    assert env.ran[-1] == (2, "SELECT 4") and len(env.opened) == 2


def test_a_connection_in_a_transaction_is_kept_until_the_transaction_ends(monkeypatch: pytest.MonkeyPatch) -> None:
    env = _Env(monkeypatch)
    env.opened[0].info.transaction_status = INTRANS
    env.now = 500.0
    env.db.execute("UPDATE t SET x = 1")
    assert env.ran == [(1, "UPDATE t SET x = 1")] and env.db.renewals == 0
    env.opened[0].info.transaction_status = IDLE        # committed
    env.db.execute("SELECT 1")
    assert env.ran[-1] == (2, "SELECT 1") and env.db.renewals == 1


def test_a_broken_connection_is_not_replaced_silently(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its transaction state is unknown: the caller sees the error and opens a new one, as before."""
    env = _Env(monkeypatch)
    env.opened[0].info.transaction_status = psycopg.pq.TransactionStatus.UNKNOWN
    env.now = 500.0
    env.db.execute("SELECT 1")
    assert env.ran == [(1, "SELECT 1")] and len(env.opened) == 1


def test_the_loaders_are_installed_on_every_new_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    installed: list[int] = []
    monkeypatch.setattr(dsql_rows, "_register_loaders", lambda raw: installed.append(raw.n))
    env = _Env(monkeypatch)
    dsql_rows.install_loaders(env.db)
    assert installed == [1]
    env.now = 100.0
    env.db.execute("SELECT 1")
    env.now = 200.0
    env.db.fetchall("SELECT 2")
    assert installed == [1, 2, 3]


def test_install_loaders_still_takes_a_plain_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    installed: list[Any] = []
    monkeypatch.setattr(dsql_rows, "_register_loaders", installed.append)
    raw = _Raw(7)
    dsql_rows.install_loaders(raw)
    dsql_rows.install_loaders(TargetDb(raw, dsql_conn.POSTGRESQL, "plain"))
    assert installed == [raw, raw]


def test_open_dsql_renews_well_inside_dsqls_one_hour() -> None:
    assert 30 * 60 <= dsql_conn.MAX_CONNECTION_AGE_SECONDS <= 55 * 60


def test_dsql_refusing_the_connection_says_what_to_check_on_one_line(minimal: dict[str, Any],
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """next:'s label fits one line with its [admin shell] tag (the 2026-12-18 skeleton); what to
    check on the path and the permission the preparation writes are the why's last line, by role."""
    from dsql_fallback_replicator.cli.output import format_error
    from dsql_fallback_replicator.config.model import ReplicatorConfig
    from dsql_fallback_replicator.errors import ReplicatorError

    def refuse(**kwargs: Any) -> Any:
        raise psycopg.OperationalError("connection timeout expired")

    monkeypatch.setitem(sys.modules, "aurora_dsql_psycopg", types.SimpleNamespace(connect=refuse))
    for role, permission in (("admin", "dsql:DbConnectAdmin"), ("dfr_replicator", "dsql:DbConnect,")):
        minimal["source"]["database_role"] = role
        with pytest.raises(ReplicatorError) as caught:
            dsql_conn._connect(ReplicatorConfig.model_validate(minimal))
        err = caught.value
        assert err.action == dsql_conn.CONNECT_ACTION and [c.text for c in err.commands] == [
            "cd ~/dfr-setup && ./dfr-run prepare"]
        assert (err.why or "").splitlines() == ["connection timeout expired", dsql_conn.connect_why(role)]
        screen = format_error(err).splitlines()
        assert screen[-3:] == ["", "next: [admin shell] check the path to DSQL, or run the preparation again:",
                               "    cd ~/dfr-setup && ./dfr-run prepare"]
        assert "why:" not in "\n".join(screen) and max(map(len, screen)) <= 76
        assert "(it shows what it creates" not in format_error(err, verbose=True)
        assert permission in " ".join(format_error(err, verbose=True).split())
