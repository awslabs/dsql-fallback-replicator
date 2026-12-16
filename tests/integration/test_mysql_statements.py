# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""MySQL statements are sent as built, without mysql-connector's DELIMITER handling.

Since 9.x cursor.execute scans the statement for DELIMITER after the values are in it, and its
quote tracking does not know \\': a text value with a quote and the word delimiter was stored
changed ("x' delimiter // SELECT 1 //" became "x';\\nSELECT 1;\\n"), or the statement failed
with an InterfaceError without errno, classified as a lost connection and retried without end.
TargetDb now builds the statement with the connector's own converter (the bytes cursor.execute
sends) and sends it with cmd_query."""

from __future__ import annotations

import datetime as dt
import threading
import time
from decimal import Decimal

import pytest

from dsql_fallback_replicator.target.db import mysql_statement

from .apply_env import apply_env
from .conftest import DbTarget
from .test_failures import seed_users, user

pytestmark = pytest.mark.integration

DELIMITED = ["x' delimiter // SELECT 1 //", "q' delimiter ;\n", "it's a DELIMITER $$ test $$", "a'b\nDELIMITER ;;\nc;;",
             "delimiter", "' delimiter", "\\' delimiter //", "''delimiter//"]
AWKWARD = ["", "'", "''", "\\", "\\'", '"', "%s", "%%", "%%s", "\x00", "\x1a", "\n", "\r", "\t", "ñ", "日本語", "😀",
           "-- c", "/* c */", "; SELECT 1", "x" * 2000]


def _mysql_only(target: DbTarget) -> None:
    if target.engine != "aurora-mysql":
        pytest.skip("MySQL statements")


@pytest.mark.parametrize("sql_mode", ["", "NO_BACKSLASH_ESCAPES"])
def test_text_values_are_stored_as_they_are(target: DbTarget, sql_mode: str) -> None:
    _mysql_only(target)
    with apply_env(target) as env:
        db = env.db
        db.raw.sql_mode = sql_mode           # the connector's setter: it escapes for the mode it knows
        db.execute(f"CREATE TABLE {env.q('t_values')} (id INT PRIMARY KEY, v LONGTEXT)")
        values = DELIMITED + AWKWARD
        db.execute(f"INSERT INTO {env.q('t_values')} (id, v) VALUES " + ", ".join(["(%s, %s)"] * len(values)),
                   [x for i, v in enumerate(values) for x in (i, v)])
        db.commit()
        rows = db.fetchall(f"SELECT id, v FROM {env.q('t_values')} ORDER BY id")
        db.rollback()
        assert [r[1] for r in rows] == values


@pytest.mark.parametrize("sql_mode", ["", "NO_BACKSLASH_ESCAPES"])
def test_the_statement_is_the_one_the_cursor_would_send(target: DbTarget, sql_mode: str) -> None:
    """Byte for byte, for values the cursor handles correctly (no DELIMITER in them)."""
    _mysql_only(target)
    with apply_env(target) as env:
        raw = env.db.raw
        raw.sql_mode = sql_mode
        values = [*AWKWARD, None, 0, -1, 2 ** 63 - 1, 1.5, Decimal("12.3400"), Decimal("-1E+5"),
                  True, False, b"\x00\xff'\\", bytearray(b"ab"), dt.datetime(2026, 11, 11, 1, 2, 3, 456789),
                  dt.date(5, 1, 2), dt.time(1, 2, 3), dt.timedelta(days=-26, hours=-12, microseconds=-1)]
        sql = "SELECT " + ", ".join(["%s"] * len(values))
        cursor = raw.cursor(buffered=True)
        cursor.execute(sql, values)
        cursor.fetchall()
        sent = cursor._executed
        cursor.close()
        assert mysql_statement(raw, sql, values) == sent
        assert mysql_statement(raw, "SELECT 1", ()) == b"SELECT 1"
        env.db.rollback()


def test_a_replicated_value_with_a_delimiter_is_applied_unchanged(target: DbTarget) -> None:
    """Through the applier: "a' delimiter b' c" made the connector raise an InterfaceError without
    errno, a lost connection to the applier, retried without end (the shard stalled)."""
    _mysql_only(target)
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"))
        for ts, name in enumerate([*DELIMITED, "a' delimiter b' c", "don't use a delimiter ; here"], start=20):
            done: list[object] = []
            worker = threading.Thread(target=lambda: done.append(
                env.applier.apply(env.batch(user(env, 1, ts, "a@x", name=name), first_seq=ts))), daemon=True)
            worker.start()
            worker.join(30)
            assert done, f"{name!r}: the batch did not finish (retried without end)"
            assert done[0].winners == 1 and done[0].dlq == 0, name       # type: ignore[attr-defined]
            stored = env.db.fetchone(f"SELECT name FROM {env.q('users')} WHERE id = 1")
            env.db.rollback()
            assert stored == (name,)


def test_a_read_timeout_does_not_leave_the_late_reply_for_the_next_statement(target: DbTarget) -> None:
    """A statement still waiting on the server when the client's read timeout fires answers later.
    Before, the connection stayed open and the next statement read that late reply as its own (one
    reply behind: a SELECT returned no rows). Now the connection is closed (design D84), and the
    statement it was waiting on is rolled back with it."""
    _mysql_only(target)
    from dsql_fallback_replicator.target import connect
    from .conftest import make_services, open_db

    with apply_env(target) as env:
        db = env.db
        db.execute(f"CREATE TABLE {env.q('t_wait')} (id INT PRIMARY KEY, v INT)")
        db.execute(f"INSERT INTO {env.q('t_wait')} VALUES (1, 0)")
        db.commit()
        holder = open_db(env.target)
        cfg = env.target.config()
        slow = connect.open_target(cfg.target, cfg.target.credentials, resolver=make_services(env.target).resolver,
                                   region=cfg.source.effective_region, network_timeout=2)
        try:
            holder.execute(f"UPDATE {env.q('t_wait')} SET v = 1 WHERE id = 1")          # holds the row
            slow.execute("SET SESSION innodb_lock_wait_timeout = 100")
            with pytest.raises(Exception) as timed_out:
                slow.execute(f"UPDATE {env.q('t_wait')} SET v = 2 WHERE id = 1")
            assert "timeout" in type(timed_out.value).__name__.lower() or "3024" in str(timed_out.value)
            holder.commit()                                       # the server finishes slow's UPDATE now
            time.sleep(0.5)
            with pytest.raises(Exception):                        # closed, not one reply behind
                slow.fetchall(f"SELECT v FROM {env.q('t_wait')} WHERE id = 1")
        finally:
            holder.rollback()
            holder.close()
            slow.close()
        time.sleep(0.5)
        assert db.fetchall(f"SELECT v FROM {env.q('t_wait')} WHERE id = 1") == [(1,)]
        db.rollback()
