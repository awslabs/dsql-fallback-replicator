# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``target.db.mysql_statement`` builds the bytes cursor.execute would send, converting a value
repeated in the statement once (design D82): the same bytes as converting every value, except a
negative zero, which is sent as -0e0 so MySQL keeps its sign."""

from __future__ import annotations

import enum
import math
import random
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest
from mysql.connector.conversion import MySQLConverter
from mysql.connector.errors import ProgrammingError

from dsql_fallback_replicator.target.db import mysql_statement


class _Raw:
    python_charset = "utf8"

    def __init__(self, sql_mode: str) -> None:
        self.converter = MySQLConverter("utf8mb4", True)
        self.sql_mode = sql_mode


class _Color(enum.Enum):
    RED = "r'ed"


class _Num(enum.IntEnum):
    ONE = 1


def _negative_zero(value: Any) -> bool:
    return type(value) is float and value == 0.0 and math.copysign(1.0, value) < 0.0


def _reference(raw: _Raw, sql: str, params: list[Any]) -> bytes:
    """What the cursor does: every value through the converter, no memo (a negative zero aside)."""
    c = raw.converter
    values = [c.escape(c.to_mysql(v), raw.sql_mode) for v in params]
    values = [b"-0e0" if _negative_zero(p) else v if isinstance(p, Decimal) else c.quote(v)
              for p, v in zip(params, values)]
    parts = sql.encode("utf8").split(b"%s")
    return parts[0] + b"".join(bytes(v) + part for v, part in zip(values, parts[1:]))


# Equal values that convert differently (and an Enum, which the converter unwraps), repeated
LOOKALIKES = [0.0, -0.0, 1.0, 1, True, Decimal("1"), Decimal("1.0"), Decimal("1.00"), "1", b"1",
              _Num.ONE, None, "", b"", 0, False,
              datetime(2026, 1, 1, 12, tzinfo=timezone.utc), datetime(2026, 1, 1, 21, tzinfo=timezone(timedelta(hours=9))),
              datetime(2026, 1, 1, 12), date(2026, 1, 1), time(1, 2, 3), timedelta(seconds=-1), _Color.RED,
              "a'b", "a\\'b", "x\x00y", "日本", b"\x00'\\", bytearray(b"ab"), 2 ** 70, -(2 ** 70)]


@pytest.mark.parametrize("sql_mode", ["", "NO_BACKSLASH_ESCAPES", "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES"])
def test_repeated_values_give_the_bytes_of_converting_each(sql_mode: str) -> None:
    raw, rng = _Raw(sql_mode), random.Random(7)
    for _ in range(300):
        params = [rng.choice(LOOKALIKES) for _ in range(rng.randint(1, 40))]
        sql = "INSERT INTO t VALUES " + ", ".join(["(%s)"] * len(params))
        assert mysql_statement(raw, sql, params) == _reference(raw, sql, params)


def test_a_negative_zero_is_sent_as_a_double() -> None:
    """The converter writes -0.0, a DECIMAL to MySQL, which has no negative zero: FLOAT and DOUBLE
    columns stored 0, and verify called the column different. -0e0 keeps the sign."""
    raw = _Raw("")
    assert MySQLConverter("utf8mb4", True).quote(-0.0) == b"-0.0"
    assert mysql_statement(raw, "SELECT %s, %s, %s, %s", [-0.0, 0.0, -1e-300, -0.0]) == b"SELECT -0e0, 0.0, -1e-300, -0e0"


def test_parameter_count_errors_are_the_cursors() -> None:
    raw = _Raw("")
    with pytest.raises(ProgrammingError, match="Not enough parameters"):
        mysql_statement(raw, "SELECT %s, %s", [1])
    with pytest.raises(ProgrammingError, match="Not all parameters were used"):
        mysql_statement(raw, "SELECT %s", [1, 2])
    with pytest.raises(ProgrammingError, match="Failed processing format-parameters"):
        mysql_statement(raw, "SELECT %s", [object()])
