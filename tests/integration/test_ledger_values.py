# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Record ids and table keys of tx_ledger survive every string the lists can hold, on both
engines (design D81: PostgreSQL binds each list as one text[] literal, MySQL as prebuilt JSON)."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from dsql_fallback_replicator.apply.batch import LedgerDelta
from dsql_fallback_replicator.meta import ledger

from .apply_env import apply_env
from .conftest import DbTarget

pytestmark = pytest.mark.integration

T0 = datetime(2026, 11, 10, tzinfo=timezone.utc)
AWKWARD = ["", " ", "a ", " a", "NULL", "null", '"NULL"', "{}", "{", "}", "{a,b}", "a,b", ",", '"', '""', "\\",
           "\\\\", '\\"', 'a"b', "a\\b", "a\\", "\\N", "'", "''", "%s", "%%", "ñ", "日本語", "😀", "\t", "\n",
           "[1:2]={a,b}", "x" * 300]


def _stored(env, tx: str) -> tuple[list[str], list[str], int, str]:
    d = env.db.dialect
    row = env.db.fetchone(f"SELECT record_ids, table_keys, received_count, status FROM {d.meta('tx_ledger')} "
                          "WHERE tx_id = %s", (tx,))
    env.db.rollback()
    assert row is not None
    return ledger._list_value(row[0]), ledger._list_value(row[1]), int(row[2]), row[3]


def test_awkward_record_ids_and_table_keys_round_trip(target: DbTarget) -> None:
    with apply_env(target) as env:
        first, second = set(AWKWARD[:20]), set(AWKWARD[20:])
        total = len(AWKWARD) + 1
        ledger.record(env.db, {"lv-1": LedgerDelta(total, T0, first, {"app.a", "b,c", '"q"'})})
        env.db.commit()
        assert _stored(env, "lv-1") == (sorted(first), sorted({"app.a", "b,c", '"q"'}), len(first), "open")
        ledger.record(env.db, {"lv-1": LedgerDelta(total, T0, second, {"{x}", "\\"})})      # merged with the row
        env.db.commit()
        ids, tables, count, status = _stored(env, "lv-1")
        assert ids == sorted(first | second) and count == len(AWKWARD) and status == "open"
        assert tables == sorted({"app.a", "b,c", '"q"', "{x}", "\\"})
        ledger.record(env.db, {"lv-1": LedgerDelta(total, T0, {"last"}, set())})
        env.db.commit()
        assert _stored(env, "lv-1")[2:] == (total, "complete")
