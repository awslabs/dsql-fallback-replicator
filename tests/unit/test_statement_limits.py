# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Every statement of a batch stays within PostgreSQL's 65,535 bind parameters for the largest
batch the configuration allows (concurrency.batch_rows = 10,000): the ledger, dead-letter and
fragment statements are sent in chunks, in key order (so locks are still taken in that order).
Before, a batch of more than ~9,362 transactions failed in numbered() and was retried and
bisected without end."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from dsql_fallback_replicator.apply.batch import Batch, BufferedRecord, FragmentPiece, LedgerDelta
from dsql_fallback_replicator.meta import dlq, fragments, ledger
from dsql_fallback_replicator.target.db import Pending, numbered
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

T0 = datetime(2026, 11, 9, tzinfo=timezone.utc)
LIMIT = 65_535
BIGGEST = 10_000            # concurrency.batch_rows maximum


class _Db:
    def __init__(self, dialect: Any, rows_for_select: Any = None) -> None:
        self.dialect = dialect
        self.statements: list[tuple[str, list[Any]]] = []
        self._rows_for_select = rows_for_select

    def _record(self, sql: str, params: Any) -> None:
        params = list(params or [])
        assert sql.count("%s") == len(params), sql[:80]
        assert len(params) <= LIMIT, f"{len(params)} parameters: {sql[:60]}"
        if self.dialect is POSTGRESQL and params:
            numbered(sql)          # what TargetDb does on PostgreSQL; raises above the limit
        self.statements.append((sql, params))

    def send(self, sql: str, params: Any = (), *, fetch: bool = False) -> Pending:
        self._record(sql, params)
        rows = self._rows_for_select(params) if fetch and self._rows_for_select else []
        return Pending(rowcount=len(rows), rows=rows)

    def execute(self, sql: str, params: Any = ()) -> int:
        self._record(sql, params)
        return 0


def _deltas(n: int) -> dict[str, LedgerDelta]:
    return {f"tx{i:05d}": LedgerDelta(1, T0, {f"r{i}"}, {"app.orders"}) for i in range(n)}


def test_the_ledger_of_the_biggest_batch_fits_and_keeps_tx_id_order() -> None:
    for dialect in (POSTGRESQL, MYSQL):
        deltas = _deltas(BIGGEST)
        db = _Db(dialect, rows_for_select=lambda ids: [(tx, 1, 0, None, None, T0, "open") for tx in ids])
        sent = ledger.send_open(db, deltas)      # type: ignore[arg-type]
        assert sent is not None
        completed = ledger.merge(db, deltas, sent)       # type: ignore[arg-type]
        assert completed == BIGGEST
        selects = [p for sql, p in db.statements if sql.startswith("SELECT")]
        upserts = [p for sql, p in db.statements if "received_count = " in sql or "`received_count` = " in sql]
        assert len(selects) == len(upserts) == BIGGEST // ledger.TX_PER_STATEMENT
        locked = [tx for p in selects for tx in p]
        assert locked == sorted(deltas)          # one pass in tx_id order across the chunks
        # every opening INSERT before the first locking read, as with one statement each: an
        # INSERT waiting while this worker already holds locked rows could close a cycle (PG)
        kinds = ["insert" if sql.startswith("INSERT") and "'open'" in sql else "select" if sql.startswith("SELECT")
                 else "other" for sql, _ in db.statements]
        first_select = kinds.index("select")
        assert "insert" not in kinds[first_select:]


def test_dead_letters_of_the_biggest_batch_fit() -> None:
    entry = BufferedRecord("1", T0, b"{}")
    letters = [dlq.DeadLetter(entry, "permanent", "x", "bad", "app.orders", str(i), i) for i in range(BIGGEST)]
    db = _Db(POSTGRESQL)
    assert dlq.insert(db, "shard-0", letters) == BIGGEST       # type: ignore[arg-type]
    assert len(db.statements) == BIGGEST // dlq.LETTERS_PER_STATEMENT


def test_fragments_of_the_biggest_batch_fit_in_key_order() -> None:
    entries = (BufferedRecord("1", T0, b"x"),)
    pieces = tuple(FragmentPiece(0, f"c{i // 4:05d}", i % 4, "d") for i in range(BIGGEST))
    db = _Db(POSTGRESQL)
    assert fragments.store(db, Batch("shard-0", entries, fragments=pieces)) == BIGGEST    # type: ignore[arg-type]
    assert len(db.statements) == BIGGEST // fragments.ROWS_PER_STATEMENT
    keys = [(p[i], p[i + 1]) for _, p in db.statements for i in range(0, len(p), 7)]
    assert keys == sorted(keys)


def test_mysql_statements_also_stay_within_the_statement_size() -> None:
    from dsql_fallback_replicator.target.db import MYSQL_STATEMENT_BYTES, row_bytes, statement_chunks

    big = [("c", i, "x" * 300_000) for i in range(40)]           # 40 pieces of about 1.2 MB escaped
    chunks = list(statement_chunks(big, 3, MYSQL, max_rows=2_000, row_size=row_bytes))
    assert [r for c in chunks for r in c] == big
    assert all(sum(row_bytes(r) for r in c) <= MYSQL_STATEMENT_BYTES or len(c) == 1 for c in chunks)
    assert len(list(statement_chunks(big, 3, POSTGRESQL, max_rows=2_000, row_size=row_bytes))) == 1


def test_holds_of_a_large_snapshot_chunk_fit() -> None:
    from dsql_fallback_replicator.meta import hold

    db = _Db(POSTGRESQL)
    rows = [("app.users", str(i), i, "{}", "users_email_key") for i in range(20_000)]
    assert hold.insert(db, rows) == 20_000          # type: ignore[arg-type]
    assert len(db.statements) == 20_000 // hold.ROWS_PER_STATEMENT


def test_verify_key_lookups_fit_for_large_chunks_and_wide_keys() -> None:
    from dsql_fallback_replicator.mapping.model import ColumnMapping, Conversion, TableMapping
    from dsql_fallback_replicator.supervisor import verify
    from dsql_fallback_replicator.target import rows as target_rows
    from dsql_fallback_replicator.target.catalog import ColumnInfo

    infos = [ColumnInfo(name=f"k{i}", ordinal=i + 1, type="bigint", full_type="bigint", nullable=False) for i in range(8)]
    pk = [ColumnMapping(c, c.name, "int8", Conversion("exact", True), is_pk=True) for c in infos]
    from dsql_fallback_replicator.mapping.model import Classification
    mapping = TableMapping(source_key="app.wide", target_key="app.wide", classification=list(Classification)[0],
                           columns=tuple(pk), pk=tuple(c.name for c in infos))
    db = _Db(POSTGRESQL)
    db.fetchall = lambda sql, params=(): db._record(sql, params) or []      # type: ignore[attr-defined]
    keys = [tuple(range(i, i + 8)) for i in range(100_000)]                 # chunk_rows 100,000, an 8-column key
    assert target_rows.read_by_key(db, mapping, keys, []) == {}            # type: ignore[arg-type]
    assert verify._watermarks(db, "app.wide", [str(i) for i in range(100_000)]) == {}   # type: ignore[arg-type]
    assert db.statements and all(len(p) <= LIMIT for _, p in db.statements)


def test_a_side_writer_merges_only_the_ledger_rows_that_still_exist() -> None:
    """A replay (open_missing=False) inserts nothing and merges the rows its locking read found;
    a worker never misses a row (its INSERT inserted or locked each one), so a gap is a bug."""
    import pytest

    deltas = {"tx-a": LedgerDelta(2, T0, {"r1"}, {"app.orders"}), "tx-b": LedgerDelta(1, T0, {"r2"}, {"app.orders"})}
    found = lambda ids: [("tx-a", 2, 1, ["r0"], ["app.orders"], T0, "open")]      # noqa: E731 - tx-b is gone
    db = _Db(POSTGRESQL, rows_for_select=found)
    sent = ledger.send_open(db, deltas, open_missing=False)          # type: ignore[arg-type]
    assert ledger.merge(db, deltas, sent, open_missing=False) == 1   # type: ignore[arg-type]
    assert not [q for q, _ in db.statements if "'open'" in q]       # nothing opened
    [(sql, params)] = [(q, p) for q, p in db.statements if "received_count = EXCLUDED" in q]
    assert (params[0], params[2], params[6]) == ("tx-a", 2, "complete") and len(params) == 7
    worker = _Db(POSTGRESQL, rows_for_select=found)
    sent = ledger.send_open(worker, deltas)                           # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="disappeared"):
        ledger.merge(worker, deltas, sent)                            # type: ignore[arg-type]
