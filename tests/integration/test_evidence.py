# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""tx_ledger and per-record outcomes against real databases (tasks 7.2, 7.3; requirements 19-1~5)."""

from __future__ import annotations

import io
import json
import threading
import time
from datetime import timedelta
from typing import Any

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.apply.applier import Applier, RetryPolicy
from dsql_fallback_replicator.apply.batch import BufferedRecord, build_batch
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.cli.ledger_cmd import run_ledger_ack, run_ledger_show
from dsql_fallback_replicator.cli.output import NO_TERMINAL
from dsql_fallback_replicator.errors import ConfigError
from dsql_fallback_replicator.meta import checkpoint, ledger
from dsql_fallback_replicator.source.kinesis import ShardInfo

from ..unit.cdc_records import change
from .apply_env import ME, T0, ApplyEnv, apply_env
from .conftest import DbTarget, make_services

pytestmark = pytest.mark.integration


def order(env: ApplyEnv, id_: int, ts: int, *, tx: str, rid: str, total: int = 1, op: str = "u",
          price: str = "1.50") -> bytes:
    row = {"id": id_} if op == "d" else {"id": id_, "qty": 1, "note": "n", "price": price, "placed": None}
    return change(f"{env.schema}.orders", op, row, ts, tx=tx, record_id=rid, total=total)


def user(env: ApplyEnv, id_: int, email: str, ts: int, *, tx: str, rid: str, total: int = 1) -> bytes:
    return change(f"{env.schema}.users", "u", {"id": id_, "email": email, "name": "x"}, ts, tx=tx, record_id=rid,
                  total=total)


def row_of(env: ApplyEnv, tx: str) -> tuple[Any, ...] | None:
    d = env.db.dialect
    row = env.db.fetchone(f"SELECT received_count, total_records, status, record_ids, table_keys "
                          f"FROM {d.meta('tx_ledger')} WHERE tx_id = %s", (tx,))
    env.db.rollback()
    if row is None:
        return None
    return int(row[0]), int(row[1]), row[2], sorted(ledger._list_value(row[3])), sorted(ledger._list_value(row[4]))


# --------------------------------------------------------------------------- tx_ledger


def test_split_arrival_completes_and_duplicates_count_once(target: DbTarget) -> None:
    with apply_env(target) as env:
        env.applier.apply(env.batch(order(env, 1, 10, tx="T", rid="r1", total=3),
                                    order(env, 2, 10, tx="T", rid="r2", total=3), first_seq=1))
        assert row_of(env, "T")[:3] == (2, 3, "open")
        result = env.applier.apply(env.batch(order(env, 2, 10, tx="T", rid="r2", total=3), first_seq=10))
        assert row_of(env, "T")[:3] == (2, 3, "open") and result.ledger_completed == 0
        result = env.applier.apply(env.batch(user(env, 5, "e@x", 10, tx="T", rid="r3", total=3), first_seq=20))
        assert result.ledger_completed == 1
        assert row_of(env, "T") == (3, 3, "complete", ["r1", "r2", "r3"],
                                    sorted([f"{env.schema}.orders", f"{env.schema}.users"]))


def test_many_transactions_in_one_batch_are_written_in_chunks(target: DbTarget,
                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    """A batch can carry as many transactions as records (batch_rows up to 10,000): the ledger
    statements go in chunks of TX_PER_STATEMENT so none exceeds PostgreSQL's 65,535 parameters,
    in tx_id order. Here a chunk size of 2 stands in for 2,000."""
    from dsql_fallback_replicator.meta import dlq, fragments

    monkeypatch.setattr(ledger, "TX_PER_STATEMENT", 2)
    monkeypatch.setattr(dlq, "LETTERS_PER_STATEMENT", 2)
    monkeypatch.setattr(fragments, "ROWS_PER_STATEMENT", 2)
    with apply_env(target) as env:
        first = [order(env, i, 10, tx=f"T{i}", rid=f"a{i}", total=2) for i in range(1, 8)]
        result = env.applier.apply(env.batch(*first, first_seq=1))
        assert result.ledger_completed == 0
        assert [row_of(env, f"T{i}")[:3] for i in range(1, 8)] == [(1, 2, "open")] * 7
        second = [user(env, 100 + i, f"u{i}@x", 11, tx=f"T{i}", rid=f"b{i}", total=2) for i in range(1, 8)]
        result = env.applier.apply(env.batch(*second, first_seq=20))
        assert result.ledger_completed == 7
        assert [row_of(env, f"T{i}")[:4] for i in range(1, 8)] == [
            (2, 2, "complete", [f"a{i}", f"b{i}"]) for i in range(1, 8)]

def test_records_without_transaction_metadata_are_not_in_the_ledger(target: DbTarget) -> None:
    with apply_env(target) as env:
        batch = env.batch(change(f"{env.schema}.orders", "u", {"id": 1, "qty": 1, "note": "n", "price": "1",
                                                              "placed": None}, 10, tx="old", with_transaction=False))
        env.applier.apply(batch)
        assert batch.stats.ledger_untracked == 1
        assert env.count("tx_ledger") == 0 and len(env.rows("orders")) == 1


def test_open_transaction_times_out_in_stream_time_and_completes_late(target: DbTarget) -> None:
    with apply_env(target) as env:
        env.applier.apply(env.batch(order(env, 1, 10, tx="L", rid="r1", total=2), first_seq=1))   # arrived T0+1s
        assert ledger.timeout_open(env.db, T0) == []
        env.db.commit()
        rows = ledger.timeout_open(env.db, T0 + timedelta(minutes=10))
        env.db.commit()
        assert [(r.tx_id, r.missing, r.table_keys) for r in rows] == [("L", 1, (f"{env.schema}.orders",))]
        assert row_of(env, "L")[:3] == (1, 2, "incomplete")
        env.applier.apply(env.batch(order(env, 2, 10, tx="L", rid="r2", total=2), first_seq=10))
        assert row_of(env, "L")[:3] == (2, 2, "complete")       # 19-3: back to complete


def test_show_and_ack(target: DbTarget) -> None:
    with apply_env(target) as env:
        env.applier.apply(env.batch(order(env, 1, 10, tx="A", rid="r1", total=2),
                                    order(env, 2, 10, tx="B", rid="r1", total=3),
                                    order(env, 3, 10, tx="C", rid="r1", total=1), first_seq=1))
        ledger.timeout_open(env.db, T0 + timedelta(hours=1))
        env.db.commit()
        assert ledger.counts(env.db) == {"open": 0, "complete": 1, "incomplete": 2, "acked": 0}
        env.db.rollback()
        cfg, services = env.target.config(), make_services(env.target)
        out = io.StringIO()
        activity.kept_text()                                # what an earlier test kept
        assert run_ledger_show(cfg, services, statuses=["incomplete"], limit=50, as_json=False, out=out) == 0
        text, kept = out.getvalue(), activity.kept_text()
        assert "2 incomplete" in text and "1 of 2 records" in text and "1 of 3 records" in text
        # The replay of their table, from a minute before the first record arrived, ready to run:
        # the screen's one next: (--since keeps its value on its line, G06).
        assert f"    dfr admin checkpoint replay --table {env.schema}.orders \\\n      --since " in text
        # Both by their ids (it said "--tx TX_ID (or --all)", which does not run); a person's
        # command, which shows them and asks (S4). The other way out is the full rendering's (the
        # record), not a second next: on the screen (the 2026-12-18 redesign).
        assert "acknowledge them instead" not in text
        assert ("next: [host] or, once the cause is known, acknowledge them instead:\n"
                "    dfr admin transactions ack --tx A --tx B\n") in kept
        out = io.StringIO()
        run_ledger_show(cfg, services, statuses=["incomplete"], limit=50, as_json=True, out=out)
        document = json.loads(out.getvalue())
        assert [(t["tx_id"], t["missing_records"]) for t in document["transactions"]] == [("A", 1), ("B", 2)]

        with pytest.raises(ConfigError):
            run_ledger_ack(cfg, services, tx_ids=[], ack_all=False, out=io.StringIO())
        # Without --yes and a terminal: a preview, nothing acknowledged (D14).
        out = io.StringIO()
        assert run_ledger_ack(cfg, services, tx_ids=[], ack_all=True, out=out, stdin=io.StringIO()) == 2  # a write that only previewed exits 2 (the benchmark review, rank 10)
        # Line 1 the dry run and why, the preview's verdict under it; next: the offer alone (G06).
        assert out.getvalue().startswith(f"{NO_TERMINAL}\ntransactions ack would acknowledge 2 incomplete")
        assert out.getvalue().endswith("next: [host] acknowledge them:\n"
                                       "    dfr admin transactions ack --all --yes\n")
        assert ledger.counts(env.db)["incomplete"] == 2
        env.db.rollback()
        out = io.StringIO()
        run_ledger_ack(cfg, services, tx_ids=["A", "C", "nope"], ack_all=False, out=out, yes=True)
        # Line 1 a lead (the 2026-12-18 skeleton), the ones not acknowledged a row under it.
        assert out.getvalue() == ("done: 1 incomplete transaction acknowledged\n"
                                  "  ! some were not incomplete (already complete, acknowledged or unknown)\n")
        run_ledger_ack(cfg, services, tx_ids=[], ack_all=True, out=io.StringIO(), yes=True)
        assert ledger.counts(env.db) == {"open": 0, "complete": 1, "incomplete": 0, "acked": 2}
        env.db.rollback()


def test_large_transactions_keep_only_a_count(target: DbTarget) -> None:
    with apply_env(target) as env:
        big = ledger.LARGE_TRANSACTION + 1
        env.applier.apply(env.batch(order(env, 1, 10, tx="X", rid="r1", total=big),
                                    order(env, 2, 10, tx="X", rid="r2", total=big), first_seq=1))
        assert row_of(env, "X") == (2, big, "open", [], [f"{env.schema}.orders"])


def test_two_workers_opening_the_same_transaction_lose_nothing(target: DbTarget) -> None:
    """Step 1 of the ledger write makes the second worker wait for the first one's row."""
    with apply_env(target, pool_size=4) as env:
        other = "shardId-000000000001"
        checkpoint.ensure_shards(env.db, [ShardInfo(other, None, None, "0", None)])
        a_ready, go = threading.Event(), threading.Event()

        def hold_commit(name: str) -> None:
            if name == "before_commit":
                a_ready.set()
                assert go.wait(20)

        applier_a = Applier(env.pool, ME.owner_id, lambda: env.mappings, kill_point=hold_commit,
                            retry=RetryPolicy(0.01, 0.05, 3))
        batch_a = env.batch(order(env, 1, 10, tx="N", rid="r1", total=2), first_seq=1)
        batch_b = build_batch(other, [BufferedRecord("1", T0, order(env, 2, 10, tx="N", rid="r2", total=2))],
                              env.mappings, EncodePolicy())
        thread_a = threading.Thread(target=applier_a.apply, args=(batch_a,))
        thread_b = threading.Thread(target=env.applier.apply, args=(batch_b,))
        thread_a.start()
        assert a_ready.wait(20)
        thread_b.start()
        time.sleep(0.5)
        assert thread_b.is_alive()
        go.set()
        thread_a.join(20)
        thread_b.join(20)
        assert row_of(env, "N")[:4] == (2, 2, "complete", ["r1", "r2"])


def test_gc_keeps_unresolved_transactions(target: DbTarget) -> None:
    with apply_env(target) as env:
        env.applier.apply(env.batch(order(env, 1, 10, tx="done", rid="r1"),
                                    order(env, 2, 10, tx="gap", rid="r1", total=2),
                                    order(env, 3, 10, tx="ackd", rid="r1", total=2), first_seq=1))
        ledger.timeout_open(env.db, T0 + timedelta(hours=1))
        ledger.ack(env.db, ["ackd"])
        env.db.commit()
        assert ledger.gc(env.db, T0) == 0
        assert ledger.gc(env.db, T0 + timedelta(hours=1)) == 2
        env.db.commit()
        assert [r.tx_id for r in ledger.show(env.db, ledger.STATUSES)] == ["gap"]
        env.db.rollback()


# --------------------------------------------------------------------------- outcomes


def mixed_batches(env: ApplyEnv) -> list[Any]:
    """Every outcome: applied, LWW-skipped, in-batch duplicate, held, dead-lettered."""
    first = env.batch(order(env, 1, 100, tx="t100", rid="a"), user(env, 1, "a@x", 100, tx="t100", rid="b"),
                      first_seq=1)
    second = env.batch(
        order(env, 1, 50, tx="t50", rid="a"),                       # older than the stored row: lww_skipped
        order(env, 2, 10, tx="t10", rid="a"),                       # reduced away: dup
        order(env, 2, 20, tx="t20", rid="a", op="c"),               # applied
        order(env, 3, 20, tx="t20", rid="b", price="abc"),          # undecodable numeric: dlq with a key
        b"{broken",                                                  # invalid envelope: dlq without a key
        order(env, 4, 30, tx="t30", rid="a", op="d"),               # applied (tombstone)
        user(env, 2, "a@x", 110, tx="t110", rid="a"),               # a@x still belongs to user 1: held
        first_seq=10)
    return [env.applier.apply(first), env.applier.apply(second)]


def test_every_outcome_is_counted(target: DbTarget) -> None:
    """Applied, LWW-skipped, in-batch duplicate, held and dead-lettered records all add up (19-9)."""
    with apply_env(target) as env:
        results = mixed_batches(env)
        assert sum(r.winners for r in results) == 4
        assert sum(r.lww_skipped for r in results) == 1
        assert sum(r.held for r in results) == 1 and env.count("hold") == 1
        assert sum(r.dlq for r in results) == 2 and env.count("dlq") == 2
