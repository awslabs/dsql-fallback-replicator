# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""BatchBuilder and build_batch (task 4.3, design §3.2)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from dsql_fallback_replicator.apply.batch import BatchBuilder, BufferedRecord, build_batch
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.pk import SEPARATOR, canonical_pk
from dsql_fallback_replicator.source.kinesis import KinesisRecord
from dsql_fallback_replicator.source.shard_reader import PollResult

from .catalog_builders import col, snapshot, table
from .cdc_records import change, chunked, fragment

T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)
STRICT = EncodePolicy()

DSQL = snapshot(
    "dsql", "aurora-dsql",
    table("app.orders", [col("id", "int8", nullable=False), col("qty", "int4"), col("note", "text"),
                         col("price", "numeric")], ("id",)),
    table("app.items", [col("tenant", "int4", nullable=False), col("id", "int8", nullable=False),
                        col("name", "text")], ("tenant", "id")),
    table("app.audit", [col("id", "int8", nullable=False)], ("id",)),
    table("app.nopk", [col("x", "int4")], ()),
    table("app.docs", [col("id", "int8", nullable=False), col("body", "jsonb")], ("id",)),
)
PG_TARGET = snapshot(
    "target", "aurora-postgresql",
    table("app.orders", [col("id", "int8", nullable=False, cast_type="bigint"),
                         col("qty", "int4", cast_type="integer"), col("note", "text", cast_type="text"),
                         col("price", "numeric", cast_type="numeric")], ("id",)),
    table("app.items", [col("id", "int8", nullable=False, cast_type="bigint"),
                        col("name", "text", cast_type="text")], ("id",)),
    table("app.nopk", [col("x", "int4")], ()),
    table("app.docs", [col("id", "int8", nullable=False), col("body", "jsonb", cast_type="jsonb")], ("id",)),
)
PG = derive_mappings(DSQL, PG_TARGET, MappingConfig(exclude_tables=["app.audit"]), "aurora-postgresql")

MY_TARGET = snapshot(
    "target", "aurora-mysql",
    table("app.orders", [col("id", "bigint", full_type="bigint", nullable=False),
                         col("qty", "tinyint", full_type="tinyint", nullable=True),
                         col("note", "varchar", full_type="varchar(10)", char_max_length=10),
                         col("price", "decimal", full_type="decimal(10,2)", numeric_precision=10, numeric_scale=2)],
          ("id",)),
)
MY = derive_mappings(DSQL, MY_TARGET, MappingConfig(), "aurora-mysql")


def entries(*payloads: bytes) -> list[BufferedRecord]:
    return [BufferedRecord(str(1000 + i), T0 + timedelta(seconds=i), p) for i, p in enumerate(payloads)]


def order(id_: int, ts: int, *, qty: int = 1, tx: str = "t", op: str = "u", **kwargs) -> bytes:
    row = {"id": id_} if op == "d" else {"id": id_, "qty": qty, "note": "n", "price": "1.50"}
    return change("app.orders", op, row, ts, tx=tx, record_id=f"{tx}-{id_}", **kwargs)


def test_rows_are_encoded_reduced_and_sorted() -> None:
    batch = build_batch("s0", entries(order(2, 10), order(1, 30, qty=3, tx="b"), order(1, 10, tx="a"),
                                      order(1, 20, qty=2, tx="c")), PG, STRICT)
    assert [(r.pk, r.ts_ns, r.op) for r in batch.rows] == [("1", 30, "upsert"), ("2", 10, "upsert")]
    first = batch.rows[0]
    assert first.columns == ("id", "qty", "note", "price") and first.values == (1, 3, "n", Decimal("1.50"))
    assert first.pk_values == (1,) and first.tx_id == "b" and first.entry == 1
    assert batch.stats.dup_skipped == 2 and batch.stats.balanced
    assert batch.last_sequence == "1003" and batch.last_ts_ns == 30 and batch.last_arrival_at == T0 + timedelta(seconds=3)


def test_ledger_counts_reduced_and_unreplicated_records() -> None:
    """total_records counts rows of every table, so the ledger must see all of them (19-1)."""
    batch = build_batch("s0", entries(
        order(1, 10, tx="t1", total=3), order(1, 20, tx="t2"),
        change("app.audit", "c", {"id": 1}, 10, tx="t1", record_id="t1-audit", total=3),
        change("app.newtable", "c", {"id": 1}, 10, tx="t1", record_id="t1-new", total=3),
    ), PG, STRICT)
    assert batch.ledger["t1"].record_ids == {"t1-1", "t1-audit", "t1-new"}
    assert batch.ledger["t1"].total_records == 3
    assert batch.ledger["t1"].table_keys == {"app.orders", "app.audit", "app.newtable"}
    assert batch.ledger["t2"].record_ids == {"t2-1"}
    assert batch.stats.skipped == {"app.audit": 1} and batch.stats.unmapped == {"app.newtable": 1}
    assert batch.catalog_refresh == {"app.newtable"}
    assert batch.stats.balanced


def test_records_without_transaction_are_applied_and_counted_as_untracked() -> None:
    batch = build_batch("s0", entries(order(1, 10, with_transaction=False, version=None)), PG, STRICT)
    assert len(batch.rows) == 1 and not batch.ledger and batch.stats.ledger_untracked == 1


def test_deletes_use_target_pk_from_a_wider_dsql_pk() -> None:
    """COMPOSITE_KEY: before carries (tenant, id); the target key is id."""
    batch = build_batch("s0", entries(change("app.items", "d", {"tenant": 7, "id": 42}, 50)), PG, STRICT)
    [row] = batch.rows
    assert (row.op, row.table_key, row.pk, row.pk_values, row.columns) == ("delete", "app.items", "42", (42,), ())


def test_delete_wins_over_older_upsert_in_the_same_batch() -> None:
    batch = build_batch("s0", entries(order(1, 10), order(1, 20, op="d"), order(1, 15)), PG, STRICT)
    [row] = batch.rows
    assert row.op == "delete" and row.ts_ns == 20 and batch.stats.dup_skipped == 2


def test_equal_timestamps_reduce_deterministically() -> None:
    a = build_batch("s0", entries(order(1, 10, tx="x", qty=1), order(1, 10, tx="y", qty=2)), PG, STRICT)
    b = build_batch("s0", entries(order(1, 10, tx="y", qty=2), order(1, 10, tx="x", qty=1)), PG, STRICT)
    assert a.rows[0].values == b.rows[0].values == (1, 2, "n", Decimal("1.50"))


@pytest.mark.parametrize(
    "payload, code",
    [
        (b"{not json", "envelope_invalid"),
        (change("app.nopk", "d", {}, 1).replace(b'"before": {}', b'"before": null'), None),
        (change("app.orders", "d", None or {"id": 1}, 1).replace(b'"before": {"id": 1}', b'"before": null'),
         "delete_without_key"),
        (change("app.orders", "u", {"qty": 1}, 1), "decode_failed"),            # PK column missing
        (change("app.orders", "u", {"id": "1", "qty": 1}, 1), "decode_failed"),  # wrong JSON kind in the PK
        (change("app.orders", "u", {"id": 1, "qty": "x"}, 1), "decode_failed"),  # non-PK column
    ],
)
def test_bad_records_go_to_the_dead_letter_queue_alone(payload: bytes, code) -> None:
    batch = build_batch("s0", entries(order(9, 1), payload), PG, STRICT)
    assert [r.pk for r in batch.rows] == ["9"]
    if code is None:          # an infeasible table (no primary key) is skipped, not dead-lettered
        assert not batch.dlq_items and batch.stats.skipped == {"app.nopk": 1}
    else:
        [item] = batch.dlq_items
        assert item.entry == 1 and item.error_code == code
    assert batch.stats.balanced


def test_raw_text_is_kept_for_dead_letters() -> None:
    record = BufferedRecord("1", T0, b"\xff\x00")
    assert record.raw_text() == "base64:/wA="
    assert BufferedRecord("1", T0, b'{"a": 1}').raw_text() == '{"a": 1}'


def test_a_numeric_out_of_range_dead_letters_its_record_only() -> None:
    """Before, the encoders' decimal arithmetic raised for the whole batch."""
    for mappings in (PG, MY):
        bad = change("app.orders", "u", {"id": 1, "qty": 1, "note": "n", "price": "1e5000"}, 5, tx="tb", record_id="b")
        good = change("app.orders", "u", {"id": 2, "qty": 1, "note": "n", "price": "1.50"}, 5, tx="tg", record_id="g")
        batch = build_batch("s0", entries(bad, good), mappings, STRICT)
        [item] = batch.dlq_items
        assert item.pk == "1" and "numeric range" in item.message
        assert [row.pk for row in batch.rows] == ["2"]


def test_mysql_lossy_values_follow_the_policy() -> None:
    payload = change("app.orders", "u", {"id": 1, "qty": 1000, "note": "n", "price": "1.005"}, 5)
    strict = build_batch("s0", entries(payload), MY, STRICT)
    [item] = strict.dlq_items
    assert item.error_code == "lossy_conversion" and item.pk == "1" and not strict.rows
    clamped = build_batch("s0", entries(payload), MY, EncodePolicy(lossy="clamp"))
    assert clamped.rows[0].values == (1, 127, "n", Decimal("1.01"))


def test_fragments_chunked_and_canary_are_separated() -> None:
    batch = build_batch("s0", entries(
        fragment("c1", 0, '{"id": 1'), chunked("app.orders", 40, "c1", 2, 123),
        change("public._dfr_canary", "u", {"id": 1, "seq": 5}, 41, tx="can"),
        order(3, 2),
    ), PG, STRICT)
    assert [(f.chunk_id, f.index) for f in batch.fragments] == [("c1", 0)]
    assert [c.record.chunked_after.chunk_id for c in batch.chunked] == ["c1"]
    assert [c.after["seq"] for c in batch.canary] == [5]
    assert "can" in batch.ledger and not any("c1" in rid for d in batch.ledger.values() for rid in d.record_ids)
    assert [r.pk for r in batch.rows] == ["3"] and batch.stats.balanced
    assert batch.last_ts_ns == 41


def test_unknown_and_missing_columns_request_a_catalog_refresh() -> None:
    payload = change("app.orders", "u", {"id": 1, "qty": 1, "note": "n", "added": True}, 5)   # no price
    batch = build_batch("s0", entries(payload), PG, STRICT)
    [row] = batch.rows
    assert row.columns == ("id", "qty", "note")                      # price kept on the target (6-9)
    assert batch.unknown_columns == {"app.orders": ("added",)}
    assert batch.missing_columns == {"app.orders": ("price",)}
    assert batch.catalog_refresh == {"app.orders"}
    dlq = build_batch("s0", entries(payload), PG, STRICT, on_unknown_column="dlq")
    assert not dlq.rows and dlq.dlq_items[0].error_code == "unknown_column"


def test_jsonb_value_notes_are_reported_once_per_column() -> None:
    batch = build_batch("s0", entries(
        change("app.docs", "c", {"id": 1, "body": {"a": 1}}, 1, record_id="r1"),
        change("app.docs", "c", {"id": 2, "body": {"a": 2}}, 1, record_id="r2"),
    ), PG, STRICT)
    assert [r.values[1] for r in batch.rows] == ['{"a":1}', '{"a":2}']
    assert len(batch.notes) == 1 and batch.notes[0].column == "body"


def test_composite_keys_sort_by_canonical_text() -> None:
    assert canonical_pk([1, "a"]) == f"1{SEPARATOR}a"


# --------------------------------------------------------------------------- BatchBuilder


class Mono:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


def records(*payloads: bytes, start: int = 0) -> tuple[KinesisRecord, ...]:
    return tuple(KinesisRecord(str(5000 + start + i), p, T0 + timedelta(seconds=start + i))
                 for i, p in enumerate(payloads))


def poll(recs, *, behind=0, at: datetime = T0, closed=False) -> PollResult:
    return PollResult(recs, at, behind, shard_closed=closed)


def builder(mono: Mono, **kwargs) -> BatchBuilder:
    return BatchBuilder("s0", lambda: PG, STRICT, monotonic=mono, **kwargs)


def test_builder_cuts_at_the_row_limit_and_keeps_the_rest() -> None:
    mono = Mono()
    b = builder(mono, max_rows=3)
    b.add(poll(records(*(order(i, i) for i in range(5))), behind=10))
    assert b.ready()
    first = b.take()
    assert len(first.entries) == 3 and b.pending == 2 and not b.ready()
    mono.t = 1.0
    assert b.ready() and len(b.take().entries) == 2


def test_builder_byte_limit_and_oversized_record_alone() -> None:
    mono = Mono()
    big = order(1, 1) + b" " * 600
    b = builder(mono, max_bytes=500)
    b.add(poll(records(order(2, 1), big, order(3, 1)), behind=5))
    assert b.ready()
    assert len(b.take().entries) == 1          # the next record would pass the byte limit
    assert len(b.take().entries) == 1          # the oversized record forms its own batch (9-3-1)
    assert b.pending == 1


def test_the_buffered_bytes_go_back_to_zero_when_every_record_is_taken() -> None:
    """add() counted data plus partition key bytes and take() subtracted the data only: the count
    grew by every key's bytes, until it alone passed max_bytes and every poll was cut into a batch
    of its own, however few records it had."""
    mono = Mono()
    b = builder(mono, max_rows=4, max_bytes=10_000)
    for start in range(0, 40, 4):
        recs = tuple(KinesisRecord(str(5000 + start + i), order(start + i, 1), T0, partition_key="k" * 300)
                     for i in range(4))
        b.add(poll(recs))
        assert b.take() is not None
        assert b.pending_bytes == 0
    b.add(poll(records(order(99, 1))))
    assert not b.ready()                     # one small record waits for more (max_wait), as at the start


def test_caught_up_at_only_when_the_tip_record_is_in_the_batch() -> None:
    mono = Mono()
    b = builder(mono, max_rows=2)
    b.add(poll(records(order(1, 1), order(2, 1), order(3, 1)), behind=0, at=T0 + timedelta(minutes=1)))
    first = b.take()
    assert first.caught_up_at is None          # the tip response ended after this batch
    mono.t = 1.0
    second = b.take()
    assert second.caught_up_at == T0 + timedelta(minutes=1)


def test_empty_tip_response_marks_the_buffer_or_the_idle_time() -> None:
    mono = Mono()
    b = builder(mono)
    b.add(poll((), behind=0, at=T0))
    assert b.take_idle_caught_up() == T0 and b.take_idle_caught_up() is None
    b.add(poll(records(order(1, 1)), behind=5, at=T0))
    b.add(poll((), behind=0, at=T0 + timedelta(seconds=30)))
    mono.t = 1.0
    assert b.take().caught_up_at == T0 + timedelta(seconds=30)
    b.add(poll(records(order(2, 1)), behind=5))
    mono.t = 3.0
    assert b.take().caught_up_at is None


def test_closed_shard_marks_the_last_batch() -> None:
    mono = Mono()
    b = builder(mono, max_rows=2)
    b.add(poll(records(order(1, 1), order(2, 1), order(3, 1)), closed=True))
    assert b.ready()
    assert not b.take().closes_shard
    last = b.take()
    assert last.closes_shard and b.take() is None and not b.ready()


def test_closed_empty_shard_emits_one_empty_closing_batch() -> None:
    b = builder(Mono())
    b.add(PollResult((), T0, 0, shard_closed=True))
    batch = b.take()
    assert batch.closes_shard and batch.entries == () and batch.last_sequence is None
    assert b.take() is None


def test_time_limit() -> None:
    mono = Mono()
    b = builder(mono, max_wait_seconds=1.0)
    b.add(poll(records(order(1, 1)), behind=5))
    assert not b.ready()
    mono.t = 0.999
    assert not b.ready()
    mono.t = 1.0
    assert b.ready()


def test_rebuild_uses_the_current_mapping() -> None:
    current = [PG]
    b = BatchBuilder("s0", lambda: current[0], STRICT, monotonic=Mono())
    b.add(poll(records(change("app.newtable", "c", {"id": 1}, 1)), closed=True))
    batch = b.take()
    assert batch.stats.unmapped == {"app.newtable": 1} and batch.catalog_refresh == {"app.newtable"}
    newer_dsql = snapshot("dsql", "aurora-dsql", *DSQL.tables.values(),
                          table("app.newtable", [col("id", "int8", nullable=False)], ("id",)))
    newer_target = snapshot("target", "aurora-postgresql", *PG_TARGET.tables.values(),
                            table("app.newtable", [col("id", "int8", nullable=False)], ("id",)))
    current[0] = derive_mappings(newer_dsql, newer_target, MappingConfig(), "aurora-postgresql")
    rebuilt = b.rebuild(batch)
    assert [r.table_key for r in rebuilt.rows] == ["app.newtable"] and rebuilt.closes_shard


@pytest.mark.parametrize("delete_id, insert_id", [("r-a", "r-b"), ("r-b", "r-a")])
def test_a_row_moved_between_composite_keys_keeps_the_insert(delete_id: str, insert_id: str) -> None:
    """DSQL PK (tenant, id), target PK (id): moving a row to another tenant is a delete and an
    insert of one transaction, same ts_ns, same target key. The row exists afterwards (6-7)."""
    gone = change("app.items", "d", {"tenant": 1, "id": 5}, 50, tx="t", record_id=delete_id)
    moved = change("app.items", "c", {"tenant": 2, "id": 5, "name": "x"}, 50, tx="t", record_id=insert_id)
    for payloads in ((gone, moved), (moved, gone)):
        batch = build_batch("s0", entries(*payloads), PG, STRICT)
        assert [(r.pk, r.op) for r in batch.rows] == [("5", "upsert")]
        assert batch.stats.dup_skipped == 1 and batch.stats.balanced


def test_watermark_rule_prefers_an_upsert_at_the_same_ts() -> None:
    from dsql_fallback_replicator.apply.lww import wins

    assert wins(10, False, None, False) and wins(10, True, None, False)
    assert wins(11, True, 10, False) and not wins(9, False, 10, True)
    assert wins(10, False, 10, True)            # upsert after a delete of the same transaction
    assert not wins(10, True, 10, False)        # delete after the upsert: the row stays
    assert not wins(10, False, 10, False) and not wins(10, True, 10, True)   # redeliveries
