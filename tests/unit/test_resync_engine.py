# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The resync's engine with fakes (§3.16, D42, D43, D45, A1-A11): the delete phase first, pieces
with the progress on the last one, held rows and dead letters counted apart, the holds settled at
the table's end, run's hold retrier and threshold, the resume decisions, run's mapping, and the
read advice. The SQL itself is tested against real databases (tests/integration/test_resync.py).
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.apply import applier as applier_mod
from dsql_fallback_replicator.apply import holds as holds_mod
from dsql_fallback_replicator.apply.applier import Applier, ApplyResult
from dsql_fallback_replicator.apply.batch import Batch, BufferedRecord, build_batch
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.cli import admin_tables
from dsql_fallback_replicator.cli.admin_tables import Plan, TablePlan, Words
from dsql_fallback_replicator.config.model import MappingConfig, ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.fingerprint import table_fingerprint
from dsql_fallback_replicator.meta import hold, snapshot_progress
from dsql_fallback_replicator.meta.hold import HeldRecord
from dsql_fallback_replicator.meta.snapshot_progress import Progress
from dsql_fallback_replicator.snapshot import snapshot as snapshot_mod
from dsql_fallback_replicator.snapshot.snapshot import SnapshotOptions, Snapshotter, TableResult
from dsql_fallback_replicator.source import dsql_rows

from .catalog_builders import col, snapshot, table
from .runnable_checks import problems

PG = "aurora-postgresql"
NOW = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
ORDERS = table("app.orders", [col("id", "int8", nullable=False), col("email", "text")], ("id",))
TARGET = table("app.orders", [col("id", "int8", nullable=False), col("email", "text")], ("id",))
MAPPINGS = derive_mappings(snapshot("dsql", "aurora-dsql", ORDERS), snapshot("target", PG, TARGET), MappingConfig(), PG)
MAPPING = MAPPINGS.tables["app.orders"]


class Db:
    """A connection that only counts its transaction ends."""

    def __init__(self) -> None:
        self.commits = 0

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        pass


class Store:
    """snapshot_progress and the hold table, in memory."""

    def __init__(self) -> None:
        self.rows: dict[str, Progress] = {}
        self.events: list[tuple[Any, ...]] = []
        self.holds: list[HeldRecord] = []
        self.restarted: list[str] = []

    def load(self, db: Any, key: str) -> Optional[Progress]:
        return self.rows.get(key)

    def start(self, db: Any, key: str, *, run_id: Optional[str] = None, by: Optional[str] = None,
              fingerprint: Optional[str] = None) -> None:
        self.events.append(("start", key, run_id))
        self.rows[key] = Progress(key, "delete", None, 0, 0, NOW, NOW, None, run_id, by, fingerprint)

    def advance(self, db: Any, key: str, *, phase: str, cursor: Any, meta: Optional[Progress] = None,
                upserted: int = 0, deleted: int = 0) -> None:
        row = self.rows[key]
        run = meta.run_id if meta is not None else row.run_id
        self.rows[key] = replace(row, phase=phase, cursor=cursor, rows_upserted=row.rows_upserted + upserted,
                                 rows_deleted=row.rows_deleted + deleted, run_id=run)
        self.events.append(("advance", phase, cursor, upserted, deleted))

    def of_table(self, db: Any, key: str, *, after_pk: Optional[str] = None, limit: int = 2000) -> list[HeldRecord]:
        return sorted((h for h in self.holds if h.table_key == key and (after_pk is None or h.pk > after_pk)),
                      key=lambda h: h.pk)[:limit]

    def count_table(self, db: Any, key: str) -> int:
        return sum(1 for h in self.holds if h.table_key == key and not h.superseded)

    def restart_timeout(self, db: Any, key: str) -> int:
        self.restarted.append(key)
        return 1


class FakeApplier:
    """Applies nothing: records each batch, runs its progress writes, and answers with ``decide``."""

    def __init__(self, decide: Any = None) -> None:
        self.batches: list[Batch] = []
        self.retries: list[tuple[Any, ...]] = []
        self.decide = decide
        self.retry_result = ApplyResult(rows=0, winners=0, upserts=0, deletes=0, dlq=0, held=0, fragments=0,
                                        pieces=1)

    def apply(self, batch: Batch) -> ApplyResult:
        self.batches.append(batch)
        for write in batch.writes:
            write(Db())
        if self.decide is not None:
            return self.decide(batch)
        n = len(batch.rows)
        ups = sum(1 for r in batch.rows if r.op == "upsert")
        return ApplyResult(rows=n, winners=n, upserts=ups, deletes=n - ups, dlq=0, held=0, fragments=0, pieces=1)

    def retry_holds(self, batch: Batch, holds: Any, *, stream_position: Any = None,
                    superseded: Any = ()) -> ApplyResult:
        self.retries.append((batch, list(holds), stream_position, list(superseded)))
        return self.retry_result


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> Store:
    found = Store()
    for name in ("load", "start", "advance"):
        monkeypatch.setattr(snapshot_progress, name, getattr(found, name))
    for name in ("of_table", "count_table", "restart_timeout"):
        monkeypatch.setattr(hold, name, getattr(found, name))
    return found


def source(monkeypatch: pytest.MonkeyPatch, dsql_ids: list[int], target_ids: list[int],
           email: Any = lambda i: f"u{i}@x") -> None:
    """DSQL holds ``dsql_ids``, the target ``target_ids``; reads go in key order."""
    clock = iter(range(10**18, 10**18 + 10**6 * 10**9, 10**9))
    monkeypatch.setattr(dsql_rows, "now_ns", lambda dsql: next(clock))

    def read_chunk(dsql: Any, info: Any, cursor: Any, limit: int) -> dsql_rows.Chunk:
        after = int(cursor[0]) if cursor else None
        ids = [i for i in sorted(dsql_ids) if after is None or i > after][:limit]
        return dsql_rows.Chunk([{"id": i, "email": email(i)} for i in ids], [str(ids[-1])] if ids else None)

    def by_key(dsql: Any, info: Any, names: Any, keys: Any, columns: Any = None) -> list[dict[str, Any]]:
        return [{"id": k[0]} for k in keys if k[0] in dsql_ids]

    def read_keys(db: Any, mapping: Any, after: Any, limit: int) -> list[tuple[Any, ...]]:
        start = after[0] if after else None
        return [(i,) for i in sorted(target_ids) if start is None or i > start][:limit]

    monkeypatch.setattr(dsql_rows, "read_chunk", read_chunk)
    monkeypatch.setattr(dsql_rows, "read_rows_by_key", by_key)
    monkeypatch.setattr(snapshot_mod.target_rows, "read_keys", read_keys)


def snapshotter(applier: Any, **options: Any) -> Snapshotter:
    return Snapshotter(dsql=Db(), reader=Db(), applier=applier, dsql_catalog=snapshot("dsql", "aurora-dsql", ORDERS),
                       mappings=MAPPINGS, engine=PG, policy=EncodePolicy(), progress_db=Db(),
                       options=SnapshotOptions(**{"chunk_rows": 4, "sleep": lambda s: None, **options}))


def ops(batch: Batch) -> set[str]:
    return {r.op for r in batch.rows}


# --------------------------------------------------------------------------- phases and pieces


def test_a_table_it_cannot_reload_points_at_every_table() -> None:
    """The refusal says "this lists them": every table, with its state (B4's review, B4-C6); dfr
    status --tables lists only the tables that need a look."""
    with pytest.raises(ReplicatorError, match="cannot be reloaded") as refused:
        snapshot_mod.choose_tables(snapshot("dsql", "aurora-dsql", ORDERS), MAPPINGS, ["app.orders", "app.nope"])
    assert "app.nope: not a DSQL table" in (refused.value.why or "")
    assert [c.text for c in refused.value.commands] == ["dfr status --tables --verbose"]


def test_the_delete_phase_runs_first_then_the_upserts(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    """A5: a target row DSQL lacks frees its UNIQUE value before DSQL's rows need it."""
    source(monkeypatch, dsql_ids=[1, 2, 9], target_ids=[1, 2, 5])
    applier = FakeApplier()
    result = snapshotter(applier).table(ORDERS, MAPPING, run_id="r1", by="ssm-user")
    kinds = [ops(b) for b in applier.batches if b.rows]
    assert kinds == [{"delete"}, {"upsert"}]
    assert [r.pk for r in applier.batches[0].rows] == ["5"]
    assert store.events[0] == ("start", "app.orders", "r1")
    # delete -> upsert (the delete phase's end, then the last chunk, after its last key) -> done,
    # once the holds are settled
    assert [e[1] for e in store.events[1:]] == ["upsert", "upsert", "done"]
    assert store.events[2][2] == ["9"]
    assert store.rows["app.orders"].fingerprint == table_fingerprint(MAPPING) + ":id"
    assert (result.deleted, result.written, result.kept, result.held) == (1, 3, 0, 0) and result.complete


def test_each_chunk_is_applied_in_pieces_of_1000_with_the_progress_on_the_last(store: Store,
                                                                              monkeypatch: pytest.MonkeyPatch) -> None:
    """A7: the lease row's shared lock is held per piece; a resume re-reads the chunk with a later T."""
    source(monkeypatch, dsql_ids=list(range(1, 2501)), target_ids=[])
    applier = FakeApplier()
    snapshotter(applier, chunk_rows=2500).table(ORDERS, MAPPING, run_id="r1")
    upserts = [b for b in applier.batches if b.rows]
    assert [len(b.rows) for b in upserts] == [1000, 1000, 500, ]
    assert [len(b.writes) for b in upserts] == [0, 0, 1]
    assert len({r.ts_ns for b in upserts for r in b.rows}) == 1          # one T per chunk
    assert store.rows["app.orders"].rows_upserted == 2500
    # The empty chunks (the delete phase on an empty target, the read after the last row) still
    # move the row, in a batch of no rows.
    assert [len(b.rows) for b in applier.batches if b.writes] == [0, 500, 0]


def test_held_rows_are_counted_and_never_kept(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    """A4: a row a UNIQUE value blocks is not "kept (the replicator changed them later)"."""
    source(monkeypatch, dsql_ids=[1, 2, 3], target_ids=[])

    def decide(batch: Batch) -> ApplyResult:
        n = len(batch.rows)
        held = 2 if ops(batch) == {"upsert"} else 0
        return ApplyResult(rows=n, winners=n - held, upserts=n - held, deletes=0, dlq=0, held=held, fragments=0,
                           pieces=1, lww_skipped=0)

    raw = dsql_rows.full_record(ORDERS, {"id": 2, "email": "x"}, 5, "t").decode()
    store.holds = [HeldRecord(7, "app.orders", "2", 1, raw, "uq", NOW, 0), HeldRecord(8, "app.orders", "3", 1, raw,
                                                                                     "uq", NOW, 0)]
    applier = FakeApplier(decide)
    result = snapshotter(applier).table(ORDERS, MAPPING, run_id="r1")
    assert (result.written, result.kept, result.held) == (1, 0, 2) and not result.complete
    assert "kept" not in admin_tables.resync_line(result)
    assert admin_tables.resync_report([result], every=False).checks[0].state == "warn"


def test_rows_run_changed_later_are_kept_in_both_phases(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    source(monkeypatch, dsql_ids=[1, 2], target_ids=[1, 2, 7])

    def decide(batch: Batch) -> ApplyResult:
        n = len(batch.rows)
        return ApplyResult(rows=n, winners=n - 1 if n else 0, upserts=0, deletes=0, dlq=0, held=0, fragments=0,
                           pieces=1, lww_skipped=1 if n else 0)

    result = snapshotter(FakeApplier(decide)).table(ORDERS, MAPPING, run_id="r1")
    assert (result.kept, result.delete_skipped) == (2, 1) and result.complete


def test_delete_phase_dead_letters_are_counted_and_stored_as_delete_records(store: Store,
                                                                           monkeypatch: pytest.MonkeyPatch) -> None:
    """A6: a tombstone that could not be applied is a dead letter of its own, and its stored text is
    the DSQL delete record of its key, which dlq replay builds as a delete (not a dead letter)."""
    source(monkeypatch, dsql_ids=[1], target_ids=[1, 5])

    def decide(batch: Batch) -> ApplyResult:
        n = len(batch.rows)
        dead = 1 if ops(batch) == {"delete"} else 0
        return ApplyResult(rows=n, winners=n - dead, upserts=0, deletes=0, dlq=dead, held=0, fragments=0, pieces=1)

    applier = FakeApplier(decide)
    result = snapshotter(applier).table(ORDERS, MAPPING, run_id="r1")
    assert (result.delete_dead_letters, result.dead_letters) == (1, 0) and not result.complete
    tombstone = next(b for b in applier.batches if ops(b) == {"delete"})
    raw = tombstone.entries[tombstone.rows[0].entry].raw_text()
    rebuilt = build_batch("dlq", [BufferedRecord("dlq:1", NOW, raw.encode("utf-8"))], MAPPINGS, EncodePolicy())
    assert rebuilt.dlq_items == ()
    assert [(r.op, r.pk, r.table_key, r.ts_ns) for r in rebuilt.rows] == [
        ("delete", "5", "app.orders", tombstone.rows[0].ts_ns)]


def test_a_key_the_cdc_form_cannot_hold_keeps_the_older_description(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*args: Any) -> Any:
        raise ValueError("no CDC form")

    monkeypatch.setattr(dsql_rows, "key_image", broken)
    raw = snapshot_mod._tombstone(ORDERS, MAPPING, ["id"], [5], "5", 10)
    assert b'"snapshot_delete"' in raw


# --------------------------------------------------------------------------- holds


def test_the_tables_holds_are_retried_at_its_end_and_their_timeout_restarted(store: Store,
                                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    """D45: run's holds and the resync's own, once, with no stream position (none times out there);
    those still held start their timeout again."""
    source(monkeypatch, dsql_ids=[], target_ids=[])
    raw = dsql_rows.full_record(ORDERS, {"id": 3, "email": "x"}, 5, "t").decode()
    store.holds = [HeldRecord(1, "app.orders", "3", 5, raw, "uq", NOW, 4),
                   HeldRecord(2, "app.orders", "4", 5, raw, "uq", NOW, 0, superseded=True),
                   HeldRecord(3, "app.other", "1", 5, raw, "uq", NOW, 0)]
    phases: list[str] = []

    class Seeing(FakeApplier):
        def retry_holds(self, batch: Batch, holds: Any, **kwargs: Any) -> ApplyResult:
            phases.append(store.rows["app.orders"].phase)
            return super().retry_holds(batch, holds, **kwargs)

    applier = Seeing()
    result = snapshotter(applier).table(ORDERS, MAPPING, run_id="r1")
    # The row is done only after the holds are settled: until then run times none of them out.
    assert phases == ["upsert"] and store.rows["app.orders"].phase == "done"
    [(batch, live, position, superseded)] = applier.retries
    assert position is None and [h.id for h in live] == [1] and [h.id for h in superseded] == [2]
    assert len(batch.rows) == 1 and batch.ledger == {}
    assert result.held == 1 and store.restarted == ["app.orders"]
    # Nothing held: the timeouts are left alone.
    store.holds, store.restarted = [], []
    assert snapshotter(FakeApplier()).table(ORDERS, MAPPING, run_id="r2").held == 0 and store.restarted == []


def test_a_busy_hold_is_tried_again_then_left_to_run(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    source(monkeypatch, dsql_ids=[], target_ids=[])
    raw = dsql_rows.full_record(ORDERS, {"id": 3, "email": "x"}, 5, "t").decode()
    store.holds = [HeldRecord(1, "app.orders", "3", 5, raw, "uq", NOW, 0)]

    class Busy(FakeApplier):
        def retry_holds(self, *args: Any, **kwargs: Any) -> ApplyResult:
            self.retries.append(args)
            raise hold.HoldsBusy("busy")

    applier = Busy()
    assert snapshotter(applier).table(ORDERS, MAPPING, run_id="r1").held == 1
    assert len(applier.retries) == 3


class Pool:
    def __init__(self, db: Any) -> None:
        self.db = db

    @contextlib.contextmanager
    def connection(self) -> Iterator[Any]:
        yield self.db


def test_runs_hold_retrier_gives_a_reloading_table_no_stream_position(monkeypatch: pytest.MonkeyPatch) -> None:
    """D45: while a table reloads, none of its holds times out; every other table as before."""
    raw = dsql_rows.full_record(ORDERS, {"id": 3, "email": "x"}, 5, "t").decode()
    other = derive_mappings(snapshot("dsql", "aurora-dsql", ORDERS, table("app.users", list(ORDERS.columns), ("id",))),
                            snapshot("target", PG, TARGET, table("app.users", list(TARGET.columns), ("id",))),
                            MappingConfig(), PG)
    due = [HeldRecord(1, "app.orders", "3", 5, raw, "uq", NOW, 0),
           HeldRecord(2, "app.users", "3", 5, raw.replace('"orders"', '"users"'), "uq", NOW, 0)]
    position = NOW - timedelta(hours=2)
    monkeypatch.setattr(holds_mod.hold, "due", lambda db, limit: list(due))
    monkeypatch.setattr(holds_mod.checkpoint, "load_progress", lambda db: {})
    monkeypatch.setattr(holds_mod.checkpoint, "stream_position", lambda progress: position)
    reloading = [Progress("app.orders", "upsert", None, 0, 0, NOW, NOW, None, "r", "b", "f")]
    monkeypatch.setattr(holds_mod.snapshot_progress, "unfinished", lambda db: reloading)
    applier = FakeApplier()
    applier.retry_result = ApplyResult(rows=1, winners=1, upserts=1, deletes=0, dlq=0, held=0, fragments=0, pieces=1)
    pool: Any = Pool(Db())
    result = holds_mod.HoldRetrier(pool, applier, lambda: other, EncodePolicy()).run_due()
    calls = {tuple(h.table_key for h in live): at for _, live, at, _ in applier.retries}
    assert calls == {("app.users",): position, ("app.orders",): None}
    assert result is not None and (result.rows, result.winners) == (2, 2)
    # Nothing reloads: one retry, as before.
    reloading.clear()
    applier.retries.clear()
    holds_mod.HoldRetrier(pool, applier, lambda: other, EncodePolicy()).run_due()
    assert [(len(live), at) for _, live, at, _ in applier.retries] == [(2, position)]


def test_runs_threshold_leaves_out_a_resyncs_dead_letters(monkeypatch: pytest.MonkeyPatch) -> None:
    """A5: a resync's dead letters must not stop run at policy.dlq_threshold; the resync reports them."""
    seen: list[dict[str, Any]] = []

    def pending(db: Any, **kwargs: Any) -> int:
        seen.append(kwargs)
        return 0

    monkeypatch.setattr(applier_mod.dlq, "pending_count", pending)
    monkeypatch.setattr(applier_mod.dlq, "recent_count", lambda db: 0)
    Applier(Pool(Db()), "owner", lambda: MAPPINGS)._check_dlq_threshold()  # type: ignore[arg-type]
    assert seen == [{"include_snapshot": False}]


def test_the_threshold_error_names_its_commands() -> None:
    with pytest.raises(applier_mod.DlqThresholdExceeded) as raised:
        applier_mod.check_dlq_threshold(applier_mod.DlqThreshold(1, 0.001), 1, 0, 0)
    assert [c.text for c in raised.value.commands] == ["dfr admin dlq", "dfr admin dlq replay --all", "dfr start"]
    assert problems(raised.value.commands) == [] and "dfr" not in (raised.value.action or "")


# --------------------------------------------------------------------------- resume (D43)


class PlanSession:
    def __init__(self, cfg: Any = None) -> None:
        self.db = Db()
        self.dsql = Db()
        self.cfg = cfg
        self.mappings = MAPPINGS


def make_plan(monkeypatch: pytest.MonkeyPatch, rows: dict[str, Progress], *, restart: bool = False,
              reset: Optional[datetime] = None, unfrozen: Optional[datetime] = None,
              chosen: Optional[list[Any]] = None) -> Plan:
    monkeypatch.setattr(admin_tables.lease, "read_state", lambda db: SimpleNamespace(frozen_at=None, held=True))
    monkeypatch.setattr(admin_tables.init_record, "reset_at", lambda db: reset)
    monkeypatch.setattr(admin_tables.markers, "return_to_dsql",
                        lambda db: SimpleNamespace(unfrozen_at=unfrozen) if unfrozen else None)
    monkeypatch.setattr(admin_tables.snapshot_progress, "load", lambda db, key: rows.get(key))
    session: Any = PlanSession()
    return admin_tables.plan_tables(session, chosen or [(ORDERS, MAPPING)], restart=restart,
                                    now=NOW, by="ssm-user", count=False)


def row(key: str = "app.orders", phase: str = "upsert", *, run_id: Optional[str] = "r1",
        age: timedelta = timedelta(hours=1),
        fingerprint: Optional[str] = None, info: Any = ORDERS, mapping: Any = MAPPING) -> Progress:
    at = NOW - age
    fp = fingerprint if fingerprint is not None else snapshot_mod.progress_fingerprint(info, mapping)
    cursor = ["10"] if phase == "upsert" else None
    return Progress(key, phase, cursor, 10, 0, at, at, at if phase == "done" else None, run_id, "ssm-user", fp)


def test_an_unfinished_row_is_resumed_while_that_is_still_correct(monkeypatch: pytest.MonkeyPatch) -> None:
    plan = make_plan(monkeypatch, {"app.orders": row()})
    [t] = plan.tables
    assert t.resume and not t.blockers and plan.run_id == "r1" and plan.adopted


@pytest.mark.parametrize(("change", "reason"), [
    ({"run_id": None}, "it was written by an earlier version"),
    ({"fingerprint": "other:id"}, "the table's mapping or key changed since"),
    ({"age": timedelta(days=9)}, "it is 9 days old"),
    ({"reset": NOW - timedelta(minutes=5)}, "a checkpoint reset at 2026-12-03 08:55 UTC happened since"),
    ({"unfrozen": NOW - timedelta(minutes=5)}, "the unfreeze at 2026-12-03 08:55 UTC"),
])
def test_each_resume_blocker_starts_the_table_over_with_its_item(monkeypatch: pytest.MonkeyPatch,
                                                                 change: dict[str, Any], reason: str) -> None:
    times = {k: change.pop(k) for k in ("reset", "unfrozen") if k in change}
    plan = make_plan(monkeypatch, {"app.orders": row(**change)}, **times)
    [t] = plan.tables
    assert not t.resume and reason in t.blockers
    overwrites, item = admin_tables.preview_report(plan, Words(None), config="").checks[:2]
    assert overwrites.label == "overwrites"                     # CRIT-05: what it replaces comes first
    assert item.state == "warn" and reason in item.detail and "reloaded from the start" in item.detail


def test_a_changed_dsql_key_is_a_changed_print_and_starts_over(monkeypatch: pytest.MonkeyPatch) -> None:
    """A11: a COMPOSITE_KEY table's mapping does not hold the DSQL key; the progress row's print does."""
    recreated = table("app.orders", list(ORDERS.columns), ("email", "id"))
    old = row(fingerprint=snapshot_mod.progress_fingerprint(ORDERS, MAPPING))
    assert table_fingerprint(MAPPING) in old.fingerprint                   # the mapping alone is unchanged
    plan = make_plan(monkeypatch, {"app.orders": old}, chosen=[(recreated, MAPPING)])
    assert plan.tables[0].blockers == ["the table's mapping or key changed since"]


def test_restart_always_starts_over(monkeypatch: pytest.MonkeyPatch) -> None:
    plan = make_plan(monkeypatch, {"app.orders": row()}, restart=True)
    assert not plan.tables[0].resume and not plan.adopted and plan.run_id != "r1"


USERS = table("app.users", list(ORDERS.columns), ("id",))
LINES = table("app.lines", list(ORDERS.columns), ("id",))


def test_one_interrupted_run_is_taken_over_and_its_finished_tables_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    """A9: resuming an interrupted --all does not copy again the tables it had finished."""
    chosen = [(ORDERS, MAPPING), (USERS, MAPPING), (LINES, MAPPING)]
    rows = {"app.orders": row(), "app.users": row("app.users", "done", info=USERS),
            "app.lines": row("app.lines", "done", info=LINES, age=timedelta(days=9))}
    plan = make_plan(monkeypatch, rows, chosen=chosen)
    assert plan.adopted and plan.run_id == "r1"
    assert [(t.key, t.resume, t.skip) for t in plan.tables] == [
        ("app.orders", True, False), ("app.users", False, True), ("app.lines", False, False)]
    assert [t.key for t in plan.work] == ["app.orders", "app.lines"]
    # Two resyncs' rows, or a table without a row: a new run, nothing skipped.
    rows["app.users"] = row("app.users", "done", run_id="r0", info=USERS)
    assert not make_plan(monkeypatch, rows, chosen=chosen).adopted
    assert not make_plan(monkeypatch, {"app.orders": row()}, chosen=chosen).adopted
    # Every table finished: a new resync of the same tables reloads them all.
    done = {k: replace(v, phase="done") for k, v in rows.items()}
    assert not any(t.skip for t in make_plan(monkeypatch, done, chosen=chosen).tables)


def test_a_resumed_row_becomes_the_resyncs_own(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    source(monkeypatch, dsql_ids=[11, 12], target_ids=[])
    store.rows["app.orders"] = row(run_id="r0")
    result = snapshotter(FakeApplier()).table(ORDERS, MAPPING, run_id="r9", by="ops", resume=True)
    assert result.resumed and store.rows["app.orders"].run_id == "r9"
    assert store.events[0] == ("advance", "upsert", ["10"], 0, 0)          # the id written before the reads
    assert not any(e[0] == "start" for e in store.events)


# --------------------------------------------------------------------------- run's mapping (D42)


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def mapping_check(monkeypatch: pytest.MonkeyPatch, published: list[Any], *, held: bool = True) -> tuple[list[str], Any]:
    monkeypatch.setattr(admin_tables.lease, "read_state", lambda db: SimpleNamespace(held=held, owner_id="o1"))
    answers = iter(published)
    last = [None]

    def read(db: Any) -> Any:
        last[0] = next(answers, last[0])
        return last[0]

    asked: list[str] = []
    monkeypatch.setattr(admin_tables.run_mapping, "published", read)
    monkeypatch.setattr(admin_tables.run_mapping, "request_refresh",
                        lambda db, by: asked.append(by) or datetime(2026, 12, 3, 12, 0, 10, tzinfo=timezone.utc))
    clock = Clock()
    return asked, clock


def published(prints: dict[str, str], owner: str = "o1") -> Any:
    return SimpleNamespace(owner=owner, fingerprints=prints)


def test_a_resync_waits_for_the_replicator_to_take_its_mapping(monkeypatch: pytest.MonkeyPatch) -> None:
    import io

    mine = table_fingerprint(MAPPING)
    asked, clock = mapping_check(monkeypatch, [published({"app.orders": "old"}), published({"app.orders": "old"}),
                                               published({"app.orders": mine})])
    out = io.StringIO()
    session: Any = PlanSession()
    admin_tables.await_run_mapping(session, [MAPPING], Words("app.orders"), out=out, clock=clock,
                                   sleep=clock.sleep, by="ssm-user")
    assert asked == ["ssm-user"] and clock.now == 10.0
    # Wrapped at 76 columns (prose_lines), as a longer table name always was.
    assert out.getvalue() == ("waiting for the replicator to take the new mapping of app.orders (asked at\n"
                              "12:00 UTC)\n")


def test_the_same_mapping_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    import io

    asked, clock = mapping_check(monkeypatch, [published({"app.orders": table_fingerprint(MAPPING)})])
    out = io.StringIO()
    session: Any = PlanSession()
    admin_tables.await_run_mapping(session, [MAPPING], Words(None), out=out, clock=clock,
                                   sleep=clock.sleep, by="x")
    assert asked == [] and out.getvalue() == ""


def test_a_run_that_never_takes_the_mapping_is_refused_with_dfr_start(monkeypatch: pytest.MonkeyPatch) -> None:
    """A1: changes after T would be dropped or written without the new columns. dfr restart is an
    old name (S8), and dfr start alone leaves a running run as it is when nothing in the
    configuration changed: the restart is dfr stop, then dfr start."""
    import io

    # A publication of an earlier run (another owner) is not this run's mapping.
    asked, clock = mapping_check(monkeypatch, [published({"app.orders": table_fingerprint(MAPPING)}, owner="o0")])
    with pytest.raises(ReplicatorError) as refused:
        session: Any = PlanSession()
        admin_tables.await_run_mapping(session, [MAPPING], Words(None, chunk_rows=500), out=io.StringIO(),
                                       clock=clock, sleep=clock.sleep, by="x")
    assert refused.value.what == "the replicator still replicates app.orders with an older mapping"
    assert [c.text for c in refused.value.commands] == [
        "dfr stop", "dfr start", "dfr admin resync --tables app.orders --chunk-rows 500"]
    assert clock.now >= admin_tables.MAPPING_WAIT_SECONDS and problems(refused.value.commands, tolerate=()) == []
    assert "restart" not in " ".join(c.text for c in refused.value.commands)


def test_without_a_run_the_resync_compares_with_the_mapping_run_would_start_with(
        monkeypatch: pytest.MonkeyPatch) -> None:
    import io

    from dsql_fallback_replicator.apply import replication

    mapping_check(monkeypatch, [], held=False)
    older = derive_mappings(snapshot("dsql", "aurora-dsql", table("app.orders", [col("id", "int8", nullable=False)],
                                                                  ("id",))),
                            snapshot("target", PG, TARGET), MappingConfig(), PG)
    states = [SimpleNamespace(mappings=older), SimpleNamespace(mappings=MAPPINGS), None]
    monkeypatch.setattr(replication, "catalog_state", lambda cfg, db, **kwargs: (states.pop(0), []))
    session: Any = PlanSession()
    with pytest.raises(ReplicatorError) as refused:
        admin_tables.await_run_mapping(session, [MAPPING], Words("app.orders"), out=io.StringIO(), clock=Clock(),
                                       sleep=lambda s: None, by="x")
    assert [c.text for c in refused.value.commands] == ["dfr admin mapping refresh",
                                                        "dfr admin resync --tables app.orders"]
    for _ in range(2):          # the same mapping; no catalog cache (run's own start says so)
        admin_tables.await_run_mapping(session, [MAPPING], Words(None), out=io.StringIO(), clock=Clock(),
                                       sleep=lambda s: None, by="x")


# --------------------------------------------------------------------------- the read advice (A11)


@pytest.mark.parametrize(("limit", "resumed", "command"), [
    (True, False, "dfr admin resync --tables app.orders --chunk-rows 1000"),
    (True, True, "dfr admin resync --tables app.orders --chunk-rows 1000"),
    (False, True, "dfr admin resync --tables app.orders --restart"),
    (False, False, None),
])
def test_the_read_advice(limit: bool, resumed: bool, command: Optional[str]) -> None:
    """--chunk-rows only for a transaction limit or a timeout; --restart for a resumed table."""
    error = dsql_rows.DsqlReadError("cannot read app.orders from DSQL", why="boom")
    error.limit = limit

    class Failing:
        def table(self, *args: Any, **kwargs: Any) -> TableResult:
            raise error

    t = TablePlan(ORDERS, MAPPING, None, resume=resumed)
    with pytest.raises(dsql_rows.DsqlReadError) as raised:
        admin_tables._one_table(Failing(), t, Plan([t], "r", False, True, "x"), Words(None))  # type: ignore[arg-type]
    texts = [c.text for c in raised.value.commands]
    assert texts == ([command] if command else [])
    assert problems(raised.value.commands) == []


def test_a_key_that_does_not_map_back_names_the_verification() -> None:
    from dsql_fallback_replicator.target.rows import KeyRoundTripError

    class Failing:
        def table(self, *args: Any, **kwargs: Any) -> TableResult:
            raise KeyRoundTripError("id: target value 1.5 does not map back to one DSQL value")

    t = TablePlan(ORDERS, MAPPING, None)
    with pytest.raises(ReplicatorError) as raised:
        admin_tables._one_table(Failing(), t, Plan([t], "r", False, True, "x"), Words(None))  # type: ignore[arg-type]
    assert [c.text for c in raised.value.commands] == ["dfr verify --tables app.orders"]


# --------------------------------------------------------------------------- the run's record and the marker


class Services:
    def __init__(self) -> None:
        self.kill_point = lambda name: None

    def open_target(self, cfg: Any) -> Db:
        return Db()


def run_resync(monkeypatch: pytest.MonkeyPatch, minimal: dict[str, Any], results: list[Any], *,
               tables: Optional[str] = None, skipped: tuple[str, ...] = (),
               records: Optional[list[Any]] = None) -> tuple[int, list[Any], list[Any], str]:
    import io

    records = [] if records is None else records
    marks: list[Any] = []
    monkeypatch.setattr(admin_tables.resync_run, "begin", lambda db, **kw: records.append(("begin", kw))
                        or SimpleNamespace(run_id=kw["run_id"]))
    monkeypatch.setattr(admin_tables.resync_run, "end", lambda db, run_id, *, result: records.append(("end", result)))
    monkeypatch.setattr(admin_tables.markers, "record_rebaselined", lambda db, **kw: marks.append(kw))
    monkeypatch.setattr(admin_tables, "await_run_mapping", lambda *a, **k: None)
    monkeypatch.setattr(admin_tables.target_rows, "install_loaders", lambda db: None)
    answers = iter(results)

    class Fake:
        def __init__(self, **kwargs: Any) -> None:
            pass

        def table(self, info: Any, mapping: Any, **kwargs: Any) -> TableResult:
            answer = next(answers)
            if isinstance(answer, BaseException):
                raise answer
            return answer

    monkeypatch.setattr(admin_tables, "Snapshotter", Fake)
    cfg = ReplicatorConfig.model_validate(minimal)
    session: Any = SimpleNamespace(cfg=cfg, db=Db(), dsql=Db(), dsql_catalog=None, mappings=MAPPINGS,
                                   policy=EncodePolicy())
    keys = ["app.orders", "app.users", *skipped]
    plans = [TablePlan(ORDERS if k == "app.orders" else table(k, list(ORDERS.columns), ("id",)), MAPPING, None,
                       skip=k in skipped, dsql_count=10) for k in keys]
    out = io.StringIO()
    services: Any = Services()
    code = admin_tables._resync(session, services, Plan(plans, "r5", False, True, "ssm-user"),
                                Words(tables), out=out, as_json=False, verbose=False, terminal=False,
                                clock=lambda: 0.0, sleep=lambda s: None, by="ssm-user", config="", unit=None)
    return code, records, marks, out.getvalue()


def test_a_full_resync_with_nothing_held_records_rebaselined(monkeypatch: pytest.MonkeyPatch,
                                                            minimal: dict[str, Any]) -> None:
    code, records, marks, text = run_resync(monkeypatch, minimal, [TableResult("app.orders"), TableResult("app.users")],
                                            skipped=("app.lines",))
    assert code == ExitCode.OK and marks == [{"by": "ssm-user", "tables": 3}]
    assert records[0] == ("begin", {"run_id": "r5", "by": "ssm-user",
                                    "tables": ["app.orders", "app.users", "app.lines"],
                                    "estimates": {"app.orders": 10, "app.users": 10}, "unit": None,
                                    "session": None})
    assert records[1:] == [("end", "done")]
    assert text.splitlines()[:4] == ["done: 3 tables equal DSQL as of their read", "", "next: [host] check them:",
                                     "    dfr verify"]


@pytest.mark.parametrize("missing", [TableResult("app.users", held=1), TableResult("app.users", dead_letters=1),
                                     TableResult("app.users", delete_dead_letters=1)])
def test_a_held_row_or_a_dead_letter_records_no_rebaselined(monkeypatch: pytest.MonkeyPatch, minimal: dict[str, Any],
                                                            missing: TableResult) -> None:
    code, _, marks, text = run_resync(monkeypatch, minimal, [TableResult("app.orders"), missing])
    # No [code] on the default screen (the 2026-12-18 skeleton): line 1 says rows are missing.
    assert code == ExitCode.OK and marks == []
    assert text.startswith("done: 1 of 2 tables has rows not on the target yet\n  ! app.users: ")
    assert text.endswith("\n\nnext: [host] see them:\n" + ("    dfr status --verbose\n" if missing.held else
                                                           "    dfr admin dlq\n"))


def test_named_tables_record_no_rebaselined(monkeypatch: pytest.MonkeyPatch, minimal: dict[str, Any]) -> None:
    _, _, marks, _ = run_resync(monkeypatch, minimal, [TableResult("app.orders"), TableResult("app.users")],
                                tables="app.orders,app.users")
    assert marks == []


@pytest.mark.parametrize(("error", "result"), [
    (admin_tables.lease.FrozenError("replication is frozen by rollback"), "stopped: replication frozen by rollback"),
    (ReplicatorError("the connection to DSQL was lost"), "stopped: the connection to DSQL was lost"),
    (RuntimeError("bug"), "stopped: RuntimeError (see the log)"),
])
def test_the_resyncs_record_ends_with_what_stopped_it(monkeypatch: pytest.MonkeyPatch, minimal: dict[str, Any],
                                                      error: BaseException, result: str) -> None:
    records: list[Any] = []
    with pytest.raises(type(error)):
        run_resync(monkeypatch, minimal, [error], records=records)
    assert records[-1] == ("end", result)


def test_ctrl_c_ends_the_record_and_says_how_to_go_on(monkeypatch: pytest.MonkeyPatch,
                                                      minimal: dict[str, Any]) -> None:
    records: list[Any] = []
    code, _, marks, text = run_resync(monkeypatch, minimal, [TableResult("app.orders"), KeyboardInterrupt()],
                                      records=records)
    assert code == ExitCode.INTERRUPTED and records[-1] == ("end", "stopped: interrupted") and marks == []
    # A stop's screen (the 2026-12-18 skeleton): what is done and what is left, by name, then the
    # same command to go on from there.
    assert text.splitlines() == ["stopped (Ctrl-C): 1 of 2 tables reloaded", "  done   app.orders", "  to do  app.users",
                                 "", "next: [host] to go on from there, run it again:", "    dfr admin resync --all"]


def test_ctrl_c_of_a_restart_goes_on_without_restart(monkeypatch: pytest.MonkeyPatch, minimal: dict[str, Any]) -> None:
    """--restart again would start every table over: going on is the same command without it."""
    import io

    monkeypatch.setattr(admin_tables.resync_run, "begin", lambda db, **kw: SimpleNamespace(run_id=kw["run_id"]))
    monkeypatch.setattr(admin_tables.resync_run, "end", lambda db, run_id, *, result: None)
    monkeypatch.setattr(admin_tables.target_rows, "install_loaders", lambda db: None)
    monkeypatch.setattr(admin_tables, "await_run_mapping", lambda *a, **k: None)

    class Fake:
        def __init__(self, **kwargs: Any) -> None:
            pass

        def table(self, *args: Any, **kwargs: Any) -> TableResult:
            raise KeyboardInterrupt

    monkeypatch.setattr(admin_tables, "Snapshotter", Fake)
    session: Any = SimpleNamespace(cfg=ReplicatorConfig.model_validate(minimal), db=Db(), dsql=Db(),
                                   dsql_catalog=None, mappings=MAPPINGS, policy=EncodePolicy())
    out = io.StringIO()
    services: Any = Services()
    code = admin_tables._resync(session, services, Plan([TablePlan(ORDERS, MAPPING, None)], "r5", False, True, "x"),
                                Words("app.orders", restart=True), out=out, as_json=False, verbose=False,
                                terminal=False, clock=lambda: 0.0, sleep=lambda s: None, by="x", config="",
                                unit=None)
    assert code == ExitCode.INTERRUPTED
    assert out.getvalue().splitlines()[-1] == "    dfr admin resync --tables app.orders"
