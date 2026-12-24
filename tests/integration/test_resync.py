# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``admin resync`` against real databases (task 10.1; requirements 12-1~6, 19-11~13; design §12;
D43, D45: the preview exits 0, the delete phase first, holds settled at the table's end, an
interrupted resync resumed only while that is still correct)."""

from __future__ import annotations

import io
import json
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.apply.applier import SimulatedCrash
from dsql_fallback_replicator.cli.admin_tables import run_snapshot
from dsql_fallback_replicator.cli.verify_cmd import run_verify
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import lease, run_mapping, snapshot_progress, verify_log
from dsql_fallback_replicator.source import dsql_rows
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis

from ..unit.cdc_records import change
from .conftest import KINESIS_CREATED, DbTarget, FakeDsql, make_services, open_db
from .test_run_replication import drop, dsql_of, prepare
from .test_supervisor_run import FAST, run_with

pytestmark = pytest.mark.integration


def dsql_sql(schema: str, *statements: str) -> None:
    db = dsql_of(schema)()
    try:
        for statement in statements:
            db.execute(statement)
        db.commit()
    finally:
        db.close()


def target_sql(target: DbTarget, *statements: str) -> None:
    db = open_db(target)
    try:
        for statement in statements:
            db.execute(statement)
        db.commit()
    finally:
        db.close()


def services(target: DbTarget, schema: str, **kwargs: Any) -> Any:
    return make_services(target, dsql=FakeDsql(standin=dsql_of(schema)), **kwargs)


def q(target: DbTarget, schema: str, table: str) -> str:
    return f"`{schema}`.`{table}`" if target.engine == "aurora-mysql" else f'"{schema}".{table}'


def seed_orders(schema: str, ids: range) -> None:
    dsql_sql(schema, f'INSERT INTO "{schema}".orders (id, qty, note, price, placed) VALUES '
             + ", ".join(f"({i}, {i * 10}, 'n{i}', {i}.25, '2026-11-01 12:00:{i % 60:02d}+00')" for i in ids))


def snapshot(target: DbTarget, schema: str, cfg: Any, *, tables: Optional[str] = "", chunk_rows: int = 4,
             restart: bool = False, yes: bool = True, verbose: bool = True, **service_args: Any) -> tuple[int, str]:
    """The resync, in the foreground (no terminal here), with --verbose: every table's line. The
    text comes back with its lines joined (a long label puts its text on the next line)."""
    out = io.StringIO()
    code = run_snapshot(cfg, services(target, schema, **service_args),
                        tables=f"{schema}.orders" if tables == "" else tables, chunk_rows=chunk_rows, restart=restart,
                        out=out, yes=yes, verbose=verbose)
    return code, flat(out.getvalue())


def flat(text: str) -> str:
    return " ".join(text.split())


def progress_of(target: DbTarget, key: str) -> Any:
    db = open_db(target)
    try:
        return snapshot_progress.load(db, key)
    finally:
        db.rollback()
        db.close()


def holds_and_letters(target: DbTarget) -> tuple[int, int]:
    db = open_db(target)
    try:
        held = db.fetchone(f"SELECT count(*) FROM {db.dialect.meta('hold')}")[0]
        letters = db.fetchone(f"SELECT count(*) FROM {db.dialect.meta('dlq')}")[0]
        db.rollback()
        return int(held), int(letters)
    finally:
        db.close()


def users_state(target: DbTarget, schema: str) -> dict[int, str]:
    db = open_db(target)
    try:
        rows = db.fetchall(f"SELECT id, email FROM {q(target, schema, 'users')}")
        db.rollback()
        return {int(i): e for i, e in rows}
    finally:
        db.close()


def run_took_its_mapping(target: DbTarget, table_key: str) -> bool:
    """run holds the lease and has published the mapping it applies ``table_key`` with (D42)."""
    db = open_db(target)
    try:
        state = lease.read_state(db)
        published = run_mapping.published(db)
        db.rollback()
    finally:
        db.close()
    return (state.held and published is not None and published.owner == state.owner_id
            and table_key in published.fingerprints)


def verify(target: DbTarget, schema: str, cfg: Any, **kwargs: Any) -> tuple[int, dict[str, Any]]:
    out = io.StringIO()
    args = {"tables": f"{schema}.orders", "chunk_rows": 4, "rps": 1000.0, "as_of_replicated": False, "extra": True}
    args.update(kwargs)
    code = run_verify(cfg, services(target, schema), out=out, as_json=True, **args)
    return code, json.loads(out.getvalue())


def full_state(target: DbTarget, schema: str) -> dict[int, tuple[Any, ...]]:
    db = open_db(target)
    try:
        rows = db.fetchall(f"SELECT id, qty, note, price FROM {q(target, schema, 'orders')}")
        db.rollback()
        return {int(r[0]): (int(r[1]), r[2], str(r[3])) for r in rows}
    finally:
        db.close()


# --------------------------------------------------------------------------- snapshot


def test_snapshot_without_yes_shows_what_it_would_overwrite_and_changes_nothing(target: DbTarget) -> None:
    """It used to overwrite and delete target rows on the first run, while verify's own
    hint pointed at it: a column the migration had left out (NULL in DSQL) would have been nulled
    on the target. Without a terminal the preview is a dry run that exits 2 (D14; exit 2 since the
    benchmark review, rank 10)."""
    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 4))
        target_sql(target, f"INSERT INTO {q(target, schema, 'orders')} (id, qty, note) VALUES (1, 10, 'kept'), "
                           "(50, 1, 'only on the target')")
        before = full_state(target, schema)
        code, text = snapshot(target, schema, cfg, yes=False, verbose=False)
        assert code == ExitCode.CONFIG_ERROR
        # Line 1 the dry run and why, the preview's verdict under it (the 2026-12-18 skeleton).
        assert text.startswith(f"dry run: nothing changed (no terminal to ask in) resync would replace {schema}.orders "
                               "with DSQL's rows (about 3 rows); replication is not running"), text
        # The command to run, whole (D108).
        # The question's words: app_<8 hex>.orders makes it pass its cap, so the table is counted.
        assert (f"next: [host] overwrite 1 table on the target: dfr admin resync --tables "
                f"{schema}.orders --chunk-rows 4 --yes") in text
        code, text = snapshot(target, schema, cfg, yes=False)
        assert f"{schema}.orders DSQL 3 rows · target 2 rows" in text
        assert "NULLs included" in text and "deletes the target rows DSQL does not have" in text
        assert full_state(target, schema) == before
        assert progress_of(target, f"{schema}.orders") is None
    finally:
        drop(target, schema)


def test_snapshot_copies_rows_and_removes_rows_dsql_no_longer_has(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 11))
        target_sql(target, f"INSERT INTO {q(target, schema, 'orders')} (id, qty, note) VALUES (5, 0, 'stale'), "
                           "(50, 1, 'gone'), (51, 1, 'gone')")
        code, text = snapshot(target, schema, cfg)
        assert code == ExitCode.OK, text
        assert f"✓ {schema}.orders 10 rows copied · 2 deleted · " in text
        assert text.startswith("done: 1 table equals DSQL as of its read")
        assert f"next: [host] check it: dfr verify --tables {schema}.orders" in text
        assert full_state(target, schema) == {i: (i * 10, f"n{i}", f"{i}.25") for i in range(1, 11)}
        db = open_db(target)
        try:
            progress = snapshot_progress.load(db, f"{schema}.orders")
            tombstones = db.fetchall(f"SELECT pk FROM {db.dialect.meta('watermark')} WHERE table_key = %s AND deleted",
                                     (f"{schema}.orders",))
            db.rollback()
        finally:
            db.close()
        assert progress is not None and progress.phase == "done" and progress.completed_at is not None
        assert (progress.rows_upserted, progress.rows_deleted) == (10, 2)
        assert not progress.legacy and progress.by
        assert sorted(r[0] for r in tombstones) == ["50", "51"]
        # Verify agrees, and records the last-known-good time.
        code, report = verify(target, schema, cfg)
        assert code == ExitCode.OK and report["ok"], report
        table = report["tables"][0]
        counts = (table["dsql_rows"], table["target_rows"], table["rows_checked"], table["keys_checked"])
        assert counts == (10, 10, 10, 10)
        db = open_db(target)
        try:
            entry = verify_log.entries(db)[f"{schema}.orders"]
            db.rollback()
        finally:
            db.close()
        assert entry.last_match_at is not None and entry.last_match_ts_ns and not entry.mismatching
    finally:
        drop(target, schema)


def test_interrupted_snapshot_resumes_without_repeating_chunks(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 11))
        commits = {"n": 0}

        def crash_on_third(name: str) -> None:
            if name == "before_commit":
                commits["n"] += 1
                if commits["n"] == 3:
                    raise SimulatedCrash("before_commit")

        with pytest.raises(SimulatedCrash):
            snapshot(target, schema, cfg, kill_point=crash_on_third)
        db = open_db(target)
        try:
            progress = snapshot_progress.load(db, f"{schema}.orders")
            db.rollback()
        finally:
            db.close()
        # The delete phase first (one commit on an empty target), then two chunks of four.
        assert progress is not None and progress.phase == "upsert" and progress.rows_upserted == 4
        assert sorted(full_state(target, schema)) == list(range(1, 5))
        code, text = snapshot(target, schema, cfg, yes=False, verbose=False)
        assert "an interrupted resync (started " in text and "upsert phase) is resumed after key 4" in text, text
        code, text = snapshot(target, schema, cfg)
        assert code == ExitCode.OK and "6 rows copied · 0 deleted" in text and "(resumed)" in text, text
        assert sorted(full_state(target, schema)) == list(range(1, 11))
    finally:
        drop(target, schema)


def test_snapshot_next_to_run_never_deletes_a_newer_insert(target: DbTarget) -> None:
    """12-6-1-1: a row inserted in DSQL after T is applied by run with a commit time above T; the
    snapshot's delete (tombstone at T) must not remove it, whichever commits first."""
    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 6))
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        future = (time.time_ns() + 3600 * 1_000_000_000)
        late = {"id": 99, "qty": 7, "note": "late", "price": "1.00", "placed": None}
        kinesis.put(change(f"{schema}.orders", "c", late, future, tx="tlate", record_id="late"))
        result: dict[str, Any] = {}

        def done() -> bool:
            if 99 in full_state(target, schema) and "snapshot" not in result:
                # run applied the insert; DSQL (the stand-in) does not have row 99 at the snapshot's read.
                result["snapshot"] = snapshot(target, schema, cfg)
            return "snapshot" in result

        code, error, logs = run_with(cfg, make_services(target, kinesis=kinesis, job_intervals=FAST), done)
        assert error is None and code == ExitCode.OK, logs[-2000:]
        snap_code, text = result["snapshot"]
        assert snap_code == ExitCode.OK and "0 deleted · 1 kept (the replicator changed them later)" in text, text
        state = full_state(target, schema)
        assert state[99] == (7, "late", "1.00") and sorted(state) == [1, 2, 3, 4, 5, 99]

        # The other order: the snapshot deletes first, then the newer insert arrives and wins.
        target_sql(target, f"INSERT INTO {q(target, schema, 'orders')} (id, qty, note) VALUES (77, 1, 'x')")
        code, text = snapshot(target, schema, cfg)
        assert "1 deleted" in text and 77 not in full_state(target, schema)
        kinesis.put(change(f"{schema}.orders", "c", {**late, "id": 77}, future, tx="t77", record_id="77"))
        code, error, logs = run_with(cfg, make_services(target, kinesis=kinesis, job_intervals=FAST),
                                     lambda: 77 in full_state(target, schema))
        assert error is None and full_state(target, schema)[77] == (7, "late", "1.00")
    finally:
        drop(target, schema)


@pytest.mark.parametrize("clock_skew_ns, kept", [(0, True), (6_000_000_000, False)])
def test_t_must_not_be_later_than_the_read(target: DbTarget, monkeypatch: pytest.MonkeyPatch, clock_skew_ns: int,
                                           kept: bool) -> None:
    """Design §12: a change committed between the read and a too-late T loses to the snapshot.

    The default rule (T before the read, minus a margin) keeps it; a T five seconds after the read
    reproduces the loss, which is why T is read before the read transaction."""
    from dsql_fallback_replicator.snapshot import snapshot as snapshot_module

    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 3))
        real_now = dsql_rows.now_ns
        # T read six seconds late: five seconds after the read once the one-second margin is taken off.
        monkeypatch.setattr(snapshot_module.dsql_rows, "now_ns", lambda db: real_now(db) + clock_skew_ns)
        db = dsql_of(schema)()
        try:
            read_time = real_now(db)
        finally:
            db.close()
        code, text = snapshot(target, schema, cfg)
        assert code == ExitCode.OK
        # DSQL committed an update one second after the snapshot's read; its CDC record arrives now.
        update = {"id": 1, "qty": 999, "note": "after the read", "price": "1.25", "placed": None}
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        kinesis.put(change(f"{schema}.orders", "u", update, read_time + 1_000_000_000, tx="tu", record_id="u"))
        run_with(cfg, make_services(target, kinesis=kinesis, job_intervals=FAST), lambda: False, timeout=3)
        assert (full_state(target, schema)[1][0] == 999) is kept
    finally:
        drop(target, schema)


def test_snapshot_refuses_tables_it_cannot_reload(target: DbTarget) -> None:
    from dsql_fallback_replicator.errors import ReplicatorError

    schema, cfg = prepare(target)
    try:
        with pytest.raises(ReplicatorError, match="cannot be reloaded") as info:
            snapshot(target, schema, cfg, tables=f"{schema}.nope,{schema}.orders")
        assert f"{schema}.nope: not a DSQL table" in (info.value.why or "")
    finally:
        drop(target, schema)


def test_snapshot_refuses_mysql_triggers_that_would_fire(mysql_target: DbTarget) -> None:
    from dsql_fallback_replicator.target.triggers import TriggerGuardError

    schema, cfg = prepare(mysql_target)
    try:
        target_sql(mysql_target, f"CREATE TRIGGER `{schema}`.orders_bi BEFORE INSERT ON `{schema}`.orders "
                                 "FOR EACH ROW SET NEW.qty = NEW.qty + 1")
        with pytest.raises(TriggerGuardError):
            snapshot(mysql_target, schema, cfg)
        code, _ = verify(mysql_target, schema, cfg)            # read-only: still allowed
        assert code == ExitCode.OK
    finally:
        drop(mysql_target, schema)


# --------------------------------------------------------------------------- D45, D43 (A2, A5, A9)


def test_the_delete_phase_frees_a_unique_value_before_dsqls_row_needs_it(target: DbTarget) -> None:
    """A5: the target holds id=5 with email x, DSQL holds id=9 with email x and no id=5. Upserts
    first held id=9 behind id=5's value until the hold timed out to the DLQ; the delete phase now
    runs first. With run alive (its hold retrier and its threshold next to the resync)."""
    schema, cfg = prepare(target)
    try:
        dsql_sql(schema, f'INSERT INTO "{schema}".users (id, email, name) VALUES (9, \'x@x\', \'new\'), '
                         "(10, 'y@x', 'other')")
        target_sql(target, f"INSERT INTO {q(target, schema, 'users')} (id, email, name) VALUES (5, 'x@x', 'stale')")
        result: dict[str, Any] = {}

        def done() -> bool:
            # Only once run holds the lease and has published the mapping it applies with: before
            # that the resync would print that it waits for run to take the new mapping (D42).
            if not run_took_its_mapping(target, f"{schema}.users"):
                return False
            if "snapshot" not in result:
                result["snapshot"] = snapshot(target, schema, cfg, tables=f"{schema}.users")
            return True

        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        code, error, logs = run_with(cfg, make_services(target, kinesis=kinesis, job_intervals=FAST,
                                                        dsql=FakeDsql(standin=dsql_of(schema))), done)
        assert error is None and code == ExitCode.OK, logs[-2000:]
        assert "snapshot" in result, "run never published its mapping: " + logs[-2000:]
        snap_code, text = result["snapshot"]
        assert snap_code == ExitCode.OK and text.startswith("done: 1 table equals DSQL"), text
        assert f"✓ {schema}.users 2 rows copied · 1 deleted" in text and "held" not in text
        assert users_state(target, schema) == {9: "x@x", 10: "y@x"}
        assert holds_and_letters(target) == (0, 0)
    finally:
        drop(target, schema)


def test_a_value_freed_in_a_later_chunk_is_settled_at_the_tables_end(target: DbTarget) -> None:
    """D45: DSQL's id=3 takes x, which the target's id=5 gives up only in the next chunk (DSQL's id=5
    has y): id=3 is held across the chunks, then retried once at the table's end and written."""
    schema, cfg = prepare(target)
    try:
        dsql_sql(schema, f'INSERT INTO "{schema}".users (id, email, name) VALUES (1, \'a@x\', \'a\'), '
                         "(3, 'x@x', 'c'), (5, 'y@x', 'e')")
        target_sql(target, f"INSERT INTO {q(target, schema, 'users')} (id, email, name) VALUES (5, 'x@x', 'e')")
        code, text = snapshot(target, schema, cfg, tables=f"{schema}.users", chunk_rows=2)
        assert code == ExitCode.OK and text.startswith("done: 1 table equals DSQL"), text
        assert users_state(target, schema) == {1: "a@x", 3: "x@x", 5: "y@x"}
        assert holds_and_letters(target) == (0, 0)
    finally:
        drop(target, schema)


def test_a_value_still_taken_at_the_end_is_an_item_and_its_hold_starts_its_timeout_again(target: DbTarget) -> None:
    """A4: a row a UNIQUE value still blocks is counted as held, never as kept, and there is no ✓."""
    schema, cfg = prepare(target)
    try:
        dsql_sql(schema, f'INSERT INTO "{schema}".users (id, email, name) VALUES (3, \'x@x\', \'c\')')
        # The target's id=5 keeps x: DSQL still has id=5 (another value), the delete phase leaves it.
        dsql_sql(schema, f'INSERT INTO "{schema}".users (id, email, name) VALUES (5, \'x@x2\', \'e\')')
        target_sql(target, f"INSERT INTO {q(target, schema, 'users')} (id, email, name) VALUES (5, 'x@x', 'e')")
        db = open_db(target)
        try:
            d = db.dialect
            # run changed id=5 after any T (a newer watermark): the resync's row for id=5 loses.
            db.execute(f"INSERT INTO {d.meta('watermark')} (table_key, pk, ts_ns, deleted, writer_tag) "
                       f"VALUES (%s, '5', %s, {'0' if d.is_mysql else 'false'}, 'run')",
                       (f"{schema}.users", time.time_ns() + 3600 * 1_000_000_000))
            db.commit()
        finally:
            db.close()
        code, text = snapshot(target, schema, cfg, tables=f"{schema}.users")
        assert code == ExitCode.OK, text
        assert "1 table has rows not on the target yet" in text and "1 row held" in text, text
        assert "[resync_incomplete]" in text and "✓" not in text
        assert holds_and_letters(target)[0] == 1
        db = open_db(target)
        try:
            row = db.fetchone(f"SELECT attempts, {db.dialect.seconds_since('held_since')} FROM "
                              f"{db.dialect.meta('hold')}")
            db.rollback()
        finally:
            db.close()
        assert row is not None and int(row[0]) == 0 and float(row[1]) < 60
    finally:
        drop(target, schema)


def test_an_interrupted_all_goes_on_without_copying_the_finished_tables_again(target: DbTarget) -> None:
    """A9: the tables the interrupted resync finished are skipped; the one it was in resumes."""
    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 11))
        dsql_sql(schema, f'INSERT INTO "{schema}".users (id, email, name) VALUES (1, \'a@x\', \'a\'), '
                         "(2, 'b@x', 'b'), (3, 'c@x', 'c')")

        def crash_in_users(name: str) -> None:
            if name == "before_commit":
                found = progress_of(target, f"{schema}.users")
                if found is not None and found.phase == "upsert":
                    raise SimulatedCrash("before_commit")

        with pytest.raises(SimulatedCrash):
            snapshot(target, schema, cfg, tables=None, kill_point=crash_in_users)
        orders = progress_of(target, f"{schema}.orders")
        assert orders is not None and orders.finished
        assert progress_of(target, f"{schema}.users").phase == "upsert"
        code, text = snapshot(target, schema, cfg, tables=None)
        assert code == ExitCode.OK, text
        assert progress_of(target, f"{schema}.orders").completed_at == orders.completed_at
        assert progress_of(target, f"{schema}.users").finished
        assert "done in the interrupted resync" in text and "(resumed)" in text, text
        assert text.startswith("done: 3 tables equal DSQL as of their read"), text
        assert users_state(target, schema) == {1: "a@x", 2: "b@x", 3: "c@x"}
    finally:
        drop(target, schema)


def test_a_progress_row_older_than_a_checkpoint_reset_is_reloaded_from_the_start(
        target: DbTarget, monkeypatch: pytest.MonkeyPatch) -> None:
    """A2: run did not replicate without a gap since the interruption: resuming would leave the
    rows before the cursor as they were. The preview says why."""
    from dsql_fallback_replicator.cli import admin_tables

    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 11))
        commits = {"n": 0}

        def crash_on_third(name: str) -> None:
            if name == "before_commit":
                commits["n"] += 1
                if commits["n"] == 3:
                    raise SimulatedCrash("before_commit")

        with pytest.raises(SimulatedCrash):
            snapshot(target, schema, cfg, kill_point=crash_on_third)
        # Behind the resync's back, a row it had copied changes on the target.
        target_sql(target, f"UPDATE {q(target, schema, 'orders')} SET qty = -1 WHERE id = 1")
        reset = datetime.now(timezone.utc) + timedelta(seconds=1)
        monkeypatch.setattr(admin_tables.init_record, "reset_at", lambda db: reset)
        code, text = snapshot(target, schema, cfg, yes=False, verbose=False)
        assert "is not resumed: a checkpoint reset at" in text and "reloaded from the start" in text, text
        code, text = snapshot(target, schema, cfg)
        assert code == ExitCode.OK and "10 rows copied" in text and "(resumed)" not in text, text
        assert full_state(target, schema)[1][0] == 10
    finally:
        drop(target, schema)
