# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The re-check of continuous verification against real databases (D94): it reads the checkpoint,
the kept keys' watermarks and their holds in one snapshot, after real batches moved them; and a
compare pairs each row with the watermark it had, though a batch commits between the two reads."""

from __future__ import annotations

import logging
import threading
from datetime import timedelta
from typing import Any

import pytest

from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.meta import checkpoint, hold
from dsql_fallback_replicator.source.kinesis import ShardInfo
from dsql_fallback_replicator.supervisor import verify
from dsql_fallback_replicator.supervisor.verify import (ContinuousVerifier, ExpectedRow, Suspect, TableVerifier,
                                                        VerifySettings)
from dsql_fallback_replicator.target import rows as target_rows
from dsql_fallback_replicator.target.db import TargetDb

from ..unit.cdc_records import change
from .apply_env import ME, T0, ApplyEnv, apply_env, dsql_tables
from .conftest import DbTarget, open_db

pytestmark = pytest.mark.integration

PARENT, CHILD = "shardId-000000000001", "shardId-000000000002"


def order(env: ApplyEnv, id_: int, ts: int, qty: int) -> bytes:
    return change(f"{env.schema}.orders", "u", {"id": id_, "qty": qty, "note": f"n{qty}", "price": "1.50",
                                                "placed": 1_762_000_000_000_000}, ts, tx=f"tx{ts}", record_id=f"r{ts}")


READ_NS = 35        # the DSQL time before the pass's read: changes up to it were in the read


def table_verifier(env: ApplyEnv, db: TargetDb) -> TableVerifier:
    info = next(t for t in dsql_tables(env.schema) if t.name == "orders")
    return TableVerifier(dsql=db, target=db, info=info, mapping=env.mappings.tables[info.key],
                         mappings=env.mappings, engine=env.engine, policy=EncodePolicy(), keep_suspects=10)


def counted(env: ApplyEnv, db: TargetDb) -> TableVerifier:
    """A pass that counted rows 1 and 2 as different at T0 + 2 s, with their watermarks then."""
    verifier = table_verifier(env, db)
    verifier.report.different, verifier.report.columns, verifier.report.ranges = 2, {"qty": 2}, [[None, "2"]]
    verifier.suspects = [Suspect("different", "1", (10, False), READ_NS, ("qty",), 0),
                         Suspect("different", "2", (20, False), READ_NS, ("qty",), 0)]
    verifier.last_found_at = T0 + timedelta(seconds=2)
    return verifier


def continuous(target: DbTarget) -> ContinuousVerifier:
    verifier = ContinuousVerifier(settings=VerifySettings(3600, 100, 1000.0), open_dsql=lambda: open_db(target),
                                  open_target=lambda: open_db(target), catalogs=lambda: None, engine=target.engine,
                                  policy=EncodePolicy(), lagging=lambda: False, stop=threading.Event(),
                                  log=logging.getLogger("dsql_fallback_replicator.test_verify_recheck"))
    verifier.RECHECK_DELAY_SECONDS = 5.0       # type: ignore[misc]   # due: T0 + 7 s, long past
    verifier.RECHECK_TIMEOUT_SECONDS = 0.5     # type: ignore[misc]
    verifier.RECHECK_POLL_SECONDS = 0.05       # type: ignore[misc]
    return verifier


def test_recheck_reads_checkpoint_and_watermarks_in_one_snapshot(target: DbTarget,
                                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    with apply_env(target) as env:
        env.applier.apply(env.batch(order(env, 1, 10, 1), order(env, 2, 20, 2)))      # arrive T0 + 1 s, + 2 s
        db = open_db(target)
        try:
            verify._one_snapshot_per_transaction(db)      # as ContinuousVerifier._round does
            verifier = continuous(target)
            # Row 1 replicated again (arrives T0 + 10 s, committed in DSQL before the read); row 2
            # untouched since the pass.
            env.applier.apply(env.batch(order(env, 1, 30, 3), first_seq=10))
            # Two passes re-checked together (tables set aside, D94): one snapshot, each its own keys.
            first, twin = counted(env, db), counted(env, db)
            outcome, same = verifier._recheck([first, twin], db)
            assert outcome.done and outcome.caught_up and outcome.due == T0 + timedelta(seconds=7)
            assert same == outcome
            for report in (first.report, twin.report):
                assert (report.different, report.rechecked, report.cleared, report.not_rechecked) == (1, 2, 1, 0)
                assert report.samples == ["2 (different: qty)"] and report.columns == {"qty": 1}
            assert verifier.state()["rechecking"] is None

            # A batch committed after the checkpoint read is not seen: the watermarks come from
            # the checkpoint's snapshot, on both engines.
            real = checkpoint.applied_through

            def then_a_batch(progress: Any) -> Any:
                env.applier.apply(env.batch(order(env, 2, 40, 4), first_seq=20))
                return real(progress)

            monkeypatch.setattr(checkpoint, "applied_through", then_a_batch)
            second = counted(env, db)
            second.suspects[0] = Suspect("different", "1", (30, False), READ_NS, ("qty",), 0)
            assert verifier._recheck([second], db)[0].done
            assert (second.report.different, second.report.cleared) == (2, 0)
            monkeypatch.setattr(checkpoint, "applied_through", real)
            # Row 2's change of ts 40 came after the read: rewritten, not known; row 1 stays.
            third = counted(env, db)
            third.suspects[0] = Suspect("different", "1", (30, False), READ_NS, ("qty",), 0)
            assert verifier._recheck([third], db)[0].done
            assert (third.report.different, third.report.cleared, third.report.changed_again) == (1, 0, 1)
            assert third.report.samples == ["1 (different: qty)"]

            # A live hold (a newer change of row 1 held by a UNIQUE conflict) is not known either.
            table_key = env.mappings.tables[f"{env.schema}.orders"].target_key
            hold.insert(env.db, [(table_key, "1", 50, "{}", "orders_note_key")])
            env.db.commit()
            held = counted(env, db)
            held.suspects[0] = Suspect("different", "1", (30, False), READ_NS, ("qty",), 0)
            held.suspects.pop()
            assert not verifier._recheck([held], db)[0].done
            assert (held.report.different, held.report.held) == (0, 1)
            # Once a newer change is applied the hold is superseded: no longer a hold, and the
            # watermark moved after the read.
            env.applier.apply(env.batch(order(env, 1, 60, 6), first_seq=30))
            assert verify._live_holds(db, table_key, ["1"]) == set()
            db.rollback()
            # A watermark GC deleted has not moved: the difference stays.
            d = env.db.dialect
            env.db.execute(f"DELETE FROM {d.meta('watermark')} WHERE table_key = %s AND pk = %s", (table_key, "2"))
            env.db.commit()
            gone = counted(env, db)
            gone.suspects.pop(0)
            assert verifier._recheck([gone], db)[0].done
            assert (gone.report.different, gone.report.samples) == (1, ["2 (different: qty)"])

            # A closed shard whose children are not in the checkpoint yet: not known, nothing recorded.
            checkpoint.ensure_shards(env.db, [ShardInfo(PARENT, None, None, "0", "9")])
            checkpoint.advance(env.db, PARENT, ME.owner_id, sequence_number="9", last_ts_ns=None,
                               last_arrival_at=T0 + timedelta(seconds=20), caught_up_at=None, closed=True)
            env.db.commit()
            gave_up = verifier._recheck([counted(env, db)], db)[0]
            assert not gave_up.done and gave_up.behind == (PARENT,)
            # Its child is listed but not read yet: still not known.
            checkpoint.ensure_shards(env.db, [ShardInfo(CHILD, PARENT, None, "10", None)])
            assert verifier._recheck([counted(env, db)], db)[0].behind == (CHILD,)
            # Once the child has been read to its tip, every shard is past the due time.
            checkpoint.advance(env.db, CHILD, ME.owner_id, sequence_number=None, last_ts_ns=None,
                               last_arrival_at=None, caught_up_at=T0 + timedelta(seconds=30), closed=False)
            env.db.commit()
            assert verifier._recheck([counted(env, db)], db)[0].done
        finally:
            db.close()


def test_a_compare_reads_rows_and_watermarks_in_one_snapshot(target: DbTarget, monkeypatch: pytest.MonkeyPatch) -> None:
    """A compare reads the rows, then their watermarks. A batch that commits between the two must
    not pair the old row with its new watermark: the re-check would find that watermark
    unchanged and record lag as a difference. Continuous verification's session is REPEATABLE
    READ; PostgreSQL's default, READ COMMITTED, would read the batch's watermark."""
    with apply_env(target) as env:
        env.applier.apply(env.batch(order(env, 1, 10, 1)))
        db = open_db(target)
        try:
            verify._one_snapshot_per_transaction(db)
            verifier = table_verifier(env, db)
            real = target_rows.read_by_key

            def then_a_batch(*args: Any, **kwargs: Any) -> Any:
                found = real(*args, **kwargs)
                env.applier.apply(env.batch(order(env, 1, 30, 3), first_seq=10))     # another connection
                return found

            monkeypatch.setattr(target_rows, "read_by_key", then_a_batch)
            row = ExpectedRow("1", (1,), ("id", "qty"), (1, 999))
            [(_, differ, mark)] = verifier._compare([row], 10**18)
            assert differ == ["qty"] and mark == (10, False)           # the row's watermark, not the batch's
            assert env.watermark("orders", "1") == (30, False)
        finally:
            db.close()
