# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Appendix A, records the target rejects or that arrive out of order: poison records and the DLQ,
the same key on two workers, a snapshot next to run, FK and UNIQUE order inversions, CHECK and
NOT NULL violations, triggers, and changes that arrive after a cut back."""

from __future__ import annotations

import io
import json
import random
import time
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator.apply.applier import DlqThresholdExceeded
from dsql_fallback_replicator.apply.replication import load_catalogs
from dsql_fallback_replicator.cli import admin_dlq
from dsql_fallback_replicator.cli.cutback_cmd import CutbackOptions, run_cutback
from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta.lease import FrozenError
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.target import integrity
from dsql_fallback_replicator.target.triggers import TriggerGuardError

from ..integration.conftest import FakeDsql, FakeSns, mark_verified
from ..integration.test_supervisor_run import canary_payload
from ..unit.cdc_records import change
from .harness import FAST, KINESIS_CREATED, Scenario, order, user

pytestmark = pytest.mark.integration


def add_check(s: Scenario, condition: str = "qty >= 0") -> None:
    s.sql(f"ALTER TABLE {s.q()} ADD CONSTRAINT qty_rule CHECK ({condition})")


def drop_check(s: Scenario) -> None:
    s.sql(f"ALTER TABLE {s.q()} DROP {'CHECK' if s.mysql else 'CONSTRAINT'} qty_rule")


def replay_all(s: Scenario) -> str:
    out = io.StringIO()
    admin_dlq.run_replay(s.cfg, s.services(), ids=[], replay_all=True, out=out, yes=True)
    return out.getvalue()


def test_a13_a_poison_record_is_isolated_and_replayed_later(scenario: Any) -> None:
    """A13: one record cannot be applied (permanent).

    Requirements: 8-3, 8-4, 8-5, 8-7

    Three records in a 43-record batch break a CHECK constraint. Bisection isolates them, they go
    to the DLQ with the original JSON, the error class and engine code, the shard, sequence number,
    receive time and attempt count; the other 40 commit and the checkpoint moves past all 43. After
    the cause is fixed, ``admin dlq replay --all`` applies them.
    """
    s: Scenario = scenario()
    add_check(s)
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    poison = {7, 21, 38}
    payloads = {pk: order(s.schema, pk, -1 if pk in poison else pk, 100 + pk) for pk in range(43)}
    records = {pk: kinesis.put(p) for pk, p in payloads.items()}
    good = {pk: pk for pk in payloads if pk not in poison}
    outcome = s.run(kinesis, lambda: s.count("dlq") == 3 and s.orders() == good)
    assert outcome.ok, outcome.logs[-3000:]
    assert s.sequences() == {kinesis.shard_ids[0]: records[42].sequence_number}
    letters = s.rows(f"SELECT pk, raw_json, error_class, error_code, shard_id, sequence_number, attempts, "
                     f"received_at FROM {s.meta('dlq')} ORDER BY id")
    assert sorted(int(r[0]) for r in letters) == sorted(poison)
    for pk, raw, cls, code, shard, sequence, attempts, received in letters:
        assert raw == payloads[int(pk)].decode() and cls == "permanent"
        assert code in {"pg:23514", "mysql:3819"} and shard == kinesis.shard_ids[0]
        assert sequence == records[int(pk)].sequence_number and attempts == 1 and received is not None

    drop_check(s)
    text = replay_all(s)
    assert text.startswith("done: 3 applied · 0 still failing"), text
    assert text.count(f"{s.schema}.orders  applied") == 3, text
    assert s.orders() == {pk: (-1 if pk in poison else pk) for pk in payloads}


def test_a15_too_many_dead_letters_stop_run(scenario: Any) -> None:
    """A15: the dead-letter queue passes its threshold.

    Requirements: 8-6, 8-9

    policy.dlq_threshold.count is 2 and a batch dead-letters 3 records. The batch commits (its
    good records included), then run stops with a fatal error and an SNS notification. A restart
    refuses while the pile is there; once the operator has dealt with it, run starts again.
    """
    s: Scenario = scenario(policy={"dlq_threshold": {"count": 2}})
    add_check(s)
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    for pk in range(8):
        kinesis.put(order(s.schema, pk, -1 if pk < 3 else pk, 100 + pk))
    sns = FakeSns()
    outcome = s.run(kinesis, timeout=15, sns=sns)
    assert isinstance(outcome.error, DlqThresholdExceeded), outcome
    assert s.orders() == {3: 3, 4: 4, 5: 5, 6: 6, 7: 7} and s.count("dlq") == 3
    # A fatal exit, notified once with its count toward policy.crash_loop_limit (5), not also
    # with the plain "replication stopped" of a running replication.
    stopped = [subject for subject, _ in sns.messages if "replication stopped" in subject]
    assert len(stopped) == 1 and stopped[0].endswith(": replication stopped (fatal exit 1 of 5)"), sns.messages

    again = s.run(kinesis, timeout=5)
    assert isinstance(again.error, ReplicatorError) and "dead-letter records are pending" in again.error.what

    out = io.StringIO()
    admin_dlq.run_purge(s.cfg, s.services(), ids=[], purge_all=True, replayed=False, yes=True, out=out)
    kinesis.put(order(s.schema, 9, 9, 200))
    outcome = s.run(kinesis, lambda: 9 in s.orders())
    assert outcome.ok, outcome.logs[-3000:]


def test_a16_dlq_replay_never_overwrites_a_newer_change(scenario: Any) -> None:
    """A16: an operator replays dead letters after newer changes were applied.

    Requirements: 8-7

    Two records are dead-lettered; later a newer change of one of the two keys is applied. Replay
    goes through the normal path with the LWW check: the other key is applied, the key with a newer
    change is skipped and reported. Both letters are marked replayed and kept.
    """
    s: Scenario = scenario()
    add_check(s)
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(order(s.schema, 1, -1, 100))
    kinesis.put(order(s.schema, 2, -2, 100))
    assert s.run(kinesis, lambda: s.count("dlq") == 2).ok
    drop_check(s)
    kinesis.put(order(s.schema, 2, 22, 200))
    assert s.run(kinesis, lambda: s.orders() == {2: 22}).ok
    text = replay_all(s)
    assert f"{s.schema}.orders  applied" in text
    # The line is wrapped at 76 (S27).
    assert f"{s.schema}.orders skipped: a newer change of this key is already applied" in " ".join(text.split())
    assert s.orders() == {1: -1, 2: 22}
    assert s.count("dlq", "status = 'replayed'") == 2


@pytest.mark.parametrize("batch_rows", [1, 25])
def test_a25_two_workers_apply_the_same_key_in_reverse_order(scenario: Any, batch_rows: int) -> None:
    """A25: two shard workers apply changes of the same primary key at the same time.

    Requirements: 5-2-1

    Every key has a newer change on one shard and an older one on the other, and commits are
    delayed at random so the two workers' transactions overlap. The conditional watermark update
    serialises them: the row and its watermark always end at the larger ts_ns.
    """
    s: Scenario = scenario(concurrency={"batch_rows": batch_rows, "workers": 2})
    kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
    newer, older = kinesis.shard_ids
    expected: dict[int, int] = {}
    for pk in range(30):
        kinesis.put(order(s.schema, pk, pk * 10 + 1, 2000 + pk), newer)
        kinesis.put(order(s.schema, pk, pk * 10, 1000 + pk), older)
        expected[pk] = pk * 10 + 1
    rng = random.Random(batch_rows)

    def jitter(name: str) -> None:
        if name == "before_commit":
            time.sleep(rng.random() * 0.03)

    outcome = s.run(kinesis, lambda: s.orders() == expected and all(s.sequences().values()), kill_point=jitter)
    assert outcome.ok, outcome.logs[-3000:]
    assert s.orders() == expected
    marks = dict(s.rows(f"SELECT pk, ts_ns FROM {s.meta('watermark')} WHERE table_key = %s", (f"{s.schema}.orders",)))
    assert {int(k): int(v) for k, v in marks.items()} == {pk: 2000 + pk for pk in range(30)}


def test_a26_a_snapshot_next_to_run_keeps_a_newer_insert(scenario: Any) -> None:
    """A26: while a snapshot runs, run applies an INSERT committed in DSQL after the snapshot's T.

    Requirements: 12-6-1-1

    The row is not in the snapshot's read of DSQL, so the snapshot would delete it; its delete
    carries ts = T, and the row's watermark is newer, so the row stays.
    """
    from dsql_fallback_replicator.cli.admin_tables import run_snapshot

    s: Scenario = scenario()
    s.dsql_sql(*(f"INSERT INTO \"{s.schema}\".orders (id, qty, note, price) VALUES ({i}, {i}, 'n', 1.00)"
                 for i in range(1, 6)))
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    future = time.time_ns() + 3600 * 1_000_000_000
    kinesis.put(order(s.schema, 99, 7, future))
    result: dict[str, Any] = {}

    def done() -> bool:
        if "text" not in result and 99 in s.orders():
            out = io.StringIO()
            # --verbose: the end screen lists the equal tables only then (D34); a long label puts
            # its text on the next line, so the words are compared joined.
            result["code"] = run_snapshot(s.cfg, s.services(), tables=f"{s.schema}.orders", chunk_rows=2,
                                          restart=False, out=out, yes=True, verbose=True)
            result["text"] = " ".join(out.getvalue().split())
        return "text" in result

    outcome = s.run(kinesis, done)
    assert outcome.ok, outcome.logs[-3000:]
    assert result["code"] == ExitCode.OK and "0 deleted · 1 kept (the replicator changed them later)" in result["text"], result
    assert s.orders() == {1: 1, 2: 2, 3: 3, 4: 4, 5: 5, 99: 7}


def fk_tables(engine: str) -> dict[str, list[str]]:
    mysql = engine == "aurora-mysql"
    q = (lambda t: f"`{{s}}`.`{t}`") if mysql else (lambda t: f'"{{s}}".{t}')
    target = [f"CREATE TABLE {q('parent')} (id BIGINT PRIMARY KEY, name VARCHAR(50))",
              f"CREATE TABLE {q('child')} (id BIGINT PRIMARY KEY, parent_id BIGINT, CONSTRAINT child_parent_fk "
              f"FOREIGN KEY (parent_id) REFERENCES {q('parent')} (id) ON DELETE CASCADE)"]
    dsql = ['CREATE TABLE "{s}".parent (id bigint PRIMARY KEY, name varchar(50))',     # DSQL has no FKs
            'CREATE TABLE "{s}".child (id bigint PRIMARY KEY, parent_id bigint)']
    return {"target_sql": target, "dsql_sql": dsql}


def orphans(s: Scenario) -> int:
    db = s.db()
    try:
        state = load_catalogs(s.cfg, db, check_triggers=False)
        return sum(scan.orphans for scan in integrity.scan_orphans(db, state.mappings, state.target, state.dsql))
    finally:
        db.close()


def rows_of(s: Scenario, table: str) -> dict[int, Any]:
    return {int(r[0]): r[1] for r in s.rows(f"SELECT * FROM {s.q(table)}")}


def test_a35_a_child_row_before_its_parent(scenario: Any, target: Any) -> None:
    """A35: a child row arrives before its parent (FK).

    Requirements: 20-1, 20-16

    Replication sessions do not check foreign keys, so the child is applied as it comes and is an
    orphan for a while; the pre-cutback orphan scan sees it. Once the parent arrives the scan finds
    nothing.
    """
    s: Scenario = scenario(concurrency={"batch_rows": 1}, **fk_tables(target.engine))
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(change(f"{s.schema}.child", "c", {"id": 10, "parent_id": 1}, 100, tx="c10", record_id="c10"))
    phase: dict[str, Any] = {"n": 0}

    def done() -> bool:
        if phase["n"] == 0 and rows_of(s, "child") == {10: 1}:
            phase["orphans"] = orphans(s)
            kinesis.put(change(f"{s.schema}.parent", "c", {"id": 1, "name": "p"}, 90, tx="p1", record_id="p1"))
            phase["n"] = 1
        return phase["n"] == 1 and rows_of(s, "parent") == {1: "p"}

    outcome = s.run(kinesis, done)
    assert outcome.ok, outcome.logs[-3000:]
    assert phase["orphans"] == 1 and orphans(s) == 0
    assert s.count("dlq") == 0


def test_a36_a_parent_delete_before_the_child_delete(scenario: Any, target: Any) -> None:
    """A36: a parent's DELETE arrives before its child's DELETE (FK with ON DELETE CASCADE).

    Requirements: 20-1, 20-2

    The cascade does not fire in replication sessions: the parent goes, the child stays (an orphan
    in between) until its own DELETE arrives. The target never deletes a row DSQL did not delete.
    """
    s: Scenario = scenario(concurrency={"batch_rows": 1}, **fk_tables(target.engine))
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(change(f"{s.schema}.parent", "c", {"id": 1, "name": "p"}, 100, tx="p1", record_id="p1"))
    kinesis.put(change(f"{s.schema}.child", "c", {"id": 10, "parent_id": 1}, 110, tx="c10", record_id="c10"))
    kinesis.put(change(f"{s.schema}.parent", "d", {"id": 1}, 200, tx="pd", record_id="pd"))
    phase: dict[str, Any] = {"n": 0}

    def done() -> bool:
        if phase["n"] == 0 and rows_of(s, "parent") == {} and rows_of(s, "child") == {10: 1}:
            phase["orphans"] = orphans(s)
            kinesis.put(change(f"{s.schema}.child", "d", {"id": 10}, 210, tx="cd", record_id="cd"))
            phase["n"] = 1
        return phase["n"] == 1 and rows_of(s, "child") == {}

    outcome = s.run(kinesis, done)
    assert outcome.ok, outcome.logs[-3000:]
    assert phase["n"] == 1 and phase["orphans"] == 1 and orphans(s) == 0


def test_a37_unique_values_swapped_in_one_batch(scenario: Any) -> None:
    """A37: two rows swap a UNIQUE value within one batch.

    Requirements: 20-6(a)

    Applying the two updates in either order hits the UNIQUE constraint; inside one batch the
    applier switches that table to delete-then-insert and commits the swap. No hold is left.
    """
    s: Scenario = scenario()
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(user(s.schema, 1, "a@x", 10))
    kinesis.put(user(s.schema, 2, "b@x", 10))
    assert s.run(kinesis, lambda: s.users() == {1: "a@x", 2: "b@x"}).ok
    kinesis.put(user(s.schema, 1, "b@x", 20, tx="swap", total=2))
    kinesis.put(user(s.schema, 2, "a@x", 20, tx="swap", total=2))
    outcome = s.run(kinesis, lambda: s.users() == {1: "b@x", 2: "a@x"})
    assert outcome.ok, outcome.logs[-3000:]
    assert s.count("hold") == 0 and s.count("dlq") == 0


def test_a38_unique_values_swapped_across_batches_wait_as_holds(scenario: Any) -> None:
    """A38: two rows swap a UNIQUE value and the changes land in different batches.

    Requirements: 20-6(b), 20-7, 20-9

    The first change is held (the other row still has the value) and retried when the row holding
    it changes; the swap completes. A hold whose blocker never moves goes to the DLQ after
    policy.hold_timeout_seconds (unique_conflict_timeout).
    """
    s: Scenario = scenario(concurrency={"batch_rows": 1})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    for payload in (user(s.schema, 1, "a@x", 10), user(s.schema, 2, "b@x", 10),
                    user(s.schema, 2, "a@x", 25, tx="t3"),             # arrives before 1 gives a@x up
                    user(s.schema, 1, "c@x", 20, tx="t2")):
        kinesis.put(payload)
    phase: dict[str, Any] = {"n": 0}

    def done() -> bool:
        if phase["n"] == 0 and s.users() == {1: "c@x", 2: "a@x"} and s.count("hold") == 0:
            kinesis.put(user(s.schema, 3, "c@x", 30, tx="t4"))     # user 1 keeps c@x: blocked for good
            phase["n"] = 1
        elif phase["n"] == 1 and s.count("hold") == 1:
            old = "UTC_TIMESTAMP(6) - INTERVAL 2 HOUR" if s.mysql else "now() - interval '2 hours'"
            s.sql(f"UPDATE {s.meta('hold')} SET held_since = {old}")
            phase["n"] = 2
        return phase["n"] == 2 and s.count("dlq", "error_class = 'unique_conflict_timeout'") == 1

    outcome = s.run(kinesis, done, job_intervals={**FAST, "holds": 0.3})
    assert outcome.ok, outcome.logs[-3000:]
    assert '"msg": "holds retried"' in outcome.logs
    assert s.users() == {1: "c@x", 2: "a@x"} and s.count("hold") == 0


def test_a39_holds_that_block_each_other_resolve_together(scenario: Any) -> None:
    """A39: two holds block each other.

    Requirements: 20-8

    Each held change waits for a value the other row still has, so retrying either alone fails
    forever. The hold retrier applies the blocked set together with delete-then-insert.
    """
    s: Scenario = scenario(concurrency={"batch_rows": 1})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    for payload in (user(s.schema, 1, "a@x", 10), user(s.schema, 2, "b@x", 10),
                    user(s.schema, 1, "b@x", 20, tx="t2"), user(s.schema, 2, "a@x", 20, tx="t3")):
        kinesis.put(payload)
    outcome = s.run(kinesis, lambda: s.users() == {1: "b@x", 2: "a@x"} and s.count("hold") == 0,
                    job_intervals={**FAST, "holds": 0.3})
    assert outcome.ok, outcome.logs[-3000:]
    assert s.count("dlq") == 0


@pytest.mark.parametrize("rule", ["not-null", "check"])
def test_a40_check_and_not_null_violations_are_dead_lettered(scenario: Any, rule: str) -> None:
    """A40: the target rejects a value with a CHECK or NOT NULL constraint DSQL does not have.

    Requirements: 20-12

    The record is permanent (a conversion bug or a schema difference): it goes to the DLQ and
    the records around it are applied.
    """
    s: Scenario = scenario()
    if rule == "check":
        add_check(s, "qty < 1000")
        bad = order(s.schema, 2, 5000, 200)
    else:
        s.sql(f"ALTER TABLE {s.q()} MODIFY qty INT NOT NULL" if s.mysql
              else f"ALTER TABLE {s.q()} ALTER COLUMN qty SET NOT NULL")
        bad = order(s.schema, 2, None, 200)
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(order(s.schema, 1, 1, 100))
    kinesis.put(bad)
    kinesis.put(order(s.schema, 3, 3, 300))
    outcome = s.run(kinesis, lambda: s.count("dlq") == 1 and s.orders() == {1: 1, 3: 3})
    assert outcome.ok, outcome.logs[-3000:]
    assert s.scalar(f"SELECT error_class FROM {s.meta('dlq')}") == "permanent"
    assert s.scalar(f"SELECT pk FROM {s.meta('dlq')}") == "2"


def test_a41_triggers_on_replicated_tables(scenario: Any, target: Any) -> None:
    """A41: a trigger on a replicated table would fire for replicated changes.

    Requirements: 20-15

    MySQL: init saves and drops the trigger (policy.triggers: drop-and-restore, the only policy),
    replicated changes do not fire it, and a trigger created after init stops run at start. PostgreSQL: replication sessions run as
    session_replication_role = replica, so an ordinary trigger does not fire.
    """
    if target.engine == "aurora-postgresql":
        s: Scenario = scenario()
        s.sql(f'CREATE FUNCTION "{s.schema}".mark() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN '
              "NEW.note := 'trigger fired'; RETURN NEW; END $$",
              f'CREATE TRIGGER orders_mark BEFORE INSERT ON {s.q()} FOR EACH ROW EXECUTE FUNCTION "{s.schema}".mark()')
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        kinesis.put(order(s.schema, 1, 1, 100, note="replicated"))
        assert s.run(kinesis, lambda: s.orders() == {1: 1}).ok
        assert s.scalar(f"SELECT note FROM {s.q()} WHERE id = 1") == "replicated"
        return

    s = scenario(init=False)
    before = s.scalar("SELECT @@GLOBAL.log_bin_trust_function_creators")
    s.sql("SET GLOBAL log_bin_trust_function_creators = 1")      # the container's binlog is on (design §18.2)
    s.cleanups.append(lambda: s.sql(f"SET GLOBAL log_bin_trust_function_creators = {int(before)}"))
    s.sql(f"CREATE TRIGGER `{s.schema}`.`orders_mark` BEFORE INSERT ON {s.q()} FOR EACH ROW "
          "SET NEW.note = 'trigger fired'")
    chosen = s.cfg
    out = io.StringIO()
    assert run_init(chosen, s.services(), config_label="t.yaml", out=out,
                    options=InitOptions(forward_cdc_stopped=True), verbose=True) == ExitCode.OK, out.getvalue()
    # --verbose: passed checks and notes are not on the default screen (D34)
    assert "saved and dropped 1 trigger" in out.getvalue()
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(order(s.schema, 1, 1, 100, note="replicated"))
    assert s.run(kinesis, lambda: s.orders() == {1: 1}, cfg=chosen).ok
    assert s.scalar(f"SELECT note FROM {s.q()} WHERE id = 1") == "replicated"

    s.sql(f"CREATE TRIGGER `{s.schema}`.`orders_late` BEFORE UPDATE ON {s.q()} FOR EACH ROW SET NEW.qty = NEW.qty")
    outcome = s.run(kinesis, cfg=chosen, timeout=5)
    assert isinstance(outcome.error, TriggerGuardError), outcome


def test_a42_changes_arriving_after_a_cut_back_are_not_applied(scenario: Any) -> None:
    """A42: after the cut back, DSQL recovers and a week of undelivered CDC arrives.

    Requirements: 18-10~12

    ``rollback --apply`` freezes replication while run is running: run rolls back its batch and
    exits with code 4, which the systemd unit does not restart. When DSQL comes back and delivers
    what it held, a restarted run exits with code 4 at once and the target, now the application's,
    is not touched.
    """
    s: Scenario = scenario()
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    dsql = FakeDsql(on_write=lambda seq, moment: kinesis.put(canary_payload(seq, moment)), standin=s.dsql)
    kinesis.put(order(s.schema, 1, 1, 100))
    result: dict[str, Any] = {}

    def done() -> bool:
        if "code" not in result and (s.scalar(f"SELECT seq FROM {s.meta('canary')} WHERE id = 1") or 0) >= 2:
            mark_verified(s.target)
            out = io.StringIO()
            # The order above was applied seconds ago, so the writes check would refuse: DSQL is down in
            # this story and the operator accepts that with --force.
            result["code"] = run_cutback(s.cfg, s.services(), config_label="t.yaml", out=out, as_json=True,
                                         stdin=io.StringIO(), options=CutbackOptions(mode="apply", force=True))
            result["doc"] = json.loads(out.getvalue())
        return False

    outcome = s.run(kinesis, done, dsql=dsql, timeout=40)
    assert result.get("code") == ExitCode.OK, json.dumps(result.get("doc"), indent=1)[:3000]
    assert isinstance(outcome.error, FrozenError) and outcome.error.exit_code == ExitCode.FROZEN, outcome
    frozen_state, frozen_sequences = s.orders(), s.sequences()
    s.sql(f"UPDATE {s.q()} SET qty = 100 WHERE id = 1")      # the application writes to the target now

    for pk in range(2, 50):                                   # DSQL recovered: its backlog arrives
        kinesis.put(order(s.schema, pk, pk, 10_000 + pk))
    kinesis.put(order(s.schema, 1, 999, 20_000))
    again = s.run(kinesis, timeout=5)
    assert isinstance(again.error, FrozenError) and again.error.exit_code == ExitCode.FROZEN, again
    assert s.orders() == {**frozen_state, 1: 100} and s.sequences() == frozen_sequences
    unit = (Path(__file__).parents[2] / "deploy" / "dsql-fallback-replicator.service").read_text(encoding="utf-8")
    assert "RestartPreventExitStatus=2 3 4" in unit
