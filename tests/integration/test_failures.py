# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Failure handling against real databases (tasks 6.2-6.4).

Bisection isolates poison records, transient errors retry, unknown errors are promoted,
UNIQUE conflicts resolve in the same batch or wait as holds, and repeated fatal exits
write the restart sentinel.
"""

from __future__ import annotations

import io
import math
import threading
from datetime import datetime

import psycopg
import pytest

from dsql_fallback_replicator.apply.applier import DlqThreshold, DlqThresholdExceeded, SimulatedCrash
from dsql_fallback_replicator.apply.errors import FatalApplyError
from dsql_fallback_replicator.cli.init_cmd import INIT_KEY
from dsql_fallback_replicator.cli.run_cmd import run_replicator
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.meta import hold, schema, stream_identity
from dsql_fallback_replicator.sentinel import SentinelError
from dsql_fallback_replicator.supervisor.gc import put_status

from ..unit.cdc_records import change
from .apply_env import apply_env
from .conftest import DbTarget, FakeAws, make_services, open_db

pytestmark = pytest.mark.integration


def order(env, id_: int, ts: int, qty: int) -> bytes:
    return change(f"{env.schema}.orders", "u", {"id": id_, "qty": qty, "note": "n", "price": "1.00", "placed": None},
                  ts, tx=f"t{ts}-{id_}", record_id=f"r{id_}")


def user(env, id_: int, ts: int, email: str, name: str = "n") -> bytes:
    return change(f"{env.schema}.users", "u", {"id": id_, "email": email, "name": name}, ts, tx=f"u{ts}-{id_}",
                  record_id=f"u{id_}")


def add_check(env) -> None:
    """A CHECK constraint the decoder knows nothing about: only the database rejects these rows."""
    env.db.execute(f"ALTER TABLE {env.q('orders')} ADD CONSTRAINT qty_nonneg CHECK (qty >= 0)")
    env.db.commit()


# --------------------------------------------------------------------------- 6.2 bisection and DLQ


def test_poison_records_are_isolated_and_the_rest_commits(target: DbTarget) -> None:
    with apply_env(target) as env:
        add_check(env)
        poison = {17, 250, 499}
        payloads = [order(env, i, 100 + i, -1 if i in poison else i) for i in range(500)]
        result = env.applier.apply(env.batch(*payloads))
        assert result.dlq == 3 and result.winners == 497 and result.pieces > 2
        assert len(env.rows("orders")) == 497
        assert env.checkpoint_row()[0] == "500"
        codes = env.db.fetchall(f"SELECT pk, error_class, error_code FROM {env.db.dialect.meta('dlq')} ORDER BY pk")
        env.db.rollback()
        assert sorted(int(pk) for pk, _, _ in codes) == sorted(poison)
        assert {c for _, c, _ in codes} == {"permanent"}
        assert {code for _, _, code in codes} <= {"pg:23514", "mysql:3819"}


def test_crash_between_pieces_then_retry_dead_letters_once(target: DbTarget) -> None:
    calls = {"n": 0}

    def crash_after_first_piece(name: str) -> None:
        if name == "after_commit":
            calls["n"] += 1
            if calls["n"] == 1:
                raise SimulatedCrash("after the first piece")

    with apply_env(target, kill_point=crash_after_first_piece) as env:
        add_check(env)
        payloads = [order(env, i, 10 + i, -1 if i in (3, 40) else i) for i in range(64)]
        with pytest.raises(SimulatedCrash):
            env.applier.apply(env.batch(*payloads))
        assert env.checkpoint_row()[0] is None and env.count("dlq") == 0     # only a left piece committed
        env.applier.apply(env.batch(*payloads))                             # the batch is read again
        assert env.count("dlq") == 2 and len(env.rows("orders")) == 62
        assert env.checkpoint_row()[0] == "64"


def test_dlq_threshold_stops_after_the_commit(target: DbTarget) -> None:
    with apply_env(target, dlq_threshold=DlqThreshold(count=2, ratio_1h=0.001)) as env:
        add_check(env)
        with pytest.raises(DlqThresholdExceeded):
            env.applier.apply(env.batch(order(env, 1, 10, -1), order(env, 2, 10, -1), order(env, 3, 10, 3)))
        assert env.count("dlq") == 2 and len(env.rows("orders")) == 1   # committed, then stopped


def test_lost_connections_retry_until_the_target_is_back(target: DbTarget) -> None:
    failures = {"left": 3}

    def flaky() -> object:
        if failures["left"]:
            failures["left"] -= 1
            raise psycopg.OperationalError("connection refused")
        return open_db(target)

    with apply_env(target, connect=flaky) as env:
        result = env.applier.apply(env.batch(order(env, 1, 10, 1)))
        assert result.winners == 1 and failures["left"] == 0


def test_failure_without_any_row_to_blame_stops_run(target: DbTarget) -> None:
    def always(name: str) -> None:
        if name == "before_commit":
            raise RuntimeError("unexplained")

    with apply_env(target, kill_point=always) as env:
        with pytest.raises(FatalApplyError):    # even the empty last piece fails: nothing to isolate
            env.applier.apply(env.batch(order(env, 1, 10, 1)))
        assert env.rows("orders") == [] and env.count("dlq") == 0


def test_unclassified_database_error_is_promoted_and_dead_lettered(target: DbTarget) -> None:
    """An error code the classifier does not know: retried max_retries times, then isolated (8-3)."""
    with apply_env(target) as env:
        if env.engine == "aurora-mysql":
            env.db.execute(f"CREATE TRIGGER {env.q('orders_666')} BEFORE INSERT ON {env.q('orders')} FOR EACH ROW "
                           "BEGIN IF NEW.qty = 666 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'nope'; END IF; END")
        else:
            env.db.execute(f"CREATE FUNCTION {env.q('nope')}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                           "IF NEW.qty = 666 THEN RAISE EXCEPTION 'nope' USING ERRCODE = 'P0001'; END IF; "
                           "RETURN NEW; END $$")
            env.db.execute(f"CREATE TRIGGER orders_666 BEFORE INSERT ON {env.q('orders')} FOR EACH ROW "
                           f"EXECUTE FUNCTION {env.q('nope')}()")
            # replication sessions disable ordinary triggers (20-14); this one must fire anyway
            env.db.execute(f"ALTER TABLE {env.q('orders')} ENABLE ALWAYS TRIGGER orders_666")
        env.db.commit()
        result = env.applier.apply(env.batch(order(env, 1, 10, 1), order(env, 2, 10, 666), order(env, 3, 10, 3)))
        assert result.dlq == 1 and sorted(r[0] for r in env.rows("orders")) == [1, 3]
        message = env.db.fetchone(f"SELECT error_class, error_message FROM {env.db.dialect.meta('dlq')}")
        env.db.rollback()
        assert message[0] == "permanent" and "still failing after retries" in message[1]


def test_extra_fractional_seconds_are_dead_lettered_with_the_way_out_never_nulled(mysql_target: DbTarget) -> None:
    """A DATETIME without (n) and a DSQL timestamp with microseconds: lossy: null wrote NULL into
    the nullable column, and verify (same policy) called it a match. Now it is dead-lettered with
    a reason that names the fix; fractional_seconds: round stores the value MySQL would."""
    from dsql_fallback_replicator.apply.encoding import EncodePolicy

    with apply_env(mysql_target, extra_ddl=lambda q: [f"ALTER TABLE {q('orders')} MODIFY placed DATETIME"]) as env:
        row = {"id": 1, "qty": 1, "note": "n", "price": "1.00", "placed": 1_762_000_000_734_912}
        record = change(f"{env.schema}.orders", "u", row, 10, tx="t10", record_id="r1")
        result = env.applier.apply(env.batch(record, policy=EncodePolicy(lossy="null")))
        assert result.dlq == 1 and env.rows("orders") == []
        code, message = env.db.fetchone(f"SELECT error_code, error_message FROM {env.db.dialect.meta('dlq')}")
        env.db.rollback()
        assert code == "lossy_conversion"
        assert message.endswith("has more fractional digits than datetime; policy.fractional_seconds: round stores "
                                "it rounded"), message
        env.applier.apply(env.batch(change(f"{env.schema}.orders", "u", row, 20, tx="t20", record_id="r2"),
                                    policy=EncodePolicy(fractional_seconds="round"), first_seq=2))
        [stored] = env.rows("orders")
        assert stored[4] == datetime(2025, 11, 1, 12, 26, 41)         # 12:26:40.734912 rounded half up


def test_stop_during_a_retry_wait_leaves_the_batch_uncommitted(target: DbTarget) -> None:
    from dsql_fallback_replicator.apply.applier import RetryPolicy, StopRequested

    stop = threading.Event()

    def never(name: str) -> None:
        if name == "before_commit":
            stop.set()
            raise psycopg.OperationalError("gone")

    with apply_env(target, kill_point=never, stop=stop, retry=RetryPolicy(5, 5, 3)) as env:
        with pytest.raises(StopRequested):
            env.applier.apply(env.batch(order(env, 1, 10, 1)))
        assert env.rows("orders") == []


# --------------------------------------------------------------------------- 6.3 UNIQUE conflicts


def seed_users(env, *pairs: tuple[int, str]) -> None:
    env.applier.apply(env.batch(*(user(env, i, 10, e) for i, e in pairs), first_seq=900))


def users(env) -> dict[int, tuple[str, str]]:
    return {int(r[0]): (r[1], r[3]) for r in env.rows("users")}


def test_swap_inside_one_batch_uses_delete_then_insert(target: DbTarget) -> None:
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"), (2, "b@x"))
        env.db.execute(f"UPDATE {env.q('users')} SET tag = 'kept' WHERE id = 1")   # a column DSQL lacks
        env.db.commit()
        result = env.applier.apply(env.batch(user(env, 1, 20, "b@x"), user(env, 2, 20, "a@x")))
        assert result.held == 0 and result.upserts == 2
        assert users(env) == {1: ("b@x", "kept"), 2: ("a@x", "new")}       # excluded column survived
        assert env.count("hold") == 0


def test_a_swap_writes_a_float_column_dsql_lacks_back_as_stored(target: DbTarget) -> None:
    """20-6a reads the columns DSQL does not have before the delete and writes them back. MySQL
    sent a FLOAT as text with six significant digits, so every swap rounded it (0.33333334 became
    0.333333), and the -0.0 it wrote back was stored as 0."""
    mysql = target.engine == "aurora-mysql"
    kind = "FLOAT" if mysql else "real"
    with apply_env(target, extra_ddl=lambda q: [f"ALTER TABLE {q('users')} ADD COLUMN ratio {kind}"]) as env:
        assert [c.name for c in env.mappings.tables[f"{env.schema}.users"].excluded_columns] == ["tag", "ratio"]
        seed_users(env, (1, "a@x"), (2, "b@x"))
        for id_, value in ((1, "0.33333334"), (2, "-0e0" if mysql else "'-0'")):
            env.db.execute(f"UPDATE {env.q('users')} SET ratio = {value} WHERE id = {id_}")
        env.db.commit()
        result = env.applier.apply(env.batch(user(env, 1, 20, "b@x"), user(env, 2, 20, "a@x")))
        assert result.held == 0 and result.upserts == 2
        stored = dict(env.db.fetchall(f"SELECT id, {'CAST(ratio AS DOUBLE)' if mysql else 'ratio::float8'} "
                                      f"FROM {env.q('users')}"))
        env.db.rollback()
        assert {i: e for i, (e, _) in users(env).items()} == {1: "b@x", 2: "a@x"}
        assert stored[1] == 0.3333333432674408, stored              # the single of 0.33333334
        assert stored[2] == 0.0 and math.copysign(1.0, stored[2]) == -1.0, stored


def test_cross_batch_conflict_is_held_until_the_owner_moves(target: DbTarget) -> None:
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"), (2, "b@x"))
        held = env.applier.apply(env.batch(user(env, 1, 20, "b@x"), user(env, 3, 20, "c@x")))
        assert held.held == 1 and held.winners == 1
        assert env.count("hold") == 1 and users(env)[1][0] == "a@x" and 3 in users(env)
        assert env.watermark("users", "1") == (10, False)          # the held record did not move the watermark
        assert env.checkpoint_row()[0] == "2"
        env.make_holds_due()
        assert env.holds().run_due().held == 1                    # still blocked: postponed
        assert env.count("hold", "attempts = 1") == 1
        env.applier.apply(env.batch(user(env, 2, 21, "z@x"), first_seq=10))   # the owner moves away
        env.make_holds_due()
        retried = env.holds().run_due()
        assert retried.winners == 1 and env.count("hold") == 0
        assert users(env)[1][0] == "b@x" and users(env)[2][0] == "z@x"


def test_holds_that_block_each_other_resolve_together(target: DbTarget) -> None:
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"), (2, "b@x"))
        assert env.applier.apply(env.batch(user(env, 1, 20, "b@x"), first_seq=10)).held == 1
        assert env.applier.apply(env.batch(user(env, 2, 20, "a@x"), first_seq=20)).held == 1
        env.make_holds_due()
        result = env.holds().run_due()
        assert result.winners == 2 and result.held == 0 and env.count("hold") == 0
        assert {k: v[0] for k, v in users(env).items()} == {1: "b@x", 2: "a@x"}


def test_holds_that_block_each_other_are_retried_together_when_one_is_due(target: DbTarget) -> None:
    """20-8 on AWS: the two records of a swap were held seconds apart, so their retry times stayed
    apart and each round retried one of them alone, which still conflicted with the other's old
    value, until both would time out to the DLQ. Once one hold of a table is due, all of that
    table's holds are retried with it."""
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"), (2, "b@x"))
        assert env.applier.apply(env.batch(user(env, 1, 20, "b@x"), first_seq=10)).held == 1
        assert env.applier.apply(env.batch(user(env, 2, 20, "a@x"), first_seq=20)).held == 1
        d = env.db.dialect
        later = "UTC_TIMESTAMP(6) + INTERVAL 30 SECOND" if d.is_mysql else "now() + interval '30 seconds'"
        env.db.execute(f"UPDATE {d.meta('hold')} SET next_attempt_at = CASE WHEN pk = '1' THEN {d.now} ELSE {later} END")
        env.db.commit()
        result = env.holds().run_due()
        assert result is not None and result.winners == 2 and result.held == 0 and env.count("hold") == 0
        assert {k: v[0] for k, v in users(env).items()} == {1: "b@x", 2: "a@x"}


def test_newer_record_supersedes_a_hold(target: DbTarget) -> None:
    """20-10: the hold is no hold any more once a newer record of its key is applied; the
    retrier removes the row on its next round (design D79)."""
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"), (2, "b@x"))
        env.applier.apply(env.batch(user(env, 1, 20, "b@x"), first_seq=10))
        assert env.count("hold") == 1
        env.applier.apply(env.batch(user(env, 1, 30, "q@x"), first_seq=20))
        assert hold.count(env.db)[0] == 0 and users(env)[1][0] == "q@x"
        env.db.rollback()
        result = env.holds().run_due()                       # due at once, without make_holds_due
        assert result is not None and result.winners == 0 and result.dlq == 0
        assert env.count("hold") == 0 and users(env)[1][0] == "q@x"


def _hold_aged_two_hours(env, *, stream_read_up_to_now: bool) -> None:
    """The hold is two hours old on the wall clock. Stream time either followed (every shard
    read up to now) or stayed behind (a catch-up: the shards were read up to the hold's time)."""
    d = env.db.dialect
    old = "UTC_TIMESTAMP(6) - INTERVAL 2 HOUR" if d.is_mysql else "now() - interval '2 hours'"
    env.db.execute(f"UPDATE {d.meta('hold')} SET held_since = {old}, next_attempt_at = {d.now}")
    position = d.now if stream_read_up_to_now else old
    env.db.execute(f"UPDATE {d.meta('checkpoint')} SET last_arrival_at = {position}, caught_up_at = {position}")
    env.db.commit()


def test_hold_timeout_moves_the_record_to_the_dlq(target: DbTarget) -> None:
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"), (2, "b@x"))
        env.applier.apply(env.batch(user(env, 1, 20, "b@x"), first_seq=10))
        _hold_aged_two_hours(env, stream_read_up_to_now=True)
        result = env.holds().run_due()
        assert result.dlq == 1 and env.count("hold") == 0
        assert env.count("dlq", "error_class = 'unique_conflict_timeout'") == 1


def test_hold_timeout_waits_for_shards_that_are_behind(target: DbTarget) -> None:
    """During a catch-up the record that frees the value may be hours away on a lagging shard:
    the hold timeout counts stream time, not wall-clock time (D22)."""
    with apply_env(target) as env:
        seed_users(env, (1, "a@x"), (2, "b@x"))
        env.applier.apply(env.batch(user(env, 1, 20, "b@x"), first_seq=10))
        _hold_aged_two_hours(env, stream_read_up_to_now=False)
        result = env.holds().run_due()
        assert result.dlq == 0 and result.held == 1 and env.count("hold") == 1
        assert env.count("dlq") == 0


# --------------------------------------------------------------------------- 6.4 sentinel


def test_repeated_fatal_runs_write_the_sentinel(target: DbTarget, tmp_path) -> None:
    db = open_db(target)
    try:
        schema.migrate(db)
        # init passed, but without a stream identity: init records it, so it is a configuration
        # error that restarting cannot fix (exit 2), and not counted. (Neither is a missing init.)
        put_status(db, INIT_KEY, "{}")
        db.commit()
    finally:
        db.close()
    cfg = target.config(policy={"crash_loop_limit": 3})
    log = configure_logging("INFO", io.StringIO())

    aws: list[FakeAws] = [FakeAws()]

    def run_once() -> BaseException:
        services = make_services(target, state_dir=tmp_path, aws=aws[0])
        with pytest.raises(ReplicatorError) as caught:
            run_replicator(cfg, services, stop=threading.Event(), log=log)
        return caught.value

    for _ in range(4):
        missing = run_once()
        assert isinstance(missing, ConfigError) and missing.exit_code == ExitCode.CONFIG_ERROR, missing
    assert make_services(target, state_dir=tmp_path).sentinel(cfg).consecutive_fatal == 0
    # (A re-created Kinesis stream is not restarted either: exit 2.) The instance role lost its
    # Kinesis permission: every run fails the same way, and counts.
    db = open_db(target)
    try:
        stream_identity.record_identity(db, stream_identity.expected_identity(cfg, FakeAws().kinesis))
    finally:
        db.close()

    class DeniedAws(FakeAws):
        def kinesis_stream(self, arn: str) -> object:
            raise ReplicatorError("cannot describe the Kinesis stream", why="AccessDeniedException")

    aws[0] = DeniedAws()
    for _ in range(3):
        assert not isinstance(run_once(), SentinelError)
    suppressed = run_once()
    assert isinstance(suppressed, SentinelError) and suppressed.exit_code == ExitCode.SENTINEL
    sentinel = make_services(target, state_dir=tmp_path).sentinel(cfg)
    assert sentinel.clear()
    assert not isinstance(run_once(), SentinelError)
