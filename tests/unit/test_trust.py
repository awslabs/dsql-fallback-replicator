# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Each table's trust state: a match counts only when its as-of is after the table's last
finished reload and after the last checkpoint reset."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.meta import dlq_purge, resync_run, snapshot_progress, trust, verify_log
from dsql_fallback_replicator.meta.dlq_purge import EVERY, Purge
from dsql_fallback_replicator.meta.snapshot_progress import DONE, UPSERT

from .test_snapshot_progress import NOW, SqliteDb

T = "app.orders"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def ns(at: datetime) -> int:
    return (at - EPOCH) // timedelta(microseconds=1) * 1000


def minutes(n: float) -> datetime:
    return NOW + timedelta(minutes=n)


@pytest.fixture
def db() -> Any:
    return SqliteDb()


def match(db: Any, *, as_of: datetime, recorded: datetime, table: str = T) -> None:
    db.clock = recorded
    verify_log.record_match(db, table, ns(as_of))


def mismatch(db: Any, *, recorded: datetime, table: str = T) -> None:
    db.clock = recorded
    verify_log.record_mismatch(db, table, {"missing": 1, "different": 0, "extra": 0})


def reload(db: Any, *, started: datetime, done: Optional[datetime], table: str = T) -> None:
    db.clock = started
    snapshot_progress.start(db, table, run_id="r1", by="ops", fingerprint="fp")
    db.clock = done or started + timedelta(seconds=1)
    snapshot_progress.advance(db, table, phase=DONE if done else UPSERT, cursor=None, upserted=5)


def state(db: Any, *, reset_at: Optional[datetime] = None, resync: Any = None, table: str = T,
          purges: Optional[dict[str, Purge]] = None) -> trust.TableTrust:
    return trust.table_states(db, [table], reset_at=reset_at, resync=resync, purges=purges)[table]


def test_never_without_a_match(db: Any) -> None:
    found = state(db)
    assert found == trust.TableTrust(T, "never", None, None, None, None, None)


def test_a_match_with_no_reload_and_no_reset_is_verified(db: Any) -> None:
    match(db, as_of=minutes(-10), recorded=minutes(-5))
    found = state(db)
    assert (found.state, found.last_match_at, found.last_match_ts_ns) == ("verified", minutes(-5), ns(minutes(-10)))
    assert found.changes_after == found.last_match_ts_ns


def test_a_match_before_the_reload_is_not_verified_and_one_after_it_is(db: Any) -> None:
    match(db, as_of=minutes(-60), recorded=minutes(-55))
    reload(db, started=minutes(-30), done=minutes(-20))
    before = state(db)
    assert before.state == "not_verified_since_reload" and before.changes_after is None
    assert (before.reload_started_at, before.reload_done_at) == (minutes(-30), minutes(-20))
    match(db, as_of=minutes(-15), recorded=minutes(-10))
    after = state(db)
    assert after.state == "verified" and after.changes_after == ns(minutes(-15))


def test_during_the_reload(db: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    match(db, as_of=minutes(-60), recorded=minutes(-55))
    reload(db, started=minutes(-30), done=None)
    assert state(db).state == "reload_unfinished"
    assert state(db).reload_done_at is None and state(db).reload_started_at == minutes(-30)
    # A resync that runs for the table: reloading.
    monkeypatch.setattr(resync_run, "_now", lambda: NOW)
    resync_run.begin(db, run_id="r1", by="ops", tables=[T], estimates={T: 10}, unit=None)
    running = resync_run.state(db, now=minutes(1))
    assert running.running
    assert state(db, resync=running).state == "reloading"
    # The same resync, not running any more (killed): unfinished.
    assert state(db, resync=resync_run.state(db, now=minutes(30))).state == "reload_unfinished"


def test_a_running_resync_of_other_tables_leaves_this_one_unfinished(db: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    reload(db, started=minutes(-30), done=None)
    monkeypatch.setattr(resync_run, "_now", lambda: NOW)
    resync_run.begin(db, run_id="r2", by="ops", tables=["app.other"], estimates={}, unit=None)
    running = resync_run.state(db, now=minutes(1))
    assert running.running and T not in running.reloading
    assert state(db, resync=running).state == "reload_unfinished"


def test_a_table_the_running_resync_has_not_reached_keeps_its_state(db: Any,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """Its row is the earlier reload's, finished: the table is judged by it until the resync
    starts it over (rollback's resync check covers the running resync itself)."""
    reload(db, started=minutes(-60), done=minutes(-50))
    match(db, as_of=minutes(-40), recorded=minutes(-35))
    monkeypatch.setattr(resync_run, "_now", lambda: NOW)
    resync_run.begin(db, run_id="r2", by="ops", tables=["app.first", T], estimates={}, unit=None)
    running = resync_run.state(db, now=minutes(1))
    assert running.running and T in running.reloading
    assert state(db, resync=running).state == "verified"


def test_a_pass_that_started_during_the_reload_and_ended_after_it_does_not_count(db: Any) -> None:
    """Its as-of decides, not when it was recorded: it read part of the table before the reload
    wrote it."""
    reload(db, started=minutes(-30), done=minutes(-20))
    match(db, as_of=minutes(-25), recorded=minutes(-5))
    found = state(db)
    assert found.state == "not_verified_since_reload"
    assert found.last_match_at is not None and found.reload_done_at is not None
    assert found.last_match_at > found.reload_done_at


def test_a_reloaded_table_never_matched_is_not_verified_since_its_reload(db: Any) -> None:
    reload(db, started=minutes(-30), done=minutes(-20))
    assert state(db).state == "not_verified_since_reload"


def test_a_match_before_a_reset_is_not_verified_and_one_after_it_is(db: Any) -> None:
    match(db, as_of=minutes(-60), recorded=minutes(-55))
    assert state(db, reset_at=minutes(-30)).state == "not_verified_since_reset"
    match(db, as_of=minutes(-20), recorded=minutes(-15))
    assert state(db, reset_at=minutes(-30)).state == "verified"
    assert state(db, reset_at=minutes(-30)).changes_after == ns(minutes(-20))
    # A reset with no match at all: never verified.
    assert state(db, reset_at=minutes(-30), table="app.other").state == "never"


def test_after_both_the_later_one_is_named(db: Any) -> None:
    match(db, as_of=minutes(-60), recorded=minutes(-55))
    reload(db, started=minutes(-40), done=minutes(-35))
    assert state(db, reset_at=minutes(-30)).state == "not_verified_since_reset"
    assert state(db, reset_at=minutes(-50)).state == "not_verified_since_reload"
    # A match between the reload and the reset still does not count.
    match(db, as_of=minutes(-33), recorded=minutes(-32))
    assert state(db, reset_at=minutes(-30)).state == "not_verified_since_reset"


def test_differs_as_verify_log_says(db: Any) -> None:
    match(db, as_of=minutes(-60), recorded=minutes(-55))
    mismatch(db, recorded=minutes(-50))
    assert state(db).state == "differs"
    assert state(db).changes_after is None
    # A reload after the mismatch replaced the rows: the difference no longer speaks for them.
    reload(db, started=minutes(-40), done=minutes(-30))
    assert state(db).state == "not_verified_since_reload"
    # A difference found after the reload does.
    mismatch(db, recorded=minutes(-20))
    assert state(db).state == "differs"
    # A match after it clears it.
    match(db, as_of=minutes(-15), recorded=minutes(-10))
    assert state(db).state == "verified"


def test_table_states_keeps_the_order_of_the_tables(db: Any) -> None:
    match(db, as_of=minutes(-5), recorded=minutes(-4), table="app.b")
    found = trust.table_states(db, ["app.c", "app.b", "app.a"], reset_at=None)
    assert list(found) == ["app.c", "app.b", "app.a"]
    assert [s.state for s in found.values()] == ["never", "verified", "never"]


def test_summary(db: Any) -> None:
    tables = [f"app.t{n:02}" for n in range(25)]
    for table in tables[:2]:
        reload(db, started=minutes(-30), done=minutes(-20), table=table)
        match(db, as_of=minutes(-10), recorded=minutes(-5), table=table)
    reload(db, started=minutes(-30), done=minutes(-20), table=tables[2])
    reload(db, started=minutes(-30), done=None, table=tables[3])
    found = trust.summary(trust.table_states(db, tables, reset_at=None))
    assert found == {"unverified": 23, "unverified_tables": tables[2:22],
                     "by_state": {"verified": 2, "reload_unfinished": 1, "not_verified_since_reload": 1, "never": 21},
                     "not_loaded": 22}


def test_summary_counts_every_table_not_loaded_before_the_first_load(db: Any) -> None:
    tables = ["app.a", "app.b"]
    assert trust.summary(trust.table_states(db, tables, reset_at=None))["not_loaded"] == 2
    reload(db, started=minutes(-30), done=minutes(-20), table="app.a")
    assert trust.summary(trust.table_states(db, tables, reset_at=None))["not_loaded"] == 1


def test_the_verifier_progress_key() -> None:
    assert trust.VERIFY_CURRENT == "current"


# --------------------------------------------------------------------------- the dead-letter purge (D17)


def purged(at: datetime, *, key: str = T, by: str = "alice", number: int = 3) -> dict[str, Purge]:
    return {key: Purge(key, at, by, number)}


def test_a_purge_after_the_match_is_the_reason_until_a_later_match(db: Any) -> None:
    """The state stays not_verified_since_reset (no new value); ``purged`` names the purge."""
    match(db, as_of=minutes(-60), recorded=minutes(-55))
    purge = purged(minutes(-30))
    found = state(db, purges=purge)
    assert (found.state, found.purged, found.changes_after) == ("not_verified_since_reset", purge[T], None)
    # A match as of a time before the purge, recorded after it, does not clear it: its as-of decides.
    match(db, as_of=minutes(-35), recorded=minutes(-20))
    assert state(db, purges=purge).state == "not_verified_since_reset"
    match(db, as_of=minutes(-25), recorded=minutes(-20))
    after = state(db, purges=purge)
    assert (after.state, after.purged) == ("verified", None)


def test_a_reload_that_finished_after_the_purge_clears_it(db: Any) -> None:
    """The reload copied DSQL's rows, the purged changes with them: the table is judged by its
    reload, as any reloaded table."""
    match(db, as_of=minutes(-60), recorded=minutes(-55))
    purge = purged(minutes(-40))
    reload(db, started=minutes(-30), done=minutes(-20))
    found = state(db, purges=purge)
    assert (found.state, found.purged) == ("not_verified_since_reload", None)
    match(db, as_of=minutes(-15), recorded=minutes(-10))
    assert state(db, purges=purge).state == "verified"
    # A reload that finished before the purge does not.
    other = SqliteDb()
    match(other, as_of=minutes(-60), recorded=minutes(-55))
    reload(other, started=minutes(-50), done=minutes(-45))
    match(other, as_of=minutes(-44), recorded=minutes(-43))
    late = state(other, purges=purged(minutes(-30)))
    assert (late.state, late.purged) == ("not_verified_since_reset", purged(minutes(-30))[T])


@pytest.mark.parametrize("purge_first", [True, False])
def test_a_reset_and_a_purge_in_either_order(db: Any, purge_first: bool) -> None:
    """The effective reset is the later of the two; ``purged`` only when the purge is it. A match
    after both clears both."""
    match(db, as_of=minutes(-60), recorded=minutes(-55))
    purge_at, reset_at = (minutes(-40), minutes(-30)) if purge_first else (minutes(-30), minutes(-40))
    purge = purged(purge_at)
    found = state(db, reset_at=reset_at, purges=purge)
    assert found.state == "not_verified_since_reset"
    assert found.purged == (None if purge_first else purge[T])
    # A match between the two clears the earlier one only.
    match(db, as_of=minutes(-35), recorded=minutes(-34))
    between = state(db, reset_at=reset_at, purges=purge)
    assert between.state == "not_verified_since_reset"
    assert between.purged == (None if purge_first else purge[T])
    match(db, as_of=minutes(-25), recorded=minutes(-24))
    assert state(db, reset_at=reset_at, purges=purge).state == "verified"


def test_a_purge_of_every_table(db: Any) -> None:
    """A letter whose table did not map back: "*" counts for each table; the newer of a table's
    own entry and "*" is its purge."""
    for table in (T, "app.items"):
        match(db, as_of=minutes(-60), recorded=minutes(-55), table=table)
    purges = {**purged(minutes(-40), key=EVERY, by="bob"), **purged(minutes(-30))}
    found = trust.table_states(db, [T, "app.items"], reset_at=None, purges=purges)
    assert found[T].purged == purges[T] and found["app.items"].purged == purges[EVERY]
    # Both still stand for app.orders: the dead letters row and the verified check count both.
    assert trust.standing_purges(found, purges) == [purges[EVERY], purges[T]]
    assert trust.standing_purges(found, purges, ["app.items"]) == [purges[EVERY]]


def test_a_never_verified_or_differing_table_keeps_its_state(db: Any) -> None:
    purge = purged(minutes(-30))
    assert (state(db, purges=purge).state, state(db, purges=purge).purged) == ("never", None)
    mismatch(db, recorded=minutes(-20))
    assert state(db, purges=purge).state == "differs"


def test_table_states_reads_the_record_itself() -> None:
    """Without ``purges`` it reads ``dlq_purges`` from status_cache: rollback, run's status
    document and the verifier all get it."""
    from .test_dlq_purge import Db         # SqliteDb without FOR UPDATE

    db = Db()
    match(db, as_of=minutes(-60), recorded=minutes(-55))
    db.clock = minutes(-30)
    dlq_purge.record(db, [("shop.orders", 1)], {"shop.orders": T}, by="alice")
    db.commit()
    found = state(db)
    assert found.purged is not None and (found.purged.at, found.purged.by, found.purged.count) == (minutes(-30),
                                                                                                  "alice", 1)


def test_the_summary_names_the_purge_only_while_it_stands(db: Any) -> None:
    for table in (T, "app.items"):
        match(db, as_of=minutes(-60), recorded=minutes(-55), table=table)
    purge = purged(minutes(-30))
    summary = trust.summary(trust.table_states(db, [T, "app.items"], reset_at=None, purges=purge))
    assert summary["purge"] == {"at": minutes(-30).isoformat(), "by": "alice", "tables": [T]}
    assert summary["by_state"] == {"verified": 1, "not_verified_since_reset": 1}
    match(db, as_of=minutes(-10), recorded=minutes(-5))
    assert "purge" not in trust.summary(trust.table_states(db, [T, "app.items"], reset_at=None, purges=purge))
