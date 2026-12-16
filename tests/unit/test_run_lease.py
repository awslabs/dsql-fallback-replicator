# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``run`` releases its lease on the connection that is open when it stops.

A failed heartbeat closes the main thread's connection and the next heartbeat opens another.
The cleanup used to get only the connection the heartbeat loop returned, so when run ended
with an exception it released on the first, closed connection: the release failed and the
connection the reconnect opened was never closed. Where the lease was still ours (a worker
failure after a reconnect, or a lease frozen and then unfrozen within the TTL) it stayed held
until its TTL ran out, and a standby on another host was refused until then.

These tests drive ``run_replicator`` with fake connections, a fake lease row and a fake
replication, so only the main thread's lease handling is real. The fake row checks which
connection each lease call went to and with which owner; what the real release statement
changes is checked against its SQL at the end.
"""

from __future__ import annotations

import io
import threading
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, Callable, Optional, Sequence, cast

import psycopg
import pytest

from dsql_fallback_replicator.cli import run_cmd
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.host import ProcessIdentity
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.meta import lease
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.kinesis import KinesisUnavailable
from dsql_fallback_replicator.target.dialect import dialect_for

ME = ProcessIdentity("i-0aaaaaaaaaaaaaaaa", 4242, 1_800_000_000)
OTHER = "i-0bbbbbbbbbbbbbbbb:777:1800000100"
# A regression that keeps the heartbeat loop going fails the test at this tick instead of
# hanging it: the loop runs every millisecond here.
GIVE_UP_AT_TICK = 50


class FakeDb:
    """A connection that fails like a driver once closed and remembers what tried to use it."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.closes = 0
        self.used_after_close: list[str] = []

    def use(self, what: str) -> None:
        if self.closes:
            self.used_after_close.append(what)
            raise psycopg.OperationalError("the connection is closed")

    def rollback(self) -> None:
        self.use("rollback")

    def commit(self) -> None:
        self.use("commit")

    def close(self) -> None:
        self.closes += 1


Step = Callable[["LeaseRow"], None]


def drop(row: "LeaseRow") -> None:
    raise psycopg.OperationalError("consuming input failed: server closed the connection unexpectedly")


def steal(row: "LeaseRow") -> None:
    row.owner = OTHER


def freeze(row: "LeaseRow") -> None:
    row.frozen = True


@dataclass
class LeaseRow:
    """Stands in for ``lease.acquire``, ``heartbeat`` and ``release``.

    Its release, like the real one, only clears the owner and only when it is ours; the real
    statement is checked by ``test_the_release_statement_clears_only_this_owner``."""

    script: list[Step] = field(default_factory=list)   # what happens at each heartbeat, in order
    owner: Optional[str] = None
    frozen: bool = False
    acquire_error: Optional[BaseException] = None
    releases: list[tuple[str, bool]] = field(default_factory=list)   # (connection, was ours)
    beats: int = 0

    def acquire(self, db: FakeDb, me: ProcessIdentity, ttl: int, *, is_alive: Any) -> lease.Decision:
        db.use("acquire")
        if self.acquire_error is not None:
            raise self.acquire_error
        self.owner = me.owner_id
        return lease.Decision.TAKE_FREE

    def heartbeat(self, db: FakeDb, owner: str) -> None:
        db.use("heartbeat")
        self.beats += 1
        if self.script:
            self.script.pop(0)(self)
        if self.frozen:
            raise lease.FrozenError("replication is frozen by rollback")
        if self.owner != owner:
            raise lease.LeaseLostError("this replicator lost its lease")

    def release(self, db: FakeDb, owner: str) -> bool:
        db.use("release")
        mine = self.owner == owner
        if mine:
            self.owner = None
        self.releases.append((db.name, mine))
        return mine


class FakeReplication:
    """Ends run from ``tick``: with an exception, or by asking it to stop."""

    def __init__(self, stop: threading.Event, *, end_at_tick: Optional[int], failure: Optional[BaseException]) -> None:
        self.stop_event = stop
        self.end_at_tick = end_at_tick
        self.failure = failure
        self.ticks = 0
        self.stopped = 0
        self.watch = _Watch()

    def start(self, db: FakeDb, *, catalogs: Any = None) -> None:
        db.use("start")
        self.catalogs = catalogs

    def tick(self) -> None:
        self.ticks += 1
        if self.ticks >= GIVE_UP_AT_TICK:
            raise AssertionError(f"run did not end by tick {GIVE_UP_AT_TICK}")
        if self.end_at_tick is None or self.ticks < self.end_at_tick:
            return
        if self.failure is not None:
            raise self.failure
        self.stop_event.set()

    def notify(self, subject: str, body: str) -> None:
        pass

    def stop(self) -> None:
        self.stopped += 1


class _Watch:
    def add(self, activity: Any) -> Any:
        return _Unregistered()


class _Unregistered:
    def register(self) -> None:
        """Left out: a registered activity would stay on the test thread after the test."""


@dataclass
class FakeServices(Services):
    opened: list[FakeDb] = field(default_factory=list)
    attempts: int = 0
    reachable: Callable[[int], bool] = lambda attempt: True   # attempt 1 is run's first connection

    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        self.attempts += 1
        if not self.reachable(self.attempts):
            raise TargetUnavailable("cannot connect to the target", why="connection refused")
        db = FakeDb(f"db{len(self.opened) + 1}")
        self.opened.append(db)
        return db


class FakeClock:
    """Each reading is ``step`` seconds after the last: one failed heartbeat outlasts the TTL."""

    def __init__(self, step: float) -> None:
        self.now, self.step = 0.0, step

    def monotonic(self) -> float:
        self.now += self.step
        return self.now


@pytest.fixture
def cfg(minimal: dict[str, Any]) -> ReplicatorConfig:
    minimal["lease"] = {"ttl_seconds": 15}
    return ReplicatorConfig.model_validate(minimal)


def run(monkeypatch: pytest.MonkeyPatch, tmp_path: Any, cfg: ReplicatorConfig, row: LeaseRow, *,
        end_at_tick: Optional[int] = None, failure: Optional[BaseException] = None,
        startup_error: Optional[BaseException] = None,
        reachable: Callable[[int], bool] = lambda attempt: True) -> tuple[FakeServices, str, Optional[BaseException], Any]:
    """Run until the replication or a heartbeat ends it; returns the services, the log, what run
    raised and its result. ``end_at_tick`` None: only a heartbeat can end it."""
    monkeypatch.delenv("NOTIFY_SOCKET", raising=False)
    stop = threading.Event()
    replication = FakeReplication(stop, end_at_tick=end_at_tick, failure=failure)

    def startup_checks(cfg: ReplicatorConfig, services: Services, db: FakeDb) -> Any:
        """The start judgement as run uses it: the configuration and the catalogs to start with."""
        db.use("startup checks")
        if startup_error is not None:
            raise startup_error
        return SimpleNamespace(cfg=cfg, catalogs=None)

    monkeypatch.setattr(run_cmd, "_startup_checks", startup_checks)
    monkeypatch.setattr(run_cmd, "Replication", lambda *args, **kwargs: replication)
    monkeypatch.setattr(lease, "acquire", row.acquire)
    monkeypatch.setattr(lease, "heartbeat", row.heartbeat)
    monkeypatch.setattr(lease, "release", row.release)
    services = FakeServices(aws=cast(Any, None), resolver=cast(Any, None), identity_factory=lambda: ME,
                            state_dir=tmp_path, kinesis_factory=lambda cfg: cast(Any, None),
                            metrics_factory=lambda cfg: None, notifier_factory=lambda cfg: None,
                            reachable=reachable)
    stream = io.StringIO()
    raised: Optional[BaseException] = None
    result: Any = None
    try:
        result = run_cmd.run_replicator(cfg, services, stop=stop, log=configure_logging("INFO", stream),
                                        heartbeat_interval=0.001)
    except BaseException as exc:  # noqa: BLE001 - the test inspects what run raised
        raised = exc
    if replication.ticks:
        assert replication.stopped == 1   # the workers end before the release
    return services, stream.getvalue(), raised, result


def assert_each_closed_once_and_not_reused(services: FakeServices) -> None:
    for db in services.opened:
        assert db.closes == 1, f"{db.name} closed {db.closes} times"
        assert db.used_after_close == [], f"{db.name} used after it was closed: {db.used_after_close}"


@pytest.mark.parametrize("reconnect", [True, False], ids=["after a reconnect", "same connection"])
@pytest.mark.parametrize("ending", ["worker failure", "stop", "lease lost", "frozen"])
def test_release_goes_to_the_connection_that_is_open(monkeypatch: pytest.MonkeyPatch, tmp_path: Any,
                                                     cfg: ReplicatorConfig, ending: str, reconnect: bool) -> None:
    # Ticks run before each heartbeat. With a reconnect: heartbeat 1 drops db1, heartbeat 2 opens
    # db2 and succeeds, and run ends at tick 3 (or in heartbeat 2, for a lost or frozen lease).
    first: list[Step] = [drop] if reconnect else []
    script = {"worker failure": first, "stop": first, "lease lost": first + [steal], "frozen": first + [freeze]}[ending]
    end_at_tick = len(script) + 2 if ending in ("worker failure", "stop") else None
    row = LeaseRow(script=list(script))
    failure = ReplicatorError("a shard worker failed", why="test")
    services, logs, raised, result = run(monkeypatch, tmp_path, cfg, row, end_at_tick=end_at_tick,
                                         failure=failure if ending == "worker failure" else None)
    expected = {"worker failure": ReplicatorError, "stop": None, "lease lost": lease.LeaseLostError,
                "frozen": lease.FrozenError}[ending]
    if expected is None:
        assert raised is None and result == ExitCode.OK
    else:
        assert isinstance(raised, expected), raised
    # Every scripted heartbeat ran, then one good one before the worker failure or the stop
    # request (which lets the heartbeat of its own interval run first).
    assert row.beats == len(script) + {"worker failure": 1, "stop": 2}.get(ending, 0)
    if ending == "worker failure":
        assert raised is failure
    if ending == "frozen":
        assert isinstance(raised, lease.FrozenError) and raised.exit_code == ExitCode.FROZEN

    names = [db.name for db in services.opened]
    assert names == (["db1", "db2"] if reconnect else ["db1"])   # the release opened nothing more
    still_ours = ending != "lease lost"
    assert row.releases == [(names[-1], still_ours)]        # released once, as this owner, on the open one
    assert_each_closed_once_and_not_reused(services)
    assert ('"msg": "lease released"' in logs) is still_ours
    assert "lease not released" not in logs


def test_a_worker_failure_after_a_reconnect_still_counts_as_a_crash(monkeypatch: pytest.MonkeyPatch,
                                                                     tmp_path: Any, cfg: ReplicatorConfig) -> None:
    row = LeaseRow(script=[drop])
    failure = ReplicatorError("a shard worker failed", why="test")
    services, _, raised, _ = run(monkeypatch, tmp_path, cfg, row, end_at_tick=3, failure=failure)
    assert raised is failure
    assert services.sentinel(cfg).consecutive_fatal == 1


@pytest.mark.parametrize("target_back", [True, False], ids=["target back", "target still down"])
@pytest.mark.parametrize("reconnect_refused", [False, True], ids=["before the next heartbeat", "reconnect refused"])
@pytest.mark.parametrize("ending", ["worker failure", "kinesis unavailable"])
def test_an_ending_while_no_connection_is_open_releases_on_a_new_one(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Any, cfg: ReplicatorConfig, ending: str,
        reconnect_refused: bool, target_back: bool) -> None:
    # Heartbeat 1 drops db1 and leaves no connection open. Then tick 2 ends run before another
    # heartbeat, or heartbeat 2 cannot reconnect and tick 3 ends run. The lease is still ours
    # (its last renewal is younger than the TTL), so the release opens a connection, as a stop
    # does when its last heartbeat failed; if the target is still down it gives up at once.
    # One ending counts as a crash and one does not.
    failure: BaseException = (ReplicatorError("a shard worker failed", why="test") if ending == "worker failure"
                              else KinesisUnavailable("GetRecords: endpoint unreachable"))
    release_attempt = 3 if reconnect_refused else 2
    row = LeaseRow(script=[drop])
    services, logs, raised, _ = run(
        monkeypatch, tmp_path, cfg, row, end_at_tick=release_attempt, failure=failure,
        reachable=lambda attempt: attempt == 1 or (attempt == release_attempt and target_back))
    assert raised is failure
    assert row.beats == 1
    assert logs.count('"msg": "lease heartbeat failed"') == release_attempt - 1
    assert services.attempts == release_attempt                 # one connect for the release, no retry
    if target_back:
        assert [db.name for db in services.opened] == ["db1", "db2"]
        assert row.releases == [("db2", True)] and row.owner is None
        assert '"msg": "lease released"' in logs and "lease not released" not in logs
    else:
        assert [db.name for db in services.opened] == ["db1"]
        assert row.releases == [] and row.owner == ME.owner_id
        assert logs.count("lease not released; it expires after its TTL") == 1
        assert "cannot connect to the target" in logs
    assert_each_closed_once_and_not_reused(services)
    # The ending still counts (or not) as it did: the release does not replace the exception.
    assert services.sentinel(cfg).consecutive_fatal == (1 if ending == "worker failure" else 0)


def test_heartbeats_failing_for_a_ttl_do_not_connect_to_release(monkeypatch: pytest.MonkeyPatch, tmp_path: Any,
                                                                 cfg: ReplicatorConfig) -> None:
    # The failed heartbeat closed db1 and the lease has expired by now. The release does not
    # reuse the closed connection, nor open one: the target most likely still cannot be
    # reached, and a connect attempt would only delay the exit. It is reachable here, to show
    # that no attempt is made.
    monkeypatch.setattr(run_cmd, "time", FakeClock(step=cfg.lease.ttl_seconds + 1.0))
    row = LeaseRow(script=[drop])
    services, logs, raised, _ = run(monkeypatch, tmp_path, cfg, row)
    assert isinstance(raised, lease.LeaseLostError)
    assert raised.what == "lease heartbeats failed for longer than the lease TTL"
    assert not raised.counts_as_crash                       # an outage is not a crash
    assert services.attempts == 1 and [db.name for db in services.opened] == ["db1"]
    assert row.releases == [] and row.owner == ME.owner_id
    assert logs.count("lease not released; it expires after its TTL") == 1
    assert "the lease has expired already" in logs
    assert_each_closed_once_and_not_reused(services)


@pytest.mark.parametrize("refusal", ["frozen at start", "lease held", "startup check failed"])
def test_a_lease_never_taken_is_not_released(monkeypatch: pytest.MonkeyPatch, tmp_path: Any,
                                             cfg: ReplicatorConfig, refusal: str) -> None:
    row = LeaseRow(owner=OTHER)
    error: BaseException
    if refusal == "lease held":
        error = lease.LeaseHeldError("another replicator holds the lease")
        row.acquire_error = error
        services, logs, raised, _ = run(monkeypatch, tmp_path, cfg, row)
    else:
        error = (lease.FrozenError("replication is frozen by rollback") if refusal == "frozen at start"
                 else ReplicatorError("the _dfr_meta schema is too old", why="test"))
        services, logs, raised, _ = run(monkeypatch, tmp_path, cfg, row, startup_error=error)
    assert raised is error
    assert row.releases == [] and row.owner == OTHER
    assert [db.name for db in services.opened] == ["db1"]
    assert_each_closed_once_and_not_reused(services)
    assert "lease released" not in logs and "lease not released" not in logs


class RecordingDb:
    """Records what ``lease.release`` sends; the UPDATE reports one changed row."""

    def __init__(self, engine: str) -> None:
        self.dialect = dialect_for(engine)
        self.sent: list[tuple[str, tuple[Any, ...]]] = []
        self.commits = 0

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        self.sent.append((sql, tuple(params)))
        return 1

    def commit(self) -> None:
        self.commits += 1


@pytest.mark.parametrize("engine", ["aurora-postgresql", "aurora-mysql"])
def test_the_release_statement_clears_only_this_owner(engine: str) -> None:
    # The fake row above relies on this: the release leaves another owner's lease alone (the
    # WHERE names this owner) and leaves a freeze in place (it sets no frozen_* column).
    db = RecordingDb(engine)
    assert lease.release(cast(Any, db), ME.owner_id) is True
    update = [(sql, params) for sql, params in db.sent if sql.startswith("UPDATE")]
    assert len(update) == 1 and db.commits == 1
    sql, params = update[0]
    assignments, where = sql.split(" SET ", 1)[1].split(" WHERE ", 1)
    assert where == "id = 1 AND owner_id = %s" and params == (ME.owner_id,)
    assert "owner_id = NULL" in assignments and "frozen" not in assignments
