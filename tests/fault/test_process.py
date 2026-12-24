# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Appendix A, the replicator process: crashes, restarts, a second instance, lease loss, crash
loops, a full log disk, configuration changes, a hung process and an upgraded binary."""

from __future__ import annotations

import errno
import io
import json
import random
import threading
import time
from pathlib import Path
from typing import Any

import pytest
import yaml

from dsql_fallback_replicator.apply.applier import SimulatedCrash
from dsql_fallback_replicator.cli import admin_mapping
from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.host import ProcessIdentity, readable_owner
from dsql_fallback_replicator.meta import lease
from dsql_fallback_replicator.sentinel import STATE_DIR_ENV, SentinelError
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis

from ..integration.apply_env import target_ddl
from ..integration.conftest import FakeAws
from ..integration.test_run_replication import Stream
from .harness import KINESIS_CREATED, Connections, Scenario, order, user

pytestmark = pytest.mark.integration

HOST = "i-0aaaaaaaaaaaaaaaa"
OTHER_HOST = "i-0bbbbbbbbbbbbbbbb"


def identity(instance: str, pid: int) -> ProcessIdentity:
    return ProcessIdentity(instance_id=instance, pid=pid, started_at=1_800_000_000 + pid)


def leave_lease(s: Scenario, owner: ProcessIdentity, *, age_seconds: int = 0) -> None:
    """The lease row a killed process leaves behind: it never ran its release."""
    heartbeat = (f"UTC_TIMESTAMP(6) - INTERVAL {age_seconds} SECOND" if s.mysql
                 else f"now() - interval '{age_seconds} seconds'")
    s.sql(f"UPDATE {s.meta('lease')} SET owner_id = %s, instance_id = %s, acquired_at = {s.now_sql}, "
          f"heartbeat_at = {heartbeat} WHERE id = 1", params=(owner.owner_id, owner.instance_id))


@pytest.mark.parametrize("point", ["before_commit", "after_commit"])
def test_a01_process_crash_then_restart_resumes_from_the_checkpoints(scenario: Any, point: str) -> None:
    """A1: EC2 restart or process crash.

    Requirements: 1-6, 3-2, 3-12, 7-4, 7-7

    The process dies just before or just after a commit and leaves its lease behind. A new process
    on the same instance takes the lease at once (the old PID is gone); one on another instance
    must wait for the TTL. The restart resumes every shard from its checkpoint: the batch that
    committed is skipped by LWW, the one that did not is applied again. The target, the watermarks
    and the ledger end as if nothing had happened.
    """
    s: Scenario = scenario(concurrency={"batch_rows": 7})
    kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=5)
    kinesis.put_many(stream.payloads(60), rng=random.Random(2), duplicate_ratio=0.1)
    first = identity(HOST, 1111)
    commits = {"n": 0}

    def crash_on_third(name: str) -> None:
        if name == point:
            commits["n"] += 1
            if commits["n"] == 3:
                raise SimulatedCrash(point)

    outcome = s.run(kinesis, identity=first, kill_point=crash_on_third, timeout=10)
    assert isinstance(outcome.error, SimulatedCrash), outcome
    assert s.orders() != stream.present()
    leave_lease(s, first)

    elsewhere = s.run(kinesis, identity=identity(OTHER_HOST, 3333), timeout=5)
    assert isinstance(elsewhere.error, lease.LeaseHeldError), elsewhere      # the TTL has not passed

    started = time.monotonic()
    outcome = s.run(kinesis, lambda: s.orders() == stream.present(), identity=identity(HOST, 2222),
                    pid_alive=lambda pid: pid == 2222)
    assert outcome.ok, outcome.logs[-3000:]
    assert '"lease": "previous owner on this host is gone"' in outcome.logs
    assert time.monotonic() - started < 15
    assert s.orders() == stream.present()
    watermarks = dict(s.rows(f"SELECT pk, ts_ns FROM {s.meta('watermark')} WHERE table_key = %s",
                             (f"{s.schema}.orders",)))
    assert {int(k): int(v) for k, v in watermarks.items()} == stream.latest_ts
    assert s.count("tx_ledger", "status <> 'complete' OR received_count <> total_records") == 0

    # Another instance after the TTL: the lease has expired and is taken over.
    leave_lease(s, identity(HOST, 2222), age_seconds=3600)
    kinesis.put_many(stream.payloads(5), rng=random.Random(3))
    outcome = s.run(kinesis, lambda: s.orders() == stream.present(), identity=identity(OTHER_HOST, 3333))
    assert outcome.ok and '"lease": "expired"' in outcome.logs, outcome.logs[-2000:]


def test_a20_a_second_instance_is_refused(scenario: Any) -> None:
    """A20: a second instance starts while the first one runs.

    Requirements: 3-10, 3-12

    The second ``run`` (another EC2 instance) refuses to start and names the owner of the lease
    and its last heartbeat. The first one is not disturbed and keeps applying.
    """
    s: Scenario = scenario()
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=11)
    kinesis.put_many(stream.payloads(10))
    first = identity(HOST, 1111)
    seen: dict[str, Any] = {}

    def done() -> bool:
        if "second" not in seen and s.orders() == stream.present():
            seen["second"] = s.run(kinesis, identity=identity(OTHER_HOST, 2222), timeout=5)
            kinesis.put_many(stream.payloads(10))
        return "second" in seen and s.orders() == stream.present()

    outcome = s.run(kinesis, done, identity=first)
    assert outcome.ok, outcome.logs[-3000:]
    second = seen["second"]
    assert isinstance(second.error, lease.LeaseHeldError), second
    assert readable_owner(first.owner_id) in (second.error.why or "") and "last seen" in (second.error.why or "")
    assert s.orders() == stream.present()


@pytest.mark.parametrize("how", ["taken-over", "partitioned"])
def test_a21_lease_lost_while_running_stops_without_a_second_writer(scenario: Any, how: str) -> None:
    """A21: the lease is lost while running (a network partition, then another instance takes over).

    Requirements: 3-13, 3-14

    taken-over: another instance owns the lease while this one can still reach the target; the next
    lease-checked commit finds it and run stops without committing. partitioned: this instance cannot
    reach the target; once its heartbeats have failed for the TTL it stops by itself (not counted as
    a crash), and the other instance, which took the expired lease, applies everything. Either way
    no change is committed by the instance that lost the lease.
    """
    s: Scenario = scenario()
    cfg = s.cfg.model_copy(update={"lease": s.cfg.lease.model_copy(update={"ttl_seconds": 1})})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(order(s.schema, 1, 1, 100))
    services = s.services(kinesis, identity=identity(HOST, 1111))
    conns = Connections(s, services)
    other = identity(OTHER_HOST, 2222)
    phase: dict[str, Any] = {"n": 0}

    def done() -> bool:
        if phase["n"] == 0 and s.orders() == {1: 1}:
            if how == "taken-over":
                leave_lease(s, other)
            else:
                conns.down = True
                conns.cut()
            phase["sequences"] = s.sequences()
            kinesis.put(order(s.schema, 2, 2, 200))
            phase["n"] = 1
        return False

    outcome = s.run(services=services, cfg=cfg, done=done, timeout=15)
    assert isinstance(outcome.error, lease.LeaseLostError), outcome
    assert s.orders() == {1: 1} and s.sequences() == phase["sequences"]
    if how == "taken-over":
        assert s.scalar(f"SELECT owner_id FROM {s.meta('lease')}") == other.owner_id    # not released by us
        return
    assert "heartbeats failed for longer than the lease TTL" in outcome.error.what
    assert services.sentinel(cfg).consecutive_fatal == 0
    # The other instance takes the lease once it expired by the target's clock. The stopped one
    # timed its heartbeats on its own clock, which may run a little ahead of the database's (a
    # TTL of 1 s leaves no margin for that): wait for the expiry as the database sees it.
    expired = (f"heartbeat_at < {s.now_sql} - INTERVAL 1100000 MICROSECOND" if s.mysql
               else "heartbeat_at < now() - interval '1.1 seconds'")
    deadline = time.monotonic() + 10
    while not s.count("lease", expired) and time.monotonic() < deadline:
        time.sleep(0.05)
    outcome = s.run(kinesis, lambda: s.orders() == {1: 1, 2: 2}, cfg=cfg, identity=other)
    assert outcome.ok and '"lease": "expired"' in outcome.logs, outcome.logs[-2000:]


def write_config(s: Scenario, path: Path) -> Path:
    path.write_text(yaml.safe_dump(s.cfg.model_dump(mode="json", exclude_none=True)), encoding="utf-8")
    return path


def test_a22_crash_loop_writes_the_sentinel_until_cleared(scenario: Any, tmp_path: Path,
                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    """A22: crash loop (a persistent fault restarting cannot fix).

    Requirements: 8-11, 8-17(i)

    A mapped target table disappears: every start finds it again, so run stops with exit 2, which
    the systemd unit does not restart, and does not count it. The instance role loses its Kinesis
    permission: every run fails the same way at start, and counts. After policy.crash_loop_limit
    consecutive fatal exits run writes the sentinel and from then on exits with code 3 at once,
    which the unit does not restart either. ``run --reset-crash-limit`` removes it; with the cause
    fixed, run starts again.
    """
    s: Scenario = scenario(policy={"crash_loop_limit": 3})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(order(s.schema, 1, 1, 100))
    s.sql(f"DROP TABLE {s.q('orders')}")
    for _ in range(4):
        outcome = s.run(kinesis, timeout=5)
        assert isinstance(outcome.error, ConfigError) and outcome.error.exit_code == ExitCode.CONFIG_ERROR, outcome
    s.sql(target_ddl(s.engine, s.schema)[1])          # orders exists again

    class DeniedAws(FakeAws):
        def kinesis_stream(self, arn: str) -> object:
            raise ReplicatorError("cannot describe the Kinesis stream", why="AccessDeniedException")

    working, s.aws = s.aws, DeniedAws()
    for _ in range(3):
        outcome = s.run(kinesis, timeout=5)
        assert isinstance(outcome.error, ReplicatorError) and not isinstance(outcome.error, SentinelError), outcome
    suppressed = s.run(kinesis, timeout=5)
    assert isinstance(suppressed.error, SentinelError) and suppressed.error.exit_code == ExitCode.SENTINEL
    unit = (Path(__file__).parents[2] / "deploy" / "dsql-fallback-replicator.service").read_text(encoding="utf-8")
    assert "RestartPreventExitStatus=2 3 4" in unit

    monkeypatch.setenv(STATE_DIR_ENV, str(s.state_dir))
    from ..integration.conftest import PASSWORD_ENV

    monkeypatch.setenv(PASSWORD_ENV, s.target.password)
    assert main([str(write_config(s, tmp_path / "config.yaml")), "run", "--reset-crash-limit", "--yes"]) == ExitCode.OK
    s.aws = working                                   # the cause fixed: the permission is back
    outcome = s.run(kinesis, lambda: s.orders() == {1: 1})
    assert outcome.ok, outcome.logs[-3000:]


class FullDisk(io.TextIOBase):
    """A log destination whose writes fail like a full disk."""

    def __init__(self) -> None:
        self.attempts = 0

    def write(self, text: str) -> int:
        self.attempts += 1
        raise OSError(errno.ENOSPC, "No space left on device")


def test_a23_a_full_log_disk_does_not_stop_replication(scenario: Any, capsys: pytest.CaptureFixture[str]) -> None:
    """A23: the disk is full and log writes fail.

    Requirements: 7-8

    Every log write fails with ENOSPC. Replication state lives in the target, so run applies
    everything and stops cleanly; only the log lines are lost.
    """
    s: Scenario = scenario()
    kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=13)
    kinesis.put_many(stream.payloads(30), rng=random.Random(4))
    disk = FullDisk()
    outcome = s.run(kinesis, lambda: s.orders() == stream.present(), log_stream=disk)
    capsys.readouterr()                       # logging reports each failed write on stderr
    assert outcome.ok, outcome
    assert disk.attempts > 0 and s.orders() == stream.present()


def test_a24_a_changed_configuration_is_checked_again(scenario: Any) -> None:
    """A24: the configuration file changes.

    Requirements: 2-2

    The operator excludes a table. ``init`` checks the new configuration again, ``tables``
    shows the table as excluded, and the restarted run stops replicating it. A broken change (an
    override to a table that does not exist) makes init fail with the reason and run refuse to start.
    """
    s: Scenario = scenario()
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(order(s.schema, 1, 1, 100))
    kinesis.put(user(s.schema, 1, "a@x", 100))
    assert s.run(kinesis, lambda: s.orders() == {1: 1} and s.users() == {1: "a@x"}).ok

    excluded = s.target.config(mapping={"exclude_tables": [f"{s.schema}.users"]})
    out = io.StringIO()
    assert run_init(excluded, s.services(), config_label="t.yaml", out=out,
                    options=InitOptions(forward_cdc_stopped=True)) == ExitCode.OK, out.getvalue()
    out = io.StringIO()
    assert admin_mapping.run_show(excluded, s.services(), table=f"{s.schema}.users", out=out,
                                  as_json=True) == ExitCode.OK
    assert json.loads(out.getvalue())["tables"][0]["classification"] == "excluded", out.getvalue()
    kinesis.put(order(s.schema, 2, 2, 200))
    kinesis.put(user(s.schema, 1, "changed@x", 200))
    outcome = s.run(kinesis, lambda: s.orders() == {1: 1, 2: 2}, cfg=excluded)
    assert outcome.ok, outcome.logs[-3000:]
    time.sleep(0.5)
    assert s.users() == {1: "a@x"}                 # no longer replicated

    broken = s.target.config(mapping={"table_overrides": {f"{s.schema}.orders": f"{s.schema}.missing"}})
    out = io.StringIO()
    assert run_init(broken, s.services(), config_label="t.yaml", out=out,
                    options=InitOptions(forward_cdc_stopped=True), verbose=True) != ExitCode.OK
    # --verbose: passed checks and notes are not on the default screen (D34)
    assert f"{s.schema}.missing" in out.getvalue(), out.getvalue()
    outcome = s.run(kinesis, cfg=broken, timeout=5)
    assert isinstance(outcome.error, ReplicatorError), outcome


def test_a28_a_hung_process_is_ended_by_the_watchdog(scenario: Any) -> None:
    """A28: the process hangs without dying.

    Requirements: 8-15

    A batch never returns from the target and no retry or backpressure wait is noted. The watchdog
    ends the process (os._exit in production) within concurrency.watchdog_seconds and counts it as
    a fatal exit; the batch never committed, so the restarted run applies it and nothing is lost.
    """
    s: Scenario = scenario()
    cfg = s.cfg.model_copy(update={"concurrency": s.cfg.concurrency.model_copy(update={"watchdog_seconds": 1})})
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    stream = Stream(s.schema, seed=17)
    kinesis.put_many(stream.payloads(10))
    released = threading.Event()
    exits: list[int] = []
    counted: list[int] = []

    def hang(name: str) -> None:
        if name == "before_commit" and not exits:
            released.wait(30)
            raise SimulatedCrash("the process is gone")      # os._exit ends it before the commit

    services = s.services(kinesis, kill_point=hang)

    def hard_exit(code: int) -> None:      # os._exit in production: nothing after it runs
        exits.append(code)
        counted.append(services.sentinel(cfg).consecutive_fatal)
        released.set()

    services.hard_exit = hard_exit
    started = time.monotonic()
    outcome = s.run(services=services, cfg=cfg, done=lambda: bool(exits), timeout=20)
    assert exits == [ExitCode.RUNTIME_ERROR], outcome
    assert time.monotonic() - started < 15
    assert '"msg": "progress stalled: the replicator exits now"' in outcome.logs
    assert counted == [1]                       # counted before the exit (8-11)
    assert s.orders() == {}

    outcome = s.run(kinesis, lambda: s.orders() == stream.present())
    assert outcome.ok, outcome.logs[-3000:]


@pytest.mark.parametrize("delta", [-1, 1])
def test_a46_state_store_from_another_version_stops_run(scenario: Any, delta: int) -> None:
    """A46: the replicator was upgraded (or downgraded) and the state store does not match.

    Requirements: 1-11

    ``meta_version`` is one version behind or ahead of what this build expects. run refuses to start
    before it touches anything and tells the operator to run ``init`` (behind) or names the newer
    store (ahead).
    """
    s: Scenario = scenario()
    s.sql(f"UPDATE {s.meta('meta_version')} SET schema_version = schema_version + %s WHERE id = 1", params=(delta,))
    kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
    kinesis.put(order(s.schema, 1, 1, 100))
    outcome = s.run(kinesis, timeout=5)
    assert isinstance(outcome.error, ReplicatorError), outcome
    text = f"{outcome.error.what} {outcome.error.why} {outcome.error.action}"
    assert ("init" in text) if delta < 0 else ("newer" in text), text
    assert s.orders() == {}
    assert s.scalar(f"SELECT owner_id FROM {s.meta('lease')}") is None
