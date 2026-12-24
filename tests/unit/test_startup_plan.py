# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The start judgement (``startup_plan``): one item per reason run would not start, in run's order.

What ``_dfr_meta`` holds is given as a ``Stored`` (``read_stored`` patched), the catalogs as
``catalog_state``'s answer, and Kinesis through a fake AWS view. ``read_stored`` itself, and the whole
plan, are checked for reading only against a recording connection at the end, and on PostgreSQL and
MySQL by ``tests/integration/test_startup_plan.py``.

The helpers here (``stored``, ``patch_plan``, ``Aws``) are what the tests of run's start use.
"""

from __future__ import annotations

import copy
import re
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import startup
from dsql_fallback_replicator.apply import replication
from dsql_fallback_replicator.config import ReplicatorConfig, loader
from dsql_fallback_replicator.config.digest import section_digests
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.mapping.model import Classification, MappingSet, TableMapping
from dsql_fallback_replicator.meta import lease, markers, schema, stream_identity
from dsql_fallback_replicator.meta.init_record import InitRecord, pending
from dsql_fallback_replicator.sentinel import SentinelError
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.aws import KinesisStreamInfo, aws_error
from dsql_fallback_replicator.source.retention import START_MARGIN
from dsql_fallback_replicator.source.retention import CheckpointOutOfRetention, ShardProgress
from dsql_fallback_replicator.startup import Stored, startup_plan
from dsql_fallback_replicator.supervisor.catalog_refresh import CatalogState, InfeasibleTables
from dsql_fallback_replicator.target import identity, triggers
from dsql_fallback_replicator.target.catalog import CatalogSnapshot
from dsql_fallback_replicator.target.dialect import POSTGRESQL

from .conftest import KINESIS_ARN, _MINIMAL

NOW = datetime(2026, 12, 2, 9, 0, tzinfo=timezone.utc)
CREATED = NOW - timedelta(days=60)            # the Kinesis stream
CUTOVER = NOW - timedelta(hours=1)
PASSED = NOW - timedelta(hours=2)


def config(**sections: Any) -> ReplicatorConfig:
    data = copy.deepcopy(_MINIMAL)
    data["baseline"] = {"start": "at-timestamp", "cutover_at": CUTOVER.isoformat()}
    for name, values in sections.items():
        data.setdefault(name, {}).update(values)
    return ReplicatorConfig.model_validate(data)


class Aws:
    """DescribeStreamSummary: the stream, or ``error``."""

    def __init__(self, error: Optional[BaseException] = None, *, created: datetime = CREATED,
                 retention_hours: int = 168) -> None:
        self.error, self.created, self.retention_hours = error, created, retention_hours
        self.calls = 0

    def kinesis_stream(self, arn: str) -> KinesisStreamInfo:
        self.calls += 1
        if self.error is not None:
            raise self.error
        return KinesisStreamInfo(arn, "ACTIVE", self.created, self.retention_hours)


def services(aws: Optional[Aws] = None, *, tmp_path: Any = None) -> Services:
    return Services(aws=aws or Aws(), resolver=None, state_dir=tmp_path)  # type: ignore[arg-type]


def free_lease(**changes: Any) -> lease.LeaseState:
    return replace(lease.LeaseState(None, None, None, None, None, 60, 0, None, None, None), **changes)


def recorded(cfg: ReplicatorConfig, *, created: datetime = CREATED) -> stream_identity.StreamIdentity:
    return stream_identity.expected_identity(cfg, KinesisStreamInfo(KINESIS_ARN, "ACTIVE", created, 168))


def init_passed(cfg: Optional[ReplicatorConfig], *, at: datetime = PASSED) -> InitRecord:
    """A pass of this version's init: with the digests of ``cfg`` (None: none, an earlier version's)."""
    return InitRecord(passed_at=at, version="0.1.0", build=None, digests=section_digests(cfg) if cfg else {})


def consumed(shard: str = "shardId-000000000000", *, at: datetime = NOW - timedelta(minutes=1)) -> ShardProgress:
    return ShardProgress(shard, sequence_number="4960", last_arrival_at=at)


def stored(cfg: ReplicatorConfig, **changes: Any) -> Stored:
    """``_dfr_meta`` of a host where everything passes: before the first start (no shard read), an
    init of this version passed on ``cfg``, the stream identity recorded."""
    base = Stored(lease=free_lease(), marker=None, init=init_passed(cfg), started=False, identity=recorded(cfg),
                  target=None, progress={}, retention={}, dead_letters=0)
    return replace(base, **changes)


def started(cfg: ReplicatorConfig, **changes: Any) -> Stored:
    """The same host once run has read: one shard consumed a minute ago."""
    changes.setdefault("progress", {"shardId-000000000000": consumed()})
    return stored(cfg, started=True, **changes)


def mapping_set(*tables: TableMapping) -> MappingSet:
    return MappingSet("aurora-postgresql", {t.source_key: t for t in tables}, NOW, NOW, NOW)


def ok_table(key: str = "app.orders") -> TableMapping:
    return TableMapping(key, key, Classification.OK, target_schema="app", target_table=key.split(".")[1], pk=("id",))


def catalogs(*tables: TableMapping) -> CatalogState:
    dsql = CatalogSnapshot("dsql", "aurora-dsql", {}, NOW)
    return CatalogState(dsql, CatalogSnapshot("target", "aurora-postgresql", {}, NOW), mapping_set(*tables))


class Db:
    """A connection the plan reads through: it must never write or commit."""

    def __init__(self) -> None:
        self.written: list[str] = []
        self.commits = 0
        self.closed = False

    def rollback(self) -> None:
        pass

    def commit(self) -> None:
        self.commits += 1

    def execute(self, sql: str, params: Any = ()) -> int:
        self.written.append(sql)
        return 0

    def close(self) -> None:
        self.closed = True


def patch_plan(monkeypatch: pytest.MonkeyPatch, state: Stored, *,
               catalog: Optional[tuple[Optional[CatalogState], list[ReplicatorError]]] = None,
               schema_error: Optional[BaseException] = None, server: Optional[identity.ServerIdentity] = None) -> None:
    """The plan's reads: the schema check, ``read_stored``, ``catalog_state`` and the target's
    server identity."""
    def require_current(db: Any) -> int:
        if schema_error is not None:
            raise schema_error
        return 3

    monkeypatch.setattr(schema, "require_current", require_current)
    monkeypatch.setattr(startup, "read_stored", lambda db: state)
    answer = catalog if catalog is not None else (catalogs(ok_table()), [])
    monkeypatch.setattr(replication, "catalog_state", lambda cfg, db, **kwargs: answer)
    monkeypatch.setattr(identity, "read_server", lambda db: server or identity.ServerIdentity(None, (), None))
    # No configuration loaded by this process (another test's load must not decide the clone's remedy).
    monkeypatch.setattr(loader, "last_loaded", lambda: None, raising=False)


def plan(monkeypatch: pytest.MonkeyPatch, cfg: ReplicatorConfig, state: Stored, *, aws: Optional[Aws] = None,
         **options: Any) -> startup.StartupPlan:
    catalog = options.pop("catalog", None)
    schema_error = options.pop("schema_error", None)
    server = options.pop("server", None)
    patch_plan(monkeypatch, state, catalog=catalog, schema_error=schema_error, server=server)
    db = Db()
    result = startup_plan(cfg, services(aws, tmp_path=options.pop("tmp_path", None)), db,  # type: ignore[arg-type]
                          now=options.pop("now", NOW), check_sentinel=options.pop("check_sentinel", False), **options)
    assert db.written == [] and db.commits == 0, "the plan wrote"
    return result


def codes(result: startup.StartupPlan, *marks: str) -> list[str]:
    return [item.code for item in result.items if not marks or item.mark in marks]


def fails(result: startup.StartupPlan) -> list[str]:
    return codes(result, "fail")


# --------------------------------------------------------------------------- a plan that passes


def test_everything_in_order_passes_and_says_when_to_start(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    result = plan(monkeypatch, cfg, stored(cfg))
    assert fails(result) == [] and codes(result, "warn") == [] and result.exit_code == 0 and result.error() is None
    assert [item.label for item in result.items] == ["_dfr_meta", "replication", "init", "Kinesis stream",
                                                     "stream identity", "configuration", "target", "mapping",
                                                     "dead letters", "start"]
    # A shard with no checkpoint reads from START_MARGIN before cutover_at (retention.first_read_at).
    assert result.reads_from == f"5m before cutover_at {CUTOVER:%Y-%m-%d %H:%M} UTC (baseline.start: at-timestamp)"
    assert result.start_before == CUTOVER - START_MARGIN + timedelta(hours=168) - timedelta(seconds=60)
    [shard] = result.shards
    assert shard.shard_id == startup.EVERY_SHARD and shard.never_read and shard.bound == CUTOVER - START_MARGIN
    assert result.tables == {"ok": 1, "warnings": 0, "infeasible": 0, "excluded": 0, "unmapped_new": 0}
    assert result.catalogs is not None and not result.started and result.running is None
    unrecorded = result.item("target_unrecorded")
    assert unrecorded is not None and unrecorded.mark == "info" and unrecorded.verbose


def test_the_stream_id_comes_from_the_recorded_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    data = copy.deepcopy(_MINIMAL)
    data["source"].pop("cdc_stream_id")
    data["baseline"] = {"start": "at-timestamp", "cutover_at": CUTOVER.isoformat()}
    cfg = ReplicatorConfig.model_validate(data)
    with_stream = cfg.with_cdc_stream("str-abc123")
    result = plan(monkeypatch, cfg, stored(cfg, identity=recorded(with_stream)))
    assert result.cfg.source.cdc_stream_id == "str-abc123" and fails(result) == []
    # The digests are of the configuration as configured: no source change is found.
    assert result.item("config_checked") is not None


def test_a_running_run_is_a_note_and_its_owner_a_fact(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    held = free_lease(owner_id="dfr@i-0aaaaaaaaaaaaaaaa:4242:1800000000", seconds_since_heartbeat=3.0)
    result = plan(monkeypatch, cfg, started(cfg, lease=held))
    assert codes(result, "info")[-1] == "running" and result.exit_code == 0
    assert result.running == "dfr on i-0aaaaaaaaaaaaaaaa (pid 4242)" and result.reads_from == "the checkpoints"
    assert result.start_before is None


# --------------------------------------------------------------------------- one test per code


def test_sentinel(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    sentinel = services(tmp_path=tmp_path).sentinel(cfg)
    sentinel.sentinel_path.parent.mkdir(parents=True, exist_ok=True)
    sentinel.sentinel_path.write_text("5 consecutive fatal exits, the last at 2026-12-01 10:00:00 UTC: X: y\n")
    result = plan(monkeypatch, cfg, stored(cfg), check_sentinel=True, tmp_path=tmp_path)
    assert fails(result) == ["sentinel"] and result.exit_code == 1
    item = result.item("sentinel")
    assert item is not None and item.exit_code == ExitCode.SENTINEL and isinstance(item.error, SentinelError)
    # S30: dfr start clears the sentinel itself, after showing why.
    assert [c.text for c in item.commands] == ["dfr logs --since '2026-12-01 10:00:00 UTC'", "dfr start"]
    assert result.error() is item.error
    # Without check_sentinel (run checks it itself first) there is no such item.
    assert "sentinel" not in codes(plan(monkeypatch, cfg, stored(cfg), tmp_path=tmp_path))


@pytest.mark.parametrize("version, commands", [
    (0, ["dfr init", "dfr start"]),
    (1, ["dfr init", "dfr start"]),
    (99, []),
], ids=["missing", "older", "newer"])
def test_state_store_ends_the_plan(monkeypatch: pytest.MonkeyPatch, version: int, commands: list[str]) -> None:
    cfg = config()
    monkeypatch.setattr(schema, "schema_version", lambda db: version)
    try:
        schema.require_current(Db())  # type: ignore[arg-type]
    except schema.StateStoreVersionError as exc:
        error = exc
    result = plan(monkeypatch, cfg, stored(cfg), schema_error=error)
    assert codes(result) == ["state_store"] and result.exit_code == 1
    item = result.item("state_store")
    assert item is not None and [c.text for c in item.commands] == commands and item.text == error.what
    raised = result.error()
    assert isinstance(raised, ConfigError) and raised.exit_code == ExitCode.CONFIG_ERROR
    if version != 99:
        assert "systemd does not restart the replicator" in (raised.action or "")


def test_frozen_ends_the_plan_and_exits_4(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    frozen = free_lease(frozen_at=NOW, frozen_by="ops", frozen_reason="drill")
    result = plan(monkeypatch, cfg, stored(cfg, lease=frozen, init=None))
    assert codes(result) == ["state_store_current", "frozen"] and result.frozen and result.exit_code == 4
    assert isinstance(result.error(), lease.FrozenError)
    item = result.item("frozen")
    assert item is not None and item.commands == ()
    assert "(runbook, Returning to DSQL after a rollback)" in (item.note or "")


def test_return_to_dsql_fills_in_the_unfreeze(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    marker = markers.ReturnToDsql(datetime(2026, 12, 2, 8, 0, tzinfo=timezone.utc), "ops", "back")
    result = plan(monkeypatch, cfg, started(cfg, marker=marker))
    assert fails(result) == ["return_to_dsql"] and result.exit_code == 1
    item = result.item("return_to_dsql")
    assert item is not None and item.commands[0].text == (
        "dfr config set baseline.mode=snapshot baseline.start=at-timestamp baseline.cutover_at=2026-12-02T08:00:00Z")
    raised = result.error()
    assert isinstance(raised, ConfigError) and raised.exit_code == ExitCode.CONFIG_ERROR and raised.commands


def test_resync_required_once_snapshot_init_passed_after_the_unfreeze(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config(baseline={"mode": "snapshot"})
    marker = markers.ReturnToDsql(PASSED - timedelta(hours=1), "ops", "back")
    result = plan(monkeypatch, cfg, started(cfg, marker=marker))
    assert codes(result, "warn") == ["resync_required"] and fails(result) == [] and result.exit_code == 0
    # An init from before the unfreeze is not enough.
    before = started(cfg, marker=marker, init=init_passed(cfg, at=PASSED - timedelta(hours=2)))
    assert fails(plan(monkeypatch, cfg, before)) == ["return_to_dsql"]


def test_init_not_passed(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    result = plan(monkeypatch, cfg, stored(cfg, init=None))
    assert fails(result) == ["init_not_passed"]
    raised = result.error()
    assert isinstance(raised, ConfigError) and raised.what == "init has not passed on this target"
    assert [c.text for c in raised.commands] == ["dfr init", "dfr start"]


def client_error(code: str, status: int = 400) -> Exception:
    from botocore.exceptions import ClientError

    return ClientError({"Error": {"Code": code, "Message": "m"}, "ResponseMetadata": {"HTTPStatusCode": status}},
                       "DescribeStreamSummary")


def test_kinesis_throttled_is_unchecked_and_keeps_its_class(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    error = aws_error(client_error("LimitExceededException"), f"Kinesis stream {KINESIS_ARN}", kinesis=True)
    result = plan(monkeypatch, cfg, stored(cfg), aws=Aws(error))
    assert fails(result) == ["kinesis_unreachable"] and result.exit_code == 3
    item = result.item("kinesis_unreachable")
    assert item is not None and item.unchecked and [c.text for c in item.commands] == ["dfr status"]
    raised = result.error()
    assert raised is error and not raised.counts_as_crash and raised.exit_code == ExitCode.RUNTIME_ERROR
    # Without the stream the identity and the retention cannot be judged; the rest still is.
    assert "stream_identity_ok" not in codes(result) and "start_ok" not in codes(result)
    assert "mapping_ok" in codes(result)


@pytest.mark.parametrize("code, item_code, command", [
    ("AccessDeniedException", "kinesis_denied", "cd ~/dfr-setup && ./dfr-run prepare"),
    ("ResourceNotFoundException", "kinesis_missing", "dfr config source.kinesis_stream_arn"),
])
def test_kinesis_refusals_are_a_no_and_exit_2(monkeypatch: pytest.MonkeyPatch, code: str, item_code: str,
                                              command: str) -> None:
    """Not an outage (OP7): every start meets them again, so not counted and not restarted."""
    cfg = config()
    result = plan(monkeypatch, cfg, stored(cfg), aws=Aws(aws_error(client_error(code), "Kinesis stream x",
                                                                    kinesis=True)))
    assert fails(result) == [item_code] and result.exit_code == 1
    item = result.item(item_code)
    assert item is not None and not item.unchecked and [c.text for c in item.commands] == [command]
    raised = result.error()
    assert isinstance(raised, ConfigError) and raised.exit_code == ExitCode.CONFIG_ERROR
    assert not raised.counts_as_crash


def test_another_kinesis_error_is_raised_as_it_came(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    error = aws_error(client_error("KMSAccessDeniedException"), "Kinesis stream x", kinesis=True)
    result = plan(monkeypatch, cfg, stored(cfg), aws=Aws(error))
    assert fails(result) == ["kinesis_error"] and result.error() is error and error.counts_as_crash


def test_a_kinesis_summary_given_is_not_read_again(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    aws = Aws(RuntimeError("not called"))
    result = plan(monkeypatch, cfg, stored(cfg), aws=aws,
                  kinesis=KinesisStreamInfo(KINESIS_ARN, "ACTIVE", CREATED, 168))
    assert fails(result) == [] and aws.calls == 0


# S28: dfr init before and after the first start (in a terminal it asks the migration question).
@pytest.mark.parametrize("was_started, command", [(False, "dfr init"), (True, "dfr init")])
def test_stream_identity_not_recorded(monkeypatch: pytest.MonkeyPatch, was_started: bool, command: str) -> None:
    cfg = config()
    state = (started if was_started else stored)(cfg, identity=None)
    result = plan(monkeypatch, cfg, state)
    assert fails(result) == ["stream_identity"]
    raised = result.error()
    assert isinstance(raised, ConfigError) and raised.what == "init has not recorded the stream identity"
    assert [c.text for c in raised.commands] == [command, "dfr start"]


def test_stream_replaced(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    result = plan(monkeypatch, cfg, stored(cfg, identity=recorded(cfg, created=CREATED - timedelta(days=1))))
    assert fails(result) == ["stream_replaced"]
    raised = result.error()
    assert isinstance(raised, ConfigError) and "was re-created" in (raised.why or "")
    assert [c.text for c in raised.commands] == [
        "dfr admin checkpoint reset --all --to oldest --accept-stream-replaced", "dfr start",
        "dfr admin resync --all"]


def test_other_setup_comes_before_config_not_checked(monkeypatch: pytest.MonkeyPatch) -> None:
    """FE2: the more specific reason first, so its text keeps "cluster"."""
    cfg = config()
    other = replace(recorded(cfg), dsql_cluster_id="othercluster")
    changed = config(mapping={"exclude_tables": ["app.audit"]})
    result = plan(monkeypatch, changed, stored(cfg, identity=other))
    assert fails(result) == ["other_setup", "config_not_checked"]
    raised = result.error()
    assert isinstance(raised, ConfigError) and "DSQL cluster" in (raised.why or "")
    assert [c.text for c in raised.commands] == ["dfr admin state reset", "dfr init --confirm-migration-complete"]


def test_d4_matrix(monkeypatch: pytest.MonkeyPatch) -> None:
    """A configuration init did not check: a fail before the first start, a look after it and after a
    reset made after it."""
    checked = config()
    cfg = config(mapping={"exclude_tables": ["app.audit"]})
    before = plan(monkeypatch, cfg, stored(checked))
    item = before.item("config_not_checked")
    assert item is not None and item.mark == "fail" and "(mapping)" in item.text
    assert [c.text for c in item.commands] == ["dfr init"]
    after = plan(monkeypatch, cfg, started(checked))
    item = after.item("config_not_checked")
    # S29: one command, dfr start, which joins init when the configuration differs (S8).
    assert item is not None and item.mark == "warn" and [c.text for c in item.commands] == ["dfr start"]
    assert after.exit_code == 0
    held = free_lease(owner_id="dfr@i-0aaaaaaaaaaaaaaaa:4242:1800000000", seconds_since_heartbeat=3.0)
    running = plan(monkeypatch, cfg, started(checked, lease=held)).item("config_not_checked")
    assert running is not None and [c.text for c in running.commands] == ["dfr start"]
    # While run is active, the note says the restart (runnable.after_config_change, G02-running-config-changed):
    # what dfr start checks and asks is its own screen's to say.
    assert running.note == "restart replication to apply it"
    reset = ShardProgress("shardId-000000000000", reset_position="trim-horizon", reset_at=NOW - timedelta(hours=1))
    after_reset = plan(monkeypatch, cfg, stored(checked, started=True, progress={reset.shard_id: reset}))
    assert after_reset.item("config_not_checked").mark == "warn"  # type: ignore[union-attr]
    # A setting only run reads (not init's) is no difference.
    run_only = config(concurrency={"workers": 2})
    assert "config_checked" in codes(plan(monkeypatch, run_only, stored(checked)))


def test_config_unrecorded_for_an_earlier_version_s_init(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    result = plan(monkeypatch, cfg, stored(cfg, init=init_passed(None)))
    item = result.item("config_unrecorded")
    assert item is not None and item.mark == "info" and [c.text for c in item.commands] == ["dfr init"]
    assert result.exit_code == 0


def test_as_if_init(monkeypatch: pytest.MonkeyPatch) -> None:
    """The record the calling init is about to write: no init_not_passed, config_not_checked or
    config_unrecorded, and an init after the unfreeze holds."""
    cfg = config(baseline={"mode": "snapshot"})
    marker = markers.ReturnToDsql(NOW - timedelta(minutes=5), "ops", "back")
    old = config(mapping={"exclude_tables": ["app.x"]})
    for state in (stored(cfg, init=None), stored(cfg, init=init_passed(old)), stored(cfg, init=init_passed(None)),
                  started(cfg, init=None, marker=marker)):
        result = plan(monkeypatch, cfg, state, as_if_init=pending(cfg, build=None, now=NOW))
        assert not {"init_not_passed", "config_not_checked", "config_unrecorded", "return_to_dsql",
                    "init_passed"} & set(codes(result)), codes(result)
    assert "resync_required" in codes(result)


def test_target_changed_and_unsure(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    record = identity.IdentityRecord(cfg.target.host, 5432, "postgres",
                                     identity.ServerIdentity("app-1", ("app-1", "app-2"), None), PASSED)
    other = plan(monkeypatch, cfg, started(cfg, target=record),
                 server=identity.ServerIdentity("x-1", ("x-1",), None))
    assert fails(other) == ["target_changed"]
    raised = other.error()
    assert isinstance(raised, ConfigError) and raised.exit_code == ExitCode.CONFIG_ERROR
    assert [c.text for c in raised.commands] == ["dfr config target.host"]
    unsure = plan(monkeypatch, cfg, started(cfg, target=record), server=identity.ServerIdentity("x-1", (), None))
    assert codes(unsure, "warn") == ["target_unsure"] and unsure.exit_code == 0
    same = plan(monkeypatch, cfg, started(cfg, target=record), server=identity.ServerIdentity("app-2", (), None))
    assert same.item("target_same").mark == "ok"  # type: ignore[union-attr]


@pytest.mark.parametrize("was_started, init", [(False, "dfr init"), (True, "dfr init")])
def test_catalog_empty(monkeypatch: pytest.MonkeyPatch, was_started: bool, init: str) -> None:
    cfg = config()
    state = (started if was_started else stored)(cfg)
    problem = replication.CatalogCacheEmpty("the DSQL catalog cache is empty", why="w", action="a")
    result = plan(monkeypatch, cfg, state, catalog=(None, [problem]))
    assert fails(result) == ["catalog_empty"] and result.tables is None and result.catalogs is None
    assert [c.text for c in result.item("catalog_empty").commands] == [init, "dfr start"]  # type: ignore[union-attr]


def test_catalog_of_another_cluster(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    problem = replication.CatalogOfOtherCluster("the DSQL catalog cache belongs to a different cluster")
    result = plan(monkeypatch, cfg, stored(cfg), catalog=(None, [problem]))
    assert fails(result) == ["catalog_other_cluster"] and result.error() is problem


def test_infeasible_and_triggers_are_reported_together(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    blob = TableMapping("app.blob", "app.blob", Classification.INFEASIBLE, reasons=("no primary key",))
    infeasible = InfeasibleTables(["app.blob"], why="app.blob: no primary key", action="a")
    guard = triggers.TriggerGuardError("1 trigger on replicated tables would fire", why="t1 on app.orders",
                                       action="old")
    result = plan(monkeypatch, cfg, started(cfg), catalog=(catalogs(ok_table(), blob), [infeasible, guard]))
    assert fails(result) == ["infeasible", "triggers"] and result.tables["infeasible"] == 1  # type: ignore[index]
    assert [c.text for c in result.item("infeasible").commands] == [  # type: ignore[union-attr]
        "dfr status --tables app.blob", "dfr init --exclude-unsupported-tables", "dfr start"]
    trigger = result.item("triggers")
    assert trigger is not None and [c.text for c in trigger.commands] == ["dfr init", "dfr start"]
    assert isinstance(trigger.error, triggers.TriggerGuardError) and trigger.error.commands == trigger.commands
    raised = result.error()
    assert raised is infeasible and raised.exit_code == ExitCode.CONFIG_ERROR


def test_triggers_on_an_unfrozen_target_send_the_operator_back_to_dsql(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config(baseline={"mode": "snapshot"})
    marker = markers.ReturnToDsql(PASSED - timedelta(hours=1), "ops", "back")
    guard = triggers.TriggerGuardError("1 trigger on replicated tables would fire")
    result = plan(monkeypatch, cfg, started(cfg, marker=marker), catalog=(catalogs(ok_table()), [guard]))
    item = result.item("triggers")
    assert item is not None and item.commands[0].text.startswith("dfr config set baseline.mode=snapshot")


def test_dlq_threshold_ignores_a_resync_s_dead_letters(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stored.dead_letters is counted without the resync's (read_stored, below); at the threshold it
    blocks with the commands that list and replay them."""
    cfg = config(policy={"dlq_threshold": {"count": 10}})
    result = plan(monkeypatch, cfg, started(cfg, dead_letters=10))
    assert fails(result) == ["dlq_threshold"]
    raised = result.error()
    assert isinstance(raised, ConfigError) and raised.what == "10 dead-letter records are pending (threshold 10)"
    assert [c.text for c in raised.commands] == ["dfr admin dlq", "dfr admin dlq replay --all", "dfr start"]
    assert fails(plan(monkeypatch, cfg, started(cfg, dead_letters=9))) == []


def test_out_of_retention(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config(baseline={"cutover_at": (NOW - timedelta(days=20)).isoformat()})
    old = consumed(at=NOW - timedelta(hours=169))
    result = plan(monkeypatch, cfg, started(cfg, progress={old.shard_id: old}))
    assert fails(result) == ["out_of_retention"]
    raised = result.error()
    assert isinstance(raised, CheckpointOutOfRetention) and raised.exit_code == ExitCode.CONFIG_ERROR
    assert raised.what == "shard shardId-000000000000: changes after the checkpoint may have expired from Kinesis"
    assert [c.text for c in raised.commands] == [
        "dfr admin checkpoint reset --shard shardId-000000000000 --to oldest", "dfr start",
        "dfr admin resync --all"]


def test_a_retention_increase_protects_only_what_had_not_expired(monkeypatch: pytest.MonkeyPatch) -> None:
    """The last run's view (the status document) of a 24 h retention raised to 168 h after the record
    had expired: the bound is the old period's."""
    cfg = config(baseline={"cutover_at": (NOW - timedelta(days=20)).isoformat()})
    old = consumed(at=NOW - timedelta(hours=30))
    seen = {"hours": 24, "increases": []}
    assert fails(plan(monkeypatch, cfg, started(cfg, progress={old.shard_id: old}, retention=seen))) == [
        "out_of_retention"]
    assert fails(plan(monkeypatch, cfg, started(cfg, progress={old.shard_id: old}))) == []


def test_never_read_expired_before_the_first_start(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config(baseline={"cutover_at": (NOW - timedelta(hours=200)).isoformat()})
    result = plan(monkeypatch, cfg, stored(cfg))
    assert fails(result) == ["never_read_expired"]
    raised = result.error()
    assert isinstance(raised, CheckpointOutOfRetention)
    assert raised.what == "no shard was read yet and records older than the retention period may be gone"
    assert raised.commands[0].text == "dfr admin checkpoint reset --all --to oldest"


def test_a_shard_never_read_after_a_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config(baseline={"cutover_at": (NOW - timedelta(hours=200)).isoformat()})
    reset = ShardProgress("shardId-000000000001", reset_position="at-timestamp", reset_at=NOW - timedelta(hours=170))
    result = plan(monkeypatch, cfg, stored(cfg, progress={reset.shard_id: reset}))
    assert fails(result) == ["never_read_expired"]
    assert result.shards[0].position == f"reset: {NOW - timedelta(hours=170):%Y-%m-%d %H:%M} UTC"
    assert result.reads_from == "where dfr admin checkpoint reset put the shards"


@pytest.mark.parametrize("from_clone, commands", [
    (True, ["cd ~/dfr-setup && ./dfr-run clone", "dfr check"]),
    (False, ["dfr config set baseline.start=at-timestamp \"baseline.cutover_at=<cut over time>\"",
             "dfr check"]),
])
def test_declared_trim_horizon(monkeypatch: pytest.MonkeyPatch, from_clone: bool, commands: list[str]) -> None:
    data = copy.deepcopy(_MINIMAL)
    if from_clone:
        data["target"]["clone_of"] = "app"
        data["target"]["host"] = "app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com"
    cfg = ReplicatorConfig.model_validate(data)
    result = plan(monkeypatch, cfg, stored(cfg))
    assert fails(result) == ["declared_trim_horizon"]
    item = result.item("declared_trim_horizon")
    assert item is not None and [c.text for c in item.commands] == commands
    assert [c.where for c in item.commands][0] == ("admin shell" if from_clone else "host")
    # Once replication started, or in snapshot mode, the start position is not the clone's.
    assert "declared_trim_horizon" not in codes(plan(monkeypatch, cfg, started(cfg)))
    snapshot = config(baseline={"mode": "snapshot", "start": "trim-horizon", "cutover_at": None})
    assert "declared_trim_horizon" not in codes(plan(monkeypatch, snapshot, stored(snapshot)))


class Loaded:
    """``loader.last_loaded()``'s answer: the configuration and its drop-ins (only their paths)."""

    def __init__(self, cfg: ReplicatorConfig, *names: str) -> None:
        from pathlib import Path

        self.config = cfg
        self._layers = tuple(SimpleNamespace(path=Path("/etc/dsql-fallback-replicator/config.d") / n) for n in names)

    def drop_ins(self) -> tuple[Any, ...]:
        return self._layers


def test_declared_trim_horizon_of_a_clone_drop_in(monkeypatch: pytest.MonkeyPatch) -> None:
    """``dfr setup clone`` wrote config.d/50-clone.yaml: the clone script writes the pinned time again.
    A load of another configuration (its target differs) says nothing about this one."""
    data = copy.deepcopy(_MINIMAL)
    cfg = ReplicatorConfig.model_validate(data)

    def item_for(loaded: Any) -> list[str]:
        patch_plan(monkeypatch, stored(cfg))
        monkeypatch.setattr(loader, "last_loaded", lambda: loaded, raising=False)
        result = startup_plan(cfg, services(), Db(), now=NOW, check_sentinel=False)  # type: ignore[arg-type]
        item = result.item("declared_trim_horizon")
        assert item is not None
        return [c.text for c in item.commands]

    clone = ["cd ~/dfr-setup && ./dfr-run clone", "dfr check"]
    assert item_for(Loaded(cfg, "10-mine.yaml", "50-clone.yaml")) == clone
    assert item_for(Loaded(cfg, "10-mine.yaml"))[0].startswith("dfr config set baseline.start=at-timestamp")
    other = cfg.model_copy(update={"target": cfg.target.model_copy(update={"host": "other.example.com"})})
    assert item_for(Loaded(other, "50-clone.yaml"))[0].startswith("dfr config set ")


def test_start_soon(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config(baseline={"cutover_at": (NOW - timedelta(hours=150)).isoformat()})
    result = plan(monkeypatch, cfg, stored(cfg))
    assert codes(result, "warn") == ["start_soon"] and result.exit_code == 0
    item = result.item("start_soon")
    assert item is not None and [c.text for c in item.commands] == ["dfr start"]
    assert "start it before" in item.text and "Kinesis retention 168h" in item.text


# --------------------------------------------------------------------------- exit codes and errors


def test_the_exit_codes() -> None:
    def make(*items: startup.StartupItem) -> startup.StartupPlan:
        return startup.StartupPlan(items, config(), None, (), False, None, False, None, None, None)

    ok = startup.StartupItem("ok", "x", "x", "x")
    fail = startup.StartupItem("fail", "x", "x", "x")
    outage = startup.StartupItem("fail", "kinesis_unreachable", "x", "x", unchecked=True)
    frozen = startup.StartupItem("fail", "frozen", "x", "x", exit_code=4)
    assert make(ok).exit_code == 0 and not make(ok).blocked
    assert make(ok, outage).exit_code == 3 and make(ok, outage).blocked
    assert make(outage, fail).exit_code == 1
    assert make(frozen).exit_code == 4 and make(fail, frozen).exit_code == 4
    raised = make(ok, startup.StartupItem("fail", "x", "label", "what", why="why", note="note",
                                          commands=(), exit_code=2)).error()
    assert isinstance(raised, ConfigError) and (raised.what, raised.why, raised.action) == ("what", "why", "note")


def test_an_outage_keeps_its_class_and_count() -> None:
    from dsql_fallback_replicator.errors import TargetUnavailable

    outage = TargetUnavailable("down")
    item = startup.StartupItem("fail", "kinesis_unreachable", "x", "x", unchecked=True, error=outage)
    raised = startup.StartupPlan((item,), config(), None, (), False, None, False, None, None, None).error()
    assert raised is outage and not raised.counts_as_crash


# --------------------------------------------------------------------------- read-only


class RecordingDb:
    """Answers the plan's reads as an empty, current ``_dfr_meta`` would, and records every SQL
    statement and every commit."""

    dialect = POSTGRESQL
    description = "recording"

    def __init__(self) -> None:
        self.sql: list[str] = []
        self.commits = 0

    def fetchone(self, sql: str, params: Any = ()) -> Optional[tuple[Any, ...]]:
        self.sql.append(sql)
        if '"_dfr_meta"."lease"' in sql:
            return (None, None, None, None, None, 60, 0, None, None, None)
        if sql.startswith("SELECT count(*)"):
            return (0,)
        return None

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        self.sql.append(sql)
        return []

    def execute(self, sql: str, params: Any = ()) -> int:
        self.sql.append(sql)
        return 0

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        pass


def test_the_plan_only_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """The real readers against a recording connection: no statement but SELECT, and no commit."""
    cfg = config()
    monkeypatch.setattr(schema, "require_current", lambda db: 3)
    db = RecordingDb()
    result = startup_plan(cfg, services(), db, now=NOW, check_sentinel=False)  # type: ignore[arg-type]
    assert db.commits == 0 and db.sql
    assert all(re.match(r"\s*SELECT\b", sql) for sql in db.sql), [s for s in db.sql if not s.startswith("SELECT")]
    assert "init_not_passed" in fails(result) and "catalog_empty" in fails(result)
    # The dead letters are counted without a resync's (D45).
    [count] = [sql for sql in db.sql if '"_dfr_meta"."dlq"' in sql]
    assert "shard_id IS NULL OR shard_id <>" in count


def test_read_stored_ends_every_read(monkeypatch: pytest.MonkeyPatch) -> None:
    db = RecordingDb()
    state = startup.read_stored(db)  # type: ignore[arg-type]
    assert state.init is None and state.identity is None and state.dead_letters == 0 and not state.started
    assert state.lease.owner_id is None and state.progress == {} and state.retention == {}
    assert state.rebaselined_at is None


# --------------------------------------------------------------------------- the drop marker (S12)


def drop_marker(tmp_path: Any, cfg: ReplicatorConfig, *, at: datetime, frozen: bool = True,
                host: Optional[str] = None) -> None:
    from dsql_fallback_replicator import host_state

    target = cfg.target
    host_state.write_drop_marker(tmp_path, host_state.DropMarker(at, "ops", frozen, host or target.host,
                                                                 target.effective_port, target.database))


def test_a_frozen_drop_reads_like_the_return_to_dsql_marker(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """A drop while frozen, then an init and a start by hand: the target holds the application's
    writes. A fail with the rebuild's steps from the drop's time, until the baseline is a snapshot
    and an init passed after the drop: then a look, until admin resync --all finished after it."""
    cfg = config()
    dropped = PASSED - timedelta(hours=1)
    drop_marker(tmp_path, cfg, at=dropped)
    result = plan(monkeypatch, cfg, started(cfg), tmp_path=tmp_path)
    assert fails(result) == ["return_to_dsql"] and result.exit_code == 1
    item = result.item("return_to_dsql")
    assert item is not None and "dropped at 2026-12-02 06:00 UTC while frozen" in item.text
    assert [c.text for c in item.commands] == [
        "dfr config set baseline.mode=snapshot baseline.start=at-timestamp baseline.cutover_at=2026-12-02T06:00:00Z",
        "dfr init", "dfr start", "dfr admin resync --all", "dfr verify"]
    assert result.dropped is not None and result.dropped.dropped_at == dropped
    snapshot = config(baseline={"mode": "snapshot"})
    look = plan(monkeypatch, snapshot, started(snapshot), tmp_path=tmp_path)
    assert fails(look) == [] and codes(look, "warn") == ["resync_required"]
    item = look.item("resync_required")
    assert item is not None and [c.text for c in item.commands] == ["dfr admin resync --all"]
    # An init from before the drop is not enough.
    before = started(snapshot, init=init_passed(snapshot, at=dropped - timedelta(minutes=1)))
    assert fails(plan(monkeypatch, snapshot, before, tmp_path=tmp_path)) == ["return_to_dsql"]
    # Every table loaded from DSQL again after the drop: nothing is left.
    rebuilt = started(snapshot, rebaselined_at=PASSED + timedelta(minutes=5))
    assert "resync_required" not in codes(plan(monkeypatch, snapshot, rebuilt, tmp_path=tmp_path))


def test_a_drop_marker_that_does_not_stand_changes_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    clean = codes(plan(monkeypatch, cfg, started(cfg), tmp_path=tmp_path))
    # Another target's marker.
    drop_marker(tmp_path, cfg, at=PASSED - timedelta(hours=1), host="other.example.com")
    result = plan(monkeypatch, cfg, started(cfg), tmp_path=tmp_path)
    assert codes(result) == clean and result.dropped is None
    # A drop that was not frozen: the plan reads it (start refuses on it, S11) and judges nothing.
    drop_marker(tmp_path, cfg, at=PASSED - timedelta(hours=1), frozen=False)
    result = plan(monkeypatch, cfg, started(cfg), tmp_path=tmp_path)
    assert codes(result) == clean and result.dropped is not None and not result.dropped.frozen
    # Superseded by a newer 50-clone.yaml of the configuration judged (a new clone).
    drop_marker(tmp_path, cfg, at=datetime.now(timezone.utc) - timedelta(hours=1))
    path = tmp_path / "config.yaml"
    (tmp_path / "config.d").mkdir()
    (tmp_path / "config.d" / "50-clone.yaml").write_text("target: {}\n")
    assert codes(plan(monkeypatch, cfg, started(cfg), tmp_path=tmp_path, config_path=path)) == clean
    assert fails(plan(monkeypatch, cfg, started(cfg), tmp_path=tmp_path)) == ["return_to_dsql"]


def test_a_drop_marker_that_cannot_be_read_is_a_fail(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    from dsql_fallback_replicator import host_state

    cfg = config()
    (tmp_path / host_state.DROP_MARKER).write_text("{not json")
    result = plan(monkeypatch, cfg, started(cfg), tmp_path=tmp_path)
    assert fails(result) == ["drop_marker"] and result.exit_code == 1
    item = result.item("drop_marker")
    assert item is not None and "is not one this version wrote" in item.text


def test_the_plan_carries_the_stored_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    assert plan(monkeypatch, cfg, stored(cfg)).init_passed_at == PASSED
    assert plan(monkeypatch, cfg, stored(cfg, init=None)).init_passed_at is None
    # as_if_init judges as if; dfr check compares a drop with the stored pass.
    assert plan(monkeypatch, cfg, stored(cfg, init=None), as_if_init=pending(cfg, build=None)).init_passed_at is None
