# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Stops of run that recur on every start until an operator acts: exit 2, not crashes.

A stream identity that does not match, a checkpoint past the Kinesis retention, a MySQL trigger
that would fire, a table that cannot be replicated (mapping.on_infeasible: fail), dead letters
already over the threshold and an empty or other cluster's catalog cache: a restart meets each
again. Counted as crashes, systemd restarted run every 10 s, sent a notice each time and wrote
the sentinel about a minute in, before the operator could act (and the fix's own next: line,
dfr start, then exited 3). Like the missing identity and the schema version, they exit 2, which
the unit does not restart and the crash limit does not count, and each still says what to run.
"""

from __future__ import annotations

import configparser
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from dsql_fallback_replicator.apply import replication
from dsql_fallback_replicator.apply.applier import DlqThreshold
from dsql_fallback_replicator.cli import run_cmd
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.mapping.model import Classification, TableMapping
from dsql_fallback_replicator.meta import stream_identity
from dsql_fallback_replicator.runnable import wrap_command
from dsql_fallback_replicator.source.retention import CheckpointOutOfRetention
from dsql_fallback_replicator.supervisor import health
from dsql_fallback_replicator.supervisor.catalog_refresh import enforce_infeasible_policy
from dsql_fallback_replicator.supervisor.jobs import RunJobs
from dsql_fallback_replicator.target import triggers
from dsql_fallback_replicator.target.catalog import CatalogSnapshot

from .conftest import KINESIS_ARN
from .test_fatal_exit import (
    Aws,
    Sns,
    replicating,
    replicating_services,
    run,
    run_replicating,
    services,
    start_checks_pass,
)
from .test_init_checks import mapping, mapping_set, trigger_on
from .runnable_checks import problems
from .test_runnable import problems_in
from .test_startup_report import runnable

# Raised by a module that still names its commands inline (supervisor/jobs.py).
OTHERS_INLINE = ("drained FAILED stream",)

UNIT = Path(__file__).resolve().parents[2] / "deploy" / "dsql-fallback-replicator.service"
CREATED = datetime(2026, 10, 1, tzinfo=timezone.utc)


@pytest.fixture
def cfg(minimal: dict[str, Any]) -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({**minimal, "policy": {"crash_loop_limit": 3}})


class Db:
    def rollback(self) -> None:
        pass


def _start_errors(cfg: ReplicatorConfig, monkeypatch: pytest.MonkeyPatch) -> dict[str, ReplicatorError]:
    """Each start error as the code that raises it makes it."""
    recorded = stream_identity.expected_identity(cfg, Aws().kinesis_stream(KINESIS_ARN))
    found: dict[str, ReplicatorError] = {}

    def caught(name: str, call: Any) -> None:
        with pytest.raises(ReplicatorError) as error:
            call()
        found[name] = error.value

    later = CREATED + timedelta(days=1)
    replaced = stream_identity.mismatch_error(recorded, replace(recorded, kinesis_created_at=later))
    other = stream_identity.mismatch_error(recorded, replace(recorded, dsql_cluster_id="othercluster"))
    assert replaced is not None and other is not None
    found["stream replaced"], found["other setup"] = replaced, other
    found["out of retention"] = CheckpointOutOfRetention("shardId-000000000001", CREATED, timedelta(hours=24))
    found["never read"] = CheckpointOutOfRetention("shardId-000000000001", CREATED, timedelta(hours=24),
                                                   never_consumed=True)
    caught("trigger", lambda: triggers.check_run(
        "aurora-mysql", mapping_set(mapping("app.orders", "app.orders"), engine="aurora-mysql"),
        trigger_on("SET NEW.x = 1")))
    infeasible = TableMapping("app.blob", "app.blob", Classification.INFEASIBLE, reasons=("no primary key",))
    caught("infeasible", lambda: enforce_infeasible_policy(mapping_set(infeasible), "fail"))
    caught("dead letters", lambda: replication.check_dlq_at_start(DlqThreshold(10, 0.001), 12))
    monkeypatch.setattr(replication, "load_catalog", lambda db, side: None)
    caught("empty catalog cache", lambda: replication.load_catalogs(cfg, Db()))  # type: ignore[arg-type]
    other_cluster = CatalogSnapshot("dsql", "dsql", {}, CREATED, server={"cluster_id": "othercluster"})
    monkeypatch.setattr(replication, "load_catalog", lambda db, side: other_cluster)
    caught("other cluster's cache", lambda: replication.load_catalogs(cfg, Db()))  # type: ignore[arg-type]
    # The FAILED CDC stream, once every open shard has caught up past the failure.
    jobs = RunJobs.__new__(RunJobs)
    jobs.cfg = cfg
    caught_up = SimpleNamespace(closed=False, caught_up_at=CREATED + timedelta(minutes=5))
    jobs._read = lambda fn: {"shardId-000000000001": caught_up}  # type: ignore[method-assign]
    caught("drained FAILED stream", lambda: jobs._drain_check(CREATED))
    return found


def test_each_start_error_exits_2_and_is_not_a_crash(cfg: ReplicatorConfig, monkeypatch: pytest.MonkeyPatch) -> None:
    for name, error in _start_errors(cfg, monkeypatch).items():
        assert error.exit_code == ExitCode.CONFIG_ERROR, name
        assert not run_cmd._counts_as_crash(error), name
        assert error.exit_code in run_cmd.NOT_RESTARTED, name


def test_each_start_error_says_what_why_and_a_next_that_runs(cfg: ReplicatorConfig,
                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    for name, error in _start_errors(cfg, monkeypatch).items():
        assert error.what and error.why and error.action, name
        if name in OTHERS_INLINE:
            assert "dfr " in error.action and problems_in(error.action) == [], (name, error.action)
            continue
        # The note is prose, the commands run as printed (D108, D1).
        assert error.commands and "dfr " not in error.action, (name, error.action)
        assert runnable(problems(error.commands)) == [], (name, error.commands)


def test_the_stops_that_run_was_running_into_end_with_dfr_start(cfg: ReplicatorConfig,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    """After the fix, run starts again by hand: systemd does not restart exit 2, and no sentinel
    stands in the way."""
    errors = _start_errors(cfg, monkeypatch)
    for name in ("stream replaced", "out of retention", "never read", "trigger", "infeasible", "dead letters",
                 "empty catalog cache", "drained FAILED stream"):
        texts = [c.text for c in errors[name].commands]
        assert "dfr start" in texts or "dfr start" in (errors[name].action or ""), name
    assert [c.text for c in errors["empty catalog cache"].commands] == ["dfr init", "dfr start"]
    # Another setup: all state goes, and the init after that is a first init again.
    for name in ("other setup", "other cluster's cache"):
        assert [c.text for c in errors[name].commands] == ["dfr admin state reset",
                                                           "dfr init --confirm-migration-complete"]


def test_a_replaced_stream_at_start_does_not_write_the_sentinel(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                                cfg: ReplicatorConfig) -> None:
    """Through run's start checks: the identity the store recorded is for a Kinesis stream that was
    re-created. Five starts later there is still no sentinel; each says it is not restarted."""
    recorded = stream_identity.expected_identity(cfg, Aws().kinesis_stream(KINESIS_ARN))
    start_checks_pass(monkeypatch, cfg, identity=replace(recorded, kinesis_created_at=CREATED - timedelta(days=1)))
    sns = Sns()
    for _ in range(5):
        raised, logs = run(cfg, services(tmp_path, sns))
        assert isinstance(raised, ConfigError) and raised.exit_code == ExitCode.CONFIG_ERROR, raised
        assert "was re-created" in (raised.why or "")
        [stopped] = [e for e in logs if e["msg"] == "the replicator stopped; not counted as a crash"]
        assert stopped["level"] == "ERROR" and stopped["exit_code"] == 2
    sentinel = services(tmp_path).sentinel(cfg)
    assert sentinel.consecutive_fatal == 0 and not sentinel.sentinel_path.exists()
    assert {subject for subject, _ in sns.messages} == {"dfr str-abc123: replication stopped (not restarted)"}
    # Each command on lines of its own, wrapped with " \\" past 76 columns (R5): a mail is pasted from too.
    # The reset asks, so dfr start is a block of its own under then: (the asking-last rule).
    assert all("\n    dfr admin checkpoint reset --all --to oldest --accept-stream-replaced\n"
               "then: start replication:\n    dfr start\n" in body for _, body in sns.messages)
    assert all(len(line) <= 76 for _, body in sns.messages for line in body.splitlines() if line.startswith("    "))


@pytest.mark.parametrize("name", ["out of retention", "trigger", "drained FAILED stream"])
def test_a_stop_of_running_replication_a_restart_would_meet_again_is_not_counted(
        name: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cfg: ReplicatorConfig) -> None:
    """Raised while run replicates (a shard reader, the catalog refresh, the CDC status job): one
    notice that says it is not restarted, with the action, and no count toward the sentinel."""
    error = _start_errors(cfg, monkeypatch)[name]
    replicating(monkeypatch, cfg, error)
    sns = Sns()
    raised, logs = run_replicating(cfg, replicating_services(tmp_path, sns))
    assert raised is error
    [stopped] = [e for e in logs if e["msg"] == "the replicator stopped; not counted as a crash"]
    assert stopped["level"] == "ERROR" and stopped["exit_code"] == 2
    assert not [e for e in logs if e["msg"] == "the replicator stopped after a fatal error"]
    assert services(tmp_path).sentinel(cfg).consecutive_fatal == 0
    [(subject, body)] = sns.messages
    assert subject == "dfr str-abc123: replication stopped (not restarted)" and (error.action or "") in body
    assert all("\n" + "\n".join(wrap_command(command.text)) + "\n" in body + "\n" for command in error.commands)
    assert all(len(line) <= 76 for line in body.splitlines() if line.startswith("    "))


def test_status_starts_run_again_after_the_reset_of_an_expired_checkpoint() -> None:
    """headroom_expired: run stopped with exit 2, so the reset is followed by dfr start, as in the
    error's own action and runbook (g)."""
    steps = [command.text for command in health.commands_for("headroom_expired", {})]
    assert steps == ["dfr admin checkpoint reset --all --to oldest", "dfr start", "dfr admin resync --all"]   # S4


def test_the_unit_does_not_restart_exit_2() -> None:
    unit = configparser.ConfigParser(strict=True, interpolation=None)
    unit.optionxform = str  # type: ignore[assignment,method-assign]
    unit.read(UNIT, encoding="utf-8")
    assert set(unit["Service"]["RestartPreventExitStatus"].split()) == {"2", "3", "4"}
    assert {code for code in run_cmd.NOT_RESTARTED} == {ExitCode.CONFIG_ERROR, ExitCode.FROZEN}
