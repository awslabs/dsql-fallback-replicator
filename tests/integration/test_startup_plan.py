# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The start judgement on PostgreSQL and MySQL: after a real init the plan passes, it only reads,
and each state an operator meets gives its item; run's start refuses with the same text as
``dfr run --check``. A frozen drop of the state (S12) reads like the return-to-DSQL marker until a
newer clone supersedes it. ``dfr check`` (S15) on a fresh target and on a prepared one, once
init's check phase is there (s2-init's ``init_report(phase=...)``).

Run through ``dev/with-test-db`` (one run at a time: ``_dfr_meta`` is server-wide on MySQL).
"""

from __future__ import annotations

import inspect
import io
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Optional

import pytest

from dsql_fallback_replicator import host_state, startup
from dsql_fallback_replicator.cli import check_cmd, init_cmd
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import init_record, lease, schema
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.startup import startup_plan
from dsql_fallback_replicator.target.db import TargetDb

from .apply_env import dsql_ddl, target_ddl
from .conftest import KINESIS_CREATED, DbTarget, FakeDsql, make_services, new_standin, open_db, with_cutover
from .test_run_replication import STANDINS, drop, prepare, run_until

pytestmark = pytest.mark.integration


class Recording:
    """A target connection that records what the plan sends: every statement it reads with, and any
    write or commit (there must be none)."""

    def __init__(self, db: TargetDb) -> None:
        self._db = db
        self.read: list[str] = []
        self.written: list[str] = []
        self.commits = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self._db, name)

    def fetchone(self, sql: str, params: Any = ()) -> Any:
        self.read.append(sql)
        return self._db.fetchone(sql, params)

    def fetchall(self, sql: str, params: Any = ()) -> Any:
        self.read.append(sql)
        return self._db.fetchall(sql, params)

    def execute(self, sql: str, params: Any = ()) -> int:
        self.written.append(sql)
        return self._db.execute(sql, params)

    def send(self, sql: str, params: Any = (), *, fetch: bool = False) -> Any:
        self.written.append(sql)
        return self._db.send(sql, params, fetch=fetch)

    def commit(self) -> None:
        self.commits += 1
        self._db.commit()


def meta_snapshot(target: DbTarget) -> dict[str, Any]:
    """What the plan could change: the lease row, the checkpoints and the status records."""
    db = open_db(target)
    try:
        d = db.dialect
        return {"lease": db.fetchall(f"SELECT * FROM {d.meta('lease')}"),
                "checkpoint": db.fetchall(f"SELECT * FROM {d.meta('checkpoint')} ORDER BY shard_id"),
                "status": db.fetchall(f"SELECT cache_key, value_json FROM {d.meta('status_cache')} ORDER BY cache_key")}
    finally:
        db.rollback()
        db.close()


def plan(target: DbTarget, cfg: ReplicatorConfig, *, state_dir: Optional[Path] = None,
         config_path: Optional[Path] = None) -> tuple[startup.StartupPlan, Recording]:
    services = make_services(target, state_dir=state_dir)
    recording = Recording(services.open_target(cfg))
    try:
        return startup_plan(cfg, services, recording, check_sentinel=False,  # type: ignore[arg-type]
                            config_path=config_path), recording
    finally:
        recording._db.close()


def sql(target: DbTarget, *statements: str) -> None:
    db = open_db(target)
    try:
        for statement in statements:
            db.execute(statement)
        db.commit()
    finally:
        db.close()


@pytest.fixture
def prepared(target: DbTarget) -> Iterator[tuple[str, ReplicatorConfig]]:
    schema, cfg = prepare(target)
    try:
        yield schema, cfg
    finally:
        drop(target, schema)


def test_after_init_the_plan_passes_and_only_reads(target: DbTarget, prepared: tuple[str, ReplicatorConfig]) -> None:
    _, cfg = prepared
    before = meta_snapshot(target)
    result, recording = plan(target, cfg)
    assert [i.code for i in result.items if i.mark in ("fail", "warn")] == [], result.items
    assert result.exit_code == 0 and result.catalogs is not None and result.start_before is not None
    assert recording.written == [] and recording.commits == 0
    assert all(re.match(r"\s*(SELECT|SHOW)\b", statement, re.IGNORECASE) for statement in recording.read), [
        s for s in recording.read if not re.match(r"\s*(SELECT|SHOW)\b", s, re.IGNORECASE)]
    assert meta_snapshot(target) == before


def test_a_freeze_ends_the_plan(target: DbTarget, prepared: tuple[str, ReplicatorConfig]) -> None:
    _, cfg = prepared
    db = open_db(target)
    try:
        lease.freeze(db, "ops", "test")
    finally:
        db.close()
    result, _ = plan(target, cfg)
    assert result.items[-1].code == "frozen" and result.exit_code == 4 and result.frozen


def test_a_configuration_init_did_not_check(target: DbTarget, prepared: tuple[str, ReplicatorConfig]) -> None:
    """The record as an init of wave 2 writes it, with the digests of another configuration."""
    _, cfg = prepared
    checked = cfg.model_copy(update={"mapping": cfg.mapping.model_copy(update={"exclude_tables": ["x.y"]})})
    db = open_db(target)
    try:
        init_record.record_outcome(db, passed=True, started=False, reset=None, cfg=checked)
    finally:
        db.close()
    result, _ = plan(target, cfg)
    item = result.item("config_not_checked")
    assert item is not None and item.mark == "fail" and "(mapping)" in item.text


def dead_letters(target: DbTarget, count: int, *, shard: str = "shardId-000000000000") -> None:
    db = open_db(target)
    d = db.dialect
    db.close()
    sql(target, *[f"INSERT INTO {d.meta('dlq')} (shard_id, raw_json, error_class, attempts, received_at) "
                  f"VALUES ('{shard}', '{{}}', 'permanent', 1, {d.now})" for _ in range(count)])


def test_dead_letters_at_the_threshold_but_not_a_resync_s(target: DbTarget) -> None:
    schema, cfg = prepare(target, policy={"dlq_threshold": {"count": 2}})
    try:
        dead_letters(target, 5, shard="snapshot")              # a resync's: it reports them itself (D45)
        result, _ = plan(target, cfg)
        assert "dlq_threshold" not in [i.code for i in result.items]
        dead_letters(target, 2)
        result, _ = plan(target, cfg)
        assert [i.code for i in result.items if i.mark == "fail"] == ["dlq_threshold"]
    finally:
        drop(target, schema)


def test_an_infeasible_table(target: DbTarget, prepared: tuple[str, ReplicatorConfig]) -> None:
    schema, cfg = prepared
    db = open_db(target)
    q = db.dialect.ident
    db.close()
    drop_pk = (f"ALTER TABLE {q(schema)}.{q('orders')} DROP PRIMARY KEY" if target.engine == "aurora-mysql"
               else f"ALTER TABLE {q(schema)}.{q('orders')} DROP CONSTRAINT orders_pkey")
    sql(target, drop_pk)
    result, _ = plan(target, cfg)
    item = result.item("infeasible")
    assert item is not None and item.mark == "fail"
    assert item.commands[0].text == f"dfr status --tables {schema}.orders"


def test_run_refuses_with_the_text_run_check_shows(target: DbTarget) -> None:
    schema, cfg = prepare(target, policy={"dlq_threshold": {"count": 2}})
    try:
        dead_letters(target, 2)
        out = io.StringIO()
        services = make_services(target)
        assert check_cmd.run_check(cfg, services, config_label="t.yaml", out=out, as_json=True) == 1
        document = json.loads(out.getvalue())
        [item] = [i for i in document["items"] if i["mark"] == "fail"]
        code, error, _ = run_until(target, cfg, FakeKinesis(1, created_at=KINESIS_CREATED), lambda: False, timeout=5)
        assert error is not None and error.what == item["text"] and item["code"] == "dlq_threshold"
        assert getattr(error, "exit_code", None) == ExitCode.CONFIG_ERROR
        assert [c.text for c in getattr(error, "commands", ())] == [c["text"] for c in item["commands"]]
    finally:
        drop(target, schema)


def test_a_frozen_drop_reads_like_the_return_to_dsql_marker(target: DbTarget, prepared: tuple[str, ReplicatorConfig],
                                                            tmp_path: Path) -> None:
    """S12: the state of this target dropped while frozen, then an init and a start by hand. The plan
    fails until a newer 50-clone.yaml (a new clone) supersedes the marker; it only reads."""
    _, cfg = prepared
    target_cfg = cfg.target
    host_state.write_drop_marker(tmp_path, host_state.DropMarker(datetime.now(timezone.utc), "ops", True,
                                                                 target_cfg.host, target_cfg.effective_port,
                                                                 target_cfg.database))
    before = meta_snapshot(target)
    config_path = tmp_path / "config.yaml"
    result, recording = plan(target, cfg, state_dir=tmp_path, config_path=config_path)
    assert [i.code for i in result.items if i.mark == "fail"] == ["return_to_dsql"] and result.exit_code == 1
    assert result.dropped is not None and result.dropped.frozen
    assert recording.written == [] and recording.commits == 0 and meta_snapshot(target) == before
    (tmp_path / "config.d").mkdir()
    (tmp_path / "config.d" / "50-clone.yaml").write_text("target: {}\n")
    result, _ = plan(target, cfg, state_dir=tmp_path, config_path=config_path)
    assert [i.code for i in result.items if i.mark in ("fail", "warn")] == [] and result.dropped is None


_TWO_PHASES = "phase" in inspect.signature(init_cmd.init_report).parameters
needs_check_phase = pytest.mark.skipif(not _TWO_PHASES, reason="init's check phase (s2-init) is not in this tree")


def full_check(target: DbTarget, cfg: ReplicatorConfig, schema_name: str, state_dir: Path,
               monkeypatch: pytest.MonkeyPatch) -> tuple[int, dict[str, Any], list[dict[str, Any]]]:
    """dfr check --json on the target, init's calls recorded."""
    calls: list[dict[str, Any]] = []
    real = init_cmd.init_report

    def recorded(*args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        return real(*args, **kwargs)

    monkeypatch.setattr(init_cmd, "init_report", recorded)
    services = make_services(target, state_dir=state_dir, dsql=FakeDsql(standin=STANDINS[schema_name]))
    out = io.StringIO()
    code = check_cmd.run_full_check(with_cutover(cfg), services, config_label=str(state_dir / "config.yaml"),
                                    out=out, as_json=True)
    return code, json.loads(out.getvalue()), calls


@needs_check_phase
def test_dfr_check_on_a_prepared_target_passes_and_counts_no_rows(
        target: DbTarget, prepared: tuple[str, ReplicatorConfig], tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch) -> None:
    schema_name, cfg = prepared
    before = meta_snapshot(target)
    code, document, calls = full_check(target, cfg, schema_name, tmp_path, monkeypatch)
    assert code == 0, document
    assert document["data"]["prepared"] is True and [call["counts"] for call in calls] == [False]
    assert meta_snapshot(target) == before


@needs_check_phase
def test_dfr_check_on_a_fresh_target_is_not_prepared_and_creates_nothing(
        target: DbTarget, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import random

    schema_name = f"app_{random.Random().randrange(16**8):08x}"
    db = open_db(target)
    try:
        for statement in target_ddl(target.engine, schema_name):
            db.execute(statement)
        db.commit()
    finally:
        db.close()
    STANDINS[schema_name] = new_standin(*dsql_ddl(schema_name))
    try:
        code, document, calls = full_check(target, target.config(), schema_name, tmp_path, monkeypatch)
        assert code == 1, document
        assert [i["code"] for i in document["items"] if i["mark"] == "fail"] == ["not_prepared"]
        assert document["data"]["needs_init"] is True and [call["counts"] for call in calls] == [True]
        db = open_db(target)
        try:
            assert schema.schema_version(db) == 0          # _dfr_meta was not created
        finally:
            db.rollback()
            db.close()
    finally:
        drop(target, schema_name)
