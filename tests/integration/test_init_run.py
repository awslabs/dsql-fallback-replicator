# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import io
import json
import os
import signal
import threading
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest

from dsql_fallback_replicator.cli import check_cmd
from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.cli.run_cmd import run_replicator, stop_on_signals
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.host import ProcessIdentity, readable_owner
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.meta import lease, schema, stream_identity

from .conftest import (CDC_STREAM_ID, CLUSTER_ID, FakeAws, FakeDsql, DbTarget, make_services, new_standin, open_db,
                       with_cutover)

pytestmark = pytest.mark.integration

OTHER = ProcessIdentity("i-0bbbbbbbbbbbbbbbb", 777, 1_800_000_100)


def init(target: DbTarget, aws: FakeAws | None = None) -> tuple[int, str]:
    """init with --verbose: every item, the passed ones too."""
    out = io.StringIO()
    services = make_services(target, aws=aws, dsql=FakeDsql(standin=new_standin()))   # an empty DSQL
    code = run_init(with_cutover(target.config()), services, config_label="test.yaml", out=out,
                    options=InitOptions(forward_cdc_stopped=True), verbose=True)
    return code, out.getvalue()


def run_for(target: DbTarget, seconds: float, aws: FakeAws | None = None, interval: float = 0.1) -> tuple[int, str]:
    stream = io.StringIO()
    log = configure_logging("INFO", stream)
    stop = threading.Event()
    timer = threading.Timer(seconds, stop.set)
    timer.start()
    try:
        code = run_replicator(target.config(), make_services(target, aws=aws), stop=stop, log=log, heartbeat_interval=interval)
    finally:
        timer.cancel()
    return code, stream.getvalue()


# ---------------------------------------------------------------- init


def test_init_finds_the_cdc_stream_and_run_uses_the_one_recorded(target: DbTarget) -> None:
    """source.cdc_stream_id left out: init finds the stream by its Kinesis stream and records
    it; run takes the recorded one without asking DSQL (it must start while DSQL is down). The
    guide had operators copy the id from the setup log into the file."""
    cfg = target.config(source={"cdc_stream_id": None})
    out = io.StringIO()
    code = run_init(with_cutover(cfg), make_services(target, dsql=FakeDsql(standin=new_standin())),
                    config_label="test.yaml",
                    out=out, options=InitOptions(forward_cdc_stopped=True), verbose=True)
    assert code == ExitCode.OK, out.getvalue()
    # One parenthesis (re-test Q-49): the stream is ACTIVE (conftest).
    assert (f"{CDC_STREAM_ID} on cluster {CLUSTER_ID} (ACTIVE, found by its Kinesis stream)"
            in " ".join(out.getvalue().split()))
    db = open_db(target)
    try:
        identity = stream_identity.read_identity(db)
        assert identity is not None and identity.cdc_stream_id == CDC_STREAM_ID
    finally:
        db.close()

    class NoDsqlApi(FakeAws):
        def cdc_streams(self, cluster_id: str) -> list[Any]:
            raise AssertionError("run looked the stream up instead of using the recorded one")

    stream = io.StringIO()
    stop = threading.Event()
    timer = threading.Timer(1.0, stop.set)
    timer.start()
    try:
        code = run_replicator(cfg, make_services(target, aws=NoDsqlApi()), stop=stop,
                              log=configure_logging("INFO", stream), heartbeat_interval=0.1)
    finally:
        timer.cancel()
    assert code == ExitCode.OK, stream.getvalue()[-2000:]
    assert f'"cdc_stream": "{CDC_STREAM_ID}"' in stream.getvalue()


def test_init_prepares_an_empty_target(target: DbTarget) -> None:
    code, out = init(target)
    assert code == ExitCode.OK, out
    assert "✓ _dfr_meta" in out and f"created at schema version {schema.latest_version()}" in out
    assert "stream identity" in out and "recorded" in out
    # The local databases are not quite a clone (tls: require, a Kinesis fake without a record size).
    assert out.splitlines()[1].startswith("init passed; dfr start would start replication")
    assert out.splitlines()[-1] == "    dfr start" and "dfr run --dry-run" not in out   # start samples it
    db = open_db(target)
    try:
        assert schema.schema_version(db) == schema.latest_version()
        assert stream_identity.read_identity(db) is not None
    finally:
        db.close()


def test_init_is_safe_to_rerun(target: DbTarget) -> None:
    assert init(target)[0] == ExitCode.OK
    code, out = init(target)
    assert code == ExitCode.OK, out
    assert f"up to date (schema version {schema.latest_version()})" in out
    assert "matches the recorded streams" in out


def test_init_reports_a_replaced_kinesis_stream(target: DbTarget) -> None:
    assert init(target)[0] == ExitCode.OK
    aws = FakeAws()
    aws.kinesis = replace(aws.kinesis, created_at=aws.kinesis.created_at + timedelta(days=1))
    code, out = init(target, aws)
    assert code == ExitCode.RUNTIME_ERROR
    assert "✗ stream identity" in out and "was re-created" in out
    assert "--accept-stream-replaced" in out


def test_init_lists_every_independent_failure(target: DbTarget) -> None:
    aws = FakeAws()
    aws.kinesis = replace(aws.kinesis, status="CREATING")
    aws.cdc = replace(aws.cdc, status="FAILED", kinesis_arn=aws.kinesis.arn + "-other")
    code, out = init(target, aws)
    assert code == ExitCode.RUNTIME_ERROR
    assert out.count("✗") == 3, out
    assert "next: [host] fix the 3 items above, then run init again:" in out     # where to run it, tagged
    # A failing check phase writes nothing (S14, R3): the target side waits for the fixes.
    assert "✓ _dfr_meta" not in out
    db = open_db(target)
    try:
        assert schema.schema_version(db) == 0
    finally:
        db.close()


def test_init_does_not_migrate_under_a_running_replicator(target: DbTarget) -> None:
    db = open_db(target)
    try:
        schema.migrate(db)
        lease.acquire(db, OTHER, 60)
    finally:
        db.close()
    code, out = init(target)
    assert code == ExitCode.OK, out  # nothing to migrate: init only reports
    assert f"running as {OTHER.owner_id}" in out


# ---------------------------------------------------------------- run


def test_run_holds_and_releases_the_lease(target: DbTarget) -> None:
    assert init(target)[0] == ExitCode.OK
    observed: list[lease.LeaseState] = []

    def peek() -> None:
        db = open_db(target)
        try:
            observed.append(lease.read_state(db))
        finally:
            db.close()

    threading.Timer(0.6, peek).start()
    code, logs = run_for(target, 1.2)
    assert code == ExitCode.OK
    assert observed and observed[0].held and observed[0].heartbeat_seq >= 3  # acquire + heartbeats
    assert '"msg": "replicator started"' in logs and '"lease": "free"' in logs
    assert '"msg": "lease released"' in logs
    db = open_db(target)
    try:
        assert lease.read_state(db).owner_id is None
    finally:
        db.close()


def test_sigterm_stops_run_gracefully(target: DbTarget) -> None:
    assert init(target)[0] == ExitCode.OK
    stop = threading.Event()
    threading.Timer(0.5, lambda: os.kill(os.getpid(), signal.SIGTERM)).start()
    with stop_on_signals(stop):
        code = run_replicator(target.config(), make_services(target), stop=stop,
                              log=configure_logging("INFO", io.StringIO()), heartbeat_interval=0.1)
    assert code == ExitCode.OK
    assert signal.getsignal(signal.SIGTERM) is not None  # handlers restored


def test_second_run_is_refused_while_the_first_holds_the_lease(target: DbTarget) -> None:
    assert init(target)[0] == ExitCode.OK
    db = open_db(target)
    try:
        lease.acquire(db, OTHER, 60)
    finally:
        db.close()
    with pytest.raises(lease.LeaseHeldError) as caught:
        run_for(target, 0.5)
    assert readable_owner(OTHER.owner_id) in (caught.value.why or "")


def test_run_before_init_points_to_init(target: DbTarget) -> None:
    with pytest.raises(ReplicatorError) as caught:
        run_for(target, 0.5)
    assert "_dfr_meta does not exist" in caught.value.what


def test_run_on_a_frozen_target_exits_with_frozen_code(target: DbTarget) -> None:
    assert init(target)[0] == ExitCode.OK
    db = open_db(target)
    try:
        d = db.dialect
        db.execute(f"UPDATE {d.meta('lease')} SET frozen_at = {d.now}, frozen_by = 'ops' WHERE id = 1")
        db.commit()
    finally:
        db.close()
    with pytest.raises(lease.FrozenError) as caught:
        run_for(target, 0.5)
    assert caught.value.exit_code == ExitCode.FROZEN


def test_run_refuses_a_replaced_stream(target: DbTarget) -> None:
    assert init(target)[0] == ExitCode.OK
    aws = FakeAws()
    aws.kinesis = replace(aws.kinesis, created_at=aws.kinesis.created_at + timedelta(hours=1))
    with pytest.raises(ReplicatorError) as caught:
        run_for(target, 0.5, aws)
    assert caught.value.what == "the CDC or Kinesis stream was replaced since init"


def test_run_stops_when_another_instance_takes_the_lease(target: DbTarget) -> None:
    assert init(target)[0] == ExitCode.OK

    def steal() -> None:
        db = open_db(target)
        try:
            d = db.dialect
            db.execute(f"UPDATE {d.meta('lease')} SET owner_id = %s, heartbeat_seq = heartbeat_seq + 1 WHERE id = 1",
                       (OTHER.owner_id,))
            db.commit()
        finally:
            db.close()

    threading.Timer(0.4, steal).start()
    with pytest.raises(lease.LeaseLostError):
        run_for(target, 3.0)
    db = open_db(target)
    try:
        assert lease.read_state(db).owner_id == OTHER.owner_id  # run did not release someone else's lease
    finally:
        db.close()


# ---------------------------------------------------------------- init passed => run --check 0 (the plan's property)


def _check(target: DbTarget, cfg: Any) -> tuple[int, set[str]]:
    """run --check: its exit code and the codes of what blocks."""
    out = io.StringIO()
    code = check_cmd.run_check(with_cutover(cfg), make_services(target), config_label="t.yaml", out=out, as_json=True)
    return code, {item["code"] for item in json.loads(out.getvalue())["items"] if item["mark"] == "fail"}


def _init(setup: Any, options: InitOptions = InitOptions(forward_cdc_stopped=True),
          **config: Any) -> tuple[int, dict[str, Any]]:
    out = io.StringIO()
    services = make_services(setup.target, aws=setup.aws, dsql=FakeDsql(standin=setup.dsql))
    code = run_init(with_cutover(setup.target.config(**config)), services, config_label="t.yaml", out=out,
                    options=options, as_json=True)
    return code, json.loads(out.getvalue())


def _fails(document: dict[str, Any]) -> set[str]:
    return {item["code"] for item in document["items"] if item["mark"] == "fail"}


@pytest.fixture
def setup(target: DbTarget) -> Any:
    from .test_baseline import Setup

    made = Setup(target)
    yield made
    made.drop()


def test_when_init_passes_run_check_passes_and_run_starts(setup: Any) -> None:
    code, document = _init(setup)
    assert code == ExitCode.OK and document["verdict"].startswith(
        "init passed; dfr start would start replication"), document
    assert _check(setup.target, setup.target.config()) == (0, set())
    code, logs = run_for(setup.target, 1.0)
    assert code == ExitCode.OK and '"msg": "replicator started"' in logs, logs[-2000:]


def test_excluded_tables_pass_both_and_run_starts(setup: Any) -> None:
    """The exclude flag: without it init fails (infeasible) and replication would not start either;
    with it both pass, and the replicator starts with the table left out (no crash loop)."""
    setup.dsql_sql(f'CREATE TABLE "{setup.schema}".tokens (id uuid PRIMARY KEY, v text)')
    setup.target_sql("CREATE TABLE {s}.tokens (id BIGINT PRIMARY KEY, v TEXT)")
    code, document = _init(setup)
    assert code == ExitCode.RUNTIME_ERROR and "infeasible" in _fails(document)
    assert _check(setup.target, setup.target.config())[0] == 1
    code, document = _init(setup, InitOptions(forward_cdc_stopped=True, allow_infeasible=True))
    assert code == ExitCode.OK, document
    assert _check(setup.target, setup.target.config()) == (0, set())
    code, logs = run_for(setup.target, 1.0)
    assert code == ExitCode.OK and '"msg": "replicator started"' in logs, logs[-2000:]


def test_a_configuration_init_did_not_check_blocks_until_init_checks_it(setup: Any) -> None:
    """D4: the digest init recorded; a change before the first start blocks run --check (and run) until
    init checks the configuration, which then passes both."""
    assert _init(setup)[0] == ExitCode.OK
    changed = {"policy": {"lossy": "clamp"}}
    assert _check(setup.target, setup.target.config(**changed)) == (1, {"config_not_checked"})
    code, document = _init(setup, **changed)
    assert code == ExitCode.OK, document
    assert _check(setup.target, setup.target.config(**changed)) == (0, set())


def test_dead_letters_at_the_threshold_fail_init_with_run_check_s_code(setup: Any) -> None:
    from .test_startup_plan import dead_letters

    assert _init(setup, policy={"dlq_threshold": {"count": 2}})[0] == ExitCode.OK
    dead_letters(setup.target, 2)
    code, document = _init(setup, policy={"dlq_threshold": {"count": 2}})
    assert code == ExitCode.RUNTIME_ERROR and _fails(document) == {"dlq_threshold"}, document
    # A failing check phase writes nothing (R3): the earlier pass stays, and run --check fails on the
    # dead letters alone.
    code, codes = _check(setup.target, setup.target.config(policy={"dlq_threshold": {"count": 2}}))
    assert code == 1 and _fails(document) <= codes == {"dlq_threshold"}


def test_a_frozen_target_is_never_init_passed(setup: Any) -> None:
    assert _init(setup)[0] == ExitCode.OK
    db = open_db(setup.target)
    try:
        lease.freeze(db, "ops", "test")
    finally:
        db.close()
    code, document = _init(setup)
    assert document["verdict"] == "init: replication would not start: it is frozen by rollback"
    assert document["data"]["frozen"] is True and document["next"]["commands"] == []
    assert _check(setup.target, setup.target.config())[0] == ExitCode.FROZEN
