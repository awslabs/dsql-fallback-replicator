# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What stops init and run before they write where they must not, or read from where they must not
(whole review, findings 35, 38 and 41), and ``admin mapping export`` keeping what was excluded
(finding 68)."""

from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest
import yaml
from pydantic import ValidationError

from dsql_fallback_replicator.cli import admin_mapping, configure_cmd, init_cmd
from dsql_fallback_replicator.cli.output import Checklist
from dsql_fallback_replicator.runnable import dfr
from dsql_fallback_replicator.config.model import MappingConfig, ReplicatorConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.model import Classification
from dsql_fallback_replicator.meta import checkpoint
from dsql_fallback_replicator.source.aws import KinesisStreamInfo

from .catalog_builders import col, snapshot, table
from .conftest import KINESIS_ARN, _MINIMAL
from .test_configure import ANSWERS, scripted
from .test_init_frozen import Target, init, lines  # noqa: F401 - the init fixture
from .test_init_frozen import config as frozen_config

NOW = datetime(2026, 12, 2, 9, 0, tzinfo=timezone.utc)


def target_config(host: str, clone_of: Optional[str], **target: Any) -> ReplicatorConfig:
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(host=host, **target)
    if clone_of is not None:
        data["target"]["clone_of"] = clone_of
    return ReplicatorConfig.model_validate(data)


# --------------------------------------------------------------------------- the original cluster (finding 35)


@pytest.mark.parametrize(("host", "clone_of", "platform"), [
    ("app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", "app", "aurora"),
    ("App.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", "app", "aurora"),       # case-insensitive
    ("app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", "APP", "aurora"),
    ("app.c1a2b3.ap-northeast-2.rds.amazonaws.com", "app", "rds"),                  # an instance endpoint
])
def test_a_host_that_names_the_original_is_refused(host: str, clone_of: str, platform: str) -> None:
    with pytest.raises(ValidationError) as refused:
        target_config(host, clone_of, platform=platform)
    message = str(refused.value)
    assert f"host {host} is the original cluster {clone_of} (clone_of)" in message
    assert "Set host to the clone's writer endpoint, or clone_of to the cluster the clone is made from" in message


def test_the_reader_endpoint_of_the_original_is_refused_too() -> None:
    with pytest.raises(ValidationError, match="cluster reader endpoint"):
        target_config("app.cluster-ro-c1a2b3.ap-northeast-2.rds.amazonaws.com", "app")


@pytest.mark.parametrize(("host", "clone_of"), [
    ("app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", "app"),
    ("app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", None),                  # clone_of left out
    ("app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", "app-old"),
])
def test_a_clone_is_accepted(host: str, clone_of: Optional[str]) -> None:
    assert target_config(host, clone_of).target.host == host


@pytest.mark.parametrize("clone_of", [
    "app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com",          # the original's endpoint
    "arn:aws:rds:ap-northeast-2:111122223333:cluster:app",          # its ARN: the RDS CLI takes it too
    " app",                                                         # quoted with a space
    "app-", "1app", "app--old", "a" * 64,
])
def test_clone_of_must_be_an_identifier(clone_of: str) -> None:
    """An endpoint or an ARN never equals the host's first part: with one in clone_of, a host
    that is the original itself was accepted (merged review, finding 22)."""
    with pytest.raises(ValidationError, match="must be the original's cluster \\(or instance\\) identifier"):
        target_config("app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", clone_of)


@pytest.mark.parametrize("clone_of", ["app", "App-Old", "ecommerce-production", "a", "a" * 63])
def test_identifiers_are_accepted_as_clone_of(clone_of: str) -> None:
    host = "app-fallback.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com"
    assert target_config(host, clone_of).target.clone_of == clone_of


@pytest.mark.parametrize("host", ["app-instance-1.c1a2b3.ap-northeast-2.rds.amazonaws.com",
                                  "APP-instance-12.c1a2b3.ap-northeast-2.rds.amazonaws.com"])
def test_an_instance_of_the_original_with_the_default_name_is_refused(host: str) -> None:
    with pytest.raises(ValidationError) as refused:
        target_config(host, "app")
    assert f"host {host} is an instance of the original cluster app (clone_of)" in str(refused.value)
    assert "Set host to the clone's cluster endpoint" in str(refused.value)


@pytest.mark.parametrize(("host", "platform"), [
    ("app-fallback-instance-1.c1a2b3.ap-northeast-2.rds.amazonaws.com", "aurora"),  # the clone's own instance
    ("app-instance-1.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", "aurora"),   # a clone of that name
    ("app-instance-1.c1a2b3.ap-northeast-2.rds.amazonaws.com", "rds"),              # an RDS instance of that name
    ("app-instance.c1a2b3.ap-northeast-2.rds.amazonaws.com", "aurora"),
])
def test_names_that_only_look_like_the_original_are_accepted(host: str, platform: str) -> None:
    assert target_config(host, "app", platform=platform).target.host == host


def test_configure_refuses_the_original_name_for_the_clone() -> None:
    seen: dict[str, Any] = {}

    def ask(prompt: str, default: Optional[str], check: Any) -> str:
        if prompt.startswith("Name for the clone"):
            seen["check"] = check
        return scripted(ANSWERS)(prompt, default, check)

    configure_cmd.interview(ask, ("ap-northeast-2", "111122223333"))
    check = seen["check"]
    assert check("app") == "a name other than the original's (app): the replicator writes only to the clone"
    assert check("APP") is not None and check("app-fallback") is None
    assert check("app_fallback") == "a cluster identifier: letters, digits, -"


def test_init_names_the_clone_and_its_original(init: Any) -> None:  # noqa: F811
    base = frozen_config()
    cfg = base.model_copy(update={"target": base.target.model_copy(update={"clone_of": "app"})})
    _, text = init(Target(triggers=(), consumed=False), cfg, forward_cdc_stopped=True, verbose=True)
    # The connection item says the connection only; the clone and its original are the target
    # fact's, here first: this fake has no writer, and it connected (re-test Q-45, Q-46).
    [line] = [line for line in text.splitlines() if "✓ target " in line and "connected" in line]
    assert "(writer)" in line and "clone db of app" not in line
    assert "target clone of app · TLS verify-full" in lines(text)     # the target fact
    _, text = init(Target(triggers=(), consumed=False), forward_cdc_stopped=True, verbose=True)
    [line] = [line for line in text.splitlines() if "✓ target " in line and "connected" in line]
    assert "(writer)" in line


def test_the_connection_rows_name_the_account_then_the_endpoint(init: Any,  # noqa: F811
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    """G06-check-before-init-verbose: ``connected as appadmin (writer) to`` and ``connected as admin
    to``, the endpoint last (a long name alone on its line), never ``connected to <endpoint> as …``."""
    from .test_init_frozen import FakeDb

    endpoint = "abcdefghijklmnopqrstuvwxyz.dsql.ap-northeast-2.on.aws"
    writer = "dfr-handson-fallback.cluster-example0hash.ap-northeast-2.rds.amazonaws.com:3306"
    monkeypatch.setattr(FakeDb, "description", f"{endpoint} as admin")       # the DSQL connection's
    state = Target(triggers=(), consumed=False)

    def open_target(cfg: ReplicatorConfig, admin: bool = False) -> Any:
        db = FakeDb(state)
        db.description = f"{writer} as appadmin"
        return db

    _, text = init(state, open_target=open_target, forward_cdc_stopped=True, verbose=True)
    said = " ".join(text.split())
    assert f"✓ DSQL connected as admin to {endpoint}" in said, text
    assert f"✓ target connected as appadmin (writer) to {writer}" in said, text
    rows = [line for line in text.splitlines() if line.startswith("  ✓ ") and "connected" in line]
    assert rows == ["  ✓ DSQL            connected as admin to",
                    "  ✓ target          connected as appadmin (writer) to"]


# --------------------------------------------------------------------------- where run starts (finding 38)

# Where run reads from, until when it can start, and whether a declared baseline reads from the trim
# horizon are run's own start judgement now (startup.startup_plan, tests/unit/test_startup_plan.py):
# init shows its items and facts, and its failures are init's.


def test_the_plan_s_start_items_are_init_s(init: Any) -> None:  # noqa: F811
    """A declared baseline read from the trim horizon, which init checked itself before: the plan's item,
    with its commands, fails init (there is one judgement, run's)."""
    from dsql_fallback_replicator.startup import StartupItem

    trim = StartupItem("fail", "declared_trim_horizon", "start",
                       "the baseline is declared (a clone) but the replicator would read from the trim horizon",
                       note="set the time the clone was made, then check it with init",
                       commands=(dfr("config", "set", "baseline.start=at-timestamp",
                                     "baseline.cutover_at=<cut over time>"),
                                 dfr("init", "--confirm-migration-complete")))
    target = Target(triggers=(), consumed=False, plan_items=(trim,))
    code, text = init(target, forward_cdc_stopped=True)
    assert code == 1 and text.splitlines()[1] == "init failed: 1 item blocks it", text
    assert "[declared_trim_horizon]" not in text           # the [code] is --verbose's and the record's
    _, verbose = init(target, forward_cdc_stopped=True, verbose=True)
    assert "[declared_trim_horizon]" in verbose
    assert '"baseline.cutover_at=<cut over time>"' in text and "→ set the time the clone was made" in text
    assert target.outcomes == []            # a failing check phase writes nothing, not even the failure (R3)


def test_the_first_init_shows_where_run_starts(init: Any) -> None:  # noqa: F811
    code, text = init(Target(triggers=(), consumed=False), forward_cdc_stopped=True, verbose=True)
    assert code == 0, text
    facts = lines(text)
    assert "reads from 5m before cutover_at 2026-12-01 04:59 UTC (baseline.start:" in facts
    assert any(line.startswith("start before ") and line.endswith("(in 6d 23h; Kinesis retention 168h)")
               for line in facts), text
    # Without --verbose the deadline is in the next: note.
    _, text = init(Target(triggers=(), consumed=False), forward_cdc_stopped=True)
    assert "reads from" not in text and "next: [host] start replication before" in text


def reset_row(shard: str, position: Optional[str], committed: datetime) -> checkpoint.CheckpointRow:
    return checkpoint.CheckpointRow(shard, (), None if position else "49", None, None, None, False, None,
                                    committed, position, committed if position else None)


def test_init_passes_the_reset_to_its_outcome(init: Any) -> None:  # noqa: F811
    """The record itself (a pass kept over a reset, none created by one) is meta/init_record.py's
    (tests/unit/test_init_record.py): init gives it the reset, whether replication started, the
    configuration as configured (before the CDC stream id is filled in) and the build."""
    from dsql_fallback_replicator import version

    at = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(hours=1)
    target = Target(triggers=(), consumed=False, reset=at)
    cfg = frozen_config().model_copy(update={"source": frozen_config().source.model_copy(
        update={"cdc_stream_id": None})})
    init(target, cfg, forward_cdc_stopped=True)
    [seen] = target.outcomes
    assert {k: seen[k] for k in ("passed", "started", "reset", "build")} == {
        "passed": True, "started": False, "reset": at, "build": version.build_id()}
    assert seen["cfg"].source.cdc_stream_id is None and seen["cfg"].baseline.cutover_at is not None
    target = Target(triggers=(), consumed=True, reset=at)
    init(target, forward_cdc_stopped=True)                      # started: no reset looked at
    assert {k: target.outcomes[0][k] for k in ("passed", "started", "reset")} == {
        "passed": True, "started": True, "reset": None}


@pytest.mark.parametrize("named", [True, False])
def test_a_failed_cdc_stream_gets_the_steps_run_prints(monkeypatch: pytest.MonkeyPatch, named: bool) -> None:
    """There is no snapshot command: init said 'rebuild the baseline with a snapshot' (merged
    review, finding 28). It names the steps the supervisor names for the same stream, each command
    on a line of its own."""
    from dsql_fallback_replicator.source.aws import CdcStreamInfo

    from .runnable_checks import problems

    monkeypatch.setattr(init_cmd.init_checks, "kinesis_settings", lambda *a, **k: None)
    data = copy.deepcopy(_MINIMAL)
    data["source"]["cdc_stream_id"] = "str-1" if named else None
    cfg = ReplicatorConfig.model_validate(data)
    aws = SimpleNamespace(kinesis_stream=lambda arn: kinesis(),
                          cdc_stream=lambda c, s: CdcStreamInfo(c, s, "FAILED", "gone", KINESIS_ARN, NOW),
                          cdc_streams=lambda c: [CdcStreamInfo(c, "cdc-1", "FAILED", "gone", KINESIS_ARN, NOW)])
    checks = Checklist()
    init_cmd._check_aws(cfg, SimpleNamespace(aws=aws), checks, init_cmd.InitOptions())  # type: ignore[arg-type]
    [item] = [i for i in checks.items if i.label == "CDC stream"]
    assert item.state == "fail" and item.detail.endswith("is FAILED")
    # NS5 (the 2026-12-07 output review): the stream's own script, which shows and asks, not the
    # preparation's fetch; on the host run's steps. The new id of a file that names one is a step
    # in words: '<new-id>' is nothing to paste (runnable_checks).
    named_note = "; then set source.cdc_stream_id to the new stream's id" if named else ""
    assert item.action == ("it cannot recover: create a new one into the same Kinesis stream (runbook, CDC "
                           "stream FAILED)" + named_note)
    assert [(c.text, c.where) for c in item.commands] == [
        ("cd ~/dfr-setup && ./dfr-run stream", "admin shell"),
        ("dfr admin checkpoint reset --all --to oldest --accept-stream-replaced", "host"),
        ("dfr start", "host"), ("dfr admin resync --all", "host")]
    assert problems(item.commands) == []
    assert "snapshot" not in (item.action or "")


def kinesis(created: datetime = NOW - timedelta(days=30), hours: int = 168) -> KinesisStreamInfo:
    return KinesisStreamInfo(KINESIS_ARN, "ACTIVE", created, hours)



# --------------------------------------------------------------------------- mapping export (finding 68)


def _catalogs() -> tuple[Any, Any]:
    dsql = snapshot("dsql", "aurora-dsql",
                    table("app.orders", [col("id", "int8", nullable=False), col("note", "text"),
                                         col("extra", "int4")], ("id",)),
                    table("app.users", [col("id", "int8", nullable=False), col("full_name", "text")], ("id",)),
                    table("app.audit", [col("id", "int8", nullable=False)], ("id",)),
                    table("other.logs", [col("id", "int8", nullable=False)], ("id",)))
    target = snapshot("target", "aurora-postgresql",
                      table("app.orders", [col("id", "int8", nullable=False, cast_type="bigint"),
                                           col("note", "text")], ("id",)),
                      table("app.users", [col("id", "int8", nullable=False, cast_type="bigint"),
                                          col("name", "text")], ("id",)))
    return dsql, target


def test_export_has_every_mapping_setting_and_derives_the_same_mapping() -> None:
    """Following the export's own header (replace the mapping: section with it) undid the
    exclusions: excluded columns became columns a rollback loses, and include_schemas a fixed
    list that a later table of another schema escaped."""
    dsql, target = _catalogs()
    data = copy.deepcopy(_MINIMAL)
    data["mapping"] = {"include_schemas": ["app"], "exclude_tables": ["app.audit"],
                       "exclude_columns": {"app.orders": ["extra"]},
                       "column_overrides": {"app.users": {"name": "full_name"}}, "on_unknown_column": "fail"}
    cfg = ReplicatorConfig.model_validate(data)
    before = derive_mappings(dsql, target, cfg.mapping, cfg.target.engine)
    assert before.tables["app.orders"].classification is Classification.OK
    assert before.tables["app.orders"].unreplicated_source_columns == ()

    exported = yaml.safe_load(yaml.safe_dump(admin_mapping.export_document(cfg, before), sort_keys=False))
    section = exported["mapping"]
    assert list(section) == list(MappingConfig.model_fields)            # every setting, in the model's order
    assert section["include_schemas"] == ["app"] and section["exclude_columns"] == {"app.orders": ["extra"]}
    assert section["exclude_tables"] == ["app.audit"]                   # not other.logs: include_schemas has it
    assert section["column_overrides"] == {"app.users": {"name": "full_name"}}
    assert section["on_unknown_column"] == "fail"

    data["mapping"] = section
    again = derive_mappings(dsql, target, ReplicatorConfig.model_validate(data).mapping, cfg.target.engine)
    assert set(again.tables) == set(before.tables)
    for key, mapping in before.tables.items():
        other = again.tables[key]
        assert (other.classification, other.target_key, other.warnings, other.unreplicated_source_columns) == \
            (mapping.classification, mapping.target_key, mapping.warnings, mapping.unreplicated_source_columns), key
        assert [(c.name, c.source_name) for c in other.columns] == [(c.name, c.source_name) for c in mapping.columns]
    # A schema created later is still left out by include_schemas, not mapped.
    later = snapshot("dsql", "aurora-dsql", *dsql.tables.values(),
                     table("reports.daily", [col("id", "int8", nullable=False)], ("id",)))
    assert derive_mappings(later, target, ReplicatorConfig.model_validate(data).mapping,
                           cfg.target.engine).tables["reports.daily"].classification is Classification.EXCLUDED


def test_export_names_the_tables_init_excluded() -> None:
    from dsql_fallback_replicator.supervisor.catalog_refresh import exclude_at_init

    dsql, target = _catalogs()
    cfg = ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL))
    derived = derive_mappings(dsql, target, cfg.mapping, cfg.target.engine)
    assert derived.tables["app.audit"].classification is Classification.INFEASIBLE
    section = admin_mapping.export_document(cfg, exclude_at_init(derived, ["app.audit"]))["mapping"]
    assert "app.audit" in section["exclude_tables"]
