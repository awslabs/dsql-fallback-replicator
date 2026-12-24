# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``init`` checks on facts already read, trigger helpers and ``setup``
(tasks 11.1, 11.2; requirements 1-9, 2-2, 2-3, 2-4-4, 3-9-1, 7-2-5, 9-3-2, 11-2, 11-4, 15-2, 15-4,
20-3, 20-13~15; design §18)."""

from __future__ import annotations

import copy
import json
import re
from datetime import datetime, timezone
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator.cli import init_checks, setup_cmd, setup_names
from dsql_fallback_replicator.cli.init_checks import CheckOptions
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.output import Checklist
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.mapping.model import (Classification, ColumnMapping, Conversion, MappingSet,
                                                    TableMapping)
from dsql_fallback_replicator.source.aws import KinesisStreamInfo
from dsql_fallback_replicator.target import triggers
from dsql_fallback_replicator.target.catalog import CatalogSnapshot, ColumnInfo, TableInfo, TriggerInfo
from dsql_fallback_replicator.target.server import AccountFacts, ServerFacts

from .cfn_template import CfnLoader as _CfnLoader
from .cfn_template import deploy as _deploy
from .cfn_template import strings as _strings
from .conftest import KINESIS_ARN, SECRET_ARN, _MINIMAL

NOW = datetime(2026, 11, 1, tzinfo=timezone.utc)
STRICT = CheckOptions(strict=True)


def config(engine: str = "aurora-postgresql", **sections: Any) -> ReplicatorConfig:
    data = copy.deepcopy(_MINIMAL)
    data["target"]["engine"] = engine
    for name, values in sections.items():
        data.setdefault(name, {}).update(values)
    return ReplicatorConfig.model_validate(data)


def run(check: Any, *args: Any, **kwargs: Any) -> Checklist:
    checks = Checklist()
    check(*args, checks, **kwargs)
    return checks


def states(checks: Checklist) -> list[tuple[str, str]]:
    return [(c.state, c.label) for c in checks.items]


def texts(check: Any) -> list[str]:
    """An item's commands as printed (D108: each on a line of its own, none inside the note)."""
    return [command.text for command in check.commands]


def text(checks: Checklist) -> str:
    return "\n".join(f"{c.state} {c.label}: {c.detail} -> {c.action}" for c in checks.items)


# --------------------------------------------------------------------------- Kinesis


def kinesis(**fields: Any) -> KinesisStreamInfo:
    values: dict[str, Any] = {"arn": KINESIS_ARN, "status": "ACTIVE", "created_at": NOW, "retention_hours": 168,
                              "max_record_size_kib": 10240, "consumers": 0}
    values.update(fields)
    return KinesisStreamInfo(**values)


def test_kinesis_settings_that_are_right() -> None:
    checks = run(init_checks.kinesis_settings, config(), kinesis(), options=CheckOptions())
    assert states(checks) == [("ok", "Kinesis stream")]
    # F17: the setup script's units (the 2026-12-07 output review); init prefixes the stream's name.
    assert checks.items[0].detail == "kept 168h, records up to 10 MiB"
    named = run(init_checks.kinesis_settings, config(), kinesis(), options=CheckOptions(), name="dfr (ACTIVE)")
    assert [item.detail for item in named.items] == ["dfr (ACTIVE): kept 168h, records up to 10 MiB"]
    assert init_checks.record_size(10240) == "10 MiB" and init_checks.record_size(10000) == "10000 KiB"


def test_kinesis_record_size_below_10_mib_fails_with_the_fix() -> None:
    checks = run(init_checks.kinesis_settings, config(), kinesis(max_record_size_kib=1024), options=CheckOptions())
    [size, retention] = checks.items
    assert size.state == "fail" and "KINESIS_OVERSIZE_RECORD" in size.detail
    assert size.action == "raise it to 10240 KiB"
    assert texts(size) == [f"aws kinesis update-max-record-size --stream-arn {KINESIS_ARN} "
                           "--max-record-size-in-ki-b 10240 --region ap-northeast-2"]
    assert size.commands[0].where == "admin shell"
    assert retention.state == "ok" and retention.detail == "kept 168h"


def test_kinesis_record_size_not_reported_warns() -> None:
    checks = run(init_checks.kinesis_settings, config(), kinesis(max_record_size_kib=None), options=CheckOptions())
    assert states(checks) == [("warn", "Kinesis stream"), ("ok", "Kinesis stream")]
    assert "update-max-record-size" in texts(checks.items[0])[0] and "aws" not in (checks.items[0].action or "")


def test_kinesis_short_retention_warns_and_fails_strictly() -> None:
    short = kinesis(retention_hours=24)
    checks = run(init_checks.kinesis_settings, config(), short, options=CheckOptions())
    assert states(checks) == [("warn", "Kinesis stream")]
    assert "below 168h" in checks.items[0].detail and "--retention-period-hours 168" in texts(checks.items[0])[0]
    # The stream's own passed line stays when the retention is the look.
    named = run(init_checks.kinesis_settings, config(), short, options=CheckOptions(), name="dfr (ACTIVE)")
    assert [(item.state, item.detail.split(":")[0]) for item in named.items] == [
        ("ok", "dfr (ACTIVE)"), ("warn", "retention is 24h, below 168h")]
    assert states(run(init_checks.kinesis_settings, config(), short, options=STRICT)) == [("fail", "Kinesis stream")]


def test_kinesis_without_encryption_at_rest_warns_and_fails_strictly() -> None:
    plain = kinesis(encryption="NONE")
    checks = run(init_checks.kinesis_settings, config(), plain, options=CheckOptions())
    assert ("warn", "Kinesis stream") in states(checks) and "not encrypted at rest" in text(checks)
    assert any("start-stream-encryption" in " ".join(texts(c)) for c in checks.items)
    # init again keeps the options it was given (F43)
    again = CheckOptions(rerun=("init", "--confirm-migration-complete", "--strict"))
    checks = run(init_checks.server, config(), pg_facts(version="14.12", version_tuple=(14, 12)), options=again)
    assert texts(checks.items[0]) == ["dfr init --confirm-migration-complete --strict --accept-rds-superuser"]
    assert ("fail", "Kinesis stream") in states(run(init_checks.kinesis_settings, config(), plain, options=STRICT))
    assert states(run(init_checks.kinesis_settings, config(), kinesis(encryption="KMS"),
                      options=CheckOptions())) == [("ok", "Kinesis stream")]


def test_kinesis_other_consumers_warn_and_fail_strictly() -> None:
    shared = kinesis(consumers=2)
    checks = run(init_checks.kinesis_settings, config(), shared, options=CheckOptions())
    assert ("warn", "Kinesis stream") in states(checks) and "2 enhanced fan-out consumers" in text(checks)
    assert ("fail", "Kinesis stream") in states(run(init_checks.kinesis_settings, config(), shared, options=STRICT))


# --------------------------------------------------------------------------- endpoint


@pytest.mark.parametrize(("host", "state"), [
    ("app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", "ok"),
    ("APP.CLUSTER-C1A2B3.ap-northeast-2.rds.amazonaws.com.", "ok"),
    ("app.cluster-ro-c1a2b3.ap-northeast-2.rds.amazonaws.com", "fail"),
    ("etl.cluster-custom-c1a2b3.ap-northeast-2.rds.amazonaws.com", "fail"),
    ("app-instance-1.c1a2b3.ap-northeast-2.rds.amazonaws.com", "fail"),
    ("127.0.0.1", "info"),
    ("localhost", "info"),
    ("10.0.3.17", "info"),
    ("db.internal.example.com", "warn"),
])
def test_endpoint_forms(host: str, state: str) -> None:
    checks = run(init_checks.endpoint, host)
    assert states(checks) == [(state, "endpoint")]
    if state == "fail":
        assert "cluster (writer) endpoint" in (checks.items[0].action or "")


# --------------------------------------------------------------------------- server


def mysql_facts(**fields: Any) -> ServerFacts:
    values: dict[str, Any] = {"engine": "aurora-mysql", "version": "8.0.39", "version_tuple": (8, 0, 39),
                              "aurora_version": "3.08.0", "binlog": "OFF", "log_bin_trust_function_creators": False,
                              "max_allowed_packet": 64 * 2**20, "lower_case_table_names": 0}
    values.update(fields)
    return ServerFacts(**values)


def pg_facts(**fields: Any) -> ServerFacts:
    values: dict[str, Any] = {"engine": "aurora-postgresql", "version": "16.4", "version_tuple": (16, 4),
                              "aurora_version": "16.4.2"}
    values.update(fields)
    return ServerFacts(**values)


def test_mysql_server_that_is_right() -> None:
    checks = run(init_checks.server, config("aurora-mysql"), mysql_facts(), options=CheckOptions())
    assert states(checks) == [("ok", "target server")]
    assert checks.items[0].detail == "MySQL 8.0.39 (Aurora 3.08.0)"


def test_mysql_before_8_0_23_fails() -> None:
    old = mysql_facts(version="8.0.22", version_tuple=(8, 0, 22), aurora_version=None)
    checks = run(init_checks.server, config("aurora-mysql", target={"platform": "rds"}), old, options=CheckOptions())
    assert states(checks) == [("fail", "target server")] and "(not Aurora)" in checks.items[0].detail


def test_the_platform_setting_must_match_the_server() -> None:
    rds = mysql_facts(aurora_version=None)
    assert ("warn", "platform") in states(run(init_checks.server, config("aurora-mysql"), rds, options=CheckOptions()))
    aurora = mysql_facts(aurora_version="3.08.0")
    wrong = config("aurora-mysql", target={"platform": "rds"})
    assert ("warn", "platform") in states(run(init_checks.server, wrong, aurora, options=CheckOptions()))
    assert ("warn", "platform") not in states(run(init_checks.server, config("aurora-mysql"), aurora,
                                                  options=CheckOptions()))
    # The remedy is the command that sets it, then init again with its options.
    from .runnable_checks import problems

    again = CheckOptions(rerun=("init", "--strict"))
    for cfg, facts, value in ((config("aurora-mysql"), rds, "rds"), (wrong, aurora, "aurora")):
        [item] = [i for i in run(init_checks.server, cfg, facts, options=again).items if i.label == "platform"]
        assert [c.text for c in item.commands] == [f"dfr config set target.platform={value}", "dfr init --strict"]
        assert problems(item.commands) == []


@pytest.mark.parametrize(("host", "state"), [
    ("app-fallback.c1a2b3.ap-northeast-2.rds.amazonaws.com", "ok"),          # RDS instance: the writer
    ("app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com", "ok"),           # Multi-AZ DB cluster
    ("app.cluster-ro-c1a2b3.ap-northeast-2.rds.amazonaws.com", "fail"),
])
def test_rds_endpoint_forms(host: str, state: str) -> None:
    checks = Checklist()
    init_checks.endpoint(host, checks, "rds")
    assert states(checks) == [(state, "endpoint")]


def test_print_setup_restores_rds_to_a_point_in_time() -> None:
    cfg = setup_config(target={"platform": "rds", "host": "app-fallback.c1a2b3.ap-northeast-2.rds.amazonaws.com",
                               "credentials": {"iam_auth": True, "username": "dfr_run"}},
                       policy={"triggers": "drop-and-restore"})
    script = setup_cmd.render(cfg, "clone", "prod.yaml")
    assert "restore-db-instance-to-point-in-time" in script and "--restore-type copy-on-write" not in script
    assert 'FALLBACK_INSTANCE="${FALLBACK_INSTANCE:-app-fallback}"' in script
    assert '--restore-time "$RESTORE_TIME"' in script
    assert "ParameterName=binlog_format,ParameterValue=ROW" in setup_cmd.render(cfg, "cli", "prod.yaml")
    by_sid = {s["Sid"]: s for s in setup_cmd.target_policy(cfg, setup_cmd.Names(cfg))["Statement"]}
    assert by_sid["TargetIamAuth"]["Resource"][0].endswith(":dbuser:<DbiResourceId>/dfr_run")


def test_mysql_binlog_statement_fails_row_warns() -> None:
    checks = run(init_checks.server, config("aurora-mysql"), mysql_facts(binlog="STATEMENT"), options=CheckOptions())
    assert ("fail", "binlog") in states(checks) and "READ COMMITTED" in text(checks)
    checks = run(init_checks.server, config("aurora-mysql"), mysql_facts(binlog="ROW"), options=CheckOptions())
    assert states(checks) == [("ok", "target server"), ("warn", "binlog")]
    assert texts(checks.items[1]) == [
        "dfr shell target --write -c \"CALL mysql.rds_set_configuration('binlog retention hours', 24)\""]


def test_server_check_alone_does_not_need_log_bin_trust_function_creators() -> None:
    """Only targets with triggers to re-create need it; init's trigger step checks that (integration)."""
    cfg = config("aurora-mysql")
    checks = run(init_checks.server, cfg, mysql_facts(binlog="ROW"), options=CheckOptions())
    assert ("fail", "binlog") not in states(checks)
    assert states(run(init_checks.server, cfg, mysql_facts(), options=CheckOptions())) == [("ok", "target server")]


def test_small_max_allowed_packet_warns() -> None:
    checks = run(init_checks.server, config("aurora-mysql"), mysql_facts(max_allowed_packet=16 * 2**20),
                 options=CheckOptions())
    assert ("warn", "max_allowed_packet") in states(checks) and "16 MiB" in text(checks)


def test_postgresql_before_15_fails_unless_rds_superuser_is_accepted() -> None:
    old = pg_facts(version="14.12", version_tuple=(14, 12))
    checks = run(init_checks.server, config(), old, options=CheckOptions())
    assert states(checks) == [("fail", "target server")]
    assert texts(checks.items[0]) == ["dfr init --accept-rds-superuser"]
    accepted = run(init_checks.server, config(), old, options=CheckOptions(allow_rds_superuser=True))
    assert states(accepted) == [("warn", "target server")]
    assert states(run(init_checks.server, config(), pg_facts(), options=CheckOptions())) == [("ok", "target server")]


def test_inactive_replication_slots_fail_unless_ignored() -> None:
    facts = pg_facts(inactive_slots=(("debezium", 3 * 2**30), ("old", None)))
    checks = run(init_checks.server, config(), facts, options=CheckOptions())
    slot = checks.items[1]
    assert (slot.state, slot.label) == ("fail", "replication slots")
    assert "debezium, old" in slot.detail and "3,072 MiB" in slot.detail
    assert texts(slot) == ['dfr shell target --write -c "SELECT pg_drop_replication_slot(\'debezium\')"',
                           'dfr shell target --write -c "SELECT pg_drop_replication_slot(\'old\')"']
    assert slot.action == "once the forward CDC is gone, drop them; to keep them, init takes --accept-inactive-slots"
    ignored = run(init_checks.server, config(), facts, options=CheckOptions(ignore_inactive_slots=True))
    assert ("warn", "replication slots") in states(ignored)


# --------------------------------------------------------------------------- account


def test_superuser_run_account_warns() -> None:
    assert states(run(init_checks.account, AccountFacts("dfr_run"))) == []
    assert states(run(init_checks.account, AccountFacts("postgres", superuser=True))) == [("warn", "account")]
    checks = run(init_checks.account, AccountFacts("admin", rds_superuser=True))
    assert "member of rds_superuser" in checks.items[0].detail
    assert texts(checks.items[0]) == ["dfr setup sql"]


def test_the_cluster_s_admin_user_as_the_run_account_is_a_note() -> None:
    """D26: the default setup runs as the cluster's admin user; PostgreSQL cannot tell rds_superuser
    members apart, so that is a note with --verbose, not a look (F45)."""
    checks = run(init_checks.account, AccountFacts("postgres", rds_superuser=True), admin_user=True)
    [item] = checks.items
    assert (item.state, item.verbose, item.commands) == ("info", True, ())
    assert item.detail.startswith("postgres is the cluster's admin user (a member of rds_superuser)")


def test_grant_for_session() -> None:
    assert init_checks.grant_for_session("aurora-postgresql", "dfr_run") == (
        "GRANT SET ON PARAMETER session_replication_role TO dfr_run;")
    assert init_checks.grant_for_session("aurora-postgresql", 'Odd"Name') == (
        'GRANT SET ON PARAMETER session_replication_role TO "Odd""Name";')
    assert init_checks.grant_for_session("aurora-mysql", "dfr_run") == ""


def test_iam_auth_hint() -> None:
    pg = config(target={"credentials": {"iam_auth": True, "username": "dfr_run"}})
    assert "GRANT rds_iam TO dfr_run;" in init_checks.iam_auth_hint("aurora-postgresql", pg.target.credentials)
    mysql = config("aurora-mysql", target={"credentials": {"iam_auth": True, "username": "dfr_run"}})
    assert "AWSAuthenticationPlugin" in init_checks.iam_auth_hint("aurora-mysql", mysql.target.credentials)
    assert init_checks.iam_auth_hint("aurora-postgresql", config().target.credentials) == ""
    # rds-db:connect names the target's resource id, which the clone's script writes into the
    # host's policy on the cut over day; the template has no DbResourceId (re-test C-03).
    for engine, cfg in (("aurora-postgresql", pg), ("aurora-mysql", mysql)):
        hint = init_checks.iam_auth_hint(engine, cfg.target.credentials)
        assert "resource id" in hint and "clone's script" in hint, hint
        assert "DbResourceId" not in hint and "cut-over-day" not in hint, hint


# --------------------------------------------------------------------------- mapping shape


def column(name: str, type_name: str = "bigint", charset: str | None = None) -> ColumnMapping:
    info = ColumnInfo(name=name, ordinal=1, type=type_name, full_type=type_name, nullable=False, charset=charset)
    return ColumnMapping(info, name, "int8", Conversion("exact", True), is_pk=name == "id")


def mapping(source: str, target: str, *columns: ColumnMapping) -> TableMapping:
    schema, table = target.split(".", 1)
    return TableMapping(source, target, Classification.OK, target_schema=schema, target_table=table,
                        columns=columns or (column("id"),), pk=("id",))


def mapping_set(*tables: TableMapping, engine: str = "aurora-postgresql") -> MappingSet:
    return MappingSet(engine, {t.source_key: t for t in tables}, NOW, NOW, NOW)


def test_postgresql_mapping_across_databases_fails() -> None:
    cfg = config(target={"database": "appdb"}, mapping={"table_overrides": {"app.orders": "otherdb.app.orders"}})
    checks = run(init_checks.mapping_shape, cfg, mapping_set(mapping("app.orders", "app.orders")),
                 lower_case_table_names=None, estimated=None)
    assert states(checks) == [("fail", "target database")]
    assert "outside database appdb: otherdb.app.orders" in checks.items[0].detail
    assert "one replicator per PostgreSQL database" in (checks.items[0].action or "")


def test_target_name_longer_than_the_watermark_key_fails() -> None:
    long_name = "t" * 130
    checks = run(init_checks.mapping_shape, config(), mapping_set(mapping("app.x", f"app.{long_name}")),
                 lower_case_table_names=None, estimated=None)
    assert states(checks) == [("fail", "identifiers")] and "128 characters" in checks.items[0].detail


def test_mysql_text_columns_that_are_not_utf8mb4_warn() -> None:
    table = mapping("app.users", "app.users", column("id"), column("name", "varchar", "latin1"),
                    column("bio", "text", "utf8mb4"), column("raw", "blob"))
    checks = run(init_checks.mapping_shape, config("aurora-mysql"), mapping_set(table, engine="aurora-mysql"),
                 lower_case_table_names=0, estimated=None)
    assert states(checks) == [("warn", "character set")]
    assert "1 text column is not utf8mb4" in checks.items[0].detail and "app.users.name (latin1)" in checks.items[0].detail


def test_mysql_lower_case_table_names_with_upper_case_dsql_names_warns() -> None:
    tables = mapping_set(mapping("app.Orders", "app.orders"), mapping("app.users", "app.users"), engine="aurora-mysql")
    checks = run(init_checks.mapping_shape, config("aurora-mysql"), tables, lower_case_table_names=1, estimated=None)
    assert states(checks) == [("warn", "identifiers")] and "app.Orders" in checks.items[0].detail
    assert "app.users" not in checks.items[0].detail
    # The look names the tables; no command (re-test P-20): dfr status --tables cannot answer before init.
    assert checks.items[0].action is None and checks.items[0].commands == ()
    assert states(run(init_checks.mapping_shape, config("aurora-mysql"), tables, lower_case_table_names=0,
                      estimated=None)) == []


def test_watermark_estimate() -> None:
    checks = run(init_checks.mapping_shape, config(), mapping_set(mapping("app.a", "app.a")),
                 lower_case_table_names=None, estimated=10_000_000)
    assert states(checks) == [("info", "watermarks")]
    assert "about 10,000,000 rows (1.1 GiB)" in checks.items[0].detail
    one = run(init_checks.mapping_shape, config(), mapping_set(mapping("app.a", "app.a")),
              lower_case_table_names=None, estimated=1)
    assert one.items[0].detail.startswith("about 1 row (")        # output.count (C3)


def test_the_watermark_estimate_is_in_two_digits_and_says_once_once() -> None:
    """The hands-on re-test, P-12 (4): ``about 2,496 rows (292.5 KiB) once every row has changed
    once: one per replicated row``. An estimate in two significant digits, "once" once."""
    checks = run(init_checks.mapping_shape, config(), mapping_set(mapping("app.a", "app.a")),
                 lower_case_table_names=None, estimated=2_496)
    assert checks.items[0].detail == "about 2,500 rows (290 KiB) once every row has changed"
    assert [init_checks._two_digits(v) for v in (1, 9.96, 99.5, 1.14, 292.5, 2_496, 10_000_000)] == [
        "1", "10", "100", "1.1", "290", "2,500", "10,000,000"]
    assert init_checks._bytes(120) == "120 B" and init_checks._bytes(2_496 * 120) == "290 KiB"
    # Under 1,000 of its unit once rounded, never "1,000 KiB" a step below 1 MiB (the review's F10).
    assert [init_checks._bytes(n) for n in (999, 1_032_000, 1_048_560, 2**20, 1_200_000_000)] == [
        "0.98 KiB", "0.98 MiB", "1 MiB", "1 MiB", "1.1 GiB"]


# --------------------------------------------------------------------------- triggers


def test_without_definer() -> None:
    body = " TRIGGER `t` BEFORE INSERT ON `orders` FOR EACH ROW SET NEW.x = 1"
    for definer in ("`app`@`%`", "'app'@'10.0.%'", "app@localhost", "`we``ird`@`%`"):
        statement = f"CREATE DEFINER={definer}{body}"
        assert triggers.without_definer(statement) == "CREATE" + body
        saved = triggers.SavedTrigger("s.t", "s.orders", statement, "", NOW, None)
        assert saved.definer == definer
    assert triggers.without_definer("CREATE" + body) == "CREATE" + body


def trigger_on(definition: str, name: str = "t1", enabled: str = "origin") -> CatalogSnapshot:
    table = TableInfo("app", "orders", (ColumnInfo("id", 1, "bigint", "bigint", False),), ("id",),
                      triggers=(TriggerInfo(name, "BEFORE", ("INSERT",), enabled, definition, "app@%"),))
    return CatalogSnapshot("target", "aurora-mysql", {table.key: table}, NOW)


def test_mapped_skips_disabled_and_unreplicated_tables() -> None:
    target = trigger_on("SET NEW.x = 1", enabled="disabled")
    assert triggers.mapped(mapping_set(mapping("app.orders", "app.orders")), target) == []
    excluded = TableMapping("app.orders", "app.orders", Classification.EXCLUDED)
    assert triggers.mapped(mapping_set(excluded), trigger_on("SET NEW.x = 1")) == []


def test_run_refuses_mysql_triggers_created_after_init() -> None:
    mappings = mapping_set(mapping("app.orders", "app.orders"), engine="aurora-mysql")
    with pytest.raises(triggers.TriggerGuardError) as caught:
        triggers.check_run("aurora-mysql", mappings, trigger_on("SET NEW.x = 1"))
    assert "app.t1" in caught.value.what and "init saves and drops them" in (caught.value.action or "")
    assert [c.text for c in caught.value.commands] == ["dfr init", "dfr start"]


def test_run_accepts_postgresql_triggers_and_no_triggers() -> None:
    mappings = mapping_set(mapping("app.orders", "app.orders"), engine="aurora-mysql")
    triggers.check_run("aurora-postgresql", mappings, trigger_on("EXECUTE FUNCTION f()"))
    triggers.check_run("aurora-mysql", mappings, CatalogSnapshot("target", "aurora-mysql", {}, NOW))


# --------------------------------------------------------------------------- fractional seconds


def _events(engine: str, *, key_precision: int = 6, tables: int = 1) -> tuple[MappingSet, CatalogSnapshot]:
    """DSQL timestamps (6 digits) into target columns declared without them: MySQL DATETIME keeps 0."""
    from dsql_fallback_replicator.config.model import MappingConfig
    from dsql_fallback_replicator.mapping.derive import derive_mappings

    from .catalog_builders import col, snapshot, table

    mysql = engine == "aurora-mysql"
    kind, short = ("datetime", "datetime") if mysql else ("timestamp", "timestamp(0) without time zone")
    keyed = f"{kind}(6)" if mysql and key_precision == 6 else (kind if mysql else
                                                               f"timestamp({key_precision}) without time zone")
    dsql = snapshot("dsql", "aurora-dsql", *[
        table(f"app.events{i}", [col("at", "timestamp", nullable=False, datetime_precision=6),
                                 col("created_at", "timestamptz", datetime_precision=6),
                                 col("paid_at", "timestamp", datetime_precision=6)], ("at",)) for i in range(tables)])
    target = snapshot("target", engine, *[
        table(f"app.events{i}", [col("at", kind, full_type=keyed, nullable=False, datetime_precision=key_precision,
                                     cast_type="timestamp without time zone"),
                                 col("created_at", kind if mysql else "timestamptz",
                                     full_type=short if mysql else "timestamp(0) with time zone",
                                     datetime_precision=0, cast_type="timestamp with time zone"),
                                 col("paid_at", kind, full_type=f"{kind}(6)" if mysql else
                                     "timestamp without time zone", datetime_precision=6,
                                     cast_type="timestamp without time zone")], ("at",)) for i in range(tables)])
    return derive_mappings(dsql, target, MappingConfig(), engine), dsql


@pytest.mark.parametrize("engine", ["aurora-mysql", "aurora-postgresql"])
def test_columns_with_fewer_fractional_digits_are_one_warning(engine: str) -> None:
    """DSQL now() fills 6 digits and a MySQL DATETIME keeps 0: with fractional_seconds: fail almost
    every change is dead-lettered and run stops at the threshold. init said so only as a dim line
    for the first five tables; now it is one warning naming the fix."""
    mappings, dsql = _events(engine, tables=7)
    checks = run(init_checks.fractional_seconds, config(engine), mappings, dsql.tables)
    [warning] = checks.items
    assert (warning.state, warning.label) == ("warn", "timestamps")
    first, names, consequence = warning.detail.splitlines()
    assert first == "7 columns keep fewer fractional second digits than DSQL, whose now() fills 6:"
    assert names.startswith("app.events0.created_at (") and names.endswith(" and 2 more")
    assert "paid_at" not in names                               # declared with 6 digits
    assert consequence == "a change with more digits is dead-lettered"
    assert warning.action == ("store them rounded, as the database itself would (policy.fractional_seconds: round), "
                              "then check again")
    assert texts(warning) == ["dfr config set policy.fractional_seconds=round", "dfr init"]


def test_the_fractional_warning_tells_lossy_null_users_it_no_longer_covers_them() -> None:
    """Earlier versions wrote NULL for these under lossy: null; after the upgrade such changes are
    dead-lettered, and the generic warning did not say why."""
    mappings, dsql = _events("aurora-mysql")
    [warning] = run(init_checks.fractional_seconds, config("aurora-mysql", policy={"lossy": "null"}), mappings,
                    dsql.tables).items
    assert warning.detail.splitlines()[-1] == "policy.lossy: null does not cover them (earlier versions wrote NULL)"
    pg_mappings, pg_dsql = _events("aurora-postgresql")       # PostgreSQL targets never applied policy.lossy
    [warning] = run(init_checks.fractional_seconds, config("aurora-postgresql", policy={"lossy": "null"}),
                    pg_mappings, pg_dsql.tables).items
    assert "policy.lossy" not in warning.detail


def test_no_fractional_warning_where_the_policy_rounds() -> None:
    mappings, dsql = _events("aurora-mysql")
    assert run(init_checks.fractional_seconds, config("aurora-mysql", policy={"fractional_seconds": "round"}),
               mappings, dsql.tables).items == []
    # aurora-mysql lossy: clamp stores the rounded value too; PostgreSQL targets ignore policy.lossy.
    assert run(init_checks.fractional_seconds, config("aurora-mysql", policy={"lossy": "clamp"}),
               mappings, dsql.tables).items == []
    pg_mappings, pg_dsql = _events("aurora-postgresql")
    assert len(run(init_checks.fractional_seconds, config("aurora-postgresql", policy={"lossy": "clamp"}),
                   pg_mappings, pg_dsql.tables).items) == 1


@pytest.mark.parametrize("engine", ["aurora-mysql", "aurora-postgresql"])
def test_a_key_with_fewer_fractional_digits_is_warned_whatever_the_policy(engine: str) -> None:
    mappings, dsql = _events(engine, key_precision=0)
    checks = run(init_checks.fractional_seconds, config(engine, policy={"fractional_seconds": "round"}),
                 mappings, dsql.tables)
    [key] = checks.items
    assert key.state == "warn" and key.detail.splitlines()[0] == (
        "1 key column keeps fewer fractional second digits than DSQL:")
    assert key.detail.splitlines()[1].startswith("app.events0.at (")
    assert "whatever the policy" in key.detail and key.action == "declare them with 6 fractional digits, for example " + (
        "DATETIME(6)" if engine == "aurora-mysql" else "timestamp without a precision")


@pytest.mark.parametrize("engine, kind, example", [("aurora-mysql", "time", "TIME(6)"),
                                                   ("aurora-postgresql", "timestamptz", "timestamptz without a precision")])
def test_the_key_warning_names_the_key_columns_own_type(engine: str, kind: str, example: str) -> None:
    """A TIME key was told to become DATETIME(6), a timestamptz key a timestamp."""
    from dsql_fallback_replicator.config.model import MappingConfig
    from dsql_fallback_replicator.mapping.derive import derive_mappings

    from .catalog_builders import col, snapshot, table

    source = "time" if kind == "time" else "timestamptz"
    dsql = snapshot("dsql", "aurora-dsql", table("app.slots", [col("at", source, nullable=False,
                                                                   datetime_precision=6)], ("at",)))
    full = "time" if engine == "aurora-mysql" else "timestamp(0) with time zone"
    target = snapshot("target", engine, table("app.slots", [col("at", kind, full_type=full, nullable=False,
                                                                datetime_precision=0)], ("at",)))
    mappings = derive_mappings(dsql, target, MappingConfig(), engine)
    [key] = run(init_checks.fractional_seconds, config(engine), mappings, dsql.tables).items
    assert key.action == f"declare them with 6 fractional digits, for example {example}"


class _Reached(Exception):
    """init's mapping step got past the mapping items (to the shape checks)."""


def _mapping_step(monkeypatch: pytest.MonkeyPatch, cfg: ReplicatorConfig, mappings: MappingSet,
                  dsql: CatalogSnapshot, options: Any = None, *, recorded: tuple[str, ...] = (),
                  stored: Optional[dict[str, Any]] = None, consumed: bool = False,
                  running: bool = False) -> tuple[Checklist, bool]:
    """init's mapping step on ``mappings``, up to storing the catalogs: its items, and whether it
    went on past the mapping (False: it stopped there with a failed item). ``recorded``: the
    tables an earlier init excluded; ``stored`` gets what this one writes to status_cache;
    ``running``: run holds the lease."""
    from types import SimpleNamespace

    from dsql_fallback_replicator.cli import init_cmd

    def stop(*args: Any) -> None:
        raise _Reached()

    monkeypatch.setattr(init_cmd.init_checks, "mapping_shape", lambda *args: None)
    monkeypatch.setattr(init_cmd, "save_catalog", stop)       # the rest of the step is not needed
    monkeypatch.setattr(init_cmd, "derive_mappings", lambda *a, **k: mappings)
    monkeypatch.setattr(init_cmd, "init_exclusions", lambda db: recorded)
    monkeypatch.setattr(init_cmd, "put_status",
                        lambda db, key, value: (stored if stored is not None else {}).update({key: json.loads(value)}))
    for name, value in (("load_catalog", lambda db, side: None), ("collect_target_catalog", lambda db, s: dsql)):
        monkeypatch.setattr(init_cmd, name, value)
    monkeypatch.setattr(init_cmd, "estimated_rows", lambda db, tables: None)
    # Without storing (infeasible tables block): the checks that connect again still run on the rest.
    for name in ("_check_run_privileges", "_check_triggers"):
        monkeypatch.setattr(init_cmd, name, lambda *args, _name=name, **kwargs: checks.add("ok", _name, "reached"))
    db = SimpleNamespace(rollback=lambda: None)
    checks = Checklist()
    options = options or init_cmd.InitOptions()
    try:
        init_cmd._check_mapping(cfg, None, db, None, dsql, None, checks,  # type: ignore[arg-type]
                                options, options.check_options(started=consumed),
                                SimpleNamespace(lower_case_table_names=None),  # type: ignore[arg-type]
                                init_cmd._Pending(), first=not consumed, running=running)
    except _Reached:
        return checks, True
    return checks, False


def test_init_reports_the_fractional_warning_with_the_mapping(monkeypatch: pytest.MonkeyPatch) -> None:
    """Wired into init's mapping step, after the per-table lines, which leave the fewer-digits
    note out: on a DATETIME(0) schema it was the same problem twice, for five tables only."""
    from dsql_fallback_replicator.cli import init_cmd

    mappings, dsql = _events("aurora-mysql", tables=2, key_precision=0)     # the note is the first warning
    seen: list[Any] = []
    real = init_cmd.init_checks.fractional_seconds
    monkeypatch.setattr(init_cmd.init_checks, "fractional_seconds",
                        lambda cfg, mappings, tables, checks, *rest: (seen.append(tables),
                                                                      real(cfg, mappings, tables, checks, *rest)))
    checks, went_on = _mapping_step(monkeypatch, config("aurora-mysql"), mappings, dsql)
    assert went_on and seen == [dsql.tables]
    assert ("warn", "timestamps") in states(checks)
    assert not any("fractional digits" in c.detail for c in checks.items if c.label == "mapping")
    assert all("fractional digits" in m.warnings[0] for m in mappings.tables.values())
    assert [c.state for c in checks.items if c.label == "mapping"].count("info") == 2     # their other warnings


# --------------------------------------------------------------------------- PostgreSQL _dfr_meta grants


class _MetaDb:
    """The admin connection init holds: records statements. ``held``: the replicator's account
    already has everything on _dfr_meta; ``fail`` makes GRANTs raise; ``granted``: committed GRANTs
    give it everything (False: an admin that does not own _dfr_meta, whose GRANTs only warn)."""

    def __init__(self, *, mysql: bool = False, admin: str = "dfr_admin", fail: bool = False,
                 granted: bool = True, held: bool = False) -> None:
        from types import SimpleNamespace

        self.dialect = SimpleNamespace(is_mysql=mysql)
        self.admin, self.fail, self.granted, self.held = admin, fail, granted, held
        self.sql: list[str] = []
        self.commits = 0

    def fetchone(self, sql: str, params: Any = None) -> Any:
        if "current_user" in sql:
            return (self.admin, False, False)
        if "nspowner" in sql:
            return ("meta_owner",)
        if "has_schema_privilege" in sql:
            assert params[1] == "_dfr_meta"
            return (self.held,)
        return None

    def execute(self, sql: str, params: Any = None) -> int:
        import psycopg

        if self.fail and sql.startswith("GRANT"):
            raise psycopg.errors.InsufficientPrivilege("permission denied for table dlq")
        self.sql.append(sql)
        return 0

    def commit(self) -> None:
        self.commits += 1
        self.held = self.held or self.granted

    def rollback(self) -> None:
        pass


META_GRANTS = [
    "GRANT USAGE ON SCHEMA _dfr_meta TO dfr_run",
    "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA _dfr_meta TO dfr_run",
    "GRANT USAGE ON ALL SEQUENCES IN SCHEMA _dfr_meta TO dfr_run",
    "ALTER DEFAULT PRIVILEGES IN SCHEMA _dfr_meta GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO dfr_run",
    "ALTER DEFAULT PRIVILEGES IN SCHEMA _dfr_meta GRANT USAGE ON SEQUENCES TO dfr_run",
]


def test_init_grants_the_run_account_dml_on_dfr_meta_itself() -> None:
    """_dfr_meta does not exist before the first init, so a GRANT step after it made the first
    PostgreSQL init fail by design. init, as the admin that created it, grants it every time."""
    from dsql_fallback_replicator.cli import init_cmd

    db = _MetaDb()
    checks = Checklist()
    assert init_cmd._grant_meta(db, "dfr_run", checks)  # type: ignore[arg-type]
    assert db.sql == META_GRANTS and db.commits == 1
    assert [(c.state, c.label, c.detail) for c in checks.items] == [
        ("ok", "account", "dfr_run granted DML on _dfr_meta")]
    quoted = _MetaDb()
    init_cmd._grant_meta(quoted, "Run-User", Checklist())  # type: ignore[arg-type]
    assert quoted.sql[0] == 'GRANT USAGE ON SCHEMA _dfr_meta TO "Run-User"'


def test_meta_grants_only_when_something_is_missing() -> None:
    """A later init whose account for the replicator has it all grants nothing: an admin that cannot
    grant (it does not own _dfr_meta) must not fail it, and the GRANTs would rewrite the catalog
    rows of the hot _dfr_meta tables on every init. The privilege probe reports the account then."""
    from dsql_fallback_replicator.cli import init_cmd

    for db in (_MetaDb(held=True), _MetaDb(held=True, fail=True)):
        checks = Checklist()
        assert init_cmd._grant_meta(db, "dfr_run", checks)  # type: ignore[arg-type]
        assert db.sql == [] and db.commits == 0 and checks.items == []


@pytest.mark.parametrize("db, user", [(_MetaDb(mysql=True), "dfr_run@%"), (_MetaDb(admin="dfr_run"), "dfr_run"),
                                      (_MetaDb(), None)])
def test_no_meta_grants_on_mysql_for_one_account_or_without_a_run_connection(db: _MetaDb, user: Any) -> None:
    from dsql_fallback_replicator.cli import init_cmd

    checks = Checklist()
    assert init_cmd._grant_meta(db, user, checks)  # type: ignore[arg-type]
    assert db.sql == [] and checks.items == []


def test_failed_meta_grants_print_the_statements_for_the_owner() -> None:
    from dsql_fallback_replicator.cli import init_cmd

    checks = Checklist()
    assert not init_cmd._grant_meta(_MetaDb(fail=True), "dfr_run", checks)  # type: ignore[arg-type]
    [item] = checks.items
    assert (item.state, item.label) == ("fail", "account")
    assert item.detail == "cannot grant dfr_run DML on _dfr_meta: permission denied for table dlq"
    # In the note, which the default screen shows whole (detail lines need --verbose), as one
    # account runs them; then init again, as a command of its own.
    assert item.action == "as meta_owner run " + " ".join(f"{s};" for s in META_GRANTS) + "; then check again"
    assert texts(item) == ["dfr init"]
    # An admin that does not own _dfr_meta: GRANT only warns, and the replicator's account still
    # lacks some of it. What it holds afterwards decides, not the GRANT's result: no false
    # "granted".
    checks = Checklist()
    assert not init_cmd._grant_meta(_MetaDb(granted=False), "dfr_run", checks)  # type: ignore[arg-type]
    [item] = checks.items
    assert item.state == "fail" and item.detail == (
        "cannot grant dfr_run DML on _dfr_meta: dfr_admin does not own _dfr_meta, so its GRANTs did not grant it all")
    assert (item.action or "").startswith("as meta_owner run GRANT USAGE ON SCHEMA _dfr_meta TO dfr_run;")


def test_missing_meta_privileges_after_the_grants_come_with_the_statements(monkeypatch: pytest.MonkeyPatch) -> None:
    """GRANT by an admin that does not own _dfr_meta only warns: the probe then finds the
    privileges missing and prints what the owner must run."""
    from types import SimpleNamespace

    from dsql_fallback_replicator.cli import init_cmd
    from dsql_fallback_replicator.target.server import MissingPrivilege

    missing = [MissingPrivilege("_dfr_meta", "checkpoint", ("SELECT", "INSERT", "UPDATE", "DELETE"))]
    monkeypatch.setattr(init_cmd, "meta_tables", lambda db: [("_dfr_meta", "checkpoint", "shard_id")])
    monkeypatch.setattr(init_cmd, "missing_privileges", lambda db, tables: missing)
    run_db = SimpleNamespace(close=lambda: None)
    monkeypatch.setattr(init_cmd, "read_account", lambda db: AccountFacts("dfr_run" if db is run_db else "dfr_admin"))
    services = SimpleNamespace(open_target=lambda cfg: run_db)
    mappings = SimpleNamespace(tables={})

    def probe(shown: bool) -> Any:
        checks = Checklist()
        init_cmd._check_run_privileges(config(), services, _MetaDb(), mappings, checks,  # type: ignore[arg-type]
                                       init_cmd._Pending(meta_grants_shown=shown))
        [item] = checks.items
        return item

    item = probe(False)
    assert item.state == "fail" and item.action is not None and item.action.startswith("as meta_owner run ")
    assert f"{META_GRANTS[0]};" in item.action and item.action.endswith("; then check again")
    assert texts(item) == ["dfr init"]
    shown = probe(True)                     # the failed GRANT item already printed them
    assert "meta_owner" not in (shown.action or "")
    assert shown.action == "run the _dfr_meta statements above; then check again"
    missing.append(MissingPrivilege("app", "orders", ("DELETE",)))
    rest = probe(False)
    assert (rest.action or "").endswith("; grant the rest (these are the statements), then check again")
    assert texts(rest) == ["dfr setup sql", "dfr init"]


def test_the_run_account_s_line_in_each_phase_says_one_thing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Re-test Q-50: the check phase's line names the replicated tables only (the sentence that
    trailed off, ``; _dfr_meta once init has prepared it``, is gone); the apply phase says _dfr_meta
    on a line of its own; a target already prepared says both at once."""
    from types import SimpleNamespace

    from dsql_fallback_replicator.cli import init_cmd

    monkeypatch.setattr(init_cmd, "meta_tables", lambda db: [("_dfr_meta", "checkpoint", "shard_id")])
    monkeypatch.setattr(init_cmd, "missing_privileges", lambda db, tables: [])
    monkeypatch.setattr(init_cmd, "read_account", lambda db: AccountFacts("dfr_run"))
    services = SimpleNamespace(open_target=lambda cfg: SimpleNamespace(close=lambda: None))
    mappings = SimpleNamespace(tables={name: SimpleNamespace(replicable=True, pk=("id",), target_schema="app",
                                                             target_table=name) for name in ("orders", "users")})

    def said(part: str) -> str:
        checks = Checklist()
        init_cmd._check_run_privileges(config(), services, _MetaDb(), mappings, checks,  # type: ignore[arg-type]
                                       init_cmd._Pending(), part=part)  # type: ignore[arg-type]
        [item] = checks.items
        assert (item.state, item.label, item.action, item.commands) == ("ok", "account", None, ())
        return item.detail

    assert said("tables") == "dfr_run can read and write 2 replicated tables"
    assert said("meta") == "dfr_run can read and write _dfr_meta"
    assert said("all") == "dfr_run can read and write _dfr_meta and 2 replicated tables"


# --------------------------------------------------------------------------- infeasible tables


def test_no_dsql_table_on_the_target_points_at_the_database_not_allow_infeasible() -> None:
    """A wrong target.database connects fine (postgres exists everywhere) and shows only as every
    table missing; --exclude-unsupported-tables would then replicate nothing."""
    from dsql_fallback_replicator.cli import init_cmd

    def missing(key: str) -> TableMapping:
        return TableMapping(key, key, Classification.INFEASIBLE, reasons=(f"target table {key} does not exist",))

    nothing = mapping_set(missing("app.orders"), missing("app.users"))
    opts = CheckOptions(rerun=("init", "--confirm-migration-complete"))
    note, commands = init_cmd._infeasible_remedy(config("aurora-postgresql", target={"database": "postgres"}),
                                                 nothing, opts)
    assert note == ("None of the DSQL tables is on the target: check that target.database (now postgres) is the "
                    "database that holds the tables and that target.host is the clone's writer endpoint, then "
                    "check again")
    assert [c.text for c in commands] == ["dfr config target.database", "dfr config target.host",
                                          "dfr init --confirm-migration-complete"]
    note, commands = init_cmd._infeasible_remedy(config("aurora-mysql"), nothing, opts)
    assert note.startswith("None of the DSQL tables is on the target: check that target.host is the clone's writer "
                           "endpoint")
    assert not any("--exclude-unsupported-tables" in c.text for c in commands)
    some = mapping_set(missing("app.orders"), mapping("app.users", "app.users"))
    note, commands = init_cmd._infeasible_remedy(config(), some, opts)
    # The words and the one rerun command (re-test P-20): dfr status --tables cannot answer before
    # init; the reasons are the item's --verbose lines, which the words name (start has no More:).
    assert note == ("fix the target tables (--verbose says why), add them to mapping.exclude_tables, or leave "
                    "them out at init")
    assert [c.text for c in commands] == ["dfr init --confirm-migration-complete --exclude-unsupported-tables"]


@pytest.mark.parametrize("allow", ["option", "config"])
def test_no_dsql_table_on_the_target_fails_even_where_infeasible_tables_are_excluded(
        monkeypatch: pytest.MonkeyPatch, allow: str) -> None:
    """--exclude-unsupported-tables or on_infeasible: exclude-table excluded every table: init passed and run
    replicated nothing, and the hint about target.database never showed."""
    from dsql_fallback_replicator.cli import init_cmd

    from .catalog_builders import snapshot

    def missing(key: str) -> TableMapping:
        return TableMapping(key, key, Classification.INFEASIBLE, reasons=(f"target table {key} does not exist",))

    cfg = config("aurora-postgresql", **({"mapping": {"on_infeasible": "exclude-table"}} if allow == "config" else {}))
    options = init_cmd.InitOptions(allow_infeasible=allow == "option")
    dsql = snapshot("dsql", "aurora-dsql")
    checks, went_on = _mapping_step(monkeypatch, cfg, mapping_set(missing("app.orders"), missing("app.users")), dsql,
                                    options)
    assert not went_on
    [item] = checks.items
    assert item.state == "fail" and item.action is not None and "target.database (now postgres)" in item.action
    # Some tables on the target: the others are excluded, as asked.
    some = mapping_set(missing("app.orders"), mapping("app.users", "app.users"))
    checks, went_on = _mapping_step(monkeypatch, cfg, some, dsql, options)
    # The summary is a pass: tables left out on purpose are facts (H28); excluded at init, a look.
    assert went_on and states(checks)[0] == ("ok", "mapping")
    assert (("warn", "mapping") in states(checks)) is (allow == "option")


@pytest.mark.parametrize("named", [["Ecommerce"], ["ecommerce", "billng"]])
def test_init_fails_a_schema_in_include_schemas_that_dsql_does_not_have(monkeypatch: pytest.MonkeyPatch,
                                                                         named: list[str]) -> None:
    """Re-test P-21: a misspelt schema (the match is case-sensitive) left out every table of the right
    one with a warning under a ✓ mapping summary; init and start went on and run replicated none of
    them, which a rollback would lose. A fail now, also for one name of several, and no summary."""
    from .catalog_builders import snapshot, table

    from dsql_fallback_replicator.target.catalog import ColumnInfo

    key = [ColumnInfo("id", 1, "bigint", "bigint", False)]
    dsql = snapshot("dsql", "aurora-dsql", table("ecommerce.orders", key, ("id",)),
                    table("billing.invoices", key, ("id",)), table("dfr._dfr_canary", key, ("id",)))
    cfg = config(mapping={"include_schemas": named})
    checks, went_on = _mapping_step(monkeypatch, cfg, mapping_set(mapping("ecommerce.orders", "ecommerce.orders")),
                                    dsql)
    assert not went_on
    [item] = checks.items                                       # no ✓ mapping under the ✗
    wrong = [n for n in named if n not in ("ecommerce", "billing")]
    assert item.state == "fail" and item.label == "mapping"
    # The first line is the screen's one-line row (conventions §2); why, a further line (the record's).
    assert item.detail == (f"1 schema of mapping.include_schemas is not in DSQL: {wrong[0]}\n"
                           "the replicator does not see it in DSQL: a misspelt name, or no table the DSQL role "
                           "can read")
    assert len(f"  ✗ mapping: {item.detail.splitlines()[0]}") <= 76
    # A schema the DSQL role cannot read is not seen either, and the canary's own is not named (the
    # review of re-test batch 1, S4 and UX-5).
    assert item.action == "fix mapping.include_schemas, or let the DSQL role read its tables (it sees: billing, ecommerce)"
    exact = config(mapping={"include_schemas": ["ecommerce", "billing"]})
    checks, went_on = _mapping_step(monkeypatch, exact, mapping_set(mapping("ecommerce.orders", "ecommerce.orders")),
                                    dsql)
    assert went_on and states(checks) == [("ok", "mapping")]


def test_a_table_with_several_notes_says_how_many(monkeypatch: pytest.MonkeyPatch) -> None:
    """The hands-on re-test, P-10 (8): ``· mapping  ecommerce.orders: column id: …`` showed the first
    of five notes as if it were the only one. The count goes with the table's name; one note has
    none."""
    from dataclasses import replace

    from .catalog_builders import snapshot, table

    from dsql_fallback_replicator.target.catalog import ColumnInfo

    key = [ColumnInfo("id", 1, "bigint", "bigint", False)]
    dsql = snapshot("dsql", "aurora-dsql", table("app.orders", key, ("id",)), table("app.users", key, ("id",)))
    # A note two columns share is one, as dfr status --tables --verbose shows it (the review's F9).
    noted = mapping_set(replace(mapping("app.orders", "app.orders"), classification=Classification.OK_WITH_WARNINGS,
                                warnings=("column id: first note", "column note: second note",
                                          "column memo: second note")),
                        replace(mapping("app.users", "app.users"), classification=Classification.OK_WITH_WARNINGS,
                                warnings=("column id: its only note", "column nick: its only note")))
    checks, went_on = _mapping_step(monkeypatch, config(), noted, dsql)
    assert went_on
    assert [c.detail for c in checks.items if c.label == "mapping" and c.state == "info"] == [
        "app.orders (2 warnings): column id: first note", "app.users: columns id, nick: its only note"]


def test_the_first_five_tables_with_warnings_and_a_count_with_no_command(monkeypatch: pytest.MonkeyPatch) -> None:
    """Re-test P-20: the count line pointed at dfr status --tables, which cannot answer before init
    (it needs _dfr_meta). Five tables are shown, the rest counted, with no note and no command."""
    from dataclasses import replace

    from .catalog_builders import snapshot, table

    from dsql_fallback_replicator.target.catalog import ColumnInfo

    key = [ColumnInfo("id", 1, "bigint", "bigint", False)]
    names = [f"app.t{i}" for i in range(7)]
    dsql = snapshot("dsql", "aurora-dsql", *(table(name, key, ("id",)) for name in names))
    noted = mapping_set(*(replace(mapping(name, name), classification=Classification.OK_WITH_WARNINGS,
                                  warnings=("column id: a note",)) for name in names))
    checks, went_on = _mapping_step(monkeypatch, config(), noted, dsql)
    assert went_on
    items = [c for c in checks.items if c.label == "mapping" and c.state == "info"]
    assert [c.detail for c in items] == [*(f"{name}: column id: a note" for name in names[:5]),
                                         "… 2 more tables with warnings"]
    assert items[-1].verbose and items[-1].action is None and items[-1].commands == ()
    said = "\n".join(f"{c.detail}\n{c.action or ''}" for c in checks.items)
    assert "they are listed" not in said and "status --tables" not in said
    assert not any("status" in command.text for c in checks.items for command in c.commands)


def test_init_warns_about_exclusions_that_match_no_dsql_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """A misspelt name in mapping.exclude_tables excluded nothing and said nothing: the table was
    replicated, or failed as infeasible with advice to exclude it, which the operator had done."""
    from .catalog_builders import snapshot, table

    from dsql_fallback_replicator.target.catalog import ColumnInfo

    orders = table("app.orders", [ColumnInfo("id", 1, "bigint", "bigint", False)], ("id",))
    dsql = snapshot("dsql", "aurora-dsql", orders)
    cfg = config(mapping={"exclude_tables": ["app.ordrs"], "exclude_columns": {"app.orders": ["note"]}})
    checks, went_on = _mapping_step(monkeypatch, cfg, mapping_set(mapping("app.orders", "app.orders")), dsql)
    assert went_on
    [item] = [i for i in checks.items if "exclude_tables" in i.detail]
    assert item.state == "warn" and item.detail.endswith("does not see in DSQL: app.ordrs")
    assert item.action is not None and "excludes nothing" in item.action
    exact = config(mapping={"exclude_tables": ["app.orders"]})
    checks, _ = _mapping_step(monkeypatch, exact, mapping_set(mapping("app.orders", "app.orders")), dsql)
    assert not [i for i in checks.items if "exclude_tables" in i.detail]


@pytest.mark.parametrize("key", ["app_demo.*", "app.order?", "*.orders"])
def test_an_exclusion_pattern_gets_a_warning_not_a_refused_configuration(monkeypatch: pytest.MonkeyPatch,
                                                                         key: str) -> None:
    """A pattern was read as a table named "*": it excluded nothing. Refusing it when the file is
    read would stop every command (run exits 2 and is not restarted, rollback cannot start) on a
    host that worked before: init says it instead."""
    from .catalog_builders import snapshot, table

    from dsql_fallback_replicator.target.catalog import ColumnInfo

    dsql = snapshot("dsql", "aurora-dsql", table("app.orders", [ColumnInfo("id", 1, "bigint", "bigint", False)], ("id",)))
    cfg = config(mapping={"exclude_tables": [key]})
    checks, went_on = _mapping_step(monkeypatch, cfg, mapping_set(mapping("app.orders", "app.orders")), dsql)
    [item] = [i for i in checks.items if "exclude_tables" in i.detail]
    assert went_on and item.state == "warn"
    assert item.action is not None and item.action.startswith("patterns are not supported: list each table")


def test_listed_never_drops_items_without_saying_so() -> None:
    from dsql_fallback_replicator.cli.output import listed, listed_lines

    assert listed(["a", "b"], 5) == "a, b"
    assert listed(["a", "b", "c"], 2) == "a, b … 1 more"
    assert listed(list("abcdefg"), 5, "tables") == "a, b, c, d, e … 2 more: tables"
    assert listed_lines(["x", "y", "z"], 2, "dfr status --verbose") == "x\ny\n… 1 more: dfr status --verbose"
    assert listed_lines(["x"], 2) == "x"


# --------------------------------------------------------------------------- setup


def _heredocs(script: str) -> list[Any]:
    return [json.loads(body) for body in re.findall(r"<<'JSON'\n(.*?)\nJSON\n", script, re.S)]


def setup_config(engine: str = "aurora-mysql", **sections: Any) -> ReplicatorConfig:
    return config(engine, source={"database_role": "dfr_reader"}, **sections)


def test_print_setup_cli_script() -> None:
    cfg = setup_config(policy={"triggers": "drop-and-restore"}, observability={"sns_topic_arn":
                       "arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts"})
    script = setup_cmd.render(cfg, "cli", "prod.yaml")
    assert script.startswith("#!/usr/bin/env bash") and "set -euo pipefail" in script
    assert "STREAM=dfr-cdc; " in script
    assert ('  E=$(aws kinesis create-stream --stream-name "$STREAM" --region "$REGION" --stream-mode-details '
            'StreamMode=ON_DEMAND \\\n    --max-record-size-in-ki-b 10240 2>&1 > /dev/null)') in script
    assert "--retention-period-hours 168" in script
    assert ('  aws kinesis start-stream-encryption --stream-name "$STREAM" --region "$REGION" --encryption-type KMS '
            '--key-id alias/aws/kinesis') in script
    assert 'DSQL_CLUSTER="${DSQL_CLUSTER:-exampleclusterid0123456789}"' in script
    assert 'dsql() { aws dsql "$1" --cluster-identifier "$DSQL_CLUSTER" --region "$REGION" "${@:2}"; }' in script
    assert 'OUT=$(dsql create-stream --target-definition "$TARGET"' in script
    assert "--ordering UNORDERED --format JSON" in script
    # The role is the existing CDC stream's, else the deployment's own (D12), filled in when it runs.
    names = setup_names.names(cfg)
    assert f"CDC_ROLE={names.cdc_role}" in script and '"arn:aws:iam::111122223333:role/$CDC_ROLE"' in script
    trust, permissions, replicator = _heredocs(script)
    again = _heredocs(setup_cmd.render(cfg, "clone", "prod.yaml"))[0]     # the cut over day's, with the clone's secret
    assert again["Statement"]
    assert trust["Statement"][0]["Principal"] == {"Service": "dsql.amazonaws.com"}
    assert trust["Statement"][0]["Condition"]["ArnLike"]["aws:SourceArn"] == (
        "arn:aws:dsql:ap-northeast-2:111122223333:cluster/exampleclusterid0123456789/stream/*")
    assert permissions["Statement"][0]["Action"] == ["kinesis:PutRecord", "kinesis:PutRecords"]
    by_sid = {s["Sid"]: s for s in replicator["Statement"]}
    # The target's secrets are the target policy's (the clone script writes it).
    assert set(by_sid) == {"ReadCdcRecords", "CdcStreamStatus", "DsqlConnect", "Metrics", "Notifications",
                           "KinesisKmsDecrypt"}
    # kms:Decrypt on a customer managed key of the stream, through Kinesis only: the script fills
    # the key in, or deletes the line (the AWS managed key needs none).
    assert by_sid["KinesisKmsDecrypt"] == {
        "Sid": "KinesisKmsDecrypt", "Effect": "Allow", "Action": ["kms:Decrypt"], "Resource": "@KMS_KEY_ARN@",
        "Condition": {"StringEquals": {"kms:ViaService": "kinesis.ap-northeast-2.amazonaws.com"}}}
    assert {s["Sid"]: s for s in again["Statement"]}["TargetSecrets"]["Resource"] == [SECRET_ARN]
    assert by_sid["Metrics"]["Condition"]["StringEquals"]["cloudwatch:namespace"] == (
        cfg.observability.cloudwatch_namespace)
    assert "log_bin_trust_function_creators,ParameterValue=1" in script        # MySQL parameter group
    assert "dfr setup sql" in script


def test_print_setup_policy_for_iam_authentication() -> None:
    cfg = setup_config("aurora-postgresql", target={"credentials": {"iam_auth": True, "username": "dfr_run"}})
    replicator = setup_cmd.target_policy(cfg, setup_cmd.Names(cfg))
    by_sid = {s["Sid"]: s for s in replicator["Statement"]}
    assert "TargetSecrets" not in by_sid
    assert by_sid["TargetIamAuth"]["Resource"] == [
        "arn:aws:rds-db:ap-northeast-2:111122223333:dbuser:<DbClusterResourceId>/dfr_run"]
    assert "modify-db-cluster-parameter-group" not in setup_cmd.render(cfg, "cli", "x.yaml")


def test_print_setup_cloudformation_template() -> None:
    cfg = setup_config()
    template = yaml.load(setup_cmd.render(cfg, "cloudformation", "prod.yaml"), Loader=_CfnLoader)
    resources = template["Resources"]
    stream = resources["CdcKinesisStream"]
    assert stream["Type"] == "AWS::Kinesis::Stream"
    assert stream["Properties"] == {"Name": "dfr-cdc", "StreamModeDetails": {"StreamMode": "ON_DEMAND"},
                                    "MaxRecordSizeInKiB": 10240, "RetentionPeriodHours": 168,
                                    "StreamEncryption": {"EncryptionType": "KMS", "KeyId": "alias/aws/kinesis"}}
    role = resources["DsqlCdcRole"]["Properties"]
    assert role["AssumeRolePolicyDocument"] == setup_cmd.cdc_trust_policy(setup_cmd.Names(cfg))
    assert role["Policies"][0]["PolicyDocument"] == setup_cmd.cdc_permissions_policy(setup_cmd.Names(cfg))
    policy = resources["ReplicatorPolicy"]["Properties"]
    assert policy["Roles"] == [{"Ref": "ReplicatorRoleName"}]
    assert policy["PolicyDocument"] == setup_cmd.replicator_policy(cfg, setup_cmd.Names(cfg))
    assert not any(r["Type"].startswith("AWS::DSQL") for r in resources.values())
    create = template["Outputs"]["CreateCdcStream"]["Value"]
    assert create.startswith("aws dsql create-stream --cluster-identifier exampleclusterid0123456789")
    assert json.loads(re.search(r"--target-definition '(.*?)'", create).group(1))["kinesis"]["streamArn"] == (  # type: ignore[union-attr]
        KINESIS_ARN)


def unwrapped(sql: str) -> str:
    """The SQL with its 76-column wrap undone (R5): a statement's next line (indent 4), a numbered
    note's (``--`` and indent 4), and a comment's that goes on in lowercase joined to the line
    before."""
    return re.sub(r"\n(?:--    |    )|(?<=[^;.:\n])\n-- (?=[a-z])", " ", sql)


def test_print_setup_sql_postgresql() -> None:
    cfg = setup_config("aurora-postgresql", target={"database": "appdb", "admin_credentials": {"username": "dfr_admin", "password_env": "DFR_ADMIN_PASSWORD"}},
                       mapping={"table_overrides": {"app.orders": "shop.orders"}})
    sql = unwrapped(setup_cmd.render(cfg, "sql", "prod.yaml"))
    assert "CREATE ROLE dfr_reader WITH LOGIN;" in sql
    assert "AWS IAM GRANT dfr_reader TO 'arn:aws:iam::111122223333:role/<replicator-instance-role>';" in sql
    assert "GRANT USAGE, CREATE ON SCHEMA dfr TO dfr_reader;" in sql
    assert "GRANT SET ON PARAMETER session_replication_role TO dfr_run;" in sql
    assert "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA shop TO dfr_run;" in sql
    # _dfr_meta exists only after the first init, which grants on it itself: no step after it.
    assert "SCHEMA _dfr_meta TO" not in sql and "-- 3." not in sql
    assert "-- _dfr_meta: every init, as dfr_admin, creates or migrates it and grants dfr_run DML on it." in sql


def test_print_setup_sql_mysql() -> None:
    cfg = setup_config(target={"credentials": {"iam_auth": True, "username": "dfr_run"},
                               "admin_credentials": {"username": "dfr_admin", "password_env": "DFR_ADMIN_PASSWORD"}},
                       policy={"triggers": "drop-and-restore"})
    sql = unwrapped(setup_cmd.render(cfg, "sql", "prod.yaml"))
    assert "CREATE USER 'dfr_run'@'%' IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS';" in sql
    assert "GRANT SELECT, INSERT, UPDATE, DELETE ON `_dfr_meta`.* TO 'dfr_run'@'%';" in sql
    assert "GRANT SELECT, TRIGGER, ALTER ON `<schema>`.* TO 'dfr_admin'@'%';" in sql
    assert "run with dfr_admin's privileges" in sql


@pytest.mark.parametrize("engine", ["aurora-mysql", "aurora-postgresql"])
def test_print_setup_sql_with_one_account_grants_it_everything_and_no_admin(engine: str) -> None:
    """Without admin_credentials one account is used by init, the replicator and rollback: the SQL
    must neither create dfr_admin nor leave the one account without the admin privileges, and it
    says that the admin user RDS created with the cluster, the usual one account, already has them."""
    cfg = setup_config(engine, target={"credentials": {"username": "master", "password_env": "PW"}})
    sql = unwrapped(setup_cmd.render(cfg, "sql", "prod.yaml"))
    assert "dfr_admin" not in sql and "dfr_run" not in sql
    assert ("use master. The admin user RDS created with the cluster (the default of dfr configure) has these "
            "privileges already: nothing to run. For a new account of its own,") in sql
    if engine == "aurora-mysql":
        assert "CREATE USER 'master'@'%' IDENTIFIED BY '<password>';" in sql
        assert "GRANT ALL PRIVILEGES ON `_dfr_meta`.* TO 'master'@'%';" in sql
        assert "GRANT SELECT, INSERT, UPDATE, DELETE, TRIGGER, ALTER ON `<schema>`.* TO 'master'@'%';" in sql
    else:
        assert "GRANT CREATE ON DATABASE postgres TO master;" in sql
        assert "GRANT USAGE, UPDATE ON ALL SEQUENCES IN SCHEMA \"<schema>\" TO master;" in sql


def test_print_setup_with_the_dsql_admin_role_creates_no_role_and_grants_db_connect_admin() -> None:
    """source.database_role: admin needs no CREATE ROLE, grant or IAM mapping, and connects with an
    admin token: the host policy must allow dsql:DbConnectAdmin (DbConnect alone is refused)."""
    cfg = config("aurora-mysql", source={"database_role": "admin", "canary_schema": "public"})
    sql = unwrapped(setup_cmd.render(cfg, "sql", "prod.yaml"))
    assert "CREATE ROLE" not in sql and "AWS IAM GRANT" not in sql and "CREATE SCHEMA" not in sql
    assert "so there is nothing to run" in sql and "init creates the canary schema and table" in sql
    by_sid = {s["Sid"]: s for s in setup_cmd.replicator_policy(cfg, setup_cmd.Names(cfg))["Statement"]}
    assert by_sid["DsqlConnect"]["Action"] == ["dsql:DbConnectAdmin"]
    # Its own canary schema too: init creates it as admin (it used to be a statement to run first).
    own = config("aurora-mysql", source={"database_role": "admin", "canary_schema": "dfr"})
    assert "CREATE SCHEMA" not in setup_cmd.render(own, "sql", "prod.yaml")
    role = setup_config()
    by_sid = {s["Sid"]: s for s in setup_cmd.replicator_policy(role, setup_cmd.Names(role))["Statement"]}
    assert by_sid["DsqlConnect"]["Action"] == ["dsql:DbConnect"]


def test_setup_arguments() -> None:
    assert parse_args(["c.yaml", "setup"]).form == "prepare"
    assert parse_args(["c.yaml", "setup", "prepare"]).form == "prepare"
    # The preparation's form before the 2026-12-07 hands-on test: an old name (S7), the same form.
    assert parse_args(["c.yaml", "setup", "aws"]).form == "prepare"
    assert parse_args(["c.yaml", "setup", "cloudformation"]).form == "cloudformation"
    assert parse_args(["c.yaml", "setup", "ddl"]).form == "ddl"
    assert parse_args(["c.yaml", "setup", "clone"]).form == "clone"
    args = parse_args(["c.yaml", "init", "--accept-inactive-slots", "--accept-rds-superuser"])
    assert args.accept_inactive_slots and args.accept_rds_superuser
    with pytest.raises(SystemExit):
        parse_args(["c.yaml", "init", "--print-setup"])         # gone: setup prints it
    with pytest.raises(SystemExit):
        parse_args(["c.yaml", "setup", "terraform"])


def test_print_setup_creates_the_fallback_clone() -> None:
    cfg = setup_config(target={"host": "app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com"},
                       policy={"triggers": "drop-and-restore"})
    script = setup_cmd.render(cfg, "clone", "prod.yaml")
    assert 'FALLBACK_CLUSTER="${FALLBACK_CLUSTER:-app-fallback}"' in script
    assert "--restore-type copy-on-write --use-latest-restorable-time" in script
    assert '--db-cluster-parameter-group-name "$PARAMETER_GROUP"' in script
    assert "PARAMETER_GROUP=dfr-fallback-target" in script      # the legacy group, when dfr-<h8> is not there
    assert "ParameterName=binlog_format,ParameterValue=OFF" in setup_cmd.render(cfg, "cli", "prod.yaml")
    assert "--engine aurora-mysql" in script
    pg = setup_cmd.render(setup_config("aurora-postgresql"), "clone", "prod.yaml")
    # The clone cannot see the database: init names a replication slot when there is one (H18).
    assert "--restore-type copy-on-write" in pg and "pg_drop_replication_slot" not in pg
    assert "--engine aurora-postgresql" in pg


SETUP_FORMS = [
    ("aurora-mysql", "aurora", "app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com"),
    ("aurora-postgresql", "aurora", "app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com"),
    ("aurora-mysql", "rds", "app-fallback.abc.ap-northeast-2.rds.amazonaws.com"),
    ("aurora-postgresql", "rds", "app-fallback.abc.ap-northeast-2.rds.amazonaws.com"),
]


@pytest.mark.parametrize("engine, platform, host", SETUP_FORMS)
def test_print_setup_leaves_the_clone_to_the_cut_over_day(engine: str, platform: str, host: str) -> None:
    """The preparation is runnable to its end; its step 5 created the fallback clone on a
    preparation day, days before the forward CDC drained, so every update in between was missing
    from it. The clone has a script of its own now (setup clone): the preparation never restores."""
    cfg = setup_config(engine, target={"platform": platform, "host": host})
    script = setup_cmd.render(cfg, "cli", "prod.yaml")
    lines = script.splitlines()
    assert any(line.startswith("# Printed by dfr setup on ") and "Safe to run again." in line for line in lines)
    assert "exit 0" not in lines and not any(line.startswith("aws rds restore-db-") for line in lines)
    # next: and its command are the last thing it prints (G04-prepare-done: the done line, then
    # next:), and the script is one function its last line calls.
    assert lines[-3].startswith('show blk "$(cmd cd \\~/dfr-setup ') and lines[-2:] == ["}", 'main "$@"  # dfr-end']
    # The MySQL parameter group the target uses is preparation (getting-started 5.3).
    groups = [line for line in lines if "-parameter-group " in line and line.lstrip().startswith("aws rds ")]
    assert bool(groups) == (engine == "aurora-mysql")
    # bash reads an unquoted <placeholder> as a redirection: none may run, in either script. And no
    # placeholder may reach AWS, quoted or in a policy document, except in the variables the guards
    # at the top refuse to run with.
    for text in (script, setup_cmd.render(cfg, "clone", "prod.yaml")):
        lines = text.splitlines()
        # if [[ "$NAME" ... or, without the quotes ShellCheck does not need there, if [[ $NAME ...
        guarded = [found[1] for line in lines if (found := re.match(r'if \[\[ "?\$(\w+)', line))]
        guarded += [name for line in lines if line.startswith("guard ") for name in line.split()[1:]]
        for line in lines:
            line = line.replace(setup_cmd.OWN_GROUP, "")     # the operator's own value, single-quoted where printed
            if line.lstrip().startswith("#") or line.startswith(('if [[ "$HOST_INSTANCE" == "<"* ', "if [[ \"$HOST_INSTANCE\" == \"<\"* ")):
                continue
            assert re.search(r"<[\w.-]+>", re.sub(r'"[^"]*"', '""', line)) is None, line
            # The guard's own advice names a value to set, in its text only; so does the refusal of a
            # target that is not dfr's, whose printed run line (KEEP) names one, then exits (the
            # review of batch D, D-SAFE-3): never an AWS call's argument. So do dfr-fetch's failures,
            # whose run line (fail's, PRE or FORM) names the instance id or the form to put in (the
            # review of 2026-12-19).
            refusal = re.fullmatch(r'\s*NEXT="[^"]*" KEEP=\("\w+=\'<[\w-]+>\'"\); exit 1', line)
            screen = re.search(r'\|\| (PRE|FORM)="[^"]*" fail ', line)
            if re.search(r"<(?!Db)[\w.-]+>", line) and not line.startswith("if [[ ") and not refusal and \
                    not screen and 'NEXT="set $n=<value> before ./dfr-run' not in line:
                assert line.split("=", 1)[0] in guarded + ["HOST_INSTANCE", "HOST_GROUPS", "I"], line


def not_found(code: str) -> str:
    """What the AWS CLI does when the service answers that the resource does not exist."""
    return f'echo "An error occurred ({code}) when calling the Describe operation: not found" >&2; exit 254'


def _run_setup(script: str, tmp_path: Any, role: str = "", family: str = "",
               *bash_options: str, resource_id: str = "cluster-RES123",
               stub_body: str = "", endpoint: str = "", prepared: bool = False) -> tuple[int, str, list[str]]:
    """The script under bash with a stub ``aws`` that records its arguments and answers a
    resource id query with ``resource_id`` (fails it when that is empty, as for a target that
    does not exist), and the target's endpoint with ``endpoint``."""
    import os
    import shutil
    import subprocess

    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("bash is not installed")
    stub = tmp_path / "bin"
    stub.mkdir()
    calls = tmp_path / "calls"
    answer = f"echo {resource_id}" if resource_id else "exit 254"
    # An empty account: lookups of what the script would create fail with the service's NotFound
    # error, so each step creates it; the queries it reads answer as a new Kinesis stream, CDC
    # stream and clone would. The original ("x", filled in by _cut_over_block) has the admin user
    # secret the configuration names.
    (stub / "aws").write_text(f'#!/bin/sh\necho "$*" >> {calls}\n' + stub_body if stub_body else
        f'#!/bin/sh\necho "$*" >> {calls}\ncase "$*" in\n'
        '  *SecretStatus*) printf "available\\tactive\\n";;\n'
        '  *DBInstanceStatus*|*"[0].Status "*) echo available;;\n'
        f'  *ResourceId*) {answer};;\n'
        '  *StreamStatus*) echo ACTIVE;;\n'
        '  *MaxRecordSizeInKiB*) printf "10240\\t24\\tNONE\\n";;\n'
        '  *RetentionPeriodHours*) echo 24;;\n'
        '  *EncryptionType*) echo NONE;;\n'
        '  *KeyId*) echo None;;\n'
        '  *CreateTime*) echo 2026-12-01T04:59:00.123000+00:00;;\n'
        '  *IsClusterWriter*) echo x-1;;\n'
        f'  *Endpoint*) echo {endpoint};;\n'
        f'  "kinesis describe-stream-summary"*) {not_found("ResourceNotFoundException")};;\n'
        f'  "iam get-role"*) {not_found("NoSuchEntity")};;\n'
        '  *describe-db-cluster-parameter-groups*|*describe-db-parameter-groups*) '
        f'if [ -e prepared ]; then echo g; else {not_found("DBParameterGroupNotFound")}; fi;;\n'
        f'  *DBClusterIdentifier*) {not_found("DBClusterNotFoundFault")};;\n'
        f'  *DBInstanceIdentifier*) {not_found("DBInstanceNotFound")};;\n'
        '  *--manage-master-user-password*) touch secret-made;;\n'
        f'  *"-identifier x "*MasterUserSecret*) echo {SECRET_ARN};;\n'
        # The clone's own secret is a Secrets Manager ARN, as the clone script checks (security review F3).
        '  *MasterUserSecret*) if [ -e secret-made ]; then '
        'echo arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds-clone-XyZ789; else echo None; fi;;\n'
        '  "dsql create-stream"*) echo cdc-new-stream;;\n'
        '  *"--query status"*) echo ACTIVE;;\n'
        'esac\n')
    (stub / "aws").chmod(0o755)
    if role:
        script = script.replace('REPLICATOR_ROLE="<replicator-instance-role>"', f'REPLICATOR_ROLE="{role}"')
        script = script.replace('REPLICATOR_ROLE:-<replicator-instance-role>}', f"REPLICATOR_ROLE:-{role}}}")
    if family:
        script = script.replace(f'PARAMETER_GROUP_FAMILY:-{setup_cmd.RDS_FAMILY}}}', f"PARAMETER_GROUP_FAMILY:-{family}}}")
    (tmp_path / "setup.sh").write_text(script)
    if prepared:                                       # the preparation made the target's parameter group
        (tmp_path / "prepared").touch()
    done = subprocess.run([bash, *bash_options, "setup.sh"], cwd=tmp_path, capture_output=True, text=True,
                          timeout=30, env={**os.environ, "PATH": f"{stub}{os.pathsep}{os.environ.get('PATH', '')}",
                                           "HOME": str(tmp_path)})     # dfr-fetch and dfr-run go there
    (tmp_path / "stdout").write_text(done.stdout)
    return done.returncode, done.stderr, calls.read_text().splitlines() if calls.exists() else []


def _cut_over_block(cfg: ReplicatorConfig) -> str:
    """``setup clone``'s script, with the <...> values filled in as an operator would (the
    resource id placeholders of the policy are the script's own; the host's id stays out, so its
    configuration is left to dfr-host-config.sh). An RDS restore's RESTORE_TIME is a past UTC
    time: the script refuses any other before its first AWS call (qw18)."""
    script = setup_cmd.render(cfg, "clone", "prod.yaml").replace(setup_cmd.RESTORE_TIME, "2026-12-01T04:00:00Z")
    return re.sub(r"<(?!Db|replicator-instance-id)[\w.-]+>", "x", script)


def _left_to_the_operator(directory: Any) -> None:
    """Without the host's id the clone is made, and the script ends with what it could not do,
    in exit status 1: the reach check and the host's configuration, both on the host."""
    out = done_output(directory)
    assert "clone created; 2 items need you:" in out, out
    assert "    dfr config set --by setup-clone \\" in out and "clone ready" not in out


@pytest.mark.parametrize("engine, platform, host", SETUP_FORMS)
def test_print_setup_run_as_printed(engine: str, platform: str, host: str, tmp_path: Any) -> None:
    script = setup_cmd.render(setup_config(engine, target={"platform": platform, "host": host}), "cli", "prod.yaml")
    rds_mysql = engine == "aurora-mysql" and platform == "rds"
    # The role placeholder left in: nothing is created (steps 1-3 used to create resources, then
    # step 4 failed, and a second run stopped at step 1 with "already exists").
    (tmp_path / "unfilled").mkdir()
    code, err, calls = _run_setup(script, tmp_path / "unfilled")
    assert code == 1 and "next: [admin shell] fill in REPLICATOR_ROLE, then run it again:" in err and calls == []
    assert "refused: REPLICATOR_ROLE is not filled in" in err.splitlines()
    # RDS for MySQL: the parameter group family was mysql8.0 whatever the original instance ran,
    # refused only by the cut-over-day restore. Now it is a value to fill in, guarded the same way.
    assert ("PARAMETER_GROUP_FAMILY" in script) == rds_mysql
    if rds_mysql:
        (tmp_path / "no-family").mkdir()
        code, err, calls = _run_setup(script, tmp_path / "no-family", "dfr-host")
        assert code == 1 and "next: [admin shell] fill in PARAMETER_GROUP_FAMILY, then run it again:" in err and calls == []
    # Filled in: the preparation runs to the end and stops before the clone.
    (tmp_path / "filled").mkdir()
    code, err, calls = _run_setup(script, tmp_path / "filled", "dfr-host", "mysql8.4")
    assert code == 0, err
    verbs = [" ".join(call.split()[:2]) for call in calls]
    created = [v for v in verbs if " create-" in v or v.endswith("start-stream-encryption")]
    assert created[:2] == ["kinesis create-stream", "kinesis start-stream-encryption"], verbs
    assert "dsql create-stream" in verbs and "iam create-role" in verbs and "iam put-role-policy" in verbs
    assert "kinesis increase-stream-retention-period" in verbs
    assert not any(v.startswith("rds restore-") or v == "rds create-db-instance" for v in verbs)
    assert any(v.startswith("rds create-db-") and "parameter-group" in v for v in verbs) == (engine == "aurora-mysql")
    if rds_mysql:
        assert any(c.startswith("rds create-db-parameter-group ") and "--db-parameter-group-family mysql8.4 " in c
                   for c in calls)
    assert "✓ the CDC stream cdc-new-stream: created, ACTIVE; into dfr-cdc" in done_output(tmp_path / "filled")


def done_output(directory: Any) -> str:
    return (directory / "stdout").read_text() if (directory / "stdout").exists() else ""


@pytest.mark.parametrize("engine, platform, host", SETUP_FORMS)
def test_print_setup_run_again_creates_nothing_that_exists(engine: str, platform: str, host: str,
                                                           tmp_path: Any) -> None:
    """A first run often stopped at create-stream (the new role had not reached DSQL); running it
    again stopped at step 1 with "already exists", and the guide had a sed line to cut steps 1-2.
    Now a run again creates nothing that exists (it writes what it sets again: re-test Q-26), and
    the CDC stream already delivering is used."""
    script = setup_cmd.render(setup_config(engine, target={"platform": platform, "host": host}), "cli", "prod.yaml")
    existing = ('case "$*" in\n'
                '  *StreamStatus*) echo ACTIVE;;\n'
                '  *MaxRecordSizeInKiB*) printf "10240\\t168\\tKMS\\n";;\n'
                "  \"dsql list-streams\"*) echo cdc-old;;\n"
                f'  *streamArn*) printf "{KINESIS_ARN}\\tACTIVE\\tarn:aws:iam::111122223333:role/dfr-dsql-cdc\\tNone\\n";;\n'
                '  *"--query status"*) echo ACTIVE;;\n'
                'esac\n')
    code, err, calls = _run_setup(script, tmp_path, "dfr-host", "mysql8.4", stub_body=existing)
    assert code == 0, err
    verbs = [" ".join(call.split()[:2]) for call in calls]
    assert not [v for v in verbs if " create-" in v or "start-stream-encryption" in v
                or "increase-stream-retention" in v], verbs
    assert "✓ the CDC stream cdc-old: there already, ACTIVE; into dfr-cdc" in done_output(tmp_path)


def test_print_setup_waits_for_the_new_role_to_reach_dsql(tmp_path: Any) -> None:
    """create-stream refused a role created seconds earlier; the guide said to wait and run the
    rest by hand. The script retries that refusal and stops on any other error."""
    script = setup_cmd.render(setup_config(), "cli", "prod.yaml").replace("sleep 20", "sleep 0")
    flaky = ('case "$*" in\n'
             '  *StreamStatus*) echo ACTIVE;;\n'
             '  *MaxRecordSizeInKiB*) printf "10240\\t24\\tNONE\\n";;\n'
             '  *KeyId*) echo None;;\n'
             f'  "kinesis describe-stream-summary"*|"iam get-role"*|*describe-db-cluster-parameter-groups*) '
             f'{not_found("ResourceNotFoundException")};;\n'
             '  "dsql create-stream"*) if [ -e tried ]; then echo cdc-new; else touch tried; '
             "echo \"An error occurred (ValidationException): can't access the specified IAM role\" >&2; exit 254; fi;;\n"
             '  *"--query status"*) echo ACTIVE;;\n'
             'esac\n')
    code, err, calls = _run_setup(script, tmp_path, "dfr-host", stub_body=flaky)
    assert code == 0, err
    assert ("DSQL cannot use the role dfr-dsql-cdc-c3611d53 yet (IAM usually passes it on within a minute): "
            "retrying in 20s (1/9)") in " ".join((done_output(tmp_path) + err).split())
    assert sum(1 for c in calls if c.startswith("dsql create-stream")) == 2


@pytest.mark.parametrize("iam", [False, True])
@pytest.mark.parametrize("engine, platform, host", SETUP_FORMS)
def test_print_setup_cut_over_block_runs_in_a_new_shell(engine: str, platform: str, host: str, iam: bool,
                                                        tmp_path: Any) -> None:
    """The cut over day's script runs in a new shell, days after the preparation: it used $REGION
    from the top of the preparation, so every call got --region "" (an error, or the profile's
    Region). It sets what it uses itself; under ``bash -u`` an unset variable stops it."""
    target: dict[str, Any] = {"platform": platform, "host": host}
    if iam:
        target["credentials"] = {"iam_auth": True, "username": "dfr_run"}
    code, err, calls = _run_setup(_cut_over_block(setup_config(engine, target=target)), tmp_path, "", "", "-u",
                                  endpoint=host, prepared=True)
    assert code == 1, err
    _left_to_the_operator(tmp_path)
    regional = [c for c in calls if not c.startswith("iam ")]
    assert regional and all(re.search(r"--region ap-northeast-2( |$)", c) for c in regional), regional
    assert any(c.startswith("rds restore-db-") for c in calls)
    # The policy again: with rds-db:connect (IAM authentication), or with the clone's own master
    # secret (one account from a secret, the default setup).
    assert any(c.startswith("iam put-role-policy ") for c in calls)
    assert any("--manage-master-user-password" in c for c in calls) == (not iam)


@pytest.mark.parametrize("engine, platform, host", SETUP_FORMS)
def test_print_setup_attaches_rds_db_connect_once_the_target_exists(engine: str, platform: str, host: str,
                                                                    tmp_path: Any) -> None:
    """With IAM database authentication, rds-db:connect names the fallback target's resource id,
    unknown before the cut over day: the preparation attached a policy with the literal
    placeholder and nothing ever replaced it, so IAM authentication failed at the first init on
    the clone. The preparation leaves the statement out; the cut-over-day block reads the id of
    the new target and attaches the policy with it."""
    cfg = setup_config(engine, target={"platform": platform, "host": host,
                                       "credentials": {"iam_auth": True, "username": "dfr_run"}})
    script = setup_cmd.render(cfg, "cli", "prod.yaml")
    preparation = script
    step4 = _heredocs(preparation)[-1]
    assert "TargetIamAuth" not in {s["Sid"] for s in step4["Statement"]}
    assert not any("ResourceId>" in line for line in preparation.splitlines() if not line.lstrip().startswith("#"))
    (tmp_path / "prep").mkdir()
    code, err, _ = _run_setup(script, tmp_path / "prep", "dfr-host", "mysql8.0")
    assert code == 0, err
    attached = json.loads((tmp_path / "prep" / "dfr-replicator-policy.json").read_text())
    assert "TargetIamAuth" not in {s["Sid"] for s in attached["Statement"]}
    (tmp_path / "day").mkdir()
    # A DbiResourceId for an RDS instance, else a DbClusterResourceId: the script checks it is one.
    resource_id = "db-RES123" if platform == "rds" and ".cluster-" not in host else "cluster-RES123"
    code, err, calls = _run_setup(_cut_over_block(cfg), tmp_path / "day", "", "", "-u", endpoint=host,
                                  prepared=True, resource_id=resource_id)
    assert code == 1, err
    _left_to_the_operator(tmp_path / "day")
    policy = json.loads((tmp_path / "day" / "dfr-target-policy.json").read_text())   # the target policy
    by_sid = {s["Sid"]: s for s in policy["Statement"]}
    assert by_sid["TargetIamAuth"]["Resource"] == [
        f"arn:aws:rds-db:ap-northeast-2:111122223333:dbuser:{resource_id}/dfr_run"]
    assert set(by_sid) == {s["Sid"] for s in setup_cmd.target_policy(cfg, setup_cmd.Names(cfg))["Statement"]}
    put = [c for c in calls if c.startswith("iam put-role-policy ")]
    assert len(put) == 1 and "--role-name x " in put[0]          # the block sets REPLICATOR_ROLE again
    describe = next(c for c in calls if "ResourceId" in c)
    assert describe.startswith("rds describe-db-instances " if platform == "rds" and ".cluster-" not in host
                               else "rds describe-db-clusters ")


def _iam_setup_config(engine: str, platform: str, host: str) -> ReplicatorConfig:
    return setup_config(engine, target={"platform": platform, "host": host,
                                        "credentials": {"iam_auth": True, "username": "dfr_run"},
                                        "admin_credentials": {"iam_auth": True, "username": "dfr_admin"}},
                        observability={"sns_topic_arn": "arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts"})


@pytest.mark.parametrize("iam", [False, True])
@pytest.mark.parametrize("engine, platform, host", SETUP_FORMS)
def test_print_setup_cloudformation_holds_no_placeholder(engine: str, platform: str, host: str, iam: bool) -> None:
    """No <...> reaches a resource, and none in the header's commands is outside quotes (bash
    reads it as a redirection). Without IAM database authentication there is no resource id."""
    cfg = _iam_setup_config(engine, platform, host) if iam else setup_config(
        engine, target={"platform": platform, "host": host})
    text = setup_cmd.render(cfg, "cloudformation", "prod.yaml")
    template = yaml.load(text, Loader=_CfnLoader)
    assert [t for t in _strings(template) if re.search(r"<[\w.-]+>", t)] == []
    assert "DbResourceId" not in template["Parameters"] and "Conditions" not in template
    # The template's own rules, which the shared CloudFormation emulator does not hold it to: the
    # rds-db:connect ARN is an Fn::Join, never an Fn::Sub (that would read a ${ in a database
    # user name as a variable), and every pattern says what it wants when it refuses a value.
    assert "Fn::Sub" not in _strings(template)
    for name, spec in template["Parameters"].items():
        if "AllowedPattern" in spec:
            assert spec.get("ConstraintDescription", "").endswith(", not a placeholder"), name
    assert set(_deploy(template, ReplicatorRoleName="dfr-host")) == {"CdcKinesisStream", "DsqlCdcRole",
                                                                    "ReplicatorPolicy"}
    for line in text.split("\nAWSTemplateFormatVersion", 1)[0].splitlines():
        if line.startswith("#   "):
            assert re.search(r"<[\w.-]+>", re.sub(r'"[^"]*"', '""', line)) is None, line
    # Every command in the header names the Region, as the script's do.
    commands = re.split(r"\n(?=\S)", re.sub(r"(?m)^#   ", "", "\n".join(
        line for line in text.split("\nAWSTemplateFormatVersion", 1)[0].splitlines() if line.startswith("#   "))))
    assert commands and all("--region ap-northeast-2" in command for command in commands), commands


# --------------------------------------------------------------------------- baseline row counts


def test_a_baseline_difference_on_the_cut_over_day_points_to_accepting_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first init runs after the application has moved to DSQL, so tables it writes to differ
    by those writes. Reloading them first could never pass: by the next init the application has
    written more, and nothing replicates meanwhile. The signed difference tells "the last few
    minutes of writes" from "the wrong clone"."""
    from types import SimpleNamespace

    from dsql_fallback_replicator.cli import init_cmd
    from dsql_fallback_replicator.target import rows as target_rows

    counts = {"app.orders": (1_000_412, 1_000_000), "app.refunds": (40, 52), "app.users": (7, 7)}
    monkeypatch.setattr(init_cmd, "count_rows", lambda dsql, table: counts[table][0])
    monkeypatch.setattr(target_rows, "count", lambda db, mapping: counts[mapping.key][1])
    db = SimpleNamespace(rollback=lambda: None)
    mappings = SimpleNamespace(tables={key: SimpleNamespace(replicable=True, key=key) for key in counts})
    catalog = SimpleNamespace(tables={key: key for key in counts})
    checks = Checklist()
    init_cmd._check_row_counts(config(), db, db, catalog, mappings, checks,  # type: ignore[arg-type]
                               init_cmd.InitOptions(forward_cdc_stopped=True))
    [check] = checks.items
    assert check.state == "fail"
    # A target with more rows than DSQL is not the application's writes since the cut over (C13).
    assert check.detail.splitlines() == [
        "2 of 3 tables differ, and not only by a few rows more in DSQL: the clone is probably not from the cut over",
        "app.orders   DSQL 1,000,412  target 1,000,000  (+412)",
        "app.refunds  DSQL        40  target        52  (-12)"]
    action = check.action or ""
    assert action.startswith("make the clone again from the cut over, then check again;")
    # Accepting comes before reloading, which waits until replication is on; the tables are
    # filled in.
    assert texts(check) == ["dfr init --confirm-migration-complete --accept-row-count-mismatch",
                            "dfr admin resync --tables app.orders,app.refunds"]
    assert "once replication is on" in action and "dfr" not in action

    # Only a few rows more in DSQL: the writes since the cut over. The line names the cutover_at
    # they are counted from, and promises nothing about replication: counts do not show updated rows.
    counts["app.refunds"] = (52, 50)
    checks = Checklist()
    cut = config(baseline={"start": "at-timestamp", "cutover_at": "2026-11-01T09:00:00Z"})
    init_cmd._check_row_counts(cut, db, db, catalog, mappings, checks,  # type: ignore[arg-type]
                               init_cmd.InitOptions(forward_cdc_stopped=True))
    [check] = checks.items
    assert check.detail.splitlines()[0] == (
        "2 of 3 tables differ, each by a few rows more in DSQL: likely the application's writes since the cut "
        "over (cutover_at 2026-11-01 09:00 UTC). Counts do not show updated rows: the first verification "
        "compares every row")
    assert "run applies" not in check.detail
    assert check.action == "accept the counts (verification compares every row later)"
    assert texts(check) == ["dfr init --confirm-migration-complete --accept-row-count-mismatch"]
