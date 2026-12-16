# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The pure ``init`` checks cite no requirement, design section or decision."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from botocore.exceptions import ClientError, NoCredentialsError

from dsql_fallback_replicator.cli import init_checks, init_cmd
from dsql_fallback_replicator.cli.init_checks import CheckOptions
from dsql_fallback_replicator.cli.output import Checklist
from dsql_fallback_replicator.mapping.model import (Classification, ColumnMapping, Conversion, MappingSet,
                                                    TableMapping)
from dsql_fallback_replicator.source.aws import CdcStreamInfo, KinesisStreamInfo, aws_error
from dsql_fallback_replicator.target.catalog import ColumnInfo
from dsql_fallback_replicator.target.server import AccountFacts, ServerFacts

from .conftest import KINESIS_ARN
from .user_text import _config, references

NOW = datetime(2026, 11, 1, tzinfo=timezone.utc)
ENGINES = ("aurora-postgresql", "aurora-mysql")


def _column(name: str, type_name: str = "bigint", charset: str | None = None) -> ColumnMapping:
    info = ColumnInfo(name=name, ordinal=1, type=type_name, full_type=type_name, nullable=False, charset=charset)
    return ColumnMapping(info, name, "int8", Conversion("exact", True), is_pk=name == "id")


def _mappings(engine: str) -> MappingSet:
    """Tables every mapping-shape check complains about."""
    tables = [
        TableMapping("app.Orders", "app.orders", Classification.OK, target_schema="app", target_table="orders",
                     columns=(_column("id"), _column("name", "varchar", "latin1")), pk=("id",)),
        TableMapping("app.x", "app." + "t" * 130, Classification.OK, target_schema="app", target_table="t" * 130,
                     columns=(_column("id"),), pk=("id",)),
    ]
    return MappingSet(engine, {t.source_key: t for t in tables}, NOW, NOW, NOW)


class _Aws:
    def __init__(self, kinesis: Any, cdc: Any) -> None:
        self._kinesis, self._cdc = kinesis, cdc

    @staticmethod
    def _give(value: Any) -> Any:
        if isinstance(value, Exception):
            raise value
        return value

    def kinesis_stream(self, arn: str) -> KinesisStreamInfo:
        return self._give(self._kinesis)

    def cdc_stream(self, cluster_id: str, stream_id: str) -> CdcStreamInfo:
        return self._give(self._cdc)


def _init_checklists(engine: str) -> list[Checklist]:
    """Every pure init check, fed facts that make it warn or fail."""
    mysql = engine == "aurora-mysql"
    strict, lenient = CheckOptions(strict=True), CheckOptions(ignore_inactive_slots=True, allow_rds_superuser=True)
    cfg = _config(engine, target={"tls": "require", "database": "appdb"},
                  mapping={"table_overrides": {"app.orders": "otherdb.app.orders"}},
                  baseline={"mode": "declared", "cutover_at": "2026-10-31T09:00:00Z"})
    lists = []
    bad_kinesis = [KinesisStreamInfo(KINESIS_ARN, "UPDATING", NOW, 24, max_record_size_kib=size, consumers=2,
                                     encryption="NONE") for size in (None, 1024)]
    bad_cdc = [CdcStreamInfo("c", "s", status, error=None, kinesis_arn=KINESIS_ARN + "-other", created_at=NOW)
               for status in ("FAILED", "IMPAIRED", "CREATING")]
    denied = ClientError({"Error": {"Code": "AccessDeniedException", "Message": "denied"}}, "DescribeStreamSummary")
    raised = [aws_error(NoCredentialsError(), "the Kinesis stream"), aws_error(denied, "the CDC stream")]
    pairs = [(bad_kinesis[i % 2], cdc) for i, cdc in enumerate(bad_cdc)] + list(zip(raised, raised[::-1]))
    for kinesis, cdc in pairs:
        checks = Checklist()
        services = SimpleNamespace(aws=_Aws(kinesis, cdc))
        init_cmd._check_aws(cfg, services, checks, init_cmd.InitOptions(strict=True))  # type: ignore[arg-type]
        lists.append(checks)
    for options in (strict, lenient):
        checks = Checklist()
        init_checks.tls(cfg, checks)
        for host in ("app.cluster-ro-x.ap-northeast-2.rds.amazonaws.com", "app-1.x.ap-northeast-2.rds.amazonaws.com",
                     "db.example.com"):
            init_checks.endpoint(host, checks)
        old = ServerFacts(engine, "8.0.20" if mysql else "14.9", (8, 0, 20) if mysql else (14, 9), None,
                          inactive_slots=(("debezium", 2**30),), binlog="STATEMENT",
                          log_bin_trust_function_creators=False, max_allowed_packet=4 * 2**20)
        logged = ServerFacts(engine, "8.0.36" if mysql else "16.4", (8, 0, 36) if mysql else (16, 4), "3.08.0",
                             binlog="ROW")
        init_checks.server(cfg, old, checks, options)
        init_checks.server(_config(engine, "rds"), logged, checks, options)
        init_checks.account(AccountFacts("dfr_run", superuser=True), checks)
        init_checks.mapping_shape(cfg, _mappings(engine), checks, lower_case_table_names=1, estimated=1_000_000)
        init_cmd._check_cutover(cfg, CdcStreamInfo("c", "s", "ACTIVE", created_at=NOW), checks,
                                init_cmd.InitOptions(strict=options.strict))
        lists.append(checks)
    return lists


@pytest.mark.parametrize("engine", ENGINES)
def test_init_checks(engine: str) -> None:
    lists = _init_checklists(engine)
    for checks in lists:
        assert references(checks.render()) == [], checks.render()
    actions = [item.action for checks in lists for item in checks.items if item.action]
    assert len(actions) > 15, actions          # the facts above really make the checks complain
    hints = [init_checks.iam_auth_hint(engine, _config(engine, iam=True).target.credentials),
             init_checks.grant_for_session(engine, "dfr_run"), *_config(engine, iam=True).warnings()]
    assert references("\n".join(hints)) == []


@pytest.mark.parametrize("engine", ENGINES)
def test_init_s_own_items_and_its_closing_lines(engine: str) -> None:
    """The items init adds besides the pure checks (notices, what a rollback loses, infeasible tables) and
    the closing next: notes: no requirement or design citation; guide and runbook sections by title."""
    cfg = _config(engine)
    checks = Checklist()
    init_cmd._notices(cfg, checks)
    lost = MappingSet(engine, {
        "app.orders": TableMapping("app.orders", "app.orders", Classification.OK, target_schema="app",
                                   target_table="orders", columns=(_column("id"),), pk=("id",),
                                   unreplicated_source_columns=("note",), computed_source_columns=("total",)),
        "app.new_t": TableMapping("app.new_t", "app.new_t", Classification.UNMAPPED_NEW)}, NOW, NOW, NOW)
    init_cmd._lost_on_rollback(lost, checks, CheckOptions())
    note, _ = init_cmd._infeasible_remedy(cfg, lost, CheckOptions())
    seen = init_cmd._Seen()
    found = init_cmd._Found(cfg)
    notes = [note, init_cmd._next_after_pass(seen, found, False)[0], init_cmd._next_after_pass(seen, found, True)[0]]
    assert [c.code for c in checks.items if c.code] == ["columns_not_replicated", "new_tables"]
    for item in checks.items:
        assert references(f"{item.detail}\n{item.action or ''}") == [], item
    assert references("\n".join(notes)) == []
