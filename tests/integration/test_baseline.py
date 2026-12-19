# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``init``: DSQL catalog, mapping report and the baseline check (task 10.3; requirements 2-4-3,
12-7, 12-8, 17-1, 17-5)."""

from __future__ import annotations

import io
import json
import random
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from dsql_fallback_replicator.apply.replication import load_catalogs
from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.mapping.model import Classification
from dsql_fallback_replicator.target.catalog import load_catalog

from .apply_env import dsql_ddl, target_ddl
from .conftest import DbTarget, FakeAws, FakeDsql, make_services, new_standin, open_db, with_cutover

pytestmark = pytest.mark.integration

FIRST = InitOptions(forward_cdc_stopped=True)


class Setup:
    def __init__(self, target: DbTarget) -> None:
        self.target = target
        self.schema = f"app_{random.Random().randrange(16**8):08x}"
        db = open_db(target)
        try:
            for statement in target_ddl(target.engine, self.schema):
                db.execute(statement)
            db.commit()
        finally:
            db.close()
        self.dsql = new_standin(*dsql_ddl(self.schema))
        self.aws = FakeAws()

    def init(self, options: InitOptions = FIRST, *, dsql: Any = None, **config: Any) -> tuple[int, str]:
        """init with --verbose (every item and fact), and its screen with every run of spaces and line
        breaks made one space: the screen wraps at 80 columns. ``self.raw`` keeps the screen as printed."""
        out = io.StringIO()
        services = make_services(self.target, aws=self.aws, dsql=dsql or FakeDsql(standin=self.dsql))
        code = run_init(with_cutover(self.target.config(**config)), services, config_label="t.yaml", out=out,
                        options=options, verbose=True)
        self.raw = out.getvalue()
        return code, " ".join(self.raw.split())

    def dsql_sql(self, *statements: str) -> None:
        db = self.dsql()
        try:
            for statement in statements:
                db.execute(statement)
            db.commit()
        finally:
            db.close()

    def target_sql(self, *statements: str) -> None:
        db = open_db(self.target)
        try:
            table = f"{db.dialect.ident(self.schema)}"
            for statement in statements:
                db.execute(statement.replace("{s}", table))
            db.commit()
        finally:
            db.close()

    def drop(self) -> None:
        if self.target.engine == "aurora-mysql":
            self.target_sql("DROP DATABASE IF EXISTS {s}")


@pytest.fixture
def setup(target: DbTarget) -> Any:
    s = Setup(target)
    yield s
    s.drop()


def replicated(setup: Setup) -> str:
    """The mapping item's count of the 3 tables (``tables_text``): MySQL TEXT holds 64 KiB, less
    than DSQL text, so every MySQL table has a length warning."""
    return f"3 replicated ({3 if setup.target.engine == 'aurora-mysql' else 1} with warnings)"


def test_first_init_needs_the_migration_confirmed(setup: Setup) -> None:
    code, text = setup.init(InitOptions())
    assert code == ExitCode.RUNTIME_ERROR and "migration" in text and "--confirm-migration-complete" in text
    code, text = setup.init()
    assert code == ExitCode.OK, text
    assert "✓ migration complete" in text and "row counts match in 3 tables" in text
    # The mapping item counts in status's words (tables_text: infeasible only when there is one).
    assert f"✓ mapping {replicated(setup)} · 0 excluded" in text
    db = open_db(setup.target)
    try:
        cached = load_catalog(db, "dsql")
        db.rollback()
    finally:
        db.close()
    assert cached is not None and f"{setup.schema}.orders" in cached.tables
    assert f"{setup.schema}.orders" in cached.server["known_tables"]


def test_row_count_mismatch_fails_unless_accepted(setup: Setup) -> None:
    setup.dsql_sql(f'INSERT INTO "{setup.schema}".orders (id, qty) VALUES (1, 1), (2, 2), (3, 3)')
    setup.target_sql("INSERT INTO {s}.orders (id, qty) VALUES (1, 1), (2, 2)")
    code, text = setup.init()
    assert code == ExitCode.RUNTIME_ERROR
    assert f"{setup.schema}.orders DSQL 3 target 2 (+1)" in text
    assert "each by a few rows more in DSQL: likely the application's writes since the cut over" in text
    assert "→ accept the counts (verification compares every row later):" in text
    assert "    dfr init --confirm-migration-complete --accept-row-count-mismatch" in setup.raw.splitlines()
    code, text = setup.init(InitOptions(forward_cdc_stopped=True, accept_baseline_mismatch=True))
    assert code == ExitCode.OK and "accepted (--accept-row-count-mismatch)" in text
    db = open_db(setup.target)
    try:
        row = db.fetchone(f"SELECT value_json FROM {db.dialect.meta('status_cache')} WHERE cache_key = 'baseline'")
        db.rollback()
    finally:
        db.close()
    assert row is not None and json.loads(row[0])["accepted_mismatch"] == [f"{setup.schema}.orders"]


def test_stream_created_after_the_cut_over_warns_or_fails_strictly(setup: Setup) -> None:
    cutover = datetime.now(timezone.utc) - timedelta(hours=2)
    setup.aws.cdc = setup.aws.cdc.__class__(**{**setup.aws.cdc.__dict__, "created_at": cutover + timedelta(hours=1)})
    # The Kinesis stream before the cut over, the CDC stream after it: the CDC stream's item.
    kinesis = setup.aws.kinesis
    setup.aws.kinesis = kinesis.__class__(**{**kinesis.__dict__, "created_at": cutover - timedelta(hours=1)})
    code, text = setup.init(baseline={"cutover_at": cutover.isoformat()})
    assert code == ExitCode.OK and "after the cut over" in text
    code, text = setup.init(InitOptions(forward_cdc_stopped=True, strict=True), baseline={"cutover_at": cutover.isoformat()})
    assert code == ExitCode.RUNTIME_ERROR and "after the cut over" in text


def test_both_streams_created_after_the_cut_over_give_one_item(setup: Setup) -> None:
    """One item, the Kinesis stream's, which also offers to set the time (the 2026-12-09 CLI
    benchmark, rank 4). A test of its own: the stream identity init records holds the Kinesis
    stream's creation time, so changing it after a passed init reads as a replaced stream."""
    cutover = datetime.now(timezone.utc) - timedelta(hours=2)
    setup.aws.cdc = setup.aws.cdc.__class__(**{**setup.aws.cdc.__dict__, "created_at": cutover + timedelta(hours=1)})
    kinesis = setup.aws.kinesis
    setup.aws.kinesis = kinesis.__class__(**{**kinesis.__dict__, "created_at": cutover + timedelta(minutes=30)})
    code, text = setup.init(baseline={"cutover_at": cutover.isoformat()})
    assert code == ExitCode.OK and "[cutover_before_stream]" in text and "after the cut over" not in text
    code, text = setup.init(InitOptions(forward_cdc_stopped=True, strict=True), baseline={"cutover_at": cutover.isoformat()})
    assert code == ExitCode.RUNTIME_ERROR and "[cutover_before_stream]" in text


def test_infeasible_tables_fail_unless_allowed(setup: Setup) -> None:
    setup.dsql_sql(f'CREATE TABLE "{setup.schema}".tokens (id uuid PRIMARY KEY, v text)')
    setup.target_sql("CREATE TABLE {s}.tokens (id BIGINT PRIMARY KEY, v TEXT)")
    code, text = setup.init()
    assert code == ExitCode.RUNTIME_ERROR and f"{setup.schema}.tokens:" in text and "--exclude-unsupported-tables" in text
    code, text = setup.init(InitOptions(forward_cdc_stopped=True, allow_infeasible=True))
    assert code == ExitCode.OK and f"✓ mapping {replicated(setup)} · 1 excluded" in text, text
    assert "1 table excluded at init (--exclude-unsupported-tables)" in text
    # run derives the mapping with on_infeasible: fail. It refused the table init had excluded and
    # sent the operator back to init, which passed again: a crash loop under systemd.
    db = open_db(setup.target)
    try:
        state = load_catalogs(with_cutover(setup.target.config()), db, check_triggers=False)
        db.rollback()
    finally:
        db.close()
    assert state.mappings.tables[f"{setup.schema}.tokens"].classification is Classification.EXCLUDED
    assert state.excluded_at_init == (f"{setup.schema}.tokens",)
    # A later init keeps them out without the option.
    code, text = setup.init()
    assert code == ExitCode.OK and "excluded at init" in text, text


def test_no_dsql_table_on_the_target_fails_even_with_allow_infeasible(setup: Setup) -> None:
    """A wrong target.database (or host) connects fine and shows only as every table missing:
    --exclude-unsupported-tables then excluded them all, init passed and run replicated nothing."""
    setup.target_sql("DROP TABLE {s}.orders", "DROP TABLE {s}.users", "DROP TABLE {s}.pairs")
    code, text = setup.init(InitOptions(forward_cdc_stopped=True, allow_infeasible=True))
    assert code == ExitCode.RUNTIME_ERROR, text
    # The remedy is the connection, not leaving the tables out (the flag given is only typed again).
    assert "None of the DSQL tables is on the target: check" in text and "dfr status --tables" not in text
    assert "    dfr config target.host" in setup.raw.splitlines()
    assert ("target.database (now " in text) == (setup.target.engine == "aurora-postgresql")


def test_mysql_datetime_without_fractional_digits_is_one_timestamps_warning(mysql_target: DbTarget) -> None:
    """DSQL now() fills 6 digits; a DATETIME declared without (n) keeps none. With the default
    policy nearly every change to it is dead-lettered: init says so in one item naming the fix."""
    setup = Setup(mysql_target)
    try:
        setup.target_sql("ALTER TABLE {s}.orders MODIFY placed DATETIME")
        code, text = setup.init()
        assert code == ExitCode.OK, text
        assert "! timestamps" in text and f"{setup.schema}.orders.placed (datetime)" in text
        assert "    dfr config set policy.fractional_seconds=round" in setup.raw.splitlines()
        assert "policy.lossy: null" not in text
        assert not any("fractional digits" in line for line in setup.raw.splitlines() if "· mapping" in line)
        code, text = setup.init(policy={"lossy": "null"})
        assert "policy.lossy: null does not cover them (earlier versions wrote NULL)" in text
        code, text = setup.init(policy={"fractional_seconds": "round"})
        assert code == ExitCode.OK and "timestamps" not in text
    finally:
        setup.drop()


def test_later_init_skips_the_baseline_and_survives_a_dsql_outage(setup: Setup) -> None:
    assert setup.init()[0] == ExitCode.OK
    db = open_db(setup.target)
    try:
        d = db.dialect
        db.execute(f"INSERT INTO {d.meta('checkpoint')} (shard_id, sequence_number) VALUES ('shardId-1', '1')")
        db.commit()
    finally:
        db.close()
    setup.dsql_sql(f'INSERT INTO "{setup.schema}".orders (id, qty) VALUES (1, 1)')   # would mismatch now
    code, text = setup.init(InitOptions())
    assert code == ExitCode.OK and "baseline was checked by the first init" in text
    down = FakeDsql()
    down.fail = "connection timed out"
    code, text = setup.init(InitOptions(), dsql=down)
    # After the start run does not need DSQL to start: "could not be checked", not "fix it" (D28).
    assert code == 3 and "cannot connect to Aurora DSQL" in text
    assert setup.raw.splitlines()[1] == "init: DSQL could not be checked; run does not need it to start"
    assert "keeping the DSQL catalog cached at" in text      # the mapping step still ran with the cache
