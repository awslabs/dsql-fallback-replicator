# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``run --dry-run`` (``shadow_cmd.run_shadow``): the start judgement first, then the read and the
conversion, with nothing written.

The plan's reads are patched as ``test_startup_plan.py`` patches them (``patch_plan``); the records
come from a fake Kinesis and go through the real read, conversion and screen. Here: the plan-first
stops (nothing read), what the read finds as items, the exit codes (0, 1, 3), the default and the
``--verbose`` screens (D34), and the JSON, whose earlier keys keep their names and meanings.
"""

from __future__ import annotations

import io
import json
from datetime import timedelta
from typing import Any, Optional

import psycopg
import pytest

from dsql_fallback_replicator.cli import shadow_cmd
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.report import from_json, render_text
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.meta import checkpoint, lease, schema
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.aws import aws_error
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.supervisor.catalog_refresh import CatalogState
from dsql_fallback_replicator.target.dialect import POSTGRESQL

from .catalog_builders import col, snapshot, table
from .cdc_records import change
from .runnable_checks import rendered_problems
from .test_startup_plan import NOW, Aws, Db, client_error, config, patch_plan, started, stored
from .test_startup_report import check_screens, runnable

SERVICE = "/etc/dsql-fallback-replicator/config.yaml"
PG = "aurora-postgresql"
DSQL = snapshot("dsql", "aurora-dsql", table("app.orders", [col("id", "int8", nullable=False), col("qty", "int4")],
                                             ("id",)))
TARGET = snapshot("target", PG, table("app.orders", [col("id", "int8", nullable=False, cast_type="bigint"),
                                                     col("qty", "int4", cast_type="integer")], ("id",)))
# The keys of the document before the report was added (FE2): they keep their names and meanings.
EARLIER_KEYS = {"schema_version", "shards", "records", "seconds", "stopped", "written", "unparseable", "canary",
                "reassembled", "unmapped", "tables", "failure_samples", "failures"}


def test_dry_run_arguments() -> None:
    args = parse_args(["c.yaml", "run", "--dry-run", "--duration", "30", "--max-records", "500", "--json"])
    assert (args.dry_run, args.duration, args.max_records, args.as_json) == (True, 30.0, 500, True)


def catalog() -> CatalogState:
    return CatalogState(DSQL, TARGET, derive_mappings(DSQL, TARGET, MappingConfig(), PG))


def order(pk: int, qty: Any, *, ts: int = 500) -> bytes:
    return change("app.orders", "u", {"id": pk, "qty": qty}, ts, tx=f"tx{pk}")


class ReadDb(Db):
    """The replicator's account's connection: the plan's reads are patched; the dry run reads the
    checkpoints and the watermarks (none here), and must never write or commit."""

    dialect = POSTGRESQL

    def __init__(self) -> None:
        super().__init__()
        self.read: list[str] = []

    def fetchall(self, sql: str, params: Any = ()) -> list[Any]:
        self.read.append(sql)
        return []

    def fetchone(self, sql: str, params: Any = ()) -> Any:
        self.read.append(sql)
        return None


class DryServices(Services):
    def __init__(self, kinesis: FakeKinesis, *, tmp_path: Any, aws: Optional[Aws] = None,
                 error: Optional[BaseException] = None) -> None:
        super().__init__(aws=aws or Aws(), resolver=None, state_dir=tmp_path,  # type: ignore[arg-type]
                         kinesis_factory=lambda cfg: kinesis)
        self.error = error
        self.opened: list[ReadDb] = []

    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        assert not admin, "the dry run connects as the replicator's account"
        if self.error is not None:
            raise self.error
        db = ReadDb()
        self.opened.append(db)
        return db


def kinesis(*payloads: bytes) -> FakeKinesis:
    stream = FakeKinesis(1, created_at=NOW - timedelta(days=60), now=lambda: NOW)
    for payload in payloads:
        stream.put(payload)
    return stream


def dry_run(cfg: ReplicatorConfig, services: DryServices, *, as_json: bool = False, verbose: bool = False,
            records: int = 1000) -> tuple[int, str]:
    out = io.StringIO()
    code = shadow_cmd.run_shadow(cfg, services, seconds=120, records=records, out=out, as_json=as_json,
                                 clock=lambda: 0.0, sleep=lambda seconds: None, verbose=verbose,
                                 config_label=SERVICE, now=NOW)
    for db in services.opened:
        assert db.written == [] and db.commits == 0 and db.closed, "the dry run wrote, or left its connection open"
    return code, out.getvalue()


def screens(cfg: ReplicatorConfig, payloads: tuple[bytes, ...], tmp_path: Any, **plan: Any) -> tuple[int, str, str]:
    """The default and the --verbose screen of one dry run (each on a fresh stream of ``payloads``)."""
    texts = []
    for verbose in (False, True):
        code, text = dry_run(cfg, DryServices(kinesis(*payloads), tmp_path=tmp_path, aws=plan.get("aws")),
                             verbose=verbose)
        assert runnable(rendered_problems(text)) == [], text
        assert max(len(line) for line in text.splitlines() if not line.startswith("dsql-")) <= 80, text
        texts.append(text)
    return code, texts[0], texts[1]


def report_of(cfg: ReplicatorConfig, payloads: tuple[bytes, ...], tmp_path: Any) -> Any:
    code, text = dry_run(cfg, DryServices(kinesis(*payloads), tmp_path=tmp_path), as_json=True)
    document = json.loads(text)
    assert document["exit_code"] == code
    return from_json(document)


# --------------------------------------------------------------------------- the screens (D34)


def test_a_dry_run_that_passes_says_when_to_start(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))
    code, default, verbose = screens(cfg, (order(1, 10), order(2, 20)), tmp_path)
    assert code == 0
    # F17 (the 2026-12-07 output review): real plurals, one start item, one Kinesis line, times
    # to the minute and the retention as 168h; one blank line before next: (R-D of the 2026-12-08
    # output batch).
    # The 2026-12-18 redesign: no More: line, the [host] tag; no title for the service's configuration.
    assert default == """\
dry run passed;
2 records from 1 shard in 0s (stopped: caught up), nothing was written

next: [host] start replication before 2026-12-09 07:54 UTC (in 6d 22h):
    dfr start
"""
    assert verbose == """\
dry run passed;
2 records from 1 shard in 0s (stopped: caught up), nothing was written
  ✓ conversion      2 records of 1 table converted, none failed
  ✓ restarts        no restart stop
  ✓ _dfr_meta       schema version 3
  ✓ replication     not frozen by rollback
  ✓ init            passed at 2026-12-02 07:00 UTC
  ✓ Kinesis stream  dfr-cdc ACTIVE, retention 168h
  ✓ stream identity
                    str-abc123 to dfr-cdc, as init recorded it
  ✓ configuration   as init checked it
  · target          the cluster is not recorded yet: the first init that
                    passes records it [target_unrecorded]
  ✓ mapping         1 replicated · 0 excluded
  ✓ dead letters    0 pending (threshold 10)
  ✓ start           dfr start would start replication

  table                          converted failed skipped would apply  older
  app.orders                             2      0       0           2      0
  unparseable 0 · canary 0 · chunked reassembled 0
  'older' rows would be skipped by last-writer-wins: the target already has
  a newer change; UNIQUE and constraint errors only appear when writing

  reads from    5m before cutover_at 2026-12-02 08:00 UTC (baseline.start:
                at-timestamp)
  start before  2026-12-09 07:54 UTC (in 6d 22h; Kinesis retention 168h)
  tables        1 replicated · 0 excluded

next: [host] start replication before 2026-12-09 07:54 UTC (in 6d 22h):
    dfr start
"""


def test_what_the_read_found_is_on_the_default_screen_and_the_samples_with_verbose(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))
    payloads = (order(1, 10), order(2, "not a number"), b"{not json", change("other.table", "u", {"id": 1}, 600))
    code, default, verbose = screens(cfg, payloads, tmp_path)
    assert code == 1
    # The 2026-12-18 redesign: one row each (Check.short), then one next:, the first blocker's
    # step; no screen points to --verbose and none cites the guide (the applied defaults).
    assert default == """\
dry run failed: 2 items block it;
4 records from 1 shard in 0s (stopped: caught up), nothing was written
  ✗ 1 record did not convert in app.orders (decode_failed 1)
  ✗ 1 record is not a CDC record the replicator can read
  ! records of 1 table the DSQL catalog cache does not know (other.table 1)

next: [host] read what to do:
    dfr help conversion_failed
"""
    assert "--verbose" not in default and "runbook" not in default
    # The full notes, with their citations, are the full rendering's (--verbose, the record).
    flat = " ".join(verbose.split())
    assert shadow_cmd.CONVERSION_NOTE in flat and shadow_cmd.UNPARSEABLE_NOTE in flat
    assert shadow_cmd.UNMAPPED_NOTE in flat
    lines = verbose.splitlines()
    first = lines.index("  ✗ conversion      1 record did not convert in app.orders (decode_failed 1)")
    assert lines[first + 1:first + 6] == [
        "                    [conversion_failed]",                     # the code wraps alone (V2-06)
        "                    app.orders decode_failed: column qty: int4 value has",
        "                    JSON type str (shard shardId-000000000000, sequence",
        "    49000000000000000000000000000000000000000000000000000003,",   # too long at 20: indent 4 (G06-F10)
        "                    key sha256 d4735e3a265e16ee)"]
    assert "                    envelope_invalid: record is not valid JSON: Expecting" in lines
    assert "    failed decode_failed: 1" in lines and "  not in the DSQL catalog: other.table (1)" in lines
    assert "  unparseable 1 · canary 0 · chunked reassembled 0" in lines
    assert "not a number" not in default + verbose and "next:" not in verbose


def test_records_that_do_not_convert_block_and_say_what_to_fix(monkeypatch: pytest.MonkeyPatch,
                                                                tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))
    code, default, verbose = screens(cfg, (order(1, 10), order(2, "not a number")), tmp_path)
    assert code == 1
    lines = default.splitlines()
    assert lines[:2] == ["dry run failed: 1 item blocks it;",
                         "2 records from 1 shard in 0s (stopped: caught up), nothing was written"]
    # One row, one next: (the help of its code: what to fix, and how to accept them).
    assert lines[2:] == ["  ✗ 1 record did not convert in app.orders (decode_failed 1)", "",
                         "next: [host] read what to do:", "    dfr help conversion_failed"]
    assert "[conversion_failed]" in verbose                 # the [code] is --verbose's and the record's
    assert "    dfr run --dry-run --duration 2m" in verbose and "More:" not in default
    # The full rendering keeps the item's own remedy, so no next: there (one next: either way).
    assert "next:" not in verbose
    # The samples are details: with --verbose, at the item, without the value.
    assert "sequence" not in default and "(shard shardId-000000000000, sequence" in verbose
    assert "not a number" not in default + verbose
    assert "    failed " in verbose


def test_records_that_are_not_cdc_records_block(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))
    code, default, verbose = screens(cfg, (order(1, 10), b"{not json"), tmp_path)
    assert code == 1
    assert default.splitlines()[2:] == ["  ✗ 1 record is not a CDC record the replicator can read", "",
                                        "next: [host] read what to do:", "    dfr help unparseable"]
    # The guide's section is the full rendering's (--verbose, the record), not the screen's.
    assert "runbook" not in default and "(runbook, Dead letters)" in " ".join(verbose.split())
    at = verbose.splitlines().index("  ✗ records         1 record is not a CDC record the replicator can read")
    assert verbose.splitlines()[at + 1] == "                    [unparseable]"


def test_records_of_tables_the_catalog_cache_does_not_know_need_a_look(monkeypatch: pytest.MonkeyPatch,
                                                                       tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))
    code, default, verbose = screens(cfg, (order(1, 10), change("other.table", "u", {"id": 1}, 600, tx="x")),
                                     tmp_path)
    assert code == 0
    assert default.startswith("dry run passed: 1 item needs a look;\n2 records from 1 shard in 0s")
    assert "  ! records of 1 table the DSQL catalog cache does not know (other.table 1)" in default.splitlines()
    assert "[unmapped_tables]" not in default and "runbook" not in default
    assert "(runbook, Adding and excluding tables)" in " ".join(verbose.split()) and "[unmapped_tables]" in verbose
    # Nothing blocks: the screen's one next: is the plan's, start replication (the item's help is
    # the next: only of a screen without one).
    assert default.count("next:") == 1 and "next: [host] start replication before" in default
    assert "dfr help unmapped_tables" not in default


def test_no_record_read_needs_a_look(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))
    code, default, verbose = screens(cfg, (), tmp_path)
    assert code == 0
    assert default == """\
dry run passed: 1 item needs a look;
0 records from 1 shard in 0s (stopped: caught up), nothing was written
  ! CDC records  no CDC record was read: the conversion of your tables was
                 not checked
                 → write a test row in DSQL, then run the dry run again:
    dfr run --dry-run --duration 2m

next: [host] start replication before 2026-12-09 07:54 UTC (in 6d 22h):
    dfr start
"""
    assert "  ✓ conversion" not in verbose and "[no_records]" in verbose


def test_each_row_is_one_line_however_many_tables() -> None:
    """A row is one line (conventions §2): the names give way to their count when they do not fit;
    the item's detail keeps every name and code (--verbose, --json)."""
    names = [f"warehouse_schema.inventory_movements_{n}" for n in range(4)]
    doc = {"tables": {name: {"converted": 1, "failed": {"decode_failed": 2}} for name in names},
           "failure_samples": [], "unparseable": 0, "unmapped": {name: 3 for name in names}, "records": 12}
    conversion, tables = shadow_cmd.conversion_checks(doc)
    assert conversion.short == "8 records did not convert in 4 tables"
    assert tables.short == "records of 4 tables the DSQL catalog cache does not know"
    assert names[0] in conversion.detail and names[0] in tables.detail
    assert conversion.step is not None and [c.text for c in conversion.step[1]] == ["dfr help conversion_failed"]
    assert tables.step is not None and [c.text for c in tables.step[1]] == ["dfr help unmapped_tables"]
    # The code and the remedy as before (--json, the record).
    assert (conversion.code, [c.text for c in conversion.commands]) == ("conversion_failed",
                                                                        ["dfr run --dry-run --duration 2m"])


def test_only_records_of_excluded_tables_did_not_check_the_conversion(monkeypatch: pytest.MonkeyPatch,
                                                                     tmp_path: Any) -> None:
    cfg = config()
    excluded = CatalogState(DSQL, TARGET, derive_mappings(DSQL, TARGET, MappingConfig(exclude_tables=["app.orders"]),
                                                          PG))
    patch_plan(monkeypatch, stored(cfg), catalog=(excluded, []))
    code, default, _ = screens(cfg, (order(1, 10),), tmp_path)
    assert code == 0 and "no CDC record of a replicated table was read (1 read)" in default


# --------------------------------------------------------------------------- the plan first


def test_without_dfr_meta_it_stops_before_reading(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    missing = schema.StateStoreVersionError("_dfr_meta does not exist on the target")
    patch_plan(monkeypatch, stored(cfg), schema_error=missing)
    stream = kinesis(order(1, 10))
    code, text = dry_run(cfg, DryServices(stream, tmp_path=tmp_path))
    assert code == 1 and stream.calls == {}
    assert text.startswith("dry run failed: 1 item blocks it; nothing was read or written\n  ✗ _dfr_meta")
    assert runnable(rendered_problems(text)) == []
    # Its [code] and the later step are --verbose's and the record's (the 2026-12-18 redesign).
    code, text = dry_run(cfg, DryServices(kinesis(order(1, 10)), tmp_path=tmp_path), verbose=True)
    assert "[state_store]" in text and "    dfr init\nthen: start replication:\n    dfr start" in text      # init asks: last of its block
    assert runnable(rendered_problems(text)) == []


def test_a_frozen_target_stops_before_reading(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    frozen = lease.LeaseState(None, None, None, None, None, 60, 0, NOW, "ops", "drill")
    patch_plan(monkeypatch, started(cfg, lease=frozen), catalog=(catalog(), []))
    stream = kinesis(order(1, 10))
    code, text = dry_run(cfg, DryServices(stream, tmp_path=tmp_path), verbose=True)     # with its [code]
    assert code == 1 and stream.calls == {}
    assert "[frozen]" in text and "nothing was read or written" in text and "next:" not in text


def test_kinesis_refused_stops_before_reading(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))
    denied = Aws(aws_error(client_error("AccessDeniedException"), "Kinesis stream x", kinesis=True))
    stream = kinesis(order(1, 10))
    code, text = dry_run(cfg, DryServices(stream, tmp_path=tmp_path, aws=denied), verbose=True)   # its [code]
    assert code == 1 and stream.calls == {}
    assert "[kinesis_denied]" in text and "    cd ~/dfr-setup && ./dfr-run prepare" in text
    assert runnable(rendered_problems(text)) == []


def test_kinesis_out_of_reach_in_the_plan_could_not_check(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))
    throttled = Aws(aws_error(client_error("LimitExceededException"), "Kinesis stream x", kinesis=True))
    stream = kinesis(order(1, 10))
    code, text = dry_run(cfg, DryServices(stream, tmp_path=tmp_path, aws=throttled), verbose=True)  # its [code]
    assert code == 3 and stream.calls == {}
    assert text.startswith("dry run cannot tell: ") and "[kinesis_unreachable]" in text
    # The remedy is the dry run again, not replication's state.
    assert "    dfr run --dry-run --duration 2m" in text and "dfr status" not in text
    assert "try the dry run again in a minute" in " ".join(text.split())


def test_no_catalog_stops_before_reading(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    from dsql_fallback_replicator.apply import replication

    cfg = config()
    empty = replication.CatalogCacheEmpty("the DSQL catalog cache is empty",
                                          action="init stores it; then start replication")
    patch_plan(monkeypatch, stored(cfg), catalog=(None, [empty]))
    stream = kinesis(order(1, 10))
    code, text = dry_run(cfg, DryServices(stream, tmp_path=tmp_path), verbose=True)     # with its [code]
    assert code == 1 and stream.calls == {}
    assert "[catalog_empty]" in text and "    dfr init\n" in text     # S28: it asks the migration question
    assert "`" not in text


def test_a_plan_that_blocks_still_reads_and_shows_the_same_judgement(monkeypatch: pytest.MonkeyPatch,
                                                                     tmp_path: Any) -> None:
    """Dead letters at the threshold (10 by default) block the start: the dry run still reads, and
    ends with the item ``dfr run --check`` shows, its commands included."""
    cfg = config()
    patch_plan(monkeypatch, started(cfg, dead_letters=12), catalog=(catalog(), []))
    code, default, verbose = screens(cfg, (order(1, 10),), tmp_path)
    assert code == 1
    assert default == """\
dry run failed: 1 item blocks it;
1 record from 1 shard in 0s (stopped: caught up), nothing was written
  ✗ dead letters  12 dead-letter records are pending (threshold 10)
                  → list them, fix the cause, then replay them and start
                    replication (runbook, Dead letters):
    dfr admin dlq
"""
    assert "  ✓ conversion      1 record of 1 table converted, none failed" in verbose
    # The item's later steps and its [code] are --verbose's and the record's (the 2026-12-18 redesign).
    assert "[dlq_threshold]" in verbose and "    dfr admin dlq replay --all" in verbose.splitlines()


def test_init_not_passed_blocks_after_the_conversion(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg, init=None), catalog=(catalog(), []))
    code, default, verbose = screens(cfg, (order(1, 10),), tmp_path)
    assert code == 1 and "[init_not_passed]" in verbose and "1 record from 1 shard" in default


# --------------------------------------------------------------------------- out of reach, refused


def test_the_target_out_of_reach_could_not_check(tmp_path: Any) -> None:
    error = TargetUnavailable("cannot connect to the target app-fallback.cluster-x:5432/postgres as dfr_run",
                              why="connection timeout expired")
    code, text = dry_run(config(), DryServices(kinesis(), tmp_path=tmp_path, error=error), verbose=True)
    assert code == 3
    assert text.splitlines()[0] == "dry run cannot tell: the target does not answer"
    assert "[target_unreachable]" in text and "    dfr run --dry-run --duration 2m" in text
    assert runnable(rendered_problems(text)) == []


def test_a_refused_login_blocks(tmp_path: Any) -> None:
    error = ReplicatorError("cannot connect to the target app-fallback.cluster-x:5432/postgres as dfr_run",
                            why='password authentication failed for user "dfr_run"')
    code, text = dry_run(config(), DryServices(kinesis(), tmp_path=tmp_path, error=error), verbose=True)
    assert code == 1
    assert text.startswith("dry run failed: 1 item blocks it; nothing was read or written\n")
    assert "[target_login]" in text and "    dfr config target.credentials" in text


def test_kinesis_out_of_reach_while_reading_could_not_check(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))
    stream = kinesis(order(1, 10))
    stream.throttle(1000)
    code, text = dry_run(cfg, DryServices(stream, tmp_path=tmp_path), verbose=True)     # with its [code]
    assert code == 3
    assert text.splitlines()[0] == "dry run cannot tell: Kinesis does not answer"
    assert "[kinesis_unreachable]" in text and "    dfr run --dry-run --duration 2m" in text
    stream = kinesis(order(1, 10))
    stream.throttle(1000)
    code, text = dry_run(cfg, DryServices(stream, tmp_path=tmp_path), as_json=True)
    assert (code, json.loads(text)["stopped"]) == (3, "out of reach")


def test_the_connection_lost_while_reading_could_not_check(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))

    def lost(db: Any) -> Any:
        raise psycopg.OperationalError("server closed the connection unexpectedly")

    monkeypatch.setattr(checkpoint, "load_progress", lost)
    code, text = dry_run(cfg, DryServices(kinesis(order(1, 10)), tmp_path=tmp_path))
    assert code == 3 and text.startswith("dry run cannot tell: the target does not answer")
    # The JSON does not say the read caught up: an outage stopped it.
    code, text = dry_run(cfg, DryServices(kinesis(order(1, 10)), tmp_path=tmp_path), as_json=True)
    document = json.loads(text)
    assert (code, document["stopped"], document["exit_code"]) == (3, "out of reach", 3)


# --------------------------------------------------------------------------- JSON


def test_the_json_keeps_the_earlier_keys_and_adds_the_report(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    patch_plan(monkeypatch, stored(cfg), catalog=(catalog(), []))
    payloads = (order(1, 10), order(2, "not a number"), b"{not json",
                change("other.table", "u", {"id": 1}, 600, tx="x"))
    code, text = dry_run(cfg, DryServices(kinesis(*payloads), tmp_path=tmp_path), as_json=True)
    document = json.loads(text)
    assert code == 1 and EARLIER_KEYS <= set(document)
    assert (document["schema_version"], document["shards"], document["records"], document["stopped"],
            document["written"], document["unparseable"], document["unmapped"], document["failures"]) == \
        (1, 1, 4, "caught up", 0, 1, {"other.table": 1}, 2)
    orders = document["tables"]["app.orders"]
    assert (orders["converted"], orders["would_apply"], orders["older_than_target"], sum(orders["failed"].values())) \
        == (1, 1, 0, 1)
    assert {s["table"] for s in document["failure_samples"]} == {"app.orders", "-"}
    assert "not a number" not in text
    # The report's keys are there too, and read back.
    assert document["command"] == "dry run" and document["exit_code"] == 1 and document["ok"] is False
    assert [item["code"] for item in document["items"] if item["mark"] in ("fail", "warn")] == [
        "conversion_failed", "unparseable", "unmapped_tables"]
    # The screen's rows and steps are the screen's: the items keep their keys, never a short.
    looked = [item for item in document["items"] if item["mark"] in ("fail", "warn")]
    assert all("short" not in item and "step" not in item for item in looked)
    assert "dfr help" not in json.dumps(document["items"])
    assert document["data"]["plan"]["started"] is False
    report = from_json(document)
    assert render_text(report) == render_text(report_of(cfg, payloads, tmp_path))
    check_screens(report)


def test_the_json_of_a_stop_before_reading(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = config()
    frozen = lease.LeaseState(None, None, None, None, None, 60, 0, NOW, "ops", "drill")
    patch_plan(monkeypatch, started(cfg, lease=frozen), catalog=(catalog(), []))
    code, text = dry_run(cfg, DryServices(kinesis(), tmp_path=tmp_path), as_json=True)
    document = json.loads(text)
    assert code == 1 and EARLIER_KEYS <= set(document)
    assert (document["stopped"], document["records"], document["tables"], document["written"]) == \
        ("before reading", 0, {}, 0)
