# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The resync's screens (§3.16, D34, D45, A8): the preview and the end, by default only what to
know or do, everything with --verbose, and every printed command runs as printed (D108).

Each screen is built by a pure function from what the command read: these tests feed it rows.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from dsql_fallback_replicator.cli import admin_tables
from dsql_fallback_replicator.cli.admin_tables import Plan, TablePlan, Words
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.output import copy_marker
from dsql_fallback_replicator.cli.report import render_json, render_text
from dsql_fallback_replicator.config.model import MappingConfig
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.meta.snapshot_progress import Progress
from dsql_fallback_replicator.snapshot.snapshot import TableResult

from .catalog_builders import col, snapshot, table, unique
from .runnable_checks import problems, rendered_problems

PG = "aurora-postgresql"
STARTED = datetime(2026, 12, 1, 5, 12, tzinfo=timezone.utc)
ORDERS = table("app.orders", [col("id", "int8", nullable=False), col("note", "text")], ("id",))
AUDIT = table("app.audit", [col("tenant_id", "int4", nullable=False), col("id", "int8", nullable=False),
                            col("what", "text")], ("tenant_id", "id"))
TARGET_AUDIT = table("app.audit", [col("id", "int8", nullable=False), col("what", "text")], ("id",))
MAPPINGS = derive_mappings(snapshot("dsql", "aurora-dsql", ORDERS, AUDIT),
                           snapshot("target", PG, ORDERS, TARGET_AUDIT), MappingConfig(), PG)


def screen(report: Any, *, verbose: bool = False) -> list[str]:
    text = render_text(report, verbose=verbose, title=bool(report.config))
    assert rendered_problems(text) == [], text
    return text.splitlines()


# --------------------------------------------------------------------------- the end


def test_a_table_line_keeps_held_rows_and_dead_letters_apart_from_kept() -> None:
    done = TableResult("app.orders", upserted=575, written=573, deleted=2, delete_skipped=1, kept=3, seconds=3.2)
    assert admin_tables.resync_line(done) == (
        "  app.orders  573 rows copied · 2 deleted · 3 kept (run changed them later) · 3s")
    # A5: three rows a UNIQUE value still blocks are held, never "kept"; a tombstone that failed is a dead letter.
    held = TableResult("app.users", upserted=10, written=7, held=3, delete_dead_letters=1, seconds=1)
    assert admin_tables.resync_line(held) == (
        "  app.users  7 rows copied · 0 deleted · 1s · 3 rows held · 1 dead letter")
    assert done.complete and not held.complete
    assert not TableResult("t", dead_letters=1).complete and TableResult("t", kept=5).complete


def test_the_end_screen_shows_only_the_tables_with_rows_not_on_the_target() -> None:
    equal = TableResult("app.orders", upserted=1_000_004, written=1_000_004, kept=12, seconds=182)
    held = TableResult("app.users", upserted=10, written=7, held=3, dead_letters=1, seconds=1)
    report = admin_tables.resync_report([equal, held], every=True)
    assert screen(report) == [
        "resync done: 1 table equals DSQL as of its read;",
        "1 table has rows not on the target yet",
        "  ! app.users  3 rows held (a UNIQUE value is still taken on the target; run",
        "               retries them) · 1 dead letter [resync_incomplete]",
        "               → see them, fix the cause, then replay the dead letter:",
        copy_marker(2, indent=2),                       # one block to copy (R-A)
        "    dfr status --verbose",
        "    dfr admin dlq",
        copy_marker(None, indent=2)]
    assert screen(report, verbose=True) == [
        "resync done: 1 table equals DSQL as of its read;",
        "1 table has rows not on the target yet",
        "  ✓ app.orders  1,000,004 rows copied · 0 deleted · 12 kept (run changed",
        "                them later) · 3m 2s",
        "  ! app.users   3 rows held (a UNIQUE value is still taken on the target;",
        "                run retries them) · 1 dead letter [resync_incomplete]",
        "                7 rows copied · 0 deleted · 1s",
        "                → see them, fix the cause, then replay the dead letter:",
        copy_marker(2, indent=2),
        "    dfr status --verbose",
        "    dfr admin dlq",
        copy_marker(None, indent=2),
        "",
        "  meanwhile  run applies the changes made after each table's read"]
    # No ✓ verdict with a held row (D45), and no next: verify while rows are missing.
    assert report.next == () and "equal DSQL" not in report.verdict_line.split(";")[1]


def test_the_end_screen_of_equal_tables_names_the_verification() -> None:
    equal = TableResult("app.orders", upserted=1_000_004, written=1_000_004, seconds=182)
    assert admin_tables.resync_summary([equal], every=False) == [
        "resync done: 1 table equals DSQL as of its read", "", "next: check it:",      # a blank before next: (R-D)
        "    dfr verify --tables app.orders"]
    two = [equal, TableResult("app.lines", written=3, seconds=1)]
    assert admin_tables.resync_summary(two, every=True)[-2:] == ["next: check them:", "    dfr verify"]
    # Tables the interrupted resync had finished count as equal, and are named with --verbose.
    report = admin_tables.resync_report([equal], every=False, skipped=["app.lines"])
    assert report.verdict_line == "resync done: 2 tables equal DSQL as of their read"
    assert "  · app.lines   done in the interrupted resync" in screen(report, verbose=True)
    assert "app.lines" not in "\n".join(screen(report)[:1])
    assert report.next[0].text == "dfr verify --tables app.orders,app.lines"


@pytest.mark.parametrize(("result", "note", "commands"), [
    (TableResult("app.u", held=2), "see them; run writes them once the value is free", ["dfr status --verbose"]),
    (TableResult("app.u", delete_dead_letters=2), "see them and fix the cause, then replay the dead letters",
     ["dfr admin dlq"]),
])
def test_held_rows_alone_or_dead_letters_alone_get_their_own_remedy(result: TableResult, note: str,
                                                                     commands: list[str]) -> None:
    item = admin_tables.resync_report([result], every=False).checks[0]
    assert (item.state, item.action, [c.text for c in item.commands], item.code) == (
        "warn", note, commands, "resync_incomplete")


# --------------------------------------------------------------------------- the preview


def plan(*tables: TablePlan, live: bool = True, adopted: bool = False) -> Plan:
    return Plan(list(tables), "a1b2c3d4e5f6", adopted, live, "ssm-user")


def orders(row: Progress | None = None, **kwargs: Any) -> TablePlan:
    return TablePlan(ORDERS, MAPPINGS.tables["app.orders"], row, dsql_count=1_000_004, target_count=999_990, **kwargs)


def interrupted(phase: str = "upsert", cursor: Any = ("500000",)) -> Progress:
    return Progress("app.orders", phase, list(cursor) if cursor else None, 500_000, 0, STARTED, STARTED, None,
                    "r1", "ssm-user", "fp")


def test_the_preview_of_one_table_says_what_it_replaces_and_hides_the_counts() -> None:
    report = admin_tables.preview_report(plan(orders()), Words("app.orders"), config="/etc/dsql-fallback-replicator/"
                                                                                       "config.yaml")
    # The overwrite on the default screen, where the guide's caution box is (CRIT-05); the
    # counts with --verbose.
    assert screen(report) == [
        "resync would replace app.orders with DSQL's rows (about 1,000,004 rows);",
        "run keeps running",
        "  ! overwrites  every column takes DSQL's value, NULLs included, and the",
        "                target rows DSQL lacks are deleted: only when DSQL holds the",
        "                right data",
        "                (getting started, When verification reports differences)",
        "",
        "next: overwrite app.orders on the target, confirmed:",
        "    dfr admin resync --tables app.orders --yes",
        "",
        "More: dfr admin resync --tables app.orders --verbose"]
    verbose = screen(report, verbose=True)
    assert verbose[:2] == ["dfr 0.1.0 admin resync: /etc/dsql-fallback-replicator/config.yaml",
                           "resync would replace app.orders with DSQL's rows (about 1,000,004 rows);"]
    assert "  · app.orders  DSQL 1,000,004 rows · target 999,990 rows" in verbose
    assert any(line.startswith("  what it does  for each table it replaces") for line in verbose)
    assert "  reads         5,000 DSQL rows at a time, written 1,000 per target transaction" in " ".join(
        line.strip() if line.startswith("                ") else line for line in verbose)   # wrapped at 76
    document = render_json(report)
    assert document["data"]["estimates"] == {"app.orders": 1_000_004} and document["data"]["dry_run"] is True


def test_a_table_of_one_row_is_about_1_row() -> None:
    """No "1 rows" (STYLE rule 3, the 2026-12-07 output review): the verdict and, with --verbose,
    the table's counts."""
    one = TablePlan(ORDERS, MAPPINGS.tables["app.orders"], None, dsql_count=1, target_count=1)
    report = admin_tables.preview_report(plan(one), Words("app.orders"), config="")
    assert screen(report)[:2] == ["resync would replace app.orders with DSQL's rows (about 1 row);", "run keeps running"]
    assert any(line.endswith("DSQL 1 row · target 1 row") for line in screen(report, verbose=True))


def test_the_preview_re_types_every_option_given() -> None:
    words = Words("app.orders,app.audit", chunk_rows=1000, restart=True)
    report = admin_tables.preview_report(plan(orders()), words, config="")
    assert [c.text for c in report.next] == ["dfr admin resync --tables app.orders,app.audit --chunk-rows 1000 "
                                             "--restart --yes"]
    assert report.more_command is not None and report.more_command.text == (
        "dfr admin resync --tables app.orders,app.audit --chunk-rows 1000 --restart --verbose")
    every = admin_tables.preview_report(plan(orders(), live=False), Words(None), config="")
    assert every.next[0].text == "dfr admin resync --all --yes"
    assert every.verdict_line.endswith("run is not running: it applies the changes made meanwhile when it starts")


def test_a_table_it_resumes_is_an_item_with_the_command_to_start_it_over() -> None:
    report = admin_tables.preview_report(plan(orders(interrupted(), resume=True)), Words(None), config="")
    assert screen(report)[6:10] == [
        "  ! app.orders  an interrupted resync (started 2026-12-01 05:12 UTC by",
        "                ssm-user, upsert phase) is resumed after key 500000",
        "                → to reload it from the start instead:",
        "    dfr admin resync --tables app.orders --restart"]
    deletes = admin_tables.preview_report(plan(orders(interrupted("delete", ["7"]), resume=True)), Words(None),
                                          config="")
    assert "is resumed in its delete phase" in deletes.checks[1].detail


def test_a_table_it_reloads_from_the_start_says_why() -> None:
    reasons = ["a checkpoint reset at 2026-12-02 01:10 UTC happened since"]
    report = admin_tables.preview_report(plan(orders(interrupted(), blockers=reasons)), Words(None), config="")
    assert screen(report)[6:9] == [
        "  ! app.orders  an interrupted resync (2026-12-01 05:12 UTC, upsert phase)",
        "                is not resumed: a checkpoint reset at 2026-12-02 01:10 UTC",
        "                happened since; app.orders is reloaded from the start"]
    # --restart: the operator asked; a note with --verbose only.
    restarted = admin_tables.preview_report(plan(orders(interrupted())), Words(None, restart=True), config="")
    assert [c.state for c in restarted.checks] == ["warn", "info", "info"] and restarted.checks[1].verbose


def test_tables_the_interrupted_resync_finished_are_skipped_and_said_with_verbose() -> None:
    lines = TablePlan(ORDERS, MAPPINGS.tables["app.orders"], None, skip=True)
    report = admin_tables.preview_report(plan(orders(), lines, adopted=True), Words(None), config="")
    assert report.verdict_line.startswith("resync would replace app.orders with DSQL's rows (about 1,000,004 rows; "
                                          "1 more done by the interrupted resync)")
    assert "done in the interrupted resync" in "\n".join(screen(report, verbose=True))
    assert report.data["skipped"] == ["app.orders"] and report.data["adopted"] is True


# --------------------------------------------------------------------------- A8


class IndexDsql:
    """``pg_indexes`` as DSQL answers it, for ``dsql_rows.index_leads``."""

    def __init__(self, definitions: list[str] | None) -> None:
        self.definitions = definitions

    def fetchall(self, sql: str, params: Any = None) -> list[tuple[str]]:
        assert "pg_indexes" in sql and params == ("app", "audit")
        if self.definitions is None:
            raise RuntimeError("relation pg_indexes does not exist")
        return [(d,) for d in self.definitions]

    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        pass


def composite(definitions: list[str] | None, info: Any = AUDIT) -> Any:
    session: Any = type("S", (), {"dsql": IndexDsql(definitions)})()
    return admin_tables.composite_check(session, info, MAPPINGS.tables["app.audit"], target_count=200_000,
                                        chunk_rows=5000)


def test_a_composite_key_table_without_an_index_on_the_target_key_gets_the_optional_index() -> None:
    check = composite(['CREATE UNIQUE INDEX audit_pkey ON app.audit USING btree_index (tenant_id, id)'])
    assert check is not None and check.state == "warn"
    report = admin_tables.preview_report(plan(TablePlan(AUDIT, MAPPINGS.tables["app.audit"], None,
                                                        dsql_count=200_000, target_count=200_000,
                                                        composite=check)), Words("app.audit"), config="")
    # S39: the read-only DSQL shell refuses the index, so the remedy is printed with --write.
    assert screen(report)[6:16] == [
        "  ! app.audit   its DSQL key starts with tenant_id, so the delete phase",
        "                reads the whole DSQL table for each 5,000 target keys (about",
        "                40 reads)",
        "                → an index on the target's key avoids that (optional):",
        copy_marker(2, indent=2),                       # the wrapped command is 2 lines to copy (R-A)
        "    dfr shell dsql --write -c \\",
        '      "CREATE INDEX ASYNC dfr_audit_id ON app.audit (id)"',
        copy_marker(None, indent=2),
        "",
        "next: overwrite app.audit on the target, confirmed:"]
    # It passes the shell-write check with no tolerance line (S39, §3.9), and the screen fits 76.
    assert [c.text for c in check.commands] == ['dfr shell dsql --write -c "CREATE INDEX ASYNC dfr_audit_id ON '
                                                'app.audit (id)"']
    assert problems(check.commands, tolerate=()) == []
    assert rendered_problems("\n".join(screen(report)), strict_width=True, tolerate=()) == []
    # DSQL cannot say: the advice stays (it is optional).
    assert composite(None) is not None
    # An empty target: the delete phase has no target key to look up, nothing to advise.
    session: Any = type("S", (), {"dsql": IndexDsql([])})()
    assert admin_tables.composite_check(session, AUDIT, MAPPINGS.tables["app.audit"], target_count=0,
                                        chunk_rows=5000) is None


@pytest.mark.parametrize("definitions", [
    ["CREATE INDEX dfr_audit_id ON app.audit USING btree_index (id) INCLUDE (what)"],
    ['CREATE INDEX x ON app.audit USING btree_index ("id", tenant_id)'],
])
def test_an_index_on_the_target_key_needs_no_advice(definitions: list[str]) -> None:
    assert composite(definitions) is None


def test_a_dsql_unique_constraint_on_the_target_key_needs_no_advice_and_a_key_that_starts_with_it_neither() -> None:
    with_unique = table("app.audit", list(AUDIT.columns), AUDIT.pk, unique=(unique("audit_id", "id"),))
    assert composite([], with_unique) is None
    starts = table("app.audit", list(AUDIT.columns), ("id", "tenant_id"))
    assert composite(None, starts) is None


# --------------------------------------------------------------------------- the parser


def test_resync_takes_every_table_or_named_ones_not_both() -> None:
    assert parse_args(["c.yaml", "admin", "resync", "--all"]).every
    with pytest.raises(SystemExit):
        parse_args(["c.yaml", "admin", "resync", "--all", "--tables", "app.orders"])
    with pytest.raises(SystemExit):
        parse_args(["c.yaml", "admin", "resync"])


def test_the_background_units_command_parses() -> None:
    """The merge check of 3a: the transient unit's command line is one the parser takes."""
    argv = admin_tables.unit_argv("/etc/c.yaml", Words("app.t"), verbose=False)
    assert argv[-7:] == ["/etc/c.yaml", "admin", "resync", "--tables", "app.t", "--yes", "--foreground"]
    args = parse_args(argv[-7:])
    assert args.yes and args.foreground and args.tables == "app.t"
    more = admin_tables.unit_argv("/etc/c.yaml", Words(None, chunk_rows=500, restart=True), verbose=True)
    assert more[-9:] == ["admin", "resync", "--all", "--chunk-rows", "500", "--restart", "--verbose", "--yes",
                         "--foreground"]
    assert parse_args(more[-10:]).every
