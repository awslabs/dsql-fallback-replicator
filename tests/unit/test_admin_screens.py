# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The admin screens read as results with the next command filled in (C15–C18, C21, C23, D108).

Each screen is built by a pure function from what the command read: these tests feed it rows.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from dsql_fallback_replicator.cli import admin_checkpoint, admin_dlq, admin_mapping, ledger_cmd
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.output import copy_marker
from dsql_fallback_replicator.cli.report import from_json, render_json, render_text
from dsql_fallback_replicator.mapping.model import Classification, MappingSet, TableMapping
from dsql_fallback_replicator.mapping.pk import SEPARATOR
from dsql_fallback_replicator.meta.checkpoint import TRIM_HORIZON, CheckpointRow
from dsql_fallback_replicator.meta.ledger import LedgerRow
from dsql_fallback_replicator.target.server import denied_privilege

from .runnable_checks import rendered_problems

NOW = datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc)
NAMES = admin_dlq.Names({"shop.orders": "app.orders", "shop.lines": "app.lines"},
                        {"shop.orders": ("id",), "shop.lines": ("order_id", "line")})


def letter(id_: int, table: str = "shop.orders", pk: str = "5", *, attempts: int = 1, status: str = "pending",
           message: str = "value out of range for type integer") -> admin_dlq.Letter:
    return admin_dlq.Letter(id_, "shardId-000000000001", "4962" * 14, table, pk, None, "{}", "EncodeError",
                            "out_of_range", message, attempts, NOW - timedelta(minutes=4), status, None)


# --------------------------------------------------------------------------- dead letters


def test_a_dead_letter_reads_with_its_dsql_table_key_and_age() -> None:
    """Before: the target's name (status names DSQL's), the error class and a 56-digit sequence on
    the default screen, and "replay --id N" for the operator to fill in."""
    lines = admin_dlq.list_lines([letter(12), letter(13, "shop.lines", f"7{SEPARATOR}2", attempts=3)],
                                 {"pending": 2, "replayed": 5}, NAMES, status="pending", more=False, limit=50,
                                 frozen=False, verbose=False, now=NOW)
    assert lines == [
        "dead letters: 2 pending · 5 replayed",
        "  #12  app.orders  id=5  · received 4m ago",
        "       value out of range for type integer",
        "  #13  app.lines  order_id=7, line=2  · received 4m ago · 3 attempts",
        "       value out of range for type integer",
        "",                                             # one blank line before next: (R-D)
        "next: [host] fix the cause, then replay them:",   # always tagged (the 2026-12-18 skeleton)
        "    dfr admin dlq replay --id 12 --id 13"]
    assert rendered_problems("\n".join(lines), strict_width=True, tolerate=()) == []
    assert "4962" not in "\n".join(lines) and "EncodeError" not in "\n".join(lines)
    verbose = admin_dlq.list_lines([letter(12)], {"pending": 1}, NAMES, status="pending", more=False, limit=50,
                                   frozen=False, verbose=True, now=NOW)
    # Wrapped at 76 (S27): a long sequence number goes on a line of its own.
    assert " ".join(verbose[3:]).startswith("       EncodeError/out_of_range · shard shardId-000000000001 "
                                            "sequence        4962")


def test_more_dead_letters_than_shown_replay_all_and_say_how_to_see_them() -> None:
    lines = admin_dlq.list_lines([letter(i) for i in range(1, 4)], {"pending": 9}, NAMES, status="pending", more=True,
                                 limit=3, frozen=False, verbose=False, now=NOW)
    assert lines[-4:] == ["  … more: dfr admin dlq --limit 6", "", "next: [host] fix the cause, then replay them:",
                          "    dfr admin dlq replay --all"]


def test_a_filtered_list_keeps_its_filter_in_the_commands_it_prints() -> None:
    lines = admin_dlq.list_lines([letter(i) for i in range(1, 4)], {"pending": 9}, NAMES, status="pending", more=True,
                                 limit=3, frozen=False, verbose=False, now=NOW, table="app.orders")
    assert lines[-4:] == ["  … more: dfr admin dlq --table app.orders --limit 6", "",
                          "next: [host] fix the cause, then replay them:", "    dfr admin dlq replay --table app.orders"]
    assert rendered_problems("\n".join(lines), strict_width=True, tolerate=()) == []
    args = parse_args(["c.yaml", "admin", "dlq", "replay", "--table", "app.orders"])
    assert (args.table, args.ids, args.every) == ("app.orders", [], False)


def test_without_the_catalogs_the_target_name_and_the_raw_key_are_shown() -> None:
    lines = admin_dlq.list_lines([letter(1)], {"pending": 1}, admin_dlq.Names(), status="pending", more=False,
                                 limit=50, frozen=False, verbose=False, now=NOW)
    assert lines[1] == "  #1  shop.orders  5  · received 4m ago"


def test_the_table_option_takes_the_dsql_name() -> None:
    assert NAMES.target_of("app.orders") == "shop.orders"
    assert NAMES.target_of("shop.orders") == "shop.orders"           # the target's name still works


def test_a_replay_says_the_result_first() -> None:
    results = [{"id": 12, "table": "shop.orders", "dsql_table": "app.orders", "outcome": "applied"},
               {"id": 13, "table": "shop.orders", "dsql_table": "app.orders", "outcome": admin_dlq.AGAIN}]
    # CRIT-07: lowercase as the preview, a real plural, each item marked under the verdict, no
    # SQL ("attempts + 1"), and the ids not pending an item too, not a new verdict at column 0.
    # Line 1 a lead, no command name (the 2026-12-18 skeleton).
    assert admin_dlq.replay_lines(results, [99], tried={12: 2, 13: 2}) == [
        "done: 1 applied · 1 still failing",
        "  ✓ #12  app.orders  applied",
        "  ! #13  app.orders  still failing (tried 2 times)",
        "  · not pending (already replayed, or no such id): 99",
        "",
        "next: [host] see the error of the one still failing:",
        "    dfr admin dlq"]
    assert admin_dlq.replay_lines(results[:1], [])[0] == "done: 1 applied · 0 still failing"
    assert admin_dlq.replay_lines([results[1], {**results[1], "id": 14}], [])[-2:] == [
        "next: [host] see the errors of the 2 still failing:", "    dfr admin dlq"]
    assert admin_dlq.replay_lines([], []) == ["nothing to do: no pending dead letters"]


# --------------------------------------------------------------------------- checkpoints


def shard(name: str, **kw: object) -> CheckpointRow:
    base: dict[str, object] = dict(parent_shard_ids=(), sequence_number="4962" * 14, last_ts_ns=None,
                                   last_arrival_at=NOW - timedelta(seconds=20), caught_up_at=NOW - timedelta(seconds=8),
                                   closed=False, lease_owner="dfr@i-0abc:1:2", committed_at=NOW - timedelta(seconds=5),
                                   reset_position=None, reset_at=None)
    base.update(kw)
    return CheckpointRow(name, **base)  # type: ignore[arg-type]


def test_checkpoints_are_a_summary_and_one_line_per_shard() -> None:
    """Before: five lines per shard with its 56-digit sequence number, and no summary."""
    newest = int((NOW - timedelta(seconds=10)).timestamp() * 1e9)
    rows = [shard("shardId-000000000001", closed=True), shard("shardId-000000000002", last_ts_ns=newest),
            shard("shardId-000000000003", caught_up_at=NOW - timedelta(minutes=5)),
            shard("shardId-000000000004", sequence_number=None, reset_position=TRIM_HORIZON)]
    lines = admin_checkpoint.show_lines(rows, NOW)
    # CRIT-08: lowercase as every first line. Line 1 the counts, one line; no More: line (the
    # 2026-12-18 skeleton: no screen points to --verbose; the record keeps the full rendering).
    # Each age has its clock time (batch D, other10: output.when), and a part wraps whole at its
    # " · ".
    assert lines == [
        "shards: 3 open · 1 closed · 1 not caught up",
        "  shardId-000000000002  caught up 09:59 UTC (8s ago) ·",
        "                        last change 09:59 UTC (10s ago)",
        "  shardId-000000000003  reading · last record arrived 09:59 UTC (20s ago)",
        "  shardId-000000000004  reset · starts at the oldest record",
        "  shardId-000000000001  closed · read to the end"]
    assert rendered_problems("\n".join(lines), strict_width=True, tolerate=()) == []
    assert all("4962" not in line for line in lines)
    verbose = admin_checkpoint.show_lines(rows, NOW, verbose=True)
    # The newest change and the last commit are the full rendering's; its second line at column 0,
    # never at the shards' indent.
    assert verbose[:2] == ["shards: 3 open · 1 closed · 1 not caught up;",
                           "newest change 09:59 UTC (10s ago) · last commit 09:59 UTC (5s ago)"]
    assert verbose[2:6] == ["  shardId-000000000002  caught up 09:59 UTC (8s ago) ·",
                            "                        last change 09:59 UTC (10s ago)",
                            "    sequence " + "4962" * 14, "    parents none · lease owner dfr@i-0abc:1:2"]
    assert "More:" not in "\n".join(verbose) and max(map(len, verbose)) <= 76
    args = parse_args(["c.yaml", "admin", "checkpoint", "--verbose"])
    assert args.verbose is True


def test_the_checkpoints_record_keeps_the_full_rendering(monkeypatch: pytest.MonkeyPatch) -> None:
    """The default view leaves the sequence numbers, lease owners and the summary's times out;
    the record (dfr logs --activity -n 1 --output) keeps them (the 2026-12-18 redesign, section 7)."""
    import io
    from types import SimpleNamespace

    from dsql_fallback_replicator import activity

    class Db:
        def rollback(self) -> None:
            pass

        def close(self) -> None:
            pass

    rows = [shard("shardId-000000000002"), shard("shardId-000000000001", closed=True)]
    monkeypatch.setattr(admin_checkpoint.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_checkpoint.checkpoint, "rows", lambda db: rows)
    activity.kept_text()                                    # nothing left from another test
    out = io.StringIO()
    services = SimpleNamespace(open_target=lambda cfg: Db())
    assert admin_checkpoint.run_show(None, services, out=out) == 0  # type: ignore[arg-type]
    shown, kept = out.getvalue(), activity.kept_text()
    assert shown.splitlines()[0] == "shards: 1 open · 1 closed · all caught up"
    assert "sequence " not in shown and "lease owner" not in shown and "last commit" not in shown
    assert kept.splitlines()[0] == "shards: 1 open · 1 closed · all caught up;"
    assert "    sequence " + "4962" * 14 in kept.splitlines() and "lease owner dfr@i-0abc:1:2" in kept


def test_checkpoint_times_of_another_day_have_their_date_and_go_back_to_reset() -> None:
    """The benchmark review of 2026-12-09, other10: the screen showed ages only, and reset --to took
    ISO only, so no time a person read there could be given back. Another day's moment has its
    date (output.when), and it is a time ``reset --to`` takes as shown."""
    old = NOW - timedelta(hours=11, minutes=20)
    rows = [shard("shardId-000000000002", last_ts_ns=int(old.timestamp() * 1e9), caught_up_at=NOW - timedelta(hours=11),
                  last_arrival_at=NOW - timedelta(hours=11, minutes=1), committed_at=NOW - timedelta(hours=11)),
            shard("shardId-000000000005", reset_position="at-timestamp", reset_at=NOW - timedelta(hours=14),
                  committed_at=NOW - timedelta(hours=11))]
    lines = admin_checkpoint.show_lines(rows, NOW, verbose=True)      # the summary's times: the record's
    assert [line for line in lines if not line.lstrip().startswith(("sequence ", "parents "))][:6] == [
        "shards: 2 open · 0 closed · all caught up;",
        "newest change 2026-11-26 22:40 UTC (11h 20m ago) ·",
        "last commit 2026-11-26 23:00 UTC (11h ago)",
        "  shardId-000000000002  caught up 2026-11-26 23:00 UTC (11h ago) ·",
        "                        last change 2026-11-26 22:40 UTC (11h 20m ago)",
        "  shardId-000000000005  reset · starts at 2026-11-26 20:00 UTC (14h ago)"]
    shown = "2026-11-26 22:40 UTC"
    args = parse_args(["c.yaml", "admin", "checkpoint", "reset", "--all", "--to", shown])
    assert args.to == shown


# --------------------------------------------------------------------------- transactions


def test_incomplete_transactions_come_with_the_replays_to_run() -> None:
    """Before: "re-read them with `admin checkpoint replay`", whose arguments were on the screen."""
    first = NOW - timedelta(hours=2)
    rows = [LedgerRow("tx-1", 3, 2, ("app.orders", "app.lines"), first, first, first, "incomplete")]
    lines = ledger_cmd.show_lines(rows, {"open": 0, "complete": 40, "incomplete": 1, "acked": 0},
                                  statuses=["incomplete"], limit=50, now=NOW)
    assert lines[0] == "transactions: 0 open · 40 complete · 1 incomplete · 0 acked"
    assert lines[1] == "  tx-1  incomplete   2 of 3 records · first arrived 08:00 UTC (2h ago)"
    # One blank line before next: (R-D); one next:, on one line, the first table's replay (the
    # 2026-12-18 skeleton: no then:, no second next:).
    assert lines[-6:] == ["",
                          "next: [host] read the records that did not arrive again:",
                          copy_marker(2, indent=2),
                          "    dfr admin checkpoint replay --table app.lines \\",
                          "      --since 2026-11-27T07:59:00Z",       # the option with its value
                          copy_marker(None, indent=2)]
    assert rendered_problems("\n".join(lines), strict_width=True, tolerate=()) == []
    # The record's full rendering: a replay per table, each a block of its own (a replay asks), the
    # second under then: with its table (the asking-last rule, after R-A), and the other way out.
    verbose = ledger_cmd.show_lines(rows, {"open": 0, "complete": 40, "incomplete": 1, "acked": 0},
                                    statuses=["incomplete"], limit=50, now=NOW, verbose=True)
    assert verbose[-7:] == ["then: the same for app.orders:",
                            copy_marker(2, indent=2),
                            "    dfr admin checkpoint replay --table app.orders \\",
                            "      --since 2026-11-27T07:59:00Z",
                            copy_marker(None, indent=2),
                            "next: [host] or, once the cause is known, acknowledge them instead:",
                            "    dfr admin transactions ack --tx tx-1"]
    assert rendered_problems("\n".join(verbose), strict_width=True, tolerate=()) == []


def test_a_table_replay_needs_no_key() -> None:
    args = parse_args(["c.yaml", "admin", "checkpoint", "replay", "--table", "app.orders", "--since",
                       "2026-11-27T07:59:00Z"])
    assert (args.table, args.pk, args.since) == ("app.orders", [], "2026-11-27T07:59:00Z")


# --------------------------------------------------------------------------- refresh


AFTER = MappingSet("aurora-postgresql",
                   {"app.new": TableMapping("app.new", "app.new", Classification.OK),
                    "app.later": TableMapping("app.later", "app.later", Classification.UNMAPPED_NEW)},
                   NOW, NOW, NOW)
MOVED = [{"table": "app.new", "before": Classification.UNMAPPED_NEW.value, "after": Classification.OK.value}]


def test_a_refresh_says_when_the_replicator_takes_the_mapping_and_what_to_copy() -> None:
    """D34 and D42: the tables that changed, each with its commands, and when the replicator takes
    it."""
    report = admin_mapping.refresh_report(["dsql app.new: table added"], MOVED, AFTER, frozen=False, running=True)
    # Line 1 a lead (the 2026-12-18 skeleton); each table one row, next: the first one's first
    # step (decision 4), no [code], no More:.
    assert render_text(report).splitlines() == [
        "done: 1 table changed; the replicator takes the new mapping within a minute",
        "  ! app.new: its rows written before now are not on the target",
        "  ! app.later is new in DSQL, not on the target: a rollback loses its rows",
        "",
        "next: [host] copy them:",
        "    dfr admin resync --tables app.new"]                 # it asks: the last of its block
    # The full rendering keeps each table's remedy.
    assert "                    → copy them, then check them:" in render_text(report, verbose=True).splitlines()
    assert rendered_problems(render_text(report), strict_width=True, tolerate=()) == []
    verbose = render_text(report, verbose=True).splitlines()
    assert verbose[-3:] == ["", "  mapping  1 ok · 0 with warnings · 0 cannot be replicated · 0 excluded",
                            "           · 1 new"]                    # each · is 2 cells (V2-16)
    # The second step and the code are the full rendering's.
    assert "                    then: [host] compare with DSQL:" in verbose
    assert "                    rollback loses its rows [new_tables]" in verbose
    assert "                    dsql app.new: table added" in verbose          # the catalog changes
    stopped = admin_mapping.refresh_report([], MOVED, AFTER, frozen=False, running=False)
    assert stopped.verdict_line == "mapping refresh: 1 table changed; the replicator reads it when it starts"


def test_a_refresh_lists_at_most_100_catalog_changes() -> None:
    changes = [f"dsql app.t{i}: table added" for i in range(130)]
    report = admin_mapping.refresh_report(changes, [], AFTER, frozen=False)
    [catalogs] = [c for c in report.checks if c.label == "catalogs"]
    assert catalogs.detail.splitlines()[0] == "130 changes" and len(catalogs.detail.splitlines()) == 102
    assert catalogs.detail.splitlines()[-1] == "… 30 more (in the JSON)" and catalogs.verbose
    # A column added on both sides changes the catalogs, not which tables replicate.
    assert report.verdict_line == ("mapping refresh: 130 catalog changes; the same tables are replicated; the "
                                   "replicator reads it when it starts")
    quiet = admin_mapping.refresh_report([], [], AFTER, frozen=False, running=True)
    assert quiet.verdict_line == "mapping refresh: nothing changed"


def test_a_refresh_on_a_frozen_target_names_nothing_to_run() -> None:
    report = admin_mapping.refresh_report([], MOVED, AFTER, frozen=True)
    assert all(not c.commands for c in report.checks)
    # Nothing to run: a closing sentence in next:'s place, no next: (V2-10 a), no citation (the
    # 2026-12-18 skeleton: dfr help frozen stays); the JSON as before.
    text = render_text(report)
    assert text.splitlines()[0] == "done: 1 table changed"
    assert text.splitlines()[-2:] == ["", "nothing to start while replication is frozen by rollback"]
    assert "next:" not in text
    assert render_json(report)["next"] == {
        "note": "nothing to start: replication is frozen by rollback (runbook, Returning to DSQL after a rollback)",
        "commands": []}


def test_a_refresh_names_a_table_that_cannot_be_replicated_any_more() -> None:
    infeasible = TableMapping("app.orders", "app.orders", Classification.INFEASIBLE,
                              reasons=("target table app.orders has no primary key",))
    after = MappingSet("aurora-postgresql", {"app.orders": infeasible}, NOW, NOW, NOW)
    report = admin_mapping.refresh_report([], [{"table": "app.orders", "before": "ok", "after": "infeasible"}], after,
                                          frozen=False, running=True)
    [item] = report.checks
    assert (item.state, item.detail) == ("fail", "ok → infeasible: target table app.orders has no primary key")
    # Two remedies, each a block of its own (S13): the note never points into one list by position.
    assert [(note, [c.text for c in block]) for note, block in item.remedies] == [
        ("to replicate it, fix the target table, then refresh again",
         ["dfr shell target --write", "dfr admin mapping refresh"]),
        ("or leave it out on purpose", ["dfr config set mapping.exclude_tables+=app.orders"])]
    document = render_json(report)["items"][0]          # the JSON's fields as before, both remedies in them
    # Each note names where its commands are in the one list, so that a screen reading the document
    # back shows two blocks again, not one to copy whole (the review of the visual style v2, SAFE-1).
    assert document["note"] == ("to replicate it, fix the target table, then refresh again (the first 2 commands); "
                                "or leave it out on purpose (the last command)")
    assert [c["text"] for c in document["commands"]] == ["dfr shell target --write", "dfr admin mapping refresh",
                                                         "dfr config set mapping.exclude_tables+=app.orders"]
    assert from_json(render_json(report)).checks[0].remedies == item.remedies


# --------------------------------------------------------------------------- privileges


class MySqlError(Exception):
    def __init__(self, errno: int, msg: str) -> None:
        super().__init__(f"{errno} (42000): {msg}")
        self.errno, self.msg = errno, msg


@pytest.mark.parametrize(("exc", "said"), [
    (MySqlError(1142, "INSERT command denied to user 'dfr'@'10.0.0.5' for table 'lease'"), "INSERT on table lease"),
    (MySqlError(1044, "Access denied for user 'dfr'@'%' to database '_dfr_meta'"), "access to database _dfr_meta"),
    (MySqlError(1227, "Access denied; you need (at least one of) the SUPER privilege(s) for this operation"),
     "the SUPER privilege"),
    (MySqlError(1062, "Duplicate entry"), None),
])
def test_a_denied_privilege_is_named(exc: Exception, said: str | None) -> None:
    """init said "database error: …" and "check the privileges in the runbook"."""
    assert denied_privilege(exc) == said


def test_a_postgresql_denial_keeps_the_drivers_words() -> None:
    class Denied(Exception):
        sqlstate = "42501"
    assert denied_privilege(Denied("permission denied for schema _dfr_meta\nLINE 1: ...")) == \
        "permission denied for schema _dfr_meta"
