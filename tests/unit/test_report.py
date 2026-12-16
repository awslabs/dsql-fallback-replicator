# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The shared renderer (§2.1.4): R1–R11, the default and the --verbose screen (D34), the JSON
document and its round trip, and an error document read back (FE5)."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

import pytest

from dsql_fallback_replicator import __version__
from dsql_fallback_replicator.cli.output import Check, plain
from dsql_fallback_replicator.cli.report import (
    SCHEMA_VERSION,
    Fact,
    Report,
    error_json,
    from_json,
    json_header,
    question_lines,
    render_json,
    render_text,
    verdict_text,
)
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.runnable import HOST_CONFIG, Command, dfr, fetch_command, run_command, shell_sql

from .runnable_checks import problems, rendered_problems

SERVICE_CONFIG = "/etc/dsql-fallback-replicator/config.yaml"


# The copy markers around a block of 2 or more command lines (R-A of the 2026-12-08 output batch),
# written out here: ASCII dashes to column 76 exactly.
def _copy(lines: int, *, at: int = 2) -> str:
    head = f"{' ' * at}-- copy from here: {lines} lines "
    return head + "-" * (76 - len(head))


def _to(*, at: int = 2) -> str:
    head = f"{' ' * at}-- to here "
    return head + "-" * (76 - len(head))


def _report(**changes: object) -> Report:
    checks = [
        Check("ok", "state store", "_dfr_meta ready"),
        Check("ok", "DSQL", "reachable as admin"),
        Check("warn", "mapping", "app.customers.full_name: a DSQL column the target lacks\n"
              "its rows lose the column at a rollback", "leave it out on purpose, then check again",
              (dfr("admin", "mapping", "refresh"), dfr("init")),
              code="columns_not_replicated"),
        Check("info", "notices", "no SNS topic: nobody is told when the verdict changes", "set one",
              (dfr("setup", "sql"),)),
        Check("info", "computed", "app.customers.full_name: computed on the target", verbose=True),
        Check("info", "tables", "14 replicated · 17 excluded"),
        Check("fail", "replication slots", "inactive slot dms_slot retains 1,204 MiB of WAL",
              "once the forward CDC is gone, drop it",
              (shell_sql("SELECT pg_drop_replication_slot('dms_slot')", write=True),)),
    ]
    report = Report("init", SERVICE_CONFIG, checks,
                    facts=[Fact("target", "app-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com:5432 "
                                          "writer app-fallback-1"),
                           Fact("reads from", "cutover_at 2026-12-01 04:59:00 UTC")],
                    next_note="fix the items above, then run init again",
                    next=(dfr("init", "--confirm-migration-complete"),), exit_code=1)
    return replace(report, **changes)  # type: ignore[arg-type]


DEFAULT = """\
init failed: 1 item blocks it
  ! mapping         app.customers.full_name: a DSQL column the target lacks
                    [columns_not_replicated]
                    → leave it out on purpose, then check again:
    dfr admin mapping refresh
                    then: [host] check and prepare the target:
    dfr init
  ✗ replication slots
                    inactive slot dms_slot retains 1,204 MiB of WAL
                    → once the forward CDC is gone, drop it:
  -- copy from here: 2 lines -----------------------------------------------
    dfr shell target --write -c \\
      "SELECT pg_drop_replication_slot('dms_slot')"
  -- to here ---------------------------------------------------------------

next: fix the items above, then run init again:
    dfr init --confirm-migration-complete

More: dfr init --verbose (1 note, 2 checks passed)"""

VERBOSE = f"""\
dfr {__version__} init: /etc/dsql-fallback-replicator/config.yaml
init failed: 1 item blocks it
  ✓ state store     _dfr_meta ready
  ✓ DSQL            reachable as admin
  ! mapping         app.customers.full_name: a DSQL column the target lacks
                    [columns_not_replicated]
                    its rows lose the column at a rollback
                    → leave it out on purpose, then check again:
    dfr admin mapping refresh
                    then: [host] check and prepare the target:
    dfr init
  · notices         no SNS topic: nobody is told when the verdict changes
                    → set one:
    dfr setup sql
  · computed        app.customers.full_name: computed on the target
  · tables          14 replicated · 17 excluded
  ✗ replication slots
                    inactive slot dms_slot retains 1,204 MiB of WAL
                    → once the forward CDC is gone, drop it:
  -- copy from here: 2 lines -----------------------------------------------
    dfr shell target --write -c \\
      "SELECT pg_drop_replication_slot('dms_slot')"
  -- to here ---------------------------------------------------------------

  target      app-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com:5432
              writer app-fallback-1
  reads from  cutover_at 2026-12-01 04:59:00 UTC

next: fix the items above, then run init again:
    dfr init --confirm-migration-complete"""


def test_the_default_screen_shows_only_what_needs_a_look() -> None:
    # D34, R6: no title for the service's file, no ok item, no note without commands, no verbose
    # item, no facts and no further detail lines; the More line counts what passed (R9).
    text = render_text(_report())
    assert text == DEFAULT
    assert rendered_problems(text) == []


def test_the_verbose_screen_shows_everything_in_check_order() -> None:
    text = render_text(_report(), verbose=True)
    assert text == VERBOSE
    assert rendered_problems(text) == []


def test_a_rehearsal_names_its_configuration_by_default() -> None:
    text = render_text(_report(config="/etc/dsql-fallback-replicator/rehearsal.yaml"))
    # R1's title on one line (V2-09): a path that fits stays on the title's line.
    assert text.splitlines()[:2] == ["dfr 0.1.0 init: /etc/dsql-fallback-replicator/rehearsal.yaml",
                                     "init failed: 1 item blocks it"]
    short = render_text(_report(config="/etc/r.yaml"))
    assert short.splitlines()[0] == f"dfr {__version__} init: /etc/r.yaml"
    assert render_text(_report(config="/etc/dsql-fallback-replicator/rehearsal.yaml"), title=False) == DEFAULT


def test_more_only_when_the_screen_left_something_out() -> None:
    blocking = [Check("fail", "lag", "run is not running", "start it", (dfr("start"),))]
    assert "More:" not in render_text(_report(checks=blocking, facts=[]))
    assert render_text(_report(checks=blocking)).splitlines()[-1] == "More: dfr init --verbose"       # facts
    assert render_text(_report(checks=[*blocking, Check("ok", "a", "b")], facts=[])).splitlines()[-1] \
        == "More: dfr init --verbose (1 check passed)"
    assert "More:" not in render_text(_report(verbose_option=False))
    assert "More:" not in render_text(_report(), more=False)
    assert "More:" not in render_text(_report(), verbose=True)
    # The command R9 names runs as printed: the dry run is typed run --dry-run, and a command that
    # needs its options gives them.
    # NS12: a failing start-path screen leaves its notes to --verbose and counts them.
    assert render_text(_report(command="dry run")).splitlines()[-1] == \
        "More: dfr run --dry-run --verbose (1 note, 2 checks passed)"
    resync = _report(command="admin resync", more_command=dfr("admin", "resync", "--tables", "app.t", "--verbose"))
    assert render_text(resync).splitlines()[-1] == "More: dfr admin resync --tables app.t --verbose (2 checks passed)"


def test_sections_are_shown_by_default_and_facts_only_with_verbose() -> None:
    plan = ("Plan:", ["  1. freeze replication: _dfr_meta.lease", "  2. restore the triggers"])
    report = _report(checks=[Check("ok", "lag", "1.8s")], sections=[plan], next_note=None, next=())
    assert render_text(report).splitlines() == [
        "init passed", "", "Plan:", "  1. freeze replication: _dfr_meta.lease", "  2. restore the triggers",
        "More: dfr init --verbose (1 check passed)"]
    verbose = render_text(report, verbose=True)
    assert "Plan:" in verbose and "  reads from  cutover_at" in verbose
    assert "reads from" not in render_text(report, verbose=True, facts=False)


def test_a_long_label_stands_alone_and_its_text_starts_at_column_20() -> None:
    # R3: labels pad to the widest shown one, at most 14; a longer one is alone on its line.
    short = render_text(_report(checks=[Check("fail", "lag", "run is not running")], facts=[], next=()))
    assert short.splitlines()[1] == "  ✗ lag  run is not running"
    long = render_text(_report(checks=[Check("fail", "baseline.cutover_at", "after the stream's oldest record"),
                                       Check("warn", "lag", "3s")], facts=[], next=()))
    assert long.splitlines()[1:4] == ["  ✗ baseline.cutover_at", " " * 20 + "after the stream's oldest record",
                                      "  ! lag             3s"]


def test_commands_sit_at_indent_4_whatever_the_label_width() -> None:
    for label in ("a", "fourteen chars", "a label of twenty one"):
        report = _report(checks=[Check("fail", label, "x", "fix it", (dfr("status"),))], facts=[], next=())
        lines = render_text(report).splitlines()
        assert lines[lines.index(next(line for line in lines if line.endswith("→ fix it:"))) + 1] == "    dfr status"


def test_a_long_command_wraps_with_a_backslash_and_a_lone_long_word_stays_whole() -> None:
    # R5: wrapped at spaces outside quotes; continuation lines at indent 6; the JSON keeps one line.
    tables = ",".join(f"app.table_{n}" for n in range(8))
    report = _report(checks=[], facts=[], next_note="verify them", next=(dfr("verify", "--tables", tables),))
    lines = render_text(report).splitlines()
    # One command wrapped on 2 lines: one block of 2 lines to copy, between markers (R-A).
    assert lines[1:] == ["", "next: verify them:", _copy(2), "    dfr verify --tables \\", f"      {tables}", _to()]
    assert render_json(report)["next"]["commands"] == [{"text": f"dfr verify --tables {tables}", "where": "host"}]
    word = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-0123456789abcdef-0123-AbCdEf"
    # --write: the word is no SQL that only reads, which a read-only shell line must be (S39).
    lone = render_text(_report(checks=[], facts=[], next=(Command(f"dfr shell target --write -c {word}"),)))
    assert lone.splitlines()[1:] == ["", "next: fix the items above, then run init again:", _copy(2),
                                     "    dfr shell target --write -c \\", f"      {word}", _to()]
    assert rendered_problems(lone) == []


def test_tags_follow_the_label_when_the_commands_run_elsewhere() -> None:
    # R4 and R8: the tag after the label, never on the command line; two machines, two blocks.
    report = _report(
        checks=[Check("warn", "clone", "its group lets others in", "get the clone's script, then run it",
                      (fetch_command("clone"), run_command("clone", env=["SG=<security-group-id>"])))],
        facts=[], then_note="then get the stream's", then=(fetch_command("stream"),))
    assert render_text(report).splitlines() == [
        "init passed: 1 item needs a look",
        "  ! clone  its group lets others in",
        "           → [admin shell] get the clone's script, then run it:",
        _copy(2),
        "    cd ~/dfr-setup && ./dfr-fetch clone",
        '    cd ~/dfr-setup && SG="<security-group-id>" ./dfr-run clone',
        _to(),
        "",
        "next: fix the items above, then run init again:",
        "    dfr init --confirm-migration-complete",
        "then: [admin shell] then get the stream's:",
        "    cd ~/dfr-setup && ./dfr-fetch stream",
    ]
    shell = render_text(report, here="admin shell").splitlines()
    assert shell[2] == "           → get the clone's script, then run it:"
    assert shell[8] == "next: [host] fix the items above, then run init again:"
    assert shell[10] == "then: then get the stream's:"
    tagged = render_text(report, here=None).splitlines()
    assert tagged[2].endswith("→ [admin shell] get the clone's script, then run it:")
    assert tagged[8] == "next: [host] fix the items above, then run init again:"
    both = _report(checks=[Check("fail", "x", "y", "on both", (dfr("status"), fetch_command("clone")))], facts=[],
                   next=())
    # NS5: the second machine's group is "then:" (the 2026-12-07 output review).
    assert render_text(both).splitlines()[2:6] == ["       → on both:", "    dfr status", "       then: [admin shell]:",
                                                   "    cd ~/dfr-setup && ./dfr-fetch clone"]
    assert rendered_problems(render_text(report)) == [] and rendered_problems(render_text(both)) == []


def test_a_note_without_commands_is_prose_and_wraps_at_80() -> None:
    # A note without a command still says what to do (V2-10 a): "nothing to start" is no next: but a
    # closing sentence (test_nothing_to_run_ends_with_a_closing_sentence).
    note = ("wait until the application no longer writes to the target, then look again (runbook, Returning to "
            "DSQL after a rollback)")
    report = _report(checks=[], facts=[], next_note=note, next=(), verdict="replication is frozen by rollback: do "
                     "not start run, because the application writes to the target now")
    assert render_text(report).splitlines() == [
        "replication is frozen by rollback:",
        "do not start run, because the application writes to the target now",
        "",
        "next: wait until the application no longer writes to the target, then look",
        "again (runbook, Returning to DSQL after a rollback)",
    ]
    remedy = render_text(_report(checks=[Check("warn", "x", "y", "a note " * 14)], facts=[], next=()))
    assert all(len(line) <= 80 for line in remedy.splitlines()), remedy


def test_nothing_to_run_ends_with_a_closing_sentence() -> None:
    """V2-10 a: next: always introduces an action. A screen with nothing to run (init, mapping
    refresh and checkpoint reset on a frozen target) ends with its closing sentence where next:
    would be, one blank line under the screen, its citation dim; --json keeps next.note."""
    closing = "nothing to start while replication is frozen by rollback (runbook, Returning to DSQL after a rollback)"
    note = "nothing to start: replication is frozen by rollback (runbook, Returning to DSQL after a rollback)"
    report = _report(checks=[Check("warn", "x", "y")], facts=[], next_note=note, next=(), verdict="mapping refresh: "
                     "1 table changed", closing=closing)
    text = render_text(report)
    assert text.splitlines() == ["mapping refresh: 1 table changed", "  ! x  y", "",
                                 "nothing to start while replication is frozen by rollback",
                                 "(runbook, Returning to DSQL after a rollback)"]
    assert "next:" not in text and render_json(report)["next"] == {"note": note, "commands": []}
    colored = render_text(report, color=True)
    assert plain(colored) == text and colored.splitlines()[-1] == "\x1b[2m(runbook, Returning to DSQL after a " \
        "rollback)\x1b[0m"


def test_the_code_never_wraps_away_from_the_word_before_it() -> None:
    detail = "app.orders differed from DSQL at its last verification: 3 missing, 1 diff"
    text = render_text(_report(checks=[Check("warn", "verify", detail, code="verify_mismatch")], facts=[], next=()))
    assert text.splitlines()[1:3] == [
        "  ! verify  app.orders differed from DSQL at its last verification: 3",
        "            missing, 1 diff [verify_mismatch]"]
    colored = render_text(_report(checks=[Check("warn", "verify", "x", code="c")], facts=[], next=()), color=True)
    assert "\x1b[2m[c]\x1b[0m" in colored and "\x1b[33m!\x1b[0m" in colored


def test_only_the_verdict_s_outcome_is_colored_by_what_the_screen_shows() -> None:
    """V2-01 and V2-02 of the 2026-12-09 visual style v2: the outcome phrase alone is painted, by
    the outcome (no longer the whole sentence by the worst mark): failed bold red; passed green,
    yellow when a ! or ✗ item is shown; a preview before a question bold with no hue."""
    def first(checks: list[Check], **options: bool) -> str:
        return render_text(_report(checks=checks, facts=[], next=()), color=True, **options).splitlines()[0]

    assert first([Check("fail", "a", "b"), Check("warn", "c", "d")]) == \
        "init \x1b[1;31mfailed\x1b[0m: 1 item blocks it"
    assert first([Check("warn", "c", "d")]) == "init \x1b[33mpassed\x1b[0m: 1 item needs a look"
    assert first([Check("ok", "c", "d")]) == "init \x1b[32mpassed\x1b[0m"
    assert first([Check("ok", "c", "d")], preview=True) == "init \x1b[1mpassed\x1b[0m"
    assert first([Check("fail", "a", "b")], preview=True) == "init \x1b[1;31mfailed\x1b[0m: 1 item blocks it"


def test_the_verdict_counts_what_blocks_and_what_needs_a_look() -> None:
    assert verdict_text("init", []) == "init passed"
    assert verdict_text("init", [Check("warn", "a", "b")]) == "init passed: 1 item needs a look"
    assert verdict_text("init", [Check("warn", "a", "b")] * 2) == "init passed: 2 items need a look"
    assert verdict_text("init", [Check("fail", "a", "b"), Check("warn", "a", "b")]) == "init failed: 1 item blocks it"
    assert verdict_text("run", [Check("fail", "a", "b")] * 2, failed="would not start") == \
        "run would not start: 2 items block it"
    assert _report(subject="run").verdict_line == "run failed: 1 item blocks it"
    assert _report(verdict="init passed; dfr start would start run").verdict_line == \
        "init passed; dfr start would start run"


def test_without_next_the_screen_stops_at_the_items() -> None:
    text = render_text(_report(then_note="then", then=(fetch_command("stream"),)), show_next=False)
    # The screen's own next: and then: (an item's then: is the item's, at its column).
    assert not any(line.startswith(("next:", "then:")) for line in text.splitlines())
    assert "./dfr-fetch stream" not in text


def test_the_question_line_ends_in_a_colon_and_wraps_at_76() -> None:
    # R11
    assert question_lines("Type yes to start it in the background") == "Type yes to start it in the background: "
    long = question_lines("Type verify to verify app.orders and app.order_items now (about 6 min at 5 DSQL queries "
                          "per second), or press Enter to go on without it")
    assert long == ("Type verify to verify app.orders and app.order_items now (about 6 min at 5\n"
                    "DSQL queries per second), or press Enter to go on without it: ")


def test_json_has_everything_and_round_trips() -> None:
    report = _report(then_note="then", then=(fetch_command("stream"),), sections=[("Plan:", ["  1. x"])],
                     subject="init", data={"first": True})
    document = render_json(report)
    assert list(document)[:10] == ["schema_version", "generated_at", "replicator_version", "replicator_build",
                                   "command", "config", "ok", "exit_code", "verdict", "items"]
    assert document["schema_version"] == SCHEMA_VERSION and document["replicator_version"] == __version__
    assert (document["ok"], document["exit_code"], document["verdict"]) == (False, 1, "init failed: 1 item blocks it")
    assert document["items"][2] == {
        "mark": "warn", "label": "mapping", "text": "app.customers.full_name: a DSQL column the target lacks",
        "details": ["its rows lose the column at a rollback"], "note": "leave it out on purpose, then check again",
        "commands": [{"text": "dfr admin mapping refresh", "where": "host"},
                     {"text": "dfr init", "where": "host"}],
        "code": "columns_not_replicated"}
    assert document["items"][4]["verbose"] is True
    assert document["then"] == {"note": "then", "commands": [{"text": "cd ~/dfr-setup && ./dfr-fetch stream",
                                                              "where": "admin shell"}]}
    assert document["data"] == {"first": True} and list(document)[-1] == "data"
    again = from_json(json.loads(json.dumps(document)))
    for verbose in (False, True):
        assert render_text(again, verbose=verbose) == render_text(report, verbose=verbose)
    second = render_json(again)
    assert {k: v for k, v in second.items() if k != "generated_at"} == \
        {k: v for k, v in document.items() if k != "generated_at"}


def test_the_header_names_the_build() -> None:
    header = json_header(command="run --check", config=None, exit_code=3)
    assert header["command"] == "run --check" and header["config"] is None and header["exit_code"] == 3
    assert header["replicator_build"] is None or isinstance(header["replicator_build"], str)
    assert header["generated_at"].endswith("+00:00")


def test_an_error_document_reads_back_as_one_failed_item() -> None:
    down = TargetUnavailable("the connection to the target was lost (pg:08006)", why="server closed the connection",
                             action="run it again in a minute", commands=(dfr("status"),))
    document = error_json(down, command="run --check", config=SERVICE_CONFIG)
    assert (document["ok"], document["exit_code"]) == (False, 1)
    assert document["error"] == {"what": "the connection to the target was lost (pg:08006)",
                                 "why": "server closed the connection", "note": "run it again in a minute",
                                 "commands": [{"text": "dfr status", "where": "host"}], "kind": "unavailable"}
    report = from_json(json.loads(json.dumps(document)))
    assert report.verdict_line == "run cannot tell: the connection to the target was lost (pg:08006)"   # X3
    assert report.exit_code == 1 and not report.ok
    # E14: an error's kind is no item code (no runbook row names it); --json keeps it as kind.
    assert render_text(report).splitlines() == [
        "run cannot tell: the connection to the target was lost (pg:08006)",
        "  ✗ target  server closed the connection",
        "            → run it again in a minute:",
        "    dfr status",
    ]
    config = from_json(error_json(ConfigError("target.host is missing"), command="run --check", config=None))
    assert config.verdict_line == "run would not start: target.host is missing"
    assert (config.checks[0].label, config.checks[0].code, config.checks[0].kind, config.exit_code) == \
        ("configuration", None, "config", 2)
    other = from_json(error_json(ReplicatorError("boom"), command="init", config=None))
    assert (other.checks[0].label, other.verdict_line) == ("error", "init would not start: boom")


def test_a_child_s_crash_file_shows_without_verbose() -> None:
    """STYLE rule 32: a start child's bug names its crash file in ``detail`` (``trace: <path>``,
    first, AWS's answer after it). The preview that reads it back shows that line by default; the
    rest of detail stays a --verbose line."""
    from dsql_fallback_replicator import crash

    path = "/var/log/dsql-fallback-replicator/crash/20261209-0412-run-check.txt"
    err = crash.bug(ReplicatorError("unexpected internal error: a bug in dfr", why="KeyError: 'shard_id'"),
                    crash.Written(path), write=False, stands=Command("dfr"))
    err.detail = "AccessDenied: not authorized"      # type: ignore[attr-defined]
    document = json.loads(json.dumps(error_json(err, command="run --check", config=SERVICE_CONFIG)))
    assert document["error"]["detail"] == f"trace: {path}; AccessDenied: not authorized"
    assert document["error"]["kind"] == "internal" and set(document["error"]) == {
        "what", "why", "note", "commands", "kind", "detail"}
    report = from_json(document)
    screen = render_text(report).splitlines()
    # The path too long for the line: alone on the next (a one-word line, as format_error's).
    assert screen[:4] == ["run would not start: unexpected internal error: a bug in dfr",
                          "  ✗ error  KeyError: 'shard_id'",
                          "           trace:",
                          f"             {path}"]
    assert screen[4:6] == ["           → attach the trace file and what this prints to a GitHub issue:",
                           "    dfr --version --verbose"]
    assert "AccessDenied" not in "\n".join(screen)
    assert "           AccessDenied: not authorized" in render_text(report, verbose=True).splitlines()
    assert "--debug" not in "\n".join(screen)
    assert rendered_problems(render_text(report), strict_width=True, tolerate=()) == []


def test_an_error_document_is_masked() -> None:
    err = ReplicatorError("login failed", why="password=hunter2 rejected",
                          action="DFR_TARGET_PASSWORD=hunter2 is wrong")
    document = error_json(err, command="init", config=None)
    assert "hunter2" not in json.dumps(document)


@pytest.mark.parametrize("here", ["host", "admin shell", None])
def test_every_golden_screen_passes_the_runtime_checks(here: object) -> None:
    report = _report(then_note="then", then=(fetch_command("stream"),))
    for verbose in (False, True):
        text = render_text(report, verbose=verbose, here=here)  # type: ignore[arg-type]
        assert rendered_problems(text, here=here or "host") == []  # type: ignore[arg-type]
    commands = [c for check in report.checks for c in check.commands] + [*report.next, *report.then]
    assert problems(commands) == []


def test_a_next_command_for_the_other_machine_goes_under_then() -> None:
    # R8: next: and then: are never mixed, and the steps keep their order.
    report = _report(checks=[], facts=[], next_note="check, get the script, then check again",
                     next=(dfr("status"), fetch_command("clone"), dfr("init")))
    assert render_text(report).splitlines()[1:] == [
        "", "next: check, get the script, then check again:", "    dfr status", "then: [admin shell]:",
        "    cd ~/dfr-setup && ./dfr-fetch clone", "then: check and prepare the target:", "    dfr init"]
    assert rendered_problems(render_text(report)) == []


def test_a_more_line_past_76_columns_folds_its_parenthesis() -> None:
    """S27 for the More line (the 2026-12-07 output review, finding F7): the command whole on its
    line, the counts and the note on the next at indent 2; a line that fits stays one line."""
    from dsql_fallback_replicator.cli.report import more_line, more_lines

    checks = [Check("fail", "target", "cannot read secret x", None, (), "target_secret"),
              *(Check("ok", f"c{n}", "fine") for n in range(12)),
              Check("info", "notices", "no SNS topic", "set one", (dfr("config", "set", "a=b"),))]
    report = Report(command="check", config=HOST_CONFIG, checks=checks, verdict="check: run would not start",
                    exit_code=1, more_note="target checks not run")
    assert more_lines(report) == ["More: dfr check --verbose (1 note, 12 checks passed; target checks not run)"]
    report.more_note = "the target's own checks, the row counts and the triggers did not run"
    assert more_lines(report) == ["More: dfr check --verbose",
                                  "  (1 note, 12 checks passed; the target's own checks, the row counts and the",
                                  "  triggers did not run)"]
    assert render_text(report).splitlines()[-3:] == more_lines(report)
    assert rendered_problems(render_text(report), strict_width=True) == []
    # A long command with nothing in parentheses is the line alone: no empty line after it.
    alone = Report(command="admin", config=HOST_CONFIG, checks=[], verdict="dry run: nothing changed",
                   exit_code=0, more_command=dfr("admin", "checkpoint", "reset", "--all", "--to",
                                                  "2026-12-07T09:12:39+00:00", "--verbose"))
    assert more_lines(alone) == [more_line(alone)] and len(more_line(alone)) > 76


def test_a_code_without_text_is_not_pushed_right() -> None:
    text = render_text(_report(checks=[Check("warn", "x", "", code="c")], facts=[], next=()))
    assert text.splitlines()[1] == "  ! x  [c]"


def test_the_confirmed_mark_survives_the_document_and_the_checklist() -> None:
    """S4: a command that carries its confirmation on purpose (a script's line, the non-terminal
    preview's next:) keeps its mark through a child's document, an error document and an error made
    an item; an unmarked one has no key, so the documents of before are unchanged."""
    from dsql_fallback_replicator.cli.output import Checklist

    script = Command("dfr admin resync --all --yes", confirmed=True)
    person = dfr("admin", "resync", "--all")
    report = _report(checks=[Check("warn", "x", "y", "z", (script, person))], facts=[], next=(script,),
                     then=(person,))
    document = json.loads(json.dumps(render_json(report)))
    assert document["items"][0]["commands"] == [{"text": script.text, "where": "host", "confirmed": True},
                                                {"text": person.text, "where": "host"}]
    again = from_json(document)
    assert again.checks[0].commands == (script, person) and again.next == (script,) and again.then == (person,)
    err = ReplicatorError("it stopped", action="run it again", commands=(script, person))
    error = json.loads(json.dumps(error_json(err, command="admin resync", config=None)))
    assert [c.get("confirmed", False) for c in error["error"]["commands"]] == [True, False]
    assert from_json(error).checks[0].commands == (script, person)
    checklist = Checklist()
    checklist.add_error("resync", err)
    assert checklist.items[0].commands == (script, person)


def test_a_refused_screen_says_its_confirmed_next_is_confirmed() -> None:
    """S4: a refusal shown to whoever typed the flag (rollback's checks fail after --apply) names
    the same command with its flag, marked confirmed; its next: says ", confirmed:" as the
    non-terminal preview's does, so that the rendered D108 check reads it without a tolerance line
    and the line is known not to ask. A preview's note, confirmed already, is not said twice."""
    # With --yes: rollback --apply alone asks in a terminal since rank 9 of the 2026-12-09 CLI benchmark.
    fix = replace(dfr("rollback", "--apply", "--force", "--reason", "<why you roll back>", "--yes"), confirmed=True)
    refused = _report(checks=[], facts=[], verdict="rollback refused: 1 check fails; nothing changed",
                      next_note="fix the items above and check again, or accept them on purpose", next=(fix,))
    text = render_text(refused)
    assert "next: fix the items above and check again, or accept them on purpose, confirmed:" in " ".join(
        text.split())
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    previewed = render_text(replace(refused, next_note="roll back, confirmed"))
    assert "next: roll back, confirmed:" in previewed and "confirmed, confirmed" not in previewed
    # A person's command under the same note: nothing is said, and the check still fails it.
    person = render_text(replace(refused, next=(replace(fix, confirmed=False),)))
    assert "confirmed" not in person and rendered_problems(person, tolerate=()) != []


def test_the_renderers_default_to_76_columns() -> None:
    """S27, §8.8 after step 1c: the screen, the question, an error and a checklist wrap at 76 by
    default; a width given is kept."""
    from dsql_fallback_replicator.cli import output
    from dsql_fallback_replicator.cli.output import Checklist, format_error

    assert output.WIDTH == 76
    words = " ".join(f"word{n}" for n in range(40))
    report = _report(checks=[Check("warn", "label", words, words, (dfr("status"),))], facts=[], next_note=words,
                     next=(dfr("status"),), verdict=words)
    for text in (render_text(report), question_lines(words)):
        widest = max(len(line) for line in text.splitlines())
        assert 70 < widest <= 76, text
    assert max(len(line) for line in render_text(report, width=100).splitlines()) > 76
    err = ReplicatorError(words, why=words, action=words, commands=(dfr("status"),))
    assert 70 < max(len(line) for line in format_error(err).splitlines()) <= 76
    assert max(len(line) for line in format_error(err, width=100).splitlines()) > 76
    checklist = Checklist()
    checklist.add("warn", "label", words, words, commands=(dfr("status"),))
    checklist.add_error("error", err)
    assert 70 < max(len(line) for line in checklist.render().splitlines()) <= 76
    assert max(len(line) for line in checklist.render(width=100).splitlines()) > 76
    assert checklist.render().splitlines()[0].startswith("  ! label  word0 word1")
    assert checklist.render(color=True).splitlines()[0].startswith("  \x1b[33m!\x1b[0m label  word0 word1")


def test_an_error_document_carries_the_runbooks_code() -> None:
    """other25 of the 2026-12-09 CLI benchmark (STYLE rule 42): ``error.code`` is the error's
    stable word when a runbook table explains it, so a script reads the code, not the prose; an
    optional key, absent (never null) for a code no table has, and read back as the report's
    ``error_code``, never as its item's ``[code]`` (E14)."""
    from dsql_fallback_replicator.cli.main import kinesis_failure
    from dsql_fallback_replicator.cli.report import RUNBOOK_CODES
    from dsql_fallback_replicator.source.kinesis import (
        KinesisThrottled,
        KinesisUnavailable,
        ShardNotFound,
    )

    arn = "arn:aws:kinesis:us-east-1:111122223333:stream/cdc"
    cases = [
        (KinesisUnavailable("DescribeStreamSummary: connect timeout", stream_arn=arn, call="DescribeStreamSummary"),
         "kinesis_unreachable"),
        (KinesisThrottled("GetRecords: rate exceeded", stream_arn=arn, call="GetRecords"), "kinesis_unreachable"),
        (ShardNotFound("Stream cdc not found", stream_arn=arn, call="DescribeStreamSummary"), "kinesis_missing"),
        (ShardNotFound("Shard shardId-000000000007 not found", stream_arn=arn, call="GetShardIterator"), None),
    ]
    for exc, code in cases:
        document = json.loads(json.dumps(error_json(kinesis_failure(exc), command="init", config=None)))
        assert document["error"].get("code") == code, exc
        assert ("code" in document["error"]) is (code is not None)
        report = from_json(document)
        assert report.error_code == code and report.checks[0].code is None
    denied = ReplicatorError("Kinesis denied dfr", code="kinesis_denied")
    assert error_json(denied, command="init", config=None)["error"]["code"] == "kinesis_denied"
    # A code of the source's own (no runbook row), or none at all: no key.
    assert "code" not in error_json(ReplicatorError("AccessDenied", code="aws_denied"), command="init",
                                    config=None)["error"]
    assert "code" not in error_json(ReplicatorError("boom"), command="init", config=None)["error"]
    assert {"kinesis_unreachable", "kinesis_missing", "kinesis_denied"} <= RUNBOOK_CODES
    assert "aws_denied" not in RUNBOOK_CODES
    # A document whose code is no runbook code reads back without one.
    assert from_json({"command": "init", "error": {"what": "x", "kind": "runtime", "code": "nope"}}).error_code is None


def test_the_errors_the_runbook_names_carry_their_code(monkeypatch: pytest.MonkeyPatch) -> None:
    """The review of batch D, D-C1: kinesis_denied, target_unreachable and target_login were in the
    runbook's tables and RUNBOOK_CODES, but no error carried them, so error.code was missing for
    the three a script most needs to tell apart. Each now reaches the JSON error document and reads
    back as the report's error_code; a Kinesis denial keeps aws_denied as the word the callers
    match on (``code``), and no item takes the code (check items' codes are their own)."""
    import psycopg
    from botocore.exceptions import ClientError

    from dsql_fallback_replicator.cli.output import Checklist
    from dsql_fallback_replicator.config.model import TargetConfig
    from dsql_fallback_replicator.source.aws import DENIED, kinesis_error
    from dsql_fallback_replicator.target import connect
    from dsql_fallback_replicator.target.credentials import CredentialResolver

    arn = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"
    denied = kinesis_error(ClientError({"Error": {"Code": "AccessDeniedException", "Message": "User: "
                                                  "arn:aws:sts::111122223333:assumed-role/dfr-host/i-0 is not "
                                                  "authorized to perform: kinesis:DescribeStreamSummary on resource: "
                                                  f"{arn} because no identity-based policy allows the "
                                                  "kinesis:DescribeStreamSummary action"}},
                                       "DescribeStreamSummary"), arn)
    assert denied.code == DENIED and denied.runbook_code == "kinesis_denied"
    target = TargetConfig.model_validate({"engine": "aurora-postgresql", "host": "app.cluster-c.example",
                                          "database": "app", "credentials": {"username": "dfr_run",
                                                                             "password_env": "DFR_PW"}})
    resolver = CredentialResolver(environ={"DFR_PW": "Wombat-7"})
    found: dict[str, ReplicatorError] = {"kinesis_denied": denied}
    for code, message in (("target_unreachable", "connection timeout expired"),
                          ("target_login", 'FATAL:  password authentication failed for user "dfr_run"')):
        def refuse(*args: Any, message: str = message) -> Any:
            raise psycopg.OperationalError(f"connection failed: {message}")

        monkeypatch.setattr(connect, "_connect_postgresql", refuse)
        with pytest.raises(ReplicatorError) as caught:
            connect.open_target(target, target.credentials, resolver=resolver, region="ap-northeast-2")
        found[code] = caught.value
    for code, err in found.items():
        document = json.loads(json.dumps(error_json(err, command="check", config=None)))
        assert document["error"]["code"] == code, (code, document["error"])
        assert from_json(document).error_code == code
        checklist = Checklist()
        checklist.add_error("target", err)
        assert checklist.items[0].code is None, code
