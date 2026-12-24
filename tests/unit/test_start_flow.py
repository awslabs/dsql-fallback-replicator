# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""dfr start (design §5): one test per screen of §5.2 under a fake runner (the children's JSON
canned), a fake unit and a fake terminal, with the exit codes of §2.8.

The children run as dfr (§5.6): ``run --check --json``; ``check --json --for-start --again start``
when run has not started, is not prepared or runs a configuration init has not checked; ``init
--yes --json --expect D --again start``; and before the first start the 30-second sample. Nothing
runs systemctl before the word.
"""

from __future__ import annotations

import errno
import io
import json
import os
import re
import subprocess
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import output, prompt, service_cmd, start_cmd
from dsql_fallback_replicator.cli.output import GLUE, Check, copy_marker, plain
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.cli.report import Fact, Report, render_json
from dsql_fallback_replicator.cli.start_cmd import StartOptions, run_start
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.host_state import DropMarker
from dsql_fallback_replicator.runnable import dfr
from dsql_fallback_replicator.systemd import UnitState

from .runnable_checks import problems, rendered_problems

CHANGED_FILES = start_cmd._changed_files       # the fixture replaces it

NOW = datetime(2026, 12, 3, 5, 12, 5, tzinfo=timezone.utc)
SINCE = datetime(2026, 12, 3, 5, 12, 3, tzinfo=timezone.utc)
CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
UNIT = "dsql-fallback-replicator"
HOST = "app-fallback.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
# The target as the screens name it (TargetConfig.place, re-test P-6): the check child's where too.
PLACE = "the clone app-fallback of app"
DIGEST = "0123456789abcdef"
CUTOVER = datetime(2026, 12, 3, 4, 59, tzinfo=timezone.utc)
START_BEFORE = datetime(2026, 12, 10, 4, 58, tzinfo=timezone.utc)


def unit(active: str = "inactive", sub: str = "dead", *, pid: Optional[int] = None, enabled: Optional[str] = "disabled",
         since: Optional[datetime] = None, exit_code: Optional[int] = None, load: str = "loaded") -> UnitState:
    return UnitState(load=load, active=active, sub=sub, result="success", exit_code=exit_code, main_pid=pid,
                     restarts=0, since=since, exited_at=None, enabled=enabled)


NEVER = unit()
STOPPED = unit(enabled="enabled", since=SINCE)
RUNNING = unit("active", "running", pid=41234, since=SINCE, enabled="enabled")
LONG_RUNNING = replace(RUNNING, since=NOW - timedelta(days=3, hours=2))


# --------------------------------------------------------------------------- the children's documents


def document(report: Report, **extra: Any) -> str:
    return json.dumps({**render_json(report), **extra}, default=str)


def run_check(code: int = 0, *, checks: Optional[list[Check]] = None, started: Optional[bool] = True,
              verdict: Optional[str] = None, frozen: bool = False, reads_from: Optional[str] = None,
              start_before: Optional[datetime] = None) -> tuple[int, str]:
    facts = [Fact("reads from", reads_from)] if reads_from else []
    report = Report(command="run --check", config=CONFIG, checks=checks or [Check("ok", "restarts", "no sentinel")],
                    facts=facts, verdict=verdict or ("replication would start" if code == 0 else
                                                     "replication would not start: 1 item blocks it"),
                    subject="run", exit_code=code,
                    data={"started": started, "frozen": frozen, "running": None,
                          "start_before": start_before.isoformat() if start_before else None})
    return code, document(report)


NOT_PREPARED_RUN = run_check(1, started=False, checks=[
    Check("fail", "_dfr_meta", "_dfr_meta does not exist on the target", "init creates it; then start replication",
          (dfr("init"), dfr("start")), "state_store")])

# schema.trigger, as init names them (re-test P-27).
TRIGGERS = ["app.trg_audit", "app.trg_stock", "app.trg_total"]
WOULD_CHANGE = [
    {"where": "DSQL", "what": "create the schema dfr and its canary table dfr._dfr_canary", "names": [],
     "verbose": False},
    {"where": PLACE, "what": "create _dfr_meta (schema version 9)", "names": [], "verbose": False},
    {"where": PLACE, "what": "record the stream identity", "names": [], "verbose": False},
    {"where": PLACE, "what": "save and drop 3 MySQL triggers (a rollback creates them again)", "names": TRIGGERS,
     "verbose": False},
    {"where": PLACE, "what": "record that init passed", "names": [], "verbose": True},
]
# The first start's preview of WOULD_CHANGE (G06-start-first-preview-prompt), and the record's.
PREVIEW = """\
would prepare the clone app-fallback for replication (one way):
  new schema       dfr in DSQL, with the table dfr._dfr_canary
  new database     _dfr_meta on the clone
  dropped trigger  app.trg_audit
  dropped trigger  app.trg_stock
  dropped trigger  app.trg_total
  saved            the 3 triggers' definitions (a rollback restores them)
"""
PREVIEW_KEPT = """\
would prepare the clone app-fallback for replication (one way):
  new schema       dfr in DSQL, with the table dfr._dfr_canary
  new database     _dfr_meta on the clone (schema version 9)
  records          the stream identity and that init passed, in _dfr_meta
  dropped trigger  app.trg_audit
  dropped trigger  app.trg_stock
  dropped trigger  app.trg_total
  saved            the 3 triggers' definitions (a rollback restores them)
"""
QUESTION = "Type yes to prepare it and replicate 12 tables (Enter cancels): "
DONE = """\
done: replication is on

next: [host] wait until every table is compared:
    dfr status --wait
"""
NOT_PREPARED = Check("fail", "prepared", "not prepared: init has not run on this target",
                     "prepare it (the start prepares it too, after showing what it changes)", (dfr("init"),),
                     "not_prepared")


def full_check(code: int = 1, *, checks: Optional[list[Check]] = None, would_change: Optional[list[Any]] = None,
               migration: bool = True, started: bool = False, needs_init: bool = True,
               verdict: Optional[str] = None, could_not_check: Optional[list[str]] = None,
               facts: Optional[list[Fact]] = None) -> tuple[int, str]:
    report = Report(command="check", config=CONFIG, checks=checks if checks is not None else [NOT_PREPARED],
                    facts=facts or [],
                    verdict=verdict or ("check: replication would not start: the target is not prepared" if code
                                        else "check: replication would start; init's checks pass"),
                    subject="check", exit_code=code,
                    data={"prepared": not needs_init, "needs_init": needs_init, "first_init": needs_init,
                          "started": started, "frozen": False, "dropped": None,
                          "would_change": WOULD_CHANGE if would_change is None else would_change,
                          "digest": DIGEST, "migration_needed": migration,
                          **({"could_not_check": could_not_check} if could_not_check is not None else {})})
    return code, document(report)


# init's facts as the check child sends them before _dfr_meta exists (startup.first_reads_from, re-test
# Q-42) and its mapping's count (startup.tables_text).
READS = Fact("reads from", "5m before cutover_at 2026-12-03 04:59 UTC (baseline.start: at-timestamp)")
TABLES = Fact("tables", "12 replicated · 3 excluded")


def init_result(code: int = 0, *, checks: Optional[list[Check]] = None, data: Optional[dict[str, Any]] = None,
                verdict: Optional[str] = None) -> tuple[int, str]:
    report = Report(command="init", config=CONFIG, checks=checks or [Check("ok", "init", "passed")],
                    verdict=verdict or ("init passed" if code == 0 else "init failed: 1 item blocks it"),
                    subject="init", exit_code=code, data=data or {})
    return code, document(report)


def sample(converted: int = 1204, tables: int = 12, failed: int = 0, *, code: Optional[int] = None) -> tuple[int, str]:
    per = {f"app.t{i}": {"converted": converted // tables + (1 if i < converted % tables else 0),
                         "failed": {}, "skipped": 0, "would_apply": 0, "older_than_target": 0, "notes": []}
           for i in range(tables)}
    checks = [Check("ok", "conversion", f"{converted:,} record(s) of {tables} table(s) converted, none failed")]
    if failed:
        per["app.orders"] = {"converted": 0, "failed": {"bad_value": failed}, "skipped": 0, "would_apply": 0,
                             "older_than_target": 0, "notes": []}
        checks = [Check("fail", "conversion", f"{failed} record(s) did not convert in app.orders (bad_value {failed})",
                        "fix the mapping", (dfr("run", "--dry-run", "--duration", "2m"),), "conversion_failed")]
    exit_code = (1 if failed else 0) if code is None else code
    report = Report(command="dry run", config=CONFIG, checks=checks, verdict="dry run passed", subject="dry run",
                    exit_code=exit_code)
    doc = {"schema_version": 1, "shards": 2, "records": converted + failed, "seconds": 30.0, "stopped": "duration",
           "written": 0, "unparseable": 0, "canary": 0, "reassembled": 0, "unmapped": {}, "tables": per,
           "failure_samples": [], "failures": failed}
    return exit_code, document(report, **doc)


# --------------------------------------------------------------------------- the fakes


class Runner:
    """subprocess.run for the children (runuser ... <config> <words>) and systemctl."""

    def __init__(self, **children: tuple[int, str]) -> None:
        self.children = {key: list(value) if isinstance(value, list) else [value] for key, value in children.items()}
        self.calls: list[list[str]] = []
        self.systemctl = 0

    def __call__(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        if argv[0] == "systemctl":
            return subprocess.CompletedProcess(argv, self.systemctl, "", "")
        words = argv[argv.index(CONFIG) + 1:]
        key = {"run": "sample" if "--dry-run" in words else "run", "check": "check", "init": "init"}[words[0]]
        answers = self.children.get(key)
        if not answers:
            raise AssertionError(f"no {key} child expected: {words}")
        code, stdout = answers.pop(0) if len(answers) > 1 else answers[0]
        return subprocess.CompletedProcess(argv, code, stdout, "")

    def words(self, kind: str) -> list[list[str]]:
        found = []
        for call in self.calls:
            if call[0] == "runuser":
                words = call[call.index(CONFIG) + 1:]
                if words[0] == kind or (kind == "sample" and "--dry-run" in words) or (
                        kind == "run" and words[:2] == ["run", "--check"]):
                    found.append(words)
        return found

    @property
    def systemctl_calls(self) -> list[list[str]]:
        return [call for call in self.calls if call[0] == "systemctl"]

    @property
    def child_calls(self) -> list[list[str]]:
        return [call for call in self.calls if call[0] == "runuser"]


class Units:
    def __init__(self, *states: UnitState) -> None:
        self.states = list(states)

    def __call__(self) -> Optional[UnitState]:
        return self.states.pop(0) if len(self.states) > 1 else self.states[0]


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


class Keyboard(Terminal):
    """A terminal's input: what is typed shows on the screen, as a terminal echoes it."""

    def __init__(self, typed: str, screen: io.StringIO) -> None:
        super().__init__(typed)
        self.screen = screen

    def readline(self, size: Optional[int] = -1) -> str:  # type: ignore[override]
        line = super().readline()
        self.screen.write(line)
        return line


def target(**fields: Any) -> SimpleNamespace:
    """The configuration's target as the screens read it (``TargetConfig``): a clone by default."""
    values: dict[str, Any] = dict(host=HOST, effective_port=3306, database="app", clone_of="app", existing=None,
                                  engine="aurora-mysql", host_label="app-fallback",
                                  place=lambda region=False: PLACE + (" in us-east-1" if region else ""))
    values.update(fields)
    made = SimpleNamespace(**values)
    made.noun = lambda: "the clone" if made.clone_of else (made.existing or "the target")
    return made


CFG = SimpleNamespace(target=target(), baseline=SimpleNamespace(mode="declared", cutover_at=CUTOVER))


@pytest.fixture(autouse=True)
def host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The activity log in the test's directory, the configuration a fake one, no sentinel, no
    teardown record, no drop marker and nothing changed since the unit started."""
    path = tmp_path / "activity.log"
    monkeypatch.setattr(activity, "current", activity.Settings(str(path), False))
    monkeypatch.setattr(activity, "_notes", [])
    monkeypatch.delenv(activity.OFF_ENV, raising=False)
    monkeypatch.setattr(start_cmd, "_load", lambda path, environ: CFG)
    monkeypatch.setattr(start_cmd, "_sentinel_detail", lambda cfg, directory: None)
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (None, None))
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: [])
    # The clone's 50-clone.yaml confirms the migration (canonical 7) only where a test says so.
    monkeypatch.setattr(start_cmd, "_clone_confirmed", lambda cfg: False)
    monkeypatch.setattr(activity, "_kept", [])
    return path


def start(runner: Runner, units: Units, *, gate: str = "ask", typed: str = "yes\n", euid: int = 0,
          config: str = CONFIG, verbose: bool = False, color: bool = False, **options: bool) -> tuple[int, str]:
    out = Terminal() if gate == "ask" else io.StringIO()
    stdin = Keyboard(typed, out) if gate == "ask" else io.StringIO("")
    code = run_start(config_path=config, options=StartOptions(**options), gate=Gate(gate, stdin, out, color=color),
                     out=out, err=out, verbose=verbose, runner=runner, read_unit=units, clock=lambda: NOW,
                     euid=lambda: euid, wait_seconds=0.0, sleep=lambda s: None,
                     environ={"DFR_STATE_DIR": "/var/lib/dsql-fallback-replicator",
                              "DFR_ENV_FILE": "/etc/dsql-fallback-replicator/env"})
    return code, out.getvalue()


def no_problems(screen: str) -> None:
    assert rendered_problems(screen, strict_width=True) == [], screen


# --------------------------------------------------------------------------- (a) not prepared, the first start


def test_a_not_prepared_first_start_asks_once_then_prepares_checks_samples_and_starts(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """G06-start-first-preview-prompt and G06-start-first-end: the clone's question confirmed the
    migration (canonical 7: 50-clone.yaml), so the preview asks only to prepare and replicate;
    after the word the stages are the live line's (none on a stand-in terminal), and the end is
    one line and the next: step. The record keeps the full preview, the check child's rows, the
    facts and the steps."""
    monkeypatch.setattr(start_cmd, "_clone_confirmed", lambda cfg: True)
    reads = f"cutover_at {CUTOVER:%Y-%m-%d %H:%M} UTC (baseline.start: at-timestamp)"
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False, reads_from=reads)],
                    check=full_check(facts=[READS, TABLES]), init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == 0
    assert screen == PREVIEW + "\n" + QUESTION + "yes\n" + DONE
    no_problems(screen)
    record = kept()
    assert record.startswith(PREVIEW_KEPT + "\n\n")
    assert ("\nchecks:\n"
            "  · prepared  not prepared: init has not run on this target [not_prepared]\n") in record
    assert ("\nfacts:\n"
            "  reads from  5m before cutover_at 2026-12-03 04:59:00 UTC\n"
            "  migration   confirmed by the clone's question (50-clone.yaml)\n") in record
    assert ("\nsteps:\n"
            "  ✓ init passed (0s)\n"
            "  ✓ the check passed (0s)\n"
            "  ✓ the 30s sample: 1,204 records of 12 tables converted, none failed (0s)\n"
            "  ✓ started: replication is on (pid 41234, since 05:12 UTC), enabled at boot\n") in record
    [init] = runner.words("init")
    # The clone's confirmation is the migration's: init's child gets the flag (canonical 7).
    assert init == ["init", "--yes", "--json", "--expect", DIGEST, "--again", "start", "--confirm-migration-complete"]
    assert runner.words("check") == [["check", "--json", "--for-start", "--again", "start"]]
    assert runner.words("sample") == [["run", "--dry-run", "--duration", "30s", "--max-records", "20000", "--json"]]
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
    assert activity._notes == ["init passed", "running, pid 41234"]          # the review of re-test batch 1, UX-3


def test_the_children_run_as_dfr_with_no_activity_line_and_no_question() -> None:
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    start(runner, Units(NEVER), typed="\n")
    for call in runner.child_calls:
        assert call[:5] == ["runuser", "-u", "dfr", "--", "env"]
        assert call[5:9] == ["DFR_STATE_DIR=/var/lib/dsql-fallback-replicator",
                             "DFR_ENV_FILE=/etc/dsql-fallback-replicator/env", "DFR_ACTIVITY=off", "DFR_NO_PROMPT=1"]


def test_the_childrens_timeouts() -> None:
    seen: dict[str, float] = {}
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample())

    def timed(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if argv[0] == "runuser":
            words = argv[argv.index(CONFIG) + 1:]
            seen["sample" if "--dry-run" in words else words[0]] = kwargs["timeout"]
        return runner(argv, **kwargs)

    start(timed, Units(NEVER, RUNNING))  # type: ignore[arg-type]
    assert seen == {"run": 120.0, "check": 300.0, "init": 1800.0, "sample": 120.0}


def test_enter_at_the_question_changes_nothing() -> None:
    """G06-start-declined: what came and what was asked, then the way to go ahead after all."""
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(runner, Units(NEVER), typed="\n")
    assert code == 0
    assert screen.endswith("(Enter cancels): \n"
                           "cancelled: nothing changed (got an empty line, not yes)\n"
                           "\n"
                           "next: [host] to go ahead after all, run it again:\n"
                           "    dfr start\n")
    assert runner.words("init") == [] and runner.systemctl_calls == []
    assert activity._notes == ["declined at the prompt"]
    # Another answer is quoted on the screen only; the record says "another answer".
    code, screen = start(Runner(run=NOT_PREPARED_RUN, check=full_check()), Units(NEVER), typed="y\n")
    assert code == 0 and 'cancelled: nothing changed (got "y", not yes)\n' in screen
    assert activity.said_text() == "cancelled: nothing changed (got another answer, not yes)"


def test_with_the_migration_confirmed_the_question_only_prepares_and_starts() -> None:
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(facts=[TABLES]))
    _, screen = start(runner, Units(NEVER), typed="\n", confirm_migration=True)
    assert "Has the migration" not in screen
    assert "\n" + QUESTION + "\n" in screen


def test_the_question_names_the_tables_the_check_counted(monkeypatch: pytest.MonkeyPatch) -> None:
    """Re-test P-19: the first start's question says what it replicates, from the check child's
    ``tables`` fact; without the fact it says it starts replication. A restart asks nothing
    when init only records the change."""
    monkeypatch.setattr(start_cmd, "_clone_confirmed", lambda cfg: True)

    def asked(facts: Optional[list[Fact]]) -> str:
        runner = Runner(run=NOT_PREPARED_RUN, check=full_check(facts=facts))
        _, screen = start(runner, Units(NEVER), typed="\n")
        return screen

    assert "\nType yes to prepare it and replicate 12 tables (Enter cancels): \n" in asked([TABLES])
    assert "\nType yes to prepare it and replicate 1 table (Enter cancels): \n" in asked(
        [Fact("tables", "1 replicated (1 with warnings) · 0 excluded")])
    assert "\nType yes to prepare it and start replication (Enter cancels): \n" in asked(None)
    # Without a terminal: the rows under line 1, next: the command with --yes; no glue on the screen.
    _, screen = start(Runner(run=NOT_PREPARED_RUN, check=full_check(facts=[TABLES])), Units(NEVER), gate="preview")
    assert screen.startswith("dry run: nothing changed (no terminal to ask in)\n" + PREVIEW.split("\n", 1)[1])
    assert screen.endswith("next: [host] prepare it and start replication:\n    dfr start --yes\n"), screen
    assert GLUE not in screen
    no_problems(screen)


# check's note when no SNS topic is set (init_cmd._notices): a note with its command (R6).
NOTICES = Check("info", "notices", "no SNS topic: nobody is told when the verdict changes",
                "to be told, set one, then run the preparation again",
                (dfr("config", "set", "observability.sns_topic_arn=<sns-topic-arn>"),))


def test_the_asking_screen_has_no_notices() -> None:
    """Re-test Q-61: the asking screen asks one thing; the notices are the record's (and
    --verbose's), under ``checks:``."""
    for gate in ("ask", "preview"):
        runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, NOTICES]))
        _, screen = start(runner, Units(NEVER), gate=gate, typed="\n")
        assert "notices" not in screen and "sns_topic_arn" not in screen, screen
        assert "\n  new schema       dfr in DSQL, with the table dfr._dfr_canary\n" in screen
        assert "· notices   no SNS topic: nobody is told when the verdict changes" in kept()
        no_problems(screen)
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, NOTICES]))
    _, screen = start(runner, Units(NEVER), typed="\n", verbose=True)
    assert "· notices   no SNS topic: nobody is told when the verdict changes" in screen
    assert 'dfr config set "observability.sns_topic_arn=<sns-topic-arn>"' in screen
    no_problems(screen)


def test_after_init_an_empty_sample_is_one_note_line() -> None:
    """Re-test P-7: the sample that read nothing is a · step of the record; the screen ends done."""
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample(0, 0))
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == 0 and screen.endswith("yes\n" + DONE)
    assert "  · the 30s sample: no CDC record of a replicated table was read (0s)\n" in kept()
    no_problems(screen)


def test_the_preview_reads_where_run_reads_from_the_check_child() -> None:
    """B7-R1: before init only the check child has the ``reads from`` fact (startup.first_reads_from);
    the record says it, and the preview of a target whose migration the question confirms."""
    trim = Fact("reads from", "the trim horizon (baseline.start: trim-horizon)")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(facts=[trim]))
    _, screen = start(runner, Units(NEVER), typed="\n")
    assert "\n  reads from       the trim horizon\n" in screen
    assert "  reads from  the trim horizon\n" in kept()
    no_problems(screen)


MIGRATES = {"where": PLACE, "what": "migrate _dfr_meta from 8 to 9, one way: an older version cannot read it "
            "after", "names": [], "verbose": False}


def test_a_migration_of_dfr_meta_is_one_way_in_init_s_list_and_in_the_question() -> None:
    """G06-start-later-one-way-preview (open decision 1 A): a later start whose init updates
    _dfr_meta asks, and says older builds cannot read it after; the record has the from-version."""
    older = Check("fail", "_dfr_meta", "_dfr_meta is at schema version 8", None, (), "state_store")
    runner = Runner(run=run_check(1, checks=[older], started=True),
                    check=full_check(would_change=[MIGRATES, WOULD_CHANGE[-1]], migration=False, started=True))
    code, screen = start(runner, Units(STOPPED), typed="\n")
    assert code == 0 and runner.words("init") == []
    assert screen.startswith("would change the clone app-fallback (one way):\n"
                             "  updated          _dfr_meta to schema 9 (older builds cannot read it)\n"
                             "\n"
                             "Type yes to update it and start replication (Enter cancels): \n"
                             "cancelled: nothing changed (got an empty line, not yes)\n")
    assert "  updated          _dfr_meta from schema 8 to 9 (older builds cannot\n" in kept()
    no_problems(screen)
    # Without a terminal: the dry run, and next: the command with --yes (exit 2).
    runner = Runner(run=run_check(1, checks=[older], started=True),
                    check=full_check(would_change=[MIGRATES], migration=False, started=True))
    code, screen = start(runner, Units(STOPPED), gate="preview")
    assert code == ExitCode.CONFIG_ERROR
    assert screen == ("dry run: nothing changed (no terminal to ask in)\n"
                      "  updated          _dfr_meta to schema 9 (older builds cannot read it)\n"
                      "\n"
                      "next: [host] update it and start replication:\n"
                      "    dfr start --yes\n")


def test_a_restart_that_migrates_dfr_meta_says_one_way(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["config.yaml"])
    unchecked = Check("warn", "configuration", "changed since init passed at 2026-12-01 09:00 UTC (mapping)",
                      "init checks the change", (dfr("start"),), "config_not_checked")
    runner = Runner(run=run_check(0, started=True, checks=[unchecked]),
                    check=full_check(0, checks=[unchecked], would_change=[MIGRATES], migration=False, started=True,
                                     needs_init=True))
    code, screen = start(runner, Units(RUNNING), typed="\n")
    assert code == 0 and runner.systemctl_calls == []
    assert screen.startswith("would change the clone app-fallback (one way):\n"
                             "  updated          _dfr_meta to schema 9 (older builds cannot read it)\n\n"
                             "Type yes to update it and restart replication (Enter cancels): \n"
                             "cancelled: nothing changed (got an empty line, not yes)\n")
    no_problems(screen)


def test_without_a_terminal_a_first_init_that_needs_the_migration_previews_with_the_confirmed_command() -> None:
    """G06-start-existing-preview's no-terminal form on a target whose migration no clone confirmed:
    the dry run, the rows, and next: once the migration's replication has stopped, with the flag."""
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(runner, Units(NEVER), gate="preview")
    assert code == ExitCode.CONFIG_ERROR
    assert screen.startswith("dry run: nothing changed (no terminal to ask in)\n"
                             "  new schema       dfr in DSQL, with the table dfr._dfr_canary\n")
    assert screen.endswith("\n  reads from       5m before cutover_at 2026-12-03 04:59 UTC\n"
                           "\n"
                           "next: [host] once the migration's replication has stopped:\n"
                           "    dfr start --yes --confirm-migration-complete\n"), screen
    no_problems(screen)
    assert runner.words("init") == [] and runner.systemctl_calls == []
    assert activity._notes == ["previewed (no terminal)"]


def test_yes_without_the_migration_confirmed_refuses_with_exit_2() -> None:
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(runner, Units(NEVER), gate="go")
    assert code == ExitCode.CONFIG_ERROR
    assert screen == ("refused: the migration is not confirmed finished\n\n"
                      "next: [host] once the migration's replication has stopped, confirmed:\n"
                      "    dfr start --yes --confirm-migration-complete\n")
    assert "the migration's replication into DSQL" in kept()          # the conditions: the record's
    no_problems(screen)
    assert runner.words("init") == [] and runner.systemctl_calls == []


def test_yes_on_a_database_that_exists_now_says_what_it_confirms_and_offers_the_terminal_first(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """F-UX-10: --yes alone confirms nothing on a database that exists now: refused (exit 2), the
    confirmed command by its name as next:, the conditions and the changes in the record."""
    _existing(monkeypatch)
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(runner, Units(NEVER), gate="go")
    assert code == ExitCode.CONFIG_ERROR
    said = " ".join(re.sub(r"^ *-- (copy from here|to here).*$", "", screen.replace(" \\\n", " "), flags=re.M).split())
    assert screen.splitlines()[0] == "refused: the changes on reporting-db are not confirmed"
    assert ("next: [host] once the migration's replication has stopped, confirmed: dfr start --yes "
            "--confirm-migration-complete --confirm-target reporting-db") in said
    record = " ".join(kept().split())
    for bullet in ("- the migration into DSQL is finished, and nothing replicates from reporting-db into DSQL",
                   "- nothing but the replicator writes to the replicated tables on it",
                   "rows that DSQL lacks are deleted"):
        assert bullet in record, bullet
    no_problems(screen)
    assert runner.words("init") == [] and runner.systemctl_calls == []


def test_yes_with_the_migration_confirmed_prepares_and_starts_without_asking() -> None:
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING), gate="go", confirm_migration=True)
    assert code == 0 and "Type yes" not in screen
    assert runner.words("init")[0][-1] == "--confirm-migration-complete"
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


def test_the_accept_flags_reach_both_children() -> None:
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample())
    start(runner, Units(NEVER, RUNNING), gate="go", confirm_migration=True, accept_row_count_mismatch=True,
          accept_rds_superuser=True)
    [check] = runner.words("check")
    [init] = runner.words("init")
    assert check[-2:] == ["--accept-row-count-mismatch", "--accept-rds-superuser"]
    assert init[-2:] == ["--accept-row-count-mismatch", "--accept-rds-superuser"]


def _existing(monkeypatch: pytest.MonkeyPatch) -> None:
    existing = SimpleNamespace(target=target(clone_of=None, existing="reporting-db", host_label="reporting-db",
                                             place=lambda region=False: "the database reporting-db"),
                               baseline=SimpleNamespace(mode="snapshot", cutover_at=None))
    monkeypatch.setattr(start_cmd, "_load", lambda path, environ: existing)


def test_a_first_start_into_a_database_that_exists_now_confirmed_by_its_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """F-13 (batch F's review): the whole first start in existing mode, without a question: the
    migration and the changes confirmed by the database's name, --accept-target-rows to both
    children (NC-37), --confirm-target <id> to init with the migration's confirmation (NC-36);
    then the unit started."""
    _existing(monkeypatch)
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING), gate="go", confirm_migration=True,
                         confirm_target="reporting-db", accept_target_rows=True)  # type: ignore[arg-type]
    assert code == 0, screen
    [check] = runner.words("check")
    [init] = runner.words("init")
    assert check[-1:] == ["--accept-target-rows"]
    assert init[-4:] == ["--confirm-migration-complete", "--confirm-target", "reporting-db", "--accept-target-rows"]
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
    no_problems(screen)


def test_a_first_start_into_a_database_that_exists_now_asks_for_its_name_in_a_terminal(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """G06-start-existing-preview: yes, once the migration's replication has stopped (canonical 7;
    the word is no longer the database's name); the preview names the database, the trigger's
    tail says the teardown restores it too, and where run reads from and who may write from now
    on. After yes, init gets the migration's flag and the database's name (NC-36)."""
    _existing(monkeypatch)
    drop = {"where": PLACE, "what": "save and drop 1 MySQL trigger (teardown or a rollback creates it again as its "
            "definer)", "names": ["app.trg_audit"], "verbose": False}
    changes = [WOULD_CHANGE[0], WOULD_CHANGE[1], WOULD_CHANGE[2], drop]
    reads = Fact("reads from", "5m before cutover_at 2026-12-18 02:53 UTC (baseline.start: at-timestamp)")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(facts=[reads, TABLES], would_change=changes))
    code, screen = start(runner, Units(NEVER), typed="\n")
    assert code == 0
    assert screen.startswith(
        "would prepare the database reporting-db for replication (one way):\n"
        "  new schema       dfr in DSQL, with the table dfr._dfr_canary\n"
        "  new database     _dfr_meta on reporting-db\n"
        "  dropped trigger  app.trg_audit (a rollback or the teardown restores it)\n"
        "  reads from       5m before cutover_at 2026-12-18 02:53 UTC\n"
        "  ! from now on, only replication may write to its 12 replicated tables\n"
        "\n"
        "Type yes once the migration's replication has stopped (Enter cancels): \n"), screen
    assert runner.words("init") == [] and runner.systemctl_calls == []
    no_problems(screen)
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING), typed="yes\n")
    assert code == 0, screen
    [init] = runner.words("init")
    assert init[-3:] == ["--confirm-migration-complete", "--confirm-target", "reporting-db"]
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
    # The record: the migration confirmed at the question.
    assert "  migration   confirmed at the question\n" in kept()


def test_more_than_five_triggers_show_the_first_five_unless_verbose() -> None:
    names = [f"app.trg_{i}" for i in range(7)]
    changes = [{"where": "target", "what": "save and drop 7 MySQL triggers", "names": names, "verbose": False},
               {"where": "dsql", "what": "create the canary table dfr.dfr_canary", "names": []},
               {"where": "target", "what": "record that init passed", "names": [], "verbose": True}]
    assert start_cmd.change_lines(changes, host=HOST, verbose=False) == [
        f"  on {HOST}", "    save and drop 7 MySQL triggers:",
        "      app.trg_0, app.trg_1, app.trg_2, app.trg_3, app.trg_4 and 2 more",
        "      (--verbose lists them)", "  in DSQL", "    create the canary table dfr.dfr_canary"]
    verbose = start_cmd.change_lines(changes, host=HOST, verbose=True)
    # Each place once, in the list's order (as dfr check shows it): the verbose row joins its place.
    assert "app.trg_6" in " ".join(verbose)
    assert verbose[verbose.index("  in DSQL") - 1] == "    record that init passed"


# --------------------------------------------------------------------------- (b) prepared, the first start


def test_b_a_prepared_first_start_samples_before_the_question() -> None:
    """G06-start-prepared-first-start: init ran and asked on its own, so no preview and no question
    (dfr stop undoes the start); the sample before it, where run reads from, the record's."""
    runner = Runner(run=run_check(started=False, reads_from="cutover_at 2026-12-03 04:59 UTC (baseline.start: "
                                  "at-timestamp)", start_before=START_BEFORE),
                    check=full_check(0, checks=[Check("ok", "prepared", "init passed")], would_change=[],
                                     migration=False, needs_init=False),
                    sample=sample())
    for gate in ("ask", "preview"):         # without a terminal too: a start that no longer asks just runs
        code, screen = start(runner, Units(NEVER, RUNNING), gate=gate, typed="")
        assert code == 0
        assert screen == DONE, screen
        no_problems(screen)
        record = kept()
        assert ("steps:\n"
                "  ✓ the 30s sample: 1,204 records of 12 tables converted, none failed (0s)\n"
                "  · reads from 5m before cutover_at 2026-12-03 04:59:00 UTC\n"
                "  ✓ started: replication is on (pid 41234, since 05:12 UTC), enabled at boot\n") in record, record
    assert runner.words("init") == []


def test_the_first_start_in_snapshot_mode_loads_the_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(start_cmd, "_load", lambda path, environ: replace_baseline("snapshot"))
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING), gate="go")
    assert code == 0
    assert screen == ("done: replication is on\n"
                      "\n"
                      "next: [host] load every table from DSQL:\n"
                      "    dfr admin resync --all\n")           # it asks; its end gives the wait
    no_problems(screen)


def test_every_start_s_next_waits_until_replication_is_current() -> None:
    """Decision 2 of 2026-12-18: status --wait waits until every table has a verification result."""
    out = io.StringIO()
    service_cmd.watch_next(out, snapshot=False)
    assert out.getvalue() == "\nnext: [host] wait until every table is compared:\n    dfr status --wait\n"
    out = io.StringIO()
    service_cmd.watch_next(out, snapshot=True, into="app")
    assert out.getvalue() == "\nnext: [host] load every table from DSQL:\n    dfr admin resync --all\n"
    no_problems(out.getvalue())


def replace_baseline(mode: str) -> Any:
    return SimpleNamespace(target=CFG.target, baseline=SimpleNamespace(mode=mode, cutover_at=CUTOVER))


# --------------------------------------------------------------------------- (c) running


def test_c_running_with_nothing_changed_starts_no_child() -> None:
    """G06-start-already-running: nothing to do, and how it is doing; the pid and its age are the
    record's."""
    runner = Runner()
    code, screen = start(runner, Units(LONG_RUNNING))
    assert code == 0 and runner.calls == []
    assert screen == ("nothing to do: replication is already on\n"
                      "\n"
                      "next: [host] see how it is doing:\n"
                      "    dfr status\n")
    assert kept() == ("\n"
                      "  · running   pid 41234, since 2026-11-30 03:12 UTC (3d 2h), enabled\n"
                      "              at boot\n"
                      "  · changed   no configuration file or env file is newer than its start\n")
    assert activity._notes == ["already running, pid 41234"]


def test_running_not_enabled_at_boot_asks_to_enable_it() -> None:
    """G06-start-already-running's variant: enabling is reversible, so no question; it enables it."""
    runner = Runner()
    code, screen = start(runner, Units(replace(RUNNING, enabled="disabled"), RUNNING), typed="")
    assert code == 0
    assert screen == "done: replication now starts at boot too\n"
    assert runner.systemctl_calls == [["systemctl", "enable", UNIT]]
    assert activity._notes == ["enabled at boot"]


def test_c_a_changed_configuration_is_the_restart_path_and_restarts_only_after_the_word(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A mapping change that drops a newly replicated table's trigger asks before the restart
    (G06-start-later-one-way-preview's restart form): one way, so yes first."""
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["config.d/90-local.yaml"])
    unchecked = Check("warn", "configuration", "changed since init passed at 2026-12-01 09:00 UTC (mapping)",
                      "init checks the change", (dfr("start"),), "config_not_checked")
    changes = [{"where": PLACE, "what": "save and drop 2 MySQL triggers (a rollback creates them again)",
                "names": ["billing.trg_audit", "billing.trg_sum"]}]
    runner = Runner(run=run_check(0, started=True, checks=[unchecked]),
                    check=full_check(0, checks=[unchecked], would_change=changes, migration=False, started=True,
                                     needs_init=True))
    code, screen = start(runner, Units(RUNNING), typed="\n")
    assert code == 0 and runner.systemctl_calls == [] and runner.words("init") == []
    assert screen == (
        "would change the clone app-fallback (one way):\n"
        "  dropped trigger  billing.trg_audit\n"
        "  dropped trigger  billing.trg_sum\n"
        "  saved            the 2 triggers' definitions (a rollback restores them)\n"
        "\n"
        "Type yes to change it and restart replication (Enter cancels): \n"
        "cancelled: nothing changed (got an empty line, not yes)\n"
        "\n"
        "next: [host] to go ahead after all, run it again:\n"
        "    dfr start\n")
    no_problems(screen)
    runner = Runner(run=[run_check(0, started=True, checks=[unchecked]), run_check(0)],
                    check=full_check(0, checks=[unchecked], would_change=changes, migration=False, started=True),
                    init=init_result())
    code, screen = start(runner, Units(RUNNING, replace(RUNNING, main_pid=41300)))
    assert code == 0
    assert runner.words("init") == [["init", "--yes", "--json", "--expect", DIGEST, "--again", "start"]]
    assert runner.systemctl_calls == [["systemctl", "restart", UNIT]]
    assert screen.endswith("yes\ndone: replication restarted with the changed configuration\n\n"
                           "next: [host] wait until every table is compared:\n    dfr status --wait\n")
    assert "  ✓ restarted: replication is on (pid 41300, since 05:12 UTC), enabled\n    at boot\n" in kept()
    assert runner.words("sample") == []


def test_a_changed_env_file_restarts_without_init(monkeypatch: pytest.MonkeyPatch) -> None:
    """A restart is undone by another: no question; a unit not enabled at boot is enabled first."""
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["the env file"])
    runner = Runner(run=run_check(0, started=True))
    code, screen = start(runner, Units(replace(RUNNING, enabled="disabled"), RUNNING), typed="")
    assert code == 0 and "Type" not in screen
    assert screen.startswith("done: replication restarted with the changed configuration\n")
    assert "  · the configuration changed since the replicator started (in the\n    env file)\n" in kept()
    assert runner.words("check") == [] and runner.words("init") == []
    assert runner.systemctl_calls == [["systemctl", "enable", UNIT], ["systemctl", "restart", UNIT]]


def test_a_restart_the_check_refuses_leaves_the_running_run_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["config.yaml"])
    infeasible = Check("fail", "mapping", "2 tables cannot be replicated: app.audit (no primary key on the target)",
                       "see why", (dfr("status", "--tables", "app.audit"),), "infeasible")
    runner = Runner(run=run_check(1, checks=[infeasible]))
    code, screen = start(runner, Units(RUNNING))
    assert code == 1 and runner.systemctl_calls == []
    # Conventions §2: line 1, the ✗ row, next: clears it; the child's exit is the activity note's.
    assert screen == ("refused: 1 check fails\n"
                      "  ✗ mapping: 2 tables cannot be replicated\n"
                      "\n"
                      "next: [host] see why:\n"
                      "    dfr status --tables app.audit\n")
    assert "2 tables cannot be replicated: app.audit (no primary key on the target)" in " ".join(kept().split())
    assert "run --check exit" not in screen and "Type" not in screen
    assert activity._notes == ["refused: run --check exit 1"]
    no_problems(screen)


# --------------------------------------------------------------------------- (d) (e) frozen, dropped, taken down


# The plan's item as run --check writes it (F13: the when, who and why on its first line).
FROZEN = Check("fail", "replication", "frozen at 2026-12-04 10:03 UTC by jdoe: DSQL incident INC-1234; the "
               "application writes to the target now", None, (), "frozen")


def test_d_frozen_refuses_with_exit_4() -> None:
    runner = Runner(run=run_check(4, checks=[FROZEN], frozen=True))
    code, screen = start(runner, Units(STOPPED))
    assert code == ExitCode.FROZEN
    assert screen == ("refused: replication is frozen by rollback (2026-12-04 10:03 UTC, jdoe)\n"
                      "\n"
                      "next: [host] keep replication off at boot:\n"
                      "    dfr stop --disable\n")
    # The reason (DSQL incident INC-1234) is the record's, with the plan's item.
    assert "DSQL incident INC-1234" in " ".join(kept().split())
    no_problems(screen)
    assert runner.systemctl_calls == [] and runner.words("check") == []
    assert activity._notes == ["refused: frozen"]


def test_e_after_a_drop_it_refuses_and_names_the_explicit_path(monkeypatch: pytest.MonkeyPatch) -> None:
    marker = DropMarker(datetime(2026, 12, 5, 8, 0, tzinfo=timezone.utc), "jdoe", True, HOST, 3306, "app")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (None, marker))
    runner = Runner(run=NOT_PREPARED_RUN)
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.CONFIG_ERROR
    assert screen == (
        "refused: the replication state of this target was dropped\n"
        "\n"
        "next: [host] rebuild it from DSQL:\n"
        f"{copy_marker(2, indent=2)}\n"
        "    dfr config set baseline.mode=snapshot baseline.start=at-timestamp \\\n"
        "      baseline.cutover_at=2026-12-05T08:00:00Z\n"
        f"{copy_marker(None, indent=2)}\n")
    assert "dropped at 2026-12-05 08:00 UTC (jdoe, dfr admin state drop)" in kept()
    no_problems(screen)
    assert runner.words("init") == [] and runner.systemctl_calls == []


def test_an_init_after_the_drop_ends_the_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    marker = DropMarker(datetime(2026, 12, 5, 8, 0, tzinfo=timezone.utc), "jdoe", True, HOST, 3306, "app")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (None, marker))
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample())
    code, _ = start(runner, Units(NEVER, RUNNING), gate="go")
    assert code == 0 and runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


def test_after_a_teardown_it_refuses_and_names_the_aws_part(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """G06-start-taken-down: between the parts (the stream is still there) the AWS part is left;
    both parts done, the files moved away and configure again (canonical 1's block: bare dfr's and
    configure's, ``host_state.move_away_block``: this host's directory, config.d when it is there,
    and the directory named after the host part's time, as bare dfr's, so that a second paste never
    moves a configuration written since: the second review of the 2026-12-19 fixes)."""
    from dsql_fallback_replicator import host_state

    record = SimpleNamespace(host_done_at=datetime(2026, 12, 6, 9, 0, tzinfo=timezone.utc), by="jdoe")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (record, None))
    monkeypatch.setattr(host_state, "configured_again", lambda path, after: None)
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.CONFIG_ERROR
    assert screen == ("refused: the fallback is being taken down\n"
                      "\n"
                      "next: [admin shell] delete the AWS resources:\n"
                      "    cd ~/dfr-setup && ./dfr-run teardown\n")
    held = kept()
    assert "\n\nthe teardown's host part: 2026-12-06 09:00 UTC (jdoe)\n" in held, held
    assert "dfr init" not in held, held
    no_problems(screen)
    assert runner.words("init") == [] and runner.systemctl_calls == []
    # The Kinesis stream is gone too (init's checks read it): nothing left to take down.
    gone = Check("fail", "Kinesis stream", "the stream does not exist", None, (), "kinesis_missing")
    (tmp_path / "config.d").mkdir()          # this host's drop-in directory is there: it moves too
    monkeypatch.setattr(host_state, "drop_in_dir", lambda path: tmp_path / "config.d")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, gone]))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.CONFIG_ERROR
    assert screen == (
        "refused: the fallback is taken down\n"
        "\n"
        f"next: [host] {host_state.NEW_FALLBACK_NOTE}:\n"
        f"{copy_marker(5, indent=2)}\n"
        "    E=/etc/dsql-fallback-replicator\n"
        "    D=$E/taken-down-20261206-0900 &&\n"
        '    sudo mkdir "$D" &&\n'
        '    sudo mv $E/config.yaml $E/config.d "$D"/ &&\n'
        "    dfr configure\n"
        f"{copy_marker(None, indent=2)}\n")
    no_problems(screen)
    assert activity.said_text() == "refused: the fallback is taken down"
    # The block is the one bare dfr and configure print, word for word (canonical 1).
    assert [line.strip() for line in screen.splitlines()[4:9]] == host_state.move_away_block(CONFIG,
                                                                                            record.host_done_at)
    # The record (G06-start-taken-down): the host part's time after one blank line, and the check
    # child's rows with the Kinesis item the judgement read; init's steps are no way on here.
    held = kept()
    assert held.startswith("\nthe teardown's host part: 2026-12-06 09:00 UTC (jdoe)\n"), held
    assert "[kinesis_missing]" in held and "the stream does not exist" in held, held
    assert "dfr init" not in held and "then:" not in held, held
    # No drop-in directory: the mv names the file alone, so it cannot fail before dfr configure.
    (tmp_path / "config.d").rmdir()
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, gone]))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.CONFIG_ERROR and '    sudo mv $E/config.yaml "$D"/ &&\n' in screen, screen
    assert "config.d" not in screen
    no_problems(screen)


def test_after_a_teardown_configured_again_it_points_at_dfr_s_preparation(monkeypatch: pytest.MonkeyPatch) -> None:
    """V5: both parts done and the host configured again since. Before the clone the checks give
    the AWS preparation (aws_missing, cdc_not_active): its not yet, the preparation as next:
    (exit 2 stays)."""
    from dsql_fallback_replicator import host_state
    from dsql_fallback_replicator.runnable import run_command

    record = SimpleNamespace(host_done_at=datetime(2026, 12, 6, 9, 0, tzinfo=timezone.utc), by="jdoe")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (record, None))
    # dfr's words for each (G02): before a preparation, the resources; after one (its item's note
    # is the preparation again), or a CDC stream that delivers no more, the preparation not complete.
    not_created = (f"not yet: {host_state.AWS_NOT_DONE}", host_state.AWS_BLOCK_NOTE, "prepare")
    not_complete = (f"not yet: {host_state.AWS_NOT_COMPLETE}", host_state.AWS_AGAIN_NOTE, "prepare")
    cases = [("aws_missing", "create them", "prepare", not_created),
             ("aws_missing", host_state.AWS_AGAIN_NOTE, "prepare", not_complete),
             ("cdc_not_active", "create them", "prepare", not_complete),
             ("cdc_not_active", "create a new CDC stream", "stream",
              (f"not yet: {host_state.AWS_NOT_COMPLETE}", "create a new CDC stream", "stream"))]
    for code, note, form, (first, label, step) in cases:
        child = run_check(1, started=False, checks=[Check(
            "fail", "prepared", "not yet: the host has no access to the Kinesis stream dfr-cdc", note,
            (run_command(form),), code)])
        runner = Runner(run=child, check=full_check())
        exit_code, screen = start(runner, Units(NEVER))
        assert exit_code == ExitCode.CONFIG_ERROR
        assert screen == (f"{first}\n"
                          "\n"
                          f"next: [admin shell] {label}:\n"
                          f"    cd ~/dfr-setup && ./dfr-run {step}\n"), (code, note, screen)
        no_problems(screen)
        assert runner.words("check") == [] and runner.systemctl_calls == []


@pytest.mark.parametrize("again", [False, True])
def test_after_a_teardown_a_denied_stream_is_its_aws_part_done(monkeypatch: pytest.MonkeyPatch, again: bool) -> None:
    """After the clone: the AWS part deletes the host's policies, so the stream reads as denied once
    it is done, as dfr counts it (next_cmd.AWS_PART_DONE): never "delete the AWS resources".
    Configured again since: the preparation's not yet."""
    from dsql_fallback_replicator import host_state

    record = SimpleNamespace(host_done_at=datetime(2026, 12, 6, 9, 0, tzinfo=timezone.utc), by="jdoe")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (record, None))
    monkeypatch.setattr(host_state, "configured_again", lambda path, after: NOW if again else None)
    denied = Check("fail", "Kinesis stream", "access to the stream was denied (AccessDenied)", None, (),
                   "kinesis_denied")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, denied]))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.CONFIG_ERROR
    assert "teardown" not in screen.splitlines()[-1], screen
    if again:
        assert screen.startswith("not yet: the AWS resources are not created\n"), screen
    else:
        assert screen.startswith("refused: the fallback is taken down\n"), screen
    no_problems(screen)


def test_frozen_on_a_unit_off_at_boot_names_nothing_to_run() -> None:
    code, screen = start(Runner(run=run_check(4, checks=[FROZEN], frozen=True)), Units(NEVER))
    assert code == ExitCode.FROZEN and "next:" not in screen


# --------------------------------------------------------------------------- (f) no terminal


def test_yes_starts_without_asking() -> None:
    runner = Runner(run=run_check(started=True))
    code, screen = start(runner, Units(STOPPED, RUNNING), gate="go")
    assert code == 0 and "Type" not in screen
    assert screen == DONE
    # The pid is the record's and the activity note's (G06-start-after-stop).
    assert "  ✓ started: replication is on (pid 41234, since 05:12 UTC), enabled at boot\n" in kept()
    assert activity._notes[-1] == "running, pid 41234"
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


def test_nothing_runs_systemctl_before_the_word() -> None:
    """Only a first init (and a one-way one) asks: Enter, a word that is not yes and no terminal
    run neither init nor systemctl."""
    for gate, typed in (("ask", "\n"), ("ask", "y\n"), ("preview", "")):
        runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
        start(runner, Units(NEVER), gate=gate, typed=typed)
        assert runner.systemctl_calls == [] and runner.words("init") == [], gate


# --------------------------------------------------------------------------- (g) the sample


def test_force_accepts_a_failed_sample() -> None:
    """--force starts, and one ! row under line 1 says what went to dead letters (G06)."""
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample(failed=37))
    code, screen = start(runner, Units(NEVER, RUNNING), gate="go", force=True)
    assert code == 0 and runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
    assert screen == ("done: replication is on\n"
                      "  ! 37 records of app.orders went to dead letters\n"
                      "\n"
                      "next: [host] wait until every table is compared:\n"
                      "    dfr status --wait\n")
    no_problems(screen)


def test_a_sample_that_reads_no_record_is_said_once() -> None:
    """Re-test P-7: no record read is no blocker: the screen says done, and the step is the
    record's (and --verbose's), once."""
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample(0, 1))
    code, screen = start(runner, Units(NEVER, RUNNING), typed="yes\n", verbose=False)
    assert code == 0 and screen == DONE
    assert "  · the 30s sample: no CDC record of a replicated table was read (0s)\n" in kept()
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample(0, 1))
    code, screen = start(runner, Units(NEVER, RUNNING), typed="yes\n", verbose=True)
    assert code == 0 and screen.startswith(DONE)
    assert screen.count("no CDC record of a replicated table was read") == 1
    assert "dfr run --dry-run" not in screen
    no_problems(screen)


# --------------------------------------------------------------------------- (h) (i) init after the word


def test_i_init_that_says_changed_since_shown_refuses_with_the_new_list_and_no_systemctl() -> None:
    changes = [{"where": PLACE, "what": "save and drop 5 MySQL triggers (a rollback creates them again)",
                "names": [*TRIGGERS, "app.trg_new", "app.trg_newer"]}]
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(),
                    init=init_result(2, data={"code": "changed_since_shown", "would_change": changes},
                                     verdict="init refused"))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.CONFIG_ERROR and runner.systemctl_calls == []
    # Line 1, one blank line, next: (no reassurance in its label); the new list is the record's:
    # the next run shows it before it asks.
    assert screen.endswith(
        " (Enter cancels): yes\n"
        "refused: what init would change changed since it was shown\n"
        "\n"
        "next: [host] see the new list:\n"
        "    dfr start\n")
    assert "it would change now" not in screen and "dropped trigger  app.trg_new" not in screen
    no_problems(screen)
    held = kept()
    assert ("\n\nit would change now:\n"
            "  dropped trigger  app.trg_audit\n"
            "  dropped trigger  app.trg_stock\n"
            "  dropped trigger  app.trg_total\n"
            "  dropped trigger  app.trg_new\n"
            "  dropped trigger  app.trg_newer\n"
            "  saved            the 5 triggers' definitions (a rollback restores them)\n") in held, held
    assert activity._notes[-1] == "refused: changed since shown"
    # The start's own flags come back in its command.
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(),
                    init=init_result(2, data={"code": "changed_since_shown", "would_change": changes},
                                     verdict="init refused"))
    code, screen = start(runner, Units(NEVER), confirm_migration=True, accept_rds_superuser=True)
    assert code == ExitCode.CONFIG_ERROR and runner.systemctl_calls == []
    assert screen.endswith("next: [host] see the new list:\n"
                           "    dfr start --confirm-migration-complete --accept-rds-superuser\n"), screen
    no_problems(screen)


# --------------------------------------------------------------------------- (j) the sentinel


# --------------------------------------------------------------------------- (k) verbose


# --------------------------------------------------------------------------- refusals and outages


def test_another_configuration_is_refused_with_the_foreground_command() -> None:
    runner = Runner()
    with pytest.raises(ReplicatorError) as refused:
        start(runner, Units(NEVER), config="/etc/dsql-fallback-replicator/rehearsal.yaml")
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR and runner.calls == []
    assert [c.text for c in refused.value.commands] == [
        "sudo -u dfr DFR_STATE_DIR=/var/lib/dsql-fallback-replicator DFR_ENV_FILE=/etc/dsql-fallback-replicator/env "
        "/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator /etc/dsql-fallback-replicator/rehearsal.yaml run"]
    assert problems(refused.value.commands) == []


def test_not_root_is_refused_with_the_wrapper_command() -> None:
    with pytest.raises(ReplicatorError) as refused:
        start(Runner(), Units(NEVER), euid=1000)
    assert refused.value.what == "dfr start runs systemctl as root: run it through dfr"
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR


def test_a_missing_unit_points_at_the_install_script() -> None:
    with pytest.raises(ReplicatorError) as refused:
        start(Runner(), Units(unit(load="not-found", enabled=None)))
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR
    assert [c.text for c in refused.value.commands] == ["sudo sh ~/dfr/deploy/install.sh"]


OUTAGE = Check("fail", "target", "connection refused", "run reconnects", (dfr("status"),), "target_unreachable",
               kind="unavailable")


def test_could_not_check_before_the_first_start_refuses_with_exit_3() -> None:
    runner = Runner(run=run_check(3, checks=[OUTAGE], started=None,
                                  verdict="cannot tell: the target does not answer"))
    code, screen = start(runner, Units(NEVER))
    assert code == 3 and runner.systemctl_calls == []
    # Line 1 names who does not answer and why; no row says it again; its step is next:.
    assert screen == ("cannot tell: the target does not answer (connection refused)\n"
                      "\n"
                      "next: [host] run reconnects:\n"
                      "    dfr status\n")
    assert "  ✗ target  connection refused [target_unreachable]\n" in kept()


def test_could_not_check_after_the_first_start_starts_anyway(host: Path) -> None:
    host.write_text("2026-12-02T05:12:27Z  systemd  run  → exit 1 · 1.2s · error: lost\n")
    runner = Runner(run=run_check(3, checks=[OUTAGE], started=None,
                                  verdict="cannot tell: the target does not answer"))
    code, screen = start(runner, Units(STOPPED, RUNNING), gate="go")
    assert code == 0
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
    assert runner.words("check") == []


def test_a_check_that_says_no_starts_nothing_and_asks_nothing() -> None:
    infeasible = Check("fail", "mapping", "2 tables cannot be replicated", "see why",
                       (dfr("status", "--tables", "app.audit"),), "infeasible")
    runner = Runner(run=run_check(1, started=True, checks=[infeasible]))
    code, screen = start(runner, Units(STOPPED))
    assert code == 1 and "Type" not in screen and runner.systemctl_calls == []
    assert screen == ("refused: 1 check fails\n"
                      "  ✗ mapping: 2 tables cannot be replicated\n"
                      "\n"
                      "next: [host] see why:\n"
                      "    dfr status --tables app.audit\n")
    assert "run --check exit" not in screen
    assert activity._notes == ["refused: run --check exit 1"]


def test_a_misspelt_include_schemas_stops_the_first_start_before_its_question() -> None:
    """Re-test P-21: init's warning let the first start go on, and run replicated none of the
    schema's tables. The check child's fail (no code: init does not clear it) refuses at once."""
    misspelt = Check("fail", "mapping", "1 schema of mapping.include_schemas is not in DSQL: Ecommerce\n"
                     "the replicator does not see it in DSQL: a misspelt name, or no table the DSQL role can read",
                     "fix mapping.include_schemas, or let the DSQL role read its tables (it sees: ecommerce)",
                     (), None)
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, misspelt]))
    code, screen = start(runner, Units(NEVER))
    assert code == 1 and "Type" not in screen and runner.systemctl_calls == [] and runner.words("init") == []
    # One line per row (conventions §2); why and the remedy are the record's.
    assert screen == (
        "refused: 1 check fails\n"
        "  ✗ mapping: 1 schema of mapping.include_schemas is not in DSQL: Ecommerce\n"
        "\n"
        "next: [host] fix it, then start again:\n"
        "    dfr start\n")
    held = kept()
    assert "fix mapping.include_schemas, or let the DSQL role read its" in held
    assert "a misspelt name, or no table the DSQL role can read" in " ".join(held.split())
    no_problems(screen)


INFEASIBLE = Check("fail", "mapping", "2 tables cannot be replicated: app.audit (no primary key on the target)",
                   "see why", (dfr("status", "--tables", "app.audit"),), "infeasible")


def test_a_freeze_the_check_after_init_finds_is_the_frozen_refusal() -> None:
    """A rollback froze the target while init ran: the check after it exits 4, and start refuses as
    a freeze refuses (exit 4), with what init made and nothing to do (never "start again")."""
    frozen = Check("fail", "replication", "frozen at 2026-12-03 05:10 UTC by jdoe: DSQL incident; the "
                   "application writes to the target now", "do not start replication; to return to DSQL, "
                   "follow its steps (runbook, Returning to DSQL after a rollback)", (), "frozen")
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(int(ExitCode.FROZEN), started=False, checks=[frozen],
                                                     frozen=True)],
                    check=full_check(), init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == ExitCode.FROZEN and runner.systemctl_calls == [] and runner.words("sample") == []
    assert screen.endswith(" (Enter cancels): yes\n"
                           "refused: replication is frozen by rollback (2026-12-03 05:10 UTC, jdoe)\n"
                           "  done  the clone is prepared for replication\n")
    assert "start again" not in screen and "to do" not in screen
    assert activity._notes == ["init passed", "refused: frozen"]
    no_problems(screen)


def test_an_init_child_that_cannot_reach_dsql_after_the_first_start_starts_with_a_look(
        monkeypatch: pytest.MonkeyPatch) -> None:
    unchecked = Check("warn", "configuration", "changed since init passed at 2026-12-01 09:00 UTC (mapping)",
                      "init checks the change", (dfr("start"),), "config_not_checked")
    dsql = Check("fail", "DSQL", "cannot connect to Aurora DSQL", None, (), "dsql_unreachable", kind="unavailable")
    runner = Runner(run=run_check(0, started=True, checks=[unchecked]),
                    check=full_check(3, checks=[dsql], started=True, verdict="check: cannot tell: DSQL"))
    code, screen = start(runner, Units(STOPPED, RUNNING), typed="yes\n")
    assert code == 0 and screen == DONE
    assert ("  ! init cannot tell whether the change is right: DSQL is out of reach;\n"
            "    replication starts with it unchecked") in kept()
    assert runner.words("init") == []
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


def test_a_prepared_target_with_dsql_out_of_reach_before_the_first_start_names_dsql() -> None:
    """check's own dsql_down verdict has no ``cannot tell: `` part: start says what could not be
    checked, never "replication would start" inside a "cannot tell" (review R1-START-A)."""
    ok = Check("ok", "prepared", "init passed", None, (), None)
    dsql = Check("warn", "DSQL", "cannot connect to Aurora DSQL", None, (), "dsql_unreachable", kind="unavailable")
    runner = Runner(run=run_check(0, started=False, checks=[ok]),
                    check=full_check(3, checks=[ok, dsql], started=False, needs_init=False,
                                     verdict="check: replication would start; DSQL could not be checked "
                                             "(replication does not need it)", could_not_check=["DSQL"]))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    assert screen == ("cannot tell: DSQL could not be checked\n"
                      "\n"
                      "next: [host] see what the checks say:\n"
                      "    dfr check\n")
    assert "  ! DSQL      cannot connect to Aurora DSQL [dsql_unreachable]\n" in kept()
    no_problems(screen)


def test_the_check_child_out_of_reach_before_the_first_start_blocks() -> None:
    dsql = Check("fail", "DSQL", "cannot connect to Aurora DSQL", None, (), "dsql_unreachable", kind="unavailable")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(3, checks=[dsql], verdict="check: cannot tell: DSQL"))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    assert screen == ("cannot tell: DSQL does not answer (cannot connect to Aurora DSQL)\n"
                      "\n"
                      "next: [host] see what the checks say:\n"
                      "    dfr check\n")


def test_a_start_that_systemd_fails_points_at_dfr_check() -> None:
    """G06: line 1 'stopped at starting replication: exit code 2 (config error)' (the replicator's
    exit with its own meaning does not fit), then dfr check (exit 1); the record's row says it
    whole."""
    failed = UnitState(load="loaded", active="failed", sub="failed", result="exit-code", exit_code=2, main_pid=None,
                       restarts=0, since=None, exited_at=NOW, enabled="enabled")
    runner = Runner(run=run_check(started=True))
    code, screen = start(runner, Units(STOPPED, failed), gate="go")
    assert code == 1
    assert screen == ("stopped at starting replication: exit code 2 (config error)\n"
                      "\n"
                      "next: [host] see what stops it:\n"
                      "    dfr check\n")
    assert "  ✗ not started: the replicator exited with code 2 (an operator must act:\n" in kept()
    no_problems(screen)


# --------------------------------------------------------------------------- the changed files


def test_the_files_newer_than_the_units_start(tmp_path: Path) -> None:
    config = tmp_path / "config.yaml"
    drop_ins = tmp_path / "config.d"
    drop_ins.mkdir()
    env = tmp_path / "env"
    for path in (config, drop_ins / "50-clone.yaml", drop_ins / "90-local.yaml", env):
        path.write_text("x: 1\n")
    old = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
    for path in (config, drop_ins / "50-clone.yaml", drop_ins / "90-local.yaml", env, drop_ins):
        os.utime(path, (old, old))
    since = datetime(2026, 6, 1, tzinfo=timezone.utc)
    assert CHANGED_FILES(str(config), str(env), since) == []
    os.utime(drop_ins / "90-local.yaml", None)
    os.utime(env, None)
    assert CHANGED_FILES(str(config), str(env), since) == ["config.d/90-local.yaml", "the env file"]
    os.utime(drop_ins / "90-local.yaml", (old, old))
    os.utime(env, (old, old))
    (drop_ins / "50-clone.yaml").unlink()          # taken out: the directory is newer
    assert CHANGED_FILES(str(config), str(env), since) == ["config.d/"]
    assert CHANGED_FILES(str(config), str(env), None) == ["config.yaml", "config.d/90-local.yaml", "the env file"]


def test_every_question_and_screen_is_within_76_columns() -> None:
    from dsql_fallback_replicator.cli.prompt import confirm_question
    from dsql_fallback_replicator.cli.report import question_lines

    for question in ("Type yes once the migration's replication has stopped (Enter cancels)",
                     f"Type yes to prepare it and replicate 1,234{GLUE}tables (Enter cancels)",
                     "Type yes to update it and restart replication (Enter cancels)",
                     confirm_question("yes", "prepare it and start replication")):
        assert all(len(line) <= 76 for line in question_lines(question).splitlines())


def test_service_cmd_width_is_76() -> None:
    assert service_cmd._WIDTH == 76


# --------------------------------------------------------------------------- children that do not finish


def _hangs(runner: Runner, kind: str, *, after: int = 0) -> Any:
    """``runner``, with the ``kind`` child (after ``after`` of them answered) not finishing in time."""
    seen = {"n": 0}

    def timed(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if argv[0] == "runuser":
            words = argv[argv.index(CONFIG) + 1:]
            found = "sample" if "--dry-run" in words else words[0]
            if found == kind:
                seen["n"] += 1
                if seen["n"] > after:
                    runner.calls.append(list(argv))
                    raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
        return runner(argv, **kwargs)

    return timed


def test_a_check_after_init_that_does_not_finish_refuses_the_first_start_with_exit_3() -> None:
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(), init=init_result(), sample=sample())
    code, screen = start(_hangs(runner, "run", after=1), Units(NEVER, RUNNING))
    assert code == 3 and runner.systemctl_calls == [] and runner.words("sample") == []
    # F11 and X3: the step in words, not the child's argv; what init made stays said (P-23).
    assert screen.endswith(" (Enter cancels): yes\n"
                           "cannot tell: the check did not finish within 2m\n"
                           "  done   the clone is prepared for replication\n"
                           "  to do  start replication\n"
                           "\n"
                           "next: [host] see what the checks say:\n"
                           "    dfr check\n")
    assert "the check passed" not in kept()
    no_problems(screen)


def test_an_init_that_does_not_finish_refuses_and_claims_nothing_about_what_it_wrote() -> None:
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(_hangs(runner, "init"), Units(NEVER))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    # F11: what did not finish, in words; the child's argv is the record's.
    assert screen.endswith(" (Enter cancels): yes\n"
                           "stopped at preparing the clone: init did not finish within 30m\n"
                           "\n"
                           "next: [host] wait for it, then see what the checks say:\n"
                           "    dfr check\n")
    assert "nothing was written" not in screen and "--expect" not in screen
    record = kept()
    assert "the child: init --yes --expect " in record
    assert "it may still be running on the target; nothing was started\n" in record
    no_problems(screen)
    assert activity._notes == ["refused: init did not finish"]


def test_an_init_that_did_not_finish_after_the_first_start_does_not_restart(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["config.yaml"])
    unchecked = Check("warn", "configuration", "changed since init passed at 2026-12-01 09:00 UTC (mapping)",
                      "init checks the change", (dfr("start"),), "config_not_checked")
    runner = Runner(run=run_check(0, started=True, checks=[unchecked]),
                    check=full_check(0, checks=[unchecked], would_change=[], migration=False, started=True))
    code, _ = start(_hangs(runner, "init"), Units(RUNNING))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []


def test_an_init_that_raised_does_not_say_nothing_was_written() -> None:
    error = json.dumps({"error": {"kind": "runtime", "what": "lost the connection", "why": None}, "command": "init",
                        "exit_code": 1})
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(), init=(1, error))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    assert screen.endswith(" (Enter cancels): yes\n"
                           "stopped at preparing the clone: lost the connection\n"
                           "\n"
                           "next: [host] see what the checks say:\n"
                           "    dfr check\n")
    assert "nothing was written" not in screen


def test_an_init_that_stopped_in_its_apply_phase_shows_what_it_wrote_and_nothing_else() -> None:
    failed = Check("fail", "grants", "GRANT on _dfr_meta was refused", None, (), "grant_failed")
    report = Report(command="init", config=CONFIG, checks=[failed], verdict="init failed: 1 item blocks it",
                    subject="init", exit_code=1,
                    sections=[("init would change:", ["  in DSQL", "    create the canary table"]),
                              ("written before it stopped:", ["  the canary table dfr.dfr_canary"])])
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(), init=(1, document(report)))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    # Conventions §6: a stopped run's done and to do rows, and exactly one next: (its item has no
    # command of its own: what the checks say); the section is the record's.
    assert screen.endswith(" (Enter cancels): yes\n"
                           "stopped at preparing the clone: 1 check fails\n"
                           "  ✗ grants: GRANT on _dfr_meta was refused\n"
                           "  done   the canary table dfr.dfr_canary\n"
                           "  to do  the rest of the preparation, then start replication\n"
                           "\n"
                           "next: [host] see what the checks say:\n"
                           "    dfr check\n"), screen
    assert screen.count("next:") == 1
    assert "create the canary table" not in screen and "written before it stopped" not in screen
    no_problems(screen)
    held = kept()
    assert "\n\nwritten before it stopped:\n  the canary table dfr.dfr_canary\n" in held, held
    assert "[grant_failed]" in held

    # Nothing written (it stopped before its first write) and an earlier pass withdrawn: no done row;
    # the withdrawn pass is the record's. Too much written for one row: the record names it.
    withdrawn = "the pass of 2026-12-02 07:00 UTC is withdrawn: run does not start until init passes"
    for lines, done in ((["  nothing", withdrawn], None),
                        ([f"  the {name} table dfr.{name}" for name in ("canary", "second", "third", "fourth")],
                         "part of the preparation (see the record)")):
        report = replace(report, sections=[("written before it stopped:", lines)])
        runner = Runner(run=NOT_PREPARED_RUN, check=full_check(), init=(1, document(report)))
        code, screen = start(runner, Units(NEVER))
        assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
        rows = ([f"  done   {done}"] if done else []) + ["  to do  the rest of the preparation, then start replication"]
        assert "\n".join(["stopped at preparing the clone: 1 check fails",
                          "  ✗ grants: GRANT on _dfr_meta was refused", *rows, "",
                          "next: [host] see what the checks say:"]) in screen, screen
        assert "withdrawn" not in screen and "  done   nothing" not in screen
        no_problems(screen)
        held = kept()
        assert lines[-1] in held, held


# --------------------------------------------------------------------------- the word says what joins


def test_the_places_are_headed_as_dfr_check_heads_them() -> None:
    changes = [{"where": "aurora dsql", "what": "create the canary table", "names": []},
               {"where": HOST, "what": "create _dfr_meta", "names": []},
               {"where": "DSQL", "what": "grant", "names": []},
               {"where": f"on {HOST}", "what": "record the stream identity", "names": []}]
    assert start_cmd.change_lines(changes, host=HOST, verbose=False) == [
        "  in DSQL", "    create the canary table", "    grant", f"  on {HOST}", "    create _dfr_meta",
        "    record the stream identity"]


# --------------------------------------------------------------------------- before the clone (S15)


def no_clone_children(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, tuple[int, str]]:
    """The ``run --check --json`` and ``check --json --for-start`` children's documents before the
    clone, from the commands themselves on a configuration as configure writes it
    (``target.clone_of`` set, no ``config.d/50-clone.yaml``)."""
    from dsql_fallback_replicator import host_state
    from dsql_fallback_replicator.cli import check_cmd

    from .test_no_clone import Unopened, loaded

    cfg, path = loaded(tmp_path / "etc")
    monkeypatch.setattr(host_state, "HOST_CONFIG", str(path))      # the service's configuration
    out = io.StringIO()
    code = check_cmd.run_check(cfg, Unopened(tmp_path), config_label=str(path), out=out, as_json=True)
    full = check_cmd.full_check_report(cfg, Unopened(tmp_path), config_label=str(path), for_start=True,
                                       again="start")
    return {"run": (code, out.getvalue()), "check": (full.exit_code, document(full))}


def test_before_the_clone_it_refuses_with_no_clone_yet(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G06-start-before-clone: run --check says no clone yet, and start says not yet and refuses: no
    check --for-start child, no question, no systemctl. A planned state prints no ✗ row; its step is
    next:, the precondition first, no citation."""
    runner = Runner(**no_clone_children(tmp_path, monkeypatch))
    code, screen = start(runner, Units(NEVER))
    assert code == 1
    assert screen == (
        "not yet: no clone until the cut over day\n"
        "\n"
        "next: [admin shell] once the migration's replication has stopped:\n"
        "    cd ~/dfr-setup && ./dfr-run clone\n")
    no_problems(screen)
    assert "secret" not in screen
    assert "[no_clone]" in kept()
    assert runner.words("run") == [["run", "--check", "--json"]] and len(runner.child_calls) == 1
    assert runner.systemctl_calls == [] and activity._notes == ["refused: run --check exit 1"]


def test_a_not_yet_refusal_says_the_reason_of_its_kind() -> None:
    """start's "not yet" verdict is the host_state error's reason, by the item's code, never cut out
    of the child's verdict: a teardown's record (no plan, ``yet`` False) has no "yet" and is no
    "no clone yet"; before the AWS preparation it is the preparation (NS1)."""
    from dsql_fallback_replicator import host_state
    from dsql_fallback_replicator.cli import check_cmd
    from dsql_fallback_replicator.runnable import Command, run_command

    base = host_state.NoClone(host_state.NO_TARGET, why=host_state.NO_CLONE_WHY, action=host_state.NO_CLONE_ACTION,
                              commands=(run_command("clone"),))
    teardown = host_state.see_next_step(base, Command("dfr"), teardown=True)
    aws = host_state.preparation_missing(base, code="aws_missing", missing="no Kinesis stream", item="not done yet",
                                         why=host_state.AWS_NOT_DONE_WHY, note=host_state.AWS_RUN_NOTE,
                                         commands=(run_command("prepare"),))
    for err, verdict in ((base, "not started yet: no clone yet (nothing changed)"),
                         (aws, f"not started yet: {host_state.AWS_NOT_DONE} (nothing changed)"),
                         (teardown, "not started: a teardown is recorded on this host (nothing changed)")):
        assert start_cmd._not_yet_verdict(check_cmd.no_clone_check(err)) == verdict
        assert err.reason in verdict and ("yet" in verdict.split(":")[0]) == err.yet


@pytest.mark.parametrize("state", ["taken_down", "teardown_aws_next", "teardown_unfinished", None])
def test_a_teardown_before_the_clone_comes_before_no_clone_yet(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                               state: Optional[str]) -> None:
    """D38: after a teardown before the clone, what start says is the teardown, not that the clone
    is still to be made. Line 1 and next: are bare dfr's teardown judgement (next_cmd.teardown_answer,
    G06-start-taken-down): both parts done, canonical 1's move-away block; the stream still there,
    the AWS part; anything else (a host part that stopped, no answer), dfr says what is left. The
    record keeps the host part's time and the Kinesis stream as dfr read it."""
    from dsql_fallback_replicator import host_state
    from dsql_fallback_replicator.cli import next_cmd
    from dsql_fallback_replicator.runnable import run_command

    record = SimpleNamespace(host_done_at=datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc), by="jdoe")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (record, None))
    asked: list[Any] = []
    read = "dfr-cdc: it does not exist" if state == "taken_down" else "dfr-cdc ACTIVE, retention 168h"

    def teardown_answer(ctx: Any) -> Optional[Any]:
        asked.append(ctx)
        ctx.reads["Kinesis stream"] = read
        if state == "taken_down":
            return next_cmd.Next("taken_down", next_cmd.TAKEN_DOWN, note=host_state.NEW_FALLBACK_NOTE,
                                 commands=host_state.move_away_commands(ctx.config_path, record.host_done_at))
        if state == "teardown_aws_next":
            return next_cmd.Next("teardown_aws_next", next_cmd.AWS_PART_STATE, note=next_cmd.AWS_PART_NOTE,
                                 commands=(run_command("teardown"),))
        if state == "teardown_unfinished":
            return next_cmd.Next("teardown_unfinished", "stopped at the teardown's host part",
                                 note="go on", commands=(dfr("teardown"),))
        return None

    monkeypatch.setattr(next_cmd, "teardown_answer", teardown_answer)
    runner = Runner(**no_clone_children(tmp_path, monkeypatch))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.CONFIG_ERROR
    assert [(ctx.config_path, ctx.service) for ctx in asked] == [(CONFIG, True)]
    if state == "taken_down":
        assert screen.startswith("refused: the fallback is taken down\n"
                                 "\n"
                                 f"next: [host] {host_state.NEW_FALLBACK_NOTE}:\n"), screen
        # The block bare dfr and configure print, word for word (canonical 1), its directory named
        # after the host part's time.
        assert [line.strip() for line in screen.splitlines()[4:-1]] == host_state.move_away_block(CONFIG,
                                                                                                record.host_done_at)
        assert "    D=$E/taken-down-20261207-0900 &&" in screen.splitlines()
    elif state == "teardown_aws_next":
        assert screen == ("refused: the fallback is being taken down\n"
                          "\n"
                          "next: [admin shell] delete the AWS resources:\n"
                          "    cd ~/dfr-setup && ./dfr-run teardown\n")
    else:
        assert screen == ("refused: a teardown is recorded on this host\n"
                          "\n"
                          "next: [host] see what is left of it:\n"
                          "    dfr\n")
    assert "no clone" not in screen and "./dfr-run clone" not in screen and "./dfr-run prepare" not in screen
    no_problems(screen)
    assert runner.systemctl_calls == [] and runner.words("check") == [] and runner.words("init") == []
    held = kept()
    # One blank line above the host part's time (after the screen's full rendering, if kept).
    before = held.split("the teardown's host part: 2026-12-07 09:00 UTC (jdoe)\n")[0]
    assert before == "\n" or before.endswith("\n\n"), held
    assert f"Kinesis stream: {read}" in held, held
    # The run child's not-yet item is no way on for a fallback taken down: no clone step in the record.
    assert "./dfr-run clone" not in held, held
    assert activity._notes == ["refused: taken down"]


def kept() -> str:
    """What the activity record holds beyond the screen (``activity.keep``), emptied."""
    return activity.kept_text()


def test_verbose_prints_what_the_record_keeps(monkeypatch: pytest.MonkeyPatch) -> None:
    """G06: dfr start --verbose prints the full rendering (the record's), nothing kept apart."""
    monkeypatch.setattr(start_cmd, "_clone_confirmed", lambda cfg: True)
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(facts=[READS, TABLES]),
                    init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING), verbose=True)
    assert code == 0 and kept() == ""
    assert screen.startswith(PREVIEW_KEPT + "\n" + QUESTION + "yes\n" + DONE + "\nchecks:\n")
    assert "\nsteps:\n  ✓ init passed (0s)\n" in screen
    no_problems(screen)


def test_without_the_clone_s_confirmation_the_question_names_the_migration() -> None:
    """Canonical 7: a clone whose 50-clone.yaml was not written by dfr setup clone (and a target of
    your own) asks yes once the migration's replication has stopped; init then gets the flag."""
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(facts=[TABLES]),
                    init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == 0
    assert screen.startswith(PREVIEW.replace(" dfr in DSQL", " dfr in DSQL"))
    assert "\nType yes once the migration's replication has stopped (Enter cancels): yes\n" in screen
    assert "--confirm-migration-complete" in runner.words("init")[0]
    assert "  migration   confirmed at the question\n" in kept()
    no_problems(screen)


def test_a_restart_whose_init_only_records_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """G06-start-after-stop: a configuration change restarts without asking when its init only
    records the change (open decision 1); done says it restarted with the changed configuration."""
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["config.yaml"])
    unchecked = Check("warn", "configuration", "changed since init passed at 2026-12-01 09:00 UTC (mapping)",
                      "init checks the change", (dfr("start"),), "config_not_checked")
    records = [{"where": PLACE, "what": "record that init passed", "names": [], "verbose": True}]
    runner = Runner(run=[run_check(0, started=True, checks=[unchecked]), run_check(0)],
                    check=full_check(0, checks=[unchecked], would_change=records, migration=False, started=True),
                    init=init_result())
    code, screen = start(runner, Units(RUNNING, RUNNING), typed="")
    assert code == 0 and "Type " not in screen
    assert screen == ("done: replication restarted with the changed configuration\n\n"
                      "next: [host] wait until every table is compared:\n    dfr status --wait\n")
    assert runner.systemctl_calls == [["systemctl", "restart", UNIT]]
    assert "  ✓ restarted: replication is on" in kept()


def test_f_without_a_terminal_a_later_start_just_runs() -> None:
    """G06-start-after-stop (applied default): a later start asks nothing, so without a terminal it
    runs as in one (no preview, no exit 2); what it read from goes to the record."""
    runner = Runner(run=run_check(started=True, reads_from="the checkpoints"))
    code, screen = start(runner, Units(STOPPED, RUNNING), gate="preview")
    assert code == 0
    assert screen == DONE
    assert "  · reads from its checkpoints; also at boot\n" in kept()
    no_problems(screen)
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


def test_g_a_failed_sample_refuses_in_a_terminal_too() -> None:
    """G06-start-sample-failed-force: on a prepared target that never started the sample runs
    before anything changes; records that do not convert refuse (exit 1), with no force question.
    dfr help conversion_failed says how to accept them; the record has the sample and --force."""
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample(failed=37))
    code, screen = start(runner, Units(NEVER), typed="yes\n")
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    assert screen == ("refused: 37 records of app.orders fail the conversion check\n"
                      "\n"
                      "next: [host] read what to do:\n"
                      "    dfr help conversion_failed\n")
    assert "Type" not in screen and "force" not in screen
    record = kept()
    assert "\nthe 30s sample:\n  37 record(s) did not convert in app.orders (bad_value 37)\n" in record
    assert ("to start although they do not convert (the replicator sets them aside as\n"
            "dead letters):\n"
            "    dfr start --force\n") in record
    assert "  ✗ conversion  37 record(s) did not convert in app.orders (bad_value\n" \
           "                37) [conversion_failed]\n" in record
    no_problems(screen)
    no_problems(record)
    assert activity._notes == ["refused: the sample found records that do not convert"]


def test_g_without_a_terminal_a_failed_sample_exits_1_with_its_help() -> None:
    for gate in ("preview", "go"):
        runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[],
                                                                       migration=False, needs_init=False),
                        sample=sample(failed=37))
        code, screen = start(runner, Units(NEVER), gate=gate)
        assert code == ExitCode.RUNTIME_ERROR, gate
        assert screen == ("refused: 37 records of app.orders fail the conversion check\n"
                          "\n"
                          "next: [host] read what to do:\n"
                          "    dfr help conversion_failed\n"), gate
        assert "    dfr start --force\n" in kept()
        no_problems(screen)
        assert runner.systemctl_calls == []


def test_a_sample_that_fails_after_a_preparation_stops_with_what_is_done() -> None:
    """G06-start-sample-failed-force: after init, a failed sample asks no second word; the stop
    screen says what is done and what is left (re-test P-23: never "nothing changed")."""
    tail = ("stopped at the conversion check: 3 records of app.orders fail\n"
            "  done   the clone is prepared for replication\n"
            "  to do  start replication\n"
            "\n"
            "next: [host] read what to do:\n"
            "    dfr help conversion_failed\n")
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample(failed=3))
    code, screen = start(runner, Units(NEVER, RUNNING), typed="yes\n")
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    assert screen.endswith(" (Enter cancels): yes\n" + tail)
    assert "nothing changed" not in screen and "Type force" not in screen
    record = kept()
    # init passed: the way to accept them needs no confirmation again.
    assert "    dfr start --force\n" in record and "--confirm-migration-complete --force" not in record
    assert activity._notes == ["init passed",
                               "refused: the sample found records that do not convert; init's changes are made"]
    no_problems(screen)
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample(failed=3))
    code, screen = start(runner, Units(NEVER), gate="go", confirm_migration=True)
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    assert screen == tail
    # --force with the migration confirmed starts, the dead letters said under line 1 (done is green).
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample(failed=3))
    code, screen = start(runner, Units(NEVER, RUNNING), gate="go", confirm_migration=True, force=True, color=True)
    assert code == 0 and runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
    # The ! row yellow on its whole line (decision C of 2026-12-20).
    assert screen.startswith("\x1b[32mdone:\x1b[0m replication is on\n"
                             "  \x1b[33m! 3 records of app.orders went to dead letters\x1b[0m\n\n"), screen


def test_h_init_that_fails_after_the_word_stops_with_its_items() -> None:
    mismatch = Check("fail", "baseline", "3 of 45 table(s) differ, each by a few rows more in DSQL: likely the "
                     "application's writes since the cut over (cutover_at 2026-12-03 04:59:00 UTC)",
                     "accept the counts (verification compares every row later)",
                     (dfr("start", "--accept-row-count-mismatch"),), "baseline_mismatch")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(), init=init_result(1, checks=[mismatch]))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    # One line per row (conventions §2): the item cut before its first ": "; the rest the record's.
    assert screen.endswith(
        " (Enter cancels): yes\n"
        "stopped at preparing the clone: 1 check fails\n"
        "  ✗ baseline: 3 of 45 table(s) differ, each by a few rows more in DSQL\n"
        "\n"
        "next: [host] accept the counts (verification compares every row later):\n"
        "    dfr start --accept-row-count-mismatch\n")
    held = kept()
    assert "[baseline_mismatch]" in held
    assert ("3 of 45 table(s) differ, each by a few rows more in DSQL: likely the application's writes since the "
            "cut over (cutover_at 2026-12-03 04:59:00 UTC)") in " ".join(held.split()), held
    no_problems(screen)
    assert activity._notes == ["refused: init failed"]


def test_j_the_restart_stop_is_cleared_without_a_question(monkeypatch: pytest.MonkeyPatch) -> None:
    """G06-start-after-stop: the restart-stop variant also just runs; its cause and the clearing are
    the record's steps (status tells the cause where it is found)."""
    detail = ("5 consecutive fatal exits, the last at 2026-12-03 04:10:00 UTC: ReplicatorError: the target rejected "
              "a batch: mysql:1142 — INSERT command denied to user 'dfr_run'@'10.0.1.5' for table 'orders'")
    monkeypatch.setattr(start_cmd, "_sentinel_detail", lambda cfg, directory: detail)
    blocked = Check("fail", "restarts", "run is suppressed after repeated fatal errors", None, (), "sentinel")
    cleared: list[bool] = []
    monkeypatch.setattr(start_cmd._Start, "clear_sentinel", lambda self: cleared.append(True))
    for gate in ("ask", "preview"):
        cleared.clear()
        runner = Runner(run=run_check(1, started=True, checks=[blocked]))
        code, screen = start(runner, Units(STOPPED, RUNNING), gate=gate, typed="")
        assert code == 0 and cleared == [True], gate
        assert screen == DONE, gate
        assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
        record = kept()
        assert ("  · restarts were stopped after 5 fatal errors (the last at\n"
                "    2026-12-03 04:10 UTC: the target rejected a batch: mysql:1142 — INSERT\n") in record
        no_problems(record)


def test_k_verbose_has_the_passed_checks_and_the_steps() -> None:
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[Check("ok", "prepared", "init passed")],
                                                                   would_change=[], migration=False, needs_init=False),
                    sample=sample(10, 2))
    code, screen = start(runner, Units(NEVER, RUNNING), verbose=True)
    assert code == 0 and screen.startswith(DONE + "\nchecks:\n")
    assert "  ✓ prepared  init passed\n" in screen
    assert "  ✓ the 30s sample: 10 records of 2 tables converted, none failed (0s)\n" in screen
    assert kept() == ""
    no_problems(screen)


def test_a_cannot_tell_start_after_the_first_goes_on_and_keeps_why(host: Path) -> None:
    """A start after the first goes on past a check that could not tell (the replicator waits for
    the target); done is green, and the record says why it went on."""
    host.write_text("2026-12-02T05:12:27Z  systemd  run  → exit 1 · 1.2s · error: lost\n")
    runner = Runner(run=run_check(3, checks=[OUTAGE], started=None,
                                  verdict="cannot tell: the target does not answer"))
    code, screen = start(runner, Units(STOPPED, RUNNING), color=True)
    assert code == 0 and runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
    assert screen.startswith("\x1b[32mdone:\x1b[0m replication is on\n") and "Type" not in screen
    assert ("  ! cannot tell (the target does not answer); starting anyway: the\n"
            "    replicator waits for the target") in kept()
    assert plain(screen) == start(Runner(run=run_check(3, checks=[OUTAGE], started=None,
                                                       verdict="cannot tell: the target does not answer")),
                                  Units(STOPPED, RUNNING))[1]


def test_a_check_after_init_that_says_no_says_what_is_done() -> None:
    """F10: once init's apply phase passed, a "no" of the check after it does not say "nothing
    changed": the stop screen's done and to do rows say what is made and what is left."""
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(1, started=False, checks=[INFEASIBLE])], check=full_check(),
                    init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == 1 and runner.systemctl_calls == [] and runner.words("sample") == []
    assert screen.endswith(
        " (Enter cancels): yes\n"
        "stopped at the check: 1 check fails\n"
        "  ✗ mapping: 2 tables cannot be replicated\n"
        "  done   the clone is prepared for replication\n"
        "  to do  start replication\n"
        "\n"
        "next: [host] see why:\n"
        "    dfr status --tables app.audit\n")
    assert "nothing changed" not in screen
    held = kept()
    assert "  ✓ init passed (0s)\n" in held
    assert "2 tables cannot be replicated: app.audit (no primary key on the target)" in " ".join(held.split())
    assert activity._notes == ["init passed", "refused: run --check exit 1"]
    no_problems(screen)


def test_with_the_restart_stop_and_a_target_not_prepared_it_asks_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """The restart stop adds no word to the question (one confirm word per run); after init the
    check that fails for it alone is said to pass but for it (S2), and the stop is cleared."""
    detail = "5 consecutive fatal exits, the last at 2026-12-03 04:10:00 UTC: boom"
    monkeypatch.setattr(start_cmd, "_sentinel_detail", lambda cfg, directory: detail)
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    _, screen = start(runner, Units(NEVER), typed="\n")
    assert "Type yes once the migration's replication has stopped (Enter cancels): \n" in screen
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    _, screen = start(runner, Units(NEVER), typed="\n", confirm_migration=True)
    assert "Type yes to prepare it and start replication (Enter cancels): \n" in screen
    cleared: list[bool] = []
    monkeypatch.setattr(start_cmd._Start, "clear_sentinel", lambda self: cleared.append(True))
    blocked = Check("fail", "restarts", "run is suppressed after repeated fatal errors", None, (), "sentinel")
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(1, started=False, checks=[blocked])], check=full_check(),
                    init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == 0 and cleared == [True] and screen.endswith(DONE)
    record = kept()
    assert "  ✓ init passed (0s)\n  ✓ the check passed but for the restart stop (0s)\n" in record
    assert "  ✓ the check passed (0s)\n" not in record
    no_problems(screen)


def test_the_progress_is_one_live_line_on_a_real_terminal_only() -> None:
    """STYLE rule 7 (G06-start-first-progress): err gets no progress lines on a stand-in terminal
    or a file (``sudo dfr start 2>start.err``); the steps are the record's; the screen keeps its own
    color decision."""
    reads = f"cutover_at {CUTOVER:%Y-%m-%d %H:%M} UTC (baseline.start: at-timestamp)"
    for err in (io.StringIO(), Terminal()):
        runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False, reads_from=reads)],
                        check=full_check(), init=init_result(), sample=sample())
        out = Terminal()
        code = run_start(config_path=CONFIG, options=StartOptions(), gate=Gate("ask", Keyboard("yes\n", out), out,
                                                                                 color=True),
                         out=out, err=err, runner=runner, read_unit=Units(NEVER, RUNNING), clock=lambda: NOW,
                         euid=lambda: 0, wait_seconds=0.0, sleep=lambda s: None,
                         environ={"DFR_STATE_DIR": "/var/lib/dsql-fallback-replicator",
                                  "DFR_ENV_FILE": "/etc/dsql-fallback-replicator/env"}, err_color=True)
        assert code == 0 and "\x1b[" in out.getvalue()
        assert err.getvalue() == ""
        assert "  ✓ init passed (0s)\n" in kept()


class _CtrlC(Runner):
    """A Runner whose ``at`` child (``run``, ``check``, ``init``, ``sample``, ``systemctl``) gets a
    Ctrl-C."""

    def __init__(self, at: str, **fields: Any) -> None:
        super().__init__(**fields)
        self.at = at

    def __call__(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        words = argv[argv.index(CONFIG) + 1:] if CONFIG in argv else argv
        kind = "systemctl" if argv[0] == "systemctl" else ("sample" if "--dry-run" in words else words[0])
        if kind == self.at:
            raise KeyboardInterrupt
        return super().__call__(argv, **kwargs)


@pytest.mark.parametrize(("at", "tail", "note"), [
    ("run", "\ncancelled (Ctrl-C): nothing changed\n\n"
            "next: [host] to go ahead after all, run it again:\n    dfr start\n", "cancelled (Ctrl-C)"),
    ("check", "\ncancelled (Ctrl-C): nothing changed\n\n"
              "next: [host] to go ahead after all, run it again:\n    dfr start\n", "cancelled (Ctrl-C)"),
    ("init", " (Enter cancels): yes\n\nstopped (Ctrl-C) at preparing the clone\n"
             "  to do  the rest of the preparation, then start replication\n\n"
             "next: [host] to go on from there, run it again:\n    dfr start\n",
     "stopped (Ctrl-C) at preparing the clone"),
    ("sample", " (Enter cancels): yes\n\nstopped (Ctrl-C) at the conversion check\n"
               "  done   the clone is prepared for replication\n  to do  start replication\n\n"
               "next: [host] to go on from there, run it again:\n    dfr start\n",
     "stopped (Ctrl-C) at the conversion check"),
    ("systemctl", " (Enter cancels): yes\n\nstopped (Ctrl-C) at starting replication\n"
                  "  done   the clone is prepared; systemd was asked to start replication\n\n"
                  "next: [host] see whether replication is on:\n    dfr status\n",
     "stopped (Ctrl-C) at starting replication"),
])


def test_ctrl_c_names_the_step_and_what_is_done(at: str, tail: str, note: str) -> None:
    """G06-start-ctrl-c: before the question nothing changed; after yes, the step and what is done
    (never "nothing changed"), exit 130, and main prints nothing more (prompt.told)."""
    prompt.reset()
    runner = _CtrlC(at, run=[NOT_PREPARED_RUN, run_check(0, started=False)], check=full_check(), init=init_result(),
                    sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == ExitCode.INTERRUPTED and prompt.told
    assert screen.endswith(tail), screen
    assert ("nothing changed" in screen) == (at in ("run", "check"))
    assert activity._notes[-1] == note
    no_problems(screen)


@pytest.mark.parametrize("at", ["init", "systemctl"])
def test_a_stop_s_details_line_names_start_s_own_record(monkeypatch: pytest.MonkeyPatch, at: str) -> None:
    """After a stop the details: line names start's own record (G06-start-ctrl-c,
    ``output.log_pointer('start')``), as the systemd screens of ``service_cmd.act`` do: ``-n 1``
    alone would show the newest record, run's ``started`` row once systemd restarts it, or the
    ``dfr status`` that next: asks for (retest P42 had made it ``-n 1 --output``; the second review
    of the 2026-12-19 fixes). It shows only while the record holds the full rendering."""
    monkeypatch.setattr(activity, "holds_detail", lambda *a, **k: True)
    prompt.reset()
    runner = _CtrlC(at, run=[NOT_PREPARED_RUN, run_check(0, started=False)], check=full_check(), init=init_result(),
                    sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == ExitCode.INTERRUPTED
    details = "details: dfr logs --activity --grep '^start\\b' -n 1 --output\n"
    assert screen.endswith(f"    dfr start\n\n{details}" if at == "init" else f"    dfr status\n\n{details}"), screen
    assert output.log_pointer("start") in screen
    no_problems(screen)


class _ShownLive:
    """A live line on a real terminal, as start draws it (``live.Live``): shown while a step runs;
    its erase leaves nothing on the stand-in terminal."""

    def __init__(self, stream: Any, **kwargs: Any) -> None:
        self.stream = stream
        self.what: Optional[str] = None
        self.shown = False

    def show(self, what: str, **kwargs: Any) -> None:
        self.what, self.shown = what, True

    def counting(self, total: int, **kwargs: Any) -> Any:
        from dsql_fallback_replicator.cli.live_line import Steps

        return Steps(total, **kwargs)

    def clear(self) -> None:
        self.what, self.shown = None, False


class _CountedLive(_ShownLive):
    """``_ShownLive`` that keeps each step shown with the count its line says (decision A)."""

    shows: list[tuple[str, Optional[tuple[int, int]]]] = []

    def __init__(self, stream: Any, **kwargs: Any) -> None:
        super().__init__(stream, **kwargs)
        self.steps: Any = None
        _CountedLive.shows = []

    def counting(self, total: int, **kwargs: Any) -> Any:
        self.steps = super().counting(total, **kwargs)
        return self.steps

    def show(self, what: str, **kwargs: Any) -> None:
        super().show(what, **kwargs)
        _CountedLive.shows.append((what, self.steps.count() if self.steps is not None else None))


def test_the_steps_after_the_question_count_on_one_live_line(monkeypatch: pytest.MonkeyPatch) -> None:
    """Decision A of 2026-12-20: a first start's steps after the word, ``(k of n done)`` with n
    fixed at the start (the preparation and the check after it, the conversion check, starting
    replication); the check before the question is not counted (a run of one step shows no
    count: ``Steps``, test_live_lines)."""
    from dsql_fallback_replicator.cli import live

    monkeypatch.setattr(live, "Live", _CountedLive)
    monkeypatch.setattr(live, "terminal", lambda stream: True)
    monkeypatch.setattr(start_cmd, "_clone_confirmed", lambda cfg: True)
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample())
    code, _ = start(runner, Units(NEVER, RUNNING))
    assert code == 0
    assert _CountedLive.shows == [("checking the clone and DSQL…", None), ("preparing the clone…", (0, 3)),
                                  ("checking that recent changes convert…", (1, 3)),
                                  ("starting replication…", (2, 3))]


@pytest.mark.parametrize(("at", "head"), [
    ("init", " (Enter cancels): yes\n^C\nstopped (Ctrl-C) at preparing the clone\n"),
    ("check", "^C\ncancelled (Ctrl-C): nothing changed\n"),
])
def test_ctrl_c_under_the_live_line_keeps_the_terminal_s_echo(monkeypatch: pytest.MonkeyPatch, at: str,
                                                               head: str) -> None:
    """G06-start-ctrl-c on a real terminal: the tty echoed ^C on the live line, which the stop
    erases; it is written back to the terminal (not the record), so line 1 sits right under it,
    with no blank line between the answer and line 1. Exit 130 and the activity note stay."""
    from dsql_fallback_replicator.cli import live

    monkeypatch.setattr(live, "Live", _ShownLive)
    monkeypatch.setattr(live, "terminal", lambda stream: True)
    prompt.reset()
    runner = _CtrlC(at, run=[NOT_PREPARED_RUN, run_check(0, started=False)], check=full_check(), init=init_result(),
                    sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == ExitCode.INTERRUPTED and prompt.told
    assert head in screen, screen
    assert screen.count("^C") == 1
    assert "^C" not in kept()
    assert activity._notes[-1] == ("stopped (Ctrl-C) at preparing the clone" if at == "init" else "cancelled (Ctrl-C)")


def test_ctrl_c_at_the_question_is_main_s_to_say() -> None:
    """At an unanswered question main says cancelled (Ctrl-C): start lets the interrupt through."""
    class Interrupted(Keyboard):
        def readline(self, *args: Any) -> str:
            raise KeyboardInterrupt

    prompt.reset()
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    out = Terminal()
    with pytest.raises(KeyboardInterrupt):
        run_start(config_path=CONFIG, options=StartOptions(), gate=Gate("ask", Interrupted("", out), out), out=out,
                  err=out, runner=runner, read_unit=Units(NEVER), clock=lambda: NOW, euid=lambda: 0,
                  wait_seconds=0.0, sleep=lambda s: None,
                  environ={"DFR_STATE_DIR": "/var/lib/dsql-fallback-replicator",
                           "DFR_ENV_FILE": "/etc/dsql-fallback-replicator/env"})
    assert prompt.asked and not prompt.went_on and not prompt.told
    assert runner.words("init") == [] and runner.systemctl_calls == []


@pytest.mark.parametrize("read", ["EIO", "end of input"])
def test_a_terminal_gone_at_the_question_is_a_hangup_and_starts_nothing(
        read: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """The session closed at start's question: on Linux the waiting read fails with EIO (only a
    read begun after the close reads end of input), and the question's line end meets EIO too.
    start's own ``except (OSError, ValueError)`` took that for a terminal gone, wrote its line end
    to it again and crashed (``a bug in dfr``). Now the read's EIO is no answer
    (``prompt.read_answer``) and main's guard (``live_line.TerminalStream``) raises the Hangup at
    the line end, which passes start by: nothing runs, it is not declined at the prompt, and main
    says ``hung up (terminal gone): nothing changed`` (exit 129)."""
    from dsql_fallback_replicator.cli import main as main_module
    from dsql_fallback_replicator.cli.live_line import TerminalStream

    class Gone(Terminal):
        gone = False

        def write(self, text: str) -> int:
            if self.gone:
                raise OSError(errno.EIO, os.strerror(errno.EIO))
            return super().write(text)

    screen = Gone()

    class Closed(Terminal):
        def readline(self, *args: Any) -> str:
            screen.gone = True                  # the session closed while it waited
            if read == "EIO":
                raise OSError(errno.EIO, os.strerror(errno.EIO))
            return ""

    hangups = main_module.Hangups()
    monkeypatch.setattr(main_module.Hangups, "current", hangups)
    out = TerminalStream(screen)
    prompt.reset()
    activity._notes.clear()
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    with hangups.handled(), pytest.raises(main_module.Hangup) as caught:
        run_start(config_path=CONFIG, options=StartOptions(), gate=Gate("ask", Closed(""), out), out=out,  # type: ignore[arg-type]
                  err=out, runner=runner, read_unit=Units(NEVER), clock=lambda: NOW, euid=lambda: 0,  # type: ignore[arg-type]
                  wait_seconds=0.0, sleep=lambda s: None,
                  environ={"DFR_STATE_DIR": "/var/lib/dsql-fallback-replicator",
                           "DFR_ENV_FILE": "/etc/dsql-fallback-replicator/env"})
    assert caught.value.what == "hung up (terminal gone)"
    assert prompt.asked and not prompt.went_on and not prompt.told
    assert runner.words("init") == [] and runner.systemctl_calls == []
    assert "declined at the prompt" not in activity._notes
    assert main_module.interrupted_text(main_module.parse_args([CONFIG, "start"]), "write", terminal=False,
                                        stop=caught.value.what) == "hung up (terminal gone): nothing changed"
    prompt.reset()
    activity.reset()


@pytest.mark.parametrize("error", [OSError(errno.EIO, "Input/output error"),
                                   UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte")],
                         ids=["EIO", "not UTF-8"])
def test_an_answer_it_could_not_read_declines_the_question(error: Exception) -> None:
    """An answer it could not read at a terminal still there, now that a terminal gone at a write
    is main's hangup: the read's EIO (a background job's) is no answer (``prompt.read_answer``),
    and a pasted byte no UTF-8 decodes is what the question's own handler still takes. Either is
    declined: nothing ran, declined at the prompt, exit 0."""
    class Undecodable(Keyboard):
        def readline(self, *args: Any) -> str:
            raise error

    prompt.reset()
    activity._notes.clear()
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    out = Terminal()
    code = run_start(config_path=CONFIG, options=StartOptions(), gate=Gate("ask", Undecodable("", out), out), out=out,
                     err=out, runner=runner, read_unit=Units(NEVER), clock=lambda: NOW, euid=lambda: 0,
                     wait_seconds=0.0, sleep=lambda s: None,
                     environ={"DFR_STATE_DIR": "/var/lib/dsql-fallback-replicator",
                              "DFR_ENV_FILE": "/etc/dsql-fallback-replicator/env"})
    assert code == ExitCode.OK and "declined at the prompt" in activity._notes
    assert runner.words("init") == [] and runner.systemctl_calls == []
    prompt.reset()
    activity.reset()


def test_a_rehearsal_s_not_yet_waits_for_the_cdc_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    """G06-start-before-clone's variant: a rehearsal's clone comes once the CDC stream is ACTIVE,
    told by its item's note or by its configuration (not the service's: ``runnable.in_context``),
    as host_state.no_clone tells it."""
    from dsql_fallback_replicator import host_state, runnable

    rehearsal = (host_state.REHEARSAL_NO_CLONE_STATE, host_state.REHEARSAL_NO_CLONE_ACTION)
    assert rehearsal == ("not yet: no rehearsal clone until the CDC stream is ACTIVE", "once the CDC stream is ACTIVE")
    item = Check("fail", "prepared", "not made yet", host_state.REHEARSAL_NO_CLONE_ACTION, (), "no_clone")
    assert start_cmd._not_yet(item, None) == rehearsal
    # The service's own item: its words, unless the configuration is the rehearsal's context.
    service = Check("fail", "prepared", "not made yet", host_state.NO_CLONE_ACTION, (), "no_clone")
    assert start_cmd._not_yet(service, None, config=CONFIG) == (host_state.NO_CLONE_STATE, host_state.NO_CLONE_ACTION)
    monkeypatch.setattr(runnable, "CONTEXT", "rehearsal")
    assert start_cmd._not_yet(service, None, config=runnable.context_file("rehearsal")) == rehearsal
    assert start_cmd._not_yet(service, None, config=CONFIG) == (host_state.NO_CLONE_STATE, host_state.NO_CLONE_ACTION)
    access = Check("fail", "prepared", "no access", "grant it", (), "no_access")
    assert start_cmd._not_yet(access, "orders-db") == ("not yet: this host has no access to orders-db",
                                                       "grant this host access to orders-db")
