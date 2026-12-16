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
from dsql_fallback_replicator.cli import service_cmd, start_cmd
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
                    facts=facts, verdict=verdict or ("run would start" if code == 0 else
                                                     "run would not start: 1 item blocks it"),
                    subject="run", exit_code=code,
                    data={"started": started, "frozen": frozen, "running": None,
                          "start_before": start_before.isoformat() if start_before else None})
    return code, document(report)


NOT_PREPARED_RUN = run_check(1, started=False, checks=[
    Check("fail", "_dfr_meta", "_dfr_meta does not exist on the target", "init creates it; then start run",
          (dfr("init"), dfr("start")), "state_store")])

# schema.trigger, as init names them (re-test P-27).
TRIGGERS = ["app.trg_audit", "app.trg_stock", "app.trg_total"]
WOULD_CHANGE = [
    {"where": "in DSQL", "what": "create the canary table dfr.dfr_canary", "names": [], "verbose": False},
    {"where": PLACE, "what": "create _dfr_meta (schema version 9)", "names": [], "verbose": False},
    {"where": PLACE, "what": "record the stream identity, the catalogs and the target's identity",
     "names": [], "verbose": False},
    {"where": PLACE, "what": "save and drop 3 MySQL triggers (a rollback creates them again)", "names": TRIGGERS,
     "verbose": False},
    {"where": PLACE, "what": "record that init passed", "names": [], "verbose": True},
]
NOT_PREPARED = Check("fail", "prepared", "not prepared: init has not run on this target",
                     "prepare it (the start prepares it too, after showing what it changes)", (dfr("init"),),
                     "not_prepared")


def full_check(code: int = 1, *, checks: Optional[list[Check]] = None, would_change: Optional[list[Any]] = None,
               migration: bool = True, started: bool = False, needs_init: bool = True,
               verdict: Optional[str] = None, could_not_check: Optional[list[str]] = None,
               facts: Optional[list[Fact]] = None) -> tuple[int, str]:
    report = Report(command="check", config=CONFIG, checks=checks if checks is not None else [NOT_PREPARED],
                    facts=facts or [],
                    verdict=verdict or ("check: run would not start: the target is not prepared" if code else
                                        "check: run would start; init's checks pass"),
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


CFG = SimpleNamespace(target=SimpleNamespace(host=HOST, effective_port=3306, database="app",
                                             place=lambda region=False: PLACE + (" in us-east-1" if region else "")),
                      baseline=SimpleNamespace(mode="declared", cutover_at=CUTOVER))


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


def test_a_not_prepared_first_start_asks_once_then_prepares_checks_samples_and_starts() -> None:
    reads = f"cutover_at {CUTOVER:%Y-%m-%d %H:%M} UTC (baseline.start: at-timestamp)"
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False, reads_from=reads)],
                    check=full_check(facts=[READS, TABLES]), init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == 0
    assert screen == (
        "checking as run would…\n"
        "checking what init would change…\n"
        "start: the target is not prepared yet: init prepares it first\n"
        "\n"
        "init would change:\n"
        "  in DSQL\n"
        "    create the canary table dfr.dfr_canary\n"
        f"  on {PLACE}\n"
        "    create _dfr_meta (schema version 9)\n"
        "    record the stream identity, the catalogs and the target's identity\n"
        "    save and drop 3 MySQL triggers (a rollback creates them again):\n"
        "      app.trg_audit, app.trg_stock, app.trg_total\n"
        "\n"
        # Where run reads, from the check child's fact (re-test Q-51, B7-R1).
        "once init passes: the check, a 30s sample of the conversion, then run starts\n"
        "(also at boot) and reads from 5m before cutover_at 2026-12-03 04:59 UTC\n"
        "\n"
        # The clone, its original and the Region its endpoint holds (re-test P-6, the review's S1).
        "Has the migration from Aurora to DSQL finished? The target is the clone\n"
        "app-fallback of app in us-east-1.\n"
        "  - the application no longer writes to the original Aurora cluster\n"
        "  - the migration's replication into DSQL (a DMS task or an MSK Connect\n"
        "    connector) applied its last change and is stopped\n"
        "\n"
        "Type yes to confirm the migration has finished, make the changes above and\n"
        "start replication of 12 tables, or press Enter to stop: yes\n"      # re-test P-19
        "preparing the target (init)…\n"
        "  ✓ init passed\n"
        "checking as run would…\n"
        "  ✓ the check passed\n"
        "trying the conversion (30s)…\n"
        "  ✓ 1,204 records of 12 tables converted, none failed\n"
        "starting…\n"
        # F15 (the 2026-12-07 output review): what run does, in words, not systemd's states.
        "started: run is running (pid 41234, since 05:12 UTC)\n"
        "\n"
        "next: wait until replication is current (READY):\n"
        "    dfr status --wait\n")
    no_problems(screen)
    [init] = runner.words("init")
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
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(runner, Units(NEVER), typed="\n")
    assert code == 0
    assert screen.endswith("or press Enter to stop: \nnothing changed: yes was not typed\n")   # F18
    assert runner.words("init") == [] and runner.systemctl_calls == []
    assert activity._notes == ["declined at the prompt"]


def test_with_the_migration_confirmed_the_question_only_prepares_and_starts() -> None:
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    _, screen = start(runner, Units(NEVER), typed="\n", confirm_migration=True)
    assert "Has the migration" not in screen
    assert "Type yes to make the changes above and start replication, or press Enter to stop: " in " ".join(
        screen.split()) + " "


def test_the_question_names_the_tables_the_check_counted(monkeypatch: pytest.MonkeyPatch) -> None:
    """Re-test P-19: the first start's question says what it replicates, from the check child's
    ``tables`` fact (its count of replicated tables, one word to a wrap); without the fact the
    words are as before, and a restart's question never counts them."""
    def asked(facts: Optional[list[Fact]]) -> str:
        runner = Runner(run=NOT_PREPARED_RUN, check=full_check(facts=facts))
        _, screen = start(runner, Units(NEVER), typed="\n")
        return " ".join(screen.split())

    assert ("make the changes above and start replication of 12 tables, or press Enter to stop: "
            in asked([TABLES]))
    assert ("and start replication of 1 table, or press Enter to stop: "
            in asked([Fact("tables", "1 replicated (1 with warnings) · 0 excluded")]))
    assert "make the changes above and start replication, or press Enter to stop: " in asked(None)
    # Without a terminal, next: derives from the question; the glue never reaches the screen.
    _, screen = start(Runner(run=NOT_PREPARED_RUN, check=full_check(facts=[TABLES])), Units(NEVER), gate="preview")
    assert screen.endswith("next: confirm the migration has finished, make the changes above and start\n"
                           "replication of 12 tables, confirmed:\n"
                           "    dfr start --confirm-migration-complete --yes\n"), screen
    assert GLUE not in screen
    no_problems(screen)
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["config.yaml"])
    unchecked = Check("warn", "configuration", "changed since init passed at 2026-12-01 09:00 UTC (mapping)",
                      "init checks the change", (dfr("start"),), "config_not_checked")
    runner = Runner(run=run_check(0, started=True, checks=[unchecked]),
                    check=full_check(0, checks=[unchecked], would_change=WOULD_CHANGE[1:2], migration=False,
                                     started=True, facts=[TABLES]))
    _, screen = start(runner, Units(RUNNING), typed="\n")
    assert "restart replication, or press Enter to leave run as it is: " in " ".join(screen.split())
    assert "tables" not in screen


# check's note when no SNS topic is set (init_cmd._notices): a note with its command (R6).
NOTICES = Check("info", "notices", "no SNS topic: nobody is told when the verdict changes",
                "to be told, set one, then run the preparation again (runbook, Infrastructure)",
                (dfr("config", "set", "observability.sns_topic_arn=<sns-topic-arn>"),))


def test_the_asking_screen_has_no_notices(monkeypatch: pytest.MonkeyPatch) -> None:
    """Re-test Q-61 (the user's B): the asking screen asks one thing. The notices stay on
    configure's preview, dfr check and status READY, and on start's --verbose, which shows
    everything (the review of re-test batch 8, UX-3). The restart's asking screen too (C5)."""
    for gate in ("ask", "preview"):
        runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, NOTICES]))
        _, screen = start(runner, Units(NEVER), gate=gate, typed="\n")
        said = " ".join(screen.split())
        assert "notices" not in screen and "sns_topic_arn" not in screen, screen
        assert "start: the target is not prepared yet: init prepares it first" in said
        assert "confirm the migration has finished, make the changes above" in said
        no_problems(screen)
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, NOTICES]))
    _, screen = start(runner, Units(NEVER), typed="\n", verbose=True)
    assert "· notices  no SNS topic: nobody is told when the verdict changes" in screen
    assert 'dfr config set "observability.sns_topic_arn=<sns-topic-arn>"' in screen
    no_problems(screen)
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["config.yaml"])
    unchecked = Check("warn", "configuration", "changed since init passed at 2026-12-01 09:00 UTC (mapping)",
                      "init checks the change", (dfr("start"),), "config_not_checked")
    runner = Runner(run=run_check(0, started=True, checks=[unchecked, NOTICES]),
                    check=full_check(0, checks=[unchecked, NOTICES], would_change=WOULD_CHANGE[1:2], migration=False,
                                     started=True))
    _, screen = start(runner, Units(RUNNING), typed="\n")
    assert "Type yes to make the changes above and restart replication," in screen
    assert "notices" not in screen and "sns_topic_arn" not in screen, screen
    no_problems(screen)


def test_after_init_an_empty_sample_is_one_note_line() -> None:
    """Re-test P-7: 49 columns, no remedy (the runbook's no_records row says how to try it)."""
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample(0, 0))
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == 0
    assert ("  ✓ the check passed\n"
            "trying the conversion (30s)…\n"
            "  · no CDC record of a replicated table was read\n"
            "starting…\n") in screen
    no_problems(screen)


def test_the_preview_reads_where_run_reads_from_the_check_child() -> None:
    """B7-R1: before init only the check child has the ``reads from`` fact
    (startup.first_reads_from); run --check's plan stops at the state store."""
    trim = Fact("reads from", "the trim horizon (baseline.start: trim-horizon)")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(facts=[trim]))
    _, screen = start(runner, Units(NEVER), typed="\n")
    assert ("once init passes: the check, a 30s sample of the conversion, then run starts\n"
            "(also at boot) and reads from the trim horizon\n") in screen
    no_problems(screen)


MIGRATES = {"where": PLACE, "what": "migrate _dfr_meta from 8 to 9, one way: an older version cannot read it "
            "after", "names": [], "verbose": False}
ONE_WAY = "make the changes above (migrating _dfr_meta is one way)"


def test_a_migration_of_dfr_meta_is_one_way_in_init_s_list_and_in_the_question() -> None:
    """qw13 of the 2026-12-09 CLI benchmark: an upgrade's start migrates the store, and an older
    version cannot read it after; the change says so, and the word's question too."""
    changes = [MIGRATES, WOULD_CHANGE[-1]]
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(would_change=changes, migration=False))
    code, screen = start(runner, Units(NEVER), typed="\n")
    assert code == 0 and runner.words("init") == []
    assert ("init would change:\n"
            f"  on {PLACE}\n"
            "    migrate _dfr_meta from 8 to 9, one way: an older version cannot read\n"
            "    it after\n") in screen
    assert (f"Type yes to {ONE_WAY} and start replication, or press Enter to stop: ") in " ".join(screen.split()) + " "
    no_problems(screen)
    # With the migration from Aurora to confirm too, the same words.
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(would_change=changes))
    _, screen = start(runner, Units(NEVER), typed="\n")
    assert (f"Type yes to confirm the migration has finished, {ONE_WAY} and start replication, or press "
            "Enter to stop: ") in " ".join(screen.split()) + " "
    # A first init creates the store: nothing one way to say.
    _, screen = start(Runner(run=NOT_PREPARED_RUN, check=full_check()), Units(NEVER), typed="\n")
    assert "one way" not in screen


def test_a_restart_that_migrates_dfr_meta_says_one_way(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["config.yaml"])
    unchecked = Check("warn", "configuration", "changed since init passed at 2026-12-01 09:00 UTC (mapping)",
                      "init checks the change", (dfr("start"),), "config_not_checked")
    runner = Runner(run=run_check(0, started=True, checks=[unchecked]),
                    check=full_check(0, checks=[unchecked], would_change=[MIGRATES], migration=False, started=True,
                                     needs_init=True))
    code, screen = start(runner, Units(RUNNING), typed="\n")
    assert code == 0 and runner.systemctl_calls == []
    assert screen.endswith("Type yes to make the changes above (migrating _dfr_meta is one way) and\n"
                           "restart replication, or press Enter to leave run as it is: \n"
                           "nothing changed: yes was not typed\n")
    no_problems(screen)


def test_without_a_terminal_a_first_init_that_needs_the_migration_previews_with_the_confirmed_command() -> None:
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(runner, Units(NEVER), gate="preview")
    assert code == ExitCode.CONFIG_ERROR
    assert screen.startswith("dry run: nothing changed; start: the target is not prepared yet:\n"
                             "init prepares it first\n")             # at its last clause (V2-03)
    assert screen.endswith("next: confirm the migration has finished, make the changes above and start\n"
                           "replication, confirmed:\n"
                           "    dfr start --confirm-migration-complete --yes\n")
    no_problems(screen)
    assert runner.words("init") == [] and runner.systemctl_calls == []
    assert activity._notes == ["previewed (no terminal)"]


def test_yes_without_the_migration_confirmed_refuses_with_exit_2() -> None:
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(runner, Units(NEVER), gate="go")
    assert code == ExitCode.CONFIG_ERROR
    assert screen.splitlines()[0] == "not started: the migration is not confirmed finished"
    assert "    dfr start --confirm-migration-complete --yes\n" in screen
    no_problems(screen)
    assert runner.words("init") == [] and runner.systemctl_calls == []


def test_yes_on_a_database_that_exists_now_says_what_it_confirms_and_offers_the_terminal_first(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """F-UX-10: the conditions and the changes, the terminal's run (which asks for the name) as
    next:, and the confirmation by name only second."""
    existing = SimpleNamespace(target=SimpleNamespace(host=HOST, effective_port=3306, database="app",
                                                      existing="reporting-db", engine="aurora-mysql",
                                                      place=lambda region=False: "the database reporting-db"),
                               baseline=SimpleNamespace(mode="snapshot", cutover_at=None))
    monkeypatch.setattr(start_cmd, "_load", lambda path, environ: existing)
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(runner, Units(NEVER), gate="go")
    assert code == ExitCode.CONFIG_ERROR
    said = " ".join(re.sub(r"^ *-- (copy from here|to here).*$", "", screen.replace(" \\\n", " "), flags=re.M).split())
    assert screen.splitlines()[0] == "not started: the changes on reporting-db are not confirmed"
    assert ("the first init changes reporting-db (target.existing), and --yes asks nothing" in said)
    for bullet in ("- the migration into DSQL is finished, and nothing replicates from reporting-db into DSQL",
                   "- nothing but the replicator writes to the replicated tables on it",
                   "rows that DSQL lacks are deleted"):
        assert bullet in said, bullet
    terminal = said.index("in a terminal, without --yes: it shows the changes and asks for reporting-db's name:"
                          " dfr start")
    by_name = said.index("or, only once you have read the changes below, confirm them by its name, confirmed:"
                         " dfr start --confirm-migration-complete --confirm-target reporting-db --yes")
    assert terminal < by_name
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
    existing = SimpleNamespace(target=SimpleNamespace(host=HOST, effective_port=3306, database="app",
                                                      existing="reporting-db", engine="aurora-mysql",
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
    """In a terminal the question asks for the database's name; yes is another word there, and
    nothing is prepared or started (NC-36), as Enter changes nothing."""
    _existing(monkeypatch)
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(facts=[TABLES]), init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER), typed="yes\n")
    assert ("Type reporting-db to make the changes above and start replication of 12 tables, or press Enter to "
            "stop:") in " ".join(screen.split())
    assert code == 0 and screen.endswith("nothing changed: reporting-db was not typed\n"), screen
    assert runner.words("init") == [] and runner.systemctl_calls == []
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING), typed="reporting-db\n")
    assert code == 0, screen
    [init] = runner.words("init")
    assert init[-3:] == ["--confirm-migration-complete", "--confirm-target", "reporting-db"]
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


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
    runner = Runner(run=run_check(started=False, reads_from="cutover_at 2026-12-03 04:59 UTC (baseline.start: "
                                  "at-timestamp)", start_before=START_BEFORE),
                    check=full_check(0, checks=[Check("ok", "prepared", "init passed")], would_change=[],
                                     migration=False, needs_init=False),
                    sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == 0
    assert screen == (
        "checking as run would…\n"
        "checking what init would change…\n"
        "trying the conversion (30s)…\n"
        "start: run would start; 1,204 records of 12 tables converted, none failed\n"
        "\n"
        "would change:\n"
        # The start margin (retention.START_MARGIN): a shard with no checkpoint starts 5m before cutover_at.
        "  start replication: run reads from 5m before cutover_at\n"
        "  2026-12-03 04:59 UTC and writes to the target; the service starts at every\n"
        "  boot too\n"
        "  start it before 2026-12-10 04:58 UTC (in 6d 23h)\n"
        "\n"
        "Type yes to start replication, or press Enter to stop: yes\n"
        "starting…\n"
        "started: run is running (pid 41234, since 05:12 UTC)\n"
        "\n"
        "next: wait until replication is current (READY):\n"
        "    dfr status --wait\n")
    no_problems(screen)
    assert runner.words("init") == []


def test_the_first_start_in_snapshot_mode_loads_the_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(start_cmd, "_load", lambda path, environ: replace_baseline("snapshot"))
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING), gate="go")
    assert code == 0
    assert screen.endswith("started: run is running (pid 41234, since 05:12 UTC)\n"
                           "\n"
                           "next: load every table from DSQL (baseline.mode is snapshot; run\n"
                           "keeps running):\n"
                           "    dfr admin resync --all\n"         # it asks: the last of its block
                           "then: wait until status says READY:\n"
                           "    dfr status --wait\n")
    no_problems(screen)


def test_every_start_s_next_waits_until_replication_is_current() -> None:
    """Re-test Q-54: ``wait until a rollback is possible (READY)`` led to a READY whose rollback
    still refuses the tables not verified yet. The words are READY's own; a first load leaves the
    wait to its ``then:`` line, which says READY (the review of re-test batch 1, UX-9)."""
    out = io.StringIO()
    service_cmd.watch_next(out, snapshot=True, into="app")
    assert out.getvalue() == ("\n"
                              "next: load every table from DSQL into app (baseline.mode is snapshot; run\n"
                              "keeps running):\n"
                              "    dfr admin resync --all\n"
                              "then: wait until status says READY:\n"
                              "    dfr status --wait\n")
    no_problems(out.getvalue())


def replace_baseline(mode: str) -> Any:
    return SimpleNamespace(target=CFG.target, baseline=SimpleNamespace(mode=mode, cutover_at=CUTOVER))


# --------------------------------------------------------------------------- (c) running


def test_c_running_with_nothing_changed_starts_no_child() -> None:
    runner = Runner()
    code, screen = start(runner, Units(LONG_RUNNING))
    assert code == 0 and runner.calls == []
    assert screen == ("already running: pid 41234, since 2026-11-30 03:12 UTC (3d 2h); nothing\n"
                      "changed since it started\n")
    assert activity._notes == ["already running, pid 41234"]


def test_running_not_enabled_at_boot_asks_to_enable_it() -> None:
    runner = Runner()
    code, screen = start(runner, Units(replace(RUNNING, enabled="disabled"), RUNNING))
    assert code == 0
    assert "Type yes to enable it at boot, or press Enter to leave it as it is: " in screen
    assert "enabled: it starts at boot again\n" in screen
    assert runner.systemctl_calls == [["systemctl", "enable", UNIT]]
    _, declined = start(Runner(), Units(replace(RUNNING, enabled="disabled")), typed="\n")
    assert declined.endswith("nothing changed: yes was not typed\n")


def test_c_a_changed_configuration_is_the_restart_path_and_restarts_only_after_the_word(
        monkeypatch: pytest.MonkeyPatch) -> None:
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
        "checking as run would…\n"
        "checking what init would change…\n"
        "start: run is running (pid 41234, since 05:12 UTC); the configuration\n"
        "changed since it started (mapping, in config.d/90-local.yaml)\n"
        "\n"
        "init would change:\n"
        f"  on {PLACE}\n"
        "    save and drop 2 MySQL triggers (a rollback creates them again):\n"
        "      billing.trg_audit, billing.trg_sum\n"
        "\n"
        "then run restarts with the change (a few seconds without replication)\n"
        "\n"
        "Type yes to make the changes above and restart replication,\n"
        "or press Enter to leave run as it is: \n"
        "nothing changed: yes was not typed\n")
    no_problems(screen)
    runner = Runner(run=run_check(0, started=True, checks=[unchecked]),
                    check=full_check(0, checks=[unchecked], would_change=changes, migration=False, started=True),
                    init=init_result())
    code, screen = start(runner, Units(RUNNING, replace(RUNNING, main_pid=41300)))
    assert code == 0
    assert runner.words("init") == [["init", "--yes", "--json", "--expect", DIGEST, "--again", "start"]]
    assert runner.systemctl_calls == [["systemctl", "restart", UNIT]]
    assert "restarted: run is running (pid 41300, since 05:12 UTC)\n" in screen
    assert runner.words("sample") == []


def test_a_changed_env_file_restarts_without_init(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["the env file"])
    runner = Runner(run=run_check(0, started=True))
    code, screen = start(runner, Units(replace(RUNNING, enabled="disabled"), RUNNING))
    assert code == 0
    assert "changed since it started (in the env file)\n" in screen
    assert "would change:\n  restart run with the change (a few seconds without replication)\n" in screen
    assert "Type yes to restart replication, or press Enter to leave run as it is: " in " ".join(
        screen.split()) + " "
    assert runner.words("check") == [] and runner.words("init") == []
    assert runner.systemctl_calls == [["systemctl", "enable", UNIT], ["systemctl", "restart", UNIT]]


def test_a_restart_the_check_refuses_leaves_the_running_run_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: ["config.yaml"])
    infeasible = Check("fail", "mapping", "2 tables cannot be replicated: app.audit (no primary key on the target)",
                       "see why", (dfr("status", "--tables", "app.audit"),), "infeasible")
    runner = Runner(run=run_check(1, checks=[infeasible]))
    code, screen = start(runner, Units(RUNNING))
    assert code == 1 and runner.systemctl_calls == []
    # F10 (the 2026-12-07 output review): the outcome first; then the way on, not the child's exit.
    assert screen.splitlines()[1] == "not restarted: 1 item blocks it; the running run was left as it is"
    assert screen.endswith("next: fix the item above, then start again:\n    dfr start\n")
    assert "run --check exit" not in screen
    assert "Type" not in screen
    no_problems(screen)


# --------------------------------------------------------------------------- (d) (e) frozen, dropped, taken down


# The plan's item as run --check writes it (F13: the when, who and why on its first line).
FROZEN = Check("fail", "replication", "frozen at 2026-12-04 10:03 UTC by jdoe: DSQL incident INC-1234; the "
               "application writes to the target now", None, (), "frozen")


def test_d_frozen_refuses_with_exit_4() -> None:
    runner = Runner(run=run_check(4, checks=[FROZEN], frozen=True))
    code, screen = start(runner, Units(STOPPED))
    assert code == ExitCode.FROZEN
    assert screen == (
        "checking as run would…\n"
        "not started: replication is frozen by rollback (2026-12-04 10:03 UTC, jdoe:\n"
        "DSQL incident INC-1234)\n"
        "  ✗ replication  frozen: the target is the application's database now\n"
        "                 [frozen]\n"
        "                 → to return to DSQL, follow its steps\n"
        "                   (runbook, Returning to DSQL after a rollback)\n"
        "\n"
        "next: keep run off at boot:\n"
        "    dfr stop --disable\n")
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
        "checking as run would…\n"
        "not started: the replication state of this target was dropped at\n"
        "2026-12-05 08:00 UTC (jdoe, dfr admin state drop)\n"
        "  ✗ prepared  a start does not prepare a target again after a drop\n"
        "              [state_dropped]\n"                  # the code alone, not with a word (V2-06)
        "              → rebuild it from DSQL\n"
        "                (runbook, Returning to DSQL after a rollback):\n"
        # Each command asks but the last, so each is a block of its own (the asking-last rule): the
        # wrapped one between copy markers, its 2 lines counted (R-A).
        f"{copy_marker(2, indent=2)}\n"
        "    dfr config set baseline.mode=snapshot baseline.start=at-timestamp \\\n"
        "      baseline.cutover_at=2026-12-05T08:00:00Z\n"
        f"{copy_marker(None, indent=2)}\n"
        "              then: [host] check and prepare the target:\n"
        "    dfr init\n"
        "              then: [host] start replication:\n"
        "    dfr start\n"
        "              then: [host] load every table from DSQL:\n"
        "    dfr admin resync --all\n"
        "              then: [host] compare with DSQL:\n"
        "    dfr verify\n")
    no_problems(screen)
    assert runner.words("init") == [] and runner.systemctl_calls == []


def test_an_init_after_the_drop_ends_the_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    marker = DropMarker(datetime(2026, 12, 5, 8, 0, tzinfo=timezone.utc), "jdoe", True, HOST, 3306, "app")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (None, marker))
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample())
    code, _ = start(runner, Units(NEVER, RUNNING), gate="go")
    assert code == 0 and runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


def test_after_a_teardown_it_refuses_and_names_the_aws_part(monkeypatch: pytest.MonkeyPatch) -> None:
    record = SimpleNamespace(host_done_at=datetime(2026, 12, 6, 9, 0, tzinfo=timezone.utc), by="jdoe")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (record, None))
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.CONFIG_ERROR
    assert "not started: this fallback was taken down at 2026-12-06 09:00 UTC" in screen
    assert "next: [admin shell] take the AWS part down too:\n    cd ~/dfr-setup && ./dfr-run teardown\n" in screen
    no_problems(screen)
    assert runner.words("init") == [] and runner.systemctl_calls == []
    # The Kinesis stream is gone too (init's checks read it): nothing left to take down.
    gone = Check("fail", "Kinesis stream", "the stream does not exist", None, (), "kinesis_missing")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, gone]))
    _, screen = start(runner, Units(NEVER))
    assert "to set it up again: (getting started, Taking the fallback down)" in screen and "dfr-run" not in screen


def test_after_a_teardown_configured_again_it_points_at_dfr_s_preparation(monkeypatch: pytest.MonkeyPatch) -> None:
    """V5 (the review of V1-V7, C2): both parts done and the host configured again since. Before
    the clone the checks give the AWS preparation (aws_missing, cdc_not_active), as dfr does: start
    still refuses (taken_down) and points at dfr, never at the AWS part done already."""
    from dsql_fallback_replicator.runnable import run_command

    record = SimpleNamespace(host_done_at=datetime(2026, 12, 6, 9, 0, tzinfo=timezone.utc), by="jdoe")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (record, None))
    for code in ("aws_missing", "cdc_not_active"):
        child = run_check(1, started=False, checks=[Check(
            "fail", "prepared", "not yet: the host has no access to the Kinesis stream dfr-cdc", "create them",
            (run_command("prepare"),), code)])
        runner = Runner(run=child, check=full_check())
        exit_code, screen = start(runner, Units(NEVER))
        assert exit_code == ExitCode.CONFIG_ERROR
        assert "after a teardown\n              [taken_down]" in screen and "./dfr-run" not in screen, screen
        assert screen.endswith(f"\nnext: {start_cmd.CONFIGURED_AGAIN_NOTE}:\n    dfr\n"), screen
        no_problems(screen)
        assert runner.words("check") == [] and runner.systemctl_calls == []


@pytest.mark.parametrize("again", [False, True])
def test_after_a_teardown_a_denied_stream_is_its_aws_part_done(monkeypatch: pytest.MonkeyPatch, again: bool) -> None:
    """After the clone: the AWS part deletes the host's policies, so the stream reads as denied once
    it is done, as dfr counts it (next_cmd.AWS_PART_DONE; the review of V1-V7, C2): never "take the
    AWS part down too". Configured again since: dfr's preparation."""
    from dsql_fallback_replicator import host_state

    record = SimpleNamespace(host_done_at=datetime(2026, 12, 6, 9, 0, tzinfo=timezone.utc), by="jdoe")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (record, None))
    monkeypatch.setattr(host_state, "configured_again", lambda path, after: NOW if again else None)
    denied = Check("fail", "Kinesis stream", "access to the stream was denied (AccessDenied)", None, (),
                   "kinesis_denied")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, denied]))
    _, screen = start(runner, Units(NEVER))
    assert "take the AWS part down" not in screen and "./dfr-run" not in screen, screen
    if again:
        assert screen.endswith(f"\nnext: {start_cmd.CONFIGURED_AGAIN_NOTE}:\n    dfr\n"), screen
    else:
        assert "to set it up again: (getting started, Taking the fallback down)" in screen
    no_problems(screen)


def test_frozen_on_a_unit_off_at_boot_names_nothing_to_run() -> None:
    code, screen = start(Runner(run=run_check(4, checks=[FROZEN], frozen=True)), Units(NEVER))
    assert code == ExitCode.FROZEN and "next:" not in screen


# --------------------------------------------------------------------------- (f) no terminal


def test_f_without_a_terminal_it_previews_and_exits_2() -> None:
    runner = Runner(run=run_check(started=True, reads_from="the checkpoints"))
    code, screen = start(runner, Units(STOPPED), gate="preview")
    assert code == ExitCode.CONFIG_ERROR
    assert screen == ("dry run: nothing changed; start: run would start\n"
                      "\n"
                      "would change:\n"
                      "  start replication: run reads from its checkpoints; also at boot\n"
                      "\n"
                      "next: start replication, confirmed:\n"
                      "    dfr start --yes\n")
    no_problems(screen)
    assert runner.systemctl_calls == []


def test_yes_starts_without_asking() -> None:
    runner = Runner(run=run_check(started=True))
    code, screen = start(runner, Units(STOPPED, RUNNING), gate="go")
    assert code == 0 and "Type" not in screen
    assert screen.startswith("started: run is running (pid 41234, since 05:12 UTC)\n")
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


def test_nothing_runs_systemctl_before_the_word() -> None:
    for gate, typed in (("ask", "\n"), ("ask", "y\n"), ("preview", "")):
        runner = Runner(run=run_check(started=True))
        start(runner, Units(STOPPED), gate=gate, typed=typed)
        assert runner.systemctl_calls == [], gate


# --------------------------------------------------------------------------- (g) the sample


def test_g_a_failed_sample_asks_force() -> None:
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample(failed=37))
    code, screen = start(runner, Units(NEVER), typed="yes\n")
    assert code == 0 and runner.systemctl_calls == []
    assert ("start: run would start, but some records of the 30s sample do not convert\n"
            "  ✗ conversion  37 record(s) did not convert in app.orders (bad_value 37)\n"
            "                [conversion_failed]\n"
            "                → fix the mapping or the policy (policy.lossy,\n"
            "                  policy.fractional_seconds, policy.zero_date), then start\n"
            "                  again; --verbose shows each record's error\n") in screen
    assert ("Type force to start although 37 records do not convert (run sets them aside\n"
            "as dead letters), or press Enter to stop: yes\nnothing changed: force was not typed\n") in screen
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample(failed=37))
    code, _ = start(runner, Units(NEVER, RUNNING), typed="force\n")
    assert code == 0 and runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


def test_g_without_a_terminal_a_failed_sample_exits_1_with_both_commands() -> None:
    for gate in ("preview", "go"):
        runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[],
                                                                       migration=False, needs_init=False),
                        sample=sample(failed=37))
        code, screen = start(runner, Units(NEVER), gate=gate)
        assert code == ExitCode.RUNTIME_ERROR, gate
        assert screen.startswith("not started: the 30s sample found records that do not convert\n")
        # Two ways, each its own → (both asked, so no block holds both; the asking-last rule).
        assert screen.endswith("                  start again:\n"
                               "    dfr start\n"
                               "                → or start although they do not convert (run sets them\n"
                               "                  aside as dead letters):\n"
                               "    dfr start --force\n")
        no_problems(screen)
        assert runner.systemctl_calls == []


def test_force_accepts_a_failed_sample() -> None:
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample(failed=37))
    code, screen = start(runner, Units(NEVER, RUNNING), gate="go", force=True)
    assert code == 0 and runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


def test_a_sample_that_fails_after_a_preparation_asks_force_a_second_time() -> None:
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample(failed=3))
    code, screen = start(runner, Units(NEVER, RUNNING), typed="yes\nforce\n")
    assert code == 0
    assert "start: init passed, but the 30s sample found records that do not convert" in screen
    assert "Type force to start although 3 records do not convert" in screen
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample(failed=3))
    code, screen = start(runner, Units(NEVER), gate="go", confirm_migration=True)
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    # Re-test P-23: init's changes are made by now, so neither refusal says "nothing changed".
    assert screen.splitlines()[:2] == ["not started: the 30s sample found records that do not convert;",
                                       "init's changes are made"]
    assert "nothing changed" not in screen
    no_problems(screen)
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample(failed=3))
    code, screen = start(runner, Units(NEVER), typed="yes\n\n")
    assert code == 0 and runner.systemctl_calls == []
    assert screen.endswith("as dead letters), or press Enter to stop: \n"
                           "not started: force was not typed; init's changes are made\n")
    assert "nothing changed" not in screen
    assert activity._notes[-2:] == ["init passed", "declined at the prompt"]     # not "changed nothing" (UX-3)
    # force typed under the sample's red ✗: started: is yellow, as after a cannot-tell check (V2-02;
    # the review of the visual style v2, F1); before, this path alone left it green.
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False)], check=full_check(), init=init_result(),
                    sample=sample(failed=3))
    code, screen = start(runner, Units(NEVER, RUNNING), typed="yes\nforce\n", color=True)
    assert code == 0 and "\x1b[31m✗\x1b[0m" in screen, screen
    assert "\x1b[33mstarted:\x1b[0m run is running" in screen and "\x1b[32mstarted:" not in screen, screen


def test_a_sample_that_reads_no_record_is_said_once() -> None:
    """Re-test P-7: the verdict says it; the note has no remedy (the runbook's no_records row says
    how to try the conversion), so it is --verbose's (R6)."""
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample(0, 1))
    code, screen = start(runner, Units(NEVER, RUNNING), typed="yes\n", verbose=False)
    assert code == 0
    assert screen.splitlines()[3] == "start: run would start; the 30s sample read no record of a replicated table"
    assert "· conversion" not in screen and "dfr run --dry-run" not in screen
    no_problems(screen)
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[], would_change=[], migration=False,
                                                                   needs_init=False), sample=sample(0, 1))
    code, screen = start(runner, Units(NEVER, RUNNING), typed="yes\n", verbose=True)
    assert code == 0
    assert "  · conversion  no CDC record of a replicated table was read [no_records]\n" in screen   # · is 2 cells
    assert "dfr run --dry-run" not in screen
    no_problems(screen)


# --------------------------------------------------------------------------- (h) (i) init after the word


def test_h_init_that_fails_after_the_word_refuses_with_its_items() -> None:
    mismatch = Check("fail", "baseline", "3 of 45 table(s) differ, each by a few rows more in DSQL: likely the "
                     "application's writes since the cut over (cutover_at 2026-12-03 04:59:00 UTC)",
                     "accept the counts (verification compares every row later)",
                     (dfr("start", "--accept-row-count-mismatch"),), "baseline_mismatch")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(), init=init_result(1, checks=[mismatch]))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    assert screen.endswith(
        "preparing the target (init)…\n"
        "not started: init failed: 1 item blocks it; nothing was written\n"
        "  ✗ baseline  3 of 45 table(s) differ, each by a few rows more in DSQL:\n"
        "              likely the application's writes since the cut over (cutover_at\n"
        "              2026-12-03 04:59:00 UTC) [baseline_mismatch]\n"
        "              → accept the counts (verification compares every row later):\n"
        "    dfr start --accept-row-count-mismatch\n")
    no_problems(screen)
    assert activity._notes == ["refused: init failed"]


def test_i_init_that_says_changed_since_shown_refuses_with_the_new_list_and_no_systemctl() -> None:
    # Five schema.trigger names, so that the list wraps (re-test P-27's shorter names).
    changes = [{"where": PLACE, "what": "save and drop 5 MySQL triggers (a rollback creates them again)",
                "names": [*TRIGGERS, "app.trg_new", "app.trg_newer"]}]
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(),
                    init=init_result(2, data={"code": "changed_since_shown", "would_change": changes},
                                     verdict="init refused"))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.CONFIG_ERROR and runner.systemctl_calls == []
    assert screen.endswith(
        "preparing the target (init)…\n"
        "not started: what init would change changed since it was shown;\n"
        "nothing was written\n"
        "\n"
        "init would change now:\n"
        f"  on {PLACE}\n"
        "    save and drop 5 MySQL triggers (a rollback creates them again):\n"
        "      app.trg_audit, app.trg_stock, app.trg_total,\n"     # no name alone on the last line
        "      app.trg_new, app.trg_newer\n"
        "\n"
        "next: look again (it shows the new list, then asks):\n"
        "    dfr start\n")
    no_problems(screen)


# --------------------------------------------------------------------------- (j) the sentinel


def test_j_the_restart_stop_is_shown_cleared_after_the_word(monkeypatch: pytest.MonkeyPatch) -> None:
    detail = ("5 consecutive fatal exits, the last at 2026-12-03 04:10:00 UTC: ReplicatorError: the target rejected "
              "a batch: mysql:1142 — INSERT command denied to user 'dfr_run'@'10.0.1.5' for table 'orders'")
    monkeypatch.setattr(start_cmd, "_sentinel_detail", lambda cfg, directory: detail)
    cleared: list[bool] = []
    monkeypatch.setattr(start_cmd._Start, "clear_sentinel", lambda self: cleared.append(True))
    blocked = Check("fail", "restarts", "run is suppressed after repeated fatal errors", None, (), "sentinel")
    runner = Runner(run=run_check(1, started=True, checks=[blocked]))
    code, screen = start(runner, Units(STOPPED), typed="\n")
    assert code == 0 and cleared == [] and runner.systemctl_calls == []
    assert screen == (
        "checking as run would…\n"
        "start: restarts were stopped after 5 fatal errors (the last at\n"
        "2026-12-03 04:10 UTC: the target rejected a batch: mysql:1142 — INSERT\n"
        "command denied to user 'dfr_run'@'10.0.1.5' for table 'orders')\n"
        "  ! restarts  starting clears the stop: fix the cause first\n"
        "              → what run logged since then:\n"
        "    dfr logs --errors --since '2026-12-03 04:10:00 UTC'\n"
        "\n"
        "would change:\n"
        "  clear the restart stop, then start replication (also at boot)\n"
        "\n"
        "Type yes to clear the restart stop and start replication,\n"
        "or press Enter to stop: \n"
        "nothing changed: yes was not typed\n")
    no_problems(screen)
    runner = Runner(run=run_check(1, started=True, checks=[blocked]))
    code, _ = start(runner, Units(STOPPED, RUNNING))
    assert code == 0 and cleared == [True]
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


# --------------------------------------------------------------------------- (k) verbose


def test_k_verbose_has_the_title_the_passed_checks_and_the_samples_counts() -> None:
    runner = Runner(run=run_check(started=False), check=full_check(0, checks=[Check("ok", "prepared", "init passed")],
                                                                   would_change=[], migration=False, needs_init=False),
                    sample=sample(10, 2))
    _, screen = start(runner, Units(NEVER), typed="\n", verbose=True)
    assert screen.splitlines()[3] == f"dfr 0.1.0 start: {CONFIG}"                    # one line (V2-09)
    assert "  ✓ prepared    init passed\n" in screen
    assert "the 30s sample:\n  table" in screen
    no_problems(screen)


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
                                  verdict="run cannot tell: the target does not answer"))
    code, screen = start(runner, Units(NEVER))
    assert code == 3 and runner.systemctl_calls == []
    # X3 and F12 (the 2026-12-07 output review): "cannot tell", after what start judged, and not
    # the child's name.
    assert screen.splitlines()[1:3] == ["not started: cannot tell whether run would start: the target does not answer",
                                        "  ✗ target  connection refused [target_unreachable]"]


def test_could_not_check_after_the_first_start_starts_anyway(host: Path) -> None:
    host.write_text("2026-12-02T05:12:27Z  systemd  run  → exit 1 · 1.2s · error: lost\n")
    runner = Runner(run=run_check(3, checks=[OUTAGE], started=None,
                                  verdict="run cannot tell: the target does not answer"))
    code, screen = start(runner, Units(STOPPED, RUNNING), gate="go")
    assert code == 0
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
    assert runner.words("check") == []


def test_a_cannot_tell_start_takes_the_look_hue_and_its_preview_no_green(host: Path) -> None:
    """V2-01 and V2-02 (the 2026-12-09 visual style v2, P1): the start goes on past a check that
    could not tell, and the screen shows that item's !, so its ``started:`` is yellow, not green;
    the preview before the question is a plan (bold, no hue; the ! keeps its yellow), and only the
    word to type is bold. Without a mark the same start is green."""
    host.write_text("2026-12-02T05:12:27Z  systemd  run  → exit 1 · 1.2s · error: lost\n")
    runner = Runner(run=run_check(3, checks=[OUTAGE], started=None,
                                  verdict="run cannot tell: the target does not answer"))
    code, screen = start(runner, Units(STOPPED, RUNNING), color=True)
    assert code == 0 and runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]
    asked = screen.index("Type \x1b[1myes\x1b[0m to start replication, or press Enter to stop: yes\n")
    preview = screen[:asked]
    assert preview.splitlines()[1] == "start: \x1b[1mrun would start\x1b[0m"           # a plan: bold
    assert "  \x1b[33m!\x1b[0m check  cannot tell" in preview and "\x1b[32m" not in preview    # the mark's own
    assert "\x1b[33mstarted:\x1b[0m run is running" in screen and "\x1b[32mstarted:" not in screen
    assert plain(screen) == start(Runner(run=run_check(3, checks=[OUTAGE], started=None,
                                                       verdict="run cannot tell: the target does not answer")),
                                  Units(STOPPED, RUNNING))[1]

    runner = Runner(run=run_check(started=True))
    code, screen = start(runner, Units(STOPPED, RUNNING), color=True)
    assert code == 0 and "start: \x1b[1mrun would start\x1b[0m" in screen
    assert "Type \x1b[1myes\x1b[0m " in screen and "\x1b[32mstarted:\x1b[0m run is running" in screen


def test_a_check_that_says_no_starts_nothing_and_asks_nothing() -> None:
    infeasible = Check("fail", "mapping", "2 tables cannot be replicated", "see why",
                       (dfr("status", "--tables", "app.audit"),), "infeasible")
    runner = Runner(run=run_check(1, started=True, checks=[infeasible]))
    code, screen = start(runner, Units(STOPPED))
    assert code == 1 and "Type" not in screen and runner.systemctl_calls == []
    # F10 (the 2026-12-07 output review): the outcome on the first line, nothing changed, and
    # start again once the item is fixed; the child's exit is the activity note's.
    assert screen.splitlines()[1] == "not started: 1 item blocks it (nothing changed)"
    assert screen.endswith("next: fix the item above, then start again:\n    dfr start\n")
    assert "run --check exit" not in screen
    assert activity._notes == ["refused: run --check exit 1"]


def test_a_misspelt_include_schemas_stops_the_first_start_before_its_question() -> None:
    """Re-test P-21: init's warning let the first start go on, and run replicated none of the
    schema's tables. The check child's fail (no code: init does not clear it) refuses at once."""
    misspelt = Check("fail", "mapping", "mapping.include_schemas names 1 schema the replicator does not see in "
                     "DSQL: Ecommerce", "fix mapping.include_schemas, or let the DSQL role read its tables "
                     "(it sees: ecommerce)", (), None)
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(checks=[NOT_PREPARED, misspelt]))
    code, screen = start(runner, Units(NEVER))
    assert code == 1 and "Type" not in screen and runner.systemctl_calls == [] and runner.words("init") == []
    shown = screen.splitlines()
    assert shown[shown.index("checking what init would change…") + 1:] == [
        "not started: 1 item blocks it (nothing changed)",
        "  ✗ mapping  mapping.include_schemas names 1 schema the replicator does not",
        "             see in DSQL: Ecommerce",
        "             → fix mapping.include_schemas, or let the DSQL role read its",
        "               tables (it sees: ecommerce)",
        "",
        "next: fix the item above, then start again:",
        "    dfr start"]
    no_problems(screen)


INFEASIBLE = Check("fail", "mapping", "2 tables cannot be replicated: app.audit (no primary key on the target)",
                   "see why", (dfr("status", "--tables", "app.audit"),), "infeasible")


def test_a_check_after_init_that_says_no_says_init_s_changes_are_made() -> None:
    """F10 (the 2026-12-07 output review): once init's apply phase passed, a "no" of the check after
    it does not say "nothing changed"; the way on is to start again."""
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(1, started=False, checks=[INFEASIBLE])], check=full_check(),
                    init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == 1 and runner.systemctl_calls == [] and runner.words("sample") == []
    tail = screen[screen.index("  ✓ init passed\n"):]
    assert tail == (
        "  ✓ init passed\n"
        "checking as run would…\n"
        "not started: 1 item blocks it; init's changes are made\n"
        "  ✗ mapping  2 tables cannot be replicated: app.audit (no primary key on\n"
        "             the target) [infeasible]\n"
        "             → see why:\n"
        "    dfr status --tables app.audit\n"
        "\n"
        "next: fix the item above, then start again:\n"
        "    dfr start\n")
    assert "nothing changed" not in tail
    assert activity._notes == ["init passed", "refused: run --check exit 1"]
    no_problems(screen)


def test_a_freeze_the_check_after_init_finds_is_the_frozen_refusal() -> None:
    """A rollback froze the target while init ran: the check after it exits 4, and start refuses as
    a freeze refuses (exit 4, the frozen verdict), never "fix the item above, then start again"
    under an item that says not to start run (the 2026-12-07 output review, findings F10, X18)."""
    frozen = Check("fail", "replication", "frozen at 2026-12-03 05:10 UTC by jdoe: DSQL incident; the "
                   "application writes to the target now", "do not start run; to return to DSQL, follow its "
                   "steps (runbook, Returning to DSQL after a rollback)", (), "frozen")
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(int(ExitCode.FROZEN), started=False, checks=[frozen],
                                                     frozen=True)],
                    check=full_check(), init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == ExitCode.FROZEN and runner.systemctl_calls == [] and runner.words("sample") == []
    tail = screen[screen.index("  ✓ init passed\n"):]
    assert tail == (
        "  ✓ init passed\n"
        "checking as run would…\n"
        "not started: replication is frozen by rollback (2026-12-03 05:10 UTC, jdoe:\n"
        "DSQL incident); init's changes are made\n"                  # re-test P-23
        "  ✗ replication  frozen: the target is the application's database now\n"
        "                 [frozen]\n"
        "                 → to return to DSQL, follow its steps\n"
        "                   (runbook, Returning to DSQL after a rollback)\n")
    assert "start again" not in tail and tail.splitlines()[2].startswith(start_cmd.FROZEN_VERDICT)
    assert activity._notes == ["init passed", "refused: frozen"]
    no_problems(screen)


def test_an_init_child_that_cannot_reach_dsql_after_the_first_start_starts_with_a_look(
        monkeypatch: pytest.MonkeyPatch) -> None:
    unchecked = Check("warn", "configuration", "changed since init passed at 2026-12-01 09:00 UTC (mapping)",
                      "init checks the change", (dfr("start"),), "config_not_checked")
    dsql = Check("fail", "DSQL", "cannot connect to Aurora DSQL", None, (), "dsql_unreachable", kind="unavailable")
    runner = Runner(run=run_check(0, started=True, checks=[unchecked]),
                    check=full_check(3, checks=[dsql], started=True, verdict="check: run cannot tell: DSQL"))
    code, screen = start(runner, Units(STOPPED, RUNNING), typed="yes\n")
    assert code == 0
    assert "  ! init  init cannot tell whether the change is right: DSQL is out of\n" in screen
    assert runner.words("init") == []
    assert runner.systemctl_calls == [["systemctl", "enable", "--now", UNIT]]


def test_a_prepared_target_with_dsql_out_of_reach_before_the_first_start_names_dsql() -> None:
    """check's own dsql_down verdict (check_cmd._merged: ``check: run would start; DSQL could not be
    checked ...``) has no ``cannot tell: `` part: start says what could not be checked, never "run
    would start" inside a "cannot tell" (review R1-START-A)."""
    ok = Check("ok", "prepared", "init passed", None, (), None)
    dsql = Check("warn", "DSQL", "cannot connect to Aurora DSQL", None, (), "dsql_unreachable", kind="unavailable")
    runner = Runner(run=run_check(0, started=False, checks=[ok]),
                    check=full_check(3, checks=[ok, dsql], started=False, needs_init=False,
                                     verdict="check: run would start; DSQL could not be checked (run does not "
                                             "need it to start)", could_not_check=["DSQL"]))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    assert "not started: cannot tell whether run would start: DSQL could not be checked\n" in screen, screen
    assert "run would start;" not in screen, screen
    no_problems(screen)


def test_the_check_child_out_of_reach_before_the_first_start_blocks() -> None:
    dsql = Check("fail", "DSQL", "cannot connect to Aurora DSQL", None, (), "dsql_unreachable", kind="unavailable")
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check(3, checks=[dsql], verdict="check: run cannot tell: DSQL"))
    code, _ = start(runner, Units(NEVER))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []


def test_a_start_that_systemd_fails_points_at_dfr_check() -> None:
    failed = UnitState(load="loaded", active="failed", sub="failed", result="exit-code", exit_code=2, main_pid=None,
                       restarts=0, since=None, exited_at=NOW, enabled="enabled")
    runner = Runner(run=run_check(started=True))
    code, screen = start(runner, Units(STOPPED, failed), gate="go")
    assert code == 1
    assert screen.endswith("next: see what stops it:\n    dfr check\n")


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
    for question in ("Type yes to confirm the migration has finished, make the changes above and start "
                     "replication, or press Enter to stop",
                     "Type yes to make the changes above and restart replication, or press Enter to leave run as "
                     "it is",
                     f"Type yes to confirm the migration has finished, {ONE_WAY}, clear the restart stop and "
                     "start replication, or press Enter to stop",
                     f"Type yes to confirm the migration has finished, {ONE_WAY}, clear the restart stop and "
                     f"start replication of 1,234{GLUE}tables, or press Enter to stop"):
        from dsql_fallback_replicator.cli.report import question_lines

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
    assert "✓ the check passed" not in screen
    # F11 and X3 (the 2026-12-07 output review): the step in words, not the child's argv.
    assert screen.endswith("not started: cannot tell whether run would start:\n"
                           "the check did not finish within 2m; init's changes are made\n"     # re-test P-23
                           "\n"
                           "next: see what the checks say, then start again:\n"
                           "    dfr check\n")
    no_problems(screen)


def test_an_init_that_does_not_finish_refuses_and_claims_nothing_about_what_it_wrote() -> None:
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    code, screen = start(_hangs(runner, "init"), Units(NEVER))
    assert code == ExitCode.RUNTIME_ERROR and runner.systemctl_calls == []
    # F11 (the 2026-12-07 output review): what did not finish, in words; the child's argv is
    # --verbose's.
    assert "not started: the preparation (init) did not finish within 30m\n" in screen
    assert "nothing was written" not in screen and "--expect" not in screen
    assert "it may still be running on the target; nothing was started [init_timeout]" in " ".join(screen.split())
    assert screen.endswith("    dfr check\n")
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
    assert "not started: init would not start: lost the connection\n" in screen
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
    assert screen.endswith("not started: init failed: 1 item blocks it\n"
                           "  ✗ grants  GRANT on _dfr_meta was refused [grant_failed]\n"
                           "\n"
                           "written before it stopped:\n"
                           "  the canary table dfr.dfr_canary\n")


# --------------------------------------------------------------------------- the word says what joins


def test_with_the_restart_stop_and_a_target_not_prepared_the_word_says_both(monkeypatch: pytest.MonkeyPatch) -> None:
    detail = "5 consecutive fatal exits, the last at 2026-12-03 04:10:00 UTC: boom"
    monkeypatch.setattr(start_cmd, "_sentinel_detail", lambda cfg, directory: detail)
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    _, screen = start(runner, Units(NEVER), typed="\n")
    assert ("Type yes to confirm the migration has finished, make the changes above, "
            "clear the restart stop and start replication, or press Enter to stop: ") in " ".join(screen.split()) + " "
    runner = Runner(run=NOT_PREPARED_RUN, check=full_check())
    _, screen = start(runner, Units(NEVER), typed="\n", confirm_migration=True)
    assert ("Type yes to make the changes above, clear the restart stop and start replication, or press "
            "Enter to stop: ") in " ".join(screen.split()) + " "
    # After init the restart stop alone fails run --check: the start clears it next, so the check is
    # said to pass but for it (the review of re-test batch 8, S2), never plainly passed.
    cleared: list[bool] = []
    monkeypatch.setattr(start_cmd._Start, "clear_sentinel", lambda self: cleared.append(True))
    blocked = Check("fail", "restarts", "run is suppressed after repeated fatal errors", None, (), "sentinel")
    runner = Runner(run=[NOT_PREPARED_RUN, run_check(1, started=False, checks=[blocked])], check=full_check(),
                    init=init_result(), sample=sample())
    code, screen = start(runner, Units(NEVER, RUNNING))
    assert code == 0 and cleared == [True]
    assert ("  ✓ init passed\n"
            "checking as run would…\n"
            "  ✓ the check passed but for the restart stop\n") in screen, screen
    assert "  ✓ the check passed\n" not in screen
    no_problems(screen)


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
    """The 2026-12-07 hands-on test: dfr start before the clone tried the target and said the
    instance profile could not read the secret. run --check now says no clone yet, and start shows
    it and refuses: no check --for-start child (started is not known), no question, no systemctl.
    It reads not yet, not a failure (STYLE rule 1, the 2026-12-07 output review): not started yet."""
    runner = Runner(**no_clone_children(tmp_path, monkeypatch))
    code, screen = start(runner, Units(NEVER))
    assert code == 1
    assert screen == (
        "checking as run would…\n"
        "not started yet: no clone yet (nothing changed)\n"
        "  ✗ prepared  not made yet: the clone's script makes it on the cut over day;\n"
        "              the target's checks wait for it [no_clone]\n"
        "\n"                                  # the lone not-yet item's step is next: (V2-10 b)
        "next: [admin shell] create the clone once the migration's replication has\n"
        "stopped (getting started, Create the clone):\n"
        "    cd ~/dfr-setup && ./dfr-run clone\n")
    no_problems(screen)
    assert "secret" not in screen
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
                         (aws, "not started yet: the AWS preparation is not done (nothing changed)"),
                         (teardown, "not started: a teardown is recorded on this host (nothing changed)")):
        assert start_cmd._not_yet_verdict(check_cmd.no_clone_check(err)) == verdict
        assert err.reason in verdict and ("yet" in verdict.split(":")[0]) == err.yet


def test_a_teardown_before_the_clone_comes_before_no_clone_yet(tmp_path: Path,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    """D38: after a teardown before the clone, the fallback was taken down; what start says is that,
    not that the clone is still to be made."""
    record = SimpleNamespace(host_done_at=datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc), by="jdoe")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (record, None))
    runner = Runner(**no_clone_children(tmp_path, monkeypatch))
    code, screen = start(runner, Units(NEVER))
    assert code == ExitCode.CONFIG_ERROR
    assert "not started: this fallback was taken down at 2026-12-07 09:00 UTC" in screen
    # Before the clone the checks read no Kinesis stream while a record stands: dfr reads it and
    # says what is left (the AWS part, or nothing; the review of V1-V7, C2).
    assert screen.endswith("\nnext: see what is left of the teardown:\n    dfr\n"), screen
    assert "no clone yet" not in screen and "./dfr-run" not in screen
    no_problems(screen)
    assert runner.systemctl_calls == [] and runner.words("check") == []


def test_the_progress_lines_take_err_s_own_color_decision() -> None:
    """The progress lines go to err, whose color is its own (R-A 2, R-C): a terminal's stdout with
    err into a file (``sudo dfr start 2>start.err``) leaves no escape in the file; err a terminal
    of its own (err_color, the CLI's decision for stderr) gets the colored marks (the review of
    2026-12-08, CL-1)."""
    reads = f"cutover_at {CUTOVER:%Y-%m-%d %H:%M} UTC (baseline.start: at-timestamp)"

    def go(err: io.StringIO, **color: bool) -> tuple[int, str, str]:
        runner = Runner(run=[NOT_PREPARED_RUN, run_check(started=False, reads_from=reads)],
                        check=full_check(), init=init_result(), sample=sample())
        out = Terminal()
        code = run_start(config_path=CONFIG, options=StartOptions(), gate=Gate("ask", Keyboard("yes\n", out), out,
                                                                                 color=True),
                         out=out, err=err, runner=runner, read_unit=Units(NEVER, RUNNING), clock=lambda: NOW,
                         euid=lambda: 0, wait_seconds=0.0, sleep=lambda s: None,
                         environ={"DFR_STATE_DIR": "/var/lib/dsql-fallback-replicator",
                                  "DFR_ENV_FILE": "/etc/dsql-fallback-replicator/env"}, **color)
        return code, out.getvalue(), err.getvalue()

    code, screen, progress = go(io.StringIO())
    assert code == 0 and "\x1b[" in screen                       # the screen's own decision: color
    assert "  ✓ init passed" in progress and "\x1b" not in progress, progress
    code, _, progress = go(Terminal(), err_color=True)
    assert code == 0 and "  \x1b[32m✓\x1b[0m init passed" in progress, progress
    code, _, progress = go(Terminal(), err_color=False)           # NO_COLOR, --no-color: the CLI's no
    assert code == 0 and "\x1b" not in progress
