# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The start judgement as a report: ``run --check``'s default and ``--verbose`` screens (D34), its
JSON, and the items init and the dry run add (``plan_checks``).

The screens are pinned whole for the states an operator meets: run would start (the deadline in the
``next:`` note), a block before the first start, run running. Every command on them runs as printed
(``runnable_checks``); commands of wave 1b's new parser entries are checked once they are there.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Iterable

import pytest

from dsql_fallback_replicator.cli.report import from_json, render_json, render_text
from dsql_fallback_replicator.cli.startup_report import plan_checks, plan_report, unreachable_report
from dsql_fallback_replicator.errors import TargetUnavailable
from dsql_fallback_replicator.meta import lease
from dsql_fallback_replicator.runnable import Command
from dsql_fallback_replicator.source.aws import aws_error
from dsql_fallback_replicator.startup import tables_text

from .runnable_checks import parser_commands, problems, rendered_problems
from .test_runnable import _options
from .test_startup_plan import NOW, Aws, client_error, config, plan, started, stored

SERVICE = "/etc/dsql-fallback-replicator/config.yaml"


def not_parsable_yet(problem: str) -> bool:
    """A problem only because wave 1b's parser entries (``dfr config``, ``dfr password``, ``dlq replay
    --yes``) are not merged yet: checked from the merge on."""
    available = parser_commands()
    if any(f"'dfr {word} " in problem for word in ("config", "password")) and "config" not in available:
        return True
    return "dlq replay" in problem and "--yes" not in _options("admin", "dlq", "replay")


def runnable(found: Iterable[str]) -> list[str]:
    return [problem for problem in found if not not_parsable_yet(problem)]


def commands_of(report: Any) -> list[Command]:
    return [*report.next, *report.then, *(c for check in report.checks for c in check.commands)]


def screens(report: Any) -> tuple[str, str]:
    return render_text(report), render_text(report, verbose=True)


def check_screens(report: Any) -> None:
    for text in screens(report):
        assert runnable(rendered_problems(text)) == [], text
        # Prose wraps at 80; the title (R1) is report.py's and names the whole path.
        assert max(len(line) for line in text.splitlines() if not line.startswith("dsql-")) <= 80, text
    assert runnable(problems(commands_of(report))) == []


def test_run_would_start(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    report = plan_report(plan(monkeypatch, cfg, stored(cfg)), config_label=SERVICE, now=NOW)
    default, verbose = screens(report)
    assert default == """\
run would start

next: start replication before 2026-12-09 07:54 UTC (in 6d 22h):
    dfr start

More: dfr run --check --verbose (9 checks passed)"""
    assert verbose == """\
dfr 0.1.0 run --check: /etc/dsql-fallback-replicator/config.yaml
run would start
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
  ✓ start           dfr start would start run

  reads from    5m before cutover_at 2026-12-02 08:00 UTC (baseline.start:
                at-timestamp)
  start before  2026-12-09 07:54 UTC (in 6d 22h; Kinesis retention 168h)
  tables        1 replicated · 0 excluded

next: start replication before 2026-12-09 07:54 UTC (in 6d 22h):
    dfr start"""
    assert report.exit_code == 0 and report.ok
    check_screens(report)


def test_a_block_before_the_first_start(monkeypatch: pytest.MonkeyPatch) -> None:
    checked = config()
    cfg = config(baseline={"cutover_at": (NOW - timedelta(minutes=30)).isoformat()})
    report = plan_report(plan(monkeypatch, cfg, stored(checked)), config_label=SERVICE, now=NOW)
    default, verbose = screens(report)
    assert default == """\
run would not start: 1 item blocks it
  ✗ configuration  changed since init passed at
                   2026-12-02 07:00 UTC (baseline) [config_not_checked]
                   → check it again:
    dfr init

More: dfr run --check --verbose (8 checks passed)"""
    assert "init checks a configuration before the first start" in verbose and "next:" not in verbose
    assert report.exit_code == 1
    check_screens(report)


def test_after_the_start_the_same_change_needs_a_look(monkeypatch: pytest.MonkeyPatch) -> None:
    checked = config()
    cfg = config(mapping={"exclude_tables": ["app.audit"]})
    report = plan_report(plan(monkeypatch, cfg, started(checked)), config_label=SERVICE, now=NOW)
    default, _ = screens(report)
    assert default == """\
run would start: 1 item needs a look
  ! configuration  changed since init passed at
                   2026-12-02 07:00 UTC (mapping) [config_not_checked]
                   → apply it: this checks the change, then starts
                     replication with it (it shows what it changes,
                     then asks):
    dfr start

next: start run:
    dfr start

More: dfr run --check --verbose (8 checks passed)"""
    assert report.exit_code == 0
    check_screens(report)


def test_while_run_runs_next_is_its_status(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    held = lease.LeaseState("dfr@i-0aaaaaaaaaaaaaaaa:4242:1800000000", None, None, None, 3.0, 60, 0, None, None, None)
    report = plan_report(plan(monkeypatch, cfg, started(cfg, lease=held)), config_label=SERVICE, now=NOW)
    default, verbose = screens(report)
    assert default.splitlines()[:4] == ["run would start", "", "next: run is running; to see how it is doing:",
                                        "    dfr status"]
    assert "  running     dfr on i-0aaaaaaaaaaaaaaaa (pid 4242)" in verbose
    assert report.data["running"] == "dfr on i-0aaaaaaaaaaaaaaaa (pid 4242)"
    check_screens(report)


def test_a_rehearsal_s_screen_names_its_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    report = plan_report(plan(monkeypatch, cfg, stored(cfg)), config_label="/home/ssm-user/rehearsal.yaml", now=NOW)
    assert render_text(report).splitlines()[0] == "dfr 0.1.0 run --check: /home/ssm-user/rehearsal.yaml"


@pytest.mark.parametrize("code, expected", [
    ("AccessDeniedException", ["[admin shell]", "cd ~/dfr-setup && ./dfr-run prepare"]),
    ("LimitExceededException", ["run cannot tell: cannot read Kinesis stream x", "dfr status"]),
])
def test_kinesis_screens(monkeypatch: pytest.MonkeyPatch, code: str, expected: list[str]) -> None:
    cfg = config()
    error = aws_error(client_error(code), "Kinesis stream x", kinesis=True)
    report = plan_report(plan(monkeypatch, cfg, stored(cfg), aws=Aws(error)), config_label=SERVICE, now=NOW)
    text = render_text(report)
    assert all(part in text for part in expected), text
    assert report.exit_code == (1 if code == "AccessDeniedException" else 3)
    check_screens(report)


def test_every_item_s_commands_run_as_printed(monkeypatch: pytest.MonkeyPatch) -> None:
    """The reports of the plan test's states, each screen through rendered_problems()."""
    from . import test_startup_plan as cases
    from dsql_fallback_replicator.meta import markers

    cfg = config()
    marker = markers.ReturnToDsql(NOW - timedelta(hours=5), "ops", "back")
    states = [stored(cfg, init=None), stored(cfg, identity=None), started(cfg, marker=marker),
              started(cfg, dead_letters=99), stored(config(baseline={"cutover_at": (NOW - timedelta(hours=200))
                                                                     .isoformat()}))]
    for state in states:
        check_screens(plan_report(plan(monkeypatch, cfg, state), config_label=SERVICE, now=NOW))
    del cases


def test_the_json_round_trips(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    report = plan_report(plan(monkeypatch, cfg, stored(cfg)), config_label=SERVICE, now=NOW)
    document = render_json(report)
    assert document["command"] == "run --check" and document["ok"] and document["exit_code"] == 0
    assert set(document["data"]) == {"started", "frozen", "running", "start_before", "tables", "shards"}
    assert document["data"]["shards"][0]["shard_id"] == "*" and document["data"]["shards"][0]["never_read"]
    again = from_json(document)
    assert render_text(again, verbose=True) == render_text(report, verbose=True)
    assert [item["mark"] for item in document["items"]].count("ok") == 9


def test_plan_checks_for_init_and_the_dry_run(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    passing = plan_checks(plan(monkeypatch, cfg, stored(cfg)), skip_codes={"init_passed", "mapping_ok"})
    assert [c.label for c in passing][-1] == "start" and passing[-1].detail == "dfr start would start run"
    assert passing[-1].state == "ok" and "init" not in [c.label for c in passing]
    blocked = plan_checks(plan(monkeypatch, cfg, started(cfg, dead_letters=99)))
    assert [c.code for c in blocked if c.state == "fail"] == ["dlq_threshold"]
    assert "dfr start would start run" not in [c.detail for c in blocked]
    # A passed check carries no code; the others keep theirs.
    assert all(c.code is None for c in blocked if c.state == "ok")


def test_the_tables_with_warnings_are_some_of_the_replicated() -> None:
    """The plan item, the plan fact and init's fact (``startup.tables_text``) count them in init's
    mapping item's and status's word, inside the replicated (re-test Q-47); none, as before."""
    assert tables_text({"ok": 1, "warnings": 6, "excluded": 29}) == "7 replicated (6 with warnings) · 29 excluded"
    assert tables_text({"ok": 1, "warnings": 2, "infeasible": 1, "unmapped_new": 3}) == \
        "3 replicated (2 with warnings) · 1 infeasible · 0 excluded · 3 new"
    assert tables_text({"ok": 1, "warnings": 0, "excluded": 0}) == "1 replicated · 0 excluded"


def test_unreachable(monkeypatch: pytest.MonkeyPatch) -> None:
    error = TargetUnavailable("cannot connect to the target app-fallback.cluster-x:5432/postgres as dfr_run",
                              why="connection timeout expired")
    report = unreachable_report(error, config_label=SERVICE)
    # X3: "cannot tell"; F9: the cause on the first line and, before run's first start, the
    # network to check (no run yet to reconnect).
    assert render_text(report) == """\
run cannot tell: the target does not answer
  ✗ target  cannot connect to the target as dfr_run (timed out):
            app-fallback.cluster-x:5432/postgres [target_unreachable]
            → check that this host reaches the target's port (security
              groups, DNS, the writer endpoint; the clone's script checks
              this), then check again:
    dfr check

More: dfr run --check --verbose"""
    assert report.exit_code == 3
    check_screens(report)
    document = render_json(report)
    assert from_json(document).verdict == report.verdict
    # A rehearsal's file: the check of that file, the program's (as again_step names it), not dfr check.
    rehearsal = unreachable_report(error, config_label="/home/ssm-user/rehearsal.yaml")
    [command] = rehearsal.checks[0].commands
    assert command.text.endswith(" /home/ssm-user/rehearsal.yaml check") and command.text.startswith("sudo -u dfr ")
    check_screens(rehearsal)


@pytest.mark.parametrize("exc, item, says", [
    ("network", "cannot read the target's secret: Secrets Manager is out of reach",
     "network path to Secrets Manager"),
    ("throttled", "cannot read the target's secret: Secrets Manager is limiting the calls",
     "wait a minute and run it again"),
    ("nocreds", "cannot read the target's secret: no AWS credentials on this host now",
     "instance metadata service"),
])
@pytest.mark.parametrize("ran", [False, True])
def test_a_secret_that_cannot_be_read_names_secrets_manager_not_the_target_s_port(
        monkeypatch: pytest.MonkeyPatch, exc: str, item: str, says: str, ran: bool) -> None:
    """Secrets Manager or this host's AWS credentials out of reach (TargetUnavailable.origin, S8):
    the verdict and the remedy are theirs, as status says, never the target's port and security
    groups (the review of 2026-12-08, R3-1/R5-A). "run retries" only once there is a run (F9)."""
    from botocore.exceptions import EndpointConnectionError, NoCredentialsError

    from dsql_fallback_replicator.cli import startup_report
    from dsql_fallback_replicator.target.credentials import ORIGIN_SUBJECT, SecretPlace, secret_error

    monkeypatch.setattr(startup_report, "ran_before", lambda: ran)
    arn = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-orig-AbC123"
    cause = {"network": EndpointConnectionError(endpoint_url="https://secretsmanager.ap-northeast-2.amazonaws.com/"),
             "throttled": client_error("ThrottlingException"), "nocreds": NoCredentialsError()}[exc]
    error = secret_error(cause, arn, SecretPlace(clone=True))
    assert isinstance(error, TargetUnavailable)
    report = unreachable_report(error, config_label=SERVICE)
    text = render_text(report)
    flat = " ".join(text.split())
    assert text.startswith(f"run cannot tell: {ORIGIN_SUBJECT[error.origin]}\n"), text
    assert item in flat and says in flat, text
    assert "target's port" not in flat and "security groups" not in flat, text
    assert ("run itself retries" in flat) is ran, text
    assert [c.text for c in report.checks[0].commands] == ["dfr check"]
    assert report.exit_code == 3 and report.checks[0].code == "target_unreachable"
    assert rendered_problems(text, strict_width=True) == [], text
    assert from_json(render_json(report)).verdict == report.verdict
