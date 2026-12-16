# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr check`` (``check_cmd.run_full_check``, S15): init's check phase and the start judgement on
the stored state, merged into one report, read-only.

The plan reads what ``_dfr_meta`` holds through ``test_startup_plan``'s helpers (``patch_plan``);
init's check phase is a fake ``init_report`` that answers with a report and records how it was
called (``phase="check"``, ``counts``): its own two phases are s2-init's tests. Here: the screens of
§2.9 (not prepared, no clone yet, prepared, DSQL out of reach), the exit codes (1, 0, 4, 3), the
row counts skipped when prepared and for the start, the drop marker, ``--for-start``'s document
(§5.6), the would-change section, and every printed command and line (``runnable_checks``, 76
columns).
"""

from __future__ import annotations

import io
import json
from datetime import timedelta
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import host_state
from dsql_fallback_replicator.cli import check_cmd, init_cmd
from dsql_fallback_replicator.cli.output import Check, lead_span
from dsql_fallback_replicator.cli.report import Fact, Report, from_json, render_json, render_text
from dsql_fallback_replicator.cli.startup_report import plan_checks
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.meta import lease, schema
from dsql_fallback_replicator.runnable import dfr
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.aws import aws_error

from .runnable_checks import problems, rendered_problems
from .test_startup_plan import NOW, PASSED, Aws, Db, client_error, config, drop_marker, patch_plan, started, stored

SERVICE = "/etc/dsql-fallback-replicator/config.yaml"
HOST = "app-fallback.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
DIGEST = "0123456789abcdef"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:111122223333:secret:dfr-run-AbCdEf"
# schema.trigger, as init names them (re-test P-27).
TRIGGERS = ["app.trg_audit", "app.trg_stock", "app.trg_total"]
# The target as init names it with clone_of: app (TargetConfig.place, re-test P-6).
PLACE = "the clone app-fallback of app"
CHANGES = [
    {"where": "DSQL", "what": "create the canary table dfr.dfr_canary", "names": [], "verbose": False},
    {"where": PLACE, "what": "create _dfr_meta (schema version 9)", "names": [], "verbose": False},
    {"where": PLACE, "what": "record the stream identity, the catalogs and the target's identity", "names": [],
     "verbose": False},
    {"where": PLACE, "what": "save and drop 3 MySQL triggers (a rollback creates them again)", "names": TRIGGERS,
     "verbose": False},
    {"where": PLACE, "what": "record that init passed", "names": [], "verbose": True},
]


def mysql(**sections: Any) -> ReplicatorConfig:
    target = {"engine": "aurora-mysql", "host": HOST}
    target.update(sections.pop("target", {}))
    return config(target=target, **sections)


class CheckServices(Services):
    """The run account's connection for the plan (``Db``: it must never write), or ``error``."""

    def __init__(self, *, error: Optional[BaseException] = None, tmp_path: Any = None,
                 aws: Optional[Aws] = None) -> None:
        super().__init__(aws=aws or Aws(), resolver=None, state_dir=tmp_path)  # type: ignore[arg-type]
        self.error = error
        self.opened: list[Db] = []

    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        assert not admin, "the plan connects as the run account; init's check phase is the fake"
        if self.error is not None:
            raise self.error
        db = Db()
        self.opened.append(db)
        return db


def init_checks() -> list[Check]:
    """What init's check phase reports on a host where every check passes."""
    return [Check("ok", "configuration", "loaded"), Check("ok", "Kinesis stream", "ACTIVE"),
            Check("ok", "CDC stream", "str-abc123 ACTIVE"), Check("ok", "DSQL", "connected to abc.dsql"),
            Check("ok", "target", f"connected to {HOST} (writer)")]


class FakeInit:
    """``init_cmd.init_report``: the report given, and every call's keyword arguments."""

    def __init__(self, checks: Optional[list[Check]] = None, *, changes: Any = None, digest: Optional[str] = DIGEST,
                 data: Optional[dict[str, Any]] = None, facts: Optional[list[Fact]] = None,
                 more_note: Optional[str] = None) -> None:
        self.checks = init_checks() if checks is None else checks
        self.data = {"first": True, "started": False, "frozen": False, "baseline": {},
                     "would_change": CHANGES if changes is None else changes, "digest": digest, **(data or {})}
        self.facts = facts or []
        self.more_note = more_note
        self.calls: list[dict[str, Any]] = []

    def __call__(self, cfg: ReplicatorConfig, services: Services, **kwargs: Any) -> Report:
        self.calls.append(kwargs)
        return Report(command="init", config=kwargs["config_label"], checks=list(self.checks), facts=self.facts,
                      data=dict(self.data), subject="init", exit_code=0, more_note=self.more_note)


def missing_meta() -> schema.StateStoreVersionError:
    return schema.StateStoreVersionError("_dfr_meta does not exist on the target")


def full(monkeypatch: pytest.MonkeyPatch, cfg: ReplicatorConfig, services: CheckServices, fake: FakeInit, *,
         config_label: str = SERVICE, **options: Any) -> Report:
    monkeypatch.setattr(init_cmd, "init_report", fake)
    report = check_cmd.full_check_report(cfg, services, config_label=config_label, now=NOW, **options)
    for db in services.opened:
        assert db.written == [] and db.commits == 0 and db.closed, "the plan wrote or left its connection open"
    return report


def screens_run(report: Report) -> None:
    """Every screen of the report: its commands run as printed, every line within 76 columns."""
    for verbose in (False, True):
        text = render_text(report, verbose=verbose)
        assert rendered_problems(text, strict_width=True) == [], text
    assert problems([*report.next, *(c for check in report.checks for c in check.commands)]) == []


# --------------------------------------------------------------------------- §2.9's screens


def test_not_prepared_is_one_item_with_dfr_init_and_dfr_start_next(monkeypatch: pytest.MonkeyPatch,
                                                                   tmp_path: Any) -> None:
    cfg = mysql(target={"clone_of": "app"})            # the clone is made: no "on the cut over day" (re-test Q-43)
    patch_plan(monkeypatch, stored(cfg), schema_error=missing_meta())
    migration = Check("fail", "migration", "not confirmed complete", "confirm it", code="migration_not_confirmed")
    fake = FakeInit([*init_checks(), migration])
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    assert report.exit_code == 1
    # F5 (the 2026-12-07 output review): one command for one problem, dfr start; dfr init alone
    # is a --verbose line of the item. No "the start" as a noun (STYLE, rules that stay).
    assert render_text(report) == f"""\
check: run would not start yet: the target is not prepared
  ✗ prepared  init has not run on this target [not_prepared]
              → starting replication prepares it: it shows the list below
                and asks first

init would change:
  in DSQL
    create the canary table dfr.dfr_canary
  on {PLACE}
    create _dfr_meta (schema version 9)
    record the stream identity, the catalogs and the target's identity
    save and drop 3 MySQL triggers (a rollback creates them again):
      app.trg_audit, app.trg_stock, app.trg_total

next: prepare the target and start replication:
    dfr start

More: dfr check --verbose (6 checks passed)"""
    # A not yet, painted as a plan, not a failure (re-test Q-44); the ✗ and exit 1 stay.
    assert lead_span(report.verdict_line) == (7, len("check: run would not start yet"), "planned")
    # init's check phase, with the row counts (not prepared), and nothing asked: the start asks.
    [call] = fake.calls
    assert call["phase"] == "check" and call["counts"] is True
    assert report.data["migration_needed"] is True and report.data["needs_init"] is True
    assert [item["code"] for item in report.data["not_prepared"]] == ["state_store"]
    assert "record that init passed" not in render_text(report, verbose=True)
    screens_run(report)
    # --verbose: which code made it, and the verbose changes.
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake, verbose=True)
    verbose = render_text(report, verbose=True)
    assert "_dfr_meta does not exist on the target [state_store]" in verbose and "record that init passed" in verbose
    assert "dfr init alone prepares it without starting replication" in verbose
    screens_run(report)


@pytest.mark.parametrize("target, when", [
    ({}, "on the cut over day, "),
    ({"existing": "orders-db", "host": "orders-db.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"},
     "once nothing replicates from orders-db into DSQL, "),
])
def test_not_prepared_without_a_clone_keeps_its_when(monkeypatch: pytest.MonkeyPatch, tmp_path: Any,
                                                     target: dict[str, str], when: str) -> None:
    """Re-test Q-43 drops "on the cut over day" for a clone only (target.clone_of), as dfr alone
    does: a target of your own keeps the cut over day's timing (C-REV-1), and target.existing its
    own condition, word for word."""
    cfg = mysql(target=target)
    patch_plan(monkeypatch, stored(cfg), schema_error=missing_meta())
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit())
    flat = " ".join(render_text(report).split())
    assert f"next: {when}prepare the target and start replication: dfr start" in flat
    screens_run(report)


@pytest.mark.parametrize("was_started", [True, False])
def test_an_older_schema_s_next_step_says_its_migration_is_one_way(monkeypatch: pytest.MonkeyPatch, tmp_path: Any,
                                                                   was_started: bool) -> None:
    """Batch C's review, C-1 (rank 14 (1) of the 2026-12-09 CLI benchmark): after an upgrade the
    plan stops at the state store, before it reads whether replication started; init's check
    phase read it. Started: migrate, one way, no cut over day; never started (a target of your
    own whose _dfr_meta an older build made): the cut over day's step, one way too; a clone's
    never-started step has no cut over day, as dfr alone's (re-test Q-43)."""
    cfg = mysql()
    older = schema.StateStoreVersionError("_dfr_meta is at schema version 1; this replicator needs 2")
    patch_plan(monkeypatch, stored(cfg), schema_error=older)
    fake = FakeInit(data={"first": False, "started": was_started})
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    text = render_text(report)
    flat = " ".join(text.split())
    assert report.exit_code == 1 and [c.text for c in report.next] == ["dfr start"]
    assert "✗ prepared _dfr_meta is at schema version 1; this replicator needs 2 [not_prepared]" in flat
    when = "" if was_started else "on the cut over day, once the migration's replication has stopped, "
    assert (f"next: {when}migrate _dfr_meta and start replication, one way: an older version cannot read it "
            "after; it asks first: dfr start") in flat
    assert ("cut over day" in flat) is not was_started and "prepare the target" not in flat
    screens_run(report)
    clone = mysql(target={"clone_of": "app"})
    patch_plan(monkeypatch, stored(clone), schema_error=older)
    report = full(monkeypatch, clone, CheckServices(tmp_path=tmp_path), FakeInit(data={"first": False,
                                                                                         "started": was_started}))
    assert ("next: migrate _dfr_meta and start replication, one way: an older version cannot read it after; it "
            "asks first: dfr start") in " ".join(render_text(report).split())
    # With another item to fix first: the start then migrates it, one way.
    other = Check("fail", "target", "the run account cannot connect", "fix it", code="run_account")
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit([*init_checks(), other]))
    assert ("next: fix the other item above; starting replication then migrates _dfr_meta, one way, after showing "
            "what it changes: dfr start") in " ".join(render_text(report).split())


@pytest.mark.parametrize("state, reason", [
    ("init_not_passed", "init has not passed on this target"),
    ("stream_identity", "init has not recorded the stream identity"),
    ("config_not_checked", "the configuration changed since init passed at"),
])
def test_each_code_of_not_prepared_becomes_the_one_item(monkeypatch: pytest.MonkeyPatch, tmp_path: Any, state: str,
                                                        reason: str) -> None:
    cfg = mysql()
    if state == "init_not_passed":
        patch_plan(monkeypatch, stored(cfg, init=None))
    elif state == "stream_identity":
        patch_plan(monkeypatch, stored(cfg, identity=None))
    else:
        checked = mysql()
        cfg = mysql(mapping={"exclude_tables": ["app.audit"]})
        patch_plan(monkeypatch, stored(checked))
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit())
    fails = [check for check in report.checks if check.state == "fail"]
    assert [check.code for check in fails] == ["not_prepared"] and fails[0].detail.startswith(reason)
    assert report.exit_code == 1 and [c.text for c in report.next] == ["dfr start"]
    assert report.data["prepared"] is False and [i["code"] for i in report.data["not_prepared"]] == [state]
    screens_run(report)


def test_init_before_the_clone_says_no_clone_yet_and_connects_to_nothing(tmp_path: Any) -> None:
    """The 2026-12-07 hands-on test ran dfr init after the preparation: its target item said the
    instance profile could not read the secret, which only the clone's script lets it read. init
    says what check says, and connects to nothing (a terminal's check phase too): not yet, not a
    failure (STYLE rule 1), with the ✗ and exit 1. It reads the Kinesis stream once, as dfr does,
    to see that the AWS preparation is done (NS1)."""
    cfg = mysql(target={"clone_of": "app"})
    label = str(tmp_path / "config.yaml")
    (tmp_path / "config.yaml").write_text("# the configuration's file: the drop-ins are beside it\n")
    services = CheckServices(error=AssertionError("no connection before the clone exists"), tmp_path=tmp_path)
    out = io.StringIO()
    assert init_cmd.run_init(cfg, services, config_label=label, out=out) == 1
    assert services.aws.calls == 1 and services.opened == []  # type: ignore[attr-defined]
    assert out.getvalue().split("\n", 2)[2] == """\
init cannot run yet: no clone yet
  ✗ prepared  not made yet: the clone's script makes it on the cut over day;
              the target's checks wait for it [no_clone]

next: [admin shell] create the clone once the migration's replication has
stopped (getting started, Create the clone):
    cd ~/dfr-setup && ./dfr-run clone-config

More: dfr init --verbose
"""
    check = init_cmd.init_report(cfg, services, config_label=label, phase="check")
    assert check.verdict == "init would not run yet: no clone yet" and check.data["blocked"] is True
    assert check.command == "init" and check.exit_code == 1
    # A terminal's init: its check phase blocks, and it says what it would have run.
    from dsql_fallback_replicator.cli.prompt import Gate

    out = io.StringIO()
    assert init_cmd.run_init(cfg, services, config_label=label, out=out, gate=Gate("ask")) == 1
    assert "\ninit cannot run yet: no clone yet\n" in out.getvalue()


def test_no_clone_yet_waits_and_connects_to_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """host_state.no_clone's item (S15): the shared why (a secret, a password variable and IAM
    alike) and the clone's script of this configuration."""
    cfg = mysql(target={"clone_of": "app"})
    path = tmp_path / "config.yaml"
    path.write_text("# the configuration's file: the drop-ins are beside it\n")
    services = CheckServices(error=AssertionError("no connection before the clone exists"), tmp_path=tmp_path)
    fake = FakeInit()
    report = full(monkeypatch, cfg, services, fake, config_label=str(path))
    assert report.exit_code == 1 and fake.calls == [] and services.opened == []
    assert services.aws.calls == 1  # type: ignore[attr-defined]
    text = render_text(report, title=False)
    assert text == """\
check: run would not start yet: no clone yet
  ✗ prepared  not made yet: the clone's script makes it on the cut over day;
              the target's checks wait for it [no_clone]

next: [admin shell] create the clone once the migration's replication has
stopped (getting started, Create the clone):
    cd ~/dfr-setup && ./dfr-run clone-config

More: dfr check --verbose"""
    # The lone not-yet item's step is the screen's next: (V2-10 b); --json keeps it on the item.
    [item] = [c for c in report.checks if c.code == "no_clone"]
    assert [c.text for c in item.commands] == ["cd ~/dfr-setup && ./dfr-run clone-config"]
    assert report.data["no_clone"] is True and report.data["prepared"] is False
    screens_run(report)
    # The service's configuration: ./dfr-run clone. Once the clone's drop-in is there, the checks run.
    monkeypatch.setattr(host_state, "HOST_CONFIG", str(path))
    service = full(monkeypatch, cfg, services, fake, config_label=str(path))
    assert [c.text for check in service.checks for c in check.commands] == ["cd ~/dfr-setup && ./dfr-run clone"]
    (tmp_path / "config.d").mkdir()
    (tmp_path / "config.d" / "50-clone.yaml").write_text("target: {}\n")
    patch_plan(monkeypatch, stored(cfg))
    made = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake, config_label=str(path))
    assert "no_clone" not in [check.code for check in made.checks] and len(fake.calls) == 1


def test_a_prepared_target_exits_0_and_counts_no_rows(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = mysql()
    patch_plan(monkeypatch, stored(cfg))
    fake = FakeInit(changes=[])
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    [call] = fake.calls
    assert call["phase"] == "check" and call["counts"] is False
    assert report.exit_code == 0 and report.data["prepared"] is True and report.data["needs_init"] is False
    lines = render_text(report).splitlines()
    assert lines[0] == "check: run would start; init's checks pass"
    assert lines[1] == ""                       # one blank line before next: (R-D)
    # The floor is 5m before cutover_at (retention.START_MARGIN), and so is the deadline.
    assert lines[2].startswith("next: start replication before 2026-12-09 07:54 UTC (in 6d 22h)")
    assert lines[3:6] == ["    dfr start", "", "More: dfr check --verbose (10 checks passed)"]
    assert "init would change:" not in render_text(report)
    verbose = render_text(report, verbose=True)
    assert "row counts not compared again" in verbose and "dfr start would start run" in verbose
    screens_run(report)


def test_running_with_dsql_out_of_reach_exits_3_with_a_look(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = mysql()
    held = lease.LeaseState("dfr@i-0aaaaaaaaaaaaaaaa:4242:1800000000", None, None, None, 3.0, 60, 0, None, None, None)
    patch_plan(monkeypatch, started(cfg, lease=held))
    error = ReplicatorError("cannot connect to Aurora DSQL abc.dsql.us-east-1.on.aws as admin",
                            action="check network access to the DSQL endpoint and the instance profile's "
                                   "dsql:DbConnectAdmin permission", kind="unavailable")
    dsql = Check("fail", "DSQL", error.what, error.action, kind=error.kind)
    checks = [check for check in init_checks() if check.label != "DSQL"] + [dsql]
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit(checks, changes=[]))
    assert report.exit_code == 3 and report.data["could_not_check"] == ["DSQL"]
    text = render_text(report)
    assert text.splitlines()[:3] == [
        "check: run would start;",
        "DSQL could not be checked (run does not need it to start)",
        "  ! DSQL  cannot connect to Aurora DSQL abc.dsql.us-east-1.on.aws as admin"]
    assert "next: run is running; to see how it is doing:\n    dfr status" in text
    screens_run(report)


def test_frozen_exits_4_without_init(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = mysql()
    frozen = lease.LeaseState(None, None, None, None, None, 60, 0, NOW, "ops", "DSQL incident")
    patch_plan(monkeypatch, started(cfg, lease=frozen))
    fake = FakeInit()
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    assert report.exit_code == 4 and fake.calls == [] and report.data["frozen"] is True
    assert render_text(report).startswith("check: run would not start: replication is frozen by rollback\n")
    screens_run(report)


def test_the_target_out_of_reach_could_not_check(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    error = TargetUnavailable(f"cannot connect to the target {HOST}:3306/app as dfr_run", why="timeout")
    fake = FakeInit()
    report = full(monkeypatch, mysql(), CheckServices(error=error, tmp_path=tmp_path), fake)
    assert report.exit_code == 3 and fake.calls == [] and report.data["could_not_check"] == ["target"]
    assert render_text(report).splitlines()[0] == "check: run cannot tell: the target does not answer"   # X3
    assert set(check_cmd.DATA_KEYS) <= set(report.data)


def test_secrets_manager_out_of_reach_names_it_not_the_target(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """The target's secret could not be read for now (TargetUnavailable.origin): check names
    Secrets Manager and its network path, as status does, not the target's port (R3-1/R5-A)."""
    from botocore.exceptions import EndpointConnectionError

    from dsql_fallback_replicator.target.credentials import SecretPlace, secret_error

    error = secret_error(EndpointConnectionError(endpoint_url="https://secretsmanager.ap-northeast-2.amazonaws.com/"),
                         "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:app-AbC123", SecretPlace(clone=True))
    fake = FakeInit()
    report = full(monkeypatch, mysql(), CheckServices(error=error, tmp_path=tmp_path), fake)
    text = render_text(report)
    assert report.exit_code == 3 and report.data["could_not_check"] == ["target"]
    assert text.splitlines()[0] == "check: run cannot tell: Secrets Manager does not answer", text
    flat = " ".join(text.split())
    assert "network path to Secrets Manager" in flat and "security groups" not in flat, text
    assert rendered_problems(text, strict_width=True) == [], text


def test_kinesis_out_of_reach_could_not_check(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """The plan's item (could not check) replaces init's for the same stream."""
    cfg = mysql()
    patch_plan(monkeypatch, stored(cfg))
    error = aws_error(client_error("LimitExceededException"), "Kinesis stream x", kinesis=True)
    init_items = [check for check in init_checks() if check.label != "Kinesis stream"]
    init_items.append(Check("fail", "Kinesis stream", "cannot read Kinesis stream x", kind=error.kind))
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path, aws=Aws(error)), FakeInit(init_items))
    fails = [check for check in report.checks if check.state == "fail"]
    assert [check.code for check in fails] == ["kinesis_unreachable"] and report.exit_code == 3
    assert render_text(report).startswith("check: run cannot tell: cannot read Kinesis stream x")


def test_a_refused_run_account_leaves_the_judgement_to_init(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    error = ReplicatorError("cannot connect to the target as dfr_run", why="password authentication failed")
    account = Check("fail", "run account", "cannot connect to the target as dfr_run")
    fake = FakeInit([*init_checks(), account])
    report = full(monkeypatch, mysql(), CheckServices(error=error, tmp_path=tmp_path), fake)
    assert report.exit_code == 1 and fake.calls[0]["counts"] is True and report.data["plan"] is None
    assert report.data["prepared"] is None
    assert render_text(report).startswith("check: run would not start: 1 item blocks it\n  ✗ run account")


def test_the_plan_s_items_init_added_as_if_are_not_repeated(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """init's check phase ends with the plan as if it had passed (FE1); dfr check shows the plan on
    the stored state instead, each item once."""
    from dsql_fallback_replicator import startup

    cfg = mysql()
    patch_plan(monkeypatch, started(cfg))
    as_if = startup.startup_plan(cfg, CheckServices(tmp_path=tmp_path), Db(), now=NOW,  # type: ignore[arg-type]
                                 check_sentinel=False)
    fake = FakeInit([*init_checks(), *plan_checks(as_if, skip_codes=init_cmd.PLAN_SKIP)], changes=[])
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    labels = [check.label for check in report.checks]
    # F17: the plan's passed start item is "dfr start would start run" itself, once.
    assert labels.count("dead letters") == 1 and labels.count("start") == 1
    assert [check.detail for check in report.checks].count(init_cmd.START_WOULD) == 1


def test_a_config_change_after_the_start_is_a_look_and_counts_again(monkeypatch: pytest.MonkeyPatch,
                                                                     tmp_path: Any) -> None:
    checked = mysql()
    cfg = mysql(mapping={"exclude_tables": ["app.audit"]})
    patch_plan(monkeypatch, started(checked))
    fake = FakeInit(changes=[{"where": HOST, "what": "record the tables excluded at init: app.audit"}])
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    assert report.exit_code == 0 and fake.calls[0]["counts"] is True
    looks = [check for check in report.checks if check.state == "warn"]
    assert [check.code for check in looks] == ["config_not_checked"] and [c.text for c in looks[0].commands] == [
        "dfr start"]
    assert report.verdict_line == "check: run would start; init's checks pass; 1 item needs a look"
    assert report.data["needs_init"] is True and report.data["migration_needed"] is False
    assert "init would change:" in render_text(report)
    screens_run(report)


def test_triggers_on_a_prepared_target_block(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """Created again after init: run refuses them (the plan's item); init's list names them."""
    from dsql_fallback_replicator.apply import replication
    from dsql_fallback_replicator.target import triggers

    cfg = mysql()
    patch_plan(monkeypatch, stored(cfg))
    guard = triggers.TriggerGuardError("1 trigger exists on replicated tables: app.trg_audit")      # its own text
    monkeypatch.setattr(replication, "catalog_state", lambda cfg, db, **kwargs: (None, [guard]))
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit(changes=[CHANGES[3]]))
    assert [check.code for check in report.checks if check.state == "fail"] == ["triggers"]
    assert report.exit_code == 1 and report.data["prepared"] is True
    screens_run(report)


# --------------------------------------------------------------------------- the drop marker (S12)


def test_a_drop_that_stands_names_the_rebuild(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = mysql()
    drop_marker(tmp_path, cfg, at=NOW - timedelta(hours=1), frozen=False)
    patch_plan(monkeypatch, stored(cfg), schema_error=missing_meta())
    fake = FakeInit()
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    assert report.exit_code == 1 and fake.calls == []
    assert render_text(report) == """\
check: run would not start: the replication state of this target was dropped
at 08:00 UTC (ops, dfr admin state drop)
  ✗ prepared  a start does not prepare a target again after a drop
              [state_dropped]
              → rebuild it from DSQL
                (runbook, Returning to DSQL after a rollback):
  -- copy from here: 2 lines -----------------------------------------------
    dfr config set baseline.mode=snapshot baseline.start=at-timestamp \\
      baseline.cutover_at=2026-12-02T08:00:00Z
  -- to here ---------------------------------------------------------------
              then: [host] check and prepare the target:
    dfr init
              then: [host] start replication:
    dfr start
              then: [host] load every table from DSQL:
    dfr admin resync --all
              then: [host] compare with DSQL:
    dfr verify"""
    assert report.data["dropped"] == {"dropped_at": "2026-12-02T08:00:00Z", "by": "ops", "frozen": False}
    screens_run(report)


def test_an_init_after_the_drop_ends_it(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = mysql()
    drop_marker(tmp_path, cfg, at=PASSED - timedelta(hours=1), frozen=False)
    patch_plan(monkeypatch, stored(cfg))
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit(changes=[]))
    assert report.exit_code == 0 and report.data["dropped"] is None


# --------------------------------------------------------------------------- --for-start (§5.6) and --json


def test_for_start_carries_the_data_keys_and_counts_no_rows(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = mysql()
    patch_plan(monkeypatch, stored(cfg, init=None))
    options = init_cmd.InitOptions(accept_baseline_mismatch=True)
    fake = FakeInit()
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake, for_start=True, again="start",
                  options=options, verbose=True)
    [call] = fake.calls
    assert call["counts"] is False and call["phase"] == "check"
    assert call["options"].accept_baseline_mismatch            # the accept flags reach init (S41)
    document = render_json(report)
    data = document["data"]
    assert set(check_cmd.DATA_KEYS) <= set(data)
    assert data["digest"] == DIGEST and data["would_change"] == CHANGES
    assert data["prepared"] is False and data["needs_init"] and data["first_init"] and not data["started"]
    assert data["frozen"] is False and data["dropped"] is None and data["migration_needed"] is True
    assert data["plan"]["started"] is False and data["counted"] is False
    assert [item["code"] for item in document["items"] if item["mark"] == "fail"] == ["not_prepared"]
    assert "row counts: init compares them once, after the question" in render_text(report, verbose=True)
    assert from_json(json.loads(json.dumps(document, default=str))).exit_code == 1


def test_run_full_check_prints_the_screen_or_the_document(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = mysql()
    patch_plan(monkeypatch, stored(cfg), schema_error=missing_meta())
    monkeypatch.setattr(init_cmd, "init_report", FakeInit())
    out = io.StringIO()
    assert check_cmd.run_full_check(cfg, CheckServices(tmp_path=tmp_path), config_label=SERVICE, out=out) == 1
    assert out.getvalue().startswith("check: run would not start yet: the target is not prepared\n")
    out = io.StringIO()
    assert check_cmd.run_full_check(cfg, CheckServices(tmp_path=tmp_path), config_label=SERVICE, out=out,
                                    as_json=True) == 1
    document = json.loads(out.getvalue())
    assert document["command"] == "check" and document["exit_code"] == 1
    # The section in the document has every change and every name (--json is verbose).
    [section] = document["sections"]
    assert section["title"] == "init would change:" and "    record that init passed" in section["lines"]


def test_the_remedies_name_dfr_start_for_start_s_child(monkeypatch: pytest.MonkeyPatch) -> None:
    """--again start reaches init's options when they carry the command their remedies name."""
    from dataclasses import dataclass

    @dataclass(frozen=True)
    class Options:
        again: str = "init"

    assert check_cmd._with_again(Options(), "start") == Options("start")
    assert check_cmd._with_again(Options(), "init") == Options()
    given = init_cmd.InitOptions()
    result = check_cmd._with_again(given, "start")
    assert getattr(result, "again", "start") == "start" and (result == given or hasattr(given, "again"))


def test_again_reaches_an_init_report_that_takes_it(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """When init's report takes ``again`` itself (as ``run_init`` does), start's child passes it;
    an init report without the argument is called without it."""
    cfg = mysql()
    patch_plan(monkeypatch, stored(cfg, init=None))
    seen: list[Optional[str]] = []

    def taking(cfg: ReplicatorConfig, services: Services, *, config_label: str, options: Any = None,
               progress: Any = None, phase: str = "all", counts: bool = True, again: str = "init") -> Report:
        seen.append(again)
        return FakeInit()(cfg, services, config_label=config_label)

    def plain(cfg: ReplicatorConfig, services: Services, *, config_label: str, options: Any = None,
              progress: Any = None, phase: str = "all", counts: bool = True) -> Report:
        seen.append(None)
        return FakeInit()(cfg, services, config_label=config_label)

    for report, again in ((taking, "start"), (taking, "init"), (plain, "start")):
        monkeypatch.setattr(init_cmd, "init_report", report)
        assert check_cmd.full_check_report(cfg, CheckServices(tmp_path=tmp_path), config_label=SERVICE, now=NOW,
                                           for_start=True, again=again).exit_code == 1
    assert seen == ["start", "init", None]


def test_init_s_target_unopened_says_its_checks_did_not_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """F7 (the 2026-12-07 output review): the run account's secret cannot be read, so neither the
    plan nor init's target checks ran: the More line says so, and with the note it counts (NS12)
    and 12 checks passed it stays within 76 columns."""
    cfg = mysql()
    error = ReplicatorError(f"cannot read secret {SECRET_ARN}", why="AccessDeniedException")
    target = Check("fail", "target", f"cannot read secret {SECRET_ARN}", "check that the instance profile "
                   "allows secretsmanager:GetSecretValue", (), "target_secret")
    notices = Check("info", "notices", "no SNS topic: nobody is told when the verdict changes",
                    "to be told, set one, then run the preparation again (runbook, Infrastructure)",
                    (dfr("config", "set", "observability.sns_topic_arn=<sns-topic-arn>"),))
    passed = [Check("ok", f"check {n}", "fine") for n in range(12)]
    fake = FakeInit([*passed, target, notices], changes=[], more_note=init_cmd.NOT_RUN)
    report = full(monkeypatch, cfg, CheckServices(error=error, tmp_path=tmp_path), fake)
    assert report.exit_code == 1
    text = render_text(report)
    assert text.splitlines()[-1] == "More: dfr check --verbose (1 note, 12 checks passed; target checks not run)"
    assert len(text.splitlines()[-1]) <= 76 and rendered_problems(text, strict_width=True) == []


def test_not_prepared_with_dsql_out_of_reach_is_a_no(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """Exit 3 is for "only DSQL could not be checked": a target init has not prepared is a no (1),
    with both items; next: the other item, then the start (F4)."""
    cfg = mysql()
    patch_plan(monkeypatch, stored(cfg, init=None))
    dsql = Check("fail", "DSQL", "cannot connect to Aurora DSQL abc.dsql.us-east-1.on.aws as admin",
                 "check network access to the DSQL endpoint", kind="unavailable")
    checks = [check for check in init_checks() if check.label != "DSQL"] + [dsql]
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit(checks))
    assert report.exit_code == 1 and [c.text for c in report.next] == ["dfr start"]
    assert report.next_note == ("fix the other item above; starting replication then prepares the target, after "
                                "showing what it changes")
    assert [check.code or check.label for check in report.checks if check.state == "fail"] == ["not_prepared", "DSQL"]
    assert report.data["could_not_check"] == [] and report.data["needs_init"] is True
    # (rendered_problems would read the section's heading below DSQL's note as the note going on)
    for verbose in (False, True):
        lines = render_text(report, verbose=verbose).splitlines()
        assert [line for line in lines if len(line) > 76 and " " in line.strip()] == []   # S27: one word may
    assert problems([c for check in report.checks for c in check.commands]) == []


def test_a_sentinel_names_dfr_start(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """S30: the crash-loop stop's remedy is dfr start (it clears it after showing why); a no, exit 1."""
    cfg = mysql()
    services = CheckServices(tmp_path=tmp_path)
    sentinel = services.sentinel(cfg)
    sentinel.sentinel_path.parent.mkdir(parents=True, exist_ok=True)
    sentinel.sentinel_path.write_text("5 consecutive fatal exits, the last at 2026-12-01 10:00:00 UTC: X: y\n")
    patch_plan(monkeypatch, stored(cfg))
    report = full(monkeypatch, cfg, services, FakeInit(changes=[]))
    [fail] = [check for check in report.checks if check.state == "fail"]
    assert report.exit_code == 1 and fail.code == "sentinel"
    assert [c.text for c in fail.commands][-1] == "dfr start"
    screens_run(report)


# --------------------------------------------------------------------------- the would-change section


def test_the_would_change_lines() -> None:
    names = [f"app.t{n}.trg" for n in range(8)]
    changes = [{"where": "DSQL", "what": "create the canary table dfr.dfr_canary"},
               {"where": HOST, "what": "save and drop 8 MySQL triggers (a rollback creates them again)",
                "names": names},
               {"where": HOST, "what": "cache the catalogs", "verbose": True}]
    lines = check_cmd.would_change_lines(changes)
    assert lines == ["  in DSQL", "    create the canary table dfr.dfr_canary", f"  on {HOST}",
                     "    save and drop 8 MySQL triggers (a rollback creates them again):",
                     "      app.t0.trg, app.t1.trg, app.t2.trg, app.t3.trg, app.t4.trg and 3 more",
                     "      (--verbose lists them)"]
    verbose = check_cmd.would_change_lines(changes, verbose=True)
    assert "      app.t5.trg, app.t6.trg, app.t7.trg" in verbose and verbose[-1] == "    cache the catalogs"
    assert all(len(line) <= 76 for line in lines + verbose)


def test_a_change_as_init_s_dataclass_reads_the_same() -> None:
    from dataclasses import dataclass

    @dataclass(frozen=True)
    class Change:
        where: str
        what: str
        names: tuple[str, ...] = ()
        verbose: bool = False

    assert check_cmd.change_dict(Change("DSQL", "x", ("a",))) == {"where": "DSQL", "what": "x", "names": ["a"],
                                                                  "verbose": False}
    assert check_cmd.change_dict({"where": "DSQL", "what": "x"}) == {"where": "DSQL", "what": "x", "names": [],
                                                                     "verbose": False}


def test_the_target_lost_during_init_s_checks_could_not_check(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = mysql()
    patch_plan(monkeypatch, stored(cfg, init=None))

    def lost(*args: Any, **kwargs: Any) -> Report:
        raise TargetUnavailable(f"cannot connect to the target {HOST}:3306/app as admin", why="timeout")

    monkeypatch.setattr(init_cmd, "init_report", lost)
    report = check_cmd.full_check_report(cfg, CheckServices(tmp_path=tmp_path), config_label=SERVICE, now=NOW)
    assert report.exit_code == 3 and report.data["could_not_check"] == ["target"]
    assert set(check_cmd.DATA_KEYS) <= set(report.data)
