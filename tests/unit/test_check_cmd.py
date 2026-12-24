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
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity, host_state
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

# The stream init read (its describe answer): the first start's deadline (G06-check-before-init).
KINESIS = SimpleNamespace(created_at=datetime(2026, 11, 20, tzinfo=timezone.utc), retention_hours=168)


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
        assert not admin, "the plan connects as the replicator's account; init's check phase is the fake"
        if self.error is not None:
            raise self.error
        db = Db()
        self.opened.append(db)
        return db


def init_checks() -> list[Check]:
    """What init's check phase reports on a host where every check passes."""
    return [Check("ok", "configuration", "loaded"), Check("ok", "Kinesis stream", "ACTIVE"),
            Check("ok", "CDC stream", "str-abc123 ACTIVE"), Check("ok", "DSQL", "connected as admin to abc.dsql"),
            Check("ok", "target", f"connected as dfr_admin (writer) to {HOST}")]


class FakeInit:
    """``init_cmd.init_report``: the report given, and every call's keyword arguments."""

    def __init__(self, checks: Optional[list[Check]] = None, *, changes: Any = None, digest: Optional[str] = DIGEST,
                 data: Optional[dict[str, Any]] = None, facts: Optional[list[Fact]] = None,
                 more_note: Optional[str] = None, kinesis: Any = None) -> None:
        self.checks = init_checks() if checks is None else checks
        self.data = {"first": True, "started": False, "frozen": False, "baseline": {},
                     "would_change": CHANGES if changes is None else changes, "digest": digest, **(data or {})}
        self.facts = facts or []
        self.more_note = more_note
        self.kinesis = kinesis              # the stream init read (``seen``: the first start's deadline)
        self.calls: list[dict[str, Any]] = []

    def __call__(self, cfg: ReplicatorConfig, services: Services, **kwargs: Any) -> Report:
        self.calls.append(kwargs)
        if self.kinesis is not None and "seen" in kwargs:
            kwargs["seen"]["kinesis"] = self.kinesis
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


def screen(report: Report, **options: Any) -> str:
    """dfr check's default screen (``check_cmd.text_reports``: the 2026-12-18 redesign, G06)."""
    return render_text(check_cmd.text_reports(report)[0], **options)


def record(report: Report, **options: Any) -> str:
    """What dfr check --verbose prints and its activity record keeps (canonical 3)."""
    return render_text(check_cmd.text_reports(report)[1], verbose=True, **options)


def screens_run(report: Report) -> None:
    """Every screen of the report: its commands run as printed, every line within 76 columns."""
    for text in (screen(report), record(report)):
        assert rendered_problems(text, strict_width=True) == [], text
    assert problems([*report.next, *(c for check in report.checks for c in check.commands)]) == []


# --------------------------------------------------------------------------- §2.9's screens


def test_not_prepared_is_one_item_with_dfr_init_and_dfr_start_next(monkeypatch: pytest.MonkeyPatch,
                                                                   tmp_path: Any) -> None:
    """G06-check-before-init: a planned step blocks nothing: line 1 is not yet, no row, and next:
    is bare dfr's label, the deadline closing it. --json keeps the fail item, its code and the
    verdict; the record and --verbose show the item as a · row and what the start would change."""
    cfg = mysql(target={"clone_of": "app"})
    patch_plan(monkeypatch, stored(cfg), schema_error=missing_meta())
    migration = Check("fail", "migration", "not confirmed complete", "confirm it", code="migration_not_confirmed")
    fake = FakeInit([*init_checks(), migration], kinesis=KINESIS)
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    assert report.exit_code == 1
    assert screen(report) == ("not yet: replication has not started\n"
                              "\n"
                              "next: [host] start replication before 2026-12-09 07:54 UTC:\n"
                              "    dfr start")
    # The document's verdict is today's, painted as a plan (re-test Q-44); the ✗ and exit 1 stay.
    assert report.verdict_line == "check: replication would not start yet: the target is not prepared"
    assert lead_span(report.verdict_line) == (7, len("check: replication would not start yet"), "planned")
    [item] = [check for check in report.checks if check.state == "fail"]
    assert item.code == "not_prepared" and "dfr init alone prepares it" in item.detail
    # init's check phase, with the row counts (not prepared), and nothing asked: the start asks.
    [call] = fake.calls
    assert call["phase"] == "check" and call["counts"] is True
    assert report.data["migration_needed"] is True and report.data["needs_init"] is True
    assert [item["code"] for item in report.data["not_prepared"]] == ["state_store"]
    kept = record(report)
    assert "  · prepared        not yet: _dfr_meta does not exist on the clone\n" in kept
    assert ("would prepare the clone app-fallback for replication (one way):\n"
            "  new table        dfr.dfr_canary in DSQL\n"
            "  new database     _dfr_meta on the clone (schema version 9)\n") in kept
    assert "  records          that init passed, in _dfr_meta\n" in kept
    assert "More:" not in kept and "init would change:" not in kept
    screens_run(report)
    # Without the stream's answer (or a cutover_at), the label has no deadline.
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit())
    assert screen(report).splitlines()[2] == "next: [host] start replication:"


@pytest.mark.parametrize("target, label", [
    ({}, "once the migration's replication has stopped"),
    ({"existing": "orders-db", "host": "orders-db.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"},
     "once nothing replicates from orders-db into DSQL"),
])
def test_not_prepared_without_a_clone_keeps_its_when(monkeypatch: pytest.MonkeyPatch, tmp_path: Any,
                                                     target: dict[str, str], label: str) -> None:
    """G06-check-before-init: next: by the target's kind: a target of your own waits for the
    migration's replication, target.existing for its own condition; a clone's has the deadline."""
    cfg = mysql(target=target)
    patch_plan(monkeypatch, stored(cfg), schema_error=missing_meta())
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit(kinesis=KINESIS))
    assert screen(report) == f"not yet: replication has not started\n\nnext: [host] {label}:\n    dfr start"
    name = "the database orders-db" if target else "the target app-fallback"
    assert f"would prepare {name} for replication (one way):\n" in record(report)
    screens_run(report)


@pytest.mark.parametrize("was_started", [True, False])
def test_an_older_schema_s_next_step_says_its_migration_is_one_way(monkeypatch: pytest.MonkeyPatch, tmp_path: Any,
                                                                   was_started: bool) -> None:
    """Batch C's review, C-1, and G06: after an upgrade _dfr_meta needs a one-way update. check's
    line 1 says so; its step is host_state's (``OLDER_ACTION``: start replication), and that the
    update is one way is said where the decision is made: dfr start's preview and question
    (G06-start-later-one-way-preview, test_start_flow's
    test_a_migration_of_dfr_meta_is_one_way_in_init_s_list_and_in_the_question)."""
    cfg = mysql()
    older = schema.StateStoreVersionError("_dfr_meta is at schema version 1; this replicator needs 2")
    patch_plan(monkeypatch, stored(cfg), schema_error=older)
    fake = FakeInit(data={"first": False, "started": was_started})
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    assert report.exit_code == 1 and [c.text for c in report.next] == ["dfr start"]
    assert screen(report) == ("not yet: _dfr_meta needs a one-way update\n"
                              "\n"
                              "next: [host] update it and start replication:\n"
                              "    dfr start")
    assert "  · prepared        not yet: _dfr_meta is at schema version 1; this\n" in record(report)
    # The document's note: the timing first when replication never started, then the step.
    when = "" if was_started else "on the cut over day, once the migration's replication has stopped, "
    assert host_state.OLDER_ACTION == "start replication"
    assert report.next_note == f"{when}{host_state.OLDER_ACTION}"
    screens_run(report)
    # With another item to fix first: a dry run; the start then migrates it, one way.
    other = Check("fail", "target", "the run account cannot connect", "fix it", code="run_account")
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit([*init_checks(), other]))
    text = screen(report)
    assert text.splitlines()[:2] == ["dry run: a start now would be refused (the run account cannot connect)",
                                     "  ✗ target: the run account cannot connect"]
    assert report.next_note == ("fix the other item above; starting replication then migrates _dfr_meta, one way, "
                                "after showing what it changes")
    assert "not yet" not in text.splitlines()[0]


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
    says what check says (not yet, no row: G06-start-before-clone), and connects to nothing (a
    terminal's check phase too), exit 1. It reads the Kinesis stream once, as dfr does, to see that
    the AWS preparation is done (NS1)."""
    cfg = mysql(target={"clone_of": "app"})
    label = str(tmp_path / "config.yaml")
    (tmp_path / "config.yaml").write_text("# the configuration's file: the drop-ins are beside it\n")
    services = CheckServices(error=AssertionError("no connection before the clone exists"), tmp_path=tmp_path)
    out = io.StringIO()
    assert init_cmd.run_init(cfg, services, config_label=label, out=out) == 1
    assert services.aws.calls == 1 and services.opened == []  # type: ignore[attr-defined]
    text = out.getvalue().split("\n", 2)[2]
    assert text.startswith("not yet: no clone until the cut over day\n\nnext: [admin shell] ")
    assert text.endswith("    cd ~/dfr-setup && ./dfr-run clone-config\n")
    assert "✗" not in text and "More:" not in text
    check = init_cmd.init_report(cfg, services, config_label=label, phase="check")
    assert check.verdict == "init would not run yet: no clone yet" and check.data["blocked"] is True
    assert check.command == "init" and check.exit_code == 1
    # A terminal's init: its check phase blocks, and it says what it would have run.
    from dsql_fallback_replicator.cli.prompt import Gate

    out = io.StringIO()
    assert init_cmd.run_init(cfg, services, config_label=label, out=out, gate=Gate("ask")) == 1
    assert "\nnot yet: no clone until the cut over day\n" in out.getvalue()


def test_no_clone_yet_waits_and_connects_to_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """host_state.no_clone's item (S15) and G06-start-before-clone's words: not yet, no row, and
    next: the clone's script of this configuration, the precondition first, no citation."""
    cfg = mysql(target={"clone_of": "app"})
    path = tmp_path / "config.yaml"
    path.write_text("# the configuration's file: the drop-ins are beside it\n")
    services = CheckServices(error=AssertionError("no connection before the clone exists"), tmp_path=tmp_path)
    fake = FakeInit()
    report = full(monkeypatch, cfg, services, fake, config_label=str(path))
    assert report.exit_code == 1 and fake.calls == [] and services.opened == []
    assert services.aws.calls == 1  # type: ignore[attr-defined]
    assert screen(report, title=False) == (
        "not yet: no clone until the cut over day\n"
        "\n"
        "next: [admin shell] once the migration's replication has stopped:\n"
        "    cd ~/dfr-setup && ./dfr-run clone-config")
    assert "[no_clone]" in record(report, title=False)
    # --json keeps the verdict and the item with host_state's note and command.
    assert report.verdict_line == "check: replication would not start yet: no clone yet"
    [item] = [c for c in report.checks if c.code == "no_clone"]
    assert item.action == host_state.NO_CLONE_ACTION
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
    """G06-start-prepared-first-start's check: prepared, never started: not yet, and next: the
    plan's deadline (5m before cutover_at, retention.START_MARGIN)."""
    cfg = mysql()
    patch_plan(monkeypatch, stored(cfg))
    fake = FakeInit(changes=[])
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    [call] = fake.calls
    assert call["phase"] == "check" and call["counts"] is False
    assert report.exit_code == 0 and report.data["prepared"] is True and report.data["needs_init"] is False
    assert report.verdict_line == "check: replication would start; init's checks pass"
    assert screen(report) == ("not yet: replication has not started\n"
                              "\n"
                              "next: [host] start replication before 2026-12-09 07:54 UTC:\n"
                              "    dfr start")
    verbose = record(report)
    assert "row counts not compared again" in verbose and "dfr start would start replication" in verbose
    assert "would prepare" not in verbose and "More:" not in verbose
    screens_run(report)


def test_running_with_dsql_out_of_reach_exits_3_with_a_look(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """G06-check-after-start's safety: DSQL out of reach is cannot tell (exit 3), its ! row stays,
    and next: is the plan's (replication does not need DSQL to go on)."""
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
    # The document's and the record's verdict: replication goes on without DSQL (D28), in init's
    # words for it (V2-01).
    assert report.verdict_line.startswith("check: replication would start; DSQL could not be checked (replication "
                                          "does not need it)")
    assert screen(report) == ("cannot tell: DSQL does not answer\n"
                              "  ! DSQL: cannot connect to Aurora DSQL abc.dsql.us-east-1.on.aws as admin\n"
                              "\n"
                              "next: [host] see how it is doing:\n"
                              "    dfr status")
    assert "dsql:DbConnectAdmin permission" in record(report)
    screens_run(report)


def test_frozen_exits_4_without_init(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    cfg = mysql()
    frozen = lease.LeaseState(None, None, None, None, None, 60, 0, NOW, "ops", "DSQL incident")
    patch_plan(monkeypatch, started(cfg, lease=frozen))
    fake = FakeInit()
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    assert report.exit_code == 4 and fake.calls == [] and report.data["frozen"] is True
    assert report.verdict_line == "check: replication would not start: it is frozen by rollback"
    assert screen(report).startswith("dry run: a start now would be refused (replication is frozen by rollback)\n"
                                     "  ✗ replication: frozen at ")
    screens_run(report)


def test_the_target_out_of_reach_could_not_check(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    error = TargetUnavailable(f"cannot connect to the target {HOST}:3306/app as dfr_run", why="timeout")
    fake = FakeInit()
    report = full(monkeypatch, mysql(), CheckServices(error=error, tmp_path=tmp_path), fake)
    assert report.exit_code == 3 and fake.calls == [] and report.data["could_not_check"] == ["target"]
    assert report.verdict_line == "check: cannot tell: the target does not answer"   # X3
    assert screen(report).splitlines()[0] == "cannot tell: the target does not answer (timeout)"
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
    text = screen(report)
    assert report.exit_code == 3 and report.data["could_not_check"] == ["target"]
    assert text.splitlines()[0].startswith("cannot tell: Secrets Manager does not answer"), text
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
    assert report.verdict_line.startswith("check: cannot tell: cannot read Kinesis stream x")
    assert screen(report).startswith("cannot tell: the Kinesis stream does not answer")


def test_a_refused_run_account_leaves_the_judgement_to_init(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    error = ReplicatorError("cannot connect to the target as dfr_run", why="password authentication failed")
    account = Check("fail", "account", "cannot connect to the target as dfr_run")
    fake = FakeInit([*init_checks(), account])
    report = full(monkeypatch, mysql(), CheckServices(error=error, tmp_path=tmp_path), fake)
    assert report.exit_code == 1 and fake.calls[0]["counts"] is True and report.data["plan"] is None
    assert report.data["prepared"] is None
    assert screen(report).startswith("dry run: a start now would be refused\n"
                                     "  ✗ account: cannot connect to the target as dfr_run\n")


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
    # F17: the plan's passed start item is "dfr start would start replication" itself, once.
    assert labels.count("dead letters") == 1 and labels.count("start") == 1
    assert [check.detail for check in report.checks].count(init_cmd.START_WOULD) == 1


def test_a_config_change_after_the_start_is_a_look_and_counts_again(monkeypatch: pytest.MonkeyPatch,
                                                                     tmp_path: Any) -> None:
    """Stopped after a start, with a changed configuration: a look, exit 0; the start applies it.
    What init would record is the document's (only init's records: no preview in the text)."""
    checked = mysql()
    cfg = mysql(mapping={"exclude_tables": ["app.audit"]})
    patch_plan(monkeypatch, started(checked))
    fake = FakeInit(changes=[{"where": HOST, "what": "record the tables excluded at init: app.audit"}])
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    assert report.exit_code == 0 and fake.calls[0]["counts"] is True
    looks = [check for check in report.checks if check.state == "warn"]
    assert [check.code for check in looks] == ["config_not_checked"] and [c.text for c in looks[0].commands] == [
        "dfr start"]
    assert report.verdict_line == "check: replication would start; init's checks pass; 1 item needs a look"
    assert report.data["needs_init"] is True and report.data["migration_needed"] is False
    assert screen(report) == ("stopped: replication is off; 1 check needs a look\n"
                              "  ! configuration: changed since init passed at\n"
                              "    2026-12-02 07:00 UTC (mapping)\n"
                              "\n"
                              "next: [host] start replication:\n"
                              "    dfr start")
    assert "init would change:" not in record(report)
    assert [title for title, _ in report.sections] == ["init would change:"]          # --json keeps it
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
    assert screen(report) == """\
dry run: a start now would be refused (its replication state was dropped)
  ✗ prepared: a start does not prepare a target again after a drop

next: [host] rebuild it from DSQL:
  -- copy from here: 2 lines -----------------------------------------------
    dfr config set baseline.mode=snapshot baseline.start=at-timestamp \\
      baseline.cutover_at=2026-12-02T08:00:00Z
  -- to here ---------------------------------------------------------------"""
    # The rest of the rebuild is the record's (and --json's), each step in its order.
    kept = record(report)
    assert kept.index("    dfr init\n") < kept.index("    dfr start\n") < kept.index("    dfr admin resync --all\n")
    assert report.verdict_line.startswith("check: replication would not start: its state on this target was "
                                          "dropped at")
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
    assert "row counts: init compares them once, after the question" in record(report)
    assert from_json(json.loads(json.dumps(document, default=str))).exit_code == 1


def test_run_full_check_prints_the_screen_or_the_document(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """The screen, its record (canonical 3: check keeps its full rendering), or the document."""
    cfg = mysql()
    patch_plan(monkeypatch, stored(cfg), schema_error=missing_meta())
    monkeypatch.setattr(init_cmd, "init_report", FakeInit())
    monkeypatch.setattr(activity, "_kept", [])
    out = io.StringIO()
    assert check_cmd.run_full_check(cfg, CheckServices(tmp_path=tmp_path), config_label=SERVICE, out=out) == 1
    assert out.getvalue() == ("not yet: replication has not started\n"
                              "\n"
                              "next: [host] once the migration's replication has stopped:\n"
                              "    dfr start\n")
    kept = activity.kept_text()
    assert kept.startswith("not yet: replication has not started\n\nchecks:\n")
    assert "would prepare the target app-fallback for replication (one way):\n" in kept
    out = io.StringIO()
    assert check_cmd.run_full_check(cfg, CheckServices(tmp_path=tmp_path), config_label=SERVICE, out=out,
                                    as_json=True) == 1
    document = json.loads(out.getvalue())
    assert document["command"] == "check" and document["exit_code"] == 1
    # The section in the document has every change and every name (--json is verbose), as before.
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
    """F7: the run account's secret cannot be read, so neither the plan nor init's target checks
    ran: a dry run with its ✗ row; no More line, every line within 76 columns."""
    cfg = mysql()
    error = ReplicatorError(f"cannot read secret {SECRET_ARN}", why="AccessDeniedException")
    target = Check("fail", "target", f"cannot read secret {SECRET_ARN}", "check that the instance profile "
                   "allows secretsmanager:GetSecretValue", (), "target_secret")
    notices = Check("info", "notices", "no SNS topic: nobody is told when the verdict changes",
                    "to be told, set one, then run the preparation again",
                    (dfr("config", "set", "observability.sns_topic_arn=<sns-topic-arn>"),))
    passed = [Check("ok", f"check {n}", "fine") for n in range(12)]
    fake = FakeInit([*passed, target, notices], changes=[], more_note=init_cmd.NOT_RUN)
    report = full(monkeypatch, cfg, CheckServices(error=error, tmp_path=tmp_path), fake)
    assert report.exit_code == 1
    text = screen(report)
    assert text.splitlines()[:2] == ["dry run: a start now would be refused", "  ✗ target: cannot read secret"]
    assert "More:" not in text and "notices" not in text
    assert rendered_problems(text, strict_width=True) == []
    assert rendered_problems(record(report), strict_width=True) == []


def test_not_prepared_with_dsql_out_of_reach_is_a_no(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """Exit 3 is for "only DSQL could not be checked": a target init has not prepared is a no (1),
    a dry run whose fact is the other item's; next: the other item, then the start (F4)."""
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
    text = screen(report)
    assert text.splitlines()[:2] == [
        "dry run: a start now would be refused",
        "  ✗ DSQL: cannot connect to Aurora DSQL abc.dsql.us-east-1.on.aws as admin"]
    assert "prepared" not in text and "init has not passed" not in text
    screens_run(report)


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


def test_running_with_a_changed_configuration_says_restart_to_apply_it(monkeypatch: pytest.MonkeyPatch,
                                                                       tmp_path: Any) -> None:
    """G06-check-config-changed: replication runs, but not with the changed configuration: G02's
    line 1 and next:, exit 0 (a look, not a failure)."""
    checked = mysql()
    cfg = mysql(mapping={"exclude_tables": ["app.audit"]})
    held = lease.LeaseState("dfr@i-0aaaaaaaaaaaaaaaa:4242:1800000000", None, None, None, 3.0, 60, 0, None, None, None)
    patch_plan(monkeypatch, started(checked, lease=held))
    fake = FakeInit(changes=[{"where": HOST, "what": "record the tables excluded at init: app.audit"}])
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), fake)
    assert report.exit_code == 0
    # Line 1 says it: no ! row that tells it again (the top rule; a row never wraps).
    assert screen(report) == ("running: replication is on, but not with the changed configuration\n"
                              "\n"
                              "next: [host] restart replication to apply it:\n"
                              "    dfr start")
    kept = record(report)
    # The record lists the look once, under checks:, never again above the heading.
    assert kept.count("[config_not_checked]") == 1, kept
    assert kept.index("checks:") < kept.index("changed since init passed")
    assert kept.count("changed since init passed") == 1, kept
    assert any(check.code == "config_not_checked" for check in report.checks)     # --json keeps it
    screens_run(report)


def test_running_with_every_check_passing(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """G06-check-after-start: running, every check passes; the notices are the record's."""
    cfg = mysql()
    held = lease.LeaseState("dfr@i-0aaaaaaaaaaaaaaaa:4242:1800000000", None, None, None, 3.0, 60, 0, None, None, None)
    patch_plan(monkeypatch, started(cfg, lease=held))
    notices = Check("info", "notices", "no SNS topic: nobody is told when the verdict changes",
                    "to be told, set one, then run the preparation again",
                    (dfr("config", "set", "observability.sns_topic_arn=<sns-topic-arn>"),))
    report = full(monkeypatch, cfg, CheckServices(tmp_path=tmp_path), FakeInit([*init_checks(), notices], changes=[]))
    assert report.exit_code == 0
    assert screen(report) == ("running: replication is on, and every check passes\n"
                              "\n"
                              "next: [host] see how it is doing:\n"
                              "    dfr status")
    kept = record(report)
    assert "  · notices " in kept and "sns_topic_arn" in kept
    screens_run(report)
