# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Batch F, group G2-F: the guidance that prints ``./dfr-run access`` (NC-31, NC-32, NC-34, NC-59).

A database that exists now (``target.existing``) is reached once the access script has granted the
host's access. Until then opening it fails in one of four ways, each of which the access script
fixes: the host's own secret read refused (``credentials.DENIED_OURS``), an IAM login refused, a
database that does not answer (``connect.NO_ANSWER``), and dfr alone's target read that timed out.
``host_state.access_step`` turns them into the "not yet" ``[no_access]`` while the access record is
absent or says the host did not reach the database; status, check, ``run --check``, init and dfr
alone say it, after the AWS preparation (``before_access``) as they say the clone's. The words are
``host_state.NO_ACCESS_*`` (STYLE rule 1); the exit codes are no_clone's."""

from __future__ import annotations

import copy
import io
import json
import os
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest
import yaml
from botocore import exceptions as boto_errors

from dsql_fallback_replicator import activity, host_state
from dsql_fallback_replicator.cli import check_cmd, config_cmd, init_cmd, next_cmd, status_cmd
from dsql_fallback_replicator.config import load_config
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.target import connect, credentials
from dsql_fallback_replicator.target.credentials import CredentialResolver, SecretPlace, secret_error

from .conftest import _MINIMAL
from .runnable_checks import rendered_problems
from .test_next_step import World, _expect
from .test_no_clone import DENIED, Aws, Unopened

CLUSTER = "reporting-db.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run-AbC123"
RUN_ACCESS = "cd ~/dfr-setup && ./dfr-run access"


def _existing(tmp_path: Path, *, reached: Optional[bool] = None, **credentials_: Any) -> Path:
    """The service's configuration of a database that exists now; ``reached``: the access record
    (root's file: the ``root_is_me`` fixture) with that value."""
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(host=CLUSTER, existing="reporting-db",
                          credentials=credentials_ or {"secret_arn": SECRET})
    data["baseline"] = {"mode": "snapshot"}
    data["observability"] = {"activity_log": None}
    path = tmp_path / "etc" / "config.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    path.chmod(0o640)
    if reached is not None:
        directory = path.parent / "config.d"
        directory.mkdir(mode=0o750, exist_ok=True)
        drop_in = directory / "50-access.yaml"
        drop_in.write_text(f"target:\n  access:\n    database: reporting-db\n    reached: {str(reached).lower()}\n",
                           encoding="utf-8")
        drop_in.chmod(0o644)
    return path


@pytest.fixture
def root_is_me(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(host_state, "ROOT_UID", os.getuid())


@pytest.fixture
def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The service's configuration file, the host's place, no setup line in the activity log."""
    path = _existing(tmp_path)
    monkeypatch.setattr(host_state, "HOST_CONFIG", str(path))
    monkeypatch.setattr(status_cmd, "HOST_CONFIG", str(path))
    monkeypatch.setattr(next_cmd, "_place", lambda cfg: ("i-0abc1234def567890", "ap-northeast-2"))
    monkeypatch.setattr(activity, "current", activity.Settings(path=None))
    (tmp_path / "state").mkdir()
    return path


def _client_error(code: str) -> boto_errors.ClientError:
    message = ("User: arn:aws:sts::111122223333:assumed-role/dfr-host/i-0abc is not authorized to perform: "
               f"secretsmanager:GetSecretValue on resource: {SECRET} because no identity-based policy allows the "
               "secretsmanager:GetSecretValue action") if code == "AccessDeniedException" else "m"
    return boto_errors.ClientError({"Error": {"Code": code, "Message": message},
                                    "ResponseMetadata": {"HTTPStatusCode": 400}}, "GetSecretValue")


def _denied_ours() -> ReplicatorError:
    return secret_error(_client_error("AccessDeniedException"), SECRET, SecretPlace(existing=True))


def _no_answer() -> TargetUnavailable:
    err = TargetUnavailable(f"cannot connect to the target {CLUSTER}:3306 as dfr_run", why="timed out",
                            action=connect.no_answer_note(3306), code=connect.TARGET_UNREACHABLE)
    err.detail_kind = connect.NO_ANSWER
    return err


def _iam_refused() -> ReplicatorError:
    return ReplicatorError("the target refused the login of dfr_run (IAM token)", code=connect.TARGET_LOGIN)


FIRES = {
    "denied_ours": _denied_ours,
    "iam": _iam_refused,
    "no_answer": _no_answer,
    "timed_out": lambda: next_cmd._TimedOut(),
}
STANDS = {
    "kms": lambda: secret_error(_client_error("DecryptionFailure"), SECRET, SecretPlace(existing=True)),
    "not_found": lambda: secret_error(_client_error("ResourceNotFoundException"), SECRET, SecretPlace(existing=True)),
    "password": lambda: ReplicatorError("the target refused the login of dfr_run (user or password)",
                                        code=connect.TARGET_LOGIN),
    "failover": lambda: TargetUnavailable("the target answers as a read-only instance, not the writer",
                                          failover=True, code=connect.TARGET_UNREACHABLE),
    "busy": lambda: TargetUnavailable("cannot connect", action="the target answered but takes no connection now",
                                      code=connect.TARGET_UNREACHABLE),
    "other": lambda: ValueError("boom"),
}


# --------------------------------------------------------------------------- secret_error and the IAM remedy (NC-32)


def test_secret_error_sets_its_kind_on_every_error_and_names_the_access_script_in_existing_mode() -> None:
    denied = _denied_ours()
    assert denied.detail_kind == credentials.DENIED_OURS
    assert denied.action == credentials.ACCESS_GRANTS and [c.text for c in denied.commands] == [RUN_ACCESS]
    assert credentials.ACCESS_GRANTS == "run the access script again: it grants this permission"   # one next: line
    kms = STANDS["kms"]()
    assert kms.detail_kind == credentials.KMS_REFUSED
    assert isinstance(kms, ReplicatorError) and kms.action is not None
    assert kms.action.startswith(credentials.ACCESS_GRANTS) and [c.text for c in kms.commands] == [RUN_ACCESS]
    assert STANDS["not_found"]().detail_kind == credentials.NOT_FOUND
    throttled = secret_error(_client_error("ThrottlingException"), SECRET, SecretPlace(existing=True))
    assert throttled.detail_kind == credentials.OTHER
    # Without target.existing the texts are as before: no access script.
    before = secret_error(_client_error("AccessDeniedException"), SECRET, SecretPlace())
    assert before.detail_kind == credentials.DENIED_OURS and "access script" not in (before.action or "")
    assert not before.commands


def test_the_iam_refusal_says_the_access_script_writes_rds_db_connect(tmp_path: Path) -> None:
    path = _existing(tmp_path, iam_auth=True, username="dfr_run")
    cfg = load_config(path, environ={})
    note, commands = CredentialResolver(environ={}).auth_failure_remedy(cfg.target.credentials, "dfr_run")
    assert note == ("check that the database user is set up for IAM database authentication and that rds-db:connect "
                    "allows it (the access script writes it; a new token was made just now and still failed)")
    assert commands == ()


# --------------------------------------------------------------------------- access_step (NC-31)


@pytest.mark.parametrize("kind", sorted(FIRES))
def test_access_step_fires_for_each_failure_the_access_script_fixes(service: Path, kind: str) -> None:
    cfg = load_config(service, environ={})
    missing = host_state.access_step(cfg, FIRES[kind]())
    assert isinstance(missing, host_state.NoAccess)
    assert (missing.code, missing.reason, missing.state) == (
        "no_access", "no access to the target yet", "not yet: the host's access to the target is not done")
    assert missing.exit_code == 2 and missing.kind == "refused" and missing.counts_as_crash is False
    assert missing.item == ("not done yet: the access script grants the host's access to reporting-db; the target's "
                            "checks wait for it")
    assert missing.action == host_state.NO_ACCESS_ACTION == "grant the host access to the database"
    assert [c.text for c in missing.commands] == [RUN_ACCESS] and missing.commands[0].where == "admin shell"
    why = (missing.why or "").splitlines()
    assert why[0] == host_state.NO_ACCESS_WHY
    assert why[1] == "no access record of reporting-db on this host (50-access.yaml)"
    assert why[2].startswith("opening it said: ")
    assert missing.would_not("replication", "start") == (
        "replication would not start yet: no access to the target yet")
    assert missing.cannot_run("init") == "init cannot run yet: no access to the target yet"


@pytest.mark.parametrize("kind", sorted(FIRES))
def test_once_init_ran_on_the_database_the_failure_keeps_its_own_words(service: Path, tmp_path: Path,
                                                                       kind: str) -> None:
    """F-4: init ran with this configuration (its existing-init file), so the access was there: an
    outage or a time-out keeps its own error, code and exit, never "no access yet"."""
    from datetime import datetime, timezone

    cfg = load_config(service, environ={})
    state = tmp_path / "state"
    error = FIRES[kind]()
    assert isinstance(host_state.access_step(cfg, error, state_dir=state), host_state.NoAccess)
    host_state.write_existing_init(state, database="reporting-db", host=CLUSTER, port=3306,
                                   at=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc), config_path=service)
    assert host_state.access_step(cfg, error, state_dir=state) is None
    assert host_state.before_access(cfg, error, state_dir=state) is None          # no AWS read either
    if kind == "no_answer":
        assert error.code == connect.TARGET_UNREACHABLE and error.detail_kind == connect.NO_ANSWER


@pytest.mark.parametrize("kind", sorted(STANDS))
def test_any_other_failure_stands(service: Path, kind: str) -> None:
    cfg = load_config(service, environ={})
    assert host_state.access_step(cfg, STANDS[kind]()) is None


def test_access_step_holds_only_in_existing_mode(tmp_path: Path) -> None:
    data = copy.deepcopy(_MINIMAL)
    cfg = ReplicatorConfig.model_validate(data)
    for make in FIRES.values():
        assert host_state.access_step(cfg, make()) is None


def test_a_record_that_says_reached_lifts_the_gate_and_one_that_says_not_keeps_it(
        tmp_path: Path, root_is_me: None) -> None:
    reached = _existing(tmp_path / "reached", reached=True)
    cfg = load_config(reached, environ={})
    assert host_state.access_step(cfg, _denied_ours()) is None
    assert host_state.access_step(cfg, next_cmd._TimedOut()) is None
    not_reached = _existing(tmp_path / "not", reached=False)
    cfg = load_config(not_reached, environ={})
    missing = host_state.access_step(cfg, _no_answer())
    assert missing is not None
    assert (missing.why or "").splitlines()[1] == "the access record says the host did not reach reporting-db"
    # A rehearsal's file names its own script.
    assert [c.text for c in missing.commands] == [f"{RUN_ACCESS}-config"]


# --------------------------------------------------------------------------- before_access, and the screens


class Refused(Unopened):
    """Services whose target open fails with ``error``."""

    def __init__(self, tmp_path: Path, error: BaseException, aws: Any = None) -> None:
        super().__init__(tmp_path, aws=aws)
        self.error = error

    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        raise self.error


def test_before_the_preparation_the_step_is_the_preparation_never_the_access_script(tmp_path: Path,
                                                                                   service: Path) -> None:
    cfg = load_config(service, environ={})
    missing = host_state.before_access(cfg, _denied_ours(), str(service), aws=Aws(DENIED),
                                       state_dir=tmp_path / "state")
    assert isinstance(missing, host_state.NoAccess) and missing.code == "aws_missing"
    text = "\n".join(missing.next_lines())
    assert missing.block and "create the AWS resources" in text and "dfr-run access" not in text
    # With the AWS side there: the access script.
    after = host_state.before_access(cfg, _denied_ours(), str(service), aws=Aws(), state_dir=tmp_path / "state")
    assert after is not None and after.code == "no_access" and [c.text for c in after.commands] == [RUN_ACCESS]


def test_run_check_check_and_init_say_no_access_yet(tmp_path: Path, service: Path,
                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = load_config(service, environ={})
    # init reads AWS and DSQL before the target: neither is this test's.
    monkeypatch.setattr(init_cmd, "_check_aws", lambda *args, **kwargs: (None, None))
    monkeypatch.setattr(init_cmd, "_check_dsql", lambda *args, **kwargs: None)
    out = io.StringIO()
    assert check_cmd.run_check(cfg, Refused(tmp_path / "state", _denied_ours()), config_label=str(service),
                               out=out) == 1
    text = out.getvalue()
    flat = " ".join(text.split())
    assert "replication would not start yet: no access to the target yet" in flat
    assert "✗ prepared not done yet: the access script grants the host's access to reporting-db" in flat
    assert "[no_access]" not in flat and RUN_ACCESS in flat and "clone" not in flat   # its code: --verbose's
    assert f"next: [admin shell] {host_state.NO_ACCESS_ACTION}: {RUN_ACCESS}" in flat, text
    assert "getting started" not in flat, text           # no default screen cites the guide
    assert rendered_problems(text, strict_width=True) == [], text
    out = io.StringIO()                     # the [code] is --verbose's and the record's
    check_cmd.run_check(cfg, Refused(tmp_path / "state", _denied_ours()), config_label=str(service), out=out,
                        verbose=True)
    assert "[no_access]" in out.getvalue()
    out = io.StringIO()
    assert check_cmd.run_check(cfg, Refused(tmp_path / "state", _no_answer()), config_label=str(service), out=out,
                               as_json=True) == 1
    document = json.loads(out.getvalue())
    assert [item["code"] for item in document["items"]] == ["no_access"]
    assert document["data"]["no_access"] is True and "no_clone" not in document["data"]
    report = check_cmd.full_check_report(cfg, Refused(tmp_path / "state", _iam_refused()), config_label=str(service))
    assert report.verdict == "check: replication would not start yet: no access to the target yet"
    out = io.StringIO()
    assert init_cmd.run_init(cfg, Refused(tmp_path / "state", _denied_ours()), config_label=str(service),
                             out=out) == 1
    # The 2026-12-18 redesign: line 1 is the planned state; next: puts the precondition first, no citation.
    assert "not yet: this host has no access to reporting-db" in out.getvalue().splitlines()
    assert "next: [admin shell] grant this host access to reporting-db:" in out.getvalue()
    assert "getting started" not in out.getvalue()
    # A failure the access script does not fix keeps its own item.
    out = io.StringIO()
    check_cmd.run_check(cfg, Refused(tmp_path / "state", STANDS["password"]()), config_label=str(service), out=out)
    assert "no_access" not in out.getvalue()


def test_status_says_the_access_is_not_done(tmp_path: Path, service: Path) -> None:
    cfg = load_config(service, environ={})
    out = io.StringIO()
    code = status_cmd.run_status(cfg, Refused(tmp_path / "state", _denied_ours()), config_label=str(service), out=out)
    text = out.getvalue()
    assert code == 3
    assert text.startswith("UNAVAILABLE  not yet: the host's access to the target is not done\n"), text
    assert RUN_ACCESS in text and "clone" not in text
    assert rendered_problems(text, strict_width=True) == [], text


# --------------------------------------------------------------------------- dfr alone (STATES 21)


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    activity._notes.clear()
    yield World(tmp_path)
    activity._notes.clear()


def _world(world: World) -> World:
    assert world.config is not None
    world.config["target"].update(host=CLUSTER, existing="reporting-db")
    world.config["baseline"] = {"mode": "snapshot"}
    return world


def test_dfr_alone_says_the_access_is_not_done_when_the_target_does_not_answer(world: World) -> None:
    _world(world)
    world.target, world.timeout = "hang", 0.2
    text = _expect(world, state="no_access", first="not yet: the host's access to the target is not done",
                   command=RUN_ACCESS)
    # Line 1 alone, then the access script under its label (the reads are --verbose's).
    assert text == ("not yet: the host's access to the target is not done\n"
                    "\n"
                    f"next: [admin shell] {host_state.NO_ACCESS_ACTION}:\n"
                    f"    {RUN_ACCESS}\n"), text


def test_dfr_alone_says_it_for_the_host_s_own_secret_refused(world: World) -> None:
    _world(world)
    world.target = _denied_ours()
    _expect(world, state="no_access", first="not yet: the host's access", command=RUN_ACCESS)


def test_dfr_alone_cannot_tell_for_another_failure_or_once_reached(world: World, root_is_me: None) -> None:
    _world(world)
    world.target = ReplicatorError("password authentication failed for user dfr_run")
    _expect(world, state="cannot_tell", first="cannot tell: the target cannot be read", command="dfr check", code=3)
    world.target, world.timeout = "hang", 0.2
    folder = world.path.with_name(world.path.stem + ".d")
    folder.mkdir(mode=0o750, exist_ok=True)
    record = folder / "50-access.yaml"
    record.write_text("target:\n  access:\n    database: reporting-db\n    reached: true\n", encoding="utf-8")
    record.chmod(0o644)
    _expect(world, state="cannot_tell", first="cannot tell: the target does not answer", command="dfr check", code=3)


def test_the_states_hold_no_access_before_not_prepared() -> None:
    """Row 16, before the target's own rows (it is decided where the target read ends); the rows
    before it keep their numbers."""
    assert len(next_cmd.STATES) == 21
    assert next_cmd.STATES.index("no_access") == 15 and next_cmd.STATES[16] == "not_prepared"


# --------------------------------------------------------------------------- config set (NC-07)


@pytest.mark.parametrize("key, again", [
    ("target.port", True), ("target.credentials.secret_arn", True), ("target.admin_credentials.secret_arn", True),
    ("target.database", False), ("target.tls.mode", False),
])
def test_a_change_of_what_the_access_was_granted_from_names_the_access_script(key: str, again: bool) -> None:
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(host=CLUSTER, existing="reporting-db")
    data["baseline"] = {"mode": "snapshot"}
    cfg = ReplicatorConfig.model_validate(data)
    change: Any = SimpleNamespace(dotted=key, before="before", after="after")
    block = config_cmd.access_block([change], None, cfg)
    if again:
        assert block is not None
        assert block[0] == "grant the access again (getting started, Grant access to an existing database)"
        assert [c.text for c in block[1]] == [RUN_ACCESS]
    else:
        assert block is None
    # Clone mode, and a change that changes nothing: no block.
    assert config_cmd.access_block([change], None, ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL))) is None
    assert config_cmd.access_block([SimpleNamespace(dotted=key, before="same", after="same")],  # type: ignore[list-item]
                                   None, cfg) is None


def test_the_teardown_refusal_lifts_after_a_newer_preparation_line(world: World) -> None:
    """NC-20 (D8): a teardown's record refuses the access script until the fallback is set up again,
    which a newer ``dfr setup`` line of the activity log says (the preparation first)."""
    from dsql_fallback_replicator.cli import setup_access
    from dsql_fallback_replicator.errors import ConfigError

    from .test_next_step import NOW

    _world(world).write()
    world.teardown(NOW - timedelta(hours=2))
    settings = activity.Settings(path=str(world.log))
    record = host_state.current_teardown(world.state_dir, config_path=world.path, settings=settings)
    assert record is not None
    with pytest.raises(ConfigError) as refused:
        setup_access.teardown_refusal(record, str(world.path))
    assert "(teardown.json): the access script would add to what the teardown removes" in refused.value.what
    world.setup_line(NOW - timedelta(hours=1))
    assert host_state.current_teardown(world.state_dir, config_path=world.path, settings=settings) is None
