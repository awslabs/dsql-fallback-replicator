# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Before the clone (S15): ``target.clone_of`` set and no ``<stem>.d/50-clone.yaml``.

The 2026-12-07 hands-on test ran ``dfr status``, ``dfr init`` and ``dfr start`` after the
preparation: each tried the target and said the instance profile could not read the secret, when
only the clone was missing. ``host_state.no_clone`` is the one test and ``NoClone`` the one error
(exit 2, kind ``refused``): ``run --check`` and ``run --dry-run`` report it as an item (so that
``dfr start`` refuses with it, ``test_start_flow.py``); verify, ``status --tables``, ``shell
target``, resync and the admin verbs that read the target refuse before a credential is read;
``shell dsql`` skips its freeze read; rollback and run are never refused by the file test, and only
a failed open is explained with it. The teardown before the clone is ``test_teardown.py``'s and
``test_setup_forms.py``'s.
"""

from __future__ import annotations

import io
import json
import threading
from pathlib import Path
from typing import Any

import pytest
import yaml

from dsql_fallback_replicator import host_state
from dsql_fallback_replicator import services as services_module
from dsql_fallback_replicator.cli import check_cmd, cutback_cmd, run_cmd, shadow_cmd, shell_cmd
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.output import format_error
from dsql_fallback_replicator.cli.report import render_text
from dsql_fallback_replicator.config import load_config
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import RUN_RESTARTS, ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.services import Services

from .runnable_checks import problems, rendered_problems
from .setup_harness import CLUSTER, HOST, KINESIS, ORIGINAL_SECRET, clone_config

SECRET_REFUSED = (f"cannot read secret {ORIGINAL_SECRET}: AccessDeniedException: the instance profile may not call "
                  "secretsmanager:GetSecretValue")
# The why's first line is the default screens' (status), its second line the files (--verbose, and
# the error form, which has no --verbose): STYLE rule 1, the 2026-12-07 output review (X2, S9).
WHY = ("the clone's script makes it and tells this host its endpoint\n"
       "target.clone_of is app and config.d/50-clone.yaml is not there")
# A "not yet" has no "error:"; one blank line before next: (R-D of the 2026-12-08 output batch).
# Line 1 is every screen's before the clone, its why --verbose's and the record's; next: at
# column 0 with its tag (G08-verify-no-clone, G12-15-target-before-clone).
ERROR = """\
not yet: no clone until the cut over day

next: [admin shell] once the migration's replication has stopped:
    cd ~/dfr-setup && ./dfr-run clone"""
# --verbose: the why, its second line 2 columns in under its first (E9).
VERBOSE_WHY = """\
  why: the clone's script makes it and tells this host its endpoint
       target.clone_of is app and config.d/50-clone.yaml is not there
"""


def configuration(directory: Path, name: str = "config.yaml", *, cloned: bool = False,
                  **target: Any) -> Path:
    """A configuration file as dfr configure writes it before the clone: target.host names the clone
    to be made, target.clone_of the original, the original's secret. ``cloned``: the clone's
    script wrote its drop-in."""
    directory.mkdir(parents=True, exist_ok=True)
    settings = {"engine": "aurora-mysql", "host": HOST, "clone_of": "app", "credentials": {"secret_arn": ORIGINAL_SECRET},
                **target}
    path = directory / name
    path.write_text(yaml.safe_dump({
        "source": {"cluster_id": CLUSTER, "kinesis_stream_arn": KINESIS, "database_role": "admin"},
        "target": settings, "observability": {"activity_log": None}}))
    if cloned:
        drop_ins = directory / f"{path.stem}.d"
        drop_ins.mkdir()
        (drop_ins / "50-clone.yaml").write_text(f"target:\n  host: {HOST}\n")
    return path


def loaded(directory: Path, name: str = "config.yaml", **options: Any) -> tuple[ReplicatorConfig, Path]:
    path = configuration(directory, name, **options)
    return load_config(path, environ={}), path


# --------------------------------------------------------------------------- the one test and the one error


def test_the_error_says_no_clone_yet_and_names_the_clone_script(tmp_path: Path,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    cfg, path = loaded(tmp_path)
    missing = host_state.no_clone(cfg)
    assert isinstance(missing, host_state.NoClone)
    assert missing.exit_code == 2 and missing.kind == "refused" and missing.counts_as_crash is False
    assert missing.what == host_state.NO_CLONE_STATE and missing.why == WHY
    assert missing.action == "once the migration's replication has stopped"
    assert (missing.code, missing.reason, missing.state) == ("no_clone", "no clone yet", host_state.NO_CLONE_STATE)
    # Another configuration than the service's: its own clone script.
    assert [c.text for c in missing.commands] == ["cd ~/dfr-setup && ./dfr-run clone-config"]
    monkeypatch.setattr(host_state, "HOST_CONFIG", str(path))
    service = host_state.no_clone(cfg)
    assert service is not None and format_error(service) == ERROR
    assert VERBOSE_WHY in format_error(service, verbose=True)
    assert rendered_problems(ERROR, strict_width=True) == [] and problems(service.commands) == []
    assert "secret" not in ERROR
    assert host_state.no_clone(cfg, what="no clone yet: nothing to drop").what == "no clone yet: nothing to drop"


def test_the_files_as_they_loaded_decide_and_the_drop_in_ends_it(tmp_path: Path) -> None:
    cfg, path = loaded(tmp_path)
    (tmp_path / "config.d").mkdir()
    (tmp_path / "config.d" / "50-clone.yaml").write_text(f"target:\n  host: {HOST}\n")
    # A long command (status --watch) keeps to what it loaded: run it again once the clone is made.
    assert host_state.no_clone(cfg) is not None
    again = load_config(path, environ={})
    assert host_state.no_clone(again) is None
    # The earlier model is no longer the last load: the file decides, and the drop-in is there.
    assert host_state.no_clone(cfg, path) is None


def test_without_clone_of_or_when_it_cannot_be_told_it_goes_on(tmp_path: Path) -> None:
    plain, _ = loaded(tmp_path / "plain", clone_of=None)
    assert host_state.no_clone(plain) is None
    # A model built in code: no file, so it cannot tell, and the command goes on as before.
    built = clone_config()
    assert host_state.no_clone(built) is None
    assert host_state.no_clone(built, tmp_path / "none.yaml") is None
    # An equal model is not the one loaded: only a file says.
    cfg, path = loaded(tmp_path / "copy")
    assert host_state.no_clone(cfg.model_copy()) is None
    assert host_state.no_clone(cfg.model_copy(), path) is not None
    (path.parent / "config.d").mkdir()
    (path.parent / "config.d" / "50-clone.yaml").write_text("target: {}\n")
    assert host_state.no_clone(built, path) is None


def test_a_rehearsal_names_its_own_drop_in_and_clone_script(tmp_path: Path) -> None:
    cfg, _ = loaded(tmp_path, "rehearsal.yaml")
    missing = host_state.no_clone(cfg)
    assert missing is not None and "rehearsal.d/50-clone.yaml is not there" in (missing.why or "")
    assert missing.config_path is not None and missing.config_path.name == "rehearsal.yaml"
    assert [c.text for c in missing.commands] == ["cd ~/dfr-setup && ./dfr-run clone-rehearsal"]
    assert problems(missing.commands) == []


@pytest.mark.parametrize("credentials", [
    {"secret_arn": ORIGINAL_SECRET},
    {"username": "dfr_run", "password_env": "DFR_TARGET_PASSWORD"},
    {"iam_auth": True, "username": "dfr_run"},
], ids=["secret", "password_env", "iam"])
def test_the_why_holds_for_every_kind_of_credentials(tmp_path: Path, credentials: dict[str, Any]) -> None:
    cfg, _ = loaded(tmp_path, credentials=credentials)
    missing = host_state.no_clone(cfg)
    assert missing is not None and missing.why == WHY


# --------------------------------------------------------------------------- run --check and run --dry-run


class Aws:
    """DescribeStreamSummary of a stream the preparation made, or ``error`` (AccessDenied before
    it): the AWS step before the clone reads it (NS1); the CDC streams are not read here."""

    def __init__(self, error: Any = None) -> None:
        self.error, self.calls = error, 0

    def kinesis_stream(self, arn: str) -> Any:
        from dsql_fallback_replicator.source.aws import KinesisStreamInfo

        self.calls += 1
        if self.error is not None:
            raise self.error
        return KinesisStreamInfo(arn, "ACTIVE", None, 168)  # type: ignore[arg-type]


DENIED = ReplicatorError("this host may not read Kinesis stream dfr-cdc", why="AccessDeniedException",
                         code="aws_denied")


class Unopened(Services):
    """Services that must not open the target, nor read a credential. Their AWS answers as after
    the preparation (``aws``: another answer)."""

    def __init__(self, tmp_path: Path, aws: Any = None) -> None:
        super().__init__(aws=aws or Aws(), resolver=None, state_dir=tmp_path)  # type: ignore[arg-type]

    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        raise AssertionError("the target was opened before the clone was made")


def test_run_check_says_no_clone_yet_and_opens_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg, path = loaded(tmp_path)
    monkeypatch.setattr(host_state, "HOST_CONFIG", str(path))
    out = io.StringIO()
    assert check_cmd.run_check(cfg, Unopened(tmp_path), config_label=str(path), out=out) == 1
    # check's layout is its owner's: the lone not-yet item's step is next:, in dfr's words.
    assert out.getvalue().endswith(f"""

next: [admin shell] {host_state.NO_CLONE_ACTION}:
    cd ~/dfr-setup && ./dfr-run clone
"""), out.getvalue()
    assert "replication would not start yet: no clone yet" in out.getvalue()
    assert rendered_problems(out.getvalue()) == []
    out = io.StringIO()
    assert check_cmd.run_check(cfg, Unopened(tmp_path), config_label=str(path), out=out, as_json=True) == 1
    document = json.loads(out.getvalue())
    [item] = document["items"]
    assert item["code"] == "no_clone" and document["verdict"] == "replication would not start yet: no clone yet"
    assert item["details"] == ["target.clone_of is app and config.d/50-clone.yaml is not there"]
    # started is not known: dfr start runs no check --for-start child for it.
    assert document["data"]["started"] is None and document["data"]["no_clone"] is True


def test_run_check_once_the_clone_is_made_opens_the_target(tmp_path: Path) -> None:
    cfg, path = loaded(tmp_path, cloned=True)
    with pytest.raises(AssertionError, match="opened"):
        check_cmd.run_check(cfg, Unopened(tmp_path), config_label=str(path), out=io.StringIO())


def test_the_dry_run_says_no_clone_yet_and_reads_nothing(tmp_path: Path) -> None:
    cfg, path = loaded(tmp_path, "rehearsal.yaml")
    out = io.StringIO()
    code = shadow_cmd.run_shadow(cfg, Unopened(tmp_path), seconds=1.0, records=1, out=out, config_label=str(path))
    assert code == 1
    text = out.getvalue()
    assert "\ndry run cannot run yet: no clone yet; nothing was read or written\n  ✗ prepared  " in text
    assert text.endswith(f"\n\nnext: [admin shell] {host_state.NO_CLONE_ACTION}:\n"
                         "    cd ~/dfr-setup && ./dfr-run clone-rehearsal\n"), text
    assert rendered_problems(text, strict_width=True) == []
    out = io.StringIO()
    assert shadow_cmd.run_shadow(cfg, Unopened(tmp_path), seconds=1.0, records=1, out=out, as_json=True,
                                 config_label=str(path)) == 1
    document = json.loads(out.getvalue())
    assert document["data"]["no_clone"] is True and document["written"] == 0
    assert [item["code"] for item in document["items"]] == ["no_clone"]


# --------------------------------------------------------------------------- refused before any credential is read


class PreparedAws:
    """The AWS side a refusal reads before the clone (R5-C, ``host_state.refusal``): the Kinesis
    stream and the CDC stream delivering to it ACTIVE (the preparation ran), or the Kinesis
    stream denied (``denied``: it did not)."""

    def __init__(self, denied: bool = False) -> None:
        self.denied = denied
        self.calls: list[str] = []

    def kinesis_stream(self, arn: str) -> Any:
        from dsql_fallback_replicator.source.aws import KinesisStreamInfo

        self.calls.append("kinesis")
        if self.denied:
            raise ReplicatorError(f"this host may not read Kinesis stream {arn.rsplit('/', 1)[-1]}",
                                  why="AccessDeniedException", code="aws_denied")
        return KinesisStreamInfo(arn, "ACTIVE", None, 168)  # type: ignore[arg-type]

    def cdc_streams(self, cluster_id: str) -> Any:
        from dsql_fallback_replicator.source.aws import CdcStreamInfo

        self.calls.append("cdc")
        return (CdcStreamInfo(CLUSTER, "s-0123", "ACTIVE", kinesis_arn=KINESIS),)

    def cdc_stream(self, cluster_id: str, stream_id: str) -> Any:
        from dsql_fallback_replicator.source.aws import CdcStreamInfo

        return CdcStreamInfo(CLUSTER, stream_id, "ACTIVE", kinesis_arn=KINESIS)


class NoCredentials:
    """A resolver that fails the test when a credential is read."""

    def resolve(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a credential was read before the clone was made")


@pytest.fixture
def aws() -> PreparedAws:
    return PreparedAws()


@pytest.fixture
def no_services(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, aws: PreparedAws) -> None:
    """No credential read and no target opened, no env file, no activity line: the services hold
    only the AWS side the refusal reads (``aws``, R5-C), and a resolver that fails when used."""
    class Unopened(Services):
        def open_target(self, cfg: Any, *, admin: bool = False) -> Any:
            raise AssertionError("the target was opened before the clone was made")

    def made(cfg: ReplicatorConfig) -> Services:
        return Unopened(aws=aws, resolver=NoCredentials())  # type: ignore[arg-type]

    monkeypatch.setattr(services_module, "default_services", made)
    monkeypatch.delenv("DFR_ENV_FILE", raising=False)
    monkeypatch.delenv("DFR_CONFIG", raising=False)
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(shell_cmd, "find_mysql_client", lambda path: pytest.fail("a client was looked for"))


REFUSED = [
    ("verify",), ("verify", "--tables", "app.orders", "--pk", "1"), ("status", "--tables"),
    ("status", "--tables", "app.orders"), ("shell", "target"), ("shell", "target", "--write"),
    ("admin", "resync", "--tables", "app.orders"), ("admin", "checkpoint"),
    ("admin", "checkpoint", "reset", "--all", "--to", "oldest"), ("admin", "checkpoint", "replay", "--shard", "s1"),
    ("admin", "dlq"), ("admin", "dlq", "replay", "--all"), ("admin", "dlq", "purge", "--all"),
    ("admin", "mapping", "refresh"), ("admin", "mapping", "export"), ("admin", "transactions"),
    ("admin", "transactions", "ack", "--all"),
]


@pytest.mark.parametrize("words", REFUSED, ids=" ".join)
def test_commands_that_need_the_target_are_refused_before_a_credential_is_read(
        words: tuple[str, ...], tmp_path: Path, capsys: pytest.CaptureFixture[str], no_services: None,
        aws: PreparedAws) -> None:
    path = configuration(tmp_path / "etc")
    code = main([str(path), *words])
    err = capsys.readouterr().err
    assert code == (3 if words[0] == "status" else 2), err
    assert err.startswith(f"{host_state.NO_CLONE_STATE}\n\nnext: [admin shell] {host_state.NO_CLONE_ACTION}:\n"), err
    assert "target.clone_of" not in err                                       # --verbose's
    assert err.endswith("\n    cd ~/dfr-setup && ./dfr-run clone-config\n")
    assert rendered_problems(err, strict_width=True) == [], err
    assert aws.calls == ["kinesis", "cdc"]          # the AWS side is there (R5-C): the clone's script


@pytest.mark.parametrize("words", [("verify",), ("status", "--tables"), ("admin", "dlq"), ("shell", "target"),
                                   ("admin", "state", "drop")], ids=" ".join)
def test_before_the_aws_preparation_they_give_dfr_alone_not_the_clone_s_script(
        words: tuple[str, ...], tmp_path: Path, capsys: pytest.CaptureFixture[str], no_services: None,
        aws: PreparedAws) -> None:
    """The host has no access to the Kinesis stream yet (the preparation has not run): the clone's
    script, whose ~/dfr-setup/dfr-run is not there yet, is no next step (R5-C, NS1). The error form
    cannot hold the bootstrap block: dfr alone prints it."""
    aws.denied = True
    path = configuration(tmp_path / "etc")
    code = main([str(path), *words])
    err = capsys.readouterr().err
    assert code == (3 if words[0] == "status" else 2), err
    assert err.startswith(f"not yet: {host_state.AWS_NOT_DONE}\n\n"), err
    assert "./dfr-run" not in err and "dfr-setup" not in err, err
    assert f"next: [host] {host_state.NEXT_STEP_NOTE}:" in err, err
    assert aws.calls == ["kinesis"]
    assert rendered_problems(err, strict_width=True) == [], err


@pytest.mark.parametrize("name", ["r;touch PWNED.yaml", "r$(id).yaml", "a b.yaml"])
@pytest.mark.parametrize("words", [("verify",), ()], ids=["verify", "dfr alone"])
def test_a_stem_a_shell_reads_is_refused_before_a_command_holds_it(
        name: str, words: tuple[str, ...], tmp_path: Path, capsys: pytest.CaptureFixture[str],
        no_services: None) -> None:
    """The clone's command holds the configuration's stem (``./dfr-run clone-<stem>``), pasted in
    the admin shell, where its holder has AWS admin credentials: a stem with ``;``, ``$(`` or a
    space is refused (F1, runnable.plain_path; the review of 2026-12-08, SAFE-1), never printed."""
    path = configuration(tmp_path / "etc", name)
    code = main([str(path), *words])
    captured = capsys.readouterr()
    text = captured.out + captured.err
    assert code == 2, text
    assert "cannot go into the admin shell's commands" in " ".join(text.split()), text
    assert "./dfr-run" not in text and "dfr-setup" not in text, text


def test_a_plain_rehearsal_stem_keeps_its_own_commands() -> None:
    from dsql_fallback_replicator.runnable import run_command, run_commands, script_names

    rehearsal = "/etc/dsql-fallback-replicator/rehearsal.yaml"
    assert run_command("clone", rehearsal).text == "cd ~/dfr-setup && ./dfr-run clone-rehearsal"
    assert [c.text for c in run_commands("prepare", rehearsal)] == ["cd ~/dfr-setup && ./dfr-run prepare-rehearsal"]
    assert run_commands("clone", "/etc/dsql-fallback-replicator/r;touch PWNED.yaml") == ()
    with pytest.raises(ReplicatorError, match="cannot go into the admin shell's commands"):
        script_names("clone", "/etc/dsql-fallback-replicator/r$(id).yaml")


@pytest.mark.parametrize("words, what", [
    (("admin", "state", "unfreeze"), "no clone yet: nothing is frozen"),
    (("admin", "state", "reset"), "no clone yet: no _dfr_meta to reset"),
    (("admin", "state", "drop"), "no clone yet: no _dfr_meta to drop"),
], ids=["unfreeze", "reset", "drop"])
def test_the_state_verbs_say_there_is_nothing_to_change(words: tuple[str, ...], what: str, tmp_path: Path,
                                                        capsys: pytest.CaptureFixture[str], no_services: None) -> None:
    path = configuration(tmp_path / "etc", "rehearsal.yaml")
    assert main([str(path), *words]) == 2
    err = capsys.readouterr().err
    assert err.startswith(f"{what}\n\nnext: [admin shell] ") and "rehearsal.d/50-clone.yaml" not in err, err
    assert err.endswith("\n    cd ~/dfr-setup && ./dfr-run clone-rehearsal\n")
    assert rendered_problems(err, strict_width=True) == [], err


@pytest.mark.parametrize("words", [("verify", "--json"), ("status", "--tables", "--json"), ("admin", "dlq", "--json")],
                         ids=" ".join)
def test_the_json_error_is_a_refusal(words: tuple[str, ...], tmp_path: Path, capsys: pytest.CaptureFixture[str],
                                     no_services: None) -> None:
    path = configuration(tmp_path / "etc")
    code = main([str(path), *words])
    document = json.loads(capsys.readouterr().out)
    assert document["exit_code"] == code and document["ok"] is False
    assert document["error"]["kind"] == "refused" and document["error"]["what"] == host_state.NO_CLONE_STATE
    assert [c["text"] for c in document["error"]["commands"]] == ["cd ~/dfr-setup && ./dfr-run clone-config"]


def test_once_the_clone_is_made_they_go_on(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                           capsys: pytest.CaptureFixture[str], no_services: None) -> None:
    path = configuration(tmp_path / "etc", cloned=True)
    made: list[ReplicatorConfig] = []

    def services(cfg: ReplicatorConfig) -> Services:
        made.append(cfg)
        raise ReplicatorError("the services were made")

    monkeypatch.setattr(services_module, "default_services", services)
    assert main([str(path), "admin", "dlq"]) == 1
    assert made and capsys.readouterr().err.startswith("error: the services were made\n")


def test_the_dsql_shell_opens_without_the_freeze_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                      capsys: pytest.CaptureFixture[str]) -> None:
    """DSQL's shell is no target's: it opens, but its freeze read could only wait up to 5 s for a
    target that is not there. Its --write line then says nothing about writes, as for a freeze not
    known (H32, G12-12)."""
    cfg, path = loaded(tmp_path)
    monkeypatch.setattr(shell_cmd, "read_freeze", lambda cfg: pytest.fail("the freeze was read"))
    monkeypatch.setattr(shell_cmd, "run_client", lambda shell: 0)
    monkeypatch.setattr("shutil.which", lambda name, path=None: f"/usr/bin/{name}")
    seen: dict[str, Any] = {}

    def dsql_shell(cfg: ReplicatorConfig, extra: Any, **kw: Any) -> shell_cmd.Shell:
        seen.update(kw)
        return shell_cmd.Shell(["psql"], {"PATH": "/usr/bin"}, "read-write on DSQL" + shell_cmd.dsql_write_line(
            kw["freeze"]))

    monkeypatch.setattr(shell_cmd, "dsql_shell", dsql_shell)
    assert shell_cmd.run_shell(cfg, "dsql", ["--write"], terminal=True, config_path=str(path)) == 0
    assert seen["freeze"] is None and seen["write"] is True
    assert capsys.readouterr().err == "read-write on DSQL\n"
    with pytest.raises(host_state.NoClone):
        shell_cmd.run_shell(cfg, "target", [], terminal=True, config_path=str(path))


# --------------------------------------------------------------------------- rollback and run: never refused by the file


class Refused(Services):
    """The target's open fails with ``error``, after it was tried (``tried``)."""

    def __init__(self, tmp_path: Path, error: BaseException) -> None:
        super().__init__(aws=None, resolver=None, state_dir=tmp_path,  # type: ignore[arg-type]
                         notifier_factory=lambda cfg: None)
        self.error = error
        self.tried = 0

    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        self.tried += 1
        raise self.error


class Opened(Exception):
    """The open went ahead: what a target that answers would do next is not this test's."""


@pytest.mark.parametrize("mode", ["dry-run", "rollback", "apply"])
def test_rollback_is_never_refused_by_the_file_test_and_a_failed_open_says_no_clone_yet(
        mode: str, tmp_path: Path) -> None:
    cfg, path = loaded(tmp_path)
    options = cutback_cmd.CutbackOptions(mode=mode, reason="drill" if mode == "apply" else None)  # type: ignore[arg-type]
    # A target that answers (a clone made another way, a host whose config.d was not restored): it goes on.
    services = Refused(tmp_path, Opened())
    with pytest.raises(Opened):
        cutback_cmd.run_cutback(cfg, services, config_label=str(path), out=io.StringIO(), options=options)
    assert services.tried == 1
    # The open failed: the reason is that there is no clone, and what the open said comes with it.
    for error in (ReplicatorError(SECRET_REFUSED), TargetUnavailable("the target does not answer")):
        services = Refused(tmp_path, error)
        with pytest.raises(host_state.NoClone) as caught:
            cutback_cmd.run_cutback(cfg, services, config_label=str(path), out=io.StringIO(), options=options)
        assert services.tried == 1 and caught.value.exit_code == 2
        assert caught.value.why == f"{WHY}\nopening it said: {error.what}"
        assert rendered_problems(format_error(caught.value), strict_width=True) == []


def test_rollback_with_the_clone_keeps_the_open_s_own_error(tmp_path: Path) -> None:
    cfg, path = loaded(tmp_path, cloned=True)
    error = ReplicatorError(SECRET_REFUSED)
    with pytest.raises(ReplicatorError) as caught:
        cutback_cmd.run_cutback(cfg, Refused(tmp_path, error), config_label=str(path), out=io.StringIO())
    assert caught.value is error


def test_rollback_through_the_command_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                           capsys: pytest.CaptureFixture[str], no_services: None) -> None:
    path = configuration(tmp_path / "etc")
    monkeypatch.setattr(services_module, "default_services",
                        lambda cfg: Refused(tmp_path, ReplicatorError(SECRET_REFUSED)))
    assert main([str(path), "rollback", "--dry-run"]) == 2
    err = capsys.readouterr().err
    assert err.startswith(f"{host_state.NO_CLONE_STATE}\n"), err
    assert "opening it said" not in err                                       # --verbose's (the why)
    assert main([str(path), "rollback", "--dry-run", "--verbose"]) == 2
    assert "\n       opening it said: cannot read secret\n" in capsys.readouterr().err
    assert rendered_problems(err, strict_width=True) == [], err


def _run(cfg: ReplicatorConfig, services: Services) -> tuple[BaseException, list[dict[str, Any]]]:
    stream = io.StringIO()
    with pytest.raises(BaseException) as caught:
        run_cmd.run_replicator(cfg, services, stop=threading.Event(), log=configure_logging("INFO", stream))
    return caught.value, [json.loads(line) for line in stream.getvalue().splitlines()]


def test_run_tries_the_target_and_a_refused_open_stops_it_without_a_restart(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """run (the service) is never refused by the file test. Before the clone a refused open is no
    clone yet: exit 2, which systemd does not restart, and no crash for the sentinel to count."""
    monkeypatch.delenv("NOTIFY_SOCKET", raising=False)
    cfg, _ = loaded(tmp_path)
    services = Refused(tmp_path, ReplicatorError(SECRET_REFUSED))
    raised, lines = _run(cfg, services)
    assert services.tried == 1 and isinstance(raised, host_state.NoClone) and raised.exit_code == 2
    stopped = [line for line in lines if line["msg"] == "the replicator stopped; not counted as a crash"]
    assert stopped and stopped[0]["exit_code"] == 2, lines
    assert not services.sentinel(cfg).sentinel_path.exists()
    # An outage stays an outage (D44): retried, never made fatal by the file test.
    outage = TargetUnavailable("the target does not answer", action="check that the cluster is available")
    raised, _ = _run(cfg, Refused(tmp_path, outage))
    assert raised is outage
    # run's journal says that systemd restarts it; connect.py's note does not (E6, the review of K1).
    assert outage.action == f"check that the cluster is available; {RUN_RESTARTS}"


def test_run_with_the_clone_keeps_the_open_s_own_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NOTIFY_SOCKET", raising=False)
    cfg, _ = loaded(tmp_path, cloned=True)
    error = ReplicatorError(SECRET_REFUSED)
    raised, _ = _run(cfg, Refused(tmp_path, error))
    assert raised is error


def test_the_screens_quote_the_shared_words(tmp_path: Path) -> None:
    """check's, init's and status's items carry the same why and next as the error."""
    cfg, path = loaded(tmp_path)
    missing = host_state.no_clone(cfg)
    assert missing is not None
    item = check_cmd.no_clone_check(missing)
    files = "target.clone_of is app and config.d/50-clone.yaml is not there"
    assert (item.detail, item.action, item.commands, item.code) == (f"{host_state.NO_CLONE_ITEM}\n{files}",
                                                                 missing.action, missing.commands, "no_clone")
    report = check_cmd.full_check_report(cfg, Unopened(tmp_path), config_label=str(path))
    # The 2026-12-18 redesign (G06-start-before-clone): line 1 is the planned state and the lone item's
    # step is next: (no row, no citation); the full rendering (--verbose, the record) keeps the item.
    screen, full = check_cmd.text_reports(report)
    text = render_text(screen, title=False)
    assert text.startswith("not yet: no clone until the cut over day\n") and "(step 5)" not in text
    assert "next: [admin shell] once the migration's replication has stopped:" in text and "getting started" not in text
    assert "the clone's script makes it" in render_text(full, verbose=True, title=False)


def test_the_runbook_quotes_the_error_as_the_tool_prints_it() -> None:
    from .test_deploy import _quoted_blocks

    assert ["$ dfr verify", *ERROR.splitlines()] in _quoted_blocks()
