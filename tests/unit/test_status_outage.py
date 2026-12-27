# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""status when the target does not answer (§3.10 item 2, F57): the replicator writes its status
document to the state directory too, and status shows what it last saw from it, says what to do, and
exits 3. ``--json`` gives the error document with ``last_seen``; ``--watch --json`` an error as a
JSON line (F100)."""

from __future__ import annotations

import io
import json
import os
import socket
import stat
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest
from botocore import exceptions as botocore_errors

from dsql_fallback_replicator import host_state, systemd
from dsql_fallback_replicator.cli import status_cmd
from dsql_fallback_replicator.cli.status_cmd import read_copy, run_status
from dsql_fallback_replicator.cli.surface import TOOLS_VERSION
from dsql_fallback_replicator.config.model import CredentialsConfig, ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.exit_codes import StatusExitCode
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.supervisor import jobs as jobs_mod
from dsql_fallback_replicator.supervisor.jobs import RunJobs, status_copy_path
from dsql_fallback_replicator.target import credentials
from dsql_fallback_replicator.target.credentials import CredentialResolver

from .runnable_checks import rendered_problems
from .test_status import CFG

NOW = datetime(2026, 12, 1, 12, 40, 1, tzinfo=timezone.utc)
SEEN = NOW - timedelta(seconds=31)
ERROR = TargetUnavailable("cannot connect to the target app-fallback.cluster-x:5432/app as dfr_run",
                          why="connection to server failed: timeout expired")
COPY = {"version": 1, "updated_at": SEEN.isoformat(), "verdict": {"state": "READY", "reasons": []},
        "lag": {"canary_seconds": 1.8, "max_millis_behind": 900}, "counts": {"hold": 0, "dlq_pending": 0},
        "headroom": {"seconds": 6 * 86400 + 23 * 3600}}
RUNNING = systemd.UnitState("loaded", "active", "running", "success", None, 41234, 0,
                            datetime(2026, 12, 1, 5, 12, tzinfo=timezone.utc), None, "enabled")


class Unreachable:
    """Services whose target does not answer."""

    def __init__(self, state_dir: Path, error: ReplicatorError = ERROR) -> None:
        self.state_dir = state_dir
        self.error = error

    def open_target(self, cfg: Any, **_: Any) -> Any:
        raise self.error


def status(services: Any, *, as_json: bool = False, verbose: bool = False, **kwargs: Any) -> tuple[int, str]:
    out = io.StringIO()
    code = run_status(CFG, services, config_label="/etc/dsql-fallback-replicator/config.yaml", out=out,
                      as_json=as_json, verbose=verbose, now=lambda: NOW, **kwargs)
    return code, out.getvalue()


def write_copy(directory: Path, document: dict[str, Any] = COPY) -> Path:
    path = status_copy_path(CFG, {"DFR_STATE_DIR": str(directory)})
    assert path is not None
    path.write_text(json.dumps(document))
    return path


@pytest.fixture(autouse=True)
def _systemd(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(status_cmd.systemd, "read_unit", lambda *a, **k: RUNNING)


def test_with_run_s_copy_status_says_what_run_last_saw(tmp_path: Path) -> None:
    write_copy(tmp_path)
    code, text = status(Unreachable(tmp_path))
    assert code == StatusExitCode.UNAVAILABLE
    # The 2026-12-18 redesign: line 1 what did not answer, its error a ✗ row (the moment at the
    # minute, STYLE rule 4), one next:; what the replicator last saw is --verbose's rows.
    assert text.splitlines() == [
        "UNAVAILABLE  the target does not answer",
        "  ✗ cannot connect to the target app-fallback.cluster-x:5432/app as dfr_run:",
        "    connection to server failed: timeout expired (12:40 UTC)",
        "",
        "next: [host] see the errors the replicator logs while it retries:",
        "    dfr logs --errors"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    code, verbose = status(Unreachable(tmp_path), verbose=True)
    assert code == 3 and verbose.splitlines()[:3] == text.splitlines()[:3]       # no title: the service's
    # "since" stays with its time (the hands-on re-test, Q-62): it ended the Service row's first line.
    assert verbose.splitlines()[4:12] == [
        "  Service             active (running), pid 41234,",
        "                      since 05:12:00 UTC (7h 28m ago) ·",
        "                      the replicator retries the target",
        "  Last seen           12:39 UTC (31s ago): lag 1.8s · 0 held ·",
        "                      0 dead letters",
        "  Safety margin       6d 23h until unapplied changes expire, as of",
        "                      12:39 UTC (31s ago)",
        ""]
    assert verbose.splitlines()[-2:] == text.splitlines()[-2:]
    assert rendered_problems(verbose, strict_width=True, tolerate=()) == []


SECRET_ARN = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr"       # CFG's
SECRETS_ENDPOINT = "https://secretsmanager.ap-northeast-2.amazonaws.com/"
IAM_CFG = CFG.model_copy(update={"target": CFG.target.model_copy(update={
    "credentials": CredentialsConfig.model_validate({"iam_auth": True, "username": "dfr_run"})})})


def resolved(cfg: ReplicatorConfig, failure: Exception) -> TargetUnavailable:
    """The error the resolver itself raises when botocore answers ``failure``, to the secret's read
    and to the IAM token alike: built by hand, a change of credentials.py's words or of the error's
    origin would leave the screens below untested (S8)."""
    def fail(**_: Any) -> None:
        raise failure

    client = SimpleNamespace(get_secret_value=fail, generate_db_auth_token=fail)
    resolver = CredentialResolver(session_factory=lambda **_: SimpleNamespace(client=lambda name: client))
    with pytest.raises(TargetUnavailable) as raised:
        resolver.resolve(cfg.target.credentials, host=cfg.target.host, port=5432, region="ap-northeast-2")
    return raised.value


def test_a_secrets_manager_outage_is_not_called_the_target_s(tmp_path: Path) -> None:
    """S8 (the 2026-12-07 output review): credentials._from_secret raises TargetUnavailable when
    Secrets Manager is out of reach, and status said "the target does not answer" with the
    target's next step. It names what did not answer (the error's origin) and that one's remedy;
    the target's screen keeps its words."""
    write_copy(tmp_path)
    error = resolved(CFG, botocore_errors.EndpointConnectionError(endpoint_url=SECRETS_ENDPOINT))
    assert error.origin == credentials.SECRETS_MANAGER       # set where the error is made, read by status
    code, text = status(Unreachable(tmp_path, error))
    assert code == StatusExitCode.UNAVAILABLE
    assert text.splitlines() == [
        "UNAVAILABLE  Secrets Manager does not answer",
        "  ✗ secret dfr (ap-northeast-2): Could not connect to the endpoint URL:",
        '    "https://secretsmanager.ap-northeast-2.amazonaws.com/" (12:40 UTC)',
        "",
        "next: [host] see the errors the replicator logs while it retries:",
        "    dfr logs --errors"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    # What the replicator retries, in the Service row, is Secrets Manager too.
    verbose = status(Unreachable(tmp_path, error), verbose=True)[1]
    joined = " ".join(verbose.split())        # the verdict names the target's credentials; the row, not the target
    assert " · the replicator retries Secrets Manager" in joined and "retries the target" not in joined
    assert rendered_problems(verbose, strict_width=True, tolerate=()) == []
    # The document is the error's, as before (its schema unchanged): the resolver's compact what
    # (STYLE rule 6, built once in credentials.secret_error).
    document = json.loads(status(Unreachable(tmp_path, error), as_json=True)[1])
    assert document["exit_code"] == 3
    assert document["error"]["what"] == "cannot read the target's secret: Secrets Manager is out of reach"


def test_without_the_host_s_aws_credentials_neither_the_target_nor_secrets_manager_is_blamed(
        tmp_path: Path) -> None:
    """S8: when the instance metadata service gives no credentials (``Unable to locate
    credentials``), neither the secret nor an IAM token can be had, and it is not the target's or
    Secrets Manager's doing: status says which, and where to look."""
    write_copy(tmp_path)
    secret = resolved(CFG, botocore_errors.NoCredentialsError())
    assert secret.origin == credentials.HOST_CREDENTIALS
    code, text = status(Unreachable(tmp_path, secret))
    assert code == StatusExitCode.UNAVAILABLE
    assert text.splitlines() == [
        "UNAVAILABLE  the host's AWS credentials cannot be read",
        "  ✗ secret dfr (ap-northeast-2): Unable to locate credentials (12:40 UTC)",
        "",
        "next: [host] see the errors the replicator logs while it retries:",
        "    dfr logs --errors"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    # With iam_auth: the IAM token is signed on this host, from the same credentials.
    out = io.StringIO()
    error = resolved(IAM_CFG, botocore_errors.NoCredentialsError())
    assert error.origin == credentials.HOST_CREDENTIALS
    assert run_status(IAM_CFG, Unreachable(tmp_path, error), config_label="/etc/dsql-fallback-replicator/config.yaml",
                      out=out, verbose=True, now=lambda: NOW) == StatusExitCode.UNAVAILABLE
    lines = out.getvalue().splitlines()
    assert lines[:5] == [
        "UNAVAILABLE  the host's AWS credentials cannot be read",
        "  ✗ cannot create an IAM database authentication token now: Unable to locate",
        "    credentials (12:40 UTC)",
        "",
        "  Service             active (running), pid 41234,"]
    assert " · the replicator retries the AWS credentials" in " ".join(out.getvalue().split())
    assert rendered_problems(out.getvalue(), strict_width=True, tolerate=()) == []


def test_without_a_copy_it_says_so(tmp_path: Path) -> None:
    code, text = status(Unreachable(tmp_path), verbose=True)
    assert code == 3 and "  Last seen           no copy of the replicator's status on this host" in text.splitlines()
    write_copy(tmp_path, {"version": 7})          # another version's: not read
    assert read_copy(CFG, tmp_path) is None
    (tmp_path / "x").write_text("")
    assert read_copy(CFG, tmp_path / "missing") is None


def test_json_is_the_error_document_with_last_seen(tmp_path: Path) -> None:
    write_copy(tmp_path)
    code, raw = status(Unreachable(tmp_path), as_json=True)
    document = json.loads(raw)
    assert code == 3 and document["ok"] is False and document["exit_code"] == 3
    assert document["command"] == "status" and document["error"]["kind"] == "unavailable"
    assert document["last_seen"]["updated_at"] == SEEN.isoformat() and document["last_seen"]["verdict"] == "READY"
    code, raw = status(Unreachable(tmp_path / "none"), as_json=True)
    assert json.loads(raw)["last_seen"] is None


def test_watch_json_prints_an_error_as_a_json_line(tmp_path: Path) -> None:
    """F100: a text block in a stream of JSON lines broke the reader of the stream."""
    other = ReplicatorError("status could not read the lease", why="permission denied")
    code, raw = status(Unreachable(tmp_path, other), as_json=True, watch=1.0, sleep=lambda _: None, iterations=2)
    lines = raw.splitlines()
    assert code == 3 and len(lines) == 2
    assert [json.loads(line)["error"]["what"] for line in lines] == ["status could not read the lease"] * 2
    code, raw = status(Unreachable(tmp_path), as_json=True, watch=1.0, sleep=lambda _: None, iterations=1)
    assert json.loads(raw)["error"]["kind"] == "unavailable"
    # Without --watch another error is raised as before: main prints it.
    with pytest.raises(ReplicatorError):
        status(Unreachable(tmp_path, other))


def test_a_closed_port_is_an_outage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The real connection path: nothing listens on the port, so the target does not answer."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]          # free once closed: nothing listens there
    monkeypatch.setenv("DFR_TEST_OUTAGE_PASSWORD", "x")
    cfg = ReplicatorConfig.model_validate({
        "source": CFG.source.model_dump(mode="json"),
        "target": {"engine": "aurora-postgresql", "host": "127.0.0.1", "port": port, "database": "app",
                   "tls": "disable",
                   "credentials": {"username": "dfr_run", "password_env": "DFR_TEST_OUTAGE_PASSWORD"}},
    })
    services = Services(aws=SimpleNamespace(), resolver=CredentialResolver(),  # type: ignore[arg-type]
                        state_dir=tmp_path)
    out = io.StringIO()
    code = run_status(cfg, services, config_label="c.yaml", out=out)
    # A configuration other than the service's (a rehearsal) is named by default (D34).
    lines = out.getvalue().splitlines()
    assert code == 3 and lines[0] == "dfr 0.1.0 status: c.yaml"
    assert lines[1].startswith("UNAVAILABLE  the target does not answer")


def test_run_writes_its_copy_where_systemd_names_the_state_directory(tmp_path: Path,
                                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    """Atomic and 0640; only where STATE_DIRECTORY or DFR_STATE_DIR names the directory; a failure
    is logged once and never stops the status job."""
    out = io.StringIO()
    run = SimpleNamespace(cfg=CFG, log=configure_logging("INFO", out))
    jobs = RunJobs(run)  # type: ignore[arg-type]
    monkeypatch.delenv("DFR_STATE_DIR", raising=False)
    monkeypatch.delenv("STATE_DIRECTORY", raising=False)
    jobs._write_copy('{"version": 1}')
    assert list(tmp_path.iterdir()) == []
    monkeypatch.setenv("STATE_DIRECTORY", f"{tmp_path}:/elsewhere")
    jobs._write_copy(json.dumps(COPY))
    path = status_copy_path(CFG, {"DFR_STATE_DIR": str(tmp_path)})
    assert path is not None and json.loads(path.read_text()) == COPY
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o640
    assert [p.name for p in tmp_path.iterdir()] == [path.name]        # no temporary file left
    assert read_copy(CFG, tmp_path) == COPY
    monkeypatch.setenv("STATE_DIRECTORY", str(tmp_path / "missing"))
    jobs._write_copy("{}")
    jobs._write_copy("{}")
    warnings = [line for line in out.getvalue().splitlines() if "local copy" in line]
    assert len(warnings) == 1


def test_the_copy_is_the_document_the_status_job_writes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    written: list[str] = []

    class Jobs(RunJobs):
        def status_document(self) -> dict[str, Any]:
            return {"version": 1, "updated_at": NOW.isoformat()}

        def _write(self, fn: Any) -> Any:
            return None

        def _read(self, fn: Any) -> Any:
            return None

        def _write_copy(self, text: str) -> None:
            written.append(text)

    jobs = Jobs(SimpleNamespace(cfg=CFG, log=configure_logging("INFO", io.StringIO())))  # type: ignore[arg-type]
    jobs.job_status()
    assert [json.loads(text) for text in written] == [{"version": 1, "updated_at": NOW.isoformat()}]
    assert jobs_mod.STATUS_COPY_SUFFIX == ".status.json"



# --------------------------------------------------------------------------- no clone yet (S15)


def _cloned(tmp_path: Path, *, made: bool) -> tuple[ReplicatorConfig, str]:
    from .setup_harness import clone_config

    path = tmp_path / "config.yaml"
    path.write_text("# the configuration's file: the drop-ins are beside it\n")
    if made:
        (tmp_path / "config.d").mkdir()
        (tmp_path / "config.d" / "50-clone.yaml").write_text("target: {}\n")
    return clone_config(), str(path)


class Kinesis:
    """DescribeStreamSummary of the stream the preparation made, or ``error`` (AccessDenied before
    the preparation wrote the host's policy); ``hang``: it never answers."""

    def __init__(self, error: Optional[BaseException] = None, *, hang: bool = False) -> None:
        self.error, self.hang, self.calls = error, hang, 0
        self.release = threading.Event()

    def kinesis_stream(self, arn: str) -> Any:
        from dsql_fallback_replicator.source.aws import KinesisStreamInfo

        self.calls += 1
        if self.hang:
            self.release.wait(10)
        if self.error is not None:
            raise self.error
        return KinesisStreamInfo(arn, "ACTIVE", NOW, 168)


DENIED = ReplicatorError("this host may not read Kinesis stream dfr-cdc",
                         why="AccessDeniedException", code="aws_denied")


class Untouched:
    """Services status must not use but for the AWS step: no clone, no target to open."""

    def __init__(self, aws: Any = None, state_dir: Optional[Path] = None) -> None:
        self.aws = aws if aws is not None else Kinesis()
        self.state_dir = state_dir

    def open_target(self, cfg: Any, **_: Any) -> Any:
        raise AssertionError("status opened the target before the clone was made")


@pytest.fixture
def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[ReplicatorConfig, str]:
    """The service's configuration before the clone, no setup line in the activity log, and the
    host's place for the bootstrap block."""
    from dsql_fallback_replicator import activity, host_state
    from dsql_fallback_replicator.cli import next_cmd

    cfg, label = _cloned(tmp_path, made=False)
    monkeypatch.setattr(status_cmd, "HOST_CONFIG", label)
    monkeypatch.setattr(host_state, "HOST_CONFIG", label)
    monkeypatch.setattr(next_cmd, "_place", lambda cfg: ("i-0abc1234def567890", "us-east-1"))
    monkeypatch.setattr(activity, "current", activity.Settings(path=None))
    (tmp_path / "state").mkdir()
    return cfg, label


def test_before_the_clone_status_says_so_and_opens_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                           service: tuple[ReplicatorConfig, str]) -> None:
    """The 2026-12-07 hands-on test ran dfr status after the preparation: it tried the target and
    said the instance profile could not read the secret, when only the clone was missing. No
    clone yet is a screen of its own, with the command that makes it (exit 3), and the shared
    why (host_state.no_clone), which holds for a password variable and IAM too. It reads not yet
    (STYLE rule 1): UNAVAILABLE stays, the words say not yet; the files with --verbose."""
    from dsql_fallback_replicator import host_state

    cfg, label = service
    out = io.StringIO()
    services = Untouched(state_dir=tmp_path / "state")
    code = run_status(cfg, services, config_label=label, out=out, now=lambda: NOW)
    assert code == StatusExitCode.UNAVAILABLE and services.aws.calls == 1
    # G05-status-no-clone: line 1 and next: in dfr's words (status's layout of the rest is its owner's).
    assert out.getvalue().startswith(f"UNAVAILABLE  {host_state.NO_CLONE_STATE}\n"), out.getvalue()
    assert out.getvalue().endswith(
        "\n\n"                              # one blank line before next: (R-D)
        f"next: [admin shell] {host_state.NO_CLONE_ACTION}:\n"
        "    cd ~/dfr-setup && ./dfr-run clone\n"), out.getvalue()
    assert rendered_problems(out.getvalue(), strict_width=True) == []
    assert "secret" not in out.getvalue()
    out = io.StringIO()
    run_status(cfg, Untouched(state_dir=tmp_path / "state"), config_label=label, out=out, now=lambda: NOW,
               verbose=True)
    assert out.getvalue().startswith("dfr 0.1.0 status:")
    assert (f"UNAVAILABLE  {host_state.NO_CLONE_STATE}\n  {host_state.NO_CLONE_WHY}\n"
            "  target.clone_of is app and config.d/50-clone.yaml is not there\n\nnext:") in out.getvalue()
    # A rehearsal's configuration names its own clone script.
    rehearsal = tmp_path / "rehearsal.yaml"
    rehearsal.write_text("# a rehearsal's configuration\n")
    out = io.StringIO()
    assert run_status(cfg, Untouched(state_dir=tmp_path / "state"), config_label=str(rehearsal), out=out,
                      now=lambda: NOW) == code
    assert "rehearsal.d/50-clone.yaml is not there" not in out.getvalue()
    assert out.getvalue().endswith("\n    cd ~/dfr-setup && ./dfr-run clone-rehearsal\n")
    assert rendered_problems(out.getvalue()) == []


def test_while_the_clone_s_script_may_still_run_status_says_what_dfr_says(
        tmp_path: Path, service: tuple[ReplicatorConfig, str]) -> None:
    """The 2026-12-19 retest, 26 (G05's decision B): the clone's script fetched within the hour may
    still run. Bare dfr says so (next_cmd.clone_fetched_at, the activity log's ``setup clone``
    line); status said "not yet: no clone until the cut over day" and gave the clone's script as
    the next step on that very day. It says dfr's state and next: now, exit 3 as before; a watch
    reads the age at each frame, and an hour after the fetch it is the plan again."""
    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli import next_cmd

    cfg, label = service
    log = tmp_path / "activity.log"
    log.write_text(activity.line(["setup", "--packed"], result=f"exit 0 · 0.4s · tools {TOOLS_VERSION}",
                                 now=NOW - timedelta(minutes=30), user="root") + "\n"
                   + activity.line(["setup", "clone", "--packed"], result="exit 0 · 0.4s",
                                   now=NOW - timedelta(minutes=12), user="root") + "\n")
    activity.current = activity.Settings(path=str(log))
    clock = [NOW]

    def look(**kwargs: Any) -> tuple[int, str]:
        out = io.StringIO()
        code = run_status(cfg, Untouched(state_dir=tmp_path / "state"), config_label=label, out=out,
                          now=lambda: clock[0], **kwargs)
        return code, out.getvalue()

    code, text = look()
    assert code == StatusExitCode.UNAVAILABLE and text.splitlines() == [
        f"UNAVAILABLE  waiting: {next_cmd.CLONE_WAITING} (fetched 12m ago)",
        "",
        f"next: [admin shell] {next_cmd.CLONE_AGAIN}:",
        "    cd ~/dfr-setup && ./dfr-run clone"], text
    assert rendered_problems(text, strict_width=True, tolerate=()) == []

    def later(seconds: float) -> None:
        clock[0] += timedelta(seconds=seconds)

    code, text = look(watch=60.0, sleep=later, iterations=2)
    assert code == 3 and "(fetched 12m ago)" in text and "(fetched 13m ago)" in text, text
    clock[0] = NOW + timedelta(minutes=48)
    code, text = look()
    assert code == 3 and text.startswith(f"UNAVAILABLE  {host_state.NO_CLONE_STATE}\n"), text


def test_before_the_aws_preparation_status_names_it_not_the_clone(tmp_path: Path,
                                                                  service: tuple[ReplicatorConfig, str]) -> None:
    """NS1 (the 2026-12-07 output review): configure writes target.clone_of, so before the
    preparation status named the clone and skipped Step 3. It reads the Kinesis stream as dfr does
    (capped at 5 s, the target never opened) and gives dfr's step: the bootstrap block when no
    preparation was printed on this host, else the script again."""
    from dsql_fallback_replicator import activity

    cfg, label = service
    out = io.StringIO()
    code = run_status(cfg, Untouched(Kinesis(DENIED), tmp_path / "state"), config_label=label, out=out,
                      now=lambda: NOW)
    text = out.getvalue()
    assert code == StatusExitCode.UNAVAILABLE
    # dfr's line 1 and the bootstrap block under its label (G02-aws-missing-bootstrap); the read
    # that decided it is --verbose's ("no access", never "AccessDenied", NEXT-2).
    lines = text.splitlines()
    assert lines[0] == f"UNAVAILABLE  not yet: {host_state.AWS_NOT_DONE}", text
    at = lines.index(f"next: [admin shell] {host_state.AWS_BLOCK_NOTE}:")
    assert lines[at - 1] == "" and lines[at + 1].startswith("  -- copy from here: "), text
    assert lines[at + 2:at + 3] == ["    mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare.sh"], text
    # The host's arm and the CLI probe's set W (canonical 2): it starts empty.
    assert lines[at + 3] == "    I=i-0abc1234def567890 R=us-east-1 W=", text
    assert "AccessDenied" not in text, text
    assert "./dfr-run clone" not in text and rendered_problems(text, strict_width=True) == []
    out = io.StringIO()
    run_status(cfg, Untouched(Kinesis(DENIED), tmp_path / "state"), config_label=label, out=out, as_json=True,
               now=lambda: NOW)
    document = json.loads(out.getvalue())
    assert document["exit_code"] == 3 and document["error"]["kind"] == "refused"
    assert document["error"]["what"] == f"not yet: {host_state.AWS_NOT_DONE}"
    # A preparation was printed here before: the script again.
    log = tmp_path / "activity.log"
    log.write_text(activity.line(["setup"], result=f"exit 0 · 0.4s · tools {TOOLS_VERSION}", now=NOW,
                                 user="ssm-user") + "\n")
    activity.current = activity.Settings(path=str(log))
    out = io.StringIO()
    run_status(cfg, Untouched(Kinesis(DENIED), tmp_path / "state"), config_label=label, out=out, now=lambda: NOW)
    assert out.getvalue().endswith(
        f"next: [admin shell] {host_state.AWS_AGAIN_NOTE}:\n"
        "    cd ~/dfr-setup && ./dfr-run prepare\n"), out.getvalue()
    # After a preparation (G02-aws-missing-rerun): not complete, the denial its fact.
    assert out.getvalue().startswith(f"UNAVAILABLE  not yet: {host_state.AWS_NOT_COMPLETE}\n"), out.getvalue()


def test_before_the_clone_a_slow_aws_sends_to_dfr_and_a_watch_reads_it_once(
        tmp_path: Path, service: tuple[ReplicatorConfig, str], monkeypatch: pytest.MonkeyPatch) -> None:
    """A read that does not answer within the limit cannot tell whether the preparation is done:
    dfr reads it and says (``see the next step``). A watch keeps its first answer (it keeps to the
    files as they loaded too): no refresh waits on AWS."""
    monkeypatch.setattr(host_state, "AWS_READ_SECONDS", 0.2)
    cfg, label = service
    slow = Kinesis(hang=True)
    out = io.StringIO()
    try:
        code = run_status(cfg, Untouched(slow, tmp_path / "state"), config_label=label, out=out, now=lambda: NOW,
                          watch=5.0, sleep=lambda seconds: None, iterations=3)
    finally:
        slow.release.set()
    assert code == StatusExitCode.UNAVAILABLE and slow.calls == 1
    screens = out.getvalue().split("UNAVAILABLE  ")[1:]
    assert len(screens) == 3 and len(set(screens)) == 1
    assert screens[0].endswith(f"next: [host] {host_state.NEXT_STEP_NOTE}:\n    dfr\n"), screens[0]


def test_before_the_clone_status_json_is_the_error_document(tmp_path: Path) -> None:
    cfg, label = _cloned(tmp_path, made=False)
    out = io.StringIO()
    code = run_status(cfg, Untouched(), config_label=label, out=out, as_json=True, now=lambda: NOW)
    document = json.loads(out.getvalue())
    assert code == document["exit_code"] == StatusExitCode.UNAVAILABLE
    assert document["ok"] is False and document["error"]["what"].startswith("no clone yet")
    assert document["error"]["kind"] == "refused"           # a refusal by design (host_state.NoClone)


def test_once_the_clone_is_made_status_reads_the_target(tmp_path: Path) -> None:
    cfg, label = _cloned(tmp_path, made=True)
    out = io.StringIO()
    code = run_status(cfg, Unreachable(tmp_path), config_label=label, out=out, now=lambda: NOW)
    assert code == StatusExitCode.UNAVAILABLE
    assert "the target does not answer" in out.getvalue() and "no clone yet" not in out.getvalue()


class BeforeStart:
    """After the clone, before dfr start: ``_dfr_meta`` is not there; the Kinesis stream was made
    at ``created`` with a 168h retention."""

    def __init__(self, created: datetime, state_dir: Path) -> None:
        self.state_dir = state_dir
        self.created = created
        self.aws = self
        self.calls = 0

    def kinesis_stream(self, arn: str) -> Any:
        from dsql_fallback_replicator.source.aws import KinesisStreamInfo

        self.calls += 1
        return KinesisStreamInfo(arn, "ACTIVE", self.created, 168)

    def open_target(self, cfg: Any, **_: Any) -> Any:
        from dsql_fallback_replicator.meta import schema

        raise schema.StateStoreVersionError("_dfr_meta does not exist on the target")


def test_before_the_first_start_status_closes_the_label_with_the_one_deadline(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G07-status-before-start: status's deadline is host_state's one rule (the stream's floor plus
    its retention, less the clock margin), so bare dfr, check and status say the same moment; one
    DescribeStreamSummary read."""
    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.config import layers

    cfg, label = _cloned(tmp_path, made=True)
    monkeypatch.setattr(status_cmd, "HOST_CONFIG", label)
    monkeypatch.setattr(host_state, "HOST_CONFIG", label)
    monkeypatch.setattr(activity, "current", activity.Settings(path=None))
    # A model built in code: no load of another test's file stands for it (a rehearsal's init).
    monkeypatch.setattr(layers, "_LAST", None)
    created = datetime(2026, 12, 18, 2, 48, tzinfo=timezone.utc)
    services = BeforeStart(created, tmp_path / "state")
    out = io.StringIO()
    code = run_status(cfg, services, config_label=label, out=out, now=lambda: NOW)
    assert code == StatusExitCode.UNAVAILABLE and services.calls == 1, out.getvalue()
    assert out.getvalue().splitlines() == [
        "UNAVAILABLE  not yet: replication has not started",
        "",
        "next: [host] start replication before 2026-12-25 02:47 UTC:",
        "    dfr start"], out.getvalue()
    assert rendered_problems(out.getvalue(), strict_width=True) == []
    deadline = status_cmd.start_deadline(cfg, services)
    assert deadline == host_state.start_deadline(cfg.baseline.cutover_at, created, 168)
    assert f"next: [host] {host_state.start_label(deadline)}:" in out.getvalue().splitlines()
    # A cutover_at later than the stream's creation moves the floor, by the same rule.
    later = cfg.model_copy(update={"baseline": cfg.baseline.model_copy(update={
        "cutover_at": created + timedelta(days=1)})})
    assert status_cmd.start_deadline(later, services) == host_state.start_deadline(
        created + timedelta(days=1), created, 168)
    # No answer, no deadline: the label is the plain step.
    assert status_cmd.start_deadline(cfg, None) is None


@pytest.mark.parametrize("given", [True, False], ids=["err given", "sys.stderr"])
@pytest.mark.parametrize("error, line_1", [
    (ERROR, "UNAVAILABLE  the target does not answer"),
    (ReplicatorError("the target refused the login"), "error: the target refused the login"),
    (host_state.NotYet("not yet"), f"UNAVAILABLE  {host_state.NOT_YET}"),
], ids=["unreachable", "error", "not yet"])
@pytest.mark.parametrize("recovers", [False, True], ids=["still failing", "after it recovered"])
def test_a_watch_ends_on_ctrl_c_after_a_frame_that_shows_an_error(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
        error: ReplicatorError, line_1: str, given: bool, recovers: bool) -> None:
    """The fault tests on Aurora, 2026-12-28: each such frame unbound run_status's ``err``, and the
    Ctrl-C that ends the watch was an UnboundLocalError ("a bug in dfr"), also once it recovered."""
    from .test_status_wait import degraded

    frames: list[Any] = [error, degraded()] if recovers else [error]

    def once(*args: Any, **kwargs: Any) -> Any:
        frame = frames.pop(0)
        if isinstance(frame, Exception):
            raise frame
        return frame

    def sleep(seconds: float) -> None:
        if not frames:
            raise KeyboardInterrupt

    monkeypatch.setattr(status_cmd, "_once", once)
    err = io.StringIO()
    code, text = status(Unreachable(tmp_path), watch=2.0, sleep=sleep, err=err if given else None)
    assert code == (StatusExitCode.DEGRADED if recovers else StatusExitCode.UNAVAILABLE)
    assert text.splitlines()[0] == line_1
    assert "stopped (Ctrl-C)" in (err.getvalue() if given else capsys.readouterr().err)
