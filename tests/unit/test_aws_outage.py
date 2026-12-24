# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""An AWS outage is not a crash, and a Kinesis failure is not an internal bug.

``run`` reads the Kinesis stream in its start checks. An outage there (the Kinesis endpoint, a
VPC endpoint, the instance metadata service for the credentials) used to be an ordinary fatal
error: a restart during it (a reboot, an upgrade) counted, and after ``policy.crash_loop_limit``
restarts the sentinel kept replication stopped after AWS had recovered, until someone ran
``run --reset-crash-limit``.

Kinesis errors are not ``ReplicatorError``s on purpose (run retries them without a limit). When
one reached the command line (an admin command, ``run --dry-run``, run giving up at start) it was
printed as "unexpected internal error ... Re-run with --debug and keep the output for the bug
report", for a missing credential or a deleted stream.
"""

from __future__ import annotations

import io
import subprocess
import sys
import threading
from typing import Any, Optional

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, NoCredentialsError

from dsql_fallback_replicator.cli import commands, run_cmd
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.output import format_error
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.host import ProcessIdentity
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.runnable import rebuild_after_stream_replaced_commands
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.aws import (NO_CREDENTIALS_ACTION, NO_CREDENTIALS_WHY, OUTAGE_ACTION, OUTAGE_WHY,
                                                 THROTTLED_ACTION, Boto3Resources, aws_error)
from dsql_fallback_replicator.source.kinesis import Boto3Kinesis, KinesisThrottled, KinesisUnavailable

from .conftest import KINESIS_ARN

ME = ProcessIdentity("i-0aaaaaaaaaaaaaaaa", 4242, 1_800_000_000)


def unreachable() -> Exception:
    return EndpointConnectionError(endpoint_url="https://kinesis.ap-northeast-2.amazonaws.com/")


def client_error(code: str, status: int = 400, message: str = "") -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": message or code},
                        "ResponseMetadata": {"HTTPStatusCode": status}}, "DescribeStreamSummary")


class FailingSession:
    """A boto3 session whose every Kinesis call raises ``error``."""

    def __init__(self, error: Exception) -> None:
        self.error = error

    def client(self, name: str, **kwargs: Any) -> "FailingSession":
        return self

    def __getattr__(self, call: str) -> Any:
        def fail(**kwargs: Any) -> Any:
            raise self.error
        return fail


class Db:
    def rollback(self) -> None:
        pass

    def close(self) -> None:
        pass


class OutageServices(Services):
    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        return Db()


@pytest.fixture
def cfg(minimal: dict[str, Any]) -> ReplicatorConfig:
    return ReplicatorConfig.model_validate(minimal)


def start_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Any, cfg: ReplicatorConfig,
              error: Exception) -> tuple[Services, Optional[BaseException]]:
    """``run`` up to its Kinesis start check, which meets ``error`` through the real AWS view;
    the target checks before it pass (a current schema, not frozen, an init that passed)."""
    from .test_startup_plan import patch_plan, started

    monkeypatch.delenv("NOTIFY_SOCKET", raising=False)
    patch_plan(monkeypatch, started(cfg))
    aws = Boto3Resources("ap-northeast-2", session=FailingSession(error))  # type: ignore[arg-type]
    services = OutageServices(aws=aws, resolver=None, identity_factory=lambda: ME,  # type: ignore[arg-type]
                              state_dir=tmp_path)
    try:
        run_cmd.run_replicator(cfg, services, stop=threading.Event(), log=configure_logging("INFO", io.StringIO()))
    except BaseException as exc:  # noqa: BLE001 - the test inspects what run raised
        return services, exc
    return services, None


@pytest.mark.parametrize("error", [unreachable(), NoCredentialsError(), client_error("ServiceUnavailable", 503),
                                   client_error("ThrottlingException"), client_error("LimitExceededException")],
                         ids=["endpoint unreachable", "no instance credentials", "server error", "throttled",
                              "Kinesis throttled"])
def test_an_aws_outage_at_start_never_writes_the_sentinel(monkeypatch: pytest.MonkeyPatch, tmp_path: Any,
                                                          cfg: ReplicatorConfig, error: Exception) -> None:
    """LimitExceededException is how Kinesis throttles DescribeStreamSummary: it was counted while
    the same answer a moment later, through the reader's client, was retried."""
    for _ in range(cfg.policy.crash_loop_limit + 1):      # systemd restarts run through the outage
        services, raised = start_run(monkeypatch, tmp_path, cfg, error)
        assert isinstance(raised, ReplicatorError) and raised.exit_code == ExitCode.RUNTIME_ERROR, raised
        assert not raised.counts_as_crash
    sentinel = services.sentinel(cfg)
    assert sentinel.consecutive_fatal == 0 and not sentinel.sentinel_path.exists()
    assert raised.action and raised.action.endswith("an outage is not counted as a crash")


def test_outside_run_an_aws_outage_says_what_to_check_not_how_run_restarts() -> None:
    """init and admin commands use aws_error too: they are not restarted and count no crashes.
    Throttling is waited out, not a network fault."""
    outage = aws_error(unreachable(), "Kinesis stream x", kinesis=True)
    # next:'s label on one line with "next: [host] " (the 2026-12-18 skeleton); what to look at on
    # the path is the why's last line, shown with --verbose and kept in the record.
    assert outage.action == OUTAGE_ACTION == "check this host's network path to AWS, then run it again"
    assert (outage.why or "").splitlines()[-1] == OUTAGE_WHY == ("the path is a VPC endpoint or a NAT; check this "
                                                                 "host's instance role too")
    assert len(f"next: [host] {OUTAGE_ACTION}:") <= 76
    screen = format_error(outage)
    assert screen.splitlines()[-1] == f"next: {OUTAGE_ACTION}" and "VPC endpoint" not in screen
    assert "VPC endpoint or a NAT" in " ".join(format_error(outage, verbose=True).split())
    missing = aws_error(NoCredentialsError(), "Kinesis stream x")
    assert missing.action == NO_CREDENTIALS_ACTION and len(f"next: [host] {NO_CREDENTIALS_ACTION}:") <= 76
    assert (missing.why or "").splitlines() == ["Unable to locate credentials", NO_CREDENTIALS_WHY]
    assert "instance role is attached and that this host reaches its instance metadata service" in NO_CREDENTIALS_WHY
    assert format_error(missing).splitlines() == ["error: this host has no AWS credentials", "",
                                                  f"next: {NO_CREDENTIALS_ACTION}"]
    throttled = aws_error(client_error("LimitExceededException"), "Kinesis stream x", kinesis=True)
    assert not throttled.counts_as_crash and throttled.action == THROTTLED_ACTION
    assert THROTTLED_ACTION == "wait a minute and run it again: AWS is limiting the calls"
    for error in (outage, throttled, aws_error(NoCredentialsError(), "Kinesis stream x")):
        assert "systemd" not in (error.action or "") and "counted" not in (error.action or "")


def test_a_quota_outside_kinesis_is_not_an_outage() -> None:
    """Other services (Secrets Manager) answer LimitExceededException for a quota, which no wait fixes."""
    error = aws_error(client_error("LimitExceededException"), "secret x")
    assert error.counts_as_crash and error.action is None


@pytest.mark.parametrize("code, status, kind", [("RequestTimeout", 408, KinesisUnavailable),
                                                ("Throttling", 400, KinesisThrottled),
                                                ("LimitExceededException", 400, KinesisThrottled)])
def test_the_reader_backs_off_on_what_aws_error_calls_an_outage(code: str, status: int, kind: type) -> None:
    """As a ReplicatorError these ended run, uncounted, so systemd restarted it in a loop instead
    of the reader retrying in place."""
    client = Boto3Kinesis(KINESIS_ARN, "ap-northeast-2",
                          session=FailingSession(client_error(code, status)))  # type: ignore[arg-type]
    with pytest.raises(kind):
        client.list_shards()


@pytest.mark.parametrize("code, command", [
    ("AccessDeniedException", "cd ~/dfr-setup && ./dfr-run prepare"),
    ("ResourceNotFoundException", "dfr config source.kinesis_stream_arn"),
])
def test_what_a_retry_cannot_fix_stops_run_without_counting(monkeypatch: pytest.MonkeyPatch, tmp_path: Any,
                                                            cfg: ReplicatorConfig, code: str, command: str) -> None:
    """AccessDenied and a missing stream: every start meets them again, so exit 2 and not counted
    (P0 item 10), with what to run; not an outage, so no word of restarts."""
    services, raised = start_run(monkeypatch, tmp_path, cfg, client_error(code))
    assert isinstance(raised, ReplicatorError) and not raised.counts_as_crash
    assert raised.exit_code == ExitCode.CONFIG_ERROR and [c.text for c in raised.commands] == [command]
    assert "systemd" not in (raised.action or "") and "`" not in (raised.action or "")
    assert services.sentinel(cfg).consecutive_fatal == 0


def test_another_kinesis_error_still_counts(monkeypatch: pytest.MonkeyPatch, tmp_path: Any,
                                            cfg: ReplicatorConfig) -> None:
    services, raised = start_run(monkeypatch, tmp_path, cfg, client_error("KMSAccessDeniedException"))
    assert isinstance(raised, ReplicatorError) and raised.counts_as_crash
    assert services.sentinel(cfg).consecutive_fatal == 1


# --------------------------------------------------------------------------- the command line


def kinesis_command(monkeypatch: pytest.MonkeyPatch, error: Exception, call: str = "list_shards") -> None:
    """``admin checkpoint reset`` meets ``error`` from Kinesis through the real client."""
    def reset(args: Any) -> int:
        client = Boto3Kinesis(KINESIS_ARN, "ap-northeast-2", session=FailingSession(error))  # type: ignore[arg-type]
        if call == "list_shards":
            client.list_shards()
        else:
            from dsql_fallback_replicator.source.kinesis import IteratorPosition
            client.get_shard_iterator("shardId-000000000007", IteratorPosition.trim_horizon())
        return 0

    monkeypatch.setattr(commands, "cmd_checkpoint_reset", reset)


def test_missing_credentials_in_an_admin_command_say_what_to_check(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    kinesis_command(monkeypatch, NoCredentialsError())
    assert main(["prod.yaml", "admin", "checkpoint", "reset", "--all", "--yes"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    assert "unexpected internal error" not in err and "bug report" not in err
    # The stream by its short name, the call in the verdict, the network path and the role to
    # check; no policy and no script: AccessDenied never comes this way (E12).
    assert "error: Kinesis stream dfr-cdc is out of reach (ListShards)\n" in err
    # The why is the full rendering's (the 2026-12-18 skeleton): --verbose and the record.
    assert "why:" not in err
    assert main(["prod.yaml", "admin", "checkpoint", "reset", "--all", "--yes", "--verbose"]) == ExitCode.RUNTIME_ERROR
    assert "why: Unable to locate credentials\n" in capsys.readouterr().err
    flat = " ".join(err.split())
    assert "network path to Kinesis (a VPC endpoint or NAT) and its instance role" in flat
    assert "dfr setup" not in err and "policy" not in err


def test_a_kinesis_5xx_in_an_admin_command_is_on_aws_s_side(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """An HTTP 5xx or a server-side code (InternalFailure) is AWS's side: wait and run it again,
    as aws_error says for the same codes (STYLE rule 6; R3-2), never this host's network path."""
    from dsql_fallback_replicator.source.aws import SERVER_ACTION

    from .runnable_checks import rendered_problems

    kinesis_command(monkeypatch, client_error("InternalFailure", 500))
    assert main(["prod.yaml", "admin", "checkpoint", "reset", "--all", "--yes"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    assert "error: Kinesis stream dfr-cdc failed on AWS's side (ListShards)\n" in err, err
    flat = " ".join(err.split())
    assert SERVER_ACTION in flat and "network path" not in flat and "systemd" not in flat, err
    assert rendered_problems(err) == []


@pytest.mark.parametrize("call", ["list_shards", "get_shard_iterator"])
def test_a_deleted_stream_is_named_with_the_setting_to_check(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], call: str) -> None:
    """A shard-level call on a deleted stream answers about the stream, not the shard. The printed
    command runs as printed: reset needs a position and --yes, and the baseline is rebuilt."""
    kinesis_command(monkeypatch, client_error("ResourceNotFoundException",
                                              message="Stream dfr-cdc under account 111122223333 not found."),
                    call=call)
    assert main(["prod.yaml", "admin", "checkpoint", "reset", "--all", "--yes"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    assert "unexpected internal error" not in err
    assert "error: Kinesis stream dfr-cdc was not found\n" in err      # the ARN once, in why (E20)
    flat = " ".join(err.split())
    assert "source.kinesis_stream_arn" in flat and "source.cdc_stream_id" in flat
    # The first step on the screen (one next:, the 2026-12-18 skeleton); the why and every step of
    # the rebuild are the full rendering's (--verbose and the record).
    unwrapped = err.replace(" \\\n      ", " ")          # a long command goes on at indent 6
    first, *later = rebuild_after_stream_replaced_commands()
    assert f"\n    {first.text}\n" in unwrapped and "why:" not in err
    assert all(f"\n    {step.text}\n" not in unwrapped for step in later)
    assert main(["prod.yaml", "admin", "checkpoint", "reset", "--all", "--yes", "--verbose"]) == ExitCode.RUNTIME_ERROR
    verbose = capsys.readouterr().err
    assert f"why: Stream dfr-cdc under account 111122223333 not found. ({KINESIS_ARN})" in " ".join(verbose.split())
    assert all(f"\n    {step.text}\n" in verbose.replace(" \\\n      ", " ")
               for step in rebuild_after_stream_replaced_commands())
    assert "`" not in flat


def test_a_missing_shard_is_not_reported_as_a_missing_stream(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    kinesis_command(monkeypatch, client_error("ResourceNotFoundException", message="Shard does not exist"),
                    call="get_shard_iterator")
    assert main(["prod.yaml", "admin", "checkpoint", "reset", "--all", "--yes"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    assert "error: a shard of Kinesis stream dfr-cdc was not found\n" in err
    assert "\n    dfr admin checkpoint\n" in err


def throttled(args: Any) -> int:
    raise KinesisThrottled("ListShards: LimitExceededException", stream_arn=KINESIS_ARN, call="ListShards")


def test_throttling_says_to_wait_not_to_check_the_network(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """An admin command is not restarted by systemd and counts no crashes: it does not say so."""
    monkeypatch.setattr(commands, "cmd_checkpoint_reset", throttled)
    assert main(["prod.yaml", "admin", "checkpoint", "reset", "--all", "--yes"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    assert "limited the calls" in err and "VPC endpoint" not in err
    assert "systemd" not in err and "counted" not in err


@pytest.mark.parametrize("argv, restarted", [(["run"], True), (["run", "--dry-run"], False)])
def test_only_run_says_that_systemd_restarts_it(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
                                                argv: list[str], restarted: bool) -> None:
    monkeypatch.setattr(commands, "cmd_run", throttled)
    assert main(["prod.yaml", *argv]) == ExitCode.RUNTIME_ERROR
    err = " ".join(capsys.readouterr().err.split())
    assert ("under systemd the replicator is restarted, and an outage is not counted as a crash" in err) is restarted


def test_the_entry_point_does_not_load_boto3() -> None:
    """--help, --version and the example configuration do not talk to AWS; boto3 alone takes a
    tenth of a second to import."""
    probe = "import sys, dsql_fallback_replicator.cli.main; print('boto3' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True,
                          check=True).stdout.strip() == "False"
