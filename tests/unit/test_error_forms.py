# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The error forms of the 2026-12-07 output review (cluster K1): AWS's errors in the compact form
(STYLE rule 6; findings F2, S2, E1, E4, E5, E8, E20, NS6), the target's refusals (E6, E7), the
error block itself (format_error: a "not yet" without ``error:``, a why of several lines, the
detail with --verbose and in --json; E9), the usage errors (HELP-1) and Ctrl-C (CRIT-01)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import mysql.connector
import psycopg
import pytest
import yaml
from botocore.exceptions import (ClientError, CredentialRetrievalError, EndpointConnectionError, NoCredentialsError,
                                 ReadTimeoutError)

from dsql_fallback_replicator.cli import commands, prompt
from dsql_fallback_replicator.cli.check_cmd import login_report
from dsql_fallback_replicator.cli.main import interrupted_text, main, parse_args
from dsql_fallback_replicator.cli.output import format_error
from dsql_fallback_replicator.cli.report import error_json, from_json, render_text
from dsql_fallback_replicator.config import ReplicatorConfig, load_config
from dsql_fallback_replicator.config.layers import ConfigInvalid
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.exit_codes import ExitCode, StatusExitCode
from dsql_fallback_replicator.host_state import NotYet
from dsql_fallback_replicator.source.aws import (DENIED, NOT_FOUND, SERVER_ACTION, Boto3Resources, aws_error,
                                                 denial, kinesis_error, short_name)
from dsql_fallback_replicator.target import connect
from dsql_fallback_replicator.target.credentials import (SECRET_CODE, SECRET_UNREACHABLE, SecretPlace,
                                                         secret_error, secret_place)

from .conftest import KINESIS_ARN, SECRET_ARN
from .runnable_checks import problems, rendered_problems

CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
ROLE = "arn:aws:sts::111122223333:assumed-role/dfr-example-host/i-0123456789abcdef0"
SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dsql-migrator/app-original-AbCdEf"
SM_ENDPOINT = "https://secretsmanager.ap-northeast-2.amazonaws.com/"


def denied_text(action: str, resource: str, reason: str = "because no identity-based policy allows the {action} "
                                                            "action") -> str:
    return (f"User: {ROLE} is not authorized to perform: {action} on resource: {resource} "
            + reason.format(action=action))


def client_error(code: str, message: str = "", operation: str = "GetSecretValue", status: int = 400) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": message},
                        "ResponseMetadata": {"HTTPStatusCode": status}}, operation)


def fits(text: str) -> None:
    """76 columns (a line of one word excepted) and commands that run as printed."""
    assert all(len(line) <= 76 or len(line.split()) == 1 for line in text.splitlines()), text
    assert rendered_problems(text, strict_width=True) == [], text


# --------------------------------------------------------------------------- AWS's denial in its parts


def test_a_denial_is_read_in_its_parts() -> None:
    found = denial(denied_text("secretsmanager:GetSecretValue", SECRET))
    assert found is not None
    assert (found.who, found.action, found.resource) == ("role dfr-example-host", "secretsmanager:GetSecretValue",
                                                         "dsql-migrator/app-original-AbCdEf")
    assert found.reason == "no policy of the role allows it" and found.ours
    assert found.summary == "role dfr-example-host lacks secretsmanager:GetSecretValue: no policy of the role allows it"
    # An explicit deny or a boundary is no script's to grant: the AWS administrator's.
    scp = denial(denied_text("kinesis:ListShards", KINESIS_ARN,
                             "with an explicit deny in a service control policy"))
    assert scp is not None and scp.reason == "a service control policy denies it" and not scp.ours
    boundary = denial(denied_text("kinesis:ListShards", KINESIS_ARN,
                                  "because no permissions boundary allows the {action} action"))
    assert boundary is not None and not boundary.ours
    assert boundary.reason == "the permissions boundary of the role does not allow it"
    # No reason: the scripts' (a policy they write is missing); not AWS's form: None.
    bare = denial(f"User: {ROLE} is not authorized to perform: kinesis:ListShards")
    assert bare is not None and bare.ours and bare.reason is None and bare.resource is None
    assert denial("Access to KMS is not allowed") is None


def test_a_denial_names_the_policy_arn_and_other_principals_only_in_the_detail() -> None:
    """AWS's newer explicit deny ends with the policy's ARN: it stays in the detail, never cut
    into why. A principal that is no role and no user is ``the principal <arn>`` (the review of K1)."""
    scp = denial(denied_text("kinesis:ListShards", KINESIS_ARN, "with an explicit deny in a service control policy: "
                             "arn:aws:organizations::111122223333:policy/o-abc/service_control_policy/p-xyz"))
    assert scp is not None and scp.reason == "a service control policy denies it" and not scp.ours
    federated = "arn:aws:sts::111122223333:federated-user/alice"
    found = denial(f"User: {federated} is not authorized to perform: kinesis:ListShards on resource: {KINESIS_ARN} "
                   "because no identity-based policy allows the kinesis:ListShards action")
    assert found is not None and found.who == f"principal {federated}"
    assert found.reason == "no policy of the principal allows it"
    err = kinesis_error(client_error("AccessDeniedException", denied_text(
        "kinesis:ListShards", KINESIS_ARN, "with an explicit deny in a service control policy: "
        "arn:aws:organizations::111122223333:policy/o-abc/service_control_policy/p-xyz"), "ListShards"), KINESIS_ARN)
    assert err.why == "role dfr-example-host lacks kinesis:ListShards: a service control policy denies it"
    assert "arn:aws:organizations" in (err.detail or "")
    fits(format_error(err))


def test_a_cdc_stream_denial_fits_its_line() -> None:
    """A DSQL stream id is 26 characters: ``(access denied)`` left ``denied)`` alone at column 0
    (E20); the why says what is lacking."""
    resources = Boto3Resources("ap-northeast-2", session=_Session(client_error(  # type: ignore[arg-type]
        "AccessDeniedException", denied_text("dsql:GetStream", "arn:aws:dsql:ap-northeast-2:111122223333:cluster/"
                                             "examplestreamid00123456789"), "GetStream")))
    with pytest.raises(ReplicatorError) as caught:
        resources.cdc_stream("exampleclusterid0123456789", "examplestreamid00123456789")
    text = format_error(caught.value)
    assert text.splitlines()[0] == "error: this host may not read CDC stream examplestreamid00123456789"
    fits(text)


def test_short_names() -> None:
    assert short_name(SECRET) == "dsql-migrator/app-original-AbCdEf"
    assert short_name(KINESIS_ARN) == "dfr-cdc"
    assert short_name("arn:aws:kms:ap-northeast-2:111122223333:key/1234") == "1234"
    assert short_name("not an arn") == "not an arn"


# --------------------------------------------------------------------------- source/aws.py: Kinesis, DSQL


def test_a_kinesis_denial_is_the_compact_form_with_the_preparation() -> None:
    exc = client_error("AccessDeniedException", denied_text("kinesis:DescribeStreamSummary", KINESIS_ARN),
                       "DescribeStreamSummary")
    err = kinesis_error(exc, KINESIS_ARN)
    assert err.code == DENIED and err.counts_as_crash and err.detail == str(exc)
    assert err.what == "this host may not read Kinesis stream dfr-cdc"
    assert err.why == ("role dfr-example-host lacks kinesis:DescribeStreamSummary: no policy of the role "
                       "allows it")
    assert [(c.text, c.where) for c in err.commands] == [("cd ~/dfr-setup && ./dfr-run prepare", "admin shell")]
    text = format_error(err)
    # The 2026-12-18 skeleton: line 1, one blank line, one next: line; the why is --verbose's.
    assert text == (
        "error: this host may not read Kinesis stream dfr-cdc\n"
        "\n"
        "next: [admin shell] run the preparation again: it writes this host's policy:\n"
        "    cd ~/dfr-setup && ./dfr-run prepare")
    fits(text)
    # AWS's whole answer only with --verbose: the ARNs once, never in the default screen.
    assert "arn:aws" not in text and "An error occurred" not in text
    verbose = format_error(err, verbose=True)
    assert verbose.startswith(
        "error: this host may not read Kinesis stream dfr-cdc\n"
        "  why: role dfr-example-host lacks kinesis:DescribeStreamSummary: no policy\n"
        "       of the role allows it\n")
    assert "\n  detail: An error occurred (AccessDeniedException)" in verbose
    fits(verbose)


def test_an_explicit_deny_is_for_the_aws_administrator() -> None:
    exc = client_error("AccessDeniedException", denied_text("kinesis:DescribeStreamSummary", KINESIS_ARN,
                                                            "with an explicit deny in a service control policy"))
    err = kinesis_error(exc, KINESIS_ARN)
    assert err.code == DENIED and err.commands == ()
    assert err.action == ("ask your AWS administrator to allow kinesis:DescribeStreamSummary for the role "
                          "dfr-example-host on Kinesis stream dfr-cdc")


def test_a_missing_stream_names_what_creates_it() -> None:
    exc = client_error("ResourceNotFoundException", "Stream dfr-cdc under account 111122223333 not found.",
                       "DescribeStreamSummary")
    err = kinesis_error(exc, KINESIS_ARN)
    assert err.code == NOT_FOUND and err.what == "Kinesis stream dfr-cdc does not exist"
    assert err.why == f"Stream dfr-cdc under account 111122223333 not found. ({KINESIS_ARN})"
    assert err.action == ("not there: if it should be there, check source.kinesis_stream_arn; else the "
                          "preparation creates it (getting started, Create the AWS resources)")
    assert [c.text for c in err.commands] == ["cd ~/dfr-setup && ./dfr-run prepare"]
    fits(format_error(err))


class _Session:
    """A boto3 session whose every client raises ``exc``."""

    def __init__(self, exc: Exception) -> None:
        self.exc = exc

    def client(self, name: str, **_: Any) -> Any:
        session = self

        class Client:
            def __getattr__(self, operation: str) -> Any:
                def call(**_: Any) -> Any:
                    raise session.exc
                return call
        return Client()


def test_a_missing_cdc_stream_names_the_stream_script() -> None:
    resources = Boto3Resources("ap-northeast-2", session=_Session(client_error(  # type: ignore[arg-type]
        "ResourceNotFoundException", "Stream not found", "GetStream")))
    with pytest.raises(ReplicatorError) as caught:
        resources.cdc_stream("exampleclusterid0123456789", "str-abc123")
    err = caught.value
    assert err.code == NOT_FOUND and err.what == "CDC stream str-abc123 does not exist"
    assert err.why == "Stream not found (cluster exampleclusterid0123456789)"
    assert [c.text for c in err.commands] == ["cd ~/dfr-setup && ./dfr-run stream"]
    assert "source.cdc_stream_id" in (err.action or "")
    fits(format_error(err))


@pytest.mark.parametrize("code, status, action", [
    ("ServiceUnavailable", 503, SERVER_ACTION),
    ("ThrottlingException", 400, "wait a minute and run it again: AWS is limiting the calls"),
])
def test_an_aws_outage_says_to_wait_and_is_not_counted(code: str, status: int, action: str) -> None:
    err = aws_error(client_error(code, "slow down", "DescribeStreamSummary", status), "Kinesis stream dfr-cdc",
                    kinesis=True)
    assert not err.counts_as_crash and err.action == action and err.commands == ()


def test_refused_credentials_say_to_renew_them() -> None:
    err = aws_error(client_error("ExpiredTokenException", "The security token included in the request is expired",
                                 "DescribeStreamSummary"), "Kinesis stream dfr-cdc")
    assert err.what == "AWS refused this host's credentials (expired or not valid)"
    assert "renew" in (err.action or "") and not (err.action or "")[0].isupper()


# --------------------------------------------------------------------------- the target's secret (F2, S2)


def test_a_secret_denial_after_the_clone_names_the_clones_script() -> None:
    exc = client_error("AccessDeniedException", denied_text("secretsmanager:GetSecretValue", SECRET))
    err = secret_error(exc, SECRET, SecretPlace(clone=True))
    assert err.code == SECRET_CODE and err.counts_as_crash and err.detail == str(exc)
    text = format_error(err)
    assert text == (
        "error: this host may not read the target's secret\n"
        "\n"
        "next: [admin shell] run the clone's script again: it grants this permission:\n"
        "    cd ~/dfr-setup && ./dfr-run clone")
    fits(text)
    assert format_error(err, verbose=True).startswith(
        "error: this host may not read the target's secret\n"
        "  why: role dfr-example-host lacks secretsmanager:GetSecretValue on secret\n"
        "       dsql-migrator/app-original-AbCdEf: no policy of the role allows it\n")
    assert "assumed-role" not in text and "An error occurred" not in text
    # A rehearsal's file: its own clone script.
    rehearsal = secret_error(exc, SECRET, SecretPlace(clone=True, script="/etc/dsql-fallback-replicator/r.yaml"))
    assert [c.text for c in rehearsal.commands] == ["cd ~/dfr-setup && ./dfr-run clone-r"]
    # A stem a shell reads (F1): the diagnosis stands, without the command that would hold it (SAFE-1).
    hostile = secret_error(exc, SECRET, SecretPlace(clone=True, script="/home/u/r;touch PWNED.yaml"))
    assert hostile.what == "this host may not read the target's secret" and hostile.commands == ()


def test_a_secret_denial_without_a_clone_names_no_script() -> None:
    exc = client_error("AccessDeniedException", denied_text("secretsmanager:GetSecretValue", SECRET))
    err = secret_error(exc, SECRET)
    assert err.commands == ()
    assert err.action == ("the role dfr-example-host needs secretsmanager:GetSecretValue on it: allow it in the "
                          "role's policy (the scripts grant it only with target.clone_of)")
    scp = secret_error(client_error("AccessDeniedException", denied_text(
        "secretsmanager:GetSecretValue", SECRET, "with an explicit deny in a service control policy")),
        SECRET, SecretPlace(clone=True))
    assert scp.commands == () and (scp.action or "").startswith("ask your AWS administrator to allow")
    # No "User:" in the message: the code and its first sentence.
    bare = secret_error(client_error("AccessDeniedException", "Access denied. More text here."), SECRET)
    assert bare.why == "AccessDeniedException: Access denied." and bare.code == SECRET_CODE


def test_a_kms_refusal_is_said_as_such() -> None:
    for exc in (client_error("DecryptionFailure", "Secrets Manager can't decrypt the protected secret text using "
                                                  "the provided KMS key."),
                client_error("AccessDeniedException", denied_text("kms:Decrypt", "arn:aws:kms:ap-northeast-2:"
                                                                                 "111122223333:key/1234"))):
        err = secret_error(exc, SECRET, SecretPlace(clone=True))
        assert err.what == "this host may not read the target's secret (its KMS key refused)", exc
        assert err.commands == () and "none of the scripts grants it" in (err.action or "")
        fits(format_error(err))


def test_a_missing_secret_names_its_setting() -> None:
    err = secret_error(client_error("ResourceNotFoundException", "Secrets Manager can't find the specified secret."),
                       SECRET, SecretPlace(setting="target.admin_credentials.secret_arn"))
    assert err.what == "the target's secret dsql-migrator/app-original-AbCdEf does not exist"
    assert err.why == f"Secrets Manager can't find the specified secret. ({SECRET})"
    assert [c.text for c in err.commands] == ["dfr config target.admin_credentials.secret_arn"]
    fits(format_error(err))


def test_a_secrets_manager_outage_is_retried_not_counted() -> None:
    err = secret_error(client_error("ThrottlingException", "Rate exceeded"), SECRET)
    assert isinstance(err, TargetUnavailable) and err.code == SECRET_UNREACHABLE and not err.counts_as_crash
    assert err.what == "cannot read the target's secret: Secrets Manager is limiting the calls"
    assert err.why == "ThrottlingException: Rate exceeded"
    assert "An error occurred" in (err.detail or "")
    assert (err.action or "").endswith("; run itself retries this on its own")


@pytest.mark.parametrize("exc, what, why", [
    (EndpointConnectionError(endpoint_url=SM_ENDPOINT), "cannot read the target's secret: Secrets Manager is out of "
     "reach", f'Could not connect to the endpoint URL: "{SM_ENDPOINT}"'),
    (ReadTimeoutError(endpoint_url=SM_ENDPOINT), "cannot read the target's secret: Secrets Manager is out of reach",
     f'Read timeout on endpoint URL: "{SM_ENDPOINT}"'),
    # No credentials: the instance metadata service, not Secrets Manager (E5).
    (NoCredentialsError(), "cannot read the target's secret: no AWS credentials on this host now",
     "Unable to locate credentials"),
    (CredentialRetrievalError(provider="ec2-metadata", error_msg="timed out"),
     "cannot read the target's secret: no AWS credentials on this host now",
     "Error when retrieving credentials from ec2-metadata: timed out"),
])
def test_a_secret_outage_that_is_no_client_error_reads_whole(exc: Exception, what: str, why: str) -> None:
    """A network failure or no credentials has no AWS code: its text alone is the why, never
    ``: Could not connect…`` (the review of K1), and nothing more for --verbose or --json."""
    err = secret_error(exc, SECRET, SecretPlace(clone=True))
    assert isinstance(err, TargetUnavailable) and err.code == SECRET_UNREACHABLE and not err.counts_as_crash
    assert (err.what, err.why, err.detail) == (what, why, None)
    assert (err.action or "").endswith("then run it again; run itself retries this on its own")
    text = format_error(err, verbose=True)
    assert "why: :" not in text and "detail" not in text
    fits(text)
    # init's item: the what, then the why, once.
    from dsql_fallback_replicator.cli.output import Checklist

    checklist = Checklist()
    checklist.add_error("target", err)
    assert checklist.items[0].detail == f"{what}: {why}"


def test_the_secrets_place_comes_from_the_last_load(tmp_path: Path, minimal: dict[str, Any]) -> None:
    """The clone's script only for the configuration's own credentials: ``target.clone_of`` and the
    setting from the last load (the same object), the neutral note for any other."""
    minimal["target"]["clone_of"] = "app-original"
    path = tmp_path / "rehearsal.yaml"
    path.write_text(yaml.safe_dump(minimal))
    path.chmod(0o600)
    cfg = load_config(path, environ={})
    place = secret_place(cfg.target.credentials)
    assert place == SecretPlace(clone=True, setting="target.credentials.secret_arn", script=str(path))
    assert secret_place(cfg.target.credentials.model_copy()) == SecretPlace()
    assert secret_place(None) == SecretPlace()


def test_run_check_gives_a_secret_error_its_own_item(minimal: dict[str, Any]) -> None:
    """``target_secret``, not ``target_login``: the credentials are not to blame (F2)."""
    cfg = ReplicatorConfig.model_validate(minimal)
    exc = client_error("AccessDeniedException", denied_text("secretsmanager:GetSecretValue", SECRET))
    report = login_report(cfg, secret_error(exc, SECRET, SecretPlace(clone=True)), config_label=CONFIG)
    (check,) = report.checks
    assert check.code == SECRET_CODE and check.state == "fail" and report.exit_code == 1
    assert [c.text for c in check.commands] == ["cd ~/dfr-setup && ./dfr-run clone"]
    text = render_text(report)
    # The code is --verbose's since the 2026-12-18 redesign, like AWS's whole answer.
    assert "[target_secret]" not in text and "An error occurred" not in text
    fits(text)
    verbose = render_text(report, verbose=True)
    assert "[target_secret]" in verbose and "An error occurred (AccessDeniedException)" in verbose


# --------------------------------------------------------------------------- the target refuses (E6, E7)


def test_a_target_name_that_does_not_resolve_names_target_host() -> None:
    exc = mysql.connector.errors.InterfaceError(msg="Unknown MySQL server host 'app.cluster-x'", errno=2005)
    note, cmds = connect.unreachable_note(exc, str(exc), 3306)
    assert note.startswith("target.host does not resolve") and [c.text for c in cmds] == ["dfr config target.host"]
    busy = mysql.connector.errors.DatabaseError(msg="Too many connections", errno=1040)
    assert connect.unreachable_note(busy, str(busy), 3306)[0].endswith("run it again in a minute")
    silent = psycopg.OperationalError("connection to server at db failed: timeout expired")
    assert connect.unreachable_note(silent, str(silent), 5432) == (
        "check that the cluster is available and that its security group lets this host in on port 5432", ())


def test_only_run_says_how_it_retries_and_says_it_once() -> None:
    """connect.py's notes say what this command can check (init and the admin commands are not
    retried); run's caller adds that systemd restarts it, in place of a credential outage's
    ``run itself retries this on its own`` (E6, the review of K1: never both)."""
    from dsql_fallback_replicator.errors import RUN_RESTARTS, RUN_RETRIES, with_restarts

    class ReadOnly:
        description = "app.cluster-x:3306 as dfr_run"

        class dialect:
            is_mysql = True

        @staticmethod
        def fetchone(sql: str) -> tuple[int, int]:
            return (1, 0)

    with pytest.raises(TargetUnavailable) as caught:
        connect._require_writer(ReadOnly())  # type: ignore[arg-type]
    assert "run retries" not in (caught.value.action or "") and caught.value.failover
    assert [c.text for c in caught.value.commands] == ["dfr config target.host"]
    fits(format_error(caught.value))
    # next:'s label on one line (the 2026-12-18 skeleton); the failover is the why's last line,
    # with --verbose and in the record.
    assert format_error(caught.value).splitlines()[-2:] == [
        "next: [host] run it again in a minute, or check target.host:", "    dfr config target.host"]
    assert (caught.value.why or "").splitlines()[-1] == connect.WRITER_WHY
    assert "a failover" in format_error(caught.value, verbose=True)
    outage = secret_error(NoCredentialsError(), SECRET)
    assert (outage.action or "").endswith(f"; {RUN_RETRIES}")
    journal = with_restarts(outage.action)
    assert journal.endswith(f"then run it again; {RUN_RESTARTS}") and RUN_RETRIES not in journal
    assert with_restarts(None) == RUN_RESTARTS and with_restarts("wait.") == f"wait; {RUN_RESTARTS}"


# --------------------------------------------------------------------------- the error block


def test_a_not_yet_has_no_error_prefix_and_a_long_why_hangs_in() -> None:
    err = NotYet("not yet: the clone is configured; replication has not started",
                 why="the first line of the why, long enough to wrap past the seventy-six columns\nthe second")
    # The why is --verbose's (the 2026-12-18 skeleton): the default screen is line 1 alone.
    assert format_error(err) == "not yet: the clone is configured; replication has not started"
    text = format_error(err, verbose=True)
    assert text.splitlines()[:4] == [
        "not yet: the clone is configured; replication has not started",
        "  why: the first line of the why, long enough to wrap past the",
        "         seventy-six columns",
        "       the second"]
    # One line of why keeps its column.
    plain = format_error(ReplicatorError("it broke", why="a single line of why that is long enough to wrap past "
                                                         "the seventy-six columns"), verbose=True)
    assert plain.splitlines()[0] == "error: it broke" and plain.splitlines()[2] == "       seventy-six columns"  # V2-03


def test_the_detail_is_shown_with_verbose_and_kept_in_json() -> None:
    err = ReplicatorError("this host may not read Kinesis stream dfr-cdc", why="short",
                          detail="An error occurred (AccessDeniedException) when calling the X operation: long")
    assert "detail" not in format_error(err)
    assert "\n  detail: An error occurred (AccessDeniedException) when calling the X\n" in format_error(err,
                                                                                                         verbose=True)
    document = error_json(err, command="status", config=CONFIG)
    assert document["error"]["detail"] == err.detail
    # Optional: an error without one has no key (the schema stays as it was).
    assert "detail" not in error_json(ReplicatorError("x"), command="status", config=CONFIG)["error"]
    report = from_json(json.loads(json.dumps(document)))
    assert "An error occurred" not in render_text(report) and "An error occurred" in render_text(report,
                                                                                                 verbose=True)


def test_an_invalid_configuration_counts_its_problems_and_names_dfr_config(tmp_path: Path,
                                                                          minimal: dict[str, Any]) -> None:
    minimal["target"]["port"] = "abc"
    minimal["concurrency"] = {"wrkers": 2}
    path = tmp_path / "bad.yaml"
    path.write_text(yaml.safe_dump(minimal))
    path.chmod(0o600)
    with pytest.raises(ConfigInvalid) as caught:
        load_config(path, environ={})
    err = caught.value
    assert err.what == f"the configuration in {path} is invalid: 2 problems"
    assert err.action == "see each problem with its line and the edit that fixes it"
    assert [c.text.split()[-2:] for c in err.commands] == [[str(path), "config"]]
    lines = format_error(err).splitlines()
    # Each problem at column 7; a wrapped half of one 2 columns further in (E9).
    starts = [line for line in lines if line.startswith("       ") and not line.startswith("         ")]
    assert all(line.split()[0].endswith(":") for line in starts), lines


# --------------------------------------------------------------------------- usage errors (HELP-1)


@pytest.mark.parametrize("words, usage, again, code", [
    (["configure", "--bogus"], "usage: dfr configure ", "dfr configure --help", ExitCode.CONFIG_ERROR),
    (["admin", "dlq", "purge", "--bogus"], "usage: dfr admin dlq purge ", "dfr admin dlq purge --help",
     ExitCode.CONFIG_ERROR),
    (["verify", "--tables"], "usage: dfr verify ", "dfr verify --help", ExitCode.CONFIG_ERROR),
    (["status", "--jsno"], "usage: dfr status ", "dfr status --help", StatusExitCode.UNAVAILABLE),
    (["--verb"], "usage: dfr [COMMAND]", "dfr --help", ExitCode.CONFIG_ERROR),
])
def test_a_usage_error_names_the_commands_own_help(words: list[str], usage: str, again: str, code: int,
                                                   monkeypatch: pytest.MonkeyPatch,
                                                   capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("DFR_WRAPPER", "1")
    with pytest.raises(SystemExit) as caught:
        main([CONFIG, *words])
    assert caught.value.code == code
    err = capsys.readouterr().err
    assert err.startswith(usage) and "\nerror: " in err, err
    assert err.endswith(f"\n\nnext: [host] see its options:\n    {again}\n"), err
    assert rendered_problems(err) == [], err


def test_a_wrong_choice_lists_the_choices_in_why(monkeypatch: pytest.MonkeyPatch,
                                                 capsys: pytest.CaptureFixture[str]) -> None:
    """argparse's ``(choose from …)`` wrapped at hang 0 after the verdict, leaving its tail at
    column 0 like a line of its own: the choices go in why (the review of K1, HELP-1)."""
    monkeypatch.setenv("DFR_WRAPPER", "1")
    # The why is --verbose's (the 2026-12-18 skeleton): the default screen has no choices.
    with pytest.raises(SystemExit) as caught:
        main([CONFIG, "setup", "nosuch"])
    assert caught.value.code == ExitCode.CONFIG_ERROR
    lines = capsys.readouterr().err.splitlines()
    error = next(number for number, line in enumerate(lines) if line.startswith("error: "))
    assert lines[error:] == ["error: argument FORM: invalid choice: 'nosuch'", "", "next: [host] see its options:",
                             "    dfr setup --help"]
    with pytest.raises(SystemExit) as caught:
        main([CONFIG, "setup", "nosuch", "--verbose"])
    assert caught.value.code == ExitCode.CONFIG_ERROR
    lines = capsys.readouterr().err.splitlines()
    error = next(number for number, line in enumerate(lines) if line.startswith("error: "))
    assert lines[error] == "error: argument FORM: invalid choice: 'nosuch'"
    assert lines[error + 1].startswith("  why: choose from ") and "'clone'" in lines[error + 1]
    # No line of the why at column 0; the one blank line is the one before next: (R-D).
    assert all(line.startswith(" ") for line in lines[error + 1:-2] if line), lines
    assert [lines[number + 1] for number in range(error, len(lines) - 1) if not lines[number]] \
        == ["next: [host] see its options:"], lines
    fits("\n".join(lines))


# --------------------------------------------------------------------------- Ctrl-C (CRIT-01)


def test_ctrl_c_says_whether_anything_changed(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator import activity

    prompt.reset()
    status = parse_args([CONFIG, "status"])
    assert interrupted_text(status, "read-only", terminal=True) == "\nstopped (Ctrl-C): nothing changed"
    start = parse_args([CONFIG, "start"])
    prompt.asked = True
    # At a question: cancelled, then the same next: to run it again, the words typed (the
    # 2026-12-18 skeleton; main sets activity.words).
    again = "cancelled (Ctrl-C): nothing changed\n\nnext: [host] to go ahead after all, run it again:\n    dfr "
    monkeypatch.setattr(activity, "words", ["start"])
    assert interrupted_text(start, "write", terminal=False) == again + "start"
    configure = parse_args([CONFIG, "configure"])
    monkeypatch.setattr(activity, "words", ["configure"])
    assert interrupted_text(configure, "write", terminal=False) == again + "configure"
    monkeypatch.setattr(activity, "words", ["start"])
    prompt.went_on = True
    text = interrupted_text(start, "write", terminal=False)
    assert text == ("stopped (Ctrl-C) while dfr start ran: it may have changed something\n"
                    "\n"
                    "next: [host] see where it stands and what to run:\n"
                    "    dfr")
    fits(text)
    prompt.reset()


def test_ctrl_c_at_apply_s_question_says_nothing_changed(monkeypatch: pytest.MonkeyPatch) -> None:
    """rollback --apply in a terminal asks the word rollback first (rank 9 of the 2026-12-09 CLI
    benchmark): at its question nothing changed. With --json, or its output piped, it is refused
    before the checks there (re-test batch 1, P-26): nothing changed either. Without a terminal or
    with --yes it asks nothing and rolls back at once: it may have changed something."""
    from dsql_fallback_replicator import activity

    words = [CONFIG, "rollback", "--apply", "--reason", "DSQL incident"]
    monkeypatch.setattr(activity, "words", words[1:])          # main sets them
    prompt.reset()
    monkeypatch.setattr(prompt, "interactive", lambda *args, **kwargs: True)
    monkeypatch.setattr(prompt, "piped", lambda *args, **kwargs: False)
    prompt.asked = True
    assert interrupted_text(parse_args(words), "write", terminal=True) == (
        "\ncancelled (Ctrl-C): nothing changed\n\nnext: [host] to go ahead after all, run it again:\n"
        '    dfr rollback --apply --reason "DSQL incident"')
    assert "it may have changed something" in interrupted_text(parse_args([*words, "--yes"]), "write",
                                                               terminal=True)
    prompt.asked = False
    prompt.went_on = False
    assert interrupted_text(parse_args([*words, "--json"]), "write", terminal=True) == (
        "\nstopped (Ctrl-C) at the checks: nothing changed")
    monkeypatch.setattr(prompt, "interactive", lambda *args, **kwargs: False)
    monkeypatch.setattr(prompt, "piped", lambda *args, **kwargs: True)
    assert interrupted_text(parse_args(words), "write", terminal=False) == (
        "stopped (Ctrl-C) at the checks: nothing changed")
    monkeypatch.setattr(prompt, "piped", lambda *args, **kwargs: False)
    assert "it may have changed something" in interrupted_text(parse_args(words), "write", terminal=False)
    assert "it may have changed something" in interrupted_text(parse_args([*words, "--json"]), "write",
                                                               terminal=False)
    # The word typed: it goes on, and may have changed something.
    monkeypatch.setattr(prompt, "interactive", lambda *args, **kwargs: True)
    prompt.went_on = True
    assert "it may have changed something" in interrupted_text(parse_args(words), "write", terminal=True)
    prompt.reset()


def test_ctrl_c_after_configures_last_answer_does_not_say_nothing_was_written(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """configure asks no final question since the 2026-12-18 redesign (decision 2): after the last
    answer it goes on as after a yes, so a Ctrl-C while it writes the file or the password is not
    "at the questions" (CRIT-01, the review of K1); one at a question is, and writes nothing."""
    import io

    from dsql_fallback_replicator.cli import configure_cmd
    from dsql_fallback_replicator.cli.prompt import Gate
    from dsql_fallback_replicator.config import write as config_write

    class Terminal(io.StringIO):
        def isatty(self) -> bool:
            return True

    class Stopped(Terminal):
        def readline(self, *args: Any) -> str:
            raise KeyboardInterrupt

    def interrupted(*args: Any, **kwargs: Any) -> Any:
        raise KeyboardInterrupt

    answers = ("aurora-mysql\n\n\nexampleclusterid0123456789\n\n\n"
               "app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com\n\n1\n"
               "arn:aws:secretsmanager:us-east-1:111122223333:secret:rds!cluster-1a2b-AbC123\napp\n\n")
    target = tmp_path / "config.yaml"

    def configure(stdin: Terminal) -> None:
        configure_cmd.run_configure(Terminal(), stdin=stdin, err=io.StringIO(), place=("us-east-1", "111122223333"),
                                    target=configure_cmd.ConfigTarget(target),
                                    environ={"DFR_ENV_FILE": str(tmp_path / "env")},
                                    gate=Gate("ask", io.StringIO(), io.StringIO()), has_mysql=lambda env: True,
                                    state=tmp_path / "state")

    monkeypatch.setattr(config_write, "install_main", interrupted)
    prompt.reset()
    with pytest.raises(KeyboardInterrupt):
        configure(Terminal(answers))
    assert prompt.went_on
    text = interrupted_text(parse_args([CONFIG, "configure"]), "write", terminal=False)
    assert text.startswith("stopped (Ctrl-C) while dfr configure ran: it may have changed something\n")
    prompt.reset()
    with pytest.raises(KeyboardInterrupt):
        configure(Stopped())
    assert not prompt.went_on and not target.exists()
    prompt.reset()


def test_ctrl_c_through_main_exits_130(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    def stop(args: Any) -> int:
        raise KeyboardInterrupt

    monkeypatch.setattr(commands, "cmd_transactions_show", stop)
    assert main([CONFIG, "admin", "transactions"]) == ExitCode.INTERRUPTED
    assert capsys.readouterr().err.endswith("stopped (Ctrl-C): nothing changed (it only reads)\n")


def test_every_new_command_runs_as_printed() -> None:
    for err in (kinesis_error(client_error("AccessDeniedException", "no", "ListShards"), KINESIS_ARN),
                secret_error(client_error("AccessDeniedException", "no"), SECRET, SecretPlace(clone=True)),
                secret_error(client_error("ResourceNotFoundException", "gone"), SECRET_ARN)):
        assert problems(err.commands) == [], err


def test_a_remedy_two_items_share_is_printed_once() -> None:
    """Kinesis and CDC stream denied side by side: the preparation once, under the last (NS6)."""
    from dsql_fallback_replicator.cli.output import Check
    from dsql_fallback_replicator.cli.report import Report
    from dsql_fallback_replicator.runnable import run_command

    note, commands = "run the preparation again: it writes this host's policy", (run_command("prepare"),)
    report = Report(command="init", config=CONFIG, verdict="init FAILED: 2 items block it", exit_code=1, checks=[
        Check("fail", "Kinesis stream", "this host may not read Kinesis stream dfr-cdc", note, commands),
        Check("fail", "CDC stream", "this host may not read CDC stream str-abc123", note, commands),
        Check("fail", "target", "it broke", "something else")])
    text = render_text(report)
    assert text.count("./dfr-run prepare") == 1
    lines = text.splitlines()
    assert lines.index("    cd ~/dfr-setup && ./dfr-run prepare") > next(
        number for number, line in enumerate(lines) if "CDC stream str-abc123" in line)
    fits(text)
