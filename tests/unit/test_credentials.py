# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Credential errors: a brief AWS outage is retried like an unreachable target (D44), a real
misconfiguration stops run (D45)."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml
from botocore import exceptions as boto_errors

from dsql_fallback_replicator.apply.errors import is_connection_loss
from dsql_fallback_replicator.cli.run_cmd import _counts_as_crash
from dsql_fallback_replicator.config import load_config
from dsql_fallback_replicator.config.model import CredentialsConfig
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.meta.lease import LeaseHeldError
from dsql_fallback_replicator.target import credentials
from dsql_fallback_replicator.target.credentials import CredentialResolver

ARN = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr"


def resolver(error: BaseException) -> CredentialResolver:
    class Client:
        def get_secret_value(self, **_: Any) -> Any:
            raise error

        def generate_db_auth_token(self, **_: Any) -> Any:
            raise error

    class Session:
        def __init__(self, **_: Any) -> None:
            pass

        def client(self, _: str) -> Client:
            return Client()

    return CredentialResolver(session_factory=Session, environ={})


def client_error(code: str, status: int) -> boto_errors.ClientError:
    return boto_errors.ClientError({"Error": {"Code": code, "Message": "m"},
                                    "ResponseMetadata": {"HTTPStatusCode": status}}, "GetSecretValue")


TRANSIENT = [boto_errors.EndpointConnectionError(endpoint_url="https://secretsmanager"),
             boto_errors.ReadTimeoutError(endpoint_url="https://secretsmanager"),
             boto_errors.NoCredentialsError(),
             boto_errors.CredentialRetrievalError(provider="ec2-metadata", error_msg="timed out"),
             client_error("ThrottlingException", 400), client_error("InternalServiceError", 500)]
PERMANENT = [client_error("AccessDeniedException", 400), client_error("ResourceNotFoundException", 400),
             client_error("DecryptionFailure", 400)]


@pytest.mark.parametrize("error", TRANSIENT, ids=lambda e: type(e).__name__)
def test_a_brief_aws_outage_is_retried_and_not_a_crash(error: BaseException) -> None:
    for creds in (CredentialsConfig(secret_arn=ARN), CredentialsConfig(iam_auth=True, username="dfr_run")):
        with pytest.raises(TargetUnavailable) as caught:
            resolver(error).resolve(creds, host="db.cluster-x.ap-northeast-2.rds.amazonaws.com", port=5432,
                                    region="ap-northeast-2")
        assert is_connection_loss(caught.value) and not _counts_as_crash(caught.value)
        # The why is the error's text, never ": <text>" for one without an AWS code (the review of K1).
        assert caught.value.why and not caught.value.why.startswith(":"), caught.value.why


@pytest.mark.parametrize("error", PERMANENT, ids=lambda e: e.response["Error"]["Code"])
def test_a_misconfigured_secret_stops_run(error: BaseException) -> None:
    with pytest.raises(ReplicatorError) as caught:
        resolver(error).resolve(CredentialsConfig(secret_arn=ARN), host="h", port=5432, region="ap-northeast-2")
    assert not isinstance(caught.value, TargetUnavailable) and _counts_as_crash(caught.value)


def test_a_standby_refused_the_lease_and_config_errors_are_not_crashes() -> None:
    assert not _counts_as_crash(LeaseHeldError("another replicator holds the lease"))
    assert not _counts_as_crash(ConfigError("init has not passed on this target"))
    assert _counts_as_crash(ReplicatorError("something else"))


def test_the_wrappers_file_is_next_s_one_line_and_the_rest_is_the_why() -> None:
    """A variable the wrapper's file does not set (the installed file): next:'s label names the
    file on one line with ``next: [host] `` (the 2026-12-18 skeleton); how set-password writes it
    and who reads it is the why's last line, which --verbose and the record show."""
    from dsql_fallback_replicator.cli.output import format_error
    from dsql_fallback_replicator.envfile import DEFAULT_ENV_FILE, ENV_FILE_ENV
    from dsql_fallback_replicator.target.credentials import WRAPPER_READS

    creds = CredentialsConfig(username="dfr_run", password_env="DFR_RUN_PASSWORD")
    with pytest.raises(ConfigError) as caught:
        CredentialResolver(environ={ENV_FILE_ENV: DEFAULT_ENV_FILE}).resolve(creds, host="h", port=5432,
                                                                              region="ap-northeast-2")
    err = caught.value
    assert err.action == f"put it in {DEFAULT_ENV_FILE}"
    assert format_error(err).splitlines() == [
        "error: environment variable DFR_RUN_PASSWORD is not set", "",
        f"next: [host] put it in {DEFAULT_ENV_FILE}:",
        "    dfr config set-password DFR_RUN_PASSWORD"]
    full = format_error(err, verbose=True)
    assert WRAPPER_READS in " ".join(full.split()) and max(map(len, full.splitlines())) <= 76


# --------------------------------------------------------------------------- AWS still applies the policy (2026-12-24)

HOST = "app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com"


def _denied(reason: str = "because no identity-based policy allows the secretsmanager:GetSecretValue action",
            action: str = "secretsmanager:GetSecretValue") -> boto_errors.ClientError:
    return boto_errors.ClientError({"Error": {"Code": "AccessDeniedException", "Message":
                                    "User: arn:aws:sts::111122223333:assumed-role/dfr-host/i-0abc is not authorized to "
                                    f"perform: {action} on resource: {ARN} {reason}"},
                                    "ResponseMetadata": {"HTTPStatusCode": 400}}, "GetSecretValue")


class _Reads:
    """A resolver whose reads take ``answers`` in turn (None: the secret), the last one for good."""

    def __init__(self, *answers: Any) -> None:
        self.answers, self.count, self.slept = list(answers), 0, []
        self.resolver = CredentialResolver(session_factory=lambda **_: self, environ={}, sleep=self.slept.append)

    def client(self, _: str) -> Any:
        return self

    def get_secret_value(self, **_: Any) -> dict[str, str]:
        self.count += 1
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if answer is not None:
            raise answer
        return {"SecretString": '{"username": "dfr_run", "password": "Wombat-7"}'}

    def resolve(self, cfg: Any) -> Any:
        return self.resolver.resolve(cfg.target.credentials, host=HOST, port=5432, region="ap-northeast-2")


def _loaded(tmp_path: Path, minimal: dict[str, Any], *, age: Optional[timedelta] = None, name: str = "50-clone.yaml",
            **target: Any) -> Any:
    """The configuration as this process loaded it, its script's drop-in written ``age`` ago."""
    minimal["target"].update({"credentials": {"secret_arn": ARN}, **target})
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(minimal))
    path.chmod(0o600)
    if age is not None:
        (tmp_path / "config.d").mkdir(mode=0o750)
        drop_in = tmp_path / "config.d" / name
        drop_in.write_text("target: {}\n")
        drop_in.chmod(0o600)
        written = datetime.now(timezone.utc) - age
        os.utime(drop_in, (written.timestamp(), written.timestamp()))
    return load_config(path, environ={})


def test_a_read_denied_between_two_that_pass_is_read_again(tmp_path: Path, minimal: dict[str, Any]) -> None:
    cfg = _loaded(tmp_path, minimal, clone_of="app-original")
    reads = _Reads(_denied(), _denied(), None)
    assert reads.resolve(cfg).username == "dfr_run"
    assert reads.count == 3 and reads.slept == [credentials.DENIED_PAUSE] * 2


def test_a_denial_that_stands_costs_a_few_seconds_and_dfr_alone_fewer(tmp_path: Path, minimal: dict[str, Any]) -> None:
    from dsql_fallback_replicator.cli.next_cmd import TIMEOUT

    cfg = _loaded(tmp_path, minimal, clone_of="app-original")
    reads = _Reads(_denied())
    with pytest.raises(ReplicatorError) as caught:
        reads.resolve(cfg)
    assert caught.value.action == "run the clone's script again: it grants this permission"
    assert reads.count == credentials.DENIED_TRIES and sum(reads.slept) <= 5
    brief = _Reads(_denied())
    brief.resolver.denied_tries = credentials.BRIEF_TRIES
    with pytest.raises(ReplicatorError):
        brief.resolve(cfg)
    assert brief.count == credentials.BRIEF_TRIES and sum(brief.slept) < TIMEOUT / 2


@pytest.mark.parametrize("error", [
    _denied("with an explicit deny in a service control policy"), _denied(action="kms:Decrypt"),
    client_error("DecryptionFailure", 400), client_error("ResourceNotFoundException", 400),
    client_error("AccessDeniedException", 400), client_error("ThrottlingException", 400)],
    ids=["explicit deny", "kms", "decryption", "not found", "no reason given", "throttled"])
def test_no_other_error_is_read_again(tmp_path: Path, minimal: dict[str, Any], error: Exception) -> None:
    reads = _Reads(error)
    with pytest.raises(ReplicatorError):
        reads.resolve(_loaded(tmp_path, minimal, clone_of="app-original"))
    assert reads.count == 1 and reads.slept == []


def test_a_denial_no_script_lifts_is_not_read_again(tmp_path: Path, minimal: dict[str, Any]) -> None:
    reads = _Reads(_denied())
    with pytest.raises(ReplicatorError):
        reads.resolve(_loaded(tmp_path, minimal))
    assert reads.count == 1


def test_ctrl_c_between_two_reads_ends_the_command(tmp_path: Path, minimal: dict[str, Any]) -> None:
    def stop(_: float) -> None:
        raise KeyboardInterrupt

    reads = _Reads(_denied())
    reads.resolver._sleep = stop
    with pytest.raises(KeyboardInterrupt):
        reads.resolve(_loaded(tmp_path, minimal, clone_of="app-original"))
    assert reads.count == 1


@pytest.mark.parametrize("words, command", [
    ("start", None), ("init", None), ("run --check", None), ("", ""), ("status", "status"), ("check", "check"),
    ("rollback", "rollback --dry-run"), ("admin dlq", "none")])
def test_soon_after_the_clone_a_denial_says_to_wait(tmp_path: Path, minimal: dict[str, Any],
                                                    monkeypatch: pytest.MonkeyPatch, words: str,
                                                    command: Optional[str]) -> None:
    """Never the clone's script again while AWS applies what it wrote, its own ten minutes' wait included; the
    command that was run, but for a rollback its dry run, which freezes nothing."""
    from dsql_fallback_replicator import crash
    from dsql_fallback_replicator.cli.output import format_error

    cfg = _loaded(tmp_path, minimal, age=timedelta(minutes=20), clone_of="app-original")
    monkeypatch.setattr(credentials, "HOST_CONFIG", str(tmp_path / "config.yaml"))    # the service's
    monkeypatch.setattr(crash, "context", crash.Context(words, None))
    with pytest.raises(ReplicatorError) as caught:
        _Reads(_denied()).resolve(cfg)
    err = caught.value
    assert err.detail_kind == credentials.DENIED_OURS and err.code == credentials.SECRET_CODE
    expected = {None: ["dfr start"], "": ["dfr"], "none": []}.get(command, [f"dfr {command}"])
    assert [c.text for c in err.commands] == expected
    shown = format_error(err).splitlines()
    assert shown[0] == "error: this host may not read the target's secret" and max(map(len, shown)) <= 76
    assert " ".join(" ".join(shown[2:]).split()).startswith(
        f"next: {'[host] ' if expected else ''}AWS is still applying the permission: wait a few minutes, then run it again"), shown


def test_later_or_for_another_reason_the_note_is_as_before(tmp_path: Path, minimal: dict[str, Any]) -> None:
    cfg = _loaded(tmp_path, minimal, age=timedelta(minutes=31), clone_of="app-original")
    with pytest.raises(ReplicatorError) as caught:
        _Reads(_denied()).resolve(cfg)
    assert caught.value.action == "run the clone's script again: it grants this permission"
    os.utime(tmp_path / "config.d" / "50-clone.yaml")
    with pytest.raises(ReplicatorError) as caught:
        _Reads(_denied("with an explicit deny in a service control policy")).resolve(cfg)
    assert (caught.value.action or "").startswith("ask your AWS administrator")


def test_soon_after_the_access_script_a_kms_refusal_says_to_wait_and_names_the_key() -> None:
    refused = client_error("AccessDeniedException", 400)
    refused.response["Error"]["Message"] = "Access to KMS is not allowed"
    key = "; if it still refuses, the key's policy must let IAM policies allow kms:Decrypt for "
    soon = credentials.secret_error(refused, ARN, credentials.SecretPlace(existing=True, applying=True))
    assert (soon.action or "").startswith(credentials.STILL_APPLYING + key)
    assert not any("dfr-run" in c.text for c in soon.commands) and soon.detail_kind == credentials.KMS_REFUSED
    later = credentials.secret_error(refused, ARN, credentials.SecretPlace(existing=True))
    assert (later.action or "").startswith(credentials.ACCESS_GRANTS + key)
