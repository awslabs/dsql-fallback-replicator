# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Credential errors: a brief AWS outage is retried like an unreachable target (D44), a real
misconfiguration stops run (D45)."""

from __future__ import annotations

from typing import Any

import pytest
from botocore import exceptions as boto_errors

from dsql_fallback_replicator.apply.errors import is_connection_loss
from dsql_fallback_replicator.cli.run_cmd import _counts_as_crash
from dsql_fallback_replicator.config.model import CredentialsConfig
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.meta.lease import LeaseHeldError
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
