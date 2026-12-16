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
