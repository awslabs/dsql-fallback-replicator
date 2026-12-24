# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The host's read of the target's secret, steady or not (``target.secret_probe``): what the clone's
and the access script wait for once they have written the host's target policy. AWS applied it over
minutes in the test of 2026-12-24, the same read allowed and denied by turns."""

from __future__ import annotations

from typing import Any, Optional, Sequence

import pytest
from botocore import exceptions as boto_errors

from dsql_fallback_replicator.target import secret_probe
from dsql_fallback_replicator.target.secret_probe import ADMIN, KEY_OWNER, KMS_TOO, LIMIT, PAUSE, STEADY, probe

ARN = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-AbC123"
OTHER = "arn:aws:secretsmanager:us-east-1:111122223333:secret:dfr-admin-QwE456"
VALUE = "Wombat-7-never-shown"


def client_error(code: str, message: str = "m", status: int = 400) -> boto_errors.ClientError:
    return boto_errors.ClientError({"Error": {"Code": code, "Message": message},
                                    "ResponseMetadata": {"HTTPStatusCode": status}}, "GetSecretValue")


def denied(reason: str = "because no identity-based policy allows the {} action",
           action: str = "secretsmanager:GetSecretValue") -> boto_errors.ClientError:
    return client_error("AccessDeniedException", "User: arn:aws:sts::111122223333:assumed-role/dfr-host/i-0abc is not "
                        f"authorized to perform: {action} on resource: {ARN} {reason.format(action)}")


class Host:
    """Secrets Manager and a clock: each read takes the next of ``answers`` (None: it passes), the
    last one for good."""

    def __init__(self, answers: Sequence[Optional[Exception]]) -> None:
        self.answers, self.now, self.read, self.clients = list(answers), 0.0, [], 0

    def session(self, region_name: str) -> Any:
        host = self

        class Client:
            def get_secret_value(self, SecretId: str) -> dict[str, str]:  # noqa: N803 - boto3's name
                assert SecretId.split(":")[3] == region_name
                host.read.append(SecretId)
                answer = host.answers.pop(0) if len(host.answers) > 1 else host.answers[0]
                if answer is not None:
                    raise answer
                return {"SecretString": VALUE}

        class Session:
            def client(self, name: str, config: Any) -> Client:
                assert name == "secretsmanager"
                host.clients += 1
                return Client()

        return Session()

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def probe(self, *arns: str, kms: bool = False) -> str:
        return probe(arns or (ARN,), kms=kms, session_factory=self.session, sleep=self.sleep, clock=lambda: self.now)


def test_a_permission_applied_already_costs_one_short_look() -> None:
    host = Host([None])
    assert host.probe() == "steady"
    assert len(host.read) == STEADY and 20 <= host.now <= 35
    assert host.clients == STEADY              # a connection of its own each: another of AWS's servers


def test_a_denial_between_successes_starts_the_count_again() -> None:
    flapping = [None] * (STEADY - 1) + [denied()]
    host = Host([*flapping, denied(), None])
    assert host.probe() == "steady"
    assert len(host.read) == STEADY + 1 + STEADY


def test_one_that_never_settles_is_not_yet_within_its_limit() -> None:
    assert LIMIT < 60 * 2                       # setup_cmd's ssm_run gives a command that long
    for answers in ([denied()], [None, None, denied()] * 1000):
        host = Host(answers)
        assert host.probe() == "not yet"
        assert host.now <= LIMIT + PAUSE


@pytest.mark.parametrize("error, line", [
    (denied("with an explicit deny in a service control policy"), f"refused: a service control policy denies it; {ADMIN}"),
    (denied("with an explicit deny in an identity-based policy"), f"refused: a policy of the role denies it; {ADMIN}"),
    (denied("because no permissions boundary allows the {} action"),
     f"refused: the permissions boundary of the role does not allow it; {ADMIN}"),
    (client_error("AccessDeniedException", "Access to KMS is not allowed"), f"refused: {KEY_OWNER}"),
    (denied(action="kms:Decrypt"), f"refused: {KEY_OWNER}"),
    (client_error("DecryptionFailure"), f"refused: {KEY_OWNER}"),
    (client_error("ResourceNotFoundException"), "unknown: ResourceNotFoundException"),
    (client_error("InvalidRequestException"), "unknown: InvalidRequestException")])
def test_what_no_wait_changes_is_said_at_once(error: Exception, line: str) -> None:
    host = Host([denied(), error])
    assert host.probe() == line
    assert len(host.read) == 2


def test_the_scripts_own_kms_permission_is_waited_for() -> None:
    host = Host([client_error("AccessDeniedException", "Access to KMS is not allowed"), None])
    assert host.probe(kms=True) == "steady"
    assert Host([denied("with an explicit deny in a service control policy")]).probe(kms=True).startswith("refused")


def test_a_key_that_refuses_to_the_end_is_named() -> None:
    """The key's own policy may be why, which no wait changes; not when the secret's denial came last."""
    refused = client_error("AccessDeniedException", "Access to KMS is not allowed")
    assert Host([denied(), refused]).probe(kms=True) == f"not yet{KMS_TOO}"
    assert Host([refused, denied()]).probe(kms=True) == "not yet"


def test_an_outage_is_waited_out_and_then_unknown() -> None:
    outage = boto_errors.EndpointConnectionError(endpoint_url="https://secretsmanager")
    assert Host([outage, None]).probe() == "steady"
    assert Host([outage]).probe() == "unknown: EndpointConnectionError"


def test_every_secret_is_read_once_a_try_in_its_own_region() -> None:
    host = Host([None])
    assert host.probe(ARN, OTHER, ARN) == "steady"
    assert host.read[:4] == [ARN, OTHER, ARN, OTHER] and len(host.read) == 2 * STEADY


def test_the_program_prints_one_line_and_never_the_value(monkeypatch: pytest.MonkeyPatch,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    host = Host([None])
    real = probe
    monkeypatch.setattr(secret_probe, "probe", lambda arns, kms: real(
        arns, kms=kms, session_factory=host.session, sleep=host.sleep, clock=lambda: host.now))
    assert secret_probe.main(["--kms", ARN]) == 0
    shown = capsys.readouterr()
    assert (shown.out, shown.err) == ("steady\n", "") and set(host.read) == {ARN}
