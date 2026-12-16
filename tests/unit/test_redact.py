# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import pytest

from dsql_fallback_replicator import redact as redact_mod
from dsql_fallback_replicator.redact import MASK, redact, remember


@pytest.mark.parametrize(
    ("text", "secret"),
    [
        ("host=db port=5432 password=hunter2 dbname=app", "hunter2"),
        ("host=db password='hunter 2' dbname=app", "hunter 2"),
        ("postgresql://dfr:hunter2@db:5432/app", "hunter2"),
        ("mysql+connector://dfr:p%40ss@db/app", "p%40ss"),
        ('{"username": "dfr", "password": "hun\\"ter2"}', 'hun\\"ter2'),
        ("{'SecretString': '{\"password\":\"x\"}'}", "password\":\"x"),
        ('"aws_secret_access_key": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"', "wJalrXUtnFEMI"),
        ("password: hunter2", "hunter2"),
        ("token=abc.def.ghi&other=1", "abc.def.ghi"),
        (
            "db.cluster-x.rds.amazonaws.com:5432/?Action=connect&DBUser=dfr&X-Amz-Algorithm=AWS4-HMAC-SHA256"
            "&X-Amz-Credential=ASIAEXAMPLE%2F20261101%2Fap-northeast-2%2Frds-db%2Faws4_request"
            "&X-Amz-Date=20261101T000000Z&X-Amz-SignedHeaders=host&X-Amz-Security-Token=IQoJb3JpZ2luX2VjEXAMPLE"
            "&X-Amz-Signature=0123456789abcdef",
            "IQoJb3JpZ2luX2VjEXAMPLE",
        ),
        ("X-Amz-Signature=0123456789abcdef", "0123456789abcdef"),
        ("access key AKIAIOSFODNN7EXAMPLE used", "IOSFODNN7EXAMPLE"),
        # Lines of the service's environment file (password_env), wherever they might be echoed.
        ("DFR_TARGET_PASSWORD=hunter2", "hunter2"),
        ("env: DFR_ADMIN_PASSWORD='hunter 2'", "hunter 2"),
        ('DB_PASSWD="hunter2"', "hunter2"),
        ("AWS_SESSION_TOKEN=IQoJb3JpZ2luX2Vj", "IQoJb3JpZ2luX2Vj"),
        ("AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "wJalrXUtnFEMI"),
    ],
)
def test_secrets_are_masked(text: str, secret: str) -> None:
    out = redact(text)
    assert secret not in out
    assert "***" in out or "****" in out


def test_presigned_token_keeps_non_secret_parts() -> None:
    out = redact("Action=connect&DBUser=dfr&X-Amz-Credential=ASIAX%2Fscope&X-Amz-Signature=abc")
    assert "DBUser=dfr" in out and "Action=connect" in out


@pytest.mark.parametrize(
    "text",
    [
        "secret_arn: arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run",
        "Access denied for user 'dfr'@'10.0.0.1' (using password: YES)",
        "source.cluster_id: required value is missing",
        "tokens processed: 42",
        "target.credentials.password_env: DFR_TARGET_PASSWORD",
        "--set target.credentials.password_env=DFR_TARGET_PASSWORD",
        "environment variable DFR_TARGET_PASSWORD is not set",
    ],
)
def test_non_secrets_are_unchanged(text: str) -> None:
    assert redact(text) == text


def test_a_remembered_value_is_masked_wherever_it_appears() -> None:
    """The patterns stop at a space or ; in an unquoted password and need a key they know; a value
    the process resolved is masked anywhere, also as JSON and repr() write it."""
    password = "Wombat-7$q;z 'x\"y"
    assert redact(f"password={password}") != f"password={MASK}"          # the pattern alone leaves the end
    remember(password)
    for text in (f"password={password}", f"PGPASSWORD={password} psql", f"value {password!r} refused",
                 '{"msg": "conninfo: ' + password.replace('"', '\\"') + '"}'):
        out = redact(text)
        assert "Wombat" not in out and "q;z" not in out and MASK in out, out


def test_short_values_are_not_remembered_and_old_ones_go() -> None:
    remember("hunter2")                                                  # 7 characters: an ordinary word
    assert redact("hunter2 hunted") == "hunter2 hunted"
    for n in range(40):
        remember(f"rotated-password-{n:02d}")
    assert redact("rotated-password-39") == MASK
    assert redact("rotated-password-00") == "rotated-password-00"        # the oldest went
    assert len(redact_mod._remembered) <= 32
