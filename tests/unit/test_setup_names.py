# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The names of what the admin scripts create come from the deployment (D12): a second
deployment in the account gets names of its own, and each fits the limits AWS sets."""

from __future__ import annotations

import dataclasses
import hashlib
import re

import pytest

from dsql_fallback_replicator.cli import setup_names
from dsql_fallback_replicator.cli.setup_names import LEGACY, SetupNames

from .setup_harness import clone_config

ARNS = (
    "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc",
    "arn:aws:kinesis:us-east-1:111122223333:stream/mysql-dsql-migrator-cdc-production-stream-with-a-long-name",
    "arn:aws-cn:kinesis:cn-north-1:111122223333:stream/a",
)

# AWS's limits: an IAM role name 64 characters of [\w+=,.@-], a policy name 128; a CloudFormation
# stack name 128, a letter first, then letters, digits and hyphens; an RDS parameter group name a
# letter first, letters, digits and hyphens, no two hyphens in a row, no hyphen at the end, 255.
IAM_NAME = re.compile(r"[\w+=,.@-]+")
STACK = re.compile(r"[A-Za-z][A-Za-z0-9-]{0,127}")
RDS_GROUP = re.compile(r"[A-Za-z](?:[A-Za-z0-9]|-(?!-))*(?<!-)")


def _names(arn: str) -> SetupNames:
    cfg = clone_config()
    cfg = cfg.model_copy(update={"source": cfg.source.model_copy(update={"kinesis_stream_arn": arn})})
    return setup_names.names(cfg)


def test_the_names_of_the_hands_on_deployment() -> None:
    names = _names(ARNS[0])
    h8 = hashlib.sha256(ARNS[0].encode()).hexdigest()[:8]
    assert names == SetupNames(h8=h8, cdc_role=f"dfr-dsql-cdc-{h8}", cdc_policy=f"dfr-dsql-cdc-kinesis-{h8}",
                               cfn_stack=f"dfr-setup-{h8}", host_policy=f"dsql-fallback-replicator-{h8}",
                               target_policy=f"dsql-fallback-replicator-target-{h8}", parameter_group=f"dfr-{h8}")
    assert names == setup_names.names(clone_config())         # the harness's stream: the same deployment


def test_another_stream_is_another_deployment() -> None:
    first, second = _names(ARNS[0]), _names(ARNS[0].replace("dfr-cdc", "dfr-cdc-2"))
    assert first.h8 != second.h8
    assert {first.cdc_role, first.cdc_policy, first.cfn_stack, first.host_policy, first.target_policy,
            first.parameter_group}.isdisjoint({second.cdc_role, second.cdc_policy, second.cfn_stack,
                                               second.host_policy, second.target_policy, second.parameter_group})


@pytest.mark.parametrize("arn", ARNS)
def test_every_name_fits_aws_s_limits(arn: str) -> None:
    names = _names(arn)
    assert re.fullmatch(r"[0-9a-f]{8}", names.h8)
    assert IAM_NAME.fullmatch(names.cdc_role) and len(names.cdc_role) <= 64
    for policy in (names.cdc_policy, names.host_policy, names.target_policy):
        assert IAM_NAME.fullmatch(policy) and len(policy) <= 128, policy
    assert STACK.fullmatch(names.cfn_stack)
    assert RDS_GROUP.fullmatch(names.parameter_group) and len(names.parameter_group) <= 255


def test_the_legacy_names_are_today_s() -> None:
    """What earlier versions created: a script uses one when it exists and the new one does not."""
    assert vars(LEGACY) == {"cdc_role": "dfr-dsql-cdc", "cdc_policy": "dfr-dsql-cdc-kinesis",
                            "cfn_stack": "dfr-setup", "host_policy": "dsql-fallback-replicator",
                            "parameter_group": "dfr-fallback-target"}


def test_the_security_group_follows_the_clone() -> None:
    """The run line may name another clone (OP22): the script computes the name when it runs."""
    assert SetupNames.SECURITY_GROUP == "dfr-fallback-db-$FALLBACK_CLUSTER"
    assert setup_names.security_group("app-fallback") == "dfr-fallback-db-app-fallback"
    assert "SECURITY_GROUP" not in {f.name for f in dataclasses.fields(SetupNames)}
    longest = setup_names.security_group("a" * 63)        # an Aurora cluster identifier is at most 63
    assert len(longest) <= 255
