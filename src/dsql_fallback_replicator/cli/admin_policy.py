# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr setup admin-policy``: the IAM policy the admin shell's credentials need for this
deployment (other8 of the 2026-12-09 CLI benchmark, D26 of batch D; STYLE rule 44).

Printed, never applied: the JSON document on standard output, a note on standard error. It makes
no AWS call, starts no program and writes no file; an IAM team reads it and attaches it (or what
they make of it) to the admin shell's role.

Every name this deployment has is named exactly, from the configuration and ``setup_names``: the
Kinesis stream, the CDC roles (the ``<h8>`` one and the earlier versions' ``LEGACY`` one, which the
teardown deletes too), the host's role, the parameter group, the original, the clone and its
instance, the setup stack, the DSQL cluster and the host's instance for ``ssm:SendCommand``. A
``*`` stands only where the configuration has no name: the actions IAM gives no resource-level
scope (``Read``), a resource AWS names when it makes it (a CDC stream under the known cluster,
the clone's managed secret under ``rds!``, the final snapshot after the clone's name), what the
original has that the configuration does not name (its writer instance, its parameter groups, its
subnet group, its KMS keys: ``kms:CreateGrant`` only through RDS and for an AWS resource), and the
clone's security group, which is matched by its ``Name`` tag instead. No statement grants a network range: the policy has no ``0.0.0.0/0`` anywhere.

The Sids begin with the step they serve: ``Read`` (every step), ``Prepare`` (the preparation, a new
CDC stream, the CloudFormation form, and the tools' ``ssm:SendCommand``, which every step uses),
``CutOverDay`` (the clone) and ``Teardown`` (the AWS part). A database that exists now
(``target.existing``, batch F's review, F-02) has ``Access`` (the access script) instead of
``CutOverDay``, and no statement that makes, changes, tags or deletes it: its teardown revokes the
one rule the access script recorded, and deletes only what the preparation made. ``OPERATIONS`` maps every ``aws <service>
<operation>`` the admin shell's scripts run to the IAM actions it needs, and ``WHEN`` the actions a
flag adds (a final snapshot, a managed secret, Enhanced Monitoring's role): a test reads every
rendered form and fails on an operation either does not know or the policy lacks.
"""

from __future__ import annotations

import json
import sys
from typing import Any, Optional, TextIO

from ..config.model import ReplicatorConfig
from . import setup_names
from .output import prose_lines

# Off the replicator host there is no instance id or role to read: placeholders the IAM team fills.
INSTANCE_PLACEHOLDER = "<instance-id>"
ROLE_PLACEHOLDER = "<replicator-instance-role>"
# The one document the scripts send to the host.
DOCUMENT = "AWS-RunShellScript"
SIDS = ("Read", "Prepare", "CutOverDay", "Access", "Teardown")
# A database that exists now: its VPC, which the configuration does not name (the access script's
# ingress rule and its revoke are scoped to it, ec2:Vpc).
VPC_PLACEHOLDER = "<the database's VPC>"
# ``--step``: one step's document, whole (the review of batch D, D-UX-12): Read's statements, the
# step's own, and the statements of another step its scripts use too (SHARED), each grant once
# within it. Attached alone it is what that step needs; attached together they overlap, which IAM
# allows. The whole document (no --step) grants each action once, in its first step.
STEPS = {"prepare": "Prepare", "cut-over-day": "CutOverDay", "access": "Access", "teardown": "Teardown"}
# Every step's scripts come through dfr-fetch (ssm:SendCommand on the host and the document); the
# clone's writes the host's target policy (PutRolePolicy on the host's role).
SHARED = {"prepare": (), "cut-over-day": ("PrepareHostCommands", "PrepareHostPolicy"),
          "access": ("PrepareHostCommands", "PrepareHostPolicy", "ReadKmsKeys"),
          "teardown": ("PrepareHostCommands",)}
# IAM's sizes, in characters without whitespace: a managed policy, and every inline policy of a
# role together. The whole document passes the first for an Aurora MySQL target (about 7,200 with
# typical names); Read with Prepare, CutOverDay and Teardown each stay under it at AWS's longest
# names, as managed policies attached together (_once).
SIZE_MANAGED = 6_144
SIZE_INLINE = 10_240

# Every ``aws <service> <operation>`` of the admin shell's scripts and tools, and the actions it
# needs. A helper's call is named as the scripts write it: ``dsql "$1"`` is the preparation's
# ``dsql()`` (list-streams, get-stream, create-stream), ``rds "describe-db-$1s"`` the clone's
# ``rds_get`` (clusters and instances); a waiter is the read it repeats.
OPERATIONS: dict[str, tuple[str, ...]] = {
    "cloudformation delete-stack": ("cloudformation:DeleteStack",),
    # What aws cloudformation deploy calls (the CloudFormation form's comment), and the events read
    # to say why a deployment failed.
    "cloudformation deploy": ("cloudformation:DescribeStacks", "cloudformation:CreateChangeSet",
                              "cloudformation:DescribeChangeSet", "cloudformation:ExecuteChangeSet",
                              "cloudformation:DescribeStackEvents"),
    "cloudformation describe-stacks": ("cloudformation:DescribeStacks",),
    "cloudformation wait stack-delete-complete": ("cloudformation:DescribeStacks",),
    'dsql "$1"': ("dsql:ListStreams", "dsql:GetStream", "dsql:CreateStream"),
    # The CDC stream names the CDC role: DSQL needs it passed.
    "dsql create-stream": ("dsql:CreateStream", "iam:PassRole"),
    "dsql delete-stream": ("dsql:DeleteStream",),
    "dsql get-stream": ("dsql:GetStream",),
    "dsql list-streams": ("dsql:ListStreams",),
    "dsql wait stream-not-exists": ("dsql:GetStream",),
    "ec2 authorize-security-group-ingress": ("ec2:AuthorizeSecurityGroupIngress",),
    # With --tag-specifications: the Name tag is made with the group.
    "ec2 create-security-group": ("ec2:CreateSecurityGroup", "ec2:CreateTags"),
    "ec2 delete-security-group": ("ec2:DeleteSecurityGroup",),
    "ec2 describe-network-interfaces": ("ec2:DescribeNetworkInterfaces",),
    "ec2 describe-security-group-rules": ("ec2:DescribeSecurityGroupRules",),
    "ec2 describe-security-groups": ("ec2:DescribeSecurityGroups",),
    "ec2 revoke-security-group-ingress": ("ec2:RevokeSecurityGroupIngress",),
    "iam create-role": ("iam:CreateRole",),
    "iam delete-role": ("iam:DeleteRole",),
    "iam delete-role-policy": ("iam:DeleteRolePolicy",),
    "iam get-role": ("iam:GetRole",),
    "iam get-role-policy": ("iam:GetRolePolicy",),
    "iam list-attached-role-policies": ("iam:ListAttachedRolePolicies",),
    "iam list-role-policies": ("iam:ListRolePolicies",),
    "iam put-role-policy": ("iam:PutRolePolicy",),
    "iam update-assume-role-policy": ("iam:UpdateAssumeRolePolicy",),
    "kinesis create-stream": ("kinesis:CreateStream",),
    "kinesis delete-stream": ("kinesis:DeleteStream",),
    "kinesis describe-stream-summary": ("kinesis:DescribeStreamSummary",),
    "kinesis increase-stream-retention-period": ("kinesis:IncreaseStreamRetentionPeriod",),
    "kinesis start-stream-encryption": ("kinesis:StartStreamEncryption",),
    "kinesis update-max-record-size": ("kinesis:UpdateMaxRecordSize",),
    "kinesis wait stream-not-exists": ("kinesis:DescribeStream",),
    "kms describe-key": ("kms:DescribeKey",),
    'rds "describe-db-$1s"': ("rds:DescribeDBClusters", "rds:DescribeDBInstances"),
    "rds add-tags-to-resource": ("rds:AddTagsToResource",),
    "rds create-db-cluster-parameter-group": ("rds:CreateDBClusterParameterGroup",),
    "rds create-db-instance": ("rds:CreateDBInstance",),
    "rds create-db-parameter-group": ("rds:CreateDBParameterGroup",),
    "rds delete-db-cluster": ("rds:DeleteDBCluster",),
    "rds delete-db-cluster-parameter-group": ("rds:DeleteDBClusterParameterGroup",),
    "rds delete-db-instance": ("rds:DeleteDBInstance",),
    "rds delete-db-parameter-group": ("rds:DeleteDBParameterGroup",),
    "rds describe-db-cluster-parameter-groups": ("rds:DescribeDBClusterParameterGroups",),
    "rds describe-db-cluster-parameters": ("rds:DescribeDBClusterParameters",),
    "rds describe-db-clusters": ("rds:DescribeDBClusters",),
    "rds describe-db-instances": ("rds:DescribeDBInstances",),
    "rds describe-db-parameter-groups": ("rds:DescribeDBParameterGroups",),
    "rds describe-db-parameters": ("rds:DescribeDBParameters",),
    "rds modify-db-cluster": ("rds:ModifyDBCluster",),
    "rds modify-db-cluster-parameter-group": ("rds:ModifyDBClusterParameterGroup",),
    "rds modify-db-instance": ("rds:ModifyDBInstance",),
    "rds modify-db-parameter-group": ("rds:ModifyDBParameterGroup",),
    "rds restore-db-cluster-to-point-in-time": ("rds:RestoreDBClusterToPointInTime",),
    "rds restore-db-instance-to-point-in-time": ("rds:RestoreDBInstanceToPointInTime",),
    "rds wait db-cluster-deleted": ("rds:DescribeDBClusters",),
    "rds wait db-instance-deleted": ("rds:DescribeDBInstances",),
    "secretsmanager describe-secret": ("secretsmanager:DescribeSecret",),
    "ssm describe-instance-information": ("ssm:DescribeInstanceInformation",),
    "ssm get-command-invocation": ("ssm:GetCommandInvocation",),
    "ssm send-command": ("ssm:SendCommand",),
    "ssm wait command-executed": ("ssm:GetCommandInvocation",),
}
# What a flag of a call adds (``(operation, flag)``), or a flag anywhere in a script (``("",
# flag)``: the clone's create-db-instance takes the writer's settings as an array): RDS asks the
# caller for these as well.
WHEN: dict[tuple[str, str], tuple[str, ...]] = {
    ("rds delete-db-cluster", "--final-db-snapshot-identifier"): ("rds:CreateDBClusterSnapshot",),
    ("rds delete-db-instance", "--final-db-snapshot-identifier"): ("rds:CreateDBSnapshot",),
    # The clone's own admin secret (RDS makes it with the caller's rights; the default KMS key).
    ("rds modify-db-cluster", "--manage-master-user-password"): (
        "secretsmanager:CreateSecret", "secretsmanager:TagResource", "kms:DescribeKey"),
    ("rds modify-db-instance", "--manage-master-user-password"): (
        "secretsmanager:CreateSecret", "secretsmanager:TagResource", "kms:DescribeKey"),
    # The original writer's Enhanced Monitoring role, copied to the clone's instance.
    ("", "--monitoring-role-arn"): ("iam:PassRole",),
    # The original's customer managed KMS key (its storage, which the clone or the restore keeps,
    # and Performance Insights'): RDS asks the caller for a grant on it (CutOverDayKmsGrant).
    ("rds restore-db-cluster-to-point-in-time", "--source-db-cluster-identifier"): ("kms:CreateGrant",),
    ("rds restore-db-instance-to-point-in-time", "--source-db-instance-identifier"): ("kms:CreateGrant",),
    ("", "--performance-insights-kms-key-id"): ("kms:CreateGrant",),
    # The access script's ingress rule, tagged at its creation (dfr:ingress-of, dfr:target).
    ("ec2 authorize-security-group-ingress", "--tag-specifications"): ("ec2:CreateTags",),
    # The target tagged dfr's at its creation (D-SAFE-3): RDS asks for the tagging right too.
    ("rds restore-db-cluster-to-point-in-time", "--tags"): ("rds:AddTagsToResource",),
    ("rds restore-db-instance-to-point-in-time", "--tags"): ("rds:AddTagsToResource",),
}


class _Arns:
    """This deployment's ARNs, from its Kinesis stream's partition, Region and account."""

    def __init__(self, cfg: ReplicatorConfig) -> None:
        from .setup_cmd import Names

        n = Names(cfg)
        self.partition, self.region, self.account = n.partition, n.region, n.account
        self.stream = n.stream_arn
        self.cluster = n.cluster_arn

    def of(self, service: str, resource: str, *, region: bool = True, account: bool = True) -> str:
        return (f"arn:{self.partition}:{service}:{self.region if region else ''}:"
                f"{self.account if account else ''}:{resource}")

    def role(self, name: str) -> str:
        return self.of("iam", f"role/{name}", region=False)

    def rds(self, kind: str, name: str) -> str:
        return self.of("rds", f"{kind}:{name}")


def _statement(sid: str, actions: list[str], resources: list[str],
               condition: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    found: dict[str, Any] = {"Sid": sid, "Effect": "Allow", "Action": sorted(dict.fromkeys(actions)),
                             "Resource": list(dict.fromkeys(resources)) if len(set(resources)) > 1 else resources[0]}
    if condition:
        found["Condition"] = condition
    return found


def clone_kind(cfg: ReplicatorConfig) -> str:
    """``cluster`` for an Aurora clone (and an RDS Multi-AZ DB cluster's teardown), ``instance``
    for a restored RDS instance (the clone's script on platform rds)."""
    from .setup_forms import _clone_kind

    return _clone_kind(cfg)


def names(cfg: ReplicatorConfig) -> tuple[str, str]:
    """The original and the clone, as the scripts name them: ``target.clone_of`` and the first
    label of ``target.host`` (the clone script's defaults), or the scripts' placeholders. A database
    that exists now is neither: its name twice (``target.existing``)."""
    from .setup_cmd import _fallback_name

    if cfg.target.existing is not None:
        return cfg.target.existing, cfg.target.existing
    rds = cfg.target.platform == "rds"
    original = cfg.target.clone_of or ("<original-instance>" if rds else "<original-cluster>")
    return original, _fallback_name(cfg)


def policy(cfg: ReplicatorConfig, *, instance_id: Optional[str] = None,
           host_role: Optional[str] = None, step: Optional[str] = None) -> dict[str, Any]:
    """The admin shell's policy for this deployment (D26). ``instance_id`` and ``host_role``: the
    replicator host's, read on it (instance metadata); placeholders off it. ``step`` (``STEPS``):
    that step's document alone, whole (``SHARED``)."""
    statements = _all(cfg, instance_id=instance_id, host_role=host_role)
    if step is not None:
        lead = STEPS[_step(cfg, step)]
        statements = [statement for statement in statements if statement["Sid"].startswith(("Read", lead))
                      or statement["Sid"] in SHARED[step]]
    return {"Version": "2012-10-17", "Statement": _once(statements)}


def steps(cfg: ReplicatorConfig) -> list[str]:
    """This mode's steps: access for a database that exists now, cut-over-day for a clone."""
    return [step for step in STEPS if step != ("cut-over-day" if cfg.target.existing is not None else "access")]


def _step(cfg: ReplicatorConfig, step: str) -> str:
    """``step``, refused where it is not this mode's: a database that exists now has no clone, and
    one dfr makes no access script."""
    from ..errors import ConfigError

    existing = cfg.target.existing is not None
    if step == ("cut-over-day" if existing else "access"):
        other = "access" if existing else "cut-over-day"
        raise ConfigError(f"--step {step} is not this deployment's: target."
                          f"{'existing' if existing else 'clone_of'} is set",
                          action=f"print the step {other} instead", commands=())
    return step


def _all(cfg: ReplicatorConfig, *, instance_id: Optional[str], host_role: Optional[str]) -> list[dict[str, Any]]:
    """Every step's statements, in their order, each step's whole (``_once`` not applied)."""
    a = _Arns(cfg)
    n = setup_names.names(cfg)
    legacy = setup_names.LEGACY
    original, clone = names(cfg)
    rds = cfg.target.platform == "rds"
    mysql = cfg.target.engine == "aurora-mysql"
    cdc_roles = [a.role(n.cdc_role), a.role(legacy.cdc_role)]
    host = a.role(host_role or ROLE_PLACEHOLDER)
    streams = f"{a.cluster}/stream/*"
    # The clone's parameter group: Aurora's is a cluster's (cluster-pg), RDS's an instance's (pg).
    pg_kind = "pg" if rds else "cluster-pg"
    groups = [a.rds(pg_kind, n.parameter_group), a.rds(pg_kind, legacy.parameter_group)]
    group_word = "DBParameterGroup" if rds else "DBClusterParameterGroup"
    security_group = setup_names.security_group(clone)
    stacks = [a.of("cloudformation", f"stack/{n.cfn_stack}/*"), a.of("cloudformation", f"stack/{legacy.cfn_stack}/*")]
    statements: list[dict[str, Any]] = [
        # The actions IAM gives no resource-level scope.
        _statement("Read", ["ec2:DescribeSecurityGroups", "ec2:DescribeNetworkInterfaces",
                            "ssm:DescribeInstanceInformation", "ssm:GetCommandInvocation"], ["*"]),
        # The Kinesis stream's key (alias/aws/kinesis, or a key of yours), and the default key of the
        # clone's managed secret (aws/secretsmanager): the configuration names neither.
        _statement("ReadKmsKeys", ["kms:DescribeKey"], [a.of("kms", "key/*")]),
        # Every script comes from the host through Session Manager (dfr-fetch), and the clone's
        # script writes the host's configuration so: this instance, this document only.
        _statement("PrepareHostCommands", ["ssm:SendCommand"],
                   [a.of("ec2", f"instance/{instance_id or INSTANCE_PLACEHOLDER}"),
                    a.of("ssm", f"document/{DOCUMENT}", account=False)]),
        _statement("PrepareKinesisStream",
                   ["kinesis:DescribeStreamSummary", "kinesis:CreateStream", "kinesis:IncreaseStreamRetentionPeriod",
                    "kinesis:StartStreamEncryption", "kinesis:UpdateMaxRecordSize"], [a.stream]),
        # A CDC stream's id is AWS's, made with it: under this cluster only. DeleteStream: a new CDC
        # stream (dfr setup stream) deletes the FAILED one it replaces.
        _statement("PrepareCdcStream", ["dsql:ListStreams", "dsql:GetStream", "dsql:CreateStream", "dsql:DeleteStream"],
                   [a.cluster, streams]),
        # The preparation makes and changes the deployment's CDC role only; a new CDC stream may
        # pass an earlier version's (dfr setup stream: the newest stream's role), which it reads
        # as the teardown does (TeardownCdcRole).
        _statement("PrepareCdcRole", ["iam:GetRole", "iam:CreateRole", "iam:UpdateAssumeRolePolicy",
                                      "iam:GetRolePolicy", "iam:PutRolePolicy"], cdc_roles[:1]),
        _statement("PreparePassCdcRole", ["iam:PassRole"], cdc_roles,
                   {"StringEquals": {"iam:PassedToService": "dsql.amazonaws.com"}}),
        # The host's base policy (the preparation) and its target policy (the clone's script).
        _statement("PrepareHostPolicy", ["iam:GetRolePolicy", "iam:PutRolePolicy"], [host]),
        # The CloudFormation form only (aws cloudformation deploy), on its stack.
        _statement("PrepareSetupStack", list(OPERATIONS["cloudformation deploy"]), stacks[:1]),
    ]
    existing = cfg.target.existing
    if existing is not None:
        # No parameter group is made for a database dfr did not make (NC-15), no clone is: the
        # access script, then a teardown that revokes its rule only (F-02).
        statements += _access(a, cfg, existing=existing)
        statements += _teardown_existing(a, cfg, groups=groups[:1] if mysql else [], group_word=group_word,
                                         cdc_roles=cdc_roles, host=host, streams=streams, stacks=stacks)
        return statements
    if mysql:
        # The target's parameter group, a copy of the original's settings: the original's group is
        # read (its name is the original's, not the configuration's), only dfr's is made or changed.
        statements += [
            # The original's own group is named by the original: read for it (a step's document
            # alone needs it; the review of batch D, D-UX-12).
            _statement("PrepareReadOriginal", [f"rds:DescribeDB{'Instances' if rds else 'Clusters'}"],
                       [a.rds("db" if rds else "cluster", original)]),
            _statement("PrepareReadOriginalGroups",
                       [f"rds:Describe{group_word}s", f"rds:Describe{'DB' if rds else 'DBCluster'}Parameters"],
                       [a.rds(pg_kind, "*")]),
            _statement("PrepareParameterGroup", [f"rds:Create{group_word}", f"rds:Modify{group_word}"],
                       groups[:1]),
        ]
    statements += _cut_over_day(a, cfg, original=original, clone=clone, groups=groups if mysql else [],
                                security_group=security_group)
    statements += _teardown(a, cfg, clone=clone, groups=groups if mysql else [], group_word=group_word,
                            cdc_roles=cdc_roles, host=host, streams=streams, stacks=stacks,
                            security_group=security_group)
    return statements


def _resources(statement: dict[str, Any]) -> set[str]:
    found = statement["Resource"]
    return {found} if isinstance(found, str) else set(found)


def _once(statements: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Each grant once, in the first step that needs it: an action an earlier statement already
    allows on the same resources (or more), under the same condition, is left out of a later one,
    and a statement left with none goes (about 700 characters fewer). So a step's statements are
    not the step's whole policy: split at the steps, the parts are attached together."""
    kept: list[dict[str, Any]] = []
    for statement in statements:
        resources, condition = _resources(statement), statement.get("Condition")
        actions = [action for action in statement["Action"]
                   if not any(action in earlier["Action"] and earlier.get("Condition") == condition
                              and resources <= _resources(earlier) for earlier in kept)]
        if actions:
            kept.append({**statement, "Action": actions})
    return kept


def _cut_over_day(a: _Arns, cfg: ReplicatorConfig, *, original: str, clone: str, groups: list[str],
                  security_group: str) -> list[dict[str, Any]]:
    """The clone's script: the clone from the original, its instance, its tags, its own admin
    secret, its security group, the host's target policy (``PrepareHostPolicy``)."""
    rds = cfg.target.platform == "rds"
    found: list[dict[str, Any]] = []
    if rds:
        found += [
            _statement("CutOverDayReadDatabases", ["rds:DescribeDBInstances"],
                       [a.rds("db", original), a.rds("db", clone)]),
            # The original's subnet group and option group come with the restore: the
            # configuration names neither.
            _statement("CutOverDayRestore", ["rds:RestoreDBInstanceToPointInTime"],
                       [a.rds("db", original), a.rds("db", clone), *groups, a.rds("subgrp", "*"),
                        a.rds("og", "*")]),
            _statement("CutOverDayClone", ["rds:ModifyDBInstance", "rds:AddTagsToResource"], [a.rds("db", clone)]),
        ]
        if clone_kind(cfg) == "cluster":
            # A Multi-AZ DB cluster's endpoint (.cluster-): the clone's script reads it and gives it
            # its own admin secret as a cluster (the step's document alone needs it: D-UX-12).
            found.append(_statement("CutOverDayCluster", ["rds:DescribeDBClusters", "rds:ModifyDBCluster"],
                                    [a.rds("cluster", clone)]))
        if groups:
            found.append(_statement("CutOverDayParameterGroup", ["rds:DescribeDBParameterGroups"], groups))
    else:
        member = f"{clone}-1"
        found += [
            _statement("CutOverDayReadClusters", ["rds:DescribeDBClusters"],
                       [a.rds("cluster", original), a.rds("cluster", clone)]),
            # The original's writer instance is read for its settings: its name is AWS's.
            _statement("CutOverDayReadInstances", ["rds:DescribeDBInstances"], [a.rds("db", "*")]),
            _statement("CutOverDayRestore", ["rds:RestoreDBClusterToPointInTime"],
                       [a.rds("cluster", original), a.rds("cluster", clone), *groups, a.rds("subgrp", "*")]),
            # The writer's DB parameter group, when it is not a default one, is the original's.
            _statement("CutOverDayInstance", ["rds:CreateDBInstance"],
                       [a.rds("db", member), a.rds("cluster", clone), a.rds("pg", "*")]),
            _statement("CutOverDayClone", ["rds:ModifyDBCluster", "rds:AddTagsToResource"],
                       [a.rds("cluster", clone), a.rds("db", member)]),
            # The writer's Enhanced Monitoring role, if it has one: the original's, to RDS only.
            _statement("CutOverDayMonitoringRole", ["iam:PassRole"], [a.role("*")],
                       {"StringEquals": {"iam:PassedToService": "monitoring.rds.amazonaws.com"}}),
        ]
        if groups:
            found.append(_statement("CutOverDayParameterGroup", ["rds:DescribeDBClusterParameterGroups"], groups))
    found += [
        # An original encrypted with a customer managed key, or whose Performance Insights uses one:
        # RDS creates a grant on it for the clone with the caller's rights (the RDS encryption
        # documentation; the review of batch D, D-SAFE-6 and D-C5, not tried against AWS here).
        # Through RDS only, and only for an AWS resource: a grant to no person.
        _statement("CutOverDayKmsGrant", ["kms:CreateGrant"], [a.of("kms", "key/*")],
                   {"StringEquals": {"kms:ViaService": f"rds.{a.region}.amazonaws.com"},
                    "Bool": {"kms:GrantIsForAWSResource": "true"}}),
        # Its retention, read again for the cut over time's check.
        _statement("CutOverDayKinesisStream", ["kinesis:DescribeStreamSummary"], [a.stream]),
        # The clone's own admin secret, which RDS makes with the caller's rights (rds!<id>).
        _statement("CutOverDayCloneSecret", ["secretsmanager:CreateSecret", "secretsmanager:TagResource"],
                   [a.of("secretsmanager", "secret:rds!*")]),
        # Its own security group, when the original's do not let the host in: made with its Name tag
        # in the VPC the clone is in, opened to the host's groups only (no CIDR range).
        _statement("CutOverDaySecurityGroupVpc", ["ec2:CreateSecurityGroup"], [a.of("ec2", "vpc/*")]),
        _statement("CutOverDaySecurityGroup", ["ec2:CreateSecurityGroup"], [a.of("ec2", "security-group/*")],
                   {"StringEquals": {"aws:RequestTag/Name": security_group}}),
        _statement("CutOverDaySecurityGroupTag", ["ec2:CreateTags"], [a.of("ec2", "security-group/*")],
                   {"StringEquals": {"ec2:CreateAction": "CreateSecurityGroup"}}),
        _statement("CutOverDaySecurityGroupIngress", ["ec2:AuthorizeSecurityGroupIngress"],
                   [a.of("ec2", "security-group/*")], {"StringEquals": {"ec2:ResourceTag/Name": security_group}}),
    ]
    return found


def _teardown(a: _Arns, cfg: ReplicatorConfig, *, clone: str, groups: list[str], group_word: str,
              cdc_roles: list[str], host: str, streams: str, stacks: list[str],
              security_group: str) -> list[dict[str, Any]]:
    """The AWS part of a teardown: what the preparation and the clone made, and nothing else. The
    deletes name the clone, its instance and dfr's parameter groups only."""
    instance = clone_kind(cfg) == "instance"
    found: list[dict[str, Any]] = [
        _statement("TeardownKinesisStream", ["kinesis:DescribeStreamSummary", "kinesis:DescribeStream",
                                             "kinesis:DeleteStream"], [a.stream]),
        _statement("TeardownCdcStream", ["dsql:ListStreams", "dsql:GetStream", "dsql:DeleteStream"], [a.cluster, streams]),
        _statement("TeardownSetupStack", ["cloudformation:DescribeStacks", "cloudformation:DeleteStack"], stacks),
        _statement("TeardownCdcRole", ["iam:GetRole", "iam:GetRolePolicy", "iam:ListRolePolicies",
                                       "iam:ListAttachedRolePolicies", "iam:DeleteRolePolicy", "iam:DeleteRole"],
                   cdc_roles),
        _statement("TeardownHostPolicies", ["iam:GetRolePolicy", "iam:DeleteRolePolicy"], [host]),
    ]
    if instance:
        found += [
            _statement("TeardownReadClone", ["rds:DescribeDBInstances"], [a.rds("db", clone)]),
            # Only after delete was typed, and only a clone tagged as this original's fallback.
            _statement("TeardownClone", ["rds:ModifyDBInstance", "rds:DeleteDBInstance", "rds:CreateDBSnapshot"],
                       [a.rds("db", clone), a.rds("snapshot", f"{clone}-dfr-final-*")]),
        ]
    else:
        member = f"{clone}-1"
        found += [
            _statement("TeardownReadClone", ["rds:DescribeDBClusters"], [a.rds("cluster", clone)]),
            _statement("TeardownClone", ["rds:ModifyDBCluster", "rds:DeleteDBCluster", "rds:CreateDBClusterSnapshot"],
                       [a.rds("cluster", clone), a.rds("cluster-snapshot", f"{clone}-dfr-final-*")]),
            _statement("TeardownCloneInstance", ["rds:DescribeDBInstances", "rds:DeleteDBInstance"],
                       [a.rds("db", member)]),
        ]
    found.append(_statement("TeardownSecurityGroup", ["ec2:DeleteSecurityGroup"], [a.of("ec2", "security-group/*")],
                            {"StringEquals": {"ec2:ResourceTag/Name": security_group}}))
    if groups:
        found.append(_statement("TeardownParameterGroup", [f"rds:Describe{group_word}s", f"rds:Delete{group_word}"],
                                groups))
    return found


def _vpc_scoped(a: _Arns) -> dict[str, Any]:
    return {"StringEquals": {"ec2:Vpc": a.of("ec2", f"vpc/{VPC_PLACEHOLDER}")}}


def _access_rule(a: _Arns, cfg: ReplicatorConfig) -> tuple[list[str], Optional[dict[str, Any]]]:
    """The group of the recorded rule (``target.access``), exactly; else a group in the database's
    VPC (a placeholder: the configuration does not name it)."""
    recorded = cfg.target.access.ingress_group if cfg.target.access is not None else None
    if recorded:
        return [a.of("ec2", f"security-group/{recorded}")], None
    return [a.of("ec2", "security-group/*")], _vpc_scoped(a)


def _access(a: _Arns, cfg: ReplicatorConfig, *, existing: str) -> list[dict[str, Any]]:
    """The access script (``./dfr-run access``): it reads the database, its groups and what else
    uses them (every instance and cluster: a list, so ``*``), the configured secrets (describe,
    never their value) and the rules; with ``INGRESS_GROUP=`` it adds one tagged rule, in the
    database's VPC, and revokes the recorded one a new rule replaced. No RDS write (NC-29)."""
    from .setup_cmd import _secret_arns

    rule_groups, condition = _access_rule(a, cfg)
    found = [
        _statement("AccessReadDatabases", ["rds:DescribeDBClusters", "rds:DescribeDBInstances"],
                   [a.rds("cluster", "*"), a.rds("db", "*")]),
        _statement("AccessReadRules", ["ec2:DescribeSecurityGroupRules"], ["*"]),
    ]
    secrets = _secret_arns(cfg)
    if secrets:
        found.append(_statement("AccessReadSecrets", ["secretsmanager:DescribeSecret"], secrets))
    found += [
        _statement("AccessIngress", ["ec2:AuthorizeSecurityGroupIngress"],
                   [a.of("ec2", "security-group/*"), a.of("ec2", "security-group-rule/*")], _vpc_scoped(a)),
        _statement("AccessIngressTag", ["ec2:CreateTags"], [a.of("ec2", "security-group-rule/*")],
                   {"StringEquals": {"ec2:CreateAction": "AuthorizeSecurityGroupIngress"}}),
        _statement("AccessRevoke", ["ec2:RevokeSecurityGroupIngress"], rule_groups, condition),
    ]
    return found


def _teardown_existing(a: _Arns, cfg: ReplicatorConfig, *, groups: list[str], group_word: str,
                       cdc_roles: list[str], host: str, streams: str, stacks: list[str]) -> list[dict[str, Any]]:
    """The AWS part of the teardown of a database that exists now: what the preparation made, and
    the one rule the access script recorded, by its id. It never deletes, stops or changes the
    database (NC-42): dfr's own parameter group (``dfr-<h8>``) only, never the legacy one."""
    rule_groups, condition = _access_rule(a, cfg)
    found = [statement for statement in _teardown(a, cfg, clone="", groups=[], group_word=group_word,
                                                  cdc_roles=cdc_roles, host=host, streams=streams, stacks=stacks,
                                                  security_group="")
             if not statement["Sid"].startswith(("TeardownReadClone", "TeardownClone", "TeardownSecurityGroup"))]
    found += [_statement("TeardownReadRules", ["ec2:DescribeSecurityGroupRules"], ["*"]),
              _statement("TeardownAccessRule", ["ec2:RevokeSecurityGroupIngress"], rule_groups, condition)]
    if groups:
        # Whether a database uses it still: a list (every instance or cluster).
        found += [_statement("TeardownReadDatabases", ["rds:DescribeDBClusters", "rds:DescribeDBInstances"],
                             [a.rds("cluster", "*"), a.rds("db", "*")]),
                  _statement("TeardownParameterGroup", [f"rds:Describe{group_word}s", f"rds:Delete{group_word}"],
                             groups)]
    return found


def size(document: dict[str, Any]) -> int:
    """The document's size as IAM counts it: its characters, whitespace not counted."""
    return len(json.dumps(document, separators=(",", ":")))


def placeholders(cfg: ReplicatorConfig, *, instance_id: Optional[str], host_role: Optional[str]) -> list[str]:
    """The names the policy could not fill in, as it writes them."""
    original, clone = names(cfg)
    if cfg.target.existing is not None:
        vpc = VPC_PLACEHOLDER in json.dumps(policy(cfg, instance_id=instance_id, host_role=host_role))
        return [name for name, missing in ((INSTANCE_PLACEHOLDER, instance_id is None),
                                           (ROLE_PLACEHOLDER, host_role is None), (VPC_PLACEHOLDER, vpc))
                if missing]
    return [name for name, missing in ((INSTANCE_PLACEHOLDER, instance_id is None),
                                       (ROLE_PLACEHOLDER, host_role is None),
                                       (original, original.startswith("<")), (clone, clone.startswith("<")))
            if missing]


def note_lines(cfg: ReplicatorConfig, *, instance_id: Optional[str], host_role: Optional[str],
               step: Optional[str] = None) -> list[str]:
    """What standard error says: whose policy it is (one step's, with ``step``), that it is never
    applied, its size against a managed policy's, and each placeholder in it."""
    from .setup_cmd import Names

    _, clone = names(cfg)
    whose = f"the admin policy of the step {step}" if step else "the admin policy"
    target = (f"clone {clone}" if cfg.target.existing is None else
              f"{cfg.target.existing}, a database dfr did not make: nothing on it changes but one ingress rule")
    lines = prose_lines(f"{whose} for this deployment (Kinesis stream {Names(cfg).stream}, {target}): "
                        "printed, never applied; hand it to your IAM team (runbook, The admin shell's policy)",
                        indent=0, hang=2, width=76)
    characters = size(policy(cfg, instance_id=instance_id, host_role=host_role, step=step))
    if characters > SIZE_MANAGED:
        lines += prose_lines(f"! {characters:,} characters, more than a managed policy holds ({SIZE_MANAGED:,}): "
                             f"attach it inline (up to {SIZE_INLINE:,}), or one managed policy a step, each whole "
                             f"with --step ({', '.join(steps(cfg))}: each holds the reads and what it uses of the "
                             "others)", indent=0, hang=2, width=76)
    missing = placeholders(cfg, instance_id=instance_id, host_role=host_role)
    if missing:
        names_ = ", ".join(missing)
        lines += prose_lines(f"! {names_} {'is a placeholder' if len(missing) == 1 else 'are placeholders'}: "
                             "run it on the replicator host, with its configuration, for the names",
                             indent=0, hang=2, width=76)
    return lines


def run(cfg: ReplicatorConfig, *, instance_id: Optional[str], host_role: Optional[str],
        stdout: Optional[TextIO] = None, stderr: Optional[TextIO] = None, step: Optional[str] = None) -> int:
    """Print the policy (2-space JSON), or one step's (``step``), and the note. Nothing is sent
    anywhere."""
    stdout, stderr = stdout or sys.stdout, stderr or sys.stderr
    stdout.write(json.dumps(policy(cfg, instance_id=instance_id, host_role=host_role, step=step), indent=2) + "\n")
    stdout.flush()
    stderr.write("\n".join(note_lines(cfg, instance_id=instance_id, host_role=host_role, step=step)) + "\n")
    return 0


__all__ = ["DOCUMENT", "INSTANCE_PLACEHOLDER", "OPERATIONS", "ROLE_PLACEHOLDER", "SHARED", "SIDS", "SIZE_INLINE",
           "SIZE_MANAGED", "STEPS", "VPC_PLACEHOLDER", "WHEN", "clone_kind", "names", "note_lines", "placeholders",
           "policy", "run", "size", "steps"]
