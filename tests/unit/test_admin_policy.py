# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr setup admin-policy`` (other8 of the 2026-12-09 CLI benchmark, D26 of batch D, STYLE rule
44): the admin shell's IAM policy for this deployment, printed and never applied.

Every ``aws`` call of every form the admin shell runs (the preparation, the clone, the stream, the
AWS part of a teardown in each state of its record, the CloudFormation form's deploy and the
tools) is read out of the rendered scripts and must be one ``admin_policy.OPERATIONS`` knows, with
every action it needs (and ``WHEN``'s, for a flag) granted. The grants name this deployment's
resources: a ``*`` only where the configuration has no name (the list is pinned here, so a new one
needs its decision), no network range, a passed role only to its service, and the deletes on what
dfr made alone."""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import admin_policy, setup_cmd, setup_names
from dsql_fallback_replicator.config.model import ReplicatorConfig

from .setup_harness import INSTANCE, SERVICE_CONFIG, clone_config, host_setup
from .test_setup_scripts import LONG_ROLE, MATRIX, WIRE_VALUES, _large, _scripts, _wire

SERVICES = r"(cloudformation|dsql|ec2|iam|kinesis|kms|rds|secretsmanager|sns|ssm|sts)"
# A service and its operation as the scripts write them: aws rds ..., a helper's (remove "..." rds
# delete-db-cluster ...), a waiter, or a quoted one (dsql "$1", rds "describe-db-$1s").
# A variable's name ($kms) is not a service.
CALL = re.compile(r"(?:^|[^A-Za-z0-9_.$-])" + SERVICES + r"\s+((?:wait\s+)?\"?[a-z$][a-z0-9$-]*\"?)")
GROUPS = ["sg-0aaa1111bbbb2222c", "sg-0ddd3333eeee4444f"]
HELPER = 'rds "describe-db-$1s"'
RDS_HOST = "app-fallback.c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"

HOST_ROLE = "dfr-host"
ARN = "arn:aws:{service}:ap-northeast-2:111122223333:{resource}"


def _statements(document: dict[str, Any]) -> list[dict[str, Any]]:
    return list(document["Statement"])


def _resources(statement: dict[str, Any]) -> list[str]:
    found = statement["Resource"]
    return [found] if isinstance(found, str) else list(found)


def _granted(document: dict[str, Any]) -> set[str]:
    return {action for statement in _statements(document) for action in statement["Action"]}


def _calls(text: str) -> list[tuple[str, str]]:
    """Each ``(operation, its words)`` of a script, comments left out: a line continued with ``\\``
    is one line, and a line with two calls (``remove ... -- rds wait ...``) gives each the words
    up to the next."""
    lines = re.sub(r"\\\n", " ", text).splitlines()
    found = []
    for line in lines:
        # A comment, or a function's locals (the access script's "local name kms arn ..."): no call.
        if line.lstrip().startswith(("#", "local ")):
            continue
        matches = list(CALL.finditer(line))
        for at, match in enumerate(matches):
            end = matches[at + 1].start() if at + 1 < len(matches) else len(line)
            found.append((f"{match[1]} {match[2]}", line[match.start():end]))
    return found


def _needed(text: str) -> dict[str, set[str]]:
    """Each action a script needs, with the operations that need it. An operation OPERATIONS does
    not know fails, named."""
    found: dict[str, set[str]] = {}
    for operation, words in _calls(text):
        assert operation in admin_policy.OPERATIONS, f"an aws call the admin policy does not know: {operation}"
        actions = list(admin_policy.OPERATIONS[operation])
        if operation == HELPER:
            # The clone's rds_get KIND: the reads of the kinds it is called with.
            actions = [f"rds:DescribeDB{kind.capitalize()}s" for kind in set(re.findall(r"\brds_get (\w+)", text))]
            assert set(actions) <= set(admin_policy.OPERATIONS[HELPER]), actions
        actions += [action for (op, flag), more in admin_policy.WHEN.items() if op == operation and flag in words
                    for action in more]
        for action in actions:
            found.setdefault(action, set()).add(operation)
    for (op, flag), more in admin_policy.WHEN.items():
        if not op and flag in text:
            for action in more:
                found.setdefault(action, set()).add(flag)
    return found


def _every_form(cfg: ReplicatorConfig, label: str, role: str) -> dict[str, str]:
    """The scripts the admin shell runs for ``cfg``, and the tools that fetch and run them."""
    scripts = _scripts(cfg, label, role, GROUPS)
    region = setup_cmd.Names(cfg).region
    scripts["dfr-fetch"] = setup_cmd.fetch_script(INSTANCE, region)
    scripts["dfr-fetch, a rehearsal's"] = setup_cmd.fetch_script(INSTANCE, region, "rehearsal")
    scripts["dfr-run"] = setup_cmd.run_script()
    return scripts


def _configs() -> list[tuple[str, ReplicatorConfig]]:
    found = [(f"{engine} {platform} {variant}", _large(engine, platform, variant))
             for engine, platform, variant in MATRIX]
    found += [(f"wire {engine} {platform} {variant}", _wire(engine, platform, variant))
              for engine, platform, variant in MATRIX]
    # An RDS Multi-AZ DB cluster's (its endpoint has .cluster-): the teardown deletes a cluster.
    found += [(f"{engine} rds multi-az", _multi_az(engine)) for engine in ("aurora-mysql", "aurora-postgresql")]
    return found


def _multi_az(engine: str) -> ReplicatorConfig:
    document = _large(engine, "rds", "secret").model_dump(mode="json", exclude_none=True)
    document["target"]["host"] = "ecommerce-production-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
    return ReplicatorConfig.model_validate(document)


CONFIGS = _configs()


@pytest.mark.parametrize("label, cfg", CONFIGS, ids=[label for label, _ in CONFIGS])
def test_every_aws_call_of_every_form_is_granted(label: str, cfg: ReplicatorConfig) -> None:
    document = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=LONG_ROLE)
    granted = _granted(document)
    for form, text in _every_form(cfg, SERVICE_CONFIG, LONG_ROLE).items():
        missing = {action: sorted(by) for action, by in _needed(text).items() if action not in granted}
        assert not missing, f"{form}: {missing}"
    # The CloudFormation form names its one call in a comment: what aws cloudformation deploy calls.
    template = setup_cmd.render(cfg, "cloudformation", SERVICE_CONFIG)
    assert "aws cloudformation deploy" in template
    assert set(admin_policy.OPERATIONS["cloudformation deploy"]) <= granted


def test_the_scripts_call_every_operation_the_policy_knows() -> None:
    """OPERATIONS names no call the scripts no longer make (the CloudFormation form's deploy is
    its comment's)."""
    called = {operation for _, cfg in CONFIGS[:len(MATRIX)]
              for text in _every_form(cfg, SERVICE_CONFIG, LONG_ROLE).values() for operation, _ in _calls(text)}
    # The access script's and the existing teardown's (target.existing).
    called |= {operation for _, cfg, _ in EXISTING_CONFIGS for text in _existing_forms(cfg).values()
               for operation, _ in _calls(text)}
    assert set(admin_policy.OPERATIONS) - called == {"cloudformation deploy"}


@pytest.mark.parametrize("label, cfg", CONFIGS, ids=[label for label, _ in CONFIGS])
def test_the_policy_is_allow_statements_whose_sids_name_their_step(label: str, cfg: ReplicatorConfig) -> None:
    document = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=LONG_ROLE)
    assert set(document) == {"Version", "Statement"} and document["Version"] == "2012-10-17"
    sids = [statement["Sid"] for statement in _statements(document)]
    assert len(sids) == len(set(sids)) and all(re.fullmatch(r"[A-Za-z0-9]+", sid) for sid in sids)
    assert all(sid.startswith(admin_policy.SIDS) for sid in sids), sids
    for statement in _statements(document):
        assert set(statement) <= {"Sid", "Effect", "Action", "Resource", "Condition"}, statement["Sid"]
        assert statement["Effect"] == "Allow" and statement["Action"] == sorted(set(statement["Action"]))
    text = json.dumps(document)
    # No network range anywhere, and nothing granted by what it is not.
    assert "0.0.0.0/0" not in text and "::/0" not in text and "Not" not in "".join(map(str, document["Statement"]))


def _wildcards(document: dict[str, Any]) -> set[tuple[str, str]]:
    return {(statement["Sid"], resource) for statement in _statements(document)
            for resource in _resources(statement) if "*" in resource}


def _arn(service: str, resource: str) -> str:
    return ARN.format(service=service, resource=resource)


@pytest.mark.parametrize("engine, platform", [("aurora-mysql", "aurora"), ("aurora-mysql", "rds"),
                                              ("aurora-postgresql", "aurora"), ("aurora-postgresql", "rds")])
def test_a_wildcard_stands_only_where_the_configuration_has_no_name(engine: str, platform: str) -> None:
    """Each ``*`` and why, pinned: the actions IAM scopes to no resource; what AWS names when it
    makes it (a CDC stream under this cluster, the clone's secret under rds!, the final snapshot
    after the clone's name); what the original has that the configuration does not name (its
    writer, its groups, its subnet and option groups, a KMS key, its monitoring role, passed to
    RDS only); and the clone's security group, matched by its Name tag."""
    # On RDS a restored instance (the clone script's), not a Multi-AZ DB cluster.
    cfg = clone_config(engine, platform=platform, **({"host": RDS_HOST} if platform == "rds" else {}))
    assert admin_policy.clone_kind(cfg) == ("instance" if platform == "rds" else "cluster")
    document = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=HOST_ROLE)
    cluster = "arn:aws:dsql:ap-northeast-2:111122223333:cluster/exampleclusterid0123456789"
    expected = {("Read", "*"), ("ReadKmsKeys", _arn("kms", "key/*")), ("PrepareCdcStream", f"{cluster}/stream/*"),
                ("CutOverDayKmsGrant", _arn("kms", "key/*")),
                ("CutOverDayCloneSecret", _arn("secretsmanager", "secret:rds!*")),
                ("CutOverDaySecurityGroupVpc", _arn("ec2", "vpc/*")),
                ("CutOverDaySecurityGroup", _arn("ec2", "security-group/*")),
                ("CutOverDaySecurityGroupTag", _arn("ec2", "security-group/*")),
                ("CutOverDaySecurityGroupIngress", _arn("ec2", "security-group/*")),
                ("TeardownSecurityGroup", _arn("ec2", "security-group/*")),
                ("PrepareSetupStack", "arn:aws:cloudformation:ap-northeast-2:111122223333:stack/dfr-setup-"
                                      f"{setup_names.h8(cfg.source.kinesis_stream_arn)}/*")}
    if platform == "rds":
        expected |= {("CutOverDayRestore", _arn("rds", "subgrp:*")), ("CutOverDayRestore", _arn("rds", "og:*")),
                     ("TeardownClone", _arn("rds", "snapshot:app-fallback-dfr-final-*"))}
    else:
        expected |= {("CutOverDayRestore", _arn("rds", "subgrp:*")), ("CutOverDayReadInstances", _arn("rds", "db:*")),
                     ("CutOverDayInstance", _arn("rds", "pg:*")),
                     ("CutOverDayMonitoringRole", "arn:aws:iam::111122223333:role/*"),
                     ("TeardownClone", _arn("rds", "cluster-snapshot:app-fallback-dfr-final-*"))}
    if engine == "aurora-mysql":
        expected.add(("PrepareReadOriginalGroups", _arn("rds", "pg:*" if platform == "rds" else "cluster-pg:*")))
    # The stacks' ARNs end in their id, which CloudFormation gives: the stacks are named.
    expected |= {("TeardownSetupStack", "arn:aws:cloudformation:ap-northeast-2:111122223333:stack/"
                                        f"{name}/*") for name in (setup_names.names(cfg).cfn_stack,
                                                                   setup_names.LEGACY.cfn_stack)}
    assert _wildcards(document) == expected
    # "*" alone only for the actions IAM gives no resource-level scope.
    [read] = [statement for statement in _statements(document) if statement["Resource"] == "*"]
    assert read["Sid"] == "Read" and all(":Describe" in a or ":Get" in a for a in read["Action"])


@pytest.mark.parametrize("label, cfg", CONFIGS, ids=[label for label, _ in CONFIGS])
def test_a_role_is_passed_only_to_its_service_and_named_where_dfr_made_it(label: str, cfg: ReplicatorConfig) -> None:
    document = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=LONG_ROLE)
    names = setup_names.names(cfg)
    cdc_roles = {f"arn:aws:iam::111122223333:role/{name}" for name in (names.cdc_role, setup_names.LEGACY.cdc_role)}
    host = f"arn:aws:iam::111122223333:role/{LONG_ROLE}"
    for statement in _statements(document):
        iam = [action for action in statement["Action"] if action.startswith("iam:")]
        if "iam:PassRole" in iam:
            assert iam == ["iam:PassRole"], statement["Sid"]
            assert set(statement["Condition"]) == {"StringEquals"}, statement["Sid"]
            service = statement["Condition"]["StringEquals"]["iam:PassedToService"]
            assert service in ("dsql.amazonaws.com", "monitoring.rds.amazonaws.com"), statement["Sid"]
            if service == "dsql.amazonaws.com":
                assert set(_resources(statement)) == cdc_roles
        elif iam:
            # Every other IAM action names the CDC roles or the host's role: never another role.
            assert set(_resources(statement)) <= cdc_roles | {host}, statement["Sid"]
    created = {resource for statement in _statements(document) if "iam:CreateRole" in statement["Action"]
               for resource in _resources(statement)}
    assert created == {f"arn:aws:iam::111122223333:role/{names.cdc_role}"}


@pytest.mark.parametrize("label, cfg", CONFIGS, ids=[label for label, _ in CONFIGS])
def test_the_deletes_and_changes_name_only_what_dfr_made(label: str, cfg: ReplicatorConfig) -> None:
    """The original is read and restored from, never changed: RDS's Delete, Modify, AddTags and
    Create actions name the clone, its instance, dfr's parameter groups and the final snapshot
    (the CreateDBInstance of the clone's instance also names the original's DB parameter group,
    pg:*, which the instance only uses). Kinesis, DSQL and CloudFormation name the deployment's."""
    document = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=LONG_ROLE)
    original, clone = admin_policy.names(cfg)
    n = setup_names.names(cfg)
    stream = cfg.source.kinesis_stream_arn
    region, account = setup_cmd.Names(cfg).region, setup_cmd.Names(cfg).account
    rds = f"arn:aws:rds:{region}:{account}"
    ours = {f"{rds}:cluster:{clone}", f"{rds}:db:{clone}", f"{rds}:db:{clone}-1",
            f"{rds}:cluster-snapshot:{clone}-dfr-final-*", f"{rds}:snapshot:{clone}-dfr-final-*",
            *(f"{rds}:{kind}:{group}" for kind in ("pg", "cluster-pg")
              for group in (n.parameter_group, setup_names.LEGACY.parameter_group))}
    for statement in _statements(document):
        resources = set(_resources(statement))
        changes = [action for action in statement["Action"]
                   if re.match(r"rds:(Delete|Modify|AddTags|Create)", action)]
        if changes and changes != ["rds:CreateDBInstance"]:
            assert resources <= ours, (statement["Sid"], resources - ours)
        if changes:
            assert not resources & {f"{rds}:cluster:{original}", f"{rds}:db:{original}"}, statement["Sid"]
        if any(action.startswith("kinesis:") for action in statement["Action"]):
            assert resources == {stream}, statement["Sid"]
        if any(action.startswith("dsql:") for action in statement["Action"]):
            cluster = setup_cmd.Names(cfg).cluster_arn
            assert resources <= {cluster, f"{cluster}/stream/*"}, statement["Sid"]
        if any(action.startswith("cloudformation:") for action in statement["Action"]):
            assert resources <= {f"arn:aws:cloudformation:{region}:{account}:stack/{name}/*"
                                 for name in (n.cfn_stack, setup_names.LEGACY.cfn_stack)}, statement["Sid"]
    assert "rds:DeleteDBCluster" not in json.dumps(document) or admin_policy.clone_kind(cfg) == "cluster"


@pytest.mark.parametrize("label, cfg", CONFIGS, ids=[label for label, _ in CONFIGS])
def test_the_security_group_writes_are_matched_by_the_clone_s_name_tag(label: str, cfg: ReplicatorConfig) -> None:
    document = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=LONG_ROLE)
    _, clone = admin_policy.names(cfg)
    name = setup_names.security_group(clone)
    for statement in _statements(document):
        writes = [action for action in statement["Action"] if action.startswith("ec2:") and ":Describe" not in action]
        if not writes:
            continue
        if _resources(statement) == [f"arn:aws:ec2:{setup_cmd.Names(cfg).region}:111122223333:vpc/*"]:
            assert writes == ["ec2:CreateSecurityGroup"]   # the VPC the group is made in: IAM asks for both
            continue
        condition = statement["Condition"]["StringEquals"]
        assert condition in ({"aws:RequestTag/Name": name}, {"ec2:ResourceTag/Name": name},
                             {"ec2:CreateAction": "CreateSecurityGroup"}), statement["Sid"]


def test_ssm_send_command_names_the_host_and_its_one_document() -> None:
    document = admin_policy.policy(clone_config(), instance_id=INSTANCE, host_role=HOST_ROLE)
    [send] = [statement for statement in _statements(document) if "ssm:SendCommand" in statement["Action"]]
    assert send["Action"] == ["ssm:SendCommand"] and set(_resources(send)) == {
        _arn("ec2", f"instance/{INSTANCE}"), "arn:aws:ssm:ap-northeast-2::document/AWS-RunShellScript"}


def test_a_kms_grant_is_through_rds_only_and_for_an_aws_resource() -> None:
    """The original's customer managed key (its storage, Performance Insights'): RDS creates a grant
    with the caller's rights when it makes the clone (the review of batch D, D-SAFE-6, D-C5).
    Through RDS in this Region only, and only a grant for an AWS resource: never one to a person.
    Each operation that needs it is in WHEN, so the coverage test asks for it."""
    for platform in ("aurora", "rds"):
        cfg = clone_config(platform=platform, **({"host": RDS_HOST} if platform == "rds" else {}))
        document = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=HOST_ROLE)
        [grant] = [statement for statement in _statements(document) if "kms:CreateGrant" in statement["Action"]]
        assert grant["Sid"] == "CutOverDayKmsGrant" and grant["Action"] == ["kms:CreateGrant"]
        assert grant["Resource"] == _arn("kms", "key/*")
        assert grant["Condition"] == {"StringEquals": {"kms:ViaService": "rds.ap-northeast-2.amazonaws.com"},
                                      "Bool": {"kms:GrantIsForAWSResource": "true"}}
        clone = setup_cmd.render_clone(cfg, SERVICE_CONFIG, role=HOST_ROLE, instance_id=INSTANCE, host_groups=GROUPS)
        assert "kms:CreateGrant" in _needed(clone)
    assert ("", "--performance-insights-kms-key-id") in admin_policy.WHEN


# Which step's document each form's script needs: the preparation and a new stream Prepare's, the
# clone CutOverDay's, the teardown Teardown's; the tools come with every step.
FORM_STEP = {"prepare": "prepare", "stream": "prepare", "clone": "cut-over-day"}


@pytest.mark.parametrize("label, cfg", CONFIGS, ids=[label for label, _ in CONFIGS])
def test_each_step_s_document_alone_grants_what_its_scripts_call(label: str, cfg: ReplicatorConfig) -> None:
    """``--step`` (the review of batch D, D-UX-12): a step's document, attached alone, is all its
    forms need, the tools' calls included; the steps together grant what the whole does."""
    documents = {step: admin_policy.policy(cfg, instance_id=INSTANCE, host_role=LONG_ROLE, step=step)
                 for step in admin_policy.steps(cfg)}
    forms = _every_form(cfg, SERVICE_CONFIG, LONG_ROLE)
    tools = {form: text for form, text in forms.items() if form.startswith(("dfr-fetch", "dfr-run"))}
    for form, text in forms.items():
        if form in tools:
            continue
        step = FORM_STEP.get(form, "teardown")
        granted = _granted(documents[step])
        for name, script in ((form, text), *tools.items()):
            missing = {action: sorted(by) for action, by in _needed(script).items() if action not in granted}
            assert not missing, f"--step {step}, {name}: {missing}"
    whole = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=LONG_ROLE)
    assert set().union(*(_granted(document) for document in documents.values())) == _granted(whole)
    assert set(OPERATIONS_CLOUDFORMATION) <= _granted(documents["prepare"])
    for step, document in documents.items():
        sids = [statement["Sid"] for statement in _statements(document)]
        assert all(sid.startswith(("Read", admin_policy.STEPS[step])) or sid in admin_policy.SHARED[step]
                   for sid in sids), (step, sids)


OPERATIONS_CLOUDFORMATION = admin_policy.OPERATIONS["cloudformation deploy"]


@pytest.mark.parametrize("engine, platform, variant", MATRIX)
def test_each_step_s_document_fits_a_managed_policy_at_aws_s_longest_names(engine: str, platform: str,
                                                                         variant: str) -> None:
    cfg = _wire(engine, platform, variant)
    assert admin_policy.steps(cfg) == ["prepare", "cut-over-day", "teardown"]
    for step in admin_policy.steps(cfg):
        document = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=WIRE_VALUES["role"], step=step)
        assert admin_policy.size(document) <= admin_policy.SIZE_MANAGED, (step, admin_policy.size(document))
        note = " ".join(admin_policy.note_lines(cfg, instance_id=INSTANCE, host_role=WIRE_VALUES["role"], step=step))
        assert note.startswith(f"the admin policy of the step {step} for this deployment")
        assert "more than a managed policy holds" not in note


def test_the_parser_s_steps_are_the_policy_s(tmp_path: Path) -> None:
    from dsql_fallback_replicator.cli import main

    assert main.ADMIN_POLICY_STEPS == tuple(admin_policy.STEPS)
    cfg = clone_config()
    done = host_setup(tmp_path, cfg, ["setup", "admin-policy", "--step", "cut-over-day"], instance=INSTANCE,
                      role=HOST_ROLE)
    assert done.code == 0, done.err
    assert json.loads(done.out) == admin_policy.policy(cfg, instance_id=INSTANCE, host_role=HOST_ROLE,
                                                       step="cut-over-day")
    (tmp_path / "clone").mkdir()
    done = host_setup(tmp_path / "clone", cfg, ["setup", "clone", "--step", "teardown"], instance=INSTANCE,
                      role=HOST_ROLE)
    assert done.code == 2 and done.out == "" and "--step is admin-policy's" in done.err, done.err


def _steps(document: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The document split at the Sids' steps, Read with Prepare: each a managed policy of its own."""
    def step(sid: str) -> str:
        [found] = [name for name in admin_policy.SIDS if sid.startswith(name)]
        return "Prepare" if found == "Read" else found

    parts: dict[str, list[dict[str, Any]]] = {}
    for statement in _statements(document):
        parts.setdefault(step(statement["Sid"]), []).append(statement)
    return {name: {"Version": "2012-10-17", "Statement": statements} for name, statements in parts.items()}


@pytest.mark.parametrize("engine, platform, variant", MATRIX)
def test_the_policy_fits_inline_and_each_step_a_managed_policy_at_aws_s_longest_names(
        engine: str, platform: str, variant: str) -> None:
    cfg = _wire(engine, platform, variant)
    document = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=WIRE_VALUES["role"])
    assert admin_policy.size(document) <= admin_policy.SIZE_INLINE
    parts = _steps(document)
    assert set(parts) == {"Prepare", "CutOverDay", "Teardown"}
    assert all(admin_policy.size(part) <= admin_policy.SIZE_MANAGED for part in parts.values()), {
        name: admin_policy.size(part) for name, part in parts.items()}
    # Attached together the parts are the whole policy: no grant is lost in the split.
    assert set().union(*(_granted(part) for part in parts.values())) == _granted(document)
    # The note says when it is more than a managed policy holds, and what to do.
    note = " ".join(admin_policy.note_lines(cfg, instance_id=INSTANCE, host_role=WIRE_VALUES["role"]))
    assert ("more than a managed policy holds" in note) == (admin_policy.size(document) > admin_policy.SIZE_MANAGED)


def test_the_size_is_counted_without_whitespace() -> None:
    document = admin_policy.policy(clone_config("aurora-postgresql", platform="rds"), instance_id=INSTANCE,
                                   host_role=HOST_ROLE)
    assert admin_policy.size(document) == len(re.sub(r"\s", "", json.dumps(document, indent=2)))


def _note(cfg: ReplicatorConfig, instance_id: Optional[str], host_role: Optional[str]) -> str:
    return re.sub(r"\s+", " ", " ".join(admin_policy.note_lines(cfg, instance_id=instance_id, host_role=host_role)))


def test_off_the_host_the_note_names_each_placeholder_and_the_policy_holds_them() -> None:
    cfg = clone_config()
    document = json.dumps(admin_policy.policy(cfg, instance_id=None, host_role=None))
    assert "instance/<instance-id>" in document and "role/<replicator-instance-role>" in document
    note = _note(cfg, None, None)
    assert note.startswith("the admin policy for this deployment (Kinesis stream dfr-cdc, clone app-fallback): "
                           "printed, never applied; hand it to your IAM team (runbook, The admin shell's policy)")
    assert "! <instance-id>, <replicator-instance-role> are placeholders: run it on the replicator host" in note
    # Without target.clone_of, the original is the clone script's placeholder.
    assert "! <original-cluster> is a placeholder" in _note(clone_config(clone_of=None), INSTANCE, HOST_ROLE)
    assert all(len(line) <= 76 for line in admin_policy.note_lines(cfg, instance_id=None, host_role=None))


def test_on_the_host_the_policy_names_its_instance_and_role_and_the_note_no_placeholder() -> None:
    cfg = clone_config("aurora-postgresql", platform="rds")
    document = json.dumps(admin_policy.policy(cfg, instance_id=INSTANCE, host_role=HOST_ROLE))
    assert f"instance/{INSTANCE}" in document and f"role/{HOST_ROLE}" in document and "<" not in document
    assert "placeholder" not in _note(cfg, INSTANCE, HOST_ROLE)


def _refuse(*args: Any, **kwargs: Any) -> Any:
    raise AssertionError("dfr setup admin-policy made a call")


@pytest.mark.parametrize("instance, role", [(INSTANCE, HOST_ROLE), (None, None)])
def test_dfr_setup_admin_policy_prints_the_json_and_calls_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                                  instance: Optional[str], role: Optional[str]) -> None:
    """No process, no AWS client, no request: the JSON on stdout (what an IAM team reads), the note
    on stderr, exit 0. Its activity line is not a preparation's."""
    import urllib.request

    import boto3

    from dsql_fallback_replicator import activity, host_state

    cfg = clone_config()
    # Once as it is first: what the command imports on its way is imported before the patches, so
    # that no module binds a refusing stand-in as a default (version's git runner would).
    (tmp_path / "first").mkdir()
    host_setup(tmp_path / "first", cfg, ["setup", "admin-policy"], instance=instance, role=role)  # type: ignore[arg-type]
    for target, name in ((subprocess, "Popen"), (subprocess, "run"), (boto3, "client"), (boto3, "Session"),
                         (urllib.request, "urlopen")):
        monkeypatch.setattr(target, name, _refuse)
    done = host_setup(tmp_path, cfg, ["setup", "admin-policy"], instance=instance, role=role)  # type: ignore[arg-type]
    assert done.code == 0, done.err
    assert json.loads(done.out) == admin_policy.policy(cfg, instance_id=instance, host_role=role)
    assert done.out.startswith('{\n  "Version": "2012-10-17",')
    assert "printed, never applied" in done.err and ("placeholder" in done.err) == (instance is None)
    settings = activity.Settings(path=str(tmp_path / "activity.log"))
    [line] = activity.setup_lines(settings)
    assert line.form == "admin-policy" and line.form not in host_state.SETUP_AGAIN_FORMS


# --------------------------------------------------------------------------- a database that exists now (F-02)


def _existing_configs() -> list[tuple[str, ReplicatorConfig, bool]]:
    from .test_teardown_existing import existing_config

    found = []
    for engine in ("aurora-mysql", "aurora-postgresql"):
        for platform, host in (("aurora", "reporting-db.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"),
                               ("rds", "reporting-db.c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com")):
            for recorded in (False, True):
                access = ({"access": {"database": "reporting-db", "reached": True, "ingress_rule":
                                      "sgr-0123456789abcdef0", "ingress_group": GROUPS[0],
                                      "source_group": GROUPS[1], "port": 3306}} if recorded else {})
                credentials = ({"credentials": {"iam_auth": True, "username": "dfr"}}
                               if engine == "aurora-postgresql" and platform == "aurora" else {})
                found.append((f"{engine} {platform}{' recorded' if recorded else ''}",
                              existing_config(engine, host=host, platform=platform, **access, **credentials),
                              recorded))
    return found


EXISTING_CONFIGS = _existing_configs()


def _existing_forms(cfg: ReplicatorConfig) -> dict[str, str]:
    from dsql_fallback_replicator.cli import setup_access, setup_forms

    from .test_teardown_existing import existing_record

    scripts = {"prepare": setup_cmd.render_cli(cfg, SERVICE_CONFIG, role=LONG_ROLE, instance_id=INSTANCE),
               "stream": setup_forms.render_stream(cfg, SERVICE_CONFIG, role=LONG_ROLE, instance_id=INSTANCE),
               "access": setup_access.render_access(cfg, SERVICE_CONFIG, role=LONG_ROLE, instance_id=INSTANCE,
                                                    host_groups=GROUPS[1:], record=cfg.target.access),
               "teardown": setup_forms.render_teardown(cfg, SERVICE_CONFIG, record=existing_record(role=LONG_ROLE))}
    region = setup_cmd.Names(cfg).region
    scripts["dfr-fetch"] = setup_cmd.fetch_script(INSTANCE, region)
    scripts["dfr-run"] = setup_cmd.run_script()
    return scripts


@pytest.mark.parametrize("label, cfg, recorded", EXISTING_CONFIGS, ids=[label for label, _, _ in EXISTING_CONFIGS])
def test_every_call_of_a_database_that_exists_now_is_granted_and_each_step_alone(
        label: str, cfg: ReplicatorConfig, recorded: bool) -> None:
    whole = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=LONG_ROLE)
    assert admin_policy.steps(cfg) == ["prepare", "access", "teardown"]
    documents = {step: admin_policy.policy(cfg, instance_id=INSTANCE, host_role=LONG_ROLE, step=step)
                 for step in admin_policy.steps(cfg)}
    forms = _existing_forms(cfg)
    tools = {form: text for form, text in forms.items() if form.startswith("dfr-")}
    for form, text in forms.items():
        missing = {action: sorted(by) for action, by in _needed(text).items() if action not in _granted(whole)}
        assert not missing, f"{form}: {missing}"
        if form in tools:
            continue
        step = {"stream": "prepare"}.get(form, form)
        for name, script in ((form, text), *tools.items()):
            missing = {action: sorted(by) for action, by in _needed(script).items()
                       if action not in _granted(documents[step])}
            assert not missing, f"--step {step}, {name}: {missing}"
    assert set().union(*(_granted(document) for document in documents.values())) == _granted(whole)
    for step, document in documents.items():
        assert admin_policy.size(document) <= admin_policy.SIZE_MANAGED, step
    assert admin_policy.size(whole) <= admin_policy.SIZE_INLINE


@pytest.mark.parametrize("label, cfg, recorded", EXISTING_CONFIGS, ids=[label for label, _, _ in EXISTING_CONFIGS])
def test_nothing_of_a_database_that_exists_now_is_made_changed_tagged_or_deleted(
        label: str, cfg: ReplicatorConfig, recorded: bool) -> None:
    """No CutOverDay statement, no RDS write at all (the parameter group dfr-<h8>, the preparation's
    of an earlier clone, only), no network range; the ingress rule in the database's VPC, tagged
    as it is made, and its revoke on the recorded group when the configuration has one."""
    document = admin_policy.policy(cfg, instance_id=INSTANCE, host_role=LONG_ROLE)
    text = json.dumps(document)
    sids = [statement["Sid"] for statement in _statements(document)]
    assert not [sid for sid in sids if sid.startswith("CutOverDay")] and "Clone" not in text
    assert "0.0.0.0/0" not in text and "::/0" not in text
    n = setup_names.names(cfg)
    for statement in _statements(document):
        writes = [action for action in statement["Action"]
                  if re.match(r"rds:(Delete|Modify|AddTags|Create|Restore|Reboot|Start|Stop)", action)]
        if writes:
            assert statement["Sid"] == "TeardownParameterGroup", statement
            assert {resource.rsplit(":", 1)[1] for resource in _resources(statement)} == {n.parameter_group}
        ec2 = [action for action in statement["Action"] if action.startswith("ec2:") and ":Describe" not in action]
        if "ec2:AuthorizeSecurityGroupIngress" in ec2:
            assert statement["Condition"] == {"StringEquals": {"ec2:Vpc": _arn("ec2", "vpc/<the database's VPC>")}}
        elif "ec2:CreateTags" in ec2:
            assert statement["Resource"] == _arn("ec2", "security-group-rule/*")
            assert statement["Condition"] == {"StringEquals": {"ec2:CreateAction": "AuthorizeSecurityGroupIngress"}}
        elif "ec2:RevokeSecurityGroupIngress" in ec2:
            if recorded:
                assert statement["Resource"] == _arn("ec2", f"security-group/{GROUPS[0]}") and \
                    "Condition" not in statement
            else:
                assert statement["Condition"] == {"StringEquals": {"ec2:Vpc": _arn("ec2",
                                                                                   "vpc/<the database's VPC>")}}
        else:
            assert not ec2, statement
    if cfg.target.credentials.secret_arn:
        [secrets] = [statement for statement in _statements(document) if statement["Sid"] == "AccessReadSecrets"]
        assert secrets["Action"] == ["secretsmanager:DescribeSecret"]
        assert secrets["Resource"] == cfg.target.credentials.secret_arn
    note = _note(cfg, INSTANCE, LONG_ROLE)
    assert "reporting-db, a database dfr did not make" in note and "clone" not in note
    assert ("<the database's VPC> is a placeholder" in note) is True


def test_the_step_of_the_other_mode_is_refused() -> None:
    from dsql_fallback_replicator.errors import ConfigError

    from .test_teardown_existing import existing_config

    with pytest.raises(ConfigError, match="--step cut-over-day is not this deployment's: target.existing is set"):
        admin_policy.policy(existing_config(), instance_id=INSTANCE, host_role=HOST_ROLE, step="cut-over-day")
    with pytest.raises(ConfigError, match="--step access is not this deployment's: target.clone_of is set"):
        admin_policy.policy(clone_config(), instance_id=INSTANCE, host_role=HOST_ROLE, step="access")


# --------------------------------------------------------------------------- the guides' list (re-test D-07)

_DOCS = Path(__file__).resolve().parents[2] / "docs"


@pytest.mark.parametrize(("name", "heading"), (
    ("getting-started.md", "### The admin shell's IAM actions"),
    ("getting-started.ko.md", "### 관리용 셸의 IAM 작업"),
), ids=("guide", "korean"))
def test_the_guides_list_every_action_the_policy_grants(name: str, heading: str) -> None:
    """Re-test D-07: the guides' list is the one the runbook points at, a section of their Reference
    part since the trim of 2026-12-21 (to the next heading). Every action of every configuration's
    policy is in it (an RDS for MySQL DBParameterGroup action as the list says it, the same actions
    on a DBParameterGroup), and every service a role is passed to."""
    text = (_DOCS / name).read_text()
    start = text.index(heading + "\n")
    end = text.find("\n#", start + len(heading))
    said = text[start:end if end >= 0 else len(text)]
    actions: set[str] = set()
    services: set[str] = set()
    for cfg in [cfg for _, cfg in CONFIGS] + [cfg for _, cfg, _ in EXISTING_CONFIGS]:
        for statement in _statements(admin_policy.policy(cfg, instance_id=INSTANCE, host_role=HOST_ROLE)):
            actions.update(statement["Action"])
            passed = statement.get("Condition", {}).get("StringEquals", {}).get("iam:PassedToService")
            if passed:
                services.add(passed)
    cluster = {action: re.sub(r"rds:(\w+)DB(Parameter)", r"rds:\1DBCluster\2", action) for action in actions}
    assert sorted(a for a in actions if f"`{a}`" not in said and f"`{cluster[a]}`" not in said) == []
    assert sorted(s for s in services if f"`{s}`" not in said) == []
