# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr setup access``: the admin shell's access script of a database that exists now
(``target.existing``, batch F; the no-clone spec's NC-18 to NC-30 and NC-55 to NC-58).

Fetched with ``./dfr-fetch access`` and run with ``./dfr-run access`` (``dfr-access.sh``,
``access.log``), any day before the cut over, after the preparation. It reads the database and
changes none of its settings: no ``modify-db-*``, no reboot, no parameter group, no tag on it, no
security group attached to it, no CIDR or prefix-list rule, no IAM authentication turned on and
no master password managed. Every read comes first (R1 to R10), and a read that stops the run
stops it before any change (exit 1, ``nothing was changed``). Then, in order:

- C1: the host's target policy (``dsql-fallback-replicator-target-<h8>``), put on the host's role:
  the configured secrets, kms:Decrypt on a secret's customer managed key only through Secrets
  Manager and only for that secret (NC-58), rds-db:connect with IAM database authentication. The
  same document on every run. Never the clone's secret swap (``setup_cmd._secret_swap_lines``).
- C2: one ingress rule, only when the host does not reach the database, the host has a group of its
  own (H14), and ``INGRESS_GROUP=`` names one of the database's groups (or the recorded rule's
  source is no longer the host's): tcp on the port, from the host's own group, tagged
  ``dfr:ingress-of=<h8>`` and ``dfr:target=<id>``. A rule of that shape there already is taken; a
  duplicate dfr did not tag is kept as it is and never recorded.
- C3: the recorded rule revoked, only when it was dfr's (bound, NC-56) and a new rule replaced it.
- C4: the host's record, ``dfr config set --by setup-access`` (``config.d/50-access.yaml``), through
  Session Manager: the database, whether it was reached, and dfr's rule. The teardown's AWS part
  revokes that rule and no other. Then it waits until AWS has applied C1, as the clone's script does
  (``setup_cmd._permission_lines``).

Its values (NC-21): ``REGION``, ``REPLICATOR_ROLE`` (only with a policy to put), ``HOST_INSTANCE``,
``HOST_GROUPS``, ``TARGET``, and three that are empty by default, each with its note:
``INGRESS_GROUP``, ``SHARED_GROUP`` and ``MASTER_SECRET``. The recorded rule is a fixed assignment
from the trusted record at print time (``host_state.access_record``), never a value."""

from __future__ import annotations

import json
from datetime import datetime
from typing import TYPE_CHECKING, Optional

from .. import __version__
from ..config.model import rds_endpoint
from ..errors import ConfigError
from ..runnable import HOST_CONFIG as SERVICE_CONFIG
from ..runnable import BINARY, dfr, file_command, run_command
from . import setup_names
from .setup_cmd import (HOST_GROUPS, HOST_INSTANCE, HOST_NAME_PATTERN, KMS_KEY_ARN_PATTERN, REPLICATOR_ROLE,
                        RESOURCE_ID_PATTERN, SECRET_ARN_PATTERN, Names, _blk, _cmd, _comment, _credential_secrets,
                        _fits, _helper_lines, _host_config_path, _iam_auth, _in_quotes, _online_lines,
                        _own_group_lines, _permission_lines, _printed_at, _put_target_policy_lines, _rds_instance,
                        _reach_probe_lines, _secret_arns, _ssm_lines, _trap, _valid, _valid_lines, _variable, _wrapped,
                        paste_word)
from .setup_forms import _get_lines

if TYPE_CHECKING:
    from ..config import ReplicatorConfig
    from ..config.model import AccessRecord
    from .teardown_cmd import TeardownRecord

# AWS's answers that a thing the script asks about is not there: the database (a stop that names
# it), a secret or a KMS key (the secret's stop), the recorded rule (gone, NC-56).
ACCESS_NOT_FOUND = ("DBClusterNotFoundFault)", "DBInstanceNotFound", "ResourceNotFoundException)",
                    "NotFoundException)", "InvalidSecurityGroupRuleId.NotFound)")
# The bash patterns of the values a run line gives, and of the answers that go on to the host or
# into a command a person pastes: what valid checks (NC-21).
GROUP_ID = r"^sg-[0-9a-f]{8,17}$"
GROUP_IDS = r"^sg-[0-9a-f]{8,17}( sg-[0-9a-f]{8,17})*$"
RULE_ID = r"^sgr-[0-9a-f]{8,17}$"
INSTANCE_ID = r"^i-[0-9a-f]{8,17}$"
ROLE_NAME = r"^[A-Za-z0-9_+=,.@-]{1,64}$"
# RDS_IDENTIFIER's shape as bash's ERE has it (no lookaround: a Mac's bash 3.2): AWS refuses a
# double or a trailing hyphen itself.
IDENTIFIER = r"^[a-zA-Z][a-zA-Z0-9-]{0,62}$"
YES_OR_EMPTY = r"^(yes)?$"
PORT_NUMBER = r"^[0-9]{1,5}$"
# The states a database does not take connections in, or will not take them soon (NC-22.7).
NOT_UP = ("^(creating|deleting|stopped|stopping|starting|failed|inaccessible.*|incompatible.*|restore-error"
          "|storage-full|insufficient-capacity)$")
# The guide's section the access script is in (D31: a title, never a step number).
GUIDE = "getting started, Grant access to an existing database"
RUNBOOK = "runbook, Using an existing database"
_NOTHING = "nothing was changed"
# What a stop that is not one of these steps says first: a value the run line gave, as valid says it.
_FIX = "fix it on the run line, then run it again"
_ENGINES = {"aurora-mysql": ("aurora-mysql", "mysql"), "aurora-postgresql": ("aurora-postgresql", "postgres")}
_TEARDOWN_TIME = "%Y-%m-%d %H:%M UTC"


# --------------------------------------------------------------------------- refusals (NC-20)


def access_refusal(cfg: "ReplicatorConfig", path: str, *, service_stream: Optional[str] = None) -> None:
    """Why ``dfr setup access`` prints no script for this configuration: a ``ConfigError`` (exit 2,
    nothing on stdout), raised before any render and again inside ``render_access``. ``path``: the
    configuration's (its run lines). ``service_stream``: the Kinesis stream the service's own
    configuration reads, for another file's (a rehearsal's), when the host has one; None
    otherwise (``render_access`` cannot read the host)."""
    target = cfg.target
    if target.clone_of is not None:
        raise ConfigError("target.clone_of is set: the clone's script makes the target and grants the access",
                          action="create the clone, which grants its access (getting started, Create the clone)",
                          commands=(run_command("clone", path),))
    if target.existing is None:
        if rds_endpoint(target.host):
            from .config_cmd import existing_assignments

            raise ConfigError("target.existing is not set: say which database this is",
                              action="if target.host is a database that exists now, say so: teardown then never "
                              "deletes it, and the access script grants the access",
                              commands=(file_command(path, "config", "set",
                                                     *existing_assignments(cfg, target.host_label)),))
        raise ConfigError("target.existing is not set: say which database this is",
                          action="for another host, leave target.existing out (runbook, Using it as a continuous "
                          "replica)")
    if service_stream is not None and path != SERVICE_CONFIG and service_stream == cfg.source.kinesis_stream_arn:
        raise ConfigError(f"this rehearsal reads the service's Kinesis stream, so its target policy would replace the "
                          f"service's ({setup_names.names(cfg).target_policy})",
                          action="give the rehearsal its own stream, or grant its access by hand")


def teardown_refusal(record: Optional["TeardownRecord"], path: str) -> None:
    """A teardown record that stands (D8: no newer preparation supersedes it): the fallback was
    taken down, and an access granted now would add to what that teardown removes."""
    if record is None:
        return
    when = record.host_done_at.strftime(_TEARDOWN_TIME)
    raise ConfigError(f"the fallback was taken down at {when} (teardown.json): the access script would add to what "
                      "the teardown removes",
                      action="take its AWS part down first if it is not done; to set the fallback up again, run the "
                      "preparation first (getting started, Create the AWS resources)",
                      commands=(run_command("teardown", path), run_command("prepare", path)))


# --------------------------------------------------------------------------- the script


def _shape(cfg: "ReplicatorConfig") -> bool:
    """Whether the database is an instance (its endpoint has no ``.cluster-``), from the host's
    shape (NC-22.2, NC-25), never from ``platform``. The policy's resource id placeholder comes
    from ``setup_cmd._rds_instance``, so the two must agree: they do for every configuration the
    model takes (NC-51), and a ConfigError says so otherwise."""
    instance = ".cluster-" not in cfg.target.host.lower()
    if instance != _rds_instance(cfg):
        raise ConfigError(f"target.platform is {cfg.target.platform}, but target.host is "
                          f"{'an instance' if instance else 'a cluster'}'s endpoint",
                          action="set target.platform=rds for an RDS instance's endpoint",
                          commands=(dfr("config", "set", "target.platform=rds"),))
    return instance


def _key_line(region: str, secret: str, number: int) -> str:
    """The statement line of a secret's customer managed key (NC-58): kms:Decrypt on it, only
    through Secrets Manager and only for that secret. First in the document and ending in a comma,
    so that deleting it leaves the JSON whole; its key comes in through sed (``KEY_EDITS``)."""
    statement = {"Sid": f"TargetSecretKey{number}", "Effect": "Allow", "Action": ["kms:Decrypt"],
                 "Resource": f"@KEY_{number}@",
                 "Condition": {"StringEquals": {"kms:ViaService": f"secretsmanager.{region}.amazonaws.com",
                                                "kms:EncryptionContext:SecretARN": secret}}}
    return f"  {json.dumps(statement)},"


def _secret_region(arn: str, default: str) -> str:
    parts = arn.split(":")
    return parts[3] if len(parts) > 3 and parts[3] else default


def _describe_lines(cfg: "ReplicatorConfig", instance: bool, path: str) -> list[str]:
    """R2: the one describe (``FACTS``), then its stops, each before any change (NC-22)."""
    kind, plural = ("instance", "DBInstances") if instance else ("cluster", "DBClusters")
    fields = ("Endpoint.Address,Endpoint.Port,Engine,DBInstanceStatus,ReadReplicaSourceDBInstanceIdentifier"
              if instance else "Endpoint,Port,Engine,Status,ReplicationSourceIdentifier")
    resource = "DbiResourceId" if instance else "DbClusterResourceId"
    query = (f"{plural}[0].[{fields},DeletionProtection,IAMDatabaseAuthenticationEnabled,"
             f"MasterUserSecret.SecretArn,{resource},TagList[?Key=='{setup_names.FALLBACK_TAG}'].Value|[0]"
             f"{',DBClusterIdentifier' if instance else ''}]")
    engines = _ENGINES[cfg.target.engine]
    iam_on, resource_id = ("IAM_ON", "RESOURCE_ID") if _iam_auth(cfg) else ("_", "_")
    master = "MASTER_SECRET_ARN" if _secret_arns(cfg) else "_"
    host_set = _cmd(file_command(path, "config", "set", "target.host=@ENDPOINT@"))
    port_set = _cmd(file_command(path, "config", "set", "target.port=@DB_PORT@"))
    cluster_set = _cmd(file_command(path, "config", "set", "target.existing=@PART_OF@", "target.host=@CLUSTER_HOST@",
                                    "target.platform=@CLUSTER_PLATFORM@"))
    platform_set = _in_quotes(file_command(path, "config", "set", "target.platform=").text)
    lines = [
        'WHERE="while reading $TARGET"; WHAT=$TARGET',
        f'get FACTS rds describe-db-{kind}s --db-{kind}-identifier "$TARGET" --region "$REGION" \\',
        f'  --query "{query}" --output text ||',
        f'  stop "$TARGET is not an RDS DB {kind} in $REGION (target.existing)"',
        # The fields this configuration does not use are _ (ShellCheck's SC2034).
        f"IFS=$'\\t' read -r ENDPOINT DB_PORT ENGINE DB_STATUS SOURCE_OF PROTECTED {iam_on} {master}"
        f" {resource_id} MADE_FROM{' PART_OF' if instance else ''} <<< \"$FACTS\"",
        # Before it goes into dfr-reach.json, to the host, or into a command a person pastes.
        *_valid("$ENDPOINT", HOST_NAME_PATTERN, 253, "the endpoint of $TARGET", f"a host name: {_NOTHING}"),
        *_valid("$DB_PORT", PORT_NUMBER, 5, "the port of $TARGET", f"a port: {_NOTHING}"),
        'if [[ $(lower "$ENDPOINT") != "$(lower "$WANTED_HOST")" ]]; then',
        '  stop "$TARGET\'s endpoint is $ENDPOINT, not target.host ($WANTED_HOST)" "[host] set target.host to it"'
        f' "$({host_set})"',
        "fi",
        f"case $ENGINE in {'|'.join(engines)}) ;; *)",
        f'  stop "$TARGET is $ENGINE; the configuration says {cfg.target.engine}";; esac',
    ]
    if instance:
        lines += [
            # An instance of a cluster (Aurora, or a Multi-AZ DB cluster): the replicator names the
            # cluster, whose writer endpoint follows a failover (NC-22.5).
            'if given "$PART_OF"; then',
            *_valid("$PART_OF", IDENTIFIER, 63, "the cluster of $TARGET", f"an RDS identifier: {_NOTHING}", "  "),
            "  CLUSTER_FACTS=$(aws rds describe-db-clusters --db-cluster-identifier \"$PART_OF\" --region \"$REGION\""
            " \\",
            "    --query 'DBClusters[0].[Endpoint,Engine]' --output text)",
            "  IFS=$'\\t' read -r CLUSTER_HOST CLUSTER_ENGINE <<< \"$CLUSTER_FACTS\"",
            *_valid("$CLUSTER_HOST", HOST_NAME_PATTERN, 253, "the endpoint of $PART_OF", f"a host name: {_NOTHING}",
                    "  "),
            "  CLUSTER_PLATFORM=rds; [[ $CLUSTER_ENGINE != aurora-* ]] || CLUSTER_PLATFORM=aurora",
            '  stop "$TARGET is an instance of the cluster $PART_OF: name the cluster" "[host] name it"'
            f' "$({cluster_set})"',
            "fi",
        ]
    lines += [
        'if given "$SOURCE_OF"; then stop "$TARGET is a read replica of $SOURCE_OF: the replicator writes; name a'
        ' writer"; fi',
        f"if [[ $DB_STATUS =~ {NOT_UP} ]]; then",
        '  NEXT="run it again once $TARGET is available"; stop "$TARGET is $DB_STATUS"',
        "fi",
        'if [[ $DB_PORT != "$PORT" ]]; then',
        '  stop "$TARGET listens on $DB_PORT, the configuration on $PORT" "[host] set target.port to it"'
        f' "$({port_set})"',
        "fi",
    ]
    if _iam_auth(cfg):
        lines += [
            'if [[ $IAM_ON != True ]]; then',
            '  stop "IAM database authentication is off on $TARGET, and the configuration logs in with IAM: its owner'
            ' turns it on (dfr does not change $TARGET), or the configuration uses a password"',
            "fi",
            # Into sed's script (the policy's rds-db:connect): a / or a newline would end the s.
            *_valid("$RESOURCE_ID", RESOURCE_ID_PATTERN, 263, "the resource id of $TARGET",
                    f"a resource id: {_NOTHING}"),
        ]
    if _secret_arns(cfg):
        lines += ['! given "$MASTER_SECRET_ARN" ||',
                  *_valid("$MASTER_SECRET_ARN", SECRET_ARN_PATTERN, 2048, "the master user's secret of $TARGET",
                          f"a Secrets Manager ARN: {_NOTHING}", "  ")]
    noun = "instance" if instance else "cluster"
    lines += [
        "PLATFORM=rds; [[ $ENGINE != aurora-* ]] || PLATFORM=aurora",
        "case $ENGINE in aurora-mysql) LABEL='Aurora MySQL';; aurora-postgresql) LABEL='Aurora PostgreSQL';;",
        "  mysql) LABEL='RDS for MySQL';; *) LABEL='RDS for PostgreSQL';; esac",
        f'step ✓ "$TARGET: $LABEL {noun}, $DB_STATUS, port $DB_PORT"',
        # A look, not a stop (NC-22): the access script's output does not depend on it; init warns too.
        f'[[ $PLATFORM == {cfg.target.platform} ]] || step · "target.platform is {cfg.target.platform}; $TARGET is'
        f' $PLATFORM (on the host: {platform_set}$PLATFORM)"',
        # R3, the facts (NC-23): never a stop.
        'if [[ $PROTECTED == True ]]; then ON=on; else ON=off; fi',
        'step · "deletion protection is $ON (dfr does not change it)"',
        f'! given "$MADE_FROM" || step ! "$TARGET is tagged {setup_names.FALLBACK_TAG}=$MADE_FROM: a clone dfr'
        ' made; was target.clone_of meant?"',
    ]
    return lines


def _secret_lines(cfg: "ReplicatorConfig", path: str) -> list[str]:
    """R4 and R5 (NC-24, NC-58): each configured secret, by describe-secret (its value is never
    read), and its KMS key. ``KEY_EDITS`` fills in or deletes each secret's key statement."""
    secrets = _secret_arns(cfg)
    if not secrets:
        return []
    sql = _cmd(file_command(path, "setup", "sql"))
    point = _cmd(file_command(path, "config", "set", "target.@KEY@.secret_arn=<secret-arn>"))
    full = _cmd(file_command(path, "config", "set", "target.@KEY@.secret_arn=@FULL_ARN@"))
    accept = _blk(run_command("access", path, env=["MASTER_SECRET=yes"]))
    lines = [
        "check_secret() {   # KEY ARN N: there, not another database's, the master's only with MASTER_SECRET=yes",
        "  local name kms arn manager master=no",
        '  WHAT="the secret $2"',
        "  get SECRET_FACTS secretsmanager describe-secret --secret-id \"$2\" --region \"$REGION\" \\",
        "    --query '[Name,KmsKeyId,ARN]' --output text || stop \"the secret $2 is not there (target.$1.secret_arn)\"",
        "  IFS=$'\\t' read -r name kms FULL_ARN <<< \"$SECRET_FACTS\"",
        *_valid("$FULL_ARN", SECRET_ARN_PATTERN, 2048, "the ARN of $name", f"a Secrets Manager ARN: {_NOTHING}", "  "),
        # A partial ARN (no -XXXXXX suffix, F-8 a): IAM matches the target policy's resource and its
        # key's kms:EncryptionContext:SecretARN to the full one, so the host could not read it.
        '  [[ $FULL_ARN == "$2" ]] || stop "target.$1.secret_arn is a partial ARN, which the target policy would'
        f' not match: the host could not read $name" "[host] set its full ARN" "$({full})"',
        # The master user's secret by its ARN, or by its name (a configured ARN without its suffix).
        '  if [[ $2 == "$MASTER_SECRET_ARN" || ${MASTER_SECRET_ARN##*:secret:} == "$name-"?????? ]]; then master=yes; fi',
        '  if [[ $name == "rds!"* && $master == no ]]; then',
        '    if given "$MASTER_SECRET_ARN"; then',
        '      stop "the secret $name is an RDS-managed secret of another database" "[host] set $TARGET\'s own"'
        f' "$({_cmd(file_command(path, "config", "set", "target.@KEY@.secret_arn=@MASTER_SECRET_ARN@"))})"',
        "    fi",
        '    stop "the secret $name is an RDS-managed secret of another database"',
        "  fi",
        '  if [[ $master == yes && $MASTER_SECRET != yes ]]; then',
        f'    OTHER_WAY=$(say "" "" "or, to accept the master user\'s secret instead:"; {accept})',
        # Two steps, each with its own block (F-UX-09): the statements for the owner, then the secret.
        '    stop "the secret $name is $TARGET\'s master user\'s: the host would hold its password" "[host] print the'
        f" statements of a dedicated account for $TARGET's owner\" \"$({sql})\""
        ' "[host] put its username and password in a secret (runbook, Database accounts) and point dfr at it"'
        f' "$({point})"',
        "  fi",
        "  KEY_NOTE_ONE=\"AWS managed key\"",
        '  if given "$kms" && [[ $kms != alias/aws/secretsmanager ]]; then',
        '    WHAT="the KMS key $kms"',
        "    get KEY_FACTS kms describe-key --key-id \"$kms\" --region \"$REGION\" \\",
        "      --query 'KeyMetadata.[Arn,KeyManager]' --output text || stop \"the KMS key $kms of $name is not there\"",
        "    IFS=$'\\t' read -r arn manager <<< \"$KEY_FACTS\"",
        "    if [[ $manager == CUSTOMER ]]; then",
        *_valid("$arn", KMS_KEY_ARN_PATTERN, 2048, "the KMS key of $name", f"a KMS key ARN: {_NOTHING}", "      "),
        '      KEY_EDITS+="${KEY_EDITS:+;}s|@KEY_$3@|$arn|g"; KEY_NOTE=", kms:Decrypt through Secrets Manager"',
        '      KEY_NOTE_ONE="key ${arn##*/}"',
        '      step · "the secret $name uses the key $arn: the target policy allows kms:Decrypt through Secrets'
        f' Manager; a key policy that does not let IAM policies grant it needs its owner ({RUNBOOK})"',
        "      return 0",
        "    fi",
        "  fi",
        "  KEY_EDITS+=\"${KEY_EDITS:+;}/\\\"TargetSecretKey$3\\\"/d\"",
        '  step ✓ "secret $name: there, not the master user\'s, $KEY_NOTE_ONE"',
        "}",
        'KEY_EDITS=""; KEY_NOTE=""',
    ]
    lines.append('WHERE="while checking the secrets"')
    for key, variable, arn in _credential_secrets(cfg):
        number = secrets.index(arn) + 1
        lines.append(f'KEY={key}; check_secret {key} "${variable}" {number}')
    return lines


def _group_lines(instance: bool) -> list[str]:
    """R6 (NC-55): each of the database's security groups, and what else it serves: other DB
    instances and clusters, and network interfaces that are not RDS's (other than the host's)."""
    plural = "DBInstances" if instance else "DBClusters"
    kind = "instance" if instance else "cluster"
    return [
        'WHERE="while checking $TARGET\'s security groups"',
        f"DB_GROUPS=$(rds_get {kind} \"$TARGET\" '{plural}[0].VpcSecurityGroups[].VpcSecurityGroupId')",
        'ONLY_GROUPS=""; SHARED_GROUPS=""; LOW_TARGET=$(lower "$TARGET")',
        "for group in $DB_GROUPS; do",
        *_valid("$group", GROUP_ID, 20, "a security group of $TARGET", f"a security group id: {_NOTHING}", "  "),
        "  DATABASES=\"\"",
        '  USED=$(aws rds describe-db-instances --region "$REGION" --output text \\',
        "    --query \"DBInstances[?VpcSecurityGroups[?VpcSecurityGroupId=='$group']].[DBInstanceIdentifier,"
        "DBClusterIdentifier]\")",
        '  CLUSTERS=$(aws rds describe-db-clusters --region "$REGION" --output text \\',
        "    --query \"DBClusters[?VpcSecurityGroups[?VpcSecurityGroupId=='$group']].[DBClusterIdentifier,"
        "DBClusterIdentifier]\")",
        "  while IFS=$'\\t' read -r name cluster; do",
        "    [[ $cluster == None ]] || name=$cluster",
        '    [[ -z $name || $(lower "$name") == "$LOW_TARGET" || " $DATABASES " == *" $name "* ]] ||'
        ' DATABASES+="${DATABASES:+ }$name"',
        "  done <<< \"$USED\"$'\\n'\"$CLUSTERS\"",
        '  NICS=$(aws ec2 describe-network-interfaces --region "$REGION" --filters "Name=group-id,Values=$group" \\',
        "    --query 'NetworkInterfaces[].[InterfaceType,Attachment.InstanceId,RequesterId,Description]'"
        " --output text)",
        '  OWN_NICS=0; EC2=""; OTHER_NICS=""',
        "  while IFS=$'\\t' read -r type attached requester description; do",
        '    if [[ -z $type || $attached == "$HOST_INSTANCE" ]]; then continue; fi',
        "    if [[ $description == RDSNetworkInterface && $requester == amazon-rds ]]; then",
        "      OWN_NICS=$((OWN_NICS + 1))",
        "    elif given \"$attached\" && [[ $attached == i-* ]]; then EC2+=\"${EC2:+ }$attached\"",
        '    else OTHER_NICS+="${OTHER_NICS:+ }$type"; fi',
        '  done <<< "$NICS"',
        '  if [[ -z $DATABASES$EC2$OTHER_NICS ]]; then',
        '    ONLY_GROUPS+="${ONLY_GROUPS:+ }$group"',
        '    step · "$group: $TARGET only ($(counted "$OWN_NICS" "RDS network interface"))"',
        "  else",
        '    SHARED_GROUPS+="${SHARED_GROUPS:+ }$group"; ALSO=""',
        '    [[ -z $DATABASES ]] || ALSO="$(counted "$(words "$DATABASES")" "other database") ($(some "$DATABASES"))"',
        '    [[ -z $EC2 ]] || ALSO+="${ALSO:+ and }$(counted "$(words "$EC2")" "EC2 instance") ($(some "$EC2"))"',
        '    [[ -z $OTHER_NICS ]] || ALSO+="${ALSO:+ and }$(counted "$(words "$OTHER_NICS")" "other network'
        ' interface") ($(some "$OTHER_NICS"))"',
        '    step ! "$group: also $ALSO: a rule there lets the host reach them too"',
        "  fi",
        "done",
    ]


def _ingress_check_lines(path: str) -> list[str]:
    """R7 (NC-27): a group a rule may go on: one of the database's, in the host's VPC, and not one
    that serves other resources too unless ``SHARED_GROUP=yes``. ``check_group GROUP SAID``: SAID
    names it (``INGRESS_GROUP=<sg>``). A shared group's stop offers the group that serves only the
    database first, when it has one, and the shared group with ``SHARED_GROUP=yes`` second, after
    what it lets in (F-UX-05)."""
    accept = _blk(run_command("access", path, env=["INGRESS_GROUP=@GROUP_NAMED@", "SHARED_GROUP=yes"]))
    return [
        "check_group() {",
        '  local group=$1 said=$2 vpc host_vpc; read -r -a HOST_IDS <<< "$HOST_GROUPS"',
        '  [[ " $DB_GROUPS_WORDS " == *" $group "* ]] ||',
        "    stop \"$said is not one of $TARGET's security groups ($(some \"$DB_GROUPS_WORDS\"))\"",
        "  vpc=$(aws ec2 describe-security-groups --region \"$REGION\" --group-ids \"$group\" \\",
        "    --query 'SecurityGroups[0].VpcId' --output text)",
        "  host_vpc=$(aws ec2 describe-security-groups --region \"$REGION\" --group-ids \"${HOST_IDS[0]}\" \\",
        "    --query 'SecurityGroups[0].VpcId' --output text)",
        '  if [[ $vpc != "$host_vpc" ]]; then',
        # Every group of the database is in its VPC: no group to name here (F-UX-16).
        f'    NEXT="$TARGET\'s owner routes between the two VPCs (peering or a transit gateway) and adds a rule'
        f' ({RUNBOOK}); then run it again without INGRESS_GROUP"',
        "    stop \"$said is in $vpc, the host in $host_vpc: a rule between them is not this script's\"",
        "  fi",
        '  if [[ " $SHARED_GROUPS " == *" $group "* && $SHARED_GROUP != yes ]]; then',
        '    GROUP_NAMED=$group',
        '    OTHER_WAY=$(say "" "" "or, to accept $group, whose rule lets the host reach those resources too:"'
        f'; {accept})',
        '    if [[ $(words "$ONLY_GROUPS") == 1 ]]; then',
        '      NEXT="name $ONLY_GROUPS, which serves only $TARGET" KEEP=("INGRESS_GROUP=$ONLY_GROUPS")',
        '    elif [[ -n $ONLY_GROUPS ]]; then',
        '      NEXT="name one of $(some "$ONLY_GROUPS"), which serve only $TARGET"'
        ' KEEP=(\'INGRESS_GROUP="<security-group-id>"\')',
        "    else",
        '      NEXT="ask $TARGET\'s owner to attach a group that serves only $TARGET, then name it"'
        ' KEEP=(\'INGRESS_GROUP="<security-group-id>"\')',
        "    fi",
        '    stop "$said also serves other resources (above): a rule there would let the host reach them too"',
        "  fi",
        "}",
        'DB_GROUPS_WORDS=$(for group in $DB_GROUPS; do printf \'%s \' "$group"; done)',
        '[[ -z $INGRESS_GROUP ]] || { WHERE="while checking INGRESS_GROUP"',
        '  check_group "$INGRESS_GROUP" "INGRESS_GROUP=$INGRESS_GROUP"; }',
    ]


def _recorded_lines() -> list[str]:
    """R9 (NC-56): the recorded rule, read by its id. Bound (both tags, its group and source, tcp
    on its port, no CIDR or prefix list): current when its source is the host's own group now and
    the port is the configuration's, else to replace; gone; or not bound, a need, never revoked."""
    query = ("SecurityGroupRules[0].[GroupId,ReferencedGroupInfo.GroupId,IsEgress,IpProtocol,FromPort,ToPort,"
             "CidrIpv4,CidrIpv6,PrefixListId,Tags[?Key=='dfr:ingress-of'].Value|[0],"
             "Tags[?Key=='dfr:target'].Value|[0]]")
    return [
        'RULE_STATE=""',
        "if [[ -n $RECORDED_RULE ]]; then",
        '  WHAT="the recorded rule $RECORDED_RULE"; WHERE="while checking the recorded rule"',
        '  if ! get RULE_FACTS ec2 describe-security-group-rules --region "$REGION" \\',
        f"      --security-group-rule-ids \"$RECORDED_RULE\" --query \"{query}\" --output text"
        ' || [[ $RULE_FACTS == None ]]; then',
        '    RULE_STATE=gone; step · "the recorded rule $RECORDED_RULE is gone"',
        "  else",
        "    BOUND=$(printf '%s\\t' \"$RECORDED_GROUP\" \"$RECORDED_SOURCE\" False tcp \"$RECORDED_PORT\""
        ' "$RECORDED_PORT" None None None "$TAG_VALUE")$TARGET',
        '    if [[ $RULE_FACTS != "$BOUND" ]]; then',
        '      RULE_STATE=unbound',
        '      need "rule $RECORDED_RULE on $RECORDED_GROUP is not the rule dfr recorded: kept; revoke it yourself if'
        ' it is not used"',
        '    elif [[ $RECORDED_SOURCE == "$SOURCE_GROUP" && $RECORDED_PORT == "$PORT" ]]; then',
        '      RULE_STATE=current; step · "ingress rule $RECORDED_RULE on $RECORDED_GROUP: there already (dfr\'s)"',
        # One rule is recorded: a second on another group would replace it in the record, and the
        # first would stay at teardown (F-8 b). A rule to replace is revoked from its own group.
        '      if [[ -n $INGRESS_GROUP && $INGRESS_GROUP != "$RECORDED_GROUP" ]]; then',
        '        NEXT="run it again without INGRESS_GROUP, which keeps the recorded rule; to use $INGRESS_GROUP'
        ' instead, revoke $RECORDED_RULE first"',
        '        stop "INGRESS_GROUP=$INGRESS_GROUP is not the group of dfr\'s recorded rule $RECORDED_RULE'
        ' ($RECORDED_GROUP): a second rule would go unrecorded, and stay at teardown"',
        "      fi",
        "    else",
        "      RULE_STATE=replace",
        '      step · "ingress rule $RECORDED_RULE on $RECORDED_GROUP: from $RECORDED_SOURCE on tcp $RECORDED_PORT,'
        ' not the host\'s group and port now: replaced once a new rule is in place"',
        # The new rule's group when the run line names none: the recorded one, as checked as one named.
        '      [[ -n $INGRESS_GROUP ]] || check_group "$RECORDED_GROUP" "the recorded rule\'s group $RECORDED_GROUP"',
        "    fi",
        "  fi",
        "fi",
    ]


def _rule_lines(path: str) -> list[str]:
    """C2 and C3: the ingress rule (NC-26, NC-27), and the replaced rule's revoke (NC-56): the
    script's only authorize and its only revoke."""
    own = _blk(run_command("access", path, env=["HOST_GROUPS=<security-group-id>"]))
    ingress = _blk(run_command("access", path, env=["INGRESS_GROUP=@SUGGEST@"]))
    check = _blk(file_command(path, "check"))
    probe = _blk("timeout 5 bash -c '</dev/tcp/@ENDPOINT@/@PORT@' && echo reachable || echo unreachable")
    rules = ("SecurityGroupRules[].[SecurityGroupRuleId,ReferencedGroupInfo.GroupId,IsEgress,IpProtocol,"
             "FromPort,ToPort,CidrIpv4,CidrIpv6,PrefixListId,Description]")
    return [
        # find_rule GROUP [FILTER]: RULE_ID and RULE_NOTE of the rule tcp $PORT from $SOURCE_GROUP on
        # GROUP (no CIDR or prefix list), if there; FILTER: dfr's tag (its rules only).
        "find_rule() {",
        "  local out id source egress protocol from to v4 v6 list note",
        '  RULE_ID=""; RULE_NOTE=""',
        '  out=$(aws ec2 describe-security-group-rules --region "$REGION" --filters "Name=group-id,Values=$1" \\',
        f"    ${{2:+\"$2\"}} --query '{rules}' --output text)",
        "  while IFS=$'\\t' read -r id source egress protocol from to v4 v6 list note; do",
        '    [[ "$source $egress $protocol $from $to $v4 $v6 $list" != "$SOURCE_GROUP False tcp $PORT $PORT None None'
        ' None" ]] || { RULE_ID=$id RULE_NOTE=$note; }',
        '  done <<< "$out"',
        "}",
        'GROUP=$INGRESS_GROUP; NEW_RULE=""',
        '[[ -n $GROUP || ( $RULE_STATE != replace && $RULE_STATE != current ) ]] || GROUP=$RECORDED_GROUP',
        'NO="the replicator host does not reach $ENDPOINT:$PORT"',
        'SUGGEST=\'"<security-group-id>"\'; [[ $(words "$ONLY_GROUPS") != 1 ]] || SUGGEST=$ONLY_GROUPS',
        "case $REACH in",
        '  reachable) [[ -z $INGRESS_GROUP ]] || step · "INGRESS_GROUP not used: the host reaches $TARGET already";;',
        "  unreachable)",
        "    if [[ -z $SOURCE_GROUP ]]; then",
        '      need "$NO; the replicator host\'s security groups are shared with other network interfaces ($SHARED),'
        ' and a rule for them would let those in too" "give the host a security group of its own, then run this'
        f' script again with it:" "$({own})"',
        "    elif [[ -z $GROUP ]]; then",
        "      need \"$NO\" \"to let it in on one of $TARGET's groups (one rule, tcp $PORT from the host's own"
        f" $SOURCE_GROUP, tagged dfr:ingress-of), run this script with it:\" \"$({ingress})\"",
        "    else",
        '      WHERE="at the ingress rule on $GROUP"',
        '      find_rule "$GROUP" "Name=tag:dfr:ingress-of,Values=$TAG_VALUE"',
        '      if [[ -n $RULE_ID ]]; then',
        *_valid("$RULE_ID", RULE_ID, 21, "the rule's id on $GROUP", f"a security group rule id: {_NOTHING} on"
                " $GROUP", "        "),
        '        NEW_RULE=$RULE_ID; step · "ingress rule $NEW_RULE on $GROUP: there already (dfr\'s)"',
        "      else",
        "        PERM=$(printf '[{\"IpProtocol\": \"tcp\", \"FromPort\": %s, \"ToPort\": %s, \"UserIdGroupPairs\":"
        " [{\"GroupId\": \"%s\", \"Description\": \"dsql-fallback-replicator %s\"}]}]' \"$PORT\" \"$PORT\""
        ' "$SOURCE_GROUP" "$TAG_VALUE")',
        '        TAGS="ResourceType=security-group-rule,Tags=[{Key=dfr:ingress-of,Value=$TAG_VALUE},'
        '{Key=dfr:target,Value=$TARGET}]"',
        '        if OUT=$(aws ec2 authorize-security-group-ingress --region "$REGION" --group-id "$GROUP" \\',
        '            --ip-permissions "$PERM" --tag-specifications "$TAGS" \\',
        "            --query 'SecurityGroupRules[0].SecurityGroupRuleId' --output text 2>&1); then",
        *_valid("$OUT", RULE_ID, 21, "the new rule's id on $GROUP", "a security group rule id: the rule may be"
                " on $GROUP, not recorded (it is tagged dfr:ingress-of)", "          "),
        '          NEW_RULE=$OUT',
        '          step ✓ "ingress rule $NEW_RULE on $GROUP: tcp $PORT from $SOURCE_GROUP (tagged'
        ' dfr:ingress-of=$TAG_VALUE)"',
        "        elif [[ $OUT == *InvalidPermission.Duplicate* ]]; then",
        '          find_rule "$GROUP"',
        '          if [[ -n $RULE_ID && $RULE_NOTE == "dsql-fallback-replicator $TAG_VALUE" ]]; then',
        '            step ! "$GROUP has a rule dfr added before whose tags are gone ($RULE_ID): kept and not recorded;'
        ' revoke it by hand at teardown"',
        "          else",
        '            step · "$GROUP already lets $SOURCE_GROUP in on tcp $PORT (a rule dfr did not add: kept as it is,'
        ' not tagged)"',
        "          fi",
        "        else",
        '          failed "the ingress rule on $GROUP was not added:" "$OUT"',
        "        fi",
        "      fi",
        '      for _ in 1 2 3 4 5 6; do reach; [[ $REACH == unreachable ]] || break; sleep 10; done',
        "      case $REACH in",
        '        reachable) step ✓ "the replicator host reaches $ENDPOINT:$PORT";;',
        '        unreachable) need "$NO, even with the rule on $GROUP; check the security groups (the host\'s outbound'
        ' rules too), the routes and the network ACLs between the two subnets" "[host] once it does, check it:"'
        f' "$({check})";;',
        "        *) need \"the host's reach of $TARGET: not checked (Session Manager: $SSM_STATUS); the rule is on"
        " $GROUP\" \"[host] check that it reaches it (if it prints unreachable, run this script again once Session"
        f" Manager reaches the host):\" \"$({probe})\";;",
        "      esac",
        "    fi;;",
        "  *) need \"the host's reach of $TARGET: not checked (Session Manager: $SSM_STATUS); no rule was added\""
        " \"[host] check that it reaches it (if it prints unreachable, run this script again once Session Manager"
        f" reaches the host):\" \"$({probe})\";;",
        "esac",
        # C3: the recorded rule, once dfr's new one replaced it: the script's only revoke (NC-56).
        'if [[ $RULE_STATE == replace && -n $NEW_RULE && $NEW_RULE != "$RECORDED_RULE" ]]; then',
        '  WHERE="at the revoke of $RECORDED_RULE"',
        '  if ! OUT=$(aws ec2 revoke-security-group-ingress --region "$REGION" --group-id "$RECORDED_GROUP" \\',
        '      --security-group-rule-ids "$RECORDED_RULE" 2>&1 >/dev/null); then',
        '    [[ $OUT == *InvalidSecurityGroupRuleId.NotFound* ]] || failed "the rule $RECORDED_RULE was not'
        ' revoked:" "$OUT"',
        "  fi",
        '  step ✓ "ingress rule $RECORDED_RULE on $RECORDED_GROUP revoked: its source $RECORDED_SOURCE is not the'
        ' host\'s group now"',
        "  RULE_STATE=gone",
        "fi",
    ]


def _record_lines(path: str) -> list[str]:
    """C4 (NC-57): the host's record, ``dfr config set --by setup-access``, which replaces
    config.d/50-access.yaml whole: the database, whether it was reached, and dfr's rule when one is
    in place (added, found, or recorded and kept). Written in every run that gets here, ready or
    not, so that a rule added is always recorded. Each value was checked (``valid``) or is the
    trusted record's; each is single-quoted, the JSON escapes ``"`` and ``\\``. Through Session
    Manager with ``--yes``; offline, the command without it, which shows the change and asks (S4)."""
    if path == SERVICE_CONFIG:
        remote, local = "/usr/local/bin/dfr", 'dfr "${SET[@]}"'
    else:                                       # the binary and the file, as root: the wrapper takes no other file
        remote, local = f"{BINARY} {path}", 'sudo "${REMOTE[@]}"'
    return [
        'WHERE="at the host\'s record"',
        'REACHED=no; [[ $REACH != reachable ]] || REACHED=yes',
        "SET=(config set --by setup-access \"'target.access.database=$TARGET'\" \"'target.access.reached=$REACHED'\")",
        'if [[ -n $NEW_RULE ]]; then KEPT=("$NEW_RULE" "$GROUP" "$SOURCE_GROUP" "$PORT")',
        'elif [[ $RULE_STATE == current || $RULE_STATE == replace ]]; then',
        '  KEPT=("$RECORDED_RULE" "$RECORDED_GROUP" "$RECORDED_SOURCE" "$RECORDED_PORT")',
        "else KEPT=(); fi",
        "[[ ${#KEPT[@]} == 0 ]] || SET+=(\"'target.access.ingress_rule=${KEPT[0]}'\""
        " \"'target.access.ingress_group=${KEPT[1]}'\" \\",
        "  \"'target.access.source_group=${KEPT[2]}'\" \"'target.access.port=${KEPT[3]}'\")",
        f"REMOTE=({remote} \"${{SET[@]}}\")",
        f"LOCAL=({local})",
        "printf '{\"commands\": [\"%s\"]}\\n' \"$(printf '%s' \"${REMOTE[*]} --yes\" | sed -e 's/\\\\/\\\\\\\\/g' "
        "-e 's/\"/\\\\\"/g')\" > dfr-host-config.json",
        'LATER=""; [[ $REACHED == yes ]] || LATER=" (not reached yet)"',
        'if [[ $SSM_ONLINE != yes ]]; then',
        '  need "the host\'s record of the access: not written (Session Manager: $SSM_STATUS)"'
        ' "[host] write it (it shows the change, then asks):" "$(blk "$(cmd "${LOCAL[@]}")")"',
        'elif ssm_run dfr-host-config.json "dsql-fallback-replicator: the access in the configuration"; then',
        '  step ✓ "recorded on the host: config.d/50-access.yaml$LATER"',
        "else",
        "  UNSET=$(printf '%s\\n%s\\n' \"$SSM_OUT\" \"$SSM_ERR\" | sed -n"
        " 's/^ *\\(dfr config \\(un\\)\\{0,1\\}set .*\\)$/\\1/p')",
        "  REFUSED=$(printf '%s\\n%s\\n' \"$SSM_ERR\" \"$SSM_OUT\" | sed -n 's/^error: //p' | sed -n 1p)",
        '  if [[ -n $UNSET ]]; then',
        '    need "the host did not take the record: $REFUSED" "[host] take that value out, then run this'
        ' script again:" "$(blk "$(while read -r line; do read -r -a words <<< "$line"; cmd "${words[@]}"; done'
        ' <<< "$UNSET")")"',
        "  else",
        '    echo "$SSM_OUT"; echo "$SSM_ERR" >&2',
        '    need "the host\'s record of the access: not written (Session Manager: $SSM_STATUS; the host\'s error is'
        ' above): fix it, then run this script again"',
        "  fi",
        "fi",
    ]


def render_access(cfg: "ReplicatorConfig", config_label: str, *, role: Optional[str] = None,
                  instance_id: Optional[str] = None, host_groups: Optional[list[str]] = None,
                  record: Optional["AccessRecord"] = None, now: Optional[datetime] = None) -> str:
    """``setup access``: the access script of ``target.existing`` (the module docstring). ``role``,
    ``instance_id`` and ``host_groups``: the replicator host's (IMDS), when setup runs there; else
    placeholders, which ``guard`` refuses. ``record``: the trusted record of an earlier run
    (``host_state.access_record``), whose rule this run keeps, replaces or finds gone; None when
    there is none. ``now``: the print time in the header."""
    path = _host_config_path(config_label, instance_id is not None)
    access_refusal(cfg, path)
    existing = cfg.target.existing
    assert existing is not None                 # access_refusal
    instance = _shape(cfg)
    n = Names(cfg)
    names = setup_names.names(cfg)
    secrets = _secret_arns(cfg)
    iam = _iam_auth(cfg)
    needs_role = iam or bool(secrets)
    given = run_command("access", path, env=["INGRESS_GROUP=sg-x"]).text.split(" && ", 1)[1]
    header = [
        "#!/usr/bin/env bash",
        f"# dsql-fallback-replicator {__version__}: the host's access to {_comment(existing)} for {_comment(path)}"
        " (target.existing; no clone)",
        f"# Printed by dfr setup access on {_printed_at(now)}. Run it in the admin shell ({GUIDE}),",
        f"# any day before the cut over. It never deletes, stops or changes the settings of {_comment(existing)},",
        "# and adds a security group rule only with INGRESS_GROUP. Safe to run again.",
        f"# Values below can be given on the run line ({given}); VERBOSE=yes shows",
        "# each aws call. Without its last line (dfr-end) the script was cut short, and runs nothing.",
    ]
    recorded = [record.ingress_rule, record.ingress_group, record.source_group, record.port] \
        if record is not None and record.ingress_rule is not None else ["", "", "", ""]
    fixed = [
        f"WANTED_HOST={paste_word(cfg.target.host)}",
        f"PORT={cfg.target.effective_port} TAG_VALUE={names.h8}",
        *[f"{variable}={paste_word(arn)}" for _, variable, arn in _credential_secrets(cfg)],
        "RECORDED_RULE={} RECORDED_GROUP={} RECORDED_SOURCE={} RECORDED_PORT={}".format(
            *(paste_word(str(value)) if value else "''" for value in recorded)),
    ]
    key_lines = [_key_line(_secret_region(arn, n.region), arn, number) for number, arn in enumerate(secrets, 1)]
    body = [
        *_variable("REGION", n.region),
        *(_variable("REPLICATOR_ROLE", role or REPLICATOR_ROLE, "the replicator host's instance role"
                    + ("" if role is None else " (read on it)")) if needs_role else []),
        *_variable("HOST_INSTANCE", instance_id or HOST_INSTANCE, "the replicator host"
                   + (" (read on it)" if instance_id else ": the reach check and its record go through Session"
                      " Manager")),
        *_variable("HOST_GROUPS", " ".join(host_groups) if host_groups else HOST_GROUPS,
                   "its security groups" + (" (read on it)" if host_groups else "")),
        *_variable("TARGET", existing),
        *_variable("INGRESS_GROUP", "", f"empty: no ingress rule is added (name one of {_comment(existing)}'s"
                   " groups)"),
        *_variable("SHARED_GROUP", "", "empty: a group that also serves other resources is refused"),
        *_variable("MASTER_SECRET", "", "empty: the master user's secret is refused"),
        *_helper_lines(ask=False, not_found=ACCESS_NOT_FOUND),
        # Once end is defined, before any check or AWS call: every stop ends with the verdict.
        _trap("access not done", "access", path),
        'WHERE="before anything was changed"',
        # Fixed, not values (NC-21): after the helpers, so that dfr-run's view shows only the values.
        *fixed,
        *_get_lines(ACCESS_NOT_FOUND),
        "rds_get() {   # KIND NAME QUERY",
        '  aws rds "describe-db-$1s" "--db-$1-identifier" "$2" --region "$REGION" --query "$3" --output text',
        "}",
        "lower() { printf '%s' \"$1\" | tr '[:upper:]' '[:lower:]'; }",
        # words LIST: how many; some LIST: at most 3 of them, then … (NC-55). LIST: one space apart.
        'words() { local count=0 word; for word in $1; do count=$((count + 1)); done; echo "$count"; }',
        'some() { local out="" count=0 word; for word in $1; do count=$((count + 1))',
        '  if ((count > 3)); then out+=", …"; break; fi; out+="${out:+, }$word"; done; echo "$out"; }',
        'counted() { if [[ $1 == 1 ]]; then echo "1 $2"; else echo "$1 $2s"; fi; }',
        # stop TEXT [NOTE BLOCK [NOTE BLOCK]]: a check that stops the run, before any change; each
        # NOTE and BLOCK say what to do first, then second (F-UX-09), and end what runs it again
        # (NEXT, KEEP, OTHER_WAY).
        "stop() {",
        f'  say "" "" "$1: {_NOTHING}" >&2',
        '  [[ $# -lt 3 ]] || { echo; say "" "" "first, $2:"; blk "$3"; NEXT=${NEXT:-run it again once that is done}; }'
        " >&2",
        '  [[ $# -lt 5 ]] || { say "" "" "then, $4:"; blk "$5"; } >&2',
        "  exit 1",
        "}",
        *_valid_lines(),
        *_ssm_lines(),
        "",
        f'say "" "" "$(basename "$0"): the host\'s access to $TARGET in $REGION, for the replicator host'
        f' $HOST_INSTANCE and its {_in_quotes(path)}"',
        "guard " + " ".join((["REPLICATOR_ROLE"] if needs_role else []) + ["HOST_INSTANCE", "HOST_GROUPS"]),
        # The values the run line may give, before any AWS call (NC-21).
        f'NEXT="{_FIX}"',
        *_valid("$TARGET", IDENTIFIER, 63, "TARGET", f"an RDS identifier: {_NOTHING}"),
        *_valid("$HOST_INSTANCE", INSTANCE_ID, 19, "HOST_INSTANCE", f"an EC2 instance id: {_NOTHING}"),
        *_valid("$HOST_GROUPS", GROUP_IDS, 400, "HOST_GROUPS", f"security group ids, one space apart: {_NOTHING}"),
        *(_valid("$REPLICATOR_ROLE", ROLE_NAME, 64, "REPLICATOR_ROLE", f"an IAM role name: {_NOTHING}")
          if needs_role else []),
        '[[ -z $INGRESS_GROUP ]] ||',
        *_valid("$INGRESS_GROUP", GROUP_ID, 20, "INGRESS_GROUP", f"a security group id: {_NOTHING}", "  "),
        *_valid("$SHARED_GROUP", YES_OR_EMPTY, 3, "SHARED_GROUP", f"yes or empty: {_NOTHING}"),
        *_valid("$MASTER_SECRET", YES_OR_EMPTY, 3, "MASTER_SECRET", f"yes or empty: {_NOTHING}"),
        "NEXT=''",
        # BLANK=1: a Ctrl-C at the first AWS call (Session Manager's) gets no second blank line (L1).
        "echo; BLANK=1",
        # R1: Session Manager, never a stop. R2, R3: the database.
        *_online_lines(),
        *_describe_lines(cfg, instance, path),
        # R4, R5: the secrets and their keys.
        *_secret_lines(cfg, path),
        # R6, R7: the database's groups, and the one the run line names.
        *_group_lines(instance),
        *_ingress_check_lines(path),
        # R8: the host's own group (H14), the rule's source: the first of them.
        'OWN_GROUPS=""; SHARED=""; WHERE="while checking the host\'s security groups"',
        *_own_group_lines(""),
        'SOURCE_GROUP=$(for group in $OWN_GROUPS; do echo "$group"; done | LC_ALL=C sort | sed -n 1p)',
        'if [[ -n $SOURCE_GROUP ]]; then step ✓ "the host\'s own group: $SOURCE_GROUP"',
        'else step · "the host has no security group of its own: $SHARED"; fi',
        # R9: the recorded rule. R10: the reach, from the host itself.
        *_recorded_lines(),
        *_reach_probe_lines(cfg.target.effective_port),
        "reach",
        "case $REACH in",
        '  reachable) step ✓ "the replicator host reaches $ENDPOINT:$PORT";;',
        '  unreachable) step · "the replicator host does not reach $TARGET on port $PORT yet";;',
        '  *) step · "the reach of $TARGET is not checked yet (Session Manager: $SSM_STATUS)";;',
        "esac",
        "",
        # C1: the target policy, the same document on every run (NC-25, NC-58).
        'WHERE="at the host\'s target policy"',
        *(['EDITS="$KEY_EDITS"' if secrets else 'EDITS=""',
           *_put_target_policy_lines(cfg, n, "$TARGET", instance=instance, policy=names.target_policy,
                                     key_lines=key_lines, read_resource_id=False,
                                     granted_note="$KEY_NOTE" if secrets else "")]
          if needs_role else ['step · "no target policy: the password comes from the env file"']),
        # C2, C3: the ingress rule, and the replaced rule's revoke.
        *_rule_lines(path),
        # C4: the host's record.
        *_record_lines(path),
        # The clone's wait until AWS has applied C1, kms:Decrypt too when it grants it.
        *_permission_lines(cfg, start="dfr check" if path == SERVICE_CONFIG else "its check",
                           kms="${KEY_NOTE:+ --kms}"),
        *(['[[ -z $PERMISSION ]] || step ! "$PERMISSION"'] if secrets else []),
        "",
        'VERDICT=1 LIVE_TEXT=; live ""; echo',
        'if [[ $NEED_COUNT != 0 ]]; then',
        '  N="$NEED_COUNT items need"; [[ $NEED_COUNT != 1 ]] || N="1 item needs"',
        '  echo "access not done; $N you:"',
        "  printf '%s' \"$NEEDS\"",
        "  exit 1",
        "fi",
        # The IAM database user first: dfr check and start pass only once it is there (F-UX-06).
        *(_iam_then(path) if iam else []),
        f'say "" "" "{"then" if iam else "next"}: [host] see now what $TARGET\'s owner must change (read-only):"',
        _cmd(file_command(path, "check")),
        # The service starts on the cut over day, words NC-33 keeps for configure's choice alone
        # (F-UX-14); a rehearsal's file is told what to do next, as the clone's (F-UX-07).
        ('say "" "" "then: [host] once nothing replicates from $TARGET into DSQL, start replication:"'
         if path == SERVICE_CONFIG else 'say "" "" "then: [host] see what to do next for it (it changes nothing):"'),
        _cmd(dfr("start") if path == SERVICE_CONFIG else file_command(path)),
        'echo; say "" "" "access ready: $TARGET, port $PORT"',
    ]
    return _fits(_wrapped(header, body), "access", [("the configuration's path", path), ("the host's instance role",
                                                     role), ("the target's name", existing)])


def _iam_then(path: str) -> list[str]:
    """IAM users: the database user is the owner's to set up (dfr changes nothing of the database).
    ``dfr setup sql`` runs on the host and prints its statements for the owner."""
    return ['say "" "" "next: [host] print the statements that make $TARGET\'s IAM database user, for its owner'
            ' (printed, not run):"', _cmd(file_command(path, "setup", "sql"))]


__all__ = ["ACCESS_NOT_FOUND", "access_refusal", "render_access", "teardown_refusal"]
