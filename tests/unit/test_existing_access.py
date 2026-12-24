# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Batch F, group G2: the access script of a database that exists now (``dfr setup access``,
``./dfr-run access``; the no-clone spec's NC-18 to NC-30 and NC-55 to NC-58), its refusals, and
the preparation in existing mode (NC-15). The script runs under setup_harness's stub aws, which
records every call: a stop before any change records no write call (NC-30)."""

from __future__ import annotations

import copy
import itertools
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, Sequence

import pytest

from dsql_fallback_replicator import runnable
from dsql_fallback_replicator.cli import commands, setup_access, setup_cmd
from dsql_fallback_replicator.config.model import AccessRecord, ReplicatorConfig
from dsql_fallback_replicator.errors import ConfigError
from dsql_fallback_replicator.target.secret_probe import KMS_TOO

from .conftest import _MINIMAL, SECRET_ARN
from .setup_harness import INSTANCE, SERVICE_CONFIG, Ran, host_setup, run_script

NOW = datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc)
CLUSTER = "reporting-db.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
DB_INSTANCE = "reporting-db.c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
HOST_GROUP = "sg-0ccc3333dddd4444e"
DB_GROUP = "sg-0aaa1111bbbb2222c"
SHARED_GROUP = "sg-0bbb2222cccc3333d"
NEW_RULE = "sgr-0123456789abcdef0"
OLD_RULE = "sgr-0fedcba987654321f"
OLD_SOURCE = "sg-0ddd4444eeee5555f"
MASTER = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-1111-AbCdEf"
OTHER_MASTER = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-2222-GhIjKl"
ADMIN_SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-admin-QwE456"
KEY = "arn:aws:kms:ap-northeast-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab"
OTHER_KEY = "arn:aws:kms:ap-northeast-2:111122223333:key/9876fedc-12ab-34cd-56ef-1234567890ab"
H8 = "c3611d53"
TAB = "\\t"                 # printf's tab, as the AWS CLI's text output separates its fields
# The calls that change something in AWS, or on the host.
WRITES = re.compile(r"put-role-policy|authorize-|revoke-|modify-|create-|delete-|reboot|send-command.*dfr-host-config")


def _config(engine: str = "aurora-mysql", *, host: str = CLUSTER, platform: str = "aurora", **target: Any
            ) -> ReplicatorConfig:
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(engine=engine, host=host, platform=platform, existing="reporting-db", **target)
    if engine == "aurora-postgresql":
        data["target"].setdefault("database", "app")
    data["baseline"] = {"mode": "snapshot"}
    return ReplicatorConfig.model_validate(data)


def _script(cfg: Optional[ReplicatorConfig] = None, *, record: Optional[AccessRecord] = None,
            path: str = SERVICE_CONFIG, groups: Sequence[str] = (HOST_GROUP,)) -> str:
    return setup_access.render_access(cfg or _config(), path, role="dfr-host-role", instance_id=INSTANCE,
                                      host_groups=list(groups), record=record, now=NOW)


def _facts(*, endpoint: str = CLUSTER, port: int = 3306, engine: str = "aurora-mysql", status: str = "available",
           source: str = "None", protected: str = "True", iam: str = "False", master: str = "None",
           resource: str = "cluster-ABCDEFGHIJ", tag: str = "None", part_of: Optional[str] = None) -> str:
    fields = [endpoint, str(port), engine, status, source, protected, iam, master, resource, tag]
    return "\\t".join(fields + ([part_of] if part_of is not None else []))


def _rule(group: str = DB_GROUP, source: str = HOST_GROUP, port: int = 3306, *, ingress_of: str = H8,
          target: str = "reporting-db") -> str:
    return "\\t".join([group, source, "False", "tcp", str(port), str(port), "None", "None", "None", ingress_of, target])


def account(*, facts: Optional[str] = None, groups: Sequence[str] = (DB_GROUP,),
            other_databases: Optional[dict[str, str]] = None,
            nics: Optional[dict[str, str]] = None, host_nics: str = f"interface\\t{INSTANCE}",
            secrets: Optional[dict[str, str]] = None, keys: Optional[dict[str, str]] = None,
            vpcs: Optional[dict[str, str]] = None, recorded: Optional[str] = None, tagged: str = "",
            rules: str = "", reach: str = "unreachable", online: bool = True, authorize: Optional[str] = None,
            host_answer: str = "echo Success") -> list[str]:
    """The stub account's arms for one scenario: the database (``facts``, the describe's text
    line), its groups and what else uses them, the secrets (name, KMS key id and full ARN by ARN), the
    keys (ARN and manager by key id), the VPCs, the recorded rule's answer, the rules on a group
    (``tagged``: dfr's tag filter; ``rules``: all), and the reach (until a rule is added)."""
    nics = {DB_GROUP: "interface\\tNone\\tamazon-rds\\tRDSNetworkInterface\\n" * 2, **(nics or {})}
    secrets = secrets if secrets is not None else {SECRET_ARN: "dfr-run\\tNone"}
    arms = ["*describe-instance-information*) echo " + ("Online" if online else "ConnectionLost") + ";;",
            f"*\"DBClusters[0].[Endpoint,Engine]\"*) printf '{CLUSTER}\\taurora-mysql\\n';;",
            f"*\"[0].[Endpoint\"*) printf '{facts or _facts()}\\n';;",
            f"*\"[0].VpcSecurityGroups[].VpcSecurityGroupId\"*) printf '{TAB.join(groups)}\\n';;",
            *[f"*\"DBInstances[?VpcSecurityGroups[?VpcSecurityGroupId=='{group}']]\"*) printf '{answer}';;"
              for group, answer in (other_databases or {}).items()],
            "*\"DBInstances[?VpcSecurityGroups\"*) ;;",
            "*\"DBClusters[?VpcSecurityGroups\"*) ;;",
            f"*describe-network-interfaces*\"Values={HOST_GROUP}\"*) printf '{host_nics}\\n';;"]
    for group, answer in nics.items():
        arms.append(f"*describe-network-interfaces*\"Values={group}\"*) printf '{answer}';;")
    arms.append("*describe-network-interfaces*) ;;")
    for arn, answer in secrets.items():
        # Name, KMS key id and ARN: the ARN asked for, unless the answer names another (a partial ARN's).
        answer = answer if answer.count("\\t") >= 2 else f"{answer}\\t{arn}"
        arms.append(f"*describe-secret*\"--secret-id {arn} \"*) printf '{answer}\\n';;")
    arms.append("*describe-secret*) echo 'An error occurred (ResourceNotFoundException) when calling it' >&2; "
                "exit 254;;")
    for key, answer in (keys or {}).items():
        arms.append(f"*describe-key*\"--key-id {key} \"*) printf '{answer}\\n';;")
    for group, vpc in (vpcs or {}).items():
        arms.append(f"*\"--group-ids {group} \"*) echo {vpc};;")
    arms.append('*"SecurityGroups[0].VpcId"*) echo vpc-1;;')
    if recorded is not None:
        arms.append(f"*--security-group-rule-ids*) {recorded};;")
    arms += [f"*describe-security-group-rules*tag:dfr:ingress-of*) printf '{tagged}';;",
             f"*describe-security-group-rules*) printf '{rules}';;",
             "*authorize-security-group-ingress*) " + (authorize or f"touch rule-made; echo {NEW_RULE}") + ";;",
             "*revoke-security-group-ingress*) ;;",
             '"iam put-role-policy"*) ;;',
             '"ssm send-command"*dfr-host-config*) echo command-host;;',
             '"ssm send-command"*dfr-secret.json*) echo command-secret;;',
             '*"--command-id command-secret"*"--query StandardOutputContent"*) echo steady;;',
             '"ssm send-command"*) echo command-reach;;',
             f'*"--command-id command-host"*"--query Status "*) {host_answer};;',
             '*"--query Status "*) echo Success;;',
             '*"--command-id command-host"*"--query StandardOutputContent"*) ;;',
             '*"--query StandardOutputContent"*) if [ -e rule-made ]; then echo reachable; else echo '
             f'{reach}; fi;;',
             '*"--query StandardErrorContent"*) ;;']
    return arms


def _run(tmp_path: Path, script: str, cases: Sequence[str], env: Optional[dict[str, str]] = None) -> Ran:
    return run_script(script, tmp_path, cases, defaults=(), env={"NO_COLOR": "1", **(env or {})},
                      name="dfr-access.sh")


def _writes(ran: Ran) -> list[str]:
    return [call for call in ran.calls if WRITES.search(call)]


def _said(ran: Ran) -> str:
    """What the run printed, its lines unfolded (say wraps at 76 columns, cmd with a backslash),
    without the copy markers."""
    text = re.sub(r"^ *-- (?:copy from here|to here).*\n", "", ran.out + ran.err, flags=re.M)
    return re.sub(r"\s+", " ", text.replace(" \\\n", " ").replace("\x1f", " "))


# --------------------------------------------------------------------------- the registries (NC-18)


def test_every_fetch_form_has_its_texts() -> None:
    assert runnable.FETCH_FORMS == ("prepare", "clone", "access", "stream", "teardown")
    for form in runnable.FETCH_FORMS:
        assert form in setup_cmd.RUN_SUMMARIES and form in commands._ADMIN_SHELL_SCRIPTS
        assert form == "prepare" or form in commands._TOO_LONG_THEN
    assert setup_cmd._LISTED == "prepare, clone, access, stream or teardown"
    assert "access" in setup_cmd.run_script() and "access" in setup_cmd.fetch_script(INSTANCE, "ap-northeast-2")


# --------------------------------------------------------------------------- the script, read first (NC-21, NC-22)


def test_the_values_dfr_run_shows_and_nothing_fixed_among_them() -> None:
    script = _script()
    values = script.split("exec 3>&2", 1)[0].split("main() {", 1)[1]
    assert re.findall(r"^([A-Z_]+)=", values, re.M) == ["REGION", "REPLICATOR_ROLE", "HOST_INSTANCE", "HOST_GROUPS",
                                                         "TARGET", "INGRESS_GROUP", "SHARED_GROUP", "MASTER_SECRET"]
    assert "# empty: no ingress rule is added (name one of reporting-db's groups)" in values
    assert "RECORDED_RULE" not in values and "WANTED_HOST" not in values
    assert re.fullmatch(r"# dsql-fallback-replicator \S+: the host's access to reporting-db for "
                        + re.escape(SERVICE_CONFIG) + r" \(target.existing; no clone\)", script.splitlines()[1])
    # With no policy to put (a password from the env file): no role to ask for, and dfr-run's
    # summary says the policy's condition, as the clone's (the review of re-test batch 2, UX-2).
    env_file = _config(credentials={"password_env": "DFR_PASSWORD", "username": "dfr"})
    assert "REPLICATOR_ROLE" not in _script(env_file).split("exec 3>&2", 1)[0]
    assert 'step · "no target policy: the password comes from the env file"' in _script(env_file)
    assert "it writes the host's target policy for a secret or IAM, " in setup_cmd.RUN_SUMMARIES["access"]


def test_the_first_run_says_what_it_reads_and_needs_the_rule(tmp_path: Path) -> None:
    ran = _run(tmp_path, _script(), account())
    said = _said(ran)
    assert ran.code == 1, said
    for line in ("✓ the replicator host i-0123456789abcdef0 is online in Session Manager",
                 "✓ reporting-db: Aurora MySQL cluster, available, port 3306",
                 "· deletion protection is on (dfr does not change it)",
                 "✓ secret dfr-run: there, not the master user's, AWS managed key",
                 f"· {DB_GROUP}: reporting-db only (2 RDS network interfaces)",
                 f"✓ the host's own group: {HOST_GROUP}",
                 "· the replicator host does not reach reporting-db on port 3306 yet",
                 "✓ the host's target policy dsql-fallback-replicator-target-",
                 # Put again on every run, as the clone's (re-test Q-32).
                 "on the role dfr-host-role: written; the target's secrets",
                 "✓ recorded on the host: config.d/50-access.yaml (not reached yet)",
                 "access not done; 1 item needs you:",
                 f"cd ~/dfr-setup && INGRESS_GROUP={DB_GROUP} ./dfr-run access"):
        assert line in said, line
    assert [call.split()[:2] for call in _writes(ran)] == [["iam", "put-role-policy"], ["ssm", "send-command"]]
    assert "'target.access.reached=no'" in ran.host_command()
    assert "ingress_rule" not in ran.host_command()


def test_the_second_run_with_the_group_adds_one_tagged_rule_and_is_ready(tmp_path: Path) -> None:
    ran = _run(tmp_path, _script(), account(), env={"INGRESS_GROUP": DB_GROUP})
    said = _said(ran)
    assert ran.code == 0, said
    [add] = [call for call in ran.calls if "authorize-security-group-ingress" in call]
    assert f"--group-id {DB_GROUP} " in add and '"UserIdGroupPairs": [{"GroupId": "' + HOST_GROUP in add
    assert f"Tags=[{{Key=dfr:ingress-of,Value={H8}}},{{Key=dfr:target,Value=reporting-db}}]" in add
    assert "--cidr" not in add and "0.0.0.0" not in add
    assert f"✓ ingress rule {NEW_RULE} on {DB_GROUP}: tcp 3306 from {HOST_GROUP} (tagged dfr:ingress-of={H8})" in said
    assert "access ready: reporting-db, port 3306" in said
    assert said.index("next: [host] see now what reporting-db's owner must change (read-only): dfr check") \
        < said.index("then: [host] once nothing replicates from reporting-db into DSQL, start replication:"
                     " dfr start") < said.index("access ready")
    # The words NC-33 keeps for configure's choice alone (F-UX-14).
    assert "cut over day" not in said
    command = ran.host_command()
    for value in ("target.access.database=reporting-db", "target.access.reached=yes",
                  f"target.access.ingress_rule={NEW_RULE}", f"target.access.ingress_group={DB_GROUP}",
                  f"target.access.source_group={HOST_GROUP}", "target.access.port=3306"):
        assert f"'{value}'" in command
    assert command.startswith("/usr/local/bin/dfr config set --by setup-access ") and command.endswith(" --yes")


def test_a_second_run_with_the_same_values_changes_only_the_policy_and_the_record(tmp_path: Path) -> None:
    record = AccessRecord(database="reporting-db", reached=True, ingress_rule=NEW_RULE, ingress_group=DB_GROUP,
                          source_group=HOST_GROUP, port=3306)
    ran = _run(tmp_path, _script(record=record), account(recorded=f"printf '{_rule()}\\n'", reach="reachable"),
               env={"INGRESS_GROUP": DB_GROUP})
    assert ran.code == 0, _said(ran)
    assert [call.split()[:2] for call in _writes(ran)] == [["iam", "put-role-policy"], ["ssm", "send-command"]]
    assert f"· ingress rule {NEW_RULE} on {DB_GROUP}: there already (dfr's)" in _said(ran)
    assert "· INGRESS_GROUP not used: the host reaches reporting-db already" in _said(ran)
    assert f"'target.access.ingress_rule={NEW_RULE}'" in ran.host_command()


@pytest.mark.parametrize("facts, words", [
    (_facts(endpoint="reporting-db.cluster-zzzz.ap-northeast-2.rds.amazonaws.com"),
     "endpoint is reporting-db.cluster-zzzz.ap-northeast-2.rds.amazonaws.com, not target.host"),
    (_facts(engine="aurora-postgresql"), "reporting-db is aurora-postgresql; the configuration says aurora-mysql"),
    (_facts(source="arn:aws:rds:us-east-1:111122223333:cluster:main"), "is a read replica of"),
    (_facts(status="stopped"), "reporting-db is stopped: nothing was changed"),
    (_facts(port=3307), "reporting-db listens on 3307, the configuration on 3306"),
    (_facts(endpoint="bad;host"), "the endpoint of reporting-db, bad?host, is not a host name"),
])
def test_each_read_stop_changes_nothing(tmp_path: Path, facts: str, words: str) -> None:
    ran = _run(tmp_path, _script(), account(facts=facts))
    assert ran.code == 1 and words in _said(ran), _said(ran)
    # The stop's line says where (the 2026-12-18 end), and why when the script names it.
    assert "nothing was changed" in _said(ran) and "stopped while reading reporting-db: " in _said(ran)
    assert _writes(ran) == []


def test_the_endpoint_compares_without_case_and_a_wrong_one_names_the_fix(tmp_path: Path) -> None:
    ran = _run(tmp_path, _script(), account(facts=_facts(endpoint=CLUSTER.upper())))
    assert "✓ reporting-db: Aurora MySQL cluster" in _said(ran)
    other = "reporting-db.cluster-zzzz.ap-northeast-2.rds.amazonaws.com"
    ran = _run(tmp_path / "2", _script(), account(facts=_facts(endpoint=other)))
    assert f"first, [host] set target.host to it: dfr config set target.host={other}" in _said(ran)


def test_an_instance_of_a_cluster_is_told_to_name_the_cluster(tmp_path: Path) -> None:
    cfg = _config(host=DB_INSTANCE, platform="rds")
    script = _script(cfg)
    assert "describe-db-instances --db-instance-identifier" in script and "DbiResourceId" in script
    ran = _run(tmp_path, script, account(facts=_facts(endpoint=DB_INSTANCE, part_of="reporting-db-cluster")))
    said = _said(ran)
    assert "reporting-db is an instance of the cluster reporting-db-cluster: name the cluster" in said
    assert (f"dfr config set target.existing=reporting-db-cluster target.host={CLUSTER} target.platform=aurora"
            in said)
    assert ran.code == 1 and _writes(ran) == []


def test_iam_off_stops_a_configuration_that_logs_in_with_iam(tmp_path: Path) -> None:
    cfg = _config("aurora-postgresql", credentials={"iam_auth": True, "username": "dfr"})
    ran = _run(tmp_path, _script(cfg), account(facts=_facts(engine="aurora-postgresql", port=5432)))
    assert "IAM database authentication is off on reporting-db" in _said(ran) and ran.code == 1
    assert _writes(ran) == []
    ran = _run(tmp_path / "on", _script(cfg), account(facts=_facts(engine="aurora-postgresql", port=5432,
                                                                    iam="True")), env={"INGRESS_GROUP": DB_GROUP})
    assert ran.code == 0, _said(ran)
    policy = json.loads(ran.file("dfr-target-policy.json"))
    [connect] = [s for s in policy["Statement"] if s["Action"] == ["rds-db:connect"]]
    assert "cluster-ABCDEFGHIJ" in json.dumps(connect)
    # The IAM database user first: dfr check and start pass only once it is there (F-UX-06).
    said = _said(ran)
    assert said.index("next: [host] print the statements that make reporting-db's IAM database user, for its"
                      " owner (printed, not run): dfr setup sql") \
        < said.index("then: [host] see now what reporting-db's owner must change (read-only): dfr check") \
        < said.index("then: [host] once nothing replicates from reporting-db into DSQL") < said.index("access ready")
    assert "[reporting-db's owner]" not in said
    # Not done: the needs alone, no step after them.
    ran = _run(tmp_path / "not-done", _script(cfg), account(facts=_facts(engine="aurora-postgresql", port=5432,
                                                                          iam="True")))
    assert ran.code == 1 and "dfr setup sql" not in _said(ran)


def test_the_facts_and_the_platform_are_looks_not_stops(tmp_path: Path) -> None:
    ran = _run(tmp_path, _script(), account(facts=_facts(engine="mysql", protected="False", tag="app")),
               env={"INGRESS_GROUP": DB_GROUP})
    said = _said(ran)
    assert ran.code == 0, said
    assert "· deletion protection is off (dfr does not change it)" in said
    assert "! reporting-db is tagged dfr:fallback-of=app: a clone dfr made; was target.clone_of meant?" in said
    assert ("· target.platform is aurora; reporting-db is rds (on the host: dfr config set target.platform=rds)"
            in said)


# --------------------------------------------------------------------------- the secrets (NC-24)


def test_the_master_user_s_secret_needs_master_secret_yes(tmp_path: Path) -> None:
    cfg = _config(credentials={"secret_arn": MASTER})
    cases = account(facts=_facts(master=MASTER), secrets={MASTER: "rds!cluster-1111\\tNone"})
    ran = _run(tmp_path, _script(cfg), cases)
    said = _said(ran)
    assert "the secret rds!cluster-1111 is reporting-db's master user's: the host would hold its password" in said
    # Two steps, each with its own command (F-UX-09).
    assert said.index("first, [host] print the statements of a dedicated account for reporting-db's owner:"
                      " dfr setup sql") \
        < said.index("then, [host] put its username and password in a secret (runbook, Database accounts) and point"
                     ' dfr at it: dfr config set "target.credentials.secret_arn=<secret-arn>"') \
        < said.index("next: [admin shell] run it again once that is done")
    assert "stopped while checking the secrets: a step failed" in said
    assert "or, to accept the master user's secret instead: cd ~/dfr-setup && MASTER_SECRET=yes ./dfr-run access" \
        in said
    assert ran.code == 1 and _writes(ran) == []
    ran = _run(tmp_path / "yes", _script(cfg), cases, env={"MASTER_SECRET": "yes", "INGRESS_GROUP": DB_GROUP})
    assert ran.code == 0, _said(ran)


def test_another_database_s_managed_secret_and_a_missing_one_stop(tmp_path: Path) -> None:
    cfg = _config(credentials={"secret_arn": OTHER_MASTER})
    ran = _run(tmp_path, _script(cfg), account(facts=_facts(master=MASTER), secrets={
        OTHER_MASTER: "rds!cluster-2222\\tNone"}))
    assert "the secret rds!cluster-2222 is an RDS-managed secret of another database" in _said(ran)
    assert f"dfr config set target.credentials.secret_arn={MASTER}" in _said(ran)
    assert _writes(ran) == []
    ran = _run(tmp_path / "gone", _script(), account(secrets={}))
    assert f"the secret {SECRET_ARN} is not there (target.credentials.secret_arn)" in _said(ran)
    assert _writes(ran) == []


def _policy(tmp_path: Path, first: Optional[str], second: Optional[str]) -> dict[str, Any]:
    """The target policy of a run whose two secrets use ``first`` and ``second`` (a customer key's
    ARN, or None for the AWS managed key)."""
    cfg = _config(admin_credentials={"secret_arn": ADMIN_SECRET})
    keys, secrets = {}, {}
    for arn, name, key in ((SECRET_ARN, "dfr-run", first), (ADMIN_SECRET, "dfr-admin", second)):
        secrets[arn] = f"{name}\\t{'alias/' + name if key else 'None'}"
        if key:
            keys[f"alias/{name}"] = f"{key}\\tCUSTOMER"
    ran = _run(tmp_path, _script(cfg), account(secrets=secrets, keys=keys), env={"INGRESS_GROUP": DB_GROUP})
    assert ran.code == 0, _said(ran)
    return json.loads(ran.file("dfr-target-policy.json"))


@pytest.mark.parametrize("first, second", list(itertools.product([KEY, None], [OTHER_KEY, None])))
def test_a_customer_key_gets_decrypt_through_secrets_manager_only(tmp_path: Path, first: Optional[str],
                                                                  second: Optional[str]) -> None:
    policy = _policy(tmp_path, first, second)
    keyed = {s["Sid"]: s for s in policy["Statement"] if s["Sid"].startswith("TargetSecretKey")}
    # The secrets sorted (setup_cmd._secret_arns): the admin's is the first.
    expected = {f"TargetSecretKey{n}": (key, arn) for n, (arn, key) in
                enumerate(sorted([(SECRET_ARN, first), (ADMIN_SECRET, second)]), 1) if key}
    assert set(keyed) == set(expected)
    for sid, (key, arn) in expected.items():
        assert keyed[sid]["Resource"] == key and keyed[sid]["Action"] == ["kms:Decrypt"]
        assert keyed[sid]["Condition"] == {"StringEquals": {
            "kms:ViaService": "secretsmanager.ap-northeast-2.amazonaws.com", "kms:EncryptionContext:SecretARN": arn}}
    [secrets] = [s for s in policy["Statement"] if s["Sid"] == "TargetSecrets"]
    assert sorted(secrets["Resource"]) == sorted([SECRET_ARN, ADMIN_SECRET])


def test_an_aws_managed_key_by_its_arn_is_no_statement(tmp_path: Path) -> None:
    ran = _run(tmp_path, _script(), account(secrets={SECRET_ARN: "dfr-run\\tarn:aws:kms:x:1:key/aws"},
                                            keys={"arn:aws:kms:x:1:key/aws": "arn:aws:kms:x:1:key/aws\\tAWS"}),
               env={"INGRESS_GROUP": DB_GROUP})
    policy = json.loads(ran.file("dfr-target-policy.json"))
    assert [s["Sid"] for s in policy["Statement"]] == ["TargetSecrets"]


# --------------------------------------------------------------------------- the groups (NC-55, NC-27, H14)


def test_a_shared_group_is_named_and_refused_without_shared_group_yes(tmp_path: Path) -> None:
    cases = account(groups=(DB_GROUP, SHARED_GROUP), other_databases={SHARED_GROUP: "sales-db\\tNone\\nhr-db\\tNone\\n"},
                    nics={SHARED_GROUP: "interface\\ti-0fff6666aaaa7777b\\tNone\\tPrimary\\n"})
    ran = _run(tmp_path, _script(), cases)
    said = _said(ran)
    assert (f"! {SHARED_GROUP}: also 2 other databases (sales-db, hr-db) and 1 EC2 instance (i-0fff6666aaaa7777b):"
            " a rule there lets the host reach them too") in said
    # Two groups, one of them shared: the run line names the one that serves only the database.
    assert f"INGRESS_GROUP={DB_GROUP} ./dfr-run access" in said
    ran = _run(tmp_path / "shared", _script(), cases, env={"INGRESS_GROUP": SHARED_GROUP})
    said = _said(ran)
    assert f"INGRESS_GROUP={SHARED_GROUP} also serves other resources (above)" in said and ran.code == 1
    # The group that serves only the database first; the shared one second, after what it lets in (F-UX-05).
    # The stop's line, then next: (the 2026-12-18 end).
    assert said.index("stopped while checking INGRESS_GROUP: a step failed") \
        < said.index(f"next: [admin shell] name {DB_GROUP}, which serves only reporting-db:"
                     f" cd ~/dfr-setup && INGRESS_GROUP={DB_GROUP} ./dfr-run access") \
        < said.index(f"or, to accept {SHARED_GROUP}, whose rule lets the host reach those resources too:"
                     f" cd ~/dfr-setup && INGRESS_GROUP={SHARED_GROUP} SHARED_GROUP=yes ./dfr-run access")
    assert _writes(ran) == []
    ran = _run(tmp_path / "yes", _script(), cases, env={"INGRESS_GROUP": SHARED_GROUP, "SHARED_GROUP": "yes"})
    assert ran.code == 0, _said(ran)


@pytest.mark.parametrize("only, next_line", [
    ((), "next: [admin shell] ask reporting-db's owner to attach a group that serves only reporting-db, then name it"),
    (("sg-0eee5555ffff6666a",), f"next: [admin shell] name one of {DB_GROUP}, sg-0eee5555ffff6666a, which serve only"
     " reporting-db"),
])
def test_a_shared_group_s_stop_names_no_group_it_cannot_tell(tmp_path: Path, only: tuple[str, ...],
                                                              next_line: str) -> None:
    groups = (SHARED_GROUP,) if not only else (DB_GROUP, *only, SHARED_GROUP)
    nics = {SHARED_GROUP: "interface\\ti-0fff6666aaaa7777b\\tNone\\tPrimary\\n",
            **{group: "interface\\tNone\\tamazon-rds\\tRDSNetworkInterface\\n" for group in only}}
    ran = _run(tmp_path, _script(), account(groups=groups, nics=nics), env={"INGRESS_GROUP": SHARED_GROUP})
    said = _said(ran)
    assert ran.code == 1 and next_line in said, said
    assert "cd ~/dfr-setup && INGRESS_GROUP=\"<security-group-id>\" ./dfr-run access" in said
    assert f"INGRESS_GROUP={SHARED_GROUP} SHARED_GROUP=yes ./dfr-run access" in said and _writes(ran) == []


def test_two_groups_not_shared_give_the_placeholder(tmp_path: Path) -> None:
    other = "sg-0eee5555ffff6666a"
    ran = _run(tmp_path, _script(), account(groups=(DB_GROUP, other), nics={
        other: "interface\\tNone\\tamazon-rds\\tRDSNetworkInterface\\n"}))
    assert 'INGRESS_GROUP="<security-group-id>" ./dfr-run access' in _said(ran)


def test_a_group_that_is_not_the_database_s_or_in_another_vpc_stops(tmp_path: Path) -> None:
    ran = _run(tmp_path, _script(), account(), env={"INGRESS_GROUP": "sg-0123456789abcdef9"})
    assert "INGRESS_GROUP=sg-0123456789abcdef9 is not one of reporting-db's security groups" in _said(ran)
    assert _writes(ran) == []
    ran = _run(tmp_path / "vpc", _script(), account(vpcs={DB_GROUP: "vpc-2"}), env={"INGRESS_GROUP": DB_GROUP})
    said = _said(ran)
    assert f"INGRESS_GROUP={DB_GROUP} is in vpc-2, the host in vpc-1" in said
    # Every group of the database is in its VPC: no group to name (F-UX-16).
    assert ("next: [admin shell] reporting-db's owner routes between the two VPCs (peering or a transit gateway) and adds a rule"
            " (runbook, Using an existing database); then run it again without INGRESS_GROUP: cd ~/dfr-setup && ./dfr-run access") in said
    assert "name a group in" not in said and "stopped while checking INGRESS_GROUP: a step failed" in said
    assert _writes(ran) == []


def test_a_host_without_a_group_of_its_own_gets_no_rule(tmp_path: Path) -> None:
    ran = _run(tmp_path, _script(), account(host_nics=f"interface\\t{INSTANCE}\\ninterface\\ti-0other"),
               env={"INGRESS_GROUP": DB_GROUP})
    said = _said(ran)
    assert "authorize-security-group-ingress" not in " ".join(ran.calls)
    assert 'HOST_GROUPS="<security-group-id>" ./dfr-run access' in said


@pytest.mark.parametrize("value, name", [("sg-1;reboot", "INGRESS_GROUP"), ("no", "SHARED_GROUP"),
                                         ("y", "MASTER_SECRET"), ("db$(x)", "TARGET"),
                                         ("sg-0ccc3333dddd4444e,sg-1", "HOST_GROUPS")])
def test_a_value_the_run_line_gives_is_checked_before_any_call(tmp_path: Path, value: str, name: str) -> None:
    ran = _run(tmp_path, _script(), account(), env={name: value})
    assert ran.code == 1 and f"{name}, " in _said(ran) and ran.calls == []


# --------------------------------------------------------------------------- the rule (NC-26, NC-27, NC-56)


def test_no_rule_when_the_host_reaches_or_when_the_reach_is_unknown(tmp_path: Path) -> None:
    ran = _run(tmp_path, _script(), account(reach="reachable"), env={"INGRESS_GROUP": DB_GROUP})
    assert ran.code == 0 and "authorize" not in " ".join(ran.calls)
    ran = _run(tmp_path / "offline", _script(), account(online=False), env={"INGRESS_GROUP": DB_GROUP})
    said = _said(ran)
    assert "authorize" not in " ".join(ran.calls) and ran.code == 1
    assert "not checked (Session Manager: ConnectionLost); no rule was added" in said
    # Offline: the record is the host's to write, with the command that asks.
    assert "dfr config set --by setup-access 'target.access.database=reporting-db'" in said
    assert "--yes" not in said.split("the host's record of the access: not written")[-1]


@pytest.mark.parametrize("note, line", [
    (f"dsql-fallback-replicator {H8}", f"has a rule dfr added before whose tags are gone ({NEW_RULE})"),
    ("the app team rule", f"{DB_GROUP} already lets {HOST_GROUP} in on tcp 3306 (a rule dfr did not add"),
])
def test_a_duplicate_is_kept_and_never_recorded(tmp_path: Path, note: str, line: str) -> None:
    duplicate = ("echo 'An error occurred (InvalidPermission.Duplicate) when calling it' >&2; exit 254")
    rules = f"{NEW_RULE}\\t{HOST_GROUP}\\tFalse\\ttcp\\t3306\\t3306\\tNone\\tNone\\tNone\\t{note}\\n"
    ran = _run(tmp_path, _script(), account(authorize=duplicate, rules=rules), env={"INGRESS_GROUP": DB_GROUP})
    assert line in _said(ran)
    assert "ingress_rule" not in ran.host_command() and "revoke" not in " ".join(ran.calls)


def test_a_tagged_rule_there_is_taken_not_added_again(tmp_path: Path) -> None:
    tagged = f"{NEW_RULE}\\t{HOST_GROUP}\\tFalse\\ttcp\\t3306\\t3306\\tNone\\tNone\\tNone\\tdfr\\n"
    ran = _run(tmp_path, _script(), account(tagged=tagged), env={"INGRESS_GROUP": DB_GROUP})
    assert "authorize" not in " ".join(ran.calls)
    assert f"· ingress rule {NEW_RULE} on {DB_GROUP}: there already (dfr's)" in _said(ran)
    assert f"'target.access.ingress_rule={NEW_RULE}'" in ran.host_command()


def test_the_recorded_rule_of_a_replaced_host_is_revoked_once_after_the_new_one(tmp_path: Path) -> None:
    record = AccessRecord(database="reporting-db", reached=True, ingress_rule=OLD_RULE, ingress_group=DB_GROUP,
                          source_group=OLD_SOURCE, port=3306)
    ran = _run(tmp_path, _script(record=record), account(recorded=f"printf '{_rule(source=OLD_SOURCE)}\\n'"))
    said = _said(ran)
    assert ran.code == 0, said
    changes = [call for call in ran.calls if re.search("authorize-|revoke-", call)]
    assert [call.split()[1] for call in changes] == ["authorize-security-group-ingress",
                                                     "revoke-security-group-ingress"]
    assert f"--group-id {DB_GROUP} --security-group-rule-ids {OLD_RULE}" in changes[1]
    assert f"✓ ingress rule {OLD_RULE} on {DB_GROUP} revoked: its source {OLD_SOURCE} is not the host's group now" \
        in said
    assert f"'target.access.ingress_rule={NEW_RULE}'" in ran.host_command()


def test_another_group_than_the_recorded_rule_s_stops_before_a_second_rule(tmp_path: Path) -> None:
    """F-8 (b): a second rule would replace the first in the record, and the first stay at teardown."""
    other = "sg-0eee5555ffff6666a"
    record = AccessRecord(database="reporting-db", reached=True, ingress_rule=NEW_RULE, ingress_group=DB_GROUP,
                          source_group=HOST_GROUP, port=3306)
    cases = account(groups=(DB_GROUP, other), recorded=f"printf '{_rule()}\\n'", nics={
        other: "interface\\tNone\\tamazon-rds\\tRDSNetworkInterface\\n"})
    ran = _run(tmp_path, _script(record=record), cases, env={"INGRESS_GROUP": other})
    said = _said(ran)
    assert ran.code == 1 and _writes(ran) == [], said
    assert (f"INGRESS_GROUP={other} is not the group of dfr's recorded rule {NEW_RULE} ({DB_GROUP}): a second"
            " rule would go unrecorded, and stay at teardown: nothing was changed") in said
    assert (f"next: [admin shell] run it again without INGRESS_GROUP, which keeps the recorded rule; to use {other} instead,"
            f" revoke {NEW_RULE} first: cd ~/dfr-setup && ./dfr-run access") in said
    assert "stopped while checking the recorded rule: a step failed" in said
    # Its own group, as before.
    ran = _run(tmp_path / "same", _script(record=record), cases, env={"INGRESS_GROUP": DB_GROUP})
    assert ran.code == 0 and "is not the group of dfr's recorded rule" not in _said(ran), _said(ran)
    assert f"'target.access.ingress_rule={NEW_RULE}'" in ran.host_command()


def test_a_partial_secret_arn_is_told_its_full_one(tmp_path: Path) -> None:
    """F-8 (a): IAM matches the target policy's resource and the key's encryption context to the full ARN."""
    partial = SECRET_ARN.rsplit("-", 1)[0]
    cfg = _config(credentials={"secret_arn": partial})
    ran = _run(tmp_path, _script(cfg), account(secrets={partial: f"dfr-run\\tNone\\t{SECRET_ARN}"}))
    said = _said(ran)
    assert ran.code == 1 and _writes(ran) == [], said
    assert (f"target.credentials.secret_arn is a partial ARN, which the target policy would not match: the host"
            f" could not read dfr-run: nothing was changed first, [host] set its full ARN: dfr config set"
            f" target.credentials.secret_arn={SECRET_ARN}") in said
    assert "stopped while checking the secrets: a step failed" in said
    bad = _run(tmp_path / "bad", _script(cfg), account(secrets={partial: "dfr-run\\tNone\\tarn;x"}))
    assert bad.code == 1 and "dfr config set" not in _said(bad) and _writes(bad) == []


def test_a_recorded_rule_gone_or_not_bound_is_never_revoked(tmp_path: Path) -> None:
    record = AccessRecord(database="reporting-db", reached=True, ingress_rule=OLD_RULE, ingress_group=DB_GROUP,
                          source_group=HOST_GROUP, port=3306)
    gone = "echo 'An error occurred (InvalidSecurityGroupRuleId.NotFound) when calling it' >&2; exit 254"
    ran = _run(tmp_path, _script(record=record), account(recorded=gone, reach="reachable"))
    assert f"· the recorded rule {OLD_RULE} is gone" in _said(ran) and "ingress_rule" not in ran.host_command()
    ran = _run(tmp_path / "unbound", _script(record=record),
               account(recorded=f"printf '{_rule(ingress_of='other')}\\n'", reach="reachable"))
    said = _said(ran)
    assert f"rule {OLD_RULE} on {DB_GROUP} is not the rule dfr recorded: kept; revoke it yourself" in said
    assert "revoke-security-group-ingress" not in " ".join(ran.calls) and "ingress_rule" not in ran.host_command()


def test_a_rule_that_does_not_help_says_where_to_look(tmp_path: Path) -> None:
    ran = _run(tmp_path, _script(), account(authorize=f"echo {NEW_RULE}"), env={"INGRESS_GROUP": DB_GROUP})
    said = _said(ran)
    assert f"even with the rule on {DB_GROUP}; check the security groups (the host's outbound rules too)" in said
    assert f"'target.access.ingress_rule={NEW_RULE}'" in ran.host_command() and "'target.access.reached=no'" in \
        ran.host_command()


def test_the_host_s_refusal_is_its_unset_need(tmp_path: Path) -> None:
    refusal = ("echo Failed;;\n  *\"--command-id command-host\"*\"--query StandardErrorContent\"*) echo 'error: no';"
               " echo '    dfr config set target.access.port='")
    ran = _run(tmp_path, _script(), account(reach="reachable", host_answer=refusal))
    assert "the host did not take the record: no" in _said(ran) and ran.code == 1


# --------------------------------------------------------------------------- NC-29: what the script never holds


def _variants() -> list[tuple[str, ReplicatorConfig, Optional[AccessRecord]]]:
    record = AccessRecord(database="reporting-db", reached=True, ingress_rule=OLD_RULE, ingress_group=DB_GROUP,
                          source_group=HOST_GROUP, port=3306)
    found = []
    for engine, (host, platform) in itertools.product(("aurora-mysql", "aurora-postgresql"), (
            (CLUSTER, "aurora"), (DB_INSTANCE, "rds"), (CLUSTER, "rds"))):
        for label, credentials in (("secret", {"secret_arn": SECRET_ARN}), ("rds", {"secret_arn": MASTER}),
                                   ("env", {"password_env": "DFR_PASSWORD", "username": "dfr"}),
                                   ("iam", {"iam_auth": True, "username": "dfr"})):
            if label == "iam" and engine == "aurora-mysql":
                continue                        # refused by the model (not verified)
            for admin in (None, {"secret_arn": ADMIN_SECRET}):
                target: dict[str, Any] = {"credentials": credentials}
                if admin:
                    target["admin_credentials"] = admin
                cfg = _config(engine, host=host, platform=platform, **target)
                for rec in (None, record):
                    found.append((f"{engine}-{platform}-{host[:14]}-{label}-{bool(admin)}-{bool(rec)}", cfg, rec))
    return found


NEVER = ("modify-db", "create-db", "restore-db", "delete-", "reboot", "parameter-group", "add-tags-to-resource",
         "create-tags", "manage-master-user-password", "create-security-group", "--cidr", "0.0.0.0",
         "--apply-immediately", "get-secret-value", "ORIGINAL_SECRET", "OLD_SECRETS", "SOURCE_CLUSTER",
         "SOURCE_INSTANCE", "FALLBACK_")


@pytest.mark.parametrize("label, cfg, record", _variants(), ids=[v[0] for v in _variants()])
def test_the_script_holds_none_of_the_clone_s_changes(label: str, cfg: ReplicatorConfig,
                                                       record: Optional[AccessRecord]) -> None:
    script = _script(cfg, record=record)
    assert [word for word in NEVER if word in script] == []
    revokes = [line for line in script.splitlines() if "revoke-security-group-ingress" in line]
    assert len(revokes) == 1 and '--group-id "$RECORDED_GROUP"' in revokes[0]
    assert script.count('--security-group-rule-ids "$RECORDED_RULE" 2>&1') == 1
    [add] = [i for i, line in enumerate(script.splitlines()) if "authorize-security-group-ingress" in line]
    assert '--group-id "$GROUP"' in script.splitlines()[add] and "UserIdGroupPairs" in script
    # send-command only in ssm_run, whose files are the reach's, the record's and the permission's.
    assert [line.strip()[:22] for line in script.splitlines() if "ssm send-command" in line] == ["if ! id=$(aws ssm send"]
    assert {match for match in re.findall(r"ssm_run (\S+)", script)} == {
        "dfr-reach.json", "dfr-host-config.json", "FILE", *(["dfr-secret.json"] if "secret_probe" in script else [])}
    # 40,500 since decisions A and C of the 2026-12-20 retest, in the helpers every form holds (the
    # live line's count and the cut that keeps it, its cyan time, a ! row yellow): 40,304 at its worst.
    # 41,710 since the wait until AWS has applied the target policy (the test of 2026-12-24,
    # setup_cmd._permission_lines): 41,709 at its worst.
    assert len(setup_cmd.packed(script)) <= setup_cmd.SSM_SAFE and len(script.encode()) <= 41_710


def test_every_credential_variant_runs_under_set_u(tmp_path: Path) -> None:
    """The script's own set -u (``set -euo pipefail``) with each credential variant, with and
    without admin_credentials and a record, on PostgreSQL's cluster; each shape once more (R2-01)."""
    chosen = [v for v in _variants() if v[1].target.engine == "aurora-postgresql" and v[1].target.platform == "aurora"]
    chosen += [v for v in _variants() if v[1].target.platform == "rds" and "-secret-True-True" in v[0]]
    for number, (label, cfg, record) in enumerate(chosen):
        engine = cfg.target.engine
        instance = ".cluster-" not in cfg.target.host
        facts = _facts(endpoint=cfg.target.host, port=cfg.target.effective_port,
                       engine=engine if cfg.target.platform == "aurora" else engine.removeprefix("aurora-")
                       .replace("postgresql", "postgres"), iam="True", master=MASTER,
                       part_of="None" if instance else None)
        secrets = {SECRET_ARN: "dfr-run\\tNone", MASTER: "rds!cluster-1111\\tNone", ADMIN_SECRET: "dfr-admin\\tNone"}
        ran = _run(tmp_path / str(number), _script(cfg, record=record),
                   account(facts=facts, secrets=secrets, recorded=f"printf '{_rule()}\\n'" if record else None),
                   env={"MASTER_SECRET": "yes", "INGRESS_GROUP": DB_GROUP})
        assert "unbound variable" not in ran.err, (label, ran.err)
        assert ran.code in (0, 1), (label, _said(ran))


# --------------------------------------------------------------------------- NC-20: the refusals


def test_the_access_script_is_refused_with_clone_of_or_neither_key() -> None:
    clone = ReplicatorConfig.model_validate({**copy.deepcopy(_MINIMAL), "target": {
        **_MINIMAL["target"], "clone_of": "orig"}})
    with pytest.raises(ConfigError) as caught:
        setup_access.render_access(clone, SERVICE_CONFIG)
    assert caught.value.what.startswith("target.clone_of is set: the clone's script makes the target")
    # The command's note says what it does (F-UX-20).
    assert caught.value.action == "create the clone, which grants its access (getting started, Create the clone)"
    assert [c.text for c in caught.value.commands] == ["cd ~/dfr-setup && ./dfr-run clone"]
    neither = ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL))
    with pytest.raises(ConfigError) as caught:
        setup_access.render_access(neither, SERVICE_CONFIG)
    assert caught.value.what == "target.existing is not set: say which database this is"
    assert [c.text for c in caught.value.commands] == ["dfr config set target.existing=app baseline.mode=snapshot"]
    alias = ReplicatorConfig.model_validate({**copy.deepcopy(_MINIMAL), "target": {
        **_MINIMAL["target"], "host": "db.example.com"}})
    with pytest.raises(ConfigError) as caught:
        setup_access.render_access(alias, SERVICE_CONFIG)
    assert "Using it as a continuous replica" in (caught.value.action or "") and caught.value.commands == ()


def test_a_rehearsal_on_the_service_s_stream_and_a_standing_teardown_are_refused() -> None:
    cfg = _config()
    with pytest.raises(ConfigError) as caught:
        setup_access.access_refusal(cfg, "/etc/dsql-fallback-replicator/rehearsal.yaml",
                                    service_stream=cfg.source.kinesis_stream_arn)
    assert "this rehearsal reads the service's Kinesis stream" in caught.value.what
    setup_access.access_refusal(cfg, SERVICE_CONFIG, service_stream=cfg.source.kinesis_stream_arn)
    from dsql_fallback_replicator.cli.teardown_cmd import TeardownRecord

    record = TeardownRecord(host_done_at=NOW, by="x", rolled_back=False, delete_clone=False, clone=None,
                            original=None, region="ap-northeast-2", kinesis_stream_arn=cfg.source.kinesis_stream_arn,
                            cdc_stream_id=None, instance_id=None, role=None)
    with pytest.raises(ConfigError) as caught:
        setup_access.teardown_refusal(record, SERVICE_CONFIG)
    assert caught.value.what.startswith("the fallback was taken down at 2026-12-01 05:00 UTC (teardown.json)")
    assert [c.text for c in caught.value.commands] == ["cd ~/dfr-setup && ./dfr-run teardown",
                                                       "cd ~/dfr-setup && ./dfr-run prepare"]
    setup_access.teardown_refusal(None, SERVICE_CONFIG)


def test_dfr_setup_access_and_clone_refuse_with_an_empty_stdout(tmp_path: Path) -> None:
    neither = ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL))
    ran = host_setup(tmp_path, neither, ["setup", "access"])
    assert ran.code == 2 and ran.out == "" and "target.existing is not set" in ran.err
    ran = host_setup(tmp_path, _config(), ["setup", "clone"])
    assert ran.code == 2 and ran.out == "" and "target.existing is set: no clone is made" in ran.err
    assert "./dfr-run access" in ran.err
    assert ("next: [admin shell] grant the host's access to reporting-db (getting started, Grant access to an"
            " existing database):") in re.sub(r"\s+", " ", ran.err)
    # Packed, as the admin shell's tools ask it: plain it is past what reaches an older client.
    ran = host_setup(tmp_path, _config(), ["setup", "access", "--packed"])
    assert ran.code == 0, ran.err
    import base64
    import gzip

    script = gzip.decompress(base64.b64decode(ran.out)).decode()
    assert 'HOST_GROUPS="${HOST_GROUPS:-sg-0aaa1111bbbb2222c}"' in script and INSTANCE in script
    ran = host_setup(tmp_path, _config(), ["setup", "access"])
    assert ran.code == 2 and ran.out == "" and "too long to come unpacked" in ran.err


def test_a_teardown_record_refuses_through_the_command(tmp_path: Path) -> None:
    from dsql_fallback_replicator.cli.teardown_cmd import TeardownRecord

    cfg = _config()
    record = TeardownRecord(host_done_at=NOW, by="x", rolled_back=False, delete_clone=False, clone=None,
                            original=None, region="ap-northeast-2", kinesis_stream_arn=cfg.source.kinesis_stream_arn,
                            cdc_stream_id=None, instance_id=None, role=None)
    ran = host_setup(tmp_path, cfg, ["setup", "access"], record=record)
    assert ran.code == 2 and ran.out == "" and "the fallback was taken down at" in ran.err


# --------------------------------------------------------------------------- the preparation (NC-15)


def test_the_preparation_in_existing_mode_makes_no_parameter_group() -> None:
    for engine, platform, host in (("aurora-mysql", "rds", DB_INSTANCE), ("aurora-mysql", "aurora", CLUSTER),
                                   ("aurora-postgresql", "aurora", CLUSTER)):
        cfg = _config(engine, host=host, platform=platform)
        script = setup_cmd.render_cli(cfg, SERVICE_CONFIG, role="dfr-host-role", instance_id=INSTANCE)
        assert "PARAMETER_GROUP_FAMILY" not in script and "create-db-" not in script
        assert f"dfr-{H8}" not in script
        assert ('step · "the target exists (target.existing): no parameter group is made for it (init checks its'
                ' settings)"') in script
        # G04-prepare-done: the next step for a database that exists now (no citation: the guide's step).
        assert 'next: [admin shell] grant the host access to the database:"' in script.replace("\x1f", " ")
        assert "./dfr-run access" in script
        assert "# 4. The host's base policy (the access script writes the target policy)." in script
    clone = ReplicatorConfig.model_validate({**copy.deepcopy(_MINIMAL), "target": {
        **_MINIMAL["target"], "engine": "aurora-mysql", "platform": "rds", "clone_of": "app",
        "host": "app-fallback.c1a2b3.ap-northeast-2.rds.amazonaws.com"}})
    existing = _config(host=DB_INSTANCE, platform="rds")
    smaller = len(setup_cmd.render_cli(clone, SERVICE_CONFIG)) - len(setup_cmd.render_cli(existing, SERVICE_CONFIG))
    assert smaller > 1_000


# --------------------------------------------------------------------------- Ctrl-C


def test_ctrl_c_while_the_reach_probe_waits_stops_before_anything_is_changed(tmp_path: Path) -> None:
    """Ctrl-C while the script waits on the host's reach probe (a Session Manager command still
    InProgress): the verdict follows the ^C, says where it stopped (the 2026-12-18 end),
    dfr-run ends with 130, and no call that changes something was made (the reads come first)."""
    from .test_script_stops import _after_the_stop, _home, _in_terminal

    arms = ['*"--command-id command-reach"*"--query Status "*) echo InProgress;;', *account()]
    directory, env = _home(tmp_path, "dfr-access.sh", _script(), arms)
    screen, status = _in_terminal(directory, env, ["access", "--local"], b"yes\n",
                                  stop_at="the host's own group: sg-0ccc3333dddd4444e")
    assert status == 130, screen
    after = " ".join(" ".join(_after_the_stop(screen)).split())
    assert "stopped (Ctrl-C) " in after and "./dfr-run access" in after, screen
    calls = (tmp_path / "calls").read_text().splitlines()
    assert [call for call in calls if WRITES.search(call)] == [], calls
    assert any("send-command" in call for call in calls), calls          # it stopped in the probe's wait


# --------------------------------------------------------------------------- AWS applies the target policy (2026-12-24)


def _ready(tmp_path: Path, answer: str = "echo steady", **changes: Any) -> Ran:
    """A run of a database the host reaches already, the host's probe of its secret answering ``answer``."""
    ran = _run(tmp_path, _script(), [f'*"--command-id command-secret"*"--query StandardOutputContent"*) {answer};;',
                                     *account(reach="reachable", **changes)])
    assert ran.code == 0 and "access ready: reporting-db, port 3306" in _said(ran), _said(ran)
    return ran


def test_the_access_is_ready_once_the_host_reads_the_secret_steadily(tmp_path: Path) -> None:
    """The clone's wait (setup_cmd._permission_lines), after the record: the same policy, the same
    minutes until AWS has applied it."""
    ran = _ready(tmp_path, "echo x >> looks; if [ $(wc -l < looks) -gt 2 ]; then echo steady; else echo 'not yet'; fi")
    said = _said(ran)
    assert said.index("recorded on the host") < said.index(
        "✓ the host reads the target's secret: AWS has applied its permission") < said.index("next: [host]")
    assert len([call for call in ran.calls if "send-command" in call and "dfr-secret.json" in call]) == 3
    [command] = json.loads(ran.file("dfr-secret.json"))["commands"]
    assert command.endswith(f"dsql_fallback_replicator.target.secret_probe '{SECRET_ARN}'")


def test_the_scripts_kms_permission_is_waited_for_too(tmp_path: Path) -> None:
    ran = _ready(tmp_path, secrets={SECRET_ARN: f"dfr-run\\t{KEY}"}, keys={KEY: f"{KEY}\\tCUSTOMER"})
    [command] = json.loads(ran.file("dfr-secret.json"))["commands"]
    assert command.endswith(f"secret_probe --kms '{SECRET_ARN}'")


def test_a_permission_that_never_settles_is_a_row_and_no_failure(tmp_path: Path) -> None:
    said = _said(_ready(tmp_path, "echo 'not yet'"))
    assert ("! AWS has not applied the host's permission yet; dfr check may be refused for some minutes: wait, then run "
            "it again next: [host]") in said


def test_a_kms_key_that_goes_on_refusing_is_named_in_the_row(tmp_path: Path) -> None:
    """The key's own policy may be why: the row does not promise that a wait is enough."""
    said = _said(_ready(tmp_path, f'echo "not yet{KMS_TOO}"', secrets={SECRET_ARN: f"dfr-run\\t{KEY}"},
                        keys={KEY: f"{KEY}\\tCUSTOMER"}))
    assert ("wait, then run it again; if it is still refused, the KMS key's policy must let IAM policies allow "
            "kms:Decrypt (its owner changes it) next: [host]") in said
