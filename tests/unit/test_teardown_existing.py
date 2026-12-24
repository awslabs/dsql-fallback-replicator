# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The teardown of a database dfr did not make (batch F, target.existing; the no-clone spec's
NC-42 to NC-47, NC-61 to NC-67): its record, both parts, and what supersedes the record.

- The host part never deletes the database: ``--delete-clone`` is refused; another setup's
  ``_dfr_meta`` is refused before the question; the drop child creates the saved triggers again
  as their definers (``--restore-triggers``); those it cannot keep ``_dfr_meta``, with their
  statements file for the owner and no ``--force``; the accounts made for dfr stay, with the
  statements their owner may run.
- The AWS part never deletes, stops or changes the database: no clone variable carries a name,
  no ``LEGACY`` parameter group is read, and the one rule the access script recorded is revoked
  by its id, only when it is bound (its group, source, shape and both tags); every other rule of
  dfr's is kept, a need.
- A newer root-written ``50-access.yaml`` of the database supersedes the record, for both
  readers; a forged one and the activity log's ``setup access`` line do not."""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import host_state
from dsql_fallback_replicator.cli import setup_cmd, setup_forms, setup_names, teardown_cmd
from dsql_fallback_replicator.cli.teardown_cmd import HostFacts, TeardownRecord
from dsql_fallback_replicator.config.model import AccessRecord, ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode

from .runnable_checks import rendered_problems
from .setup_harness import CLUSTER, INSTANCE, KINESIS, SERVICE_CONFIG, clone_config, not_found
from .test_setup_forms import ACCOUNT, ROLE, STREAM, cli_problems, deletes, flat, pastes, run
from .test_teardown import CONFIG, Host, _a_fresh_record, drop_words, kept, teardown  # noqa: F401

EXISTING = "reporting-db"
ENDPOINT = "reporting-db.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
RULE = "sgr-0123456789abcdef0"
DB_GROUP = "sg-0aaa1111bbbb2222c"
HOST_GROUP = "sg-0ccc3333dddd4444e"
H8 = setup_names.names(clone_config()).h8
DONE_AT = datetime(2026, 12, 4, 9, 12, tzinfo=timezone.utc)
RUN_SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run-QwE456"
# What the existing-mode AWS part must never run (NC-29's list, the spec's section 12).
NEVER = re.compile(r"(modify|delete)-db-(cluster|instance)(?![-\w])|reboot-db|--cidr|0\.0\.0\.0|--apply-immediately|"
                   r"authorize-|create-|modify-")


def existing_config(engine: str = "aurora-mysql", **target: Any) -> ReplicatorConfig:
    values: dict[str, Any] = {"engine": engine, "host": ENDPOINT, "existing": EXISTING,
                              "credentials": {"secret_arn": RUN_SECRET}}
    if engine == "aurora-postgresql":
        values["database"] = "app"
    values.update(target)
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": CLUSTER, "kinesis_stream_arn": KINESIS, "database_role": "admin"},
        "target": values, "baseline": {"mode": "snapshot"}})


def existing_record(**changes: Any) -> TeardownRecord:
    values: dict[str, Any] = dict(host_done_at=DONE_AT, by="ssm-user", rolled_back=False, delete_clone=False,
                                  clone=None, original=None, region="ap-northeast-2", kinesis_stream_arn=KINESIS,
                                  cdc_stream_id=STREAM, instance_id=INSTANCE, role=ROLE,
                                  final_reports={"final-status.json": 2}, canary="dropped", dsql_cluster=CLUSTER,
                                  existing=EXISTING, port=3306, access_rule=RULE, access_group=DB_GROUP,
                                  access_source=HOST_GROUP, access_port=3306)
    values.update(changes)
    return TeardownRecord(**values)


def access(**changes: Any) -> AccessRecord:
    values: dict[str, Any] = dict(database=EXISTING, reached=True, ingress_rule=RULE, ingress_group=DB_GROUP,
                                  source_group=HOST_GROUP, port=3306)
    values.update(changes)
    return AccessRecord(**values)


# --------------------------------------------------------------------------- the record (NC-43)


def test_the_record_carries_the_database_and_its_rule_and_clone_mode_s_is_as_before() -> None:
    record = existing_record()
    document = teardown_cmd.record_json(record)
    assert {key: document[key] for key in teardown_cmd._EXISTING_FIELDS} == {
        "existing": EXISTING, "port": 3306, "access_rule": RULE, "access_group": DB_GROUP,
        "access_source": HOST_GROUP, "access_port": 3306}
    assert teardown_cmd.from_json(document) == record
    clone = teardown_cmd.record_json(existing_record(existing=None, port=None, access_rule=None, access_group=None,
                                                     access_source=None, access_port=None, clone="app-fallback",
                                                     original="app"))
    assert not set(teardown_cmd._EXISTING_FIELDS) & set(clone)
    # Without a recorded rule (the host reached the database): the database and its port alone.
    bare = existing_record(access_rule=None, access_group=None, access_source=None, access_port=None)
    assert teardown_cmd.from_json(teardown_cmd.record_json(bare)) == bare


@pytest.mark.parametrize("changes, why", [
    ({"clone": "app-fallback"}, "existing with clone"),
    ({"original": "app"}, "existing with original"),
    ({"delete_clone": True}, "delete_clone"),
    ({"access_source": None}, "go together"),
    ({"existing": None}, "without existing"),
    ({"existing": None, "access_rule": None, "access_group": None, "access_source": None, "access_port": None},
     "without existing"),
    ({"existing": "Reporting_DB"}, "existing is not an RDS identifier"),
    ({"access_rule": "sgr-xyz"}, "access_rule is not a security group rule id"),
    ({"access_group": "sg-1; rm -rf ~"}, "access_group is not a security group id"),
    ({"access_port": 0}, "access_port is not a TCP port"),
])
def test_a_record_the_aws_part_could_not_trust_is_refused(changes: dict[str, Any], why: str) -> None:
    with pytest.raises(ValueError, match=why):
        teardown_cmd._check(existing_record(**changes))


def test_a_database_dfr_did_not_make_is_no_clone() -> None:
    assert teardown_cmd._clone_name(existing_config()) is None
    assert teardown_cmd._clone_name(clone_config()) == "app-fallback"


def test_the_aws_part_refuses_a_record_of_another_database() -> None:
    with pytest.raises(ReplicatorError) as caught:
        setup_forms.render_teardown(existing_config(), SERVICE_CONFIG, record=existing_record(existing="other-db"))
    assert caught.value.what == "the teardown record does not match the configuration"
    assert caught.value.why == "the record names the database other-db; the configuration now the database " \
                               "reporting-db" and caught.value.exit_code == 2
    with pytest.raises(ReplicatorError, match="does not match"):
        setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=existing_record(clone=None))


# --------------------------------------------------------------------------- the AWS part (NC-42, NC-46)


def script(cfg: Optional[ReplicatorConfig] = None, **changes: Any) -> str:
    return setup_forms.render_teardown(cfg or existing_config(), SERVICE_CONFIG, record=existing_record(**changes))


def bound(group: str = DB_GROUP, source: str = HOST_GROUP, egress: str = "False", protocol: str = "tcp",
          ports: tuple[str, str] = ("3306", "3306"), cidr: str = "None", v6: str = "None", prefix: str = "None",
          ingress_of: str = H8, target: str = EXISTING) -> str:
    """The recorded rule's facts, as describe-security-group-rules answers the script's query."""
    fields = [group, source, egress, protocol, *ports, cidr, v6, prefix, ingress_of, target]
    return f"*\"--security-group-rule-ids {RULE} --query\"*) printf '{chr(92)}t'.join([]) ; printf '%s' " \
           f"'{chr(9).join(fields)}';;"


def rule_is(facts: str) -> str:
    return f"*\"--security-group-rule-ids {RULE} --query\"*) printf '%s\\n' '{facts}';;"


def facts(**changes: str) -> str:
    fields = dict(group=DB_GROUP, source=HOST_GROUP, egress="False", protocol="tcp", from_="3306", to="3306",
                  cidr="None", v6="None", prefix="None", ingress_of=H8, target=EXISTING)
    fields.update(changes)
    return "\t".join(fields.values())


GROUP_GONE = f"*\"parameter-group-name dfr-{H8} \"*) {not_found('DBParameterGroupNotFound')};;"
EXISTING_ACCOUNT = (GROUP_GONE, *ACCOUNT)


def revokes(ran: Any) -> list[str]:
    return [c for c in ran.calls if "revoke-security-group-ingress" in c]


def test_the_script_names_no_clone_and_says_it_never_changes_the_database() -> None:
    text = script()
    assert ("# Run it in the admin shell (getting started, Taking the fallback down).\n"
            "# It never deletes, stops or changes reporting-db: it revokes only the\n"
            "# ingress rule the access script recorded.\n") in text
    assert "\nCLONE=''\nORIGINAL=''\n" in text and "\nDELETE_CLONE=no\n" in text
    assert f"\nDATABASE={EXISTING}\nACCESS_RULE={RULE}\nACCESS_GROUP={DB_GROUP}\nACCESS_SOURCE={HOST_GROUP}\n" \
           f"ACCESS_PORT=3306\nTAG={H8}\n" in text
    # Only dfr-<h8>, never the shared legacy group (D11); nothing of the clone.
    assert setup_names.LEGACY.parameter_group not in text and f"dfr-{H8}" in text
    assert "dfr-fallback-db-" not in text and "final-db-snapshot" not in text and "TagList" not in text
    assert not [line for line in text.splitlines() if NEVER.search(line) and not line.lstrip().startswith("#")]
    shared = script(config=os.path.abspath("rehearsal.yaml"), kept_shared=True)
    assert "the ingress rule stays: the service's configuration reads the same stream" in shared
    assert "describe-security-group-rules" not in shared and "revoke-security-group-ingress" not in shared
    assert "ACCESS_RULE" not in shared


def test_a_bound_rule_is_revoked_by_its_id_only_after_the_word(tmp_path: Path) -> None:
    ran = run(script(), tmp_path / "plan", [rule_is(facts()), *EXISTING_ACCOUNT])
    assert ran.code == 2, ran.err
    assert deletes(ran) == [] and revokes(ran) == []
    assert ran.out.startswith("dfr-teardown.sh: the fallback of exampleclusterid0123456789 into\nreporting-db "
                              "(ap-northeast-2); host part done\n2026-12-04 09:12 UTC by ssm-user\n")
    # A row of the preview, by its id, its group, port and source (G11-05).
    assert (f"  ingress rule     {RULE} on {DB_GROUP}\n                   (tcp 3306 from {HOST_GROUP})\n"
            "  stays            the database reporting-db and its data, the DSQL cluster\n") in ran.out
    pastes(ran)
    ran = run(script(), tmp_path / "go", [rule_is(facts()), *EXISTING_ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    assert revokes(ran) == [f"ec2 revoke-security-group-ingress --group-id {DB_GROUP} --security-group-rule-ids "
                            f"{RULE} --region ap-northeast-2"]
    assert f"✓ the ingress rule {RULE} on {DB_GROUP} revoked" in ran.out
    assert not [c for c in ran.calls if NEVER.search(c) and "parameter-group" not in c]
    # The revoke counted apart from the deletes (F-UX-23); nothing is left to you.
    assert ("this run: 6 of 6 deleted, the access revoked; never there: the CloudFormation stack "
            "dfr-setup-c3611d53, the parameter group dfr-c3611d53") in flat(ran.out)
    assert ran.out.endswith("dfr-c3611d53\n\ndone: the fallback is taken down (6 deleted)\n")
    pastes(ran)
    assert cli_problems(ran.calls) == []


@pytest.mark.parametrize("broken", [
    {"group": "sg-0fff0000ffff0000f"}, {"source": "sg-0eee0000eeee0000e"}, {"egress": "True"},
    {"protocol": "-1"}, {"from_": "0"}, {"to": "65535"}, {"cidr": "10.0.0.0/8"}, {"v6": "::/0"},
    {"prefix": "pl-0123456789abcdef0"}, {"ingress_of": "None"}, {"ingress_of": "deadbeef"}, {"target": "None"},
    {"target": "other-db"}])
def test_a_rule_that_is_not_bound_is_kept_and_never_revoked(tmp_path: Path, broken: dict[str, str]) -> None:
    ran = run(script(), tmp_path, [rule_is(facts(**broken)), *EXISTING_ACCOUNT], env={"TEARDOWN": "yes"})
    # Kept, never revoked: an outcome, its owner's to look at (F-UX-23), not a stop.
    assert revokes(ran) == [] and ran.code == 0, ran.out + ran.err
    said = flat(ran.out + ran.err)
    assert f"! rule {RULE} on {DB_GROUP} is not the rule the access script recorded: kept" in said
    assert re.search(r"\nthis run: (\d+) of \1 deleted, 1 kept; never there: ", ran.out), ran.out
    assert "the access revoked" not in said and "stopped short" not in said
    # Its owner's now: a left row (G11-09).
    # The end counts what this run deleted (decision A of the 2026-12-20 retest), as this run: does.
    assert ran.out.endswith(f"done: the fallback is taken down (5 deleted)\n"
                            f"  left  ingress rule {RULE} (not the one dfr recorded)\n")


def test_other_rules_of_dfr_s_are_kept_and_named_for_the_owner(tmp_path: Path) -> None:
    tagged = f"*\"Name=tag:dfr:ingress-of,Values={H8}\"*) printf '%s\\t%s\\n' {RULE} {DB_GROUP} " \
             f"sgr-0aaaa1111bbbb2222 sg-0bbb2222cccc3333d;;"
    bare = f"*\"Name=group-id,Values={DB_GROUP}\"*) echo sgr-0cccc3333dddd4444;;"
    ran = run(script(), tmp_path, [rule_is(facts()), tagged, bare, *EXISTING_ACCOUNT], env={"TEARDOWN": "yes"})
    said = flat(ran.out + ran.err)
    assert ("! rule sgr-0aaaa1111bbbb2222 on sg-0bbb2222cccc3333d is tagged by dfr but is not the rule the access "
            "script recorded: kept") in said
    assert f"! rule sgr-0cccc3333dddd4444 on {DB_GROUP} has dfr's description but no tags: kept" in said
    # The bound one only; the kept ones are an outcome, counted and named for the owner (F-UX-23).
    assert revokes(ran) == [f"ec2 revoke-security-group-ingress --group-id {DB_GROUP} --security-group-rule-ids "
                            f"{RULE} --region ap-northeast-2"] and ran.code == 0
    assert "this run: 6 of 6 deleted, 2 kept, the access revoked; never there: " in said
    assert "stopped short" not in said
    assert ran.out.endswith("done: the fallback is taken down (6 deleted)\n"
                            "  left  ingress rule sgr-0aaaa1111bbbb2222 (not the one dfr recorded)\n"
                            "  left  ingress rule sgr-0cccc3333dddd4444 (not the one dfr recorded)\n")
    query = next(c for c in ran.calls if f"Values={DB_GROUP}" in c)
    assert f"Description=='dsql-fallback-replicator {H8}' && !Tags" in query


def test_without_a_recorded_rule_none_is_revoked(tmp_path: Path) -> None:
    text = script(access_rule=None, access_group=None, access_source=None, access_port=None)
    ran = run(text, tmp_path, EXISTING_ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert "· no ingress rule dfr added on reporting-db's security groups" in ran.out
    assert revokes(ran) == [] and not [c for c in ran.calls if "--security-group-rule-ids" in c]


def test_a_rule_already_revoked_counts_as_done(tmp_path: Path) -> None:
    gone = f"*\"--security-group-rule-ids {RULE} --query\"*) {not_found('InvalidSecurityGroupRuleId.NotFound')};;"
    ran = run(script(), tmp_path / "gone", [gone, *EXISTING_ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 0 and revokes(ran) == [], ran.out + ran.err
    assert f"the ingress rule {RULE}" in flat(ran.out).split("not there:")[1]
    late = f"*revoke-security-group-ingress*) {not_found('InvalidSecurityGroupRuleId.NotFound')};;"
    ran = run(script(), tmp_path / "late", [late, rule_is(facts()), *EXISTING_ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert f"· the ingress rule {RULE}: not there" in ran.out


def test_something_newer_than_the_record_stops_the_revoke_too(tmp_path: Path) -> None:
    newer = "*CreationTimestamp*) echo 2026-12-05T01:00:00+00:00;;"
    ran = run(script(), tmp_path, [newer, rule_is(facts()), *EXISTING_ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 1 and revokes(ran) == [] and deletes(ran) == []
    assert "\n\nrefused: another preparation uses these names\n  ! kept: " in ran.out


def test_a_fixed_value_changed_by_hand_stops_before_any_call(tmp_path: Path) -> None:
    text = script().replace("\nCLONE=''\n", "\nCLONE=reporting-db\n")
    ran = run(text, tmp_path, EXISTING_ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 1 and ran.calls == []
    assert "reporting-db is no clone: CLONE, ORIGINAL and DELETE_CLONE stay as printed" in flat(ran.err)


def test_the_parameter_group_is_dfr_s_own_only_once_no_database_uses_it(tmp_path: Path) -> None:
    there = f"*\"parameter-group-name dfr-{H8} \"*) echo group;;"
    ran = run(script(), tmp_path, [there, rule_is(facts()), *ACCOUNT], env={"TEARDOWN": "yes"})
    assert f"rds delete-db-cluster-parameter-group --db-cluster-parameter-group-name dfr-{H8} " \
           "--region ap-northeast-2" in ran.calls
    assert not [c for c in ran.calls if setup_names.LEGACY.parameter_group in c]
    assert "parameter" not in script(existing_config("aurora-postgresql"), port=5432, access_port=5432)


@pytest.mark.parametrize("engine", ["aurora-mysql", "aurora-postgresql"])
def test_the_existing_teardown_fits_the_wire_budget_and_the_plain_cap(engine: str) -> None:
    from .test_setup_scripts import PLAIN_CAP, WIRE_BUDGET, WIRE_VALUES, _existing, _wire

    cfg = _existing(_wire(engine, "aurora", "two-secrets"))
    port = cfg.target.effective_port
    text = setup_forms.render_teardown(cfg, WIRE_VALUES["path"], record=existing_record(
        existing=cfg.target.existing, port=port, access_port=port, role=WIRE_VALUES["role"],
        kinesis_stream_arn=cfg.source.kinesis_stream_arn, dsql_cluster=cfg.source.cluster_id,
        access_group=WIRE_VALUES["groups"][-1], access_source=WIRE_VALUES["groups"][0], canary="unchecked"))
    assert len(text.encode()) <= PLAIN_CAP and len(setup_cmd.packed(text)) <= WIRE_BUDGET


# --------------------------------------------------------------------------- the host part (NC-44, NC-45, NC-67)


def existing_host(**facts: Any) -> Host:
    values: dict[str, Any] = dict(meta=True, cdc_stream_id=STREAM, existing=EXISTING, triggers=2)
    values.update(facts)
    return Host(facts=HostFacts(**values), canary={
        "canary": "dropped", "names": "table dfr._dfr_canary and schema dfr", "existing": EXISTING,
        "restored": ("app.orders_audit",), "taken": (("app.orders_mail", "app.orders"),)})


@pytest.fixture
def recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    """The access script's trusted record (host_state.access_record)."""
    monkeypatch.setattr(teardown_cmd, "_access", lambda cfg, config_path: access())


def test_delete_clone_is_refused_before_anything(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                 recorded: None) -> None:
    host = existing_host()
    with pytest.raises(ReplicatorError) as caught:
        teardown(tmp_path, host, yes=True, delete_clone=True, cfg=existing_config(), monkeypatch=monkeypatch)
    err = caught.value
    assert err.what == "teardown does not delete reporting-db: it is target.existing"
    assert err.why == "dfr deletes no database it did not make" and err.exit_code == ExitCode.CONFIG_ERROR
    assert [c.text for c in err.commands] == ["dfr teardown"] and host.calls == []


def test_another_setup_s_meta_is_refused_before_the_question(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                             recorded: None) -> None:
    host = existing_host(other_setup="DSQL cluster")
    with pytest.raises(ReplicatorError) as caught:
        teardown(tmp_path, host, typed="teardown\n", cfg=existing_config(), monkeypatch=monkeypatch)
    assert caught.value.what == ("this _dfr_meta belongs to another replication setup (DSQL cluster): teardown "
                                 "leaves it; that setup's own teardown drops it")
    assert [w for w in host.words() if "drop" in w] == [] and teardown_cmd.read_record(tmp_path) is None


def test_the_preview_takes_the_replicator_off_the_database_and_keeps_all_of_it(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recorded: None) -> None:
    code, out, _ = teardown(tmp_path, existing_host(), cfg=existing_config(), monkeypatch=monkeypatch)
    assert code == ExitCode.CONFIG_ERROR
    # G11-02's existing-database form: its own subject in the same skeleton, the triggers created
    # again before the drop, and all of the database under stays.
    assert out == ("dry run: nothing changed (no terminal to ask in)\n"
                   "  stop    replication, and keep it off at boot\n"
                   "  create  the 2 saved triggers again, as their definers\n"
                   "  drop    _dfr_meta on reporting-db\n"
                   "  drop    the DSQL canary\n"
                   "  stays   the database reporting-db and its data, the DSQL cluster\n"
                   "  stays   the accounts made for dfr on reporting-db\n"
                   "\n"
                   "next: [host] take the host part down:\n"
                   "    dfr teardown --yes\n"), out
    assert "clone" not in out and rendered_problems(out, strict_width=True, tolerate=()) == []
    # The plan of both parts: the record's (G11-02's code_changes: 'in AWS, after:' moves there).
    said = " ".join(kept().split())
    assert said.startswith("teardown would take the replicator off reporting-db on this host now: save the final "
                           "status and trust report, stop replication, and keep it off at boot, create the 2 saved "
                           "triggers again as "
                           "their definers, drop _dfr_meta and the DSQL canary"), said
    assert ("in AWS, after: the CDC and Kinesis streams, the CDC role, the host's policies, the ingress rule dfr "
            "added on reporting-db's security groups (ap-northeast-2, account 111122223333)") in said
    assert ("stays: the database reporting-db and its data, the DSQL cluster, this host, "
            "the accounts made for dfr on reporting-db (dfr setup sql)") in said
    assert "clone" not in said
    # In a terminal: the header names the database.
    code, out, _ = teardown(tmp_path / "asked", existing_host(), typed="\n", cfg=existing_config(),
                            monkeypatch=monkeypatch)
    assert code == 0 and out.startswith("would take the replicator off reporting-db (cannot be undone):\n"), out


def test_the_host_part_creates_the_triggers_again_then_drops_meta_and_records_the_rule(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recorded: None) -> None:
    host_state.existing_init_path(tmp_path, CONFIG).parent.mkdir(parents=True, exist_ok=True)
    host_state.existing_init_path(tmp_path, CONFIG).write_text("{}")
    host = existing_host()
    code, out, _ = teardown(tmp_path, host, yes=True, cfg=existing_config(), monkeypatch=monkeypatch)
    assert code == 0, out
    drop = next(w for w in host.words() if teardown_cmd.MODULE in w and "drop" in w)
    # Its saved triggers go back as their definers: never --force, which drops them (re-test P-27).
    assert drop_words(drop) == ["drop", CONFIG, "--restore-triggers"] and "--force" not in drop
    record_text = kept()
    assert ("  ✓ 1 saved trigger created again as its definer (app.orders_audit)\n"
            "  · app.orders_mail is on app.orders already, not as dfr saved it: taken as\n"
            "    reporting-db's owner's\n"
            "  ✓ _dfr_meta dropped\n") in record_text
    record = teardown_cmd.read_record(tmp_path)
    assert record is not None and record.existing == EXISTING and record.clone is None and record.original is None
    assert (record.access_rule, record.access_group, record.access_source, record.access_port, record.port) == (
        RULE, DB_GROUP, HOST_GROUP, 3306, 3306)
    assert not host_state.existing_init_path(tmp_path, CONFIG).exists()
    # The accounts stay: a ! row on the end, their owner's statements in the record (an SQL client's,
    # printed, not run; F-UX-18), which details: points at when the record holds them.
    assert out == ("done: the host part is taken down\n"
                   "  ! the replicator's accounts on reporting-db stay, for its owner to drop\n"
                   "\n"
                   "next: [admin shell] delete the AWS resources:\n"
                   "    cd ~/dfr-setup && ./dfr-run teardown\n"), out
    assert ("then: [reporting-db's owner] the replicator's accounts on reporting-db stay;\n"
            "once nothing else uses them, its owner drops them in an SQL client with\n"
            "these statements (printed, not run):\n"
            "    DROP USER '<the user in secret dfr-run>'@'%';\n") in record_text
    assert rendered_problems(out, strict_width=True, tolerate=()) == []
    # A second run says it again, the statements in its record too.
    again = Host(active=False)
    monkeypatch.setattr(teardown_cmd.activity, "holds_detail", lambda settings=None: True)
    code, out, _ = teardown(tmp_path, again, typed="teardown\n", cfg=existing_config(), monkeypatch=monkeypatch)
    assert code == 0 and again.calls == [] and "DROP USER '<the user in secret dfr-run>'@'%';" in kept()
    assert out.startswith("nothing to do: the host part is already taken down\n"
                          "  ! the replicator's accounts on reporting-db stay, for its owner to drop\n"), out
    assert out.endswith("\n\ndetails: dfr logs --activity -n 1 --output\n"), out


def test_without_meta_there_is_nothing_to_drop_on_the_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                                recorded: None) -> None:
    host = existing_host(triggers=0)
    host.canary = {"canary": "none", "names": ""}
    real = host.__call__

    def runner(argv: list[str], **kwargs: Any) -> Any:
        done = real(argv, **kwargs)
        if teardown_cmd.MODULE in argv and "drop" in argv:
            document = json.loads(done.stdout)
            document["dropped"]["meta"] = False
            done.stdout = json.dumps(document)
        return done

    monkeypatch.setattr(Host, "__call__", lambda self, argv, **kwargs: runner(argv, **kwargs))
    code, out, _ = teardown(tmp_path, host, yes=True, cfg=existing_config(), monkeypatch=monkeypatch)
    assert code == 0, out
    assert "  · no _dfr_meta on reporting-db: nothing to drop\n" in kept()
    assert out.startswith("done: the host part is taken down\n"), out


def test_triggers_it_could_not_create_stop_it_with_their_file_and_no_force(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recorded: None) -> None:
    file = str(tmp_path / "pending-triggers-config.sql")
    host = existing_host()
    host.drop_document = {"refused": {"pending": ["app.orders_mail"], "frozen": False, "file": file,
                                      "existing": EXISTING, "reasons": {
                                          "app.orders_mail": "Access denied; you need the SET_USER_ID privilege"}}}
    monkeypatch.chdir(tmp_path)
    file = "pending-triggers-config.sql"             # as short as the state directory's, on the host
    host.drop_document["refused"]["file"] = file
    code, out, _ = teardown(tmp_path / "state", host, yes=True, cfg=existing_config(), monkeypatch=monkeypatch)
    assert code == 1
    # The section 6 form: the file once, in a ! row (F-UX-19: one number); the reasons, the record's.
    assert out == ("stopped at the drop: 1 saved trigger could not be created as its definer\n"
                   "  done   the final reports are saved, replication is off\n"
                   "  to do  drop _dfr_meta and the DSQL canary\n"
                   f"  ! its statement is in {file}\n"
                   "\n"
                   "next: [host] once reporting-db's owner has created it, run it again:\n"
                   "    dfr teardown\n"), out
    said = " ".join(kept().split())
    assert (f"✗ _dfr_meta not dropped: 1 saved trigger could not be created as its definer (app.orders_mail); "
            f"its statement is in {file}") in said
    assert "app.orders_mail: Access denied; you need the SET_USER_ID privilege" in said
    assert "--force" not in out and "admin state drop" not in out
    assert teardown_cmd.read_record(tmp_path / "state") is None
    assert rendered_problems(out, strict_width=True, tolerate=()) == []


def test_the_drop_child_s_flags_are_parsed_as_flags() -> None:
    parse = teardown_cmd.drop_options
    assert parse(["drop", CONFIG]) == teardown_cmd.DropOptions(CONFIG)
    assert parse(["drop", CONFIG, "--restore-triggers", "--drop-freeze"]) == teardown_cmd.DropOptions(
        CONFIG, drop_freeze=True, restore_triggers=True)
    assert parse(["drop", CONFIG, "--canary"]) == teardown_cmd.DropOptions(CONFIG, canary=True)
    # --force is clone mode's, when the clone goes too (re-test P-27): never with --restore-triggers.
    for bad in (["drop", CONFIG, "--canary", "--drop-freeze"], ["drop", CONFIG, "--canary", "--restore-triggers"],
                ["drop", CONFIG, "--restore-triggers", "--force"], ["drop", CONFIG, "--drop-freeze", "--drop-freeze"],
                ["drop"],
                ["drop", "--drop-freeze"], ["facts", CONFIG], ["drop", CONFIG, "other.yaml"]):
        assert parse(bad) is None, bad
    environ: dict[str, str] = {}
    words = teardown_cmd.drop_argv(CONFIG, environ, drop_freeze=True, restore_triggers=True)
    assert words[words.index(teardown_cmd.MODULE) + 1:] == ["drop", CONFIG, "--drop-freeze", "--restore-triggers"]
    # Clone mode's argv as before.
    words = teardown_cmd.drop_argv(CONFIG, environ, drop_freeze=True)
    assert words[words.index(teardown_cmd.MODULE) + 1:] == ["drop", CONFIG, "--drop-freeze"]
    words = teardown_cmd.drop_argv(CONFIG, environ, drop_freeze=False, canary=True)
    assert words[words.index(teardown_cmd.MODULE) + 1:] == ["drop", CONFIG, "--canary"]


def test_a_bad_combination_is_a_usage_error_of_the_drop_child() -> None:
    import io

    out = io.StringIO()
    assert teardown_cmd._drop_main(["drop", CONFIG, "--canary", "--restore-triggers"], out=out) == 2
    assert json.loads(out.getvalue())["error"]["what"].startswith("usage: python -m ")


# --------------------------------------------------------------------------- the accounts (NC-67)


def test_the_accounts_statements_never_drop_the_master_user() -> None:
    mysql = existing_config(credentials={"username": "dfr_run", "password_env": "DFR_TARGET_PASSWORD"},
                            admin_credentials={"secret_arn": RUN_SECRET.replace("dfr-run", "dfr-admin")})
    assert teardown_cmd.account_statements(mysql) == ["DROP USER 'dfr_run'@'%'",
                                                      "DROP USER '<the user in secret dfr-admin>'@'%'"]
    master = existing_config(credentials={"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:"
                                                        "rds!cluster-1111-AbCdEf"})
    assert teardown_cmd.account_statements(master) == []
    named = existing_config(credentials={"username": "admin", "password_env": "DFR_TARGET_PASSWORD"})
    assert teardown_cmd.account_statements(named) == []


def test_on_postgresql_the_grants_are_revoked_before_the_users_are_dropped() -> None:
    cfg = existing_config("aurora-postgresql", credentials={"username": "dfr_run", "password_env": "DFR_PW"},
                          admin_credentials={"username": "dfr_admin", "password_env": "DFR_ADMIN_PW"})
    statements = teardown_cmd.account_statements(cfg)
    assert statements[0] == "REVOKE SET ON PARAMETER session_replication_role FROM dfr_run"
    assert "REVOKE ALL ON ALL TABLES IN SCHEMA <schema> FROM dfr_run, dfr_admin" in statements
    assert "REVOKE ALL ON DATABASE app FROM dfr_run, dfr_admin" in statements
    assert statements[-2:] == ["DROP USER dfr_run", "DROP USER dfr_admin"]
    lines = teardown_cmd.account_lines(cfg, EXISTING)
    assert all(len(line) <= 76 for line in lines) and lines[-1] == "    DROP USER dfr_admin;"
    # The schemas the configuration names, filled in (F-UX-18).
    named = existing_config("aurora-postgresql", credentials={"username": "dfr_run", "password_env": "DFR_PW"})
    document = named.model_dump(mode="json", exclude_none=True)
    document["mapping"] = {"include_schemas": ["sales", "app"], "table_overrides": {"sales.orders": "archive.orders"}}
    statements = teardown_cmd.account_statements(ReplicatorConfig.model_validate(document))
    assert [line for line in statements if line.startswith("REVOKE ALL ON SCHEMA")] == [
        "REVOKE ALL ON SCHEMA app FROM dfr_run", "REVOKE ALL ON SCHEMA archive FROM dfr_run",
        "REVOKE ALL ON SCHEMA sales FROM dfr_run"]
    assert not [line for line in statements if "<schema>" in line]


# --------------------------------------------------------------------------- supersession (NC-47, D6)


def _record_on(state: Path, config: Path) -> None:
    state.mkdir(parents=True, exist_ok=True)
    (state / teardown_cmd.TEARDOWN_RECORD).write_text(json.dumps(teardown_cmd.record_json(existing_record())))
    os.utime(state / teardown_cmd.TEARDOWN_RECORD)


def _access_file(config: Path, database: str = EXISTING, *, at: datetime) -> Path:
    directory = config.parent / "config.d"
    directory.mkdir(exist_ok=True)
    path = directory / "50-access.yaml"
    path.write_text(f"target:\n  access:\n    database: {database}\n    reached: true\n")
    path.chmod(0o644)
    os.utime(path, (at.timestamp(), at.timestamp()))
    return path


def test_only_a_newer_root_written_access_record_supersedes_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch
                                                               ) -> None:
    """For both readers; one the service user could have written, one of another database, or one
    older than the host part leave the record standing."""
    config = tmp_path / "config.yaml"
    config.write_text("")
    state = tmp_path / "state"
    monkeypatch.setattr(teardown_cmd, "read_record",
                        lambda directory, config_path=None: existing_record())
    monkeypatch.setattr(host_state.activity, "setup_lines", lambda settings=None: [])
    later = datetime(2026, 12, 5, tzinfo=timezone.utc)

    def standing(**kwargs: Any) -> bool:
        return host_state.current_teardown(state, config_path=config, **kwargs) is not None

    assert standing() and standing(by_activity=False)
    _access_file(config, at=later)
    monkeypatch.setattr(host_state, "ROOT_UID", os.getuid() + 1)              # the service user's, forged
    assert standing() and standing(by_activity=False)
    monkeypatch.setattr(host_state, "ROOT_UID", os.getuid())
    assert not standing() and not standing(by_activity=False)
    _access_file(config, "other-db", at=later)
    assert standing() and standing(by_activity=False)
    _access_file(config, at=datetime(2026, 12, 3, tzinfo=timezone.utc))      # before the host part
    assert standing() and standing(by_activity=False)


def test_a_setup_access_line_supersedes_nothing_and_a_prepare_line_only_for_the_host(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    config = tmp_path / "config.yaml"
    config.write_text("")
    monkeypatch.setattr(teardown_cmd, "read_record", lambda directory, config_path=None: existing_record())
    later = datetime(2026, 12, 5, tzinfo=timezone.utc)
    for form, by_host in (("access", True), ("prepare", False)):
        lines = [SimpleNamespace(exit_code=0, form=form, at=later)]
        monkeypatch.setattr(host_state.activity, "setup_lines", lambda settings=None, lines=lines: lines)
        assert (host_state.current_teardown(tmp_path, config_path=config) is not None) is by_host, form
        assert host_state.current_teardown(tmp_path, config_path=config, by_activity=False) is not None
