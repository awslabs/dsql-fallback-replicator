# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Security review F2 and F3, each script run under bash with the stub aws of ``setup_harness``.

- F2: the teardown turns deletion protection off on the clone, and deletes it, only when the
  clone carries the tag the clone script put on it, ``dfr:fallback-of=<original>``; without it,
  with another original's, or with no original in the record, the clone is kept (no modify or
  delete call on it), counts as kept, and the line says why. The plan reads the tag, and the
  run reads it again right before the first change on the clone. Aurora and RDS.
- F3: the clone script checks the clone's endpoint (a host name) and its admin user secret (a
  Secrets Manager ARN), the answers of AWS that reach the host, before it writes dfr-reach.json
  and dfr-host-config.json: a value that is not one stops it with nothing sent to the host, and
  says truthfully what is done by then (the clone is there: "this run changed nothing" would not
  be true)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Optional

import pytest

from dsql_fallback_replicator.cli import setup_cmd, setup_forms
from dsql_fallback_replicator.config.model import ReplicatorConfig

from .runnable_checks import printed_problems
from .setup_harness import CLONE_SECRET, CREATED, HOST, Ran, clone_config, leaked_aws_lines, not_found, \
    refused, run_script
from .test_setup_forms import ACCOUNT, RDS_HOST, cli_problems, deletes, index, teardown_script
from .test_setup_forms import run as run_teardown
from .test_setup_scripts import clone_script, host_values, rds_script


# What stays names the DSQL cluster too (re-test Q-02).
DSQL = "the DSQL cluster, "


def flat(text: str) -> str:
    return " ".join(text.split())


def pastes(ran: Ran) -> None:
    """H15 and D34: every line pastes, and no answer of aws reached the output."""
    assert printed_problems(ran.out + ran.err) == [], ran.out + ran.err
    assert leaked_aws_lines(ran) == []


# ----------------------------------------------------------------------------- F2: the teardown's tag guard


TARGETS = [pytest.param(clone_config(), "cluster", "DBClusters", id="aurora"),
           pytest.param(clone_config(platform="rds", host=RDS_HOST), "instance", "DBInstances", id="rds")]


def tag_query(plural: str) -> str:
    """The query of the teardown's read of the clone: its creation time (rank 1 B), its status
    (one AWS is deleting is only waited for: G11-07), its deletion protection (turned off only
    when it is on: G11-06) and its tag."""
    created, status = (("InstanceCreateTime", "DBInstanceStatus") if plural == "DBInstances" else
                       ("ClusterCreateTime", "Status"))
    return f"{plural}[0].[{created},{status},DeletionProtection,TagList[?Key=='{setup_cmd.FALLBACK_TAG}'].Value | [0]]"


def tagged(value: Optional[str], plural: str) -> str:
    """The clone's tag dfr:fallback-of as the describe call's text output gives it (None: no such
    tag), with its creation time before the record's host part, available, protected."""
    text = "None" if value is None else value
    return (f"*\"--query {tag_query(plural)} --output text\"*) printf '%s\\t%s\\t%s\\t%s\\n' '{CREATED}' available True "
            f"'{text}';;")


def noun(cfg: ReplicatorConfig) -> str:
    """The teardown's name for the clone: on RDS, the restored instance, as the clone script says
    (the review of K5)."""
    return "the clone" if cfg.target.platform == "aurora" else "the restored instance"


def clone_calls(ran: Ran) -> list[str]:
    """The calls that change the clone or its instances."""
    return [c for c in ran.calls if re.match(r"rds (modify|delete)-db-(cluster|instance) ", c)]


def then(answer: str) -> str:
    """The tag read: the plan gets the clone script's tag (app) and a creation time before the
    record's host part, the check right before the first change on the clone gets ``answer`` (a
    stub arm's shell)."""
    return (f"*TagList*) if [ -e tag-read ]; then {answer}; else touch tag-read; "
            f"printf '{CREATED}\\tavailable\\tTrue\\tapp\\n'; fi;;")


def tag_at(tag: str, at: str = CREATED) -> str:
    """``then``'s answer: the creation time and the tag."""
    return f"printf '{at}\\tavailable\\tTrue\\t{tag}\\n'"


@pytest.mark.parametrize(("cfg", "kind", "plural"), TARGETS)
def test_a_clone_tagged_as_the_original_s_fallback_goes_as_before(tmp_path: Path, cfg: ReplicatorConfig, kind: str,
                                                                  plural: str) -> None:
    ran = run_teardown(teardown_script(cfg, delete_clone=True), tmp_path, [tagged("app", plural), *ACCOUNT],
                       env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    read = index(ran, f"rds describe-db-{kind}s --db-{kind}-identifier app-fallback --region ap-northeast-2 "
                      f"--query {plural}[0].[")
    off = index(ran, f"rds modify-db-{kind} --db-{kind}-identifier app-fallback --no-deletion-protection")
    gone = index(ran, f"rds delete-db-{kind} --db-{kind}-identifier app-fallback --final-db-snapshot-identifier")
    assert read < off < gone
    assert f"deletion protection off on {noun(cfg)} app-fallback" in ran.out and "is kept" not in ran.out
    assert f"✓ {noun(cfg)} app-fallback deleted, final snapshot app-fallback-dfr-final-" in flat(ran.out)
    # The preview's rows deleted of those planned, the calls they took, what was never there (G11-10).
    assert re.search(r"\nthis run: (\d+) of \1 deleted; never there: the\n"
                     r"  CloudFormation stack dfr-setup-c3611d53\n", ran.out), ran.out
    assert re.search(r"\n  left  final snapshot app-fallback-dfr-final-\d{8} \(billed\)\n$", ran.out), ran.out
    pastes(ran)
    assert cli_problems(ran.calls) == []


@pytest.mark.parametrize("value", [None, "app-other", "ap", "APP", "app*"])
@pytest.mark.parametrize(("cfg", "kind", "plural"), TARGETS)
def test_a_clone_without_the_original_s_tag_is_kept(tmp_path: Path, cfg: ReplicatorConfig, kind: str, plural: str,
                                                    value: Optional[str]) -> None:
    """No tag (the text output says None), or another original's: a tag is the original's only when
    it is the same word (``app*`` is no pattern that takes app)."""
    ran = run_teardown(teardown_script(cfg, delete_clone=True), tmp_path, [tagged(value, plural), *ACCOUNT],
                       env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert clone_calls(ran) == [], ran.calls
    assert "deletion protection off" not in ran.out
    assert f"· {noun(cfg)} app-fallback is kept: it is not tagged dfr:fallback-of=app " in flat(ran.out)
    # Not this deployment's: left to you as it is, nothing about its protection, no command that
    # turns it off (the review of K5; G11-09).
    assert re.search(r"\nthis run: (\d+) of \1 deleted, 1 kept; never there: the\n"
                     rf"  CloudFormation stack dfr-setup-c3611d53\n\ndone: the fallback is taken down, except {noun(cfg)}"
                     r" \(\1 deleted\)\n"    # this run's count (decision A of the 2026-12-20 retest)
                     rf"  left  {noun(cfg)} app-fallback \(running\)\n$", ran.out), ran.out
    # What stays one row each (conventions §2): the clone kept, then the original and DSQL.
    assert f" stays {noun(cfg)} app-fallback (not tagged) stays the original app," in flat(ran.out)
    assert "no-deletion-protection" not in ran.out + ran.err
    # The rest of the teardown goes on as before.
    assert deletes(ran) and any(c.startswith("dsql delete-stream") for c in ran.calls)
    pastes(ran)
    assert cli_problems(ran.calls) == []


NO_ORIGINAL = [pytest.param(clone_config(clone_of=None), "cluster", "DBClusters", id="aurora"),
               pytest.param(clone_config(platform="rds", host=RDS_HOST, clone_of=None), "instance", "DBInstances",
                            id="rds")]


@pytest.mark.parametrize(("cfg", "kind", "plural"), NO_ORIGINAL)
def test_a_record_without_the_original_keeps_the_clone(tmp_path: Path, cfg: ReplicatorConfig, kind: str,
                                                       plural: str) -> None:
    """ORIGINAL empty: no tag can say the clone is its fallback, an empty one neither. The script
    holds DELETE_CLONE=no for it; with yes written in anyway (defense in depth), the plan keeps
    the clone and says why."""
    script = teardown_script(cfg, delete_clone=True, original=None)
    assert "\nORIGINAL=''\n" in script and "\nDELETE_CLONE=no\n" in script
    ran = run_teardown(script, tmp_path / "no", [tagged("app", plural), *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    # The plan's one read (is it there, and when was it made: rank 1 B); nothing reads its protection.
    assert clone_calls(ran) == [] and [c for c in ran.calls if "TagList" in c] == [
        f"rds describe-db-{kind}s --db-{kind}-identifier app-fallback --region ap-northeast-2 --query "
        f"{tag_query(plural)} --output text"], ran.calls
    # No original: no tag can say it is ours, so no command that unprotects it (the review of K5).
    assert f"  stays            {noun(cfg)} app-fallback\n  stays            {DSQL[:-2]}\n" in ran.out
    assert ran.out.endswith(f"done: the fallback is taken down, except {noun(cfg)} (7 deleted)\n"
                            f"  left  {noun(cfg)} app-fallback (running)\n")
    assert "no-deletion-protection" not in ran.out
    script = script.replace("\nDELETE_CLONE=no\n", "\nDELETE_CLONE=yes\n")
    for name, value in (("none", None), ("empty", "")):
        ran = run_teardown(script, tmp_path / name, [tagged(value, plural), *ACCOUNT], env={"TEARDOWN": "yes"})
        assert ran.code == 0, ran.out + ran.err
        assert clone_calls(ran) == [], ran.calls
        assert "final snapshot" not in ran.out
        assert f"stays {noun(cfg)} app-fallback (the record names no original) stays {DSQL[:-2]} " in flat(ran.out)
        assert f"· {noun(cfg)} app-fallback is kept: the record names no original\n" in ran.out
        assert ran.out.endswith(f", 1 kept; never there: the\n  CloudFormation stack dfr-setup-c3611d53\n\n"
                                f"done: the fallback is taken down, except {noun(cfg)} (7 deleted)\n"
                                f"  left  {noun(cfg)} app-fallback (running)\n"), ran.out
        pastes(ran)


@pytest.mark.parametrize(("cfg", "kind", "plural"), TARGETS)
def test_a_clone_gone_since_the_plan_is_not_there(tmp_path: Path, cfg: ReplicatorConfig, kind: str,
                                                  plural: str) -> None:
    code = "DBInstanceNotFound" if kind == "instance" else "DBClusterNotFoundFault"
    ran = run_teardown(teardown_script(cfg, delete_clone=True), tmp_path, [then(not_found(code)), *ACCOUNT],
                       env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert clone_calls(ran) == [] and f"  · {noun(cfg)} app-fallback: not there\n" in ran.out
    # Gone by then (another shell's run, by hand): the snapshot AWS may have made is the one this
    # run cannot name (decision 4).
    assert re.search(r" deleted; never there: the\n  CloudFormation stack dfr-setup-c3611d53\n\n"
                     r"done: the fallback is taken down \(8 deleted\)\n"   # not there counts as done
                     r"  left  the final snapshot of app-fallback, if AWS made one \(billed\)\n$", ran.out), ran.out
    pastes(ran)


@pytest.mark.parametrize(("cfg", "kind", "plural"), TARGETS)
def test_a_clone_tagged_since_the_plan_with_another_original_is_kept(tmp_path: Path, cfg: ReplicatorConfig,
                                                                     kind: str, plural: str) -> None:
    """The tag is read again right before the first change on the clone: one changed since the
    plan keeps the clone all the same."""
    ran = run_teardown(teardown_script(cfg, delete_clone=True), tmp_path, [then(tag_at("other")), *ACCOUNT],
                       env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    label = "clone" if cfg.target.platform == "aurora" else "instance"
    assert f"  {label:<15}  app-fallback (deletion protection off first)\n" in ran.out
    assert clone_calls(ran) == [], ran.calls
    assert f"· {noun(cfg)} app-fallback is kept: it is not tagged dfr:fallback-of=app " in flat(ran.out)
    # The plan's read and the one before the first change, each its protection with its tag; a
    # clone kept there gets no command that unprotects it (the review of K5), and is left to you
    # as it is.
    assert [c for c in ran.calls if "TagList" in c] == [
        f"rds describe-db-{kind}s --db-{kind}-identifier app-fallback --region ap-northeast-2 --query "
        f"{tag_query(plural)} --output text"] * 2
    assert "no-deletion-protection" not in ran.out + ran.err
    assert ran.out.endswith(f"  left  {noun(cfg)} app-fallback (running)\n")
    pastes(ran)


def test_a_tag_that_cannot_be_read_changes_nothing_on_the_clone(tmp_path: Path) -> None:
    """An error that is no answer (AccessDenied, expired credentials) stops the script, as every
    lookup does: the clone is not changed. In the plan nothing is deleted yet; right before the
    clone, the streams, the role and the policies are."""
    ran = run_teardown(teardown_script(delete_clone=True), tmp_path / "plan",
                       [f"*TagList*) {refused()};;", *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 1 and "AccessDenied" in ran.err and deletes(ran) == []
    assert "✗ could not ask AWS about app-fallback (this step changed nothing):" in flat(ran.err)
    # The stop's line, then next: last (the 2026-12-18 end).
    assert flat(ran.err).endswith(" stopped before any delete: AWS refused a call (AccessDenied) next: [admin shell]"
                                  " fix the error above, then run it again: cd ~/dfr-setup && ./dfr-run teardown")
    ran = run_teardown(teardown_script(delete_clone=True), tmp_path / "run", [then(refused()), *ACCOUNT],
                       env={"TEARDOWN": "yes"})
    assert ran.code == 1 and "AccessDenied" in ran.err
    assert clone_calls(ran) == []
    # By then the streams, the role and the policies are deleted: the stop says what is true, and
    # where (the clone, not the policy deleted before it).
    assert "nothing was deleted" not in ran.err
    assert ("\n\nstopped at the clone: AWS refused a call (AccessDenied)\n  done   5 of 8 deleted\n"
            "  to do  clone app-fallback\n  to do  security group dfr-fallback-db-app-fallback\n") in ran.err


ORIGINAL_NONE = [pytest.param(clone_config(clone_of="None"), "cluster", "DBClusters", id="aurora"),
                 pytest.param(clone_config(platform="rds", host=RDS_HOST, clone_of="None"), "instance", "DBInstances",
                              id="rds")]


@pytest.mark.parametrize(("cfg", "kind", "plural"), ORIGINAL_NONE)
def test_an_original_named_none_does_not_match_a_missing_tag(tmp_path: Path, cfg: ReplicatorConfig, kind: str,
                                                             plural: str) -> None:
    """The text output says None for a missing tag: a record whose original is the word None (a
    valid RDS identifier) must not take any untagged database for its clone (review of F2)."""
    ran = run_teardown(teardown_script(cfg, delete_clone=True, original="None"), tmp_path,
                       [tagged(None, plural), *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    assert clone_calls(ran) == [], ran.calls
    assert f"· {noun(cfg)} app-fallback is kept: it is not tagged dfr:fallback-of=None " in flat(ran.out)


def test_the_tag_is_the_one_the_clone_script_puts_on_the_clone() -> None:
    clone = clone_script()
    assert f'"Key={setup_cmd.FALLBACK_TAG},Value=$SOURCE_CLUSTER"' in clone
    assert f'"Key={setup_cmd.FALLBACK_TAG},Value=$SOURCE_INSTANCE"' in rds_script()
    teardown = teardown_script(delete_clone=True)
    assert f"TagList[?Key=='{setup_cmd.FALLBACK_TAG}'].Value | [0]" in teardown
    assert setup_forms.FALLBACK_TAG == setup_cmd.FALLBACK_TAG == "dfr:fallback-of"


def test_a_teardown_that_keeps_the_clone_reads_it_once_in_the_plan(tmp_path: Path) -> None:
    """Without delete_clone nothing of the clone is changed. The plan's one describe says whether
    it is there and when it was made (the benchmark review of 2026-12-09, rank 1 B: it was an
    exists call that read nothing); its status, protection and tag ride along, for the end's row
    and the command that unprotects only a clone of ours (the review of K5): no second read."""
    ran = run_teardown(teardown_script(), tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    assert [c for c in ran.calls if "describe-db-clusters --db-cluster-identifier app-fallback " in c] == [
        "rds describe-db-clusters --db-cluster-identifier app-fallback --region ap-northeast-2 --query "
        f"{tag_query('DBClusters')} --output text"]
    assert clone_calls(ran) == []


# ----------------------------------------------------------------------------- F3: the clone script's answers


HOSTILE = ["x$(touch pwned)", "a b", "app-fallback.example.com\ntouch pwned", "x`touch pwned`", "x'$(touch pwned)'",
           'x"; touch pwned; "', 'odd"name\\x.example.com', "", "a..b", ".a", "a.", "a" * 64 + ".example.com",
           ("a" * 63 + ".") * 4 + "com"]


def answer(name: str, value: str, directory: Path) -> str:
    """A stub arm that prints ``value`` as it is: the value is read from a file, so no quoting of it
    reaches the stub's own shell."""
    (directory / f"{name}.answer").write_text(value + "\n")
    return f'*{name}*) cat "{directory}/{name}.answer";;'


def refused_before_the_host(ran: Ran, directory: Path) -> None:
    assert ran.code == 1, ran.out + ran.err
    assert not (directory / "dfr-reach.json").exists() and not (directory / "dfr-host-config.json").exists()
    assert not [c for c in ran.calls if c.startswith("ssm send-command")], ran.calls
    assert not [c for c in ran.calls if c.startswith(("ec2 authorize-", "ec2 create-security-group"))]
    assert not list(directory.rglob("pwned"))
    # The stop's line, then next: last (the 2026-12-18 end).
    assert re.search(r"(?:^| )stopped at [^:]+: .* next: \[admin shell\] [^:]+: cd ~/dfr-setup && \./dfr-run clone$",
                     flat(ran.err)), ran.err
    assert printed_problems(ran.out + ran.err) == [], ran.out + ran.err


@pytest.mark.parametrize("endpoint", HOSTILE)
def test_an_endpoint_that_is_no_host_name_is_refused_before_the_host(tmp_path: Path, endpoint: str) -> None:
    directory = tmp_path / "run"
    directory.mkdir()
    ran = run_script(clone_script(), directory, [answer("Endpoint", endpoint, directory)])
    refused_before_the_host(ran, directory)
    said = flat(ran.err)
    assert "the endpoint of app-fallback, " in said
    # The stop says where it stopped and why (STYLE rule 9; V2-12), what is in place and what is left
    # (G05), then next: (the 2026-12-18 end).
    assert said.endswith("is not a host name: nothing was sent to the host stopped at the host's reach of the clone:"
                         " the endpoint of app-fallback is not a host name: nothing was sent to the host"
                         " done clone and instance available, the host's target policy written"
                         " to do the host's reach and configuration"
                         " next: [admin shell] fix the error above, then run it again: cd ~/dfr-setup && ./dfr-run clone")
    assert "this run changed nothing" not in said.lower()
    # What was done by then is what it says: the clone, its tags, the host's target policy.
    assert any(c.startswith("rds restore-db-cluster-to-point-in-time") for c in ran.calls)
    assert any(c.startswith("iam put-role-policy") for c in ran.calls)


@pytest.mark.parametrize(("value", "shown"), [
    ("x$(touch pwned) b", "x??touch?pwned??b"),                    # one word: a space too is a ?
    ("x$(touch pwned)\n" + "y" * 200, "..." + "y" * 67),           # longer than 70: its end
])
def test_the_refusal_shows_the_value_as_one_word_and_its_end(tmp_path: Path, value: str, shown: str) -> None:
    directory = tmp_path / "run"
    directory.mkdir()
    ran = run_script(clone_script(), directory, [answer("Endpoint", value, directory)])
    refused_before_the_host(ran, directory)
    assert f"the endpoint of app-fallback, {shown}, is not" in flat(ran.err)
    assert "y" * 68 not in ran.err
    assert printed_problems(ran.out + ran.err) == []


def test_an_endpoint_without_a_target_policy_says_so(tmp_path: Path) -> None:
    """No secret and no IAM authentication: no target policy was written, and the line does not say one was."""
    cfg = clone_config(credentials={"username": "dfr", "password_env": "DFR_TARGET_PASSWORD"})
    directory = tmp_path / "run"
    directory.mkdir()
    ran = run_script(clone_script(cfg), directory, [answer("Endpoint", "x$(touch pwned)", directory)])
    refused_before_the_host(ran, directory)
    assert "is not a host name: nothing was sent to the host" in flat(ran.err)
    assert not any(c.startswith("iam put-role-policy") for c in ran.calls)


@pytest.mark.parametrize("endpoint", ["x$(touch pwned)", "a b"])
def test_an_rds_endpoint_that_is_no_host_name_is_refused_too(tmp_path: Path, endpoint: str) -> None:
    directory = tmp_path / "run"
    directory.mkdir()
    ran = run_script(rds_script(), directory, [answer("Endpoint", endpoint, directory)])
    refused_before_the_host(ran, directory)
    assert "the endpoint of app-fallback, " in flat(ran.err) and "is not a host name: nothing was sent" in \
        flat(ran.err)


BAD_SECRETS = [CLONE_SECRET + "'$(touch pwned)'", CLONE_SECRET + "|x", CLONE_SECRET + "&", CLONE_SECRET + " x",
               CLONE_SECRET.replace("111122223333", "11112222333"), "arn:aws:iam::111122223333:role/x",
               CLONE_SECRET.replace(":secretsmanager:", ":kms:"), "None-but-not-an-arn", CLONE_SECRET + "\ntouch pwned"]


@pytest.mark.parametrize("secret", BAD_SECRETS)
@pytest.mark.parametrize("rds", [False, True], ids=["aurora", "rds"])
def test_a_secret_that_is_no_secrets_manager_arn_is_refused_before_the_policy(tmp_path: Path, secret: str,
                                                                              rds: bool) -> None:
    directory = tmp_path / "run"
    directory.mkdir()
    (directory / "secret.answer").write_text(secret + "\n")
    # The clone's own secret, once it has one (the original's is asked with "-identifier app ").
    clone_secret = (f'*"-identifier app-fallback "*MasterUserSecret.SecretArn*) if [ -e secret-made ]; '
                    f'then cat "{directory}/secret.answer"; else echo None; fi;;')
    ran = run_script(rds_script() if rds else clone_script(), directory, [clone_secret])
    refused_before_the_host(ran, directory)
    assert any("--manage-master-user-password" in c for c in ran.calls)       # done by then, and said so
    said = flat(ran.err)
    assert "the admin user secret of app-fallback, " in said
    done = "restored instance available" if rds else "clone and instance available"
    assert said.endswith("is not a Secrets Manager ARN: nothing was sent to the host stopped at the host's target"
                         " policy: the admin user secret of app-fallback is not a Secrets Manager ARN: nothing was sent"
                         f" to the host done {done} to do the host's target policy, reach and configuration"
                         " next: [admin shell] fix the error above, then run it again:"
                         " cd ~/dfr-setup && ./dfr-run clone")
    assert "this run changed nothing" not in said.lower()
    assert not [c for c in ran.calls if c.startswith("iam put-role-policy")]
    assert not (directory / "dfr-target-policy.json").exists()


@pytest.mark.parametrize("endpoint", [HOST, "app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com", "db-1",
                                      "a" * 63 + ".b", ("a" * 62 + ".") * 4 + "a"])
def test_a_host_name_goes_to_the_host_as_before(tmp_path: Path, endpoint: str) -> None:
    assert len(endpoint) <= 253
    ran = run_script(clone_script(), tmp_path, [f"*Endpoint*) echo {endpoint};;"])
    assert ran.code == 0, ran.out + ran.err
    assert host_values(ran)["target.host"] == endpoint
    assert "is not a host name" not in ran.err
    assert f"</dev/tcp/{endpoint}/3306" in ran.file("dfr-reach.json")
    assert printed_problems(ran.out + ran.err) == [], ran.out + ran.err
    # The end line names the clone, one line whatever the endpoint: the endpoint is the reach step's
    # (re-test Q-39), so no line of the endpoint alone is left to tell from an answer let through.
    # Its next: and command follow it (G05).
    assert re.search(r"\n\ndone: clone app-fallback is ready\n\nnext: \[host\] start replication before "
                     r"\d{4}-\d\d-\d\d \d\d:\d\d UTC:\n    dfr start\n$", ran.out), ran.out
    assert leaked_aws_lines(ran) == []


@pytest.mark.parametrize("secret", [CLONE_SECRET, "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:"
                                    "prod/aurora/dfr_admin+x=y.z@w-AbC123",
                                    "arn:aws-us-gov:secretsmanager:us-gov-west-1:111122223333:secret:rds!db-1-x"])
def test_a_secrets_manager_arn_goes_to_the_host_as_before(tmp_path: Path, secret: str) -> None:
    ran = run_script(clone_script(), tmp_path, [
        f"*MasterUserSecret.SecretArn*) if [ -e secret-made ]; then echo '{secret}'; else echo None; fi;;"])
    assert ran.code == 0, ran.out + ran.err
    assert host_values(ran)["target.credentials.secret_arn"] == secret
    assert "is not a Secrets Manager ARN" not in ran.err
    pastes(ran)


def test_the_patterns_are_the_ones_the_spec_gives() -> None:
    host = re.compile(setup_cmd.HOST_NAME_PATTERN)
    secret = re.compile(setup_cmd.SECRET_ARN_PATTERN)
    assert host.fullmatch("app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com")
    assert not any(host.fullmatch(v) for v in HOSTILE if len(v) <= 253)
    assert secret.fullmatch(CLONE_SECRET)
    assert not any(secret.fullmatch(v) for v in BAD_SECRETS)
    assert setup_cmd.SECRET_ARN_PATTERN == \
        r"^arn:aws[a-z-]*:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:[A-Za-z0-9/_+=.@!-]+$"
