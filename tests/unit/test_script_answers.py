# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The second review of the security review's follow-up: the answers of AWS and the configuration's path in the
admin shell's other scripts and blocks, each script run under bash with the stub aws of
``setup_harness``.

- The answers that go into a sed script are checked first, as F3's are (``valid``): the target's
  resource id in the clone script (IAM database authentication, ``s/<DbClusterResourceId>/…/g``)
  and the stream's KMS key in the setup script (``s|@KMS_KEY_ARN@|…|``). A ``w`` flag in one made
  sed write a file in the admin shell (GNU sed's ``e`` runs a command): such an answer stops the
  script, with no policy written or attached, and says what is done and what is not.
- The configuration's path: off the host, setup, setup clone and setup stream name it only in
  their first comment (``_comment``: a newline is refused); on the host they refuse one that is
  not plain. The bootstrap and tools-only blocks (``runnable.admin_shell_setup``,
  ``admin_shell_tools``) refuse it by the same rule, and each command that prints a block says so
  as its error (exit 2), not with a traceback.
- dfr configure's hint for a secret name reads after the prompt's ``expected``."""

from __future__ import annotations

import base64
import gzip
import io
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Callable

import pytest

from dsql_fallback_replicator import activity, host, runnable
from dsql_fallback_replicator.cli import commands, configure_cmd, next_cmd, output, setup_cmd, setup_forms, surface
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.next_cmd import KinesisRead
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.runnable import admin_shell_setup, admin_shell_tools

from .runnable_checks import printed_problems
from .setup_harness import INSTANCE, SERVICE_CONFIG, Ran, clone_config, leaked_aws_lines, run_script
from .test_configure_install import Terminal
from .test_next_step import World
from .test_script_injection import HOSTILE
from .test_setup_forms import CREATED, NAMES, RDS_HOST, listed
from .test_setup_forms import run as run_in
from .test_setup_scripts import CMK, clone_script, flat, prepare, rds_script

REGION = "ap-northeast-2"


def answer(name: str, value: str, directory: Path) -> str:
    """A stub arm that prints ``value`` as it is: read from a file, so that no quoting of it reaches
    the stub's own shell."""
    (directory / f"{name}.answer").write_text(value + "\n")
    return f'*{name}*) cat "{directory}/{name}.answer";;'


def pwned(directory: Path) -> list[Path]:
    """What a w flag (``w pwned``, ``wpwned|``) or a command would have left there."""
    return list(directory.rglob("pwned*"))


def pastes(ran: Ran) -> None:
    assert printed_problems(ran.out + ran.err) == [], ran.out + ran.err
    assert leaked_aws_lines(ran) == []


# ----------------------------------------------------------------------------- the target's resource id


def iam(**target: object) -> ReplicatorConfig:
    return clone_config(credentials={"iam_auth": True, "username": "dfr_run"}, **target)


IAM_TARGETS = [pytest.param(iam(), clone_script, "DbClusterResourceId", "cluster-ABCDEFGHIJKLMNOPQRSTUVWXYZ",
                            id="aurora"),
               pytest.param(iam(platform="rds", host=RDS_HOST), rds_script, "DbiResourceId",
                            "db-ABCDEFGHIJKLMNOPQRSTUVWXY", id="rds")]

# The review's (a w flag and a newline: the file pwned written), a | and e, a space, a newline, an
# & (sed's matched text), a /, and what is no resource id at all.
BAD_RESOURCE_IDS = ["cluster-X/w pwned\ns/a/", "cluster-ABC|e", "cluster-a | w pwned", "cluster-ABC x",
                    "cluster-ABC\ntouch pwned", "db-ABC/e touch pwned", "cluster-ABC&", "cluster-", "ABCDEF", "None",
                    "", "cluster-" + "A" * 256, "instance-ABC"]


@pytest.mark.parametrize("value", BAD_RESOURCE_IDS)
@pytest.mark.parametrize(("cfg", "script", "name", "good"), IAM_TARGETS)
def test_a_resource_id_that_is_not_one_is_refused_before_the_target_policy(
        tmp_path: Path, cfg: ReplicatorConfig, script: Callable[..., str], name: str, good: str, value: str) -> None:
    directory = tmp_path / "run"
    directory.mkdir()
    ran = run_script(script(cfg), directory, [answer("ResourceId", value, directory)])
    assert ran.code == 1, ran.out + ran.err
    assert not (directory / "dfr-target-policy.json").exists()
    assert not [c for c in ran.calls if c.startswith("iam put-role-policy")], ran.calls
    assert not (directory / "dfr-reach.json").exists() and not (directory / "dfr-host-config.json").exists()
    assert not [c for c in ran.calls if c.startswith("ssm send-command")]
    assert pwned(directory) == []
    said = flat(ran.err)
    assert "the resource id of app-fallback, " in said
    # The stop says where it stopped and why (STYLE rule 9), what is in place and what is left
    # (G05: the target is available, the host's steps are not done), then next: (the 2026-12-18 end).
    done = "restored instance available" if name == "DbiResourceId" else "clone and instance available"
    assert said.endswith(f"is not a {name}: nothing was sent to the host stopped at the host's target policy:"
                         f" the resource id of app-fallback is not a {name}: nothing was sent to the host"
                         f" done {done} to do the host's target policy, reach and configuration"
                         " next: [admin shell] fix the error above, then run it again: cd ~/dfr-setup && ./dfr-run clone")
    pastes(ran)


@pytest.mark.parametrize(("cfg", "script", "name", "good"), IAM_TARGETS)
def test_a_resource_id_goes_into_the_target_policy_as_before(tmp_path: Path, cfg: ReplicatorConfig,
                                                             script: Callable[..., str], name: str,
                                                             good: str) -> None:
    for number, value in enumerate((good, good.split("-")[0] + "-" + "A" * 255)):     # the longest: 263
        directory = tmp_path / str(number)
        directory.mkdir()
        ran = run_script(script(cfg), directory, [answer("ResourceId", value, directory)])
        assert ran.code == 0, ran.out + ran.err
        assert f":dbuser:{value}/dfr_run" in ran.file("dfr-target-policy.json")
        assert f"<{name}>" not in ran.file("dfr-target-policy.json")
        assert "is not a" not in ran.err
        pastes(ran)


# ----------------------------------------------------------------------------- the stream's KMS key


# describe-key's text answer is KeyManager<TAB>Arn; the script takes its last word.
BAD_KEYS = [CMK[:-4] + "x|wpwned", CMK + "|w pwned", "arn:aws:kms:ap-northeast-2:111122223333:key/x|e",
            "arn:aws:kms:ap-northeast-2:111122223333:key/a b", CMK + "\ns|a|b|w pwned", CMK + "&",
            "arn:aws:kms:ap-northeast-2:111122223333:alias/dfr", CMK.replace("111122223333", "11112222333"),
            CMK.replace(":kms:", ":kinesis:"), "None"]


@pytest.mark.parametrize("value", BAD_KEYS)
def test_a_kms_key_that_is_no_kms_key_arn_is_refused_before_the_base_policy(tmp_path: Path, value: str) -> None:
    directory = tmp_path / "run"
    directory.mkdir()
    ran = prepare(directory, [f"*KeyId*) echo {CMK};;", answer("describe-key", f"CUSTOMER\t{value}", directory)])
    assert ran.code == 1, ran.out + ran.err
    assert not (directory / "dfr-replicator-policy.json").exists()
    assert not [c for c in ran.calls if f"--policy-name {NAMES.host_policy} " in c], ran.calls
    assert pwned(directory) == []
    said = flat(ran.err)
    assert "the Kinesis stream's KMS key, " in said
    # G04-prepare-failed: the stop and why, what is done and left, then next:.
    assert said.endswith("is not a KMS key ARN stopped at the host policy: the Kinesis stream's KMS key is not a"
                         " KMS key ARN done Kinesis stream, CDC role, CDC stream to do host policy, parameter group"
                         " next: [admin shell] fix the error above, then run it again: cd ~/dfr-setup && ./dfr-run prepare")
    # What is done by then is marked ✓: the streams and the CDC role.
    assert any(c.startswith("dsql create-stream") for c in ran.calls) and "✓" in ran.out
    pastes(ran)


@pytest.mark.parametrize("key", [CMK, "arn:aws:kms:ap-northeast-2:111122223333:key/mrk-1234abcd12ab34cd56ef1234567890ab",
                                 "arn:aws-us-gov:kms:us-gov-west-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab"])
def test_a_kms_key_arn_goes_into_the_base_policy_as_before(tmp_path: Path, key: str) -> None:
    ran = prepare(tmp_path, [f"*KeyId*) echo {key};;", f"*describe-key*) printf 'CUSTOMER\\t{key}\\n';;"])
    assert ran.code == 0, ran.out + ran.err
    import json

    # The policy as AWS reads it: the preparation writes it compact (the review of K5).
    statements = {s["Sid"]: s for s in json.loads(ran.file("dfr-replicator-policy.json"))["Statement"]}
    assert statements["KinesisKmsDecrypt"]["Resource"] == key
    assert f"kms:Decrypt on the stream's customer managed key {key}" in flat(ran.out)
    pastes(ran)


def test_the_patterns_of_the_sed_answers_are_the_ones_the_review_gives() -> None:
    import re

    resource, key = re.compile(setup_cmd.RESOURCE_ID_PATTERN), re.compile(setup_cmd.KMS_KEY_ARN_PATTERN)
    assert setup_cmd.RESOURCE_ID_PATTERN == r"^(cluster|db)-[A-Za-z0-9]{1,255}$"
    assert setup_cmd.KMS_KEY_ARN_PATTERN == r"^arn:aws[a-z-]*:kms:[a-z0-9-]+:[0-9]{12}:key/[A-Za-z0-9-]+$"
    assert resource.fullmatch("cluster-ABCDEFGHIJKLMNOPQRSTUVWXYZ") and resource.fullmatch("db-ABCDEF")
    assert not any(resource.fullmatch(v) for v in BAD_RESOURCE_IDS)
    assert key.fullmatch(CMK) and not any(key.fullmatch(v) for v in BAD_KEYS)


# ----------------------------------------------------------------------------- the path, off the host and on it


def render(form: str, label: str, *, on_host: bool) -> str:
    """The form's script printed from ``label``, on the host (IMDS gave its id and role) or off it."""
    instance, role = (INSTANCE, "dfr-host") if on_host else (None, None)
    if form == "prepare":
        return setup_cmd.render_cli(clone_config(), label, role=role, instance_id=instance)
    if form == "clone":
        return setup_cmd.render_clone(clone_config(), label, role=role, instance_id=instance,
                                      host_groups=["sg-0aaa1111bbbb2222c"] if on_host else None)
    return setup_forms.render_stream(clone_config(), label, role=role, instance_id=instance)


FORMS = ("prepare", "clone", "stream")
SPACED = "/home/ssm-user/my config.yaml"


@pytest.mark.parametrize("form", FORMS)
def test_off_the_host_every_form_takes_a_path_with_a_space_and_names_it_in_its_header_only(form: str) -> None:
    """Off the host each form's script is the service's (dfr-fetch, and the run lines' script
    names); the file it was printed from is only in the header's comment."""
    lines = render(form, SPACED, on_host=False).splitlines()
    assert lines[1].startswith("# dsql-fallback-replicator ") and f" for {SPACED}" in lines[1]
    assert [number for number, line in enumerate(lines) if "my config" in line] == [1]
    named = {"prepare": "put dfr-fetch <<'DFR_SCRIPT'", "clone": " ./dfr-run clone", "stream": " ./dfr-run stream"}
    assert any(named[form] in line for line in lines[2:]), form
    assert "./dfr-run clone-" not in "\n".join(lines) and "./dfr-run stream-" not in "\n".join(lines)


@pytest.mark.parametrize("form", FORMS)
def test_on_the_host_every_form_refuses_a_path_with_a_space(form: str) -> None:
    with pytest.raises(ReplicatorError) as caught:
        render(form, SPACED, on_host=True)
    assert caught.value.exit_code == ExitCode.CONFIG_ERROR
    assert caught.value.what == f"the configuration's path {SPACED!r} cannot go into the admin shell's commands"


@pytest.mark.parametrize("form", FORMS)
def test_off_the_host_a_path_with_a_newline_is_refused(form: str) -> None:
    """The header's comment would end at the newline, and the rest of the path be a command."""
    with pytest.raises(ValueError, match="a control character cannot go into an admin script"):
        render(form, "/etc/dsql-fallback-replicator/re\ntouch pwned\n.yaml", on_host=False)


def test_off_the_host_the_stream_script_runs_nothing_of_the_path(tmp_path: Path) -> None:
    script = render("stream", "/home/ssm-user/re$(touch pwned) `touch pwned` x.yaml", on_host=False)
    ran = run_in(script, tmp_path, [listed(), *CREATED], name="dfr-stream.sh")
    assert ran.code == 0, ran.out + ran.err
    assert [c for c in ran.calls if c.startswith("dsql create-stream")]
    assert pwned(tmp_path) == []


# ----------------------------------------------------------------------------- the blocks pasted into the admin shell


PATHS = [f"/etc/dsql-fallback-replicator/re{value}.yaml" for value in (*HOSTILE, " x", ";id", "&x", "|x", "~x")]


def blocks(path: str) -> list[Callable[[], list[str]]]:
    return [*(lambda form=form: admin_shell_setup(INSTANCE, REGION, form, path)
              for form in runnable.FETCH_FORMS),
            lambda: admin_shell_tools(INSTANCE, REGION, path), lambda: admin_shell_tools(None, None, path)]


@pytest.mark.parametrize("path", PATHS)
def test_the_admin_shell_s_blocks_refuse_a_path_a_shell_reads(path: str) -> None:
    """``F=<path>`` and ``> dfr-prepare-<stem>.sh`` hold the path as it is: ``F=…$(touch pwned)…``
    ran the command when pasted."""
    for block in blocks(path):
        with pytest.raises(ReplicatorError) as caught:
            block()
        refused = caught.value
        assert refused.exit_code == ExitCode.CONFIG_ERROR
        assert refused.what == f"the configuration's path {path!r} cannot go into the admin shell's commands"
        assert refused.why == "its name has characters a shell reads (a space, a quote, $ and the like)"
    # The scripts' rule is the same one.
    assert setup_cmd._plain_path is runnable.plain_path and setup_cmd._PLAIN_WORD is runnable.PLAIN_WORD


@pytest.mark.parametrize("path", ["/etc/dsql-fallback-replicator/rehearsal.yaml",
                                  "/home/ssm-user/rehearsal-ecommerce_production+2,a=b:c%d.yaml", SERVICE_CONFIG])
def test_a_plain_path_is_named_in_the_blocks_as_it_is(path: str) -> None:
    for block in blocks(path):
        lines = block()
        assert (f"F={path}" in lines) is (path != SERVICE_CONFIG)


@pytest.mark.parametrize("block", [admin_shell_setup, admin_shell_tools])
def test_without_a_configuration_the_blocks_are_the_service_s(block: Callable[..., list[str]]) -> None:
    assert not [line for line in block(INSTANCE, REGION) if line.startswith("F=")]


HOSTILE_DIRECTORY = "re$(touch pwned) x"


def test_dfr_says_it_as_its_error_for_a_rehearsal_s_path_a_shell_reads(tmp_path: Path,
                                                                       monkeypatch: pytest.MonkeyPatch,
                                                                       capsys: pytest.CaptureFixture[str]) -> None:
    """dfr alone, for a rehearsal's configuration whose AWS resources are not there: its block is
    refused as the command's error (exit 2), not with a traceback, and nothing is pasted."""
    folder = tmp_path / HOSTILE_DIRECTORY
    folder.mkdir()
    world = World(folder, service=False)
    world.kinesis = KinesisRead("denied", "access denied")
    world.write()
    assert world.state_dir.is_dir()                     # made here: dfr alone writes nothing
    monkeypatch.setattr(next_cmd, "default_probes", world.probes)
    code = main([str(world.path)])
    out, err = capsys.readouterr()
    assert code == ExitCode.CONFIG_ERROR, out + err
    assert f"the configuration's path {str(world.path)!r} cannot go into the admin shell's commands" in flat(err)
    assert "Traceback" not in err and "F=" not in out + err
    assert pwned(tmp_path) == []


@pytest.mark.parametrize("form", [[], ["clone"], ["stream"]])
def test_dfr_setup_into_a_file_off_the_host_gives_the_service_s_block(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                                      capsys: pytest.CaptureFixture[str],
                                                                      form: list[str]) -> None:
    """``dfr setup > dfr-prepare.sh`` in a terminal, off the host: the script is the service's
    (``setup_cmd._host_config_path``), and so is the admin shell's block after it, whatever the
    file's name: every form exits 0, as the scripts agree (review of F7)."""
    path = f"/etc/dsql-fallback-replicator/{HOSTILE_DIRECTORY}.yaml"
    for name in ("ec2_instance_id", "instance_role", "ec2_security_group_ids"):
        monkeypatch.setattr(host, name, lambda *args, **kwargs: None)
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: clone_config())
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: True))
    with open(tmp_path / "dfr-prepare.sh", "w") as script:
        monkeypatch.setattr(sys, "stdout", script)
        code = main([path, "setup", *form])
    err = capsys.readouterr().err
    assert code == ExitCode.OK, err
    assert "Traceback" not in err and HOSTILE_DIRECTORY not in err and "cannot go into" not in err
    assert (tmp_path / "dfr-prepare.sh").read_text().rstrip("\n").endswith("# dfr-end")


@pytest.mark.parametrize(("form", "verdict", "last", "gets"), [
    ([], "dfr setup prints the AWS preparation script (", "./dfr-run prepare --local", "gets it from this host"),
    (["clone"], "dfr setup clone prints the cut over day's clone script (", "./dfr-run clone",
     "writes the tools into ~/dfr-setup, then gets the script from this host"),
])
def test_dfr_setup_in_a_terminal_shows_the_admin_shell_s_block_not_the_script(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path, form: list[str],
        verdict: str, last: str, gets: str) -> None:
    """Typed on the host, ``dfr setup`` scrolled some 400 lines of bash past and said nothing of
    where they run: a terminal gets what the script is for, the block that gets it from this host,
    and how to read the script (the 2026-12-07 output review, finding CRIT-04). Session Manager
    (no terminal) still gets the script. The terminal's line in the activity log is not a
    preparation: no tools note, and setup_lines (what dfr alone reads) skips it. The clone's block
    writes the tools first, then ./dfr-run clone gets a fresh copy (batch C, benchmark rank 7 (b))."""
    for name, value in (("ec2_instance_id", INSTANCE), ("instance_role", "dfr-host"), ("ec2_security_group_ids", [])):
        monkeypatch.setattr(host, name, lambda *args, value=value, **kwargs: value)
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: clone_config())
    monkeypatch.setattr(activity.current, "path", str(tmp_path / "activity.log"))
    monkeypatch.setattr(activity.current, "verbose", False)

    class Tty(io.StringIO):
        def isatty(self) -> bool:
            return True

    screen = Tty()
    monkeypatch.setattr(sys, "stdout", screen)
    monkeypatch.delenv("NO_COLOR", raising=False)
    assert main([SERVICE_CONFIG, "setup", *form]) == ExitCode.OK
    # A terminal's screen is colored (R-A, R-D): the text is read without the escapes.
    out = output.plain(screen.getvalue())
    assert out != screen.getvalue()
    lines = out.splitlines()
    assert "# dfr-end" not in out and "#!/usr/bin/env bash" not in out
    assert " ".join(out.split()).startswith(verdict)
    assert ("for the admin shell: it needs admin AWS credentials, which this host does not have next: [admin "
            f"shell] run it on your PC or in CloudShell: the block {gets}") in flat(out)
    # The preparation's run ends in "; fi" (tools 2's setup, or prepare: the review of 2026-12-08, M1),
    # the block's last line after it, then its "to here" marker (R-A).
    assert f"I={INSTANCE} R=ap-northeast-2" in out and lines[-4].strip().removesuffix("; fi").endswith(last)
    assert lines[-2].startswith("  -- to here -") and output.is_copy_marker(lines[-2])
    assert lines[-1] == f"More: dfr {' '.join(['setup', *form])} | less (the script itself)"
    assert max(len(line) for line in lines) <= 76 and printed_problems(out) == []
    logged = (tmp_path / "activity.log").read_text()
    assert f" · {activity.SHOWN_BLOCK}\n" in logged and "tools" not in logged and "\x1b" not in logged
    assert activity.setup_lines() == []
    # Without a terminal (Session Manager, a pipe): the script, as dfr-fetch gets it, and the
    # preparation's line, which names the tools it brings. A typical preparation is past SSM_SAFE
    # plain since the packed transport's extras, a typical clone since batch D's review (D-SAFE-2,
    # D-SAFE-3; STYLE rule 24): a plain request through Session Manager, an older client's, is
    # refused (stderr, nothing on stdout, a line of exit 2 without the tools note), and dfr-fetch
    # 5's packed one gets it whole (the packed transport's design, section 3, risk 9).
    piped = io.StringIO()
    monkeypatch.setattr(sys, "stdout", piped)
    capsys.readouterr()
    assert main([SERVICE_CONFIG, "setup", *form]) == ExitCode.CONFIG_ERROR and piped.getvalue() == ""
    assert "too long to come unpacked" in capsys.readouterr().err
    refused = activity.setup_lines()
    assert [(line.form, line.exit_code) for line in refused] == [("clone" if form else "prepare", 2)]
    # The activity log keeps what was said (the record's said: note), not a tools note.
    [said] = refused[0].notes
    assert said.startswith(f"said: error: the {'clone' if form else 'preparation'} script is ") and said.endswith(
        f"bytes, too long to come unpacked through Session Manager ({setup_cmd.SSM_SAFE:,} at most)"), said
    assert main([SERVICE_CONFIG, "setup", *form, "--packed"]) == ExitCode.OK
    text = gzip.decompress(base64.b64decode(piped.getvalue())).decode()
    assert text.rstrip("\n").endswith("# dfr-end")
    found = activity.setup_lines()[len(refused):]
    assert [line.form for line in found] == ["clone" if form else "prepare"]
    assert found[0].tools == (None if form else surface.TOOLS_VERSION)      # this host's tools (S35)
    # Off EC2 (no instance id) the block could not fetch from here, and this may be the admin
    # workstation itself: the script, in a terminal too.
    monkeypatch.setattr(host, "ec2_instance_id", lambda *args, **kwargs: None)
    screen = Tty()
    monkeypatch.setattr(sys, "stdout", screen)
    assert main([SERVICE_CONFIG, "setup", *form]) == ExitCode.OK
    assert screen.getvalue().rstrip("\n").endswith("# dfr-end")


def _between_markers(text: str) -> list[str]:
    """The block between a screen's copy markers, at column 0."""
    lines = output.plain(text).splitlines()
    start = next(i for i, line in enumerate(lines) if output.is_copy_marker(line))
    end = next(i for i, line in enumerate(lines) if i > start and output.is_copy_marker(line))
    return [line.removeprefix("    ") for line in lines[start + 1:end]]


REHEARSAL = "/etc/dsql-fallback-replicator/rehearsal.yaml"


@pytest.mark.parametrize("config", [SERVICE_CONFIG, REHEARSAL], ids=["service", "rehearsal"])
@pytest.mark.parametrize(("form", "what", "citation"), [
    ("clone", "the cut over day's clone script", "getting started, Create the clone"),
    ("stream", "the CDC stream script", "runbook, CDC stream FAILED"),
    ("teardown", "the AWS part of the teardown", "getting started, Taking the fallback down"),
])
def test_an_admin_shell_form_on_the_host_s_terminal_gives_the_block_that_writes_the_tools_first(
        tmp_path: Path, config: str, form: str, what: str, citation: str) -> None:
    """dfr setup clone, stream and teardown typed in a terminal on the host (benchmark rank 7 (b),
    batch C): before, the clone's block ended in ./dfr-run clone --local, which an empty machine
    (a new admin shell) does not have (exit 127), and stream and teardown printed hundreds of
    lines of bash. Now each says what its script is for and gives the tools-only block whose last
    if runs ./dfr-run FORM (a fresh copy: no --local), a rehearsal's with its names; SHOWN_BLOCK,
    no tools note; the script still goes to a pipe."""
    from .setup_harness import OVER_SSH, host_setup
    from .test_setup_forms import record

    done = host_setup(tmp_path, clone_config(), ["setup", form], config=config, stdout_terminal=True, stdin="terminal",
                      record=record())
    shown = output.plain(done.out)
    # A rehearsal's file names its context, whichever way the program was run (D-C3).
    words = f"dfr setup {form}" if config == SERVICE_CONFIG else f"dfr --config rehearsal setup {form}"
    assert done.code == 0 and flat(shown).startswith(f"{words} prints {what} ("), shown
    assert (f"next: [admin shell] run it on your PC or in CloudShell: the block writes the tools into ~/dfr-setup, "
            f"then gets the script from this host ({citation}):") in flat(shown)
    stem = "" if config == SERVICE_CONFIG else "-rehearsal"
    block = _between_markers(done.out)
    # The stream's and the teardown's call aws dsql: their block asks the AWS CLI first (other34).
    assert block == admin_shell_tools(INSTANCE, "ap-northeast-2", None if config == SERVICE_CONFIG else config,
                                      then=f"./dfr-run {form}{stem}", probe=form in runnable.PROBE_FORMS)
    assert block == admin_shell_setup(INSTANCE, "ap-northeast-2", form, None if config == SERVICE_CONFIG else config)
    assert f"./dfr-run {form}{stem}" in " ".join(block) and "--local" not in "\n".join(block)
    assert shown.splitlines()[-1] == f"More: {words} | less (the script itself)"
    assert max(len(line) for line in shown.splitlines()) <= 76 and printed_problems(shown) == []
    logged = (tmp_path / "activity.log").read_text()
    assert f" · {activity.SHOWN_BLOCK}\n" in logged and "tools" not in logged
    # Over ssh (a pipe, no Session Manager agent: no plain refusal at any length).
    piped = host_setup(tmp_path, clone_config(), ["setup", form], config=config, record=record(), ancestors=OVER_SSH)
    assert piped.code == 0 and piped.out.rstrip("\n").endswith("# dfr-end")


@pytest.mark.parametrize("terminal", [True, False], ids=["terminal", "pipe"])
@pytest.mark.parametrize("which", ["none", "another"])
def test_a_teardown_refused_is_refused_on_the_host_s_terminal_too(tmp_path: Path, terminal: bool, which: str) -> None:
    """The form's script is rendered before the screen: its refusal stands, with its exit code and
    no block (batch C, D9). Without the host part's record the AWS part is refused (D38), and with
    another configuration's record (another Kinesis stream)."""
    from .setup_harness import host_setup
    from .test_setup_forms import record

    teardown = None if which == "none" else record(
        kinesis_stream_arn="arn:aws:kinesis:ap-northeast-2:111122223333:stream/another")
    done = host_setup(tmp_path, clone_config(), ["setup", "teardown"], stdout_terminal=terminal,
                      stdin="terminal" if terminal else "pipe", record=teardown)
    piped = host_setup(tmp_path / "piped", clone_config(), ["setup", "teardown"], record=teardown)
    assert done.code == piped.code == (2 if which == "another" else done.code) != 0 and done.out == ""
    assert done.err == piped.err and "-- copy from here: " not in done.err and "dfr-prepare.sh" not in done.err
    assert "dfr teardown" in done.err
    assert ("the teardown record is of another configuration" in done.err) == (which == "another")
    logged = (tmp_path / "activity.log").read_text()
    assert activity.SHOWN_BLOCK not in logged


def test_dfr_configure_refuses_a_path_a_shell_reads_before_it_asks(tmp_path: Path) -> None:
    """Its last lines are the admin shell's block for the file: refused before the first question."""
    folder = tmp_path / HOSTILE_DIRECTORY
    folder.mkdir()
    target = folder / "rehearsal.yaml"
    stdin, err = Terminal("aurora-mysql\n"), io.StringIO()
    with pytest.raises(ReplicatorError) as caught:
        configure_cmd.run_configure(Terminal(), stdin=stdin, err=err, target=configure_cmd.ConfigTarget(target),
                                    environ={})
    assert caught.value.exit_code == ExitCode.CONFIG_ERROR and "cannot go into the admin shell's" in caught.value.what
    assert stdin.tell() == 0 and err.getvalue() == "" and not target.exists()


# ----------------------------------------------------------------------------- dfr configure's hint


HINT = "a secret name of letters, digits and / _ + = . @ ! - only (no spaces, and no … from a shortened display)"


def test_dfr_configure_s_secret_name_hint_reads_after_expected() -> None:
    prefix = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:"
    assert configure_cmd._secret_arn(prefix + "my secret-AbC123") == HINT
    err = io.StringIO()
    asked = configure_cmd.terminal_ask(Terminal(f"{prefix}my secret-AbC123\n{prefix}my-secret-AbC123\n"), err)
    question = "ARN of the original cluster's admin user secret"
    assert asked(question, None, configure_cmd._secret_arn) == prefix + "my-secret-AbC123"
    # The answer and its Enter are the terminal's: what the prompt prints after the question.
    hint = err.getvalue().split(f"{question}: ")[1].splitlines()
    assert flat(" ".join(hint)) == f"expected {HINT}" and all(len(line) <= 76 for line in hint), hint
