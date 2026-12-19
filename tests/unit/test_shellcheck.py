# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""ShellCheck (0.11, default severity) finds nothing in the repository's shell scripts (deploy/,
dev/, tools/container/) nor in any script the admin shell gets from the host: setup (the
preparation), setup clone, setup stream and setup teardown for each engine and platform, the
service's configuration and a rehearsal's, and the dfr-fetch and dfr-run the preparation script
writes (F7). What is meant as it is says so on the line before (the one there,
``# shellcheck disable=SC2254`` above wait_until's ``case $raw in``: its ``wanted`` is a pattern);
the rest is fixed. One ShellCheck run for all of them; each script is a test of its own, so that
a finding names the script. Skipped without shellcheck (on PATH, or beside the running Python).

Every re-run line the four forms print names the same script for the same configuration (F7):
this configuration's on the replicator host, the service's off it, where the admin shell's
dfr-fetch gets the service's (``setup_cmd._host_config_path``)."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path, PurePosixPath
from typing import Optional

import pytest

from dsql_fallback_replicator.cli import setup_access, setup_cmd, setup_forms
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.runnable import run_command

from .setup_harness import INSTANCE, SERVICE_CONFIG, bash_or_skip, clone_config
from .test_setup_forms import record
from .test_setup_scripts import RDS_HOST

ROOT = Path(__file__).resolve().parents[2]
REHEARSAL = "/etc/dsql-fallback-replicator/rehearsal.yaml"
ROLE = "dfr-host"
HOST_GROUPS = ["sg-0aaa1111bbbb2222c", "sg-0bbb"]

# The repository's scripts, when they are shell scripts (their first line names sh or bash).
STATIC = ("deploy/install.sh", "deploy/dfr", "dev/with-test-db", "tools/container/install-test.sh",
          "tools/container/systemctl")

CONFIGS: dict[str, Callable[[], ReplicatorConfig]] = {
    "aurora-mysql": lambda: clone_config(),
    "aurora-postgresql": lambda: clone_config("aurora-postgresql"),
    "rds-mysql": lambda: clone_config(platform="rds", host=RDS_HOST),
    "rds-postgresql": lambda: clone_config("aurora-postgresql", platform="rds", host=RDS_HOST),
}
LABELS = {"service": SERVICE_CONFIG, "rehearsal": REHEARSAL}


def _renders() -> dict[str, Callable[[], str]]:
    """Every generated script, by a name that says which: form, engine and platform, label."""
    renders: dict[str, Callable[[], str]] = {}
    for config, make in CONFIGS.items():
        for which, label in LABELS.items():
            def add(name: str, render: Callable[[ReplicatorConfig, str], str],
                    make: Callable[[], ReplicatorConfig] = make, label: str = label) -> None:
                renders[f"{name}-{config}-{which}.sh"] = lambda: render(make(), label)
            add("prepare", lambda cfg, label: setup_cmd.render_cli(cfg, label, ROLE, instance_id=INSTANCE))
            add("prepare-off-host", lambda cfg, label: setup_cmd.render_cli(cfg, label, ROLE))
            add("clone", lambda cfg, label: setup_cmd.render_clone(cfg, label, role=ROLE, instance_id=INSTANCE,
                                                                   host_groups=HOST_GROUPS))
            add("clone-placeholders", setup_cmd.render_clone)
            add("stream", lambda cfg, label: setup_forms.render_stream(cfg, label, role=ROLE, instance_id=INSTANCE))
            add("teardown", lambda cfg, label: setup_forms.render_teardown(cfg, label, record=record()))
            add("teardown-delete-clone",
                lambda cfg, label: setup_forms.render_teardown(cfg, label, record=record(delete_clone=True)))
            # A canary the host part did not drop adds lines of its own (R2-1).
            add("teardown-canary-left",
                lambda cfg, label: setup_forms.render_teardown(cfg, label, record=record(canary="unchecked")))
            # A database that exists now (batch F): the preparation without the clone's steps, and the
            # access script on and off the host, with a recorded rule, with IAM and with two secrets.
            existing = lambda make=make, **target: _existing(make(), **target)  # noqa: E731
            add("prepare-existing", lambda cfg, label: setup_cmd.render_cli(cfg, label, ROLE, instance_id=INSTANCE),
                existing)
            add("access", _access, existing)
            add("access-placeholders", setup_access.render_access, existing)
            add("access-recorded", lambda cfg, label: _access(cfg, label, recorded=True), existing)
            add("access-iam", _access,
                lambda existing=existing: existing(credentials={"iam_auth": True, "username": "dfr_run"}))
            add("access-two-secrets", _access, lambda existing=existing: existing(admin_credentials={
                "secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-admin-QwE456"}))
    return renders


def _existing(cfg: ReplicatorConfig, **target: object) -> ReplicatorConfig:
    """``cfg`` as a database that exists now: no clone_of, target.existing its endpoint's identifier."""
    document = cfg.model_dump(mode="json", exclude_none=True)
    document["target"].pop("clone_of", None)
    document["target"].update(existing=document["target"]["host"].split(".", 1)[0], **target)
    document["baseline"] = {"mode": "snapshot"}
    return ReplicatorConfig.model_validate(document)


def _access(cfg: ReplicatorConfig, label: str, *, recorded: bool = False) -> str:
    from dsql_fallback_replicator.config.model import AccessRecord

    record = (AccessRecord(database=cfg.target.existing or "", reached=False, ingress_rule="sgr-0123456789abcdef0",
                           ingress_group="sg-0ddd4444eeee5555f", source_group=HOST_GROUPS[0],
                           port=cfg.target.effective_port) if recorded else None)
    return setup_access.render_access(cfg, label, role=ROLE, instance_id=INSTANCE, host_groups=HOST_GROUPS,
                                      record=record)


RENDERS = _renders()
# The admin shell's tools, as a preparation script writes them (DFR_TOOLS_ONLY=yes): the script
# that writes them, and the files it writes into ~/dfr-setup.
TOOLS = {
    "service": (lambda: setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, ROLE, instance_id=INSTANCE),
                ("dfr-fetch", "dfr-run")),
    "rehearsal": (lambda: setup_cmd.render_cli(clone_config(), REHEARSAL, ROLE, instance_id=INSTANCE),
                  ("dfr-fetch-rehearsal",)),
    "off-host": (lambda: setup_cmd.render_cli(clone_config(), SERVICE_CONFIG), ("dfr-fetch",)),
}
TOOL_NAMES = [f"tools-{which}/{name}" for which, (_, names) in TOOLS.items() for name in names]


def _shellcheck() -> Optional[str]:
    found = shutil.which("shellcheck")
    if found:
        return found
    beside = Path(sys.executable).parent / "shellcheck"
    return str(beside) if beside.is_file() and os.access(beside, os.X_OK) else None


def _is_shell(path: Path) -> bool:
    first = path.read_text(encoding="utf-8").split("\n", 1)[0]
    return first.startswith("#!") and re.search(r"\b(ba)?sh\b", first) is not None


@pytest.fixture(scope="module")
def findings(tmp_path_factory: pytest.TempPathFactory) -> dict[str, list[str]]:
    """Each script's findings, ``LINE:COLUMN: LEVEL: MESSAGE [SCnnnn]``, from one ShellCheck run."""
    shellcheck = _shellcheck()
    if shellcheck is None:
        pytest.skip("shellcheck is not installed")
    out = tmp_path_factory.mktemp("scripts")
    files: dict[str, Path] = {name: ROOT / name for name in STATIC if _is_shell(ROOT / name)}
    for name, render in RENDERS.items():
        files[name] = out / name
        files[name].write_text(render(), encoding="utf-8")
    bash = bash_or_skip()
    for which, (render, names) in TOOLS.items():
        home = out / f"home-{which}"
        home.mkdir()
        (home / "dfr-prepare.sh").write_text(render(), encoding="utf-8")
        done = subprocess.run([bash, "dfr-prepare.sh"], cwd=home, capture_output=True, text=True, timeout=60,
                              env={**os.environ, "HOME": str(home), "DFR_TOOLS_ONLY": "yes"})
        assert done.returncode == 0, done.stderr
        for name in names:
            files[f"tools-{which}/{name}"] = home / "dfr-setup" / name
    by_path = {str(path): name for name, path in files.items()}
    done = subprocess.run([shellcheck, "--format=json1", *by_path], capture_output=True, text=True, timeout=300)
    assert done.returncode in (0, 1), done.stderr                      # 1: findings, which the tests name
    found: dict[str, list[str]] = {name: [] for name in files}
    for comment in json.loads(done.stdout)["comments"]:
        found[by_path[comment["file"]]].append(f"{comment['line']}:{comment['column']}: {comment['level']}: "
                                               f"{comment['message']} [SC{comment['code']}]")
    return found


@pytest.mark.parametrize("name", [*STATIC, *RENDERS, *TOOL_NAMES])
def test_shellcheck_finds_nothing(name: str, findings: dict[str, list[str]]) -> None:
    if name in STATIC and name not in findings:
        pytest.skip(f"{name} is not a shell script")
    assert findings[name] == []


def test_the_repository_s_scripts_are_shell_scripts() -> None:
    """The list above stays the one ShellCheck reads: each of them is a shell script."""
    assert [name for name in STATIC if not _is_shell(ROOT / name)] == []


# --------------------------------------------------------------------------- the printed ~ and wrap


def test_a_printed_command_keeps_its_tilde_and_its_continuation(tmp_path: Path) -> None:
    """``~/dfr-setup`` is escaped, not quoted (SC2088): printed as typed, never this shell's HOME;
    ``cmd``'s continuation, a space and a backslash, is double-quoted now (SC1003), the same text."""
    bash = bash_or_skip()
    assert setup_cmd._bash_word("~/dfr-setup") == "\\~/dfr-setup"
    long = run_command("clone", REHEARSAL, env=["HOST_GROUPS=sg-0aaa1111bbbb2222c sg-0bbb2222cccc3333d"])
    script = "\n".join([*setup_cmd._helper_lines(ask=False), setup_cmd._cmd(run_command("clone")),
                        setup_cmd._cmd(long)]) + "\n"
    (tmp_path / "s.sh").write_text(script)
    done = subprocess.run([bash, "s.sh"], cwd=tmp_path, capture_output=True, text=True, timeout=30,
                          env={**os.environ, "HOME": "/nowhere"})
    assert done.returncode == 0, done.stderr
    lines = done.stdout.splitlines()
    assert lines[0] == "    cd ~/dfr-setup && ./dfr-run clone"
    assert len(lines) > 2 and lines[1].endswith(" \\") and all(len(line) <= 76 for line in lines), lines
    joined = " ".join(line.strip().removesuffix(" \\").strip() for line in lines[1:])
    assert joined == long.text and "/nowhere" not in done.stdout


# --------------------------------------------------------------------------- re-run lines, F7

# prepare since the 2026-12-07 hands-on test; setup, its old name, still found: no script may print it.
_RUN = re.compile(r"\./dfr-run (prepare|setup|clone|stream|teardown)((?:-[\w.]+)*)")
_FETCHER = re.compile(r"\bput (dfr-fetch[\w.-]*) <<")


def _four(label: str, on_host: bool) -> dict[str, str]:
    cfg = clone_config()
    instance, role = (INSTANCE, ROLE) if on_host else (None, None)
    return {
        "prepare": setup_cmd.render_cli(cfg, label, role, instance_id=instance),
        "clone": setup_cmd.render_clone(cfg, label, role=role, instance_id=instance,
                                        host_groups=HOST_GROUPS if on_host else None),
        "stream": setup_forms.render_stream(cfg, label, role=role, instance_id=instance),
        "teardown": setup_forms.render_teardown(cfg, label, record=record(instance_id=instance)),
    }


@pytest.mark.parametrize(("label", "on_host", "stem"), [
    (SERVICE_CONFIG, True, ""),                             # the service's, on the host
    (REHEARSAL, True, "-rehearsal"),                       # a rehearsal's, on the host
    ("rehearsal.yaml", False, ""),                         # off the host: the admin shell's dfr-fetch is the service's
    (REHEARSAL, False, ""),
], ids=["service", "rehearsal-on-the-host", "label-off-the-host", "rehearsal-path-off-the-host"])
def test_every_re_run_line_names_the_configuration_s_one_script(label: str, on_host: bool, stem: str) -> None:
    """The stream and teardown scripts named the label's own stem (``./dfr-run stream-rehearsal``)
    where setup and setup clone named the service's (``./dfr-run clone``): off the host, there is
    no dfr-fetch-rehearsal to get it. Now each form's lines go through the same rule, the clone's
    header example too, and the fetcher setup writes is the same configuration's."""
    scripts = _four(label, on_host)
    # The teardown script is printed only on the host, from its own record: its configuration's.
    own = "" if label == SERVICE_CONFIG else "-" + PurePosixPath(label).stem
    for form, script in scripts.items():
        names = _RUN.findall(script)
        assert names, form
        assert {suffix for _, suffix in names} == {own if form == "teardown" else stem}, (form, names)
        if form == "prepare":
            assert _FETCHER.findall(script) == [f"dfr-fetch{stem}"]
            assert {name for name, _ in names} == {"clone"}         # the next script it names
        else:
            assert {name for name, _ in names} == {form}, (form, names)
    header = scripts["clone"].split("\nset -euo pipefail\n", 1)[0]
    assert f"(HOST_GROUPS=sg-x ./dfr-run clone{stem});" in header


def test_a_rehearsal_s_teardown_names_its_own_script_without_the_host_s_id() -> None:
    """The host part names ``./dfr-run teardown-rehearsal`` (teardown_cmd._end: its ``next_block``
    with ``run_command("teardown", ...)`` under ``AWS_PART_NOTE``); the script it fetches must
    name the same one, even when IMDS gave no instance id (review of F7)."""
    script = setup_forms.render_teardown(clone_config(), REHEARSAL, record=record(instance_id=None))
    names = _RUN.findall(script)
    assert names and {suffix for _, suffix in names} == {"-rehearsal"}, names
