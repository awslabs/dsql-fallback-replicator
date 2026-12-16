# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""deploy/dfr's ``--config NAME`` (the benchmark review of 2026-12-09, other3; batch D, D10, D11)
and its note on a DFR_CONFIG or DFR__* the shell sets (other2, D14), under sh, dash and bash, with
the stub sudo of test_deploy: the file is /etc/dsql-fallback-replicator/NAME.yaml only, a file of
its own (never a link), the program gets DFR_CONTEXT=NAME, and the commands that drive the
service run as dfr, which refuses them."""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Optional

import pytest

from .test_deploy import _ENV, _PROGRAM, _installed_copy, _printed, _shells, _stub_sudo

ETC = "/etc/dsql-fallback-replicator"
FILE = f"{ETC}/rehearsal.yaml"
AS_DFR = ["sudo", "-u", "dfr", "DFR_WRAPPER=1", *_ENV.split(), "DFR_CONTEXT=rehearsal", _PROGRAM, FILE]
AS_ROOT = ["sudo", "DFR_WRAPPER=1", *_ENV.split(), "DFR_CONTEXT=rehearsal", _PROGRAM, FILE]


def _run(words: list[str], tmp_path: Path, shell: str, *,
         env: Optional[dict[str, str]] = None) -> subprocess.CompletedProcess:
    """The wrapper with its directory of files at ``tmp_path/etc`` (rehearsal.yaml there), its
    program a stub; what the stub sudo printed, with the paths as installed."""
    _stub_sudo(tmp_path)
    copy = _installed_copy(tmp_path)
    etc = tmp_path / "etc"
    etc.mkdir(exist_ok=True)
    (etc / "rehearsal.yaml").write_text("source: {}\n")
    text = copy.read_text()
    assert text.count(f"ETC={ETC}\n") == 1
    copy.write_text(text.replace(f"ETC={ETC}\n", f"ETC={etc}\n"))
    done = subprocess.run([shell, str(copy), *words], capture_output=True, text=True, timeout=10,
                          env={"PATH": f"{tmp_path}:/usr/bin:/bin", **(env or {})})
    done.stdout = done.stdout.replace(str(tmp_path / "opt" / "dsql-fallback-replicator"), _PROGRAM)
    done.stdout = done.stdout.replace(str(etc), ETC)
    done.stderr = done.stderr.replace(str(etc), ETC)
    return done


@pytest.mark.parametrize(("words", "runs"), [
    (["--config", "rehearsal"], AS_DFR),
    (["--config", "rehearsal", "status", "--verbose"], [*AS_DFR, "status", "--verbose"]),
    (["--config=rehearsal", "status"], [*AS_DFR, "status"]),
    (["--config", "rehearsal", "--debug", "check"], [*AS_DFR, "--debug", "check"]),
    (["--config", "rehearsal", "config", "set", "a.b=1"], [*AS_ROOT, "config", "set", "a.b=1"]),
    (["--config", "rehearsal", "config", "set-password"], [*AS_ROOT, "config", "set-password"]),
    (["--config", "rehearsal", "run"], [*AS_DFR, "run"]),
    (["--config", "rehearsal", "logs", "--activity"], [*AS_DFR, "logs", "--activity"]),
    # The commands that drive the service: as dfr, never root (D11); the program refuses them there.
    (["--config", "rehearsal", "start"], [*AS_DFR, "start"]),
    (["--config", "rehearsal", "stop", "--disable"], [*AS_DFR, "stop", "--disable"]),
    (["--config", "rehearsal", "restart"], [*AS_DFR, "restart"]),
    (["--config", "rehearsal", "disable"], [*AS_DFR, "disable"]),
    (["--config", "rehearsal", "service", "start"], [*AS_DFR, "service", "start"]),
    (["--config", "rehearsal", "teardown"], [*AS_DFR, "teardown"]),
    (["--config", "rehearsal", "--debug", "teardown", "--yes"], [*AS_DFR, "--debug", "teardown", "--yes"]),
    # A resync as dfr runs in the foreground: in the background it would take the service's unit.
    (["--config", "rehearsal", "admin", "resync", "--tables", "app.t"],
     [*AS_DFR, "admin", "resync", "--tables", "app.t"]),
    (["--config", "rehearsal", "admin", "dlq"], [*AS_DFR, "admin", "dlq"]),
    (["--config", "rehearsal", "configure"], [*AS_ROOT, "configure"]),
], ids=lambda value: " ".join(value) if isinstance(value, list) and value[:1] != ["sudo"] else None)
def test_config_name_runs_the_command_with_that_file(words: list[str], runs: list[str], tmp_path: Path) -> None:
    for shell in _shells():
        done = _run(words, tmp_path, shell)
        assert done.returncode == 0, (shell, done.stderr)
        assert done.stdout.strip() == _printed(runs), shell
        assert done.stderr == "", shell


_OWN = "  --config NAME takes a file of its own there, never a link\n"
_NAME = "dfr: --config takes a name of letters, digits, _ and -, such as rehearsal\n" \
        f"  (the file {ETC}/NAME.yaml, not config.yaml)\n"


@pytest.mark.parametrize(("words", "says"), [
    (["--config", "../x", "status"], _NAME),
    (["--config", "config", "status"], _NAME),
    (["--config", "-h"], _NAME),
    (["--config", "_x"], _NAME),
    (["--config", "a b"], _NAME),
    (["--config=", "status"], _NAME),
    (["--config"], "dfr: --config needs a name, such as rehearsal\n"),
    (["--config", "x" * 65], "dfr: --config takes a name of 64 characters at most\n"),
    (["--config", "link", "status"], f"dfr: {ETC}/link.yaml is a link or a directory\n{_OWN}"),
    (["--config", "folder", "status"], f"dfr: {ETC}/folder.yaml is a link or a directory\n{_OWN}"),
    (["--config", "missing", "status"],
     f"dfr: {ETC}/missing.yaml is not there\n"
     "  next: write it from the service's configuration (it shows it, then asks):\n"
     "    dfr configure --rehearsal missing\n"),
    # With the command it was, --config NAME first (D-UX-5).
    (["--debug", "--config", "rehearsal", "status"],
     "dfr: --config NAME goes first, before any other word\n  next: put it first:\n"
     "    dfr --config rehearsal --debug status\n"),
    (["--no-color", "--config=rehearsal"],
     "dfr: --config NAME goes first, before any other word\n  next: put it first:\n"
     "    dfr --config rehearsal --no-color\n"),
    (["--config", "rehearsal", "--config", "other"], "dfr: --config NAME goes first, and once\n"),
], ids=lambda value: " ".join(value) if isinstance(value, list) else None)
def test_config_name_refuses_what_is_not_a_rehearsal_s_own_file(words: list[str], says: str, tmp_path: Path) -> None:
    """A name a shell or a path reads (../x, -h), the service's own file, a link to another file:
    refused before sudo runs anything (D10)."""
    etc = tmp_path / "etc"
    etc.mkdir(exist_ok=True)
    (tmp_path / "elsewhere.yaml").write_text("source: {}\n")
    if not (etc / "link.yaml").is_symlink():
        (etc / "link.yaml").symlink_to(tmp_path / "elsewhere.yaml")
    (etc / "folder.yaml").mkdir(exist_ok=True)
    for shell in _shells():
        done = _run(words, tmp_path, shell)
        assert done.returncode == 2, (shell, done.stdout, done.stderr)
        assert done.stdout == "", shell
        assert done.stderr == says, shell
        assert all(len(line) <= 76 for line in done.stderr.splitlines())


def test_config_after_the_command_is_the_program_s_usage_error(tmp_path: Path) -> None:
    """After the command word it is the command's word: the program refuses an option it does not
    know before it does anything, with the service's file and no context."""
    for shell in _shells():
        done = _run(["start", "--config", "rehearsal"], tmp_path, shell)
        assert done.returncode == 0 and "DFR_CONTEXT" not in done.stdout and FILE not in done.stdout, shell
        assert done.stdout.strip().endswith("[start] [--config] [rehearsal]"), shell


_FOR = "  for another file: dfr --config NAME; for a value: dfr config set KEY=VALUE\n"


@pytest.mark.parametrize(("env", "says"), [
    ({"DFR_CONFIG": "/home/ssm-user/mine.yaml"}, "dfr: this shell's DFR_CONFIG is not used: sudo drops it\n" + _FOR),
    ({"DFR_CONFIG": ""}, "dfr: this shell's DFR_CONFIG is not used: sudo drops it\n" + _FOR),
    ({"DFR__TARGET__HOST": "secret-host.example"},
     "dfr: this shell's DFR__* variables are not used: sudo drops them\n" + _FOR),
    ({"DFR_CONFIG": "/srv/x.yaml", "DFR__X": "secret"},
     "dfr: this shell's DFR_CONFIG and DFR__* are not used: sudo drops them\n" + _FOR),
    ({"DFR_CONFIG": f"{ETC}/config.yaml"}, ""),
    ({"DFR_ACTIVITY": "off", "DFRX": "not-said"}, ""),
], ids=["another file", "empty", "a value", "both", "the service's file", "neither"])
def test_a_dropped_variable_is_said_on_stderr_without_its_value(env: dict[str, str], says: str,
                                                                 tmp_path: Path) -> None:
    """sudo drops them (env_reset): one line says so, on stderr, and the command runs as it would
    (D14). It tests whether a name is set; no value reaches either stream."""
    for shell in _shells():
        for words, runs in ((["status"], "status"), (["--config", "rehearsal", "status"], "status")):
            done = _run(words, tmp_path, shell, env=env)
            assert done.returncode == 0, (shell, done.stderr)
            assert done.stderr == says, shell
            assert done.stdout.strip().endswith(f"[{runs}]"), shell
            assert all(len(line) <= 76 for line in done.stderr.splitlines())
            for name, value in env.items():
                if value not in ("", "off", f"{ETC}/config.yaml"):
                    assert value not in done.stdout + done.stderr, (shell, name)
