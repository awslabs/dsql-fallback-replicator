# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Who deploy/dfr runs the program as, and what it asks sudo first (batch D, D27 and D28; other14
of the 2026-12-09 CLI benchmark): help and the version as the person, without sudo, in env -i's
clean environment; every other command after ``sudo -n -l`` says yes, with at most one password
asked (``sudo -v``, in a terminal only, dfr logs's before its pipe); a sudo that will not is the
program's ``sudo_refused``, run as the person. Under sh, dash and bash, as test_deploy.py runs
the wrapper."""

from __future__ import annotations

import os
import pty
import subprocess
from pathlib import Path
from typing import Optional

import pytest

from .test_deploy import _CONFIG, _PROGRAM, AS_CALLER, AS_DFR, _installed_copy, _printed, _shells

# A sudo that writes each call to calls.txt (the probe's -n -l, -n -v and -v too) and prints a run
# it would make, as test_deploy's stub does. -n answers as REFUSE says: "no" (always 1), "until -v"
# (1 until sudo -v ran, as a sudo that wants a password), "list" (-n -l always 1, -n -v 0: a sudo
# under timestamp_timeout=0 or listpw=always, which runs the command), anything else 0.
_SUDO = r"""#!/bin/sh
printf '%s\n' "$*" >> "$CALLS"
case "$1" in
  -n) case "$REFUSE" in
        no) exit 1 ;;
        "until -v") [ -e "$CALLS.v" ] || exit 1 ;;
        list) [ "$2" = -v ] || exit 1 ;;
      esac; exit 0 ;;
  -v) : > "$CALLS.v"; exit 0 ;;
esac
printf "sudo"; for word in "$@"; do printf " [%s]" "$word"; done; echo
case " $* " in *" logs --render "*) cat > /dev/null ;; esac
"""


def _sudo(tmp_path: Path) -> Path:
    stub = tmp_path / "sudo"
    stub.write_text(_SUDO)
    stub.chmod(0o755)
    return tmp_path / "calls.txt"


def _run(words: list[str], tmp_path: Path, shell: str, *, refuse: str = "", env: Optional[dict[str, str]] = None,
         terminal: bool = False) -> tuple[subprocess.CompletedProcess, list[str]]:
    calls = _sudo(tmp_path)
    for path in (calls, Path(f"{calls}.v")):
        path.unlink(missing_ok=True)
    copy = _installed_copy(tmp_path)
    environ = {"PATH": f"{tmp_path}:/usr/bin:/bin", "CALLS": str(calls), "REFUSE": refuse, **(env or {})}
    if terminal:
        master, slave = pty.openpty()
        try:
            done = subprocess.run([shell, str(copy), *words], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                  stderr=slave, text=True, timeout=20, env=environ, check=False)
        finally:
            os.close(slave)
            os.close(master)
    else:
        done = subprocess.run([shell, str(copy), *words], capture_output=True, text=True, timeout=20, env=environ,
                              check=False)
    program = str(tmp_path / "opt" / "dsql-fallback-replicator")
    done.stdout = done.stdout.replace(program, _PROGRAM)
    ran = calls.read_text().replace(program, _PROGRAM).splitlines() if calls.exists() else []
    return done, ran


PROBE_DFR = f"-n -l -u dfr {_PROGRAM}"
PROBE_ROOT = f"-n -l {_PROGRAM}"
PROBE_JOURNAL = "-n -l journalctl"


@pytest.mark.parametrize("words", [["-h"], ["--help"], ["help"], ["help", "Access and sudo"], ["--version"],
                                   ["version"], ["status", "--help"], ["start", "-h"], ["teardown", "--help"],
                                   ["config", "set", "-h"], ["logs", "-h"], ["logs", "-f", "--help"],
                                   ["admin", "resync", "--all", "--help"]], ids=" ".join)
def test_help_and_the_version_run_as_the_person_without_sudo(words: list[str], tmp_path: Path) -> None:
    """sudo is never called, not even to ask (a sudo that refuses all is no matter here), and the
    program gets env -i's environment: this shell's DFR_CONFIG, DFR__*, DFR_STATE_DIR and
    DFR_DEBUG do not reach it; PATH is the system's, HOME, LANG, LC_ALL, COLUMNS and NO_COLOR are
    the person's."""
    typed = ["logs", "--help"] if words[0] == "logs" else words
    for shell in _shells():
        done, ran = _run(words, tmp_path, shell, refuse="no", env={
            "DFR_CONFIG": "/tmp/other.yaml", "DFR__TARGET__HOST": "elsewhere", "DFR_STATE_DIR": "/tmp/state",
            "DFR_DEBUG": "1", "HOME": "/home/ssm-user", "LANG": "C.UTF-8", "LC_ALL": "C", "COLUMNS": "100",
            "NO_COLOR": "1"})
        assert done.returncode == 0 and ran == [], (shell, ran, done.stderr)
        assert done.stdout.strip() == _printed([
            "env -i", "PATH=/usr/bin:/bin", "HOME=/home/ssm-user", "LANG=C.UTF-8", "LC_ALL=C", "COLUMNS=100",
            "NO_COLOR=1", *AS_CALLER[2:], *typed]), shell


def test_the_version_with_verbose_runs_as_dfr_after_the_probe(tmp_path: Path) -> None:
    for words in (["--version", "--verbose"], ["-v", "--version"]):
        done, ran = _run(words, tmp_path, _shells()[0])
        assert done.returncode == 0 and done.stdout.strip() == _printed([*AS_DFR, *words])
        assert ran[0] == PROBE_DFR and len(ran) == 2


@pytest.mark.parametrize(("words", "probe", "whom", "passed"), [
    ([], PROBE_DFR, "dfr", []),
    (["status", "--json"], PROBE_DFR, "dfr", ["status", "--json"]),
    (["verify"], PROBE_DFR, "dfr", ["verify"]),
    (["start"], PROBE_ROOT, "root", ["start"]),
    (["config", "set", "target.port=5433"], PROBE_ROOT, "root", ["config", "set", "target.port=5433"]),
    (["logs", "--activity"], PROBE_DFR, "dfr", ["logs", "--activity"]),
    # dfr logs: journalctl's sudo first, as root; the program is given its word only (and
    # --no-color), not journalctl's options.
    (["logs"], PROBE_JOURNAL, "root", ["logs"]),
    (["logs", "-f", "--errors", "--since", "-1h"], PROBE_JOURNAL, "root", ["logs"]),
    (["--no-color", "logs", "-o", "cat"], PROBE_JOURNAL, "root", ["logs", "--no-color"]),
], ids=lambda value: " ".join(value) if isinstance(value, list) else None)
def test_a_sudo_that_will_not_run_it_is_the_program_s_refusal_as_the_person(
        words: list[str], probe: str, whom: str, passed: list[str], tmp_path: Path) -> None:
    """No terminal (Run Command, a pipe): sudo -n -l says no, no password is asked (no sudo -v;
    sudo -n -v, which asks nothing, says no too), and the program runs as the person with
    DFR_SUDO_REFUSED, to say so (sudo_refused)."""
    for shell in _shells():
        done, ran = _run(words, tmp_path, shell, refuse="no")
        assert ran == [probe, "-n -v"], (shell, ran)
        assert done.stdout.strip() == _printed(["env -i", "PATH=/usr/bin:/bin", *AS_CALLER[2:4],
                                                f"DFR_SUDO_REFUSED={whom}", _PROGRAM, _CONFIG, *passed]), shell


def test_a_sudo_that_wants_a_password_without_a_terminal_is_refused_without_asking(tmp_path: Path) -> None:
    done, ran = _run(["status"], tmp_path, _shells()[0], refuse="until -v")
    assert ran == [PROBE_DFR, "-n -v"] and "DFR_SUDO_REFUSED=dfr" in done.stdout


@pytest.mark.parametrize(("words", "probes"), [
    (["status"], [PROBE_DFR, "-v"]),
    (["start"], [PROBE_ROOT, "-v"]),
    # dfr logs: the one password before its pipe; the program's sudo then asks nothing.
    (["logs"], [PROBE_JOURNAL, "-v", PROBE_DFR]),
    (["logs", "-o", "cat"], [PROBE_JOURNAL, "-v"]),
], ids=lambda value: " ".join(value) if isinstance(value, list) and not value[0].startswith("-n") else None)
def test_in_a_terminal_sudo_asks_its_password_once_then_runs_it(words: list[str], probes: list[str],
                                                                 tmp_path: Path) -> None:
    for shell in _shells():
        done, ran = _run(words, tmp_path, shell, refuse="until -v", terminal=True)
        assert done.returncode == 0, (shell, ran)
        assert ran[:len(probes)] == probes and ran.count("-v") == 1, (shell, ran)
        # What runs after the probes is the command's own: no probe, no -v among them.
        assert ran[len(probes):] and not [call for call in ran[len(probes):] if call.startswith(("-n", "-v"))]
        assert "DFR_SUDO_REFUSED" not in done.stdout and "env -i" not in done.stdout, shell


@pytest.mark.parametrize("terminal", [True, False])
def test_a_sudo_whose_list_wants_a_password_each_time_still_runs_it(terminal: bool, tmp_path: Path) -> None:
    """timestamp_timeout=0 (sudo -v caches nothing) or listpw=always (sudo -l asks even under
    NOPASSWD): -n -l says no every time. In a terminal sudo -v takes the password and sudo itself
    judges the command (the review of batch D, D-SAFE-5: a second -n -l refused it); without one,
    sudo -n -v, which asks nothing, says yes for a NOPASSWD rule."""
    done, ran = _run(["status"], tmp_path, _shells()[0], refuse="list", terminal=terminal)
    assert ran[:2] == [PROBE_DFR, "-v" if terminal else "-n -v"] and len(ran) == 3, ran
    assert "DFR_SUDO_REFUSED" not in done.stdout and done.stdout.strip() == _printed([*AS_DFR, "status"])


def test_a_sudo_that_lets_it_run_asks_nothing_more(tmp_path: Path) -> None:
    """The common case (ssm-user's NOPASSWD): one -n -l, then the run, in a terminal or not."""
    for terminal in (False, True):
        done, ran = _run(["status"], tmp_path, _shells()[0], terminal=terminal)
        assert ran[0] == PROBE_DFR and "-v" not in ran and len(ran) == 2
        assert done.stdout.strip() == _printed([*AS_DFR, "status"])
