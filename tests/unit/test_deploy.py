# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Operator artifacts stay consistent with the code (task 14.2; requirements 1-6)."""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
# The e2e kit is not in the public repository; the tests that read it run only where it is.
E2E = ROOT / "bench" / "e2e" / "provision.py"


# --------------------------------------------------------------------------- the environment file


def test_the_wrapper_gives_commands_the_units_environment_file() -> None:
    """A password_env password lives in the service's environment file. systemd reads it for run
    (optional: a host without it starts as before); sudo -u dfr drops the operator's environment,
    so every documented dfr wrapper names the same file in DFR_ENV_FILE and init, status and
    rollback read what run gets. The e2e kit installs deploy/dfr itself (its start and stop run as
    root)."""
    import configparser

    from dsql_fallback_replicator.envfile import DEFAULT_ENV_FILE, ENV_FILE_ENV

    unit = configparser.ConfigParser(strict=True, interpolation=None)
    unit.optionxform = str  # type: ignore[assignment,method-assign]
    unit.read(ROOT / "deploy" / "dsql-fallback-replicator.service", encoding="utf-8")
    assert unit["Service"]["EnvironmentFile"] == f"-{DEFAULT_ENV_FILE}"
    if E2E.is_file():
        provision = E2E.read_text()
        assert 'REPO / "deploy" / "dfr"' in provision and 'install -m 0755 "$B/dfr" /usr/local/bin/dfr' in provision
        assert "sudo -u dfr " not in provision
    # sudo's check (can_sudo -u dfr: sudo -n -l, batch D's D28) runs nothing and names no file.
    wrappers = [line for line in _WRAPPER.read_text().splitlines()
                if "sudo -u dfr " in line.replace("can_sudo -u dfr ", "")]
    assert wrappers
    for line in wrappers:
        assert f" {ENV_FILE_ENV}={DEFAULT_ENV_FILE} " in line and " DFR_STATE_DIR=" in line, line
    # The README, the guides and the runbook run commands through deploy/dfr; any wrapper line
    # left in them must name the file too.
    for name in ("README.md", "docs/getting-started.md", "docs/getting-started.ko.md", "docs/runbook.md"):
        for line in (ROOT / name).read_text().splitlines():
            if "sudo -u dfr " in line:
                assert f" {ENV_FILE_ENV}={DEFAULT_ENV_FILE} " in line and " DFR_STATE_DIR=" in line, (name, line)
    # No example of the file ships with a value in it.
    assert not [p for p in (ROOT / "deploy").iterdir() if p.name.startswith("env")]
    assert not [p for p in (ROOT / "examples").iterdir() if p.name.startswith("env")]


_WRAPPER = ROOT / "deploy" / "dfr"
_PROGRAM = "/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator"
_CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
_ENV = "DFR_STATE_DIR=/var/lib/dsql-fallback-replicator DFR_ENV_FILE=/etc/dsql-fallback-replicator/env"
AS_DFR = ["sudo", "-u", "dfr", "DFR_WRAPPER=1", *_ENV.split(), _PROGRAM, _CONFIG]
AS_ROOT = ["sudo", "DFR_WRAPPER=1", *_ENV.split(), _PROGRAM, _CONFIG]
# Help and the version (batch D, D27): the person's own run, without sudo, in env -i's clean
# environment with no activity line. The stub program prints it: "env -i", then the variables it
# was given (of _SEEN), its path and its words. TERM is passed on too, but not shown: bash as sh
# sets one of its own (dumb) when there is none.
AS_CALLER = ["env -i", "PATH=/usr/bin:/bin", "DFR_WRAPPER=1", "DFR_ACTIVITY=off", _PROGRAM, _CONFIG]
_SEEN = ("PATH", "HOME", "LANG", "LC_ALL", "COLUMNS", "NO_COLOR", "DFR_WRAPPER", "DFR_ACTIVITY", "DFR_CONTEXT",
         "DFR_SUDO_REFUSED", "DFR_DEBUG", "DFR_CONFIG", "DFR_STATE_DIR", "DFR_ENV_FILE", "DFR__TARGET__HOST")
# dfr logs reads run's unit and a background resync's (H21), as root, with a pager that cannot
# write or run anything (S20): journalctl's own lines with --output.
# TZ=UTC: --since and --until read a time as UTC, and journalctl's lines show UTC (qw18 of the
# 2026-12-09 CLI benchmark), as every time dfr prints.
JOURNAL = ["sudo", "TZ=UTC", "SYSTEMD_PAGERSECURE=1", "LESSSECURE=1", "LESSHISTFILE=-", "SYSTEMD_LESS=FRXMK",
           "journalctl",
           "-u", "dsql-fallback-replicator", "-u", "dsql-fallback-replicator-resync"]
# Without --output, a person's view (S15 of the 2026-12-07 output review): journalctl -o json as
# root, each entry a line made by the program as dfr (logs --render), which writes no activity line.
# --all: without it journalctl writes null for a field of 4 KiB or more (a traceback).
ENTRIES = ["sudo", "TZ=UTC", "journalctl", "-u", "dsql-fallback-replicator", "-u", "dsql-fallback-replicator-resync",
           "-o", "json", "--all", "--no-pager"]
RENDER = ["sudo", "-u", "dfr", "DFR_WRAPPER=1", "DFR_ACTIVITY=off", *_ENV.split(), _PROGRAM, _CONFIG, "logs",
          "--render"]


def _view(*words: str) -> tuple[list[str], list[str]]:
    """What the stub sudo prints for the view: the render's line, then journalctl's (on its input)."""
    return RENDER, [*ENTRIES, *words]
SINCE = ["--since", "2026-11-27 10:00:00 UTC"]


# The wrapper asks sudo first (sudo -n -l, and sudo -v in a terminal; batch D, D28): every stub
# says yes to both, running nothing (test_wrapper_sudo has a sudo that says no).
PROBE_YES = 'case "$1" in -n|-v) exit 0 ;; esac\n'


def _stub_sudo(tmp_path: Path) -> None:
    """A sudo that prints what it would run, each word in brackets, and what the program would read
    on standard input for config --file - (and the old config check -)."""
    (tmp_path / "sudo").write_text('#!/bin/sh\n' + PROBE_YES + 'printf "sudo"\n'
                                   'for word in "$@"; do printf " [%s]" "$word"; done\n'
                                   'echo\ncase " $* " in *" check - "*|*" --file - "*) printf "stdin: "; cat ;;\n'
                                   '  *" logs --render "*) cat ;; esac\n')
    (tmp_path / "sudo").chmod(0o755)


def _shells() -> list[str]:
    # /bin/bash: macOS's is 3.2, the oldest bash the wrapper meets.
    found = [shell for shell in (shutil.which("sh"), shutil.which("dash"),
                                 "/bin/bash" if Path("/bin/bash").exists() else shutil.which("bash")) if shell]
    if not found:
        pytest.skip("neither sh, dash nor bash is installed")
    return list(dict.fromkeys(found))


_STUB_PROGRAM = r"""#!/bin/sh
printf 'env -i'
for v in NAMES; do
  eval "x=\${$v+set}"
  if [ -n "$x" ]; then eval "y=\$$v"; printf ' [%s=%s]' "$v" "$y"; fi
done
printf ' [%s]' "$0" "$@"; echo
"""


def _installed_copy(tmp_path: Path, *, program: bool = True) -> Path:
    """The wrapper with its program at a path under ``tmp_path`` (an executable there, or nothing):
    the real one checks /opt/... exists first."""
    stub = tmp_path / "opt" / "dsql-fallback-replicator"
    if program:
        stub.parent.mkdir(exist_ok=True)
        # Run only as the person (the stub sudo runs nothing): what it was given, as AS_CALLER.
        stub.write_text(_STUB_PROGRAM.replace("NAMES", " ".join(_SEEN)))
        stub.chmod(0o755)
    copy = tmp_path / "dfr"
    copy.write_text(_WRAPPER.read_text().replace(f"BIN={_PROGRAM}\n", f"BIN={stub}\n"))
    return copy


def _wrapper(words: list[str], tmp_path: Path, shell: str, *, cwd: Path | None = None,
             program: bool = True) -> subprocess.CompletedProcess:
    _stub_sudo(tmp_path)
    copy = _installed_copy(tmp_path, program=program)
    done = subprocess.run([shell, str(copy), *words], capture_output=True, text=True, timeout=10, cwd=cwd,
                          env={"PATH": f"{tmp_path}:/usr/bin:/bin"})
    done.stdout = done.stdout.replace(str(tmp_path / "opt" / "dsql-fallback-replicator"), _PROGRAM)
    return done


def _printed(argv: list[str]) -> str:
    """What the stub sudo prints for ``argv`` (its first word is sudo), or the stub program for
    the person's own run (``AS_CALLER``: env -i)."""
    assert argv[0] in ("sudo", "env -i")
    return " ".join([argv[0], *(f"[{word}]" for word in argv[1:])])


@pytest.mark.parametrize(("words", "runs"), [
    # dfr alone, and the read-only commands, as dfr.
    ([], AS_DFR),
    (["status", "--verbose"], [*AS_DFR, "status", "--verbose"]),
    (["check"], [*AS_DFR, "check"]),
    (["check", "--json", "--for-start"], [*AS_DFR, "check", "--json", "--for-start"]),
    (["config"], [*AS_DFR, "config"]),
    (["config", "target.host"], [*AS_DFR, "config", "target.host"]),
    (["config", "--verbose"], [*AS_DFR, "config", "--verbose"]),
    (["config", "--json"], [*AS_DFR, "config", "--json"]),
    (["config", "show", "target.host"], [*AS_DFR, "config", "show", "target.host"]),
    (["config", "check"], [*AS_DFR, "config", "check"]),
    (["config", "check", "--json"], [*AS_DFR, "config", "check", "--json"]),
    (["shell", "target", "--write"], [*AS_DFR, "shell", "target", "--write"]),
    (["init"], [*AS_DFR, "init"]),
    (["verify"], [*AS_DFR, "verify"]),
    (["rollback", "--apply", "--reason", "DSQL incident INC-1"],
     [*AS_DFR, "rollback", "--apply", "--reason", "DSQL incident INC-1"]),
    (["rollback", "--dry-run"], [*AS_DFR, "rollback", "--dry-run"]),
    (["configure", "--example"], [*AS_DFR, "configure", "--example"]),
    (["setup", "clone"], [*AS_DFR, "setup", "clone"]),
    (["run", "--check"], [*AS_DFR, "run", "--check"]),
    # The service and root's files, as root (D7, S16).
    (["start"], [*AS_ROOT, "start"]),
    (["start", "--accept-row-count-mismatch"], [*AS_ROOT, "start", "--accept-row-count-mismatch"]),
    (["stop"], [*AS_ROOT, "stop"]),
    (["stop", "--disable"], [*AS_ROOT, "stop", "--disable"]),
    (["restart"], [*AS_ROOT, "restart"]),
    (["disable"], [*AS_ROOT, "disable"]),
    (["service", "start"], [*AS_ROOT, "service", "start"]),
    (["configure"], [*AS_ROOT, "configure"]),
    (["config", "set", "target.host=h"], [*AS_ROOT, "config", "set", "target.host=h"]),
    (["config", "set", "mapping.exclude_tables+=app.t"], [*AS_ROOT, "config", "set", "mapping.exclude_tables+=app.t"]),
    (["config", "set-password", "DFR_TARGET_PASSWORD"], [*AS_ROOT, "config", "set-password", "DFR_TARGET_PASSWORD"]),
    (["config", "add", "mapping.exclude=app.t"], [*AS_ROOT, "config", "add", "mapping.exclude=app.t"]),
    (["config", "remove", "mapping.exclude=app.t"], [*AS_ROOT, "config", "remove", "mapping.exclude=app.t"]),
    (["config", "unset", "target.host"], [*AS_ROOT, "config", "unset", "target.host"]),
    (["password", "set", "DFR_TARGET_PASSWORD"], [*AS_ROOT, "password", "set", "DFR_TARGET_PASSWORD"]),
    (["teardown", "--yes"], [*AS_ROOT, "teardown", "--yes"]),
    (["--help"], [*AS_CALLER, "--help"]),
    (["admin", "--help"], [*AS_CALLER, "admin", "--help"]),
    # dfr help and the version, as the person (D27); --version --verbose reads the parts as dfr.
    (["help"], [*AS_CALLER, "help"]),
    (["help", "Access and sudo"], [*AS_CALLER, "help", "Access and sudo"]),
    (["--version"], [*AS_CALLER, "--version"]),
    (["version"], [*AS_CALLER, "version"]),
    (["--debug", "--version"], [*AS_CALLER, "--debug", "--version"]),
    (["--version", "--verbose"], [*AS_DFR, "--version", "--verbose"]),
    (["-v", "--version"], [*AS_DFR, "-v", "--version"]),
    (["version", "-v"], [*AS_DFR, "version", "-v"]),
    # A resync starts its background unit as root (D46); the resync itself runs as dfr, and every
    # other admin command as dfr.
    (["admin", "resync", "--all"], [*AS_ROOT, "admin", "resync", "--all"]),
    (["admin", "resync", "--tables", "app.orders", "--yes"], [*AS_ROOT, "admin", "resync", "--tables", "app.orders",
                                                               "--yes"]),
    (["admin", "dlq"], [*AS_DFR, "admin", "dlq"]),
    (["admin", "dlq", "list"], [*AS_DFR, "admin", "dlq", "list"]),
    (["admin", "mapping", "refresh"], [*AS_DFR, "admin", "mapping", "refresh"]),
    (["admin"], [*AS_DFR, "admin"]),
    # A command's own help needs neither root nor dfr: the person's (D27).
    (["start", "-h"], [*AS_CALLER, "start", "-h"]),
    (["configure", "--help"], [*AS_CALLER, "configure", "--help"]),
    (["teardown", "--help"], [*AS_CALLER, "teardown", "--help"]),
    (["logs", "--help"], [*AS_CALLER, "logs", "--help"]),
    (["logs", "-f", "-h"], [*AS_CALLER, "logs", "--help"]),
    # The journal, as root.
    (["logs"], _view("-e")),
    (["logs", "-f"], _view("-f")),
    (["logs", *SINCE], _view(*SINCE)),
    (["logs", "--errors"], _view("-p", "err", "-e")),
    (["logs", *SINCE, "--errors"], _view("-p", "err", *SINCE)),
    (["logs", "--errors", *SINCE], _view("-p", "err", *SINCE)),
    (["logs", "-f", "--errors", "-n", "50"], _view("-p", "err", "-f", "-n", "50")),
    (["logs", "-n5", "-p3", "--since=-1h", "--until=now", "--lines=9", "--grep=x", "--priority=4"],
     _view("-n5", "-p3", "--since=-1h", "--until=now", "--lines=9", "--grep=x", "--priority=4")),
    (["logs", "-e", "--no-pager", "-r", "--reverse", "--pager-end", "--follow"],
     _view("-e", "--no-pager", "-r", "--reverse", "--pager-end", "--follow")),
    (["logs", "-S", "-1h", "-U", "now", "-g", "deadlock", "-p", "warning", "--lines", "5"],
     _view("-S", "-1h", "-U", "now", "-g", "deadlock", "-p", "warning", "--lines", "5")),
    (["logs", "-n", "all", "--lines", "+5"], _view("-n", "all", "--lines", "+5")),
    # journalctl's own lines, the raw records among them: --output (-o cat, -o json).
    (["logs", "-n5", "-p3", "--since=-1h", "--until=now", "--lines=9", "--output=cat", "--grep=x", "--priority=4"],
     [*JOURNAL, "-n5", "-p3", "--since=-1h", "--until=now", "--lines=9", "--output=cat", "--grep=x", "--priority=4"]),
    (["logs", "-S", "-1h", "-U", "now", "-o", "json", "-g", "deadlock", "-p", "warning", "--lines", "5"],
     [*JOURNAL, "-S", "-1h", "-U", "now", "-o", "json", "-g", "deadlock", "-p", "warning", "--lines", "5"]),
    (["logs", "--output", "cat"], [*JOURNAL, "--output", "cat"]),
    # journalctl's explanations (--catalog) are in its own lines only: JSON carries no catalog text.
    (["logs", "-e", "-x", "--reverse", "--catalog"], [*JOURNAL, "-e", "-x", "--reverse", "--catalog"]),
    (["logs", "--errors", "-o", "json"], [*JOURNAL, "-p", "err", "-o", "json"]),
    # The activity log, as dfr: the program reads it.
    (["logs", "--activity"], [*AS_DFR, "logs", "--activity"]),
    (["logs", "-n", "5", "--activity", "--output"], [*AS_DFR, "logs", "-n", "5", "--activity", "--output"]),
    (["activity", "--last", "5"], [*AS_DFR, "activity", "--last", "5"]),
    # --debug, --no-color and --set (its value too) before and between the command's words: the
    # same user as without them, and a --set's value is never a command (the benchmark review of
    # 2026-12-09, item 11).
    (["--debug", "start"], [*AS_ROOT, "--debug", "start"]),
    (["--no-color", "--set", "a.b=1", "stop"], [*AS_ROOT, "--no-color", "--set", "a.b=1", "stop"]),
    (["--set=a.b=1", "teardown"], [*AS_ROOT, "--set=a.b=1", "teardown"]),
    (["--set", "start"], [*AS_DFR, "--set", "start"]),
    (["--set", "start", "status"], [*AS_DFR, "--set", "start", "status"]),
    (["--debug", "config", "--no-color", "set", "a.b=1"], [*AS_ROOT, "--debug", "config", "--no-color", "set",
                                                           "a.b=1"]),
    (["config", "--set", "set", "view"], [*AS_DFR, "config", "--set", "set", "view"]),
    (["--debug", "admin", "--set", "x=1", "resync", "--all"], [*AS_ROOT, "--debug", "admin", "--set", "x=1",
                                                                "resync", "--all"]),
    (["admin", "--set", "resync", "dlq"], [*AS_DFR, "admin", "--set", "resync", "dlq"]),
    (["--debug", "start", "--help"], [*AS_CALLER, "--debug", "start", "--help"]),
    (["start", "--no-color", "-h"], [*AS_CALLER, "start", "--no-color", "-h"]),
    (["config", "set", "-h"], [*AS_CALLER, "config", "set", "-h"]),
    (["admin", "resync", "--all", "--help"], [*AS_CALLER, "admin", "resync", "--all", "--help"]),
    (["password", "set", "-h"], [*AS_CALLER, "password", "set", "-h"]),
    (["--debug", "configure", "--example"], [*AS_DFR, "--debug", "configure", "--example"]),
    # dfr logs takes the common options: --debug changes nothing, --no-color prints without color
    # (the render's --no-color; journalctl's own lines with SYSTEMD_COLORS=0). A --set is the
    # program's to refuse, as dfr.
    (["--debug", "logs"], _view("-e")),
    (["logs", "--debug", "-f"], _view("-f")),
    (["--no-color", "logs", "-f"], ([*RENDER, "--no-color"], [*ENTRIES, "-f"])),
    (["logs", "--no-color", "-o", "cat"], ["sudo", "SYSTEMD_COLORS=0", *JOURNAL[1:], "-o", "cat"]),
    (["--debug", "logs", "--activity"], [*AS_DFR, "logs", "--debug", "--activity"]),
    (["logs", "--set", "a.b=1"], [*AS_DFR, "logs", "--set", "a.b=1"]),
    (["--set=a.b=1", "logs", "-f"], [*AS_DFR, "logs", "--set=a.b=1", "-f"]),
    # other31 (batch D's D24): one unit's lines, either view; given twice, the same.
    (["logs", "--resync"], (RENDER, [*ENTRIES[:3], "-u", "dsql-fallback-replicator-resync", *ENTRIES[7:], "-e"])),
    (["logs", "--service", "-f"], (RENDER, [*ENTRIES[:5], *ENTRIES[7:], "-f"])),
    (["logs", "--resync", "--resync", "-o", "cat"],
     [*JOURNAL[:7], "-u", "dsql-fallback-replicator-resync", "-o", "cat"]),
    (["logs", "-o", "cat", "--service"], [*JOURNAL[:9], "-o", "cat"]),
    # The activity log is the program's: it refuses them there.
    (["logs", "--activity", "--resync"], [*AS_DFR, "logs", "--activity", "--resync"]),
    (["logs", "--activity", "--since", "-1h", "--grep", "resync"],
     [*AS_DFR, "logs", "--activity", "--since", "-1h", "--grep", "resync"]),
], ids=lambda value: " ".join(value) if isinstance(value, list) and value[:1] not in (["sudo"], ["env -i"]) else None)
def test_the_dfr_wrapper_runs_each_command_as_its_user(words: list[str], runs: Any, tmp_path: Path) -> None:
    """The commands that write root's files or drive systemd run as root, the rest as dfr, every
    one with DFR_WRAPPER=1 (D7, S16); dfr config shows and checks as dfr (O2 A3); dfr logs reads
    both units' journal as root, dfr logs --activity the activity log as dfr. Under sh, dash and
    bash (macOS /bin/bash 3.2 among them)."""
    for shell in _shells():
        done = _wrapper(words, tmp_path, shell)
        assert done.returncode == 0, (shell, done.stderr)
        expected = "\n".join(_printed(argv) for argv in runs) if isinstance(runs, tuple) else _printed(runs)
        assert done.stdout.strip() == expected, shell


@pytest.mark.parametrize(("words", "runs"), [([], AS_DFR), (["start"], AS_ROOT), (["configure"], AS_ROOT)],
                         ids=["as dfr", "start, as root", "configure, as root"])
def test_no_color_reaches_the_program_through_sudo(words: list[str], runs: list[str], tmp_path: Path) -> None:
    """sudo's env_reset drops NO_COLOR: the wrapper passes a NO_COLOR that is set on by name
    (https://no-color.org: set and not empty), so that NO_COLOR=1 dfr ... prints no color as the
    guides say; unset or empty, nothing is added (the review of 2026-12-08, CL-2)."""
    _stub_sudo(tmp_path)
    copy = _installed_copy(tmp_path)
    for shell in _shells():
        for value, added in (("1", ["NO_COLOR=1"]), ("", []), (None, [])):
            env = {"PATH": f"{tmp_path}:/usr/bin:/bin", **({} if value is None else {"NO_COLOR": value})}
            done = subprocess.run([shell, str(copy), *words], capture_output=True, text=True, timeout=10, env=env,
                                  check=False)
            assert done.returncode == 0, (shell, done.stderr)
            printed = done.stdout.replace(str(tmp_path / "opt" / "dsql-fallback-replicator"), _PROGRAM).strip()
            at = runs.index(_PROGRAM)
            assert printed == _printed([*runs[:at], *added, *runs[at:], *words]), (shell, value)


@pytest.mark.parametrize("words", [
    ["--vacuum-size=1M"], ["--vacuum-size", "1M"], ["--vacuum-time=1d"], ["--vacuum-files=2"], ["--rotate"],
    ["--flush"], ["--sync"], ["--relinquish-var"], ["--setup-keys"], ["--update-catalog"], ["--cursor-file=F"],
    ["--cursor-file", "F"], ["-D", "/tmp"], ["-D/tmp"], ["--directory=/tmp"], ["--file", "x"], ["--file=x"],
    ["-M", "m"], ["--machine=m"], ["--root", "/"], ["--root=/"], ["--image=x"], ["-f", "--rotate"],
    ["--since", "1h", "--flush"], ["-n"], ["--grep"], ["status"],
    # journalctl's -n takes the next word only when it is a count: otherwise that word is an option.
    ["-n", "--rotate"], ["--lines", "--vacuum-size=1M"], ["-n", "-D/tmp"], ["-n", "x"], ["-f", "-n", "--flush"],
], ids=lambda value: " ".join(value))
def test_dfr_logs_passes_only_its_own_options_to_journalctl(words: list[str], tmp_path: Path) -> None:
    """S20, O2 A2: journalctl runs as root, so an option that writes (--vacuum-*, --rotate,
    --flush, --cursor-file) or reads another journal (-D, --file, -M, --root) never reaches it."""
    for shell in _shells():
        done = _wrapper(["logs", *words], tmp_path, shell)
        assert done.returncode == 2, (shell, done.stdout, done.stderr)
        assert done.stdout == "", shell                     # sudo (and journalctl) never ran
        assert done.stderr.startswith("dfr logs: ") and done.stderr.count("\n") == 1, done.stderr
        assert len(done.stderr.rstrip("\n")) <= 76 or done.stderr.startswith(f"dfr logs: {words[-1]} is"), \
            done.stderr
    assert _wrapper(["logs", "--vacuum-size=1M"], tmp_path, _shells()[0]).stderr == \
        "dfr logs: --vacuum-size=1M is not an option of dfr logs (dfr logs --help)\n"


def test_no_color_from_the_environment_reaches_journalctl_s_own_lines(tmp_path: Path) -> None:
    """NO_COLOR=1 dfr logs -o cat prints journalctl's lines without color, as --no-color does:
    sudo drops NO_COLOR, so the wrapper gives journalctl SYSTEMD_COLORS=0."""
    _stub_sudo(tmp_path)
    copy = _installed_copy(tmp_path)
    for shell in _shells():
        done = subprocess.run([shell, str(copy), "logs", "-o", "cat"], capture_output=True, text=True, timeout=10,
                              env={"PATH": f"{tmp_path}:/usr/bin:/bin", "NO_COLOR": "1"}, check=False)
        assert done.returncode == 0, (shell, done.stderr)
        assert done.stdout.strip() == _printed(["sudo", "SYSTEMD_COLORS=0", *JOURNAL[1:], "-o", "cat"]), shell


def test_dfr_logs_takes_the_service_s_lines_or_a_resync_s_not_both(tmp_path: Path) -> None:
    """other31: --service and --resync each leave out the other unit; both together is refused
    before sudo runs."""
    for shell in _shells():
        done = _wrapper(["logs", "--service", "--resync"], tmp_path, shell)
        assert (done.returncode, done.stdout) == (2, ""), (shell, done.stderr)
        assert done.stderr == "dfr logs: --resync and --service: one of them\n"


@pytest.mark.parametrize(("words", "runs"), [([], AS_DFR), (["start"], AS_ROOT)], ids=["as dfr", "start, as root"])
def test_dfr_debug_reaches_the_program_through_sudo(words: list[str], runs: list[str], tmp_path: Path) -> None:
    """other5: DFR_DEBUG=1 dfr ... prints a line per AWS and database call, as --debug does: sudo
    drops it, so the wrapper passes one that is set by name, after NO_COLOR; unset or empty,
    nothing is added."""
    _stub_sudo(tmp_path)
    copy = _installed_copy(tmp_path)
    for shell in _shells():
        for value, added in (("1", ["DFR_DEBUG=1"]), ("", []), (None, [])):
            env = {"PATH": f"{tmp_path}:/usr/bin:/bin", "NO_COLOR": "1",
                   **({} if value is None else {"DFR_DEBUG": value})}
            done = subprocess.run([shell, str(copy), *words], capture_output=True, text=True, timeout=10, env=env,
                                  check=False)
            assert done.returncode == 0, (shell, done.stderr)
            printed = done.stdout.replace(str(tmp_path / "opt" / "dsql-fallback-replicator"), _PROGRAM).strip()
            at = runs.index(_PROGRAM)
            assert printed == _printed([*runs[:at], "NO_COLOR=1", *added, *runs[at:], *words]), (shell, value)


def test_the_journal_runs_with_a_pager_that_cannot_write() -> None:
    """journalctl's own pager (--output), and the view's: the same secure less, as the operator;
    the view reads every field whole (--all) and exits with journalctl's status, which fd 3
    carries out of the pipe, a Ctrl-C included (S15)."""
    # sudo's check before them (can_sudo: sudo -n -l, test_wrapper_sudo) runs nothing.
    lines = [line.strip() for line in _WRAPPER.read_text().splitlines()
             if any(word in line for word in ("journalctl", " less ", "render_journal", "STATUS", "trap"))
             and not line.lstrip().startswith(("#", "can_sudo "))]
    assert lines[0].startswith("render_journal() { sudo -u dfr DFR_WRAPPER=1 DFR_ACTIVITY=off ")
    # U1 and U2: both units, or one of them with --service or --resync (other31).
    assert lines[1:] == ['journal_entries() { trap : INT; sudo TZ=UTC journalctl -u "$U1" ${U2:+-u "$U2"} -o json '
                         '--all --no-pager "$@"; echo $? >&3; }',
                         'exec sudo ${PLAIN:+SYSTEMD_COLORS=0} TZ=UTC SYSTEMD_PAGERSECURE=1 LESSSECURE=1 LESSHISTFILE=- '
                         'SYSTEMD_LESS=FRXMK journalctl -u "$U1" ${U2:+-u "$U2"} "$@"',
                         'trap : INT',
                         'if [ "$PAGE" = no ] || [ ! -t 1 ] || ! command -v less > /dev/null 2>&1; then',
                         'STATUS=$({ journal_entries "$@" | render_journal >&4 3>&-; } 3>&1)',
                         'STATUS=$({ journal_entries "$@" | render_journal 3>&- |',
                         'LESSSECURE=1 LESSHISTFILE=- less -FRXMK ${END:+"$END"} >&4 3>&-; } 3>&1)',
                         'exit "${STATUS:-1}" ;;']


def test_journalctl_reads_and_shows_times_in_utc() -> None:
    """qw18 of the 2026-12-09 CLI benchmark: a --since of a person reads as UTC, as every time dfr
    prints, whatever zone the host is set to: both journalctl lines run with TZ=UTC (sudo keeps
    it: a TZ without a slash or a percent sign passes sudo's check)."""
    lines = [line for line in _WRAPPER.read_text().splitlines()
             if " journalctl " in line and not line.lstrip().startswith(("#", "can_sudo "))]
    assert len(lines) == 2 and all(" TZ=UTC " in line for line in lines), lines
    for line in lines:
        assert line.index(" TZ=UTC ") < line.index(" journalctl ")


def _failing_journalctl(tmp_path: Path) -> None:
    """A sudo whose journalctl fails as for a time it cannot parse (exit 1); the render copies its
    input, as the stub's does."""
    (tmp_path / "sudo").write_text('#!/bin/sh\n' + PROBE_YES + 'case " $* " in\n'
                                   '  *" journalctl "*) echo "Failed to parse timestamp: x" >&2; exit 1 ;;\n'
                                   '  *" logs --render "*) cat; exit 0 ;;\nesac\nexit 0\n')
    (tmp_path / "sudo").chmod(0o755)


def test_the_view_exits_as_journalctl_does(tmp_path: Path) -> None:
    """The view's pipe ends with the render, whose exit is 0: dfr logs still exits 1 when
    journalctl fails, as dfr logs -o cat does (exit codes stay; S15). Under sh, dash and bash."""
    _failing_journalctl(tmp_path)
    copy = _installed_copy(tmp_path)
    for shell in _shells():
        for words in (["--since", "x"], ["--since", "x", "-o", "cat"], ["-f", "--errors"]):
            done = subprocess.run([shell, str(copy), "logs", *words], capture_output=True, text=True, timeout=10,
                                  env={"PATH": f"{tmp_path}:/usr/bin:/bin"})
            assert (done.returncode, done.stderr) == (1, "Failed to parse timestamp: x\n"), (shell, words)
    (tmp_path / "sudo").write_text('#!/bin/sh\n' + PROBE_YES + 'case " $* " in *" logs --render "*) cat ;; esac\n'
                                   'exit 0\n')
    for shell in _shells():
        done = subprocess.run([shell, str(copy), "logs"], capture_output=True, text=True, timeout=10,
                              env={"PATH": f"{tmp_path}:/usr/bin:/bin"})
        assert done.returncode == 0, shell


def _stub_less(tmp_path: Path) -> None:
    """A less that prints its options and LESSSECURE, then its input."""
    (tmp_path / "less").write_text('#!/bin/sh\nprintf "less"\nfor word in "$@"; do printf " [%s]" "$word"; done\n'
                                   'echo " LESSSECURE=$LESSSECURE"\ncat\n')
    (tmp_path / "less").chmod(0o755)


def _in_a_terminal(copy: Path, words: list[str], tmp_path: Path, shell: str) -> tuple[int, list[str]]:
    """The wrapper run with its standard output a terminal: its exit and the lines it printed."""
    import os
    import pty

    leader, follower = pty.openpty()
    child = subprocess.Popen([shell, str(copy), "logs", *words], stdout=follower, stderr=subprocess.DEVNULL,
                             env={"PATH": f"{tmp_path}:/usr/bin:/bin"})
    os.close(follower)
    out = b""
    while True:             # read while it runs: a pty's output is gone once both ends close
        try:
            chunk = os.read(leader, 4096)
        except OSError:     # EIO: the child's end is closed
            break
        if not chunk:
            break
        out += chunk
    os.close(leader)
    code = child.wait(timeout=10)
    return code, out.decode().replace("\r\n", "\n").replace(str(tmp_path / "opt" / "dsql-fallback-replicator"),
                                                             _PROGRAM).splitlines()


@pytest.mark.parametrize(("words", "pager"), [
    ([], "less [-FRXMK] [+G]"), (["--errors"], "less [-FRXMK] [+G]"), (["-n", "50"], "less [-FRXMK]"),
    (["-f"], None), (["--no-pager"], None),
])
def test_in_a_terminal_the_view_is_paged_as_journalctl_pages(words: list[str], pager: str | None,
                                                            tmp_path: Path) -> None:
    """S15: the view goes through the same secure less, at the end without options (journalctl
    -e's +G); -f follows without a pager, and --no-pager prints it."""
    _stub_sudo(tmp_path)
    _stub_less(tmp_path)
    copy = _installed_copy(tmp_path)
    for shell in _shells():
        code, printed = _in_a_terminal(copy, words, tmp_path, shell)
        assert code == 0, shell
        assert printed[-2] == _printed(RENDER), shell
        assert printed[-1].startswith("sudo [TZ=UTC] [journalctl] ") and "[-o] [json] [--all] [--no-pager]" in printed[-1]
        assert printed[0] == (f"{pager} LESSSECURE=1" if pager else _printed(RENDER)), (shell, printed)


def test_in_a_terminal_the_paged_view_exits_as_journalctl_does(tmp_path: Path) -> None:
    """less ends the pipe in a terminal: dfr logs still exits 1 when journalctl fails (S15)."""
    _failing_journalctl(tmp_path)
    _stub_less(tmp_path)
    copy = _installed_copy(tmp_path)
    for shell in _shells():
        code, printed = _in_a_terminal(copy, ["--since", "x"], tmp_path, shell)
        assert (code, printed) == (1, ["less [-FRXMK] LESSSECURE=1"]), shell


@pytest.mark.parametrize("words", [["-f"], ["-f", "--errors"], ["-f", "-o", "cat"]])
def test_ctrl_c_ends_dfr_logs_f_with_journalctl_s_exit(words: list[str], tmp_path: Path) -> None:
    """journalctl -f ends cleanly on Ctrl-C (exit 0), and so did dfr logs -f, which was journalctl
    itself: the view's shell outlives the Ctrl-C to give journalctl's status, where it died of the
    signal (S15). The Ctrl-C reaches the whole group once journalctl has written a line. The
    wrapper starts with Ctrl-C's default even where the tests run in the background (a shell's
    background job ignores SIGINT, and a shell cannot trap a signal ignored on entry)."""
    import os
    import signal

    def own_group_with_ctrl_c() -> None:
        os.setsid()
        signal.signal(signal.SIGINT, signal.SIG_DFL)

    (tmp_path / "journalctl").write_text("#!/bin/sh\ntrap 'exit 0' INT\n"
                                         "while :; do echo '{\"MESSAGE\": \"x\"}'; sleep 0.1; done\n")
    (tmp_path / "sudo").write_text(f'#!/bin/sh\n{PROBE_YES}case " $* " in *" journalctl "*) exec {tmp_path}/journalctl ;;\n'
                                   '  *" logs --render "*) exec cat ;; esac\nexit 0\n')
    for name in ("journalctl", "sudo"):
        (tmp_path / name).chmod(0o755)
    copy = _installed_copy(tmp_path)
    for shell in _shells():
        child = subprocess.Popen([shell, str(copy), "logs", *words], stdout=subprocess.PIPE,
                                 stderr=subprocess.DEVNULL, env={"PATH": f"{tmp_path}:/usr/bin:/bin"},
                                 preexec_fn=own_group_with_ctrl_c)
        try:
            assert child.stdout is not None and child.stdout.readline() == b'{"MESSAGE": "x"}\n', shell
            os.killpg(child.pid, signal.SIGINT)
            child.communicate(timeout=10)
        finally:
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGKILL)
        assert child.returncode == 0, (shell, words)


def test_the_wrapper_drives_systemd_only_through_the_program() -> None:
    """dfr start and stop check first and say what happened: no line of the wrapper runs systemctl
    itself, and the verbs go to the program as root (S8, S9)."""
    lines = [line for line in _WRAPPER.read_text().splitlines() if line and not line.startswith("#")]
    assert not [line for line in lines if "systemctl" in line]
    assert '  start|stop|restart|disable|service|teardown|password) as_root "$@" ;;' in lines


def test_the_guides_are_installed_next_to_the_runbook() -> None:
    """dfr --help names /opt/dsql-fallback-replicator/docs: install.sh and the e2e kit's bundle put
    both getting-started guides there, next to the runbook (the benchmark review of 2026-12-09,
    item 13); a checkout without one removes an older copy."""
    from dsql_fallback_replicator.cli.main import DOCS, root_help

    assert DOCS == "/opt/dsql-fallback-replicator/docs" and DOCS in root_help()
    install = (ROOT / "deploy" / "install.sh").read_text()
    assert "for f in getting-started.md getting-started.ko.md; do" in install
    assert 'if [ -f "docs/$f" ]; then install -m 0644 "docs/$f" "$VENV/docs/"; else rm -f "$VENV/docs/$f"; fi' \
        in install
    for name in ("getting-started.md", "getting-started.ko.md"):
        assert (ROOT / "docs" / name).is_file()
        if E2E.is_file():
            provision = E2E.read_text()
            assert f'REPO / "docs" / "{name}"' in provision and f'"$B/{name}"' in provision


def test_without_the_program_the_wrapper_says_how_to_install_it(tmp_path: Path) -> None:
    for shell in _shells():
        for words in ([], ["status"], ["logs"], ["start"]):
            done = _wrapper(words, tmp_path, shell, program=False)
            assert done.returncode == 2 and done.stdout == "", (shell, words)
            assert done.stderr == (f"dfr: {tmp_path / 'opt' / 'dsql-fallback-replicator'} is missing\n"
                                   "  next: install the replicator from the clone of its repository:\n"
                                   "    sudo sh ~/dfr/deploy/install.sh\n"), done.stderr
    # As installed: the program's path fits the screen (76 columns).
    assert len(f"dfr: {_PROGRAM} is missing") <= 76


@pytest.mark.parametrize(("form", "passed"), [
    (["config", "check", "candidate.yaml", "--json"], ["config", "check", "-", "--label", "{real}", "--json"]),
    (["--debug", "config", "--set", "a=1", "check", "candidate.yaml"],
     ["--debug", "config", "--set", "a=1", "check", "-", "--label", "{real}"]),
    (["config", "--file", "candidate.yaml", "--json"], ["config", "--file", "-", "--label", "{real}", "--json"]),
    (["config", "--json", "--file=candidate.yaml"], ["config", "--json", "--file", "-", "--label", "{real}"]),
    (["config", "--verbose", "--file", "candidate.yaml"], ["config", "--verbose", "--file", "-", "--label", "{real}"]),
])
def test_dfr_config_file_passes_the_file_on_standard_input(form: list[str], passed: list[str], tmp_path: Path) -> None:
    """D33, S18: the candidate is the operator's file, opened by the operator's shell; the program,
    as dfr, reads it from standard input and names it by its absolute path. The old form and the
    new one."""
    candidate = tmp_path / "work" / "candidate.yaml"
    candidate.parent.mkdir()
    candidate.write_text("source:\n  cluster_id: x\n")
    real = str(candidate.resolve())
    for shell in _shells():
        done = _wrapper(form, tmp_path, shell, cwd=candidate.parent)
        assert done.returncode == 0, done.stderr
        first, stdin = done.stdout.split("\n", 1)
        assert first == _printed([*AS_DFR, *(word.format(real=real) for word in passed)]), first
        assert stdin == "stdin: source:\n  cluster_id: x\n"


@pytest.mark.parametrize("prefix", [["config", "check"], ["config", "--file"]])
def test_dfr_config_file_refuses_what_it_cannot_read(prefix: list[str], tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    for shell in _shells():
        # - and options are passed on as they are.
        done = _wrapper([*prefix, "-"], tmp_path, shell)
        assert done.stdout.splitlines()[0] == _printed([*AS_DFR, *prefix, "-"])
        missing = _wrapper([*prefix, "nothing.yaml"], tmp_path, shell, cwd=work)
        assert missing.returncode == 2 and missing.stdout == ""
        assert missing.stderr == "dfr: cannot read nothing.yaml\n"
        # A directory opens as standard input on some systems: it is refused as unreadable too.
        directory = _wrapper([*prefix, "."], tmp_path, shell, cwd=work)
        assert directory.returncode == 2 and directory.stdout == ""
        assert directory.stderr == "dfr: cannot read .\n"


def test_every_command_the_wrapper_runs_as_root_is_one_the_parser_knows() -> None:
    """as_root's words are the program's commands or their old names, and the parser takes them
    (§2.1–§2.4)."""
    from dsql_fallback_replicator.cli.main import parse_args

    for words in (["start"], ["stop", "--disable"], ["restart"], ["disable"], ["service", "start"], ["configure"],
                  ["config", "set", "a.b=1"], ["config", "set-password", "X"], ["config", "add", "a.b=1"],
                  ["config", "remove", "a.b=1"], ["config", "unset", "a.b"], ["password", "set", "X"], ["teardown"],
                  ["admin", "resync", "--all"], ["config", "check", "-", "--label", "/tmp/c.yaml"],
                  ["config", "--file", "-", "--label", "/tmp/c.yaml"], ["config", "show"], ["logs", "--activity"]):
        parse_args([_CONFIG, *words])


def _env_file_blocks() -> list[list[str]]:
    from dsql_fallback_replicator.envfile import DEFAULT_ENV_FILE

    blocks = re.findall(r"```bash\n(.*?)```", RUNBOOK, re.S)
    return [block.splitlines() for block in blocks if f"sudoedit {DEFAULT_ENV_FILE}" in block
            or f"sudo tee {DEFAULT_ENV_FILE}" in block]


def test_every_way_to_write_the_environment_file_creates_it_root_dfr_0640_first() -> None:
    """sudo tee or sudoedit alone would create it root:root 0644, readable by every user: each block
    that writes it starts with the install line."""
    from dsql_fallback_replicator.envfile import DEFAULT_ENV_FILE

    blocks = _env_file_blocks()
    assert len(blocks) == 1, blocks          # the editor way (re-test batch 5, D-15)
    for lines in blocks:
        assert lines[0] == f"sudo install -m 0640 -o root -g dfr /dev/null {DEFAULT_ENV_FILE}", lines


# --------------------------------------------------------------------------- runbook


RUNBOOK = (ROOT / "docs" / "runbook.md").read_text()


def test_the_documents_need_no_pending_entry() -> None:
    """Step 5 changed the documents (§8.8): nothing they show waits for its replacement any more,
    and every status reason is named by its new code."""
    from . import documented_commands

    assert documented_commands.DOCS_PENDING == {}
    assert documented_commands.RENAMED_REASONS == {}


def test_runbook_covers_every_status_reason() -> None:
    from dsql_fallback_replicator.cli.status_cmd import ACTIONS

    missing = [code for code in ACTIONS if f"`{code}`" not in RUNBOOK]
    assert not missing, f"runbook has no section for: {missing}"
    assert "`dry_run_overdue`" in RUNBOOK


def test_runbook_commands_parse(monkeypatch: Any, capsys: Any) -> None:
    """Each documented command parses and passes the handler's option checks (an option outside
    its mode is refused before the configuration is read). None writes under /etc, asks for a
    password, drives systemd or waits for a typed word: those functions are stubs here."""
    from .documented_commands import commands, problem, stub_handlers

    stub_handlers(monkeypatch)
    _stub_new_commands(monkeypatch)
    found = commands(RUNBOOK)
    assert len(found) > 30
    assert not [command for command in found if "--drill" in command]
    problems = [f"{command}: {why}" for command in found for why in [problem(command)] if why]
    assert problems == []
    capsys.readouterr()     # configure --example printed the example


def _stub_new_commands(monkeypatch: Any) -> None:
    """The functions this build adds that would act (dfr, check, start, stop) reach the stub too,
    whichever STUBBED list documented_commands has."""
    from dsql_fallback_replicator.cli import check_cmd, next_cmd, service_cmd, start_cmd

    from .documented_commands import _reached

    for module, name in ((next_cmd, "run_next"), (check_cmd, "run_full_check"), (start_cmd, "run_start"),
                         (service_cmd, "run_stop")):
        monkeypatch.setattr(module, name, _reached)


def test_the_documented_commands_check_finds_what_does_not_run(monkeypatch: Any, capsys: Any) -> None:
    from .documented_commands import commands, problem, stub_handlers

    stub_handlers(monkeypatch)
    _stub_new_commands(monkeypatch)
    text = ("```bash\ndfr admin dlq replay \\\n  --all --yes\ndfr stastus\n```\n"
            "Then `dfr rollback --apply` and `dfr start`, or `dfr logs --vacuum-size=1M`; `dfr config show`, "
            "`dfr rollback --drill`.")
    found = commands(text)
    assert found == ["dfr admin dlq replay --all --yes", "dfr stastus", "dfr rollback --apply", "dfr start",
                     "dfr logs --vacuum-size=1M", "dfr config show", "dfr rollback --drill"]
    problems = [problem(command) for command in found]
    assert problems[:4] == [None, "the CLI rejects it", "the CLI refuses its options: rollback --apply needs --reason",
                            None]
    assert problems[4] is not None and problems[5] is None
    # Gone with no alias (S44): refused.
    assert problems[6] is not None
    capsys.readouterr()


def _runbook_section(heading: str, text: str = RUNBOOK) -> str:
    """The text under ``heading`` (a whole heading line) up to the next heading of its level or
    above."""
    level = len(heading) - len(heading.lstrip("#"))
    start = text.index(f"\n{heading}\n") + 1
    following = re.compile(rf"^#{{1,{level}}} ", re.M)
    found = following.search(text, start + len(heading))
    return text[start:found.start() if found else len(text)]


def _persons_commands(text: str) -> list[tuple[str, bool]]:
    """Every ``dfr`` command of ``text`` (as ``documented_commands.commands`` finds them), and
    whether it is a script's: the commands of a code block whose prose just before it names a
    script carry their flags on purpose (`` `dfr rollback --apply --reason …` `` for a script)."""
    from .documented_commands import commands

    found: list[tuple[str, bool]] = []
    for match in re.finditer(r"^( *)```(\w*)\n(.*?)^\1```", text, re.S | re.M):
        before = [line for line in text[:match.start()].splitlines() if line.strip()][-2:]
        script = any("script" in line for line in before)
        found += [(command, script) for command in commands(f"```\n{match.group(3)}```\n")]
    prose = re.sub(r"^( *)```\w*\n.*?^\1```", "", text, flags=re.S | re.M)
    found += [(command, False) for command in commands(prose)]
    return found


def test_runbook_commands_are_for_a_person_to_type() -> None:
    """§3.9 on the runbook (S4, S7, S39, S40): no old name, no ``dfr run --check`` without
    ``--json``, no read-only shell given SQL that writes, and no confirmation (``--yes``,
    ``rollback --apply``) except in a block the runbook gives to scripts. No section names an old
    name since re-test batch 11 (the old names are one sentence; test_aliases checks their
    notices)."""
    from .documented_commands import words_of
    from .runnable_checks import command_problems

    found = _persons_commands(RUNBOOK)
    assert len(found) > 30
    kinds = ("with-yes", "old-names", "run-check", "shell-write")
    problems = [f"{command}: {why}" for command, script in found
                for kind, why in command_problems([w for w in words_of(command) if not re.fullmatch(r"\[[^]]*\]", w)],
                                                  confirmed=script)
                if kind in kinds]
    assert problems == []
    scripts = [command for command, script in found if script and ("--yes" in command or "--apply" in command)]
    # --yes: --apply asks in a terminal (rank 9 of the 2026-12-09 CLI benchmark), a script asks nothing.
    assert scripts == ['dfr rollback --apply --yes --reason "DSQL incident <ticket>"']


def test_runbook_explains_read_only_and_write_commands() -> None:
    """The section the user's principle asks for: the principle, the classes, the words asked,
    ``--yes`` for scripts, the previewed exit code, and what the read-only shell guards. Since the
    2026-12-18 redesign a cancel says what it got (``cancelled: nothing changed (got …, not
    <word>)``) and offers the command again, the no-terminal preview's line 1 says why it is one,
    and the writes that ask nothing (verify, a later start, the rollback dry run, a shell's
    --write) are a row of their own, with no word in the word table."""
    from dsql_fallback_replicator.cli import prompt, surface
    from dsql_fallback_replicator.cli.output import NO_TERMINAL, RUN_AGAIN, cancelled_line

    section = " ".join(_runbook_section("## Read-only and write commands").split())
    for text in ("changes nothing", "activity log", "| read-only |", "| write: shows, then asks |",
                 "| write: asks nothing |", "| machine |",
                 cancelled_line(prompt.GOT_EMPTY, "<word>"), f"next: [host] {RUN_AGAIN}:", NO_TERMINAL,
                 "scripts give `--yes`", "not a security boundary", "never carries `--yes`",
                 "`dfr rollback --dry-run`, `dfr verify` and a later `dfr start` ask nothing"):
        assert text in section, text
    # verify asks nothing (G08): it is in the row that asks nothing, and no word is listed for it.
    asks = section.split("| write: shows, then asks |", 1)[1].split("|", 1)[0]
    nothing = section.split("| write: asks nothing |", 1)[1].split("|", 1)[0]
    assert "`verify`" not in asks and "`verify`" in nothing and "`shell --write`" in nothing
    assert "| `dfr verify`" not in section and "Type yes to" not in section
    assert [leaf.word for leaf in surface.LEAVES if leaf.path == ("verify",)] == [None]
    # Every write previews with exit 2: S5's 0 for teardown and the older admin previews is gone
    # (the benchmark review of 2026-12-09, rank 10), and the runbook's list of them with it.
    assert [leaf.path for leaf in surface.LEAVES if leaf.cls == "write" and leaf.previewed_exit != 2] == []


def test_runbook_shells_are_read_only_sessions_not_a_boundary() -> None:
    """S22, S23: the SQL shells are psql or mysql with read-only session settings, a guard against
    mistakes and not a security boundary; DSQL's terminal is not guarded; the old 'always
    read-write' is gone. Since the 2026-12-18 redesign (G12) the shell asks nothing: --write
    prints one line before the client starts, the one shell_cmd prints, in a terminal or without
    one."""
    from dsql_fallback_replicator.cli import shell_cmd

    section = " ".join(_runbook_section("## SQL shells").split())
    write_line = "read-write on DSQL" + shell_cmd.dsql_write_line(shell_cmd.NOT_FROZEN)
    for text in ("default_transaction_read_only=on", "--init-command=SET SESSION TRANSACTION READ ONLY",
                 "`BEGIN READ ONLY` … `ROLLBACK`", "In a terminal nothing guards it", "not a security boundary",
                 "dfr shell dsql --write -c", f"`{write_line}`", "A read prints nothing of dfr's own", "`-X`"):
        assert text in section, text
    assert write_line == "read-write on DSQL, the application's database: writes replicate"
    assert "Type yes to" not in section and "each asks" not in section
    assert "always read-write" not in RUNBOOK


def test_runbook_rehearses_the_rollback_with_its_dry_run() -> None:
    """(l) is the dry run (S44, S45): its command, its audit record, its line 1 as the dry run
    prints it (G10-02, G10-01), the reminder and its key; every link to (l) resolves; the old word
    is gone. The writes look is the record's and --json's, not the screen's (G10-03)."""
    section = _runbook_section("### (l) Rollback dry run")
    for text in ("dfr rollback --dry-run", "`dry_run`", "dry run: a rollback would go ahead (every table matches DSQL)",
                 "dry run: a rollback now would be refused (6 of 7 tables not proven equal)",
                 "next: [host] only on a rollback day, once the application stops writing:",
                 "`dry_run_overdue`", "`rollback.dry_run_reminder_days`", "\"on_apply\": \"fail\""):
        assert text in section, text
    assert "dry run recorded" not in RUNBOOK and "More:" not in section
    assert not [line for line in RUNBOOK.splitlines() if "drill" in line.lower()]


def _anchor(title: str) -> str:
    import unicodedata

    text = re.sub(r"[^\w\- ]", "", unicodedata.normalize("NFC", title.strip().lower()))
    return text.replace(" ", "-")


def test_every_runbook_link_to_its_own_section_resolves() -> None:
    headings = {_anchor(line.lstrip("#")) for line in RUNBOOK.splitlines() if re.match(r"#{1,6} ", line)}
    links = re.findall(r"\]\(#([^)\s]+)\)", RUNBOOK)
    assert "l-rollback-dry-run" in links and "read-only-and-write-commands" in links
    assert [anchor for anchor in links if anchor not in headings] == []


def test_runbook_upgrade_writes_the_admin_shell_tools_again() -> None:
    """S35: between the preparation day and the cut over, an upgrade writes dfr-fetch and dfr-run
    again; the upgrade starts with dfr start (init joins it)."""
    section = " ".join(_runbook_section("### (j) Upgrading the replicator").split())
    for text in ("write the admin shell's tools again", "DFR_TOOLS_ONLY=yes bash dfr-prepare.sh", "dfr start",
                 "dfr check", "release notes"):
        assert text in section, text


def _quoted_blocks(text: str = RUNBOOK) -> list[list[str]]:
    """The lines of each quoted output block (a fence with no language), its indent taken off. The
    fences pair from the top, so a block's closing fence is never read as the next one's opening."""
    return [[line[len(match.group(1)):] for line in match.group(3).splitlines()]
            for match in re.finditer(r"^( *)```(\w*)\n(.*?)^\1```", text, re.S | re.M) if not match.group(2)]


def _answered(line: str) -> bool:
    """A question as ``report.question_lines`` prints it (within 76 columns, ending in ``: ``) with
    the word typed after it: the terminal shows the answer on the question's line."""
    found = re.fullmatch(r"(Type \S+ .*?: )(\S+)", line)
    return bool(found) and len(found.group(1).rstrip()) <= 76


def test_runbook_screens_fit_76_columns() -> None:
    """S27: a quoted screen (a block that starts with ``$ ``) keeps every line within 76 columns,
    unless the line is one word or a question with the word typed after it; the block's own
    indent (a list item's) does not count, as the tool prints the screen at column 0. Prose and
    code wrap at 120 like the guides, a table row is one line."""
    screens = [lines for lines in _quoted_blocks() if lines and lines[0].startswith("$ ")]
    assert len(screens) >= 10 and ["$ dfr rollback --dry-run"] in [lines[:1] for lines in screens]
    long = [line for lines in screens for line in lines
            if len(line) > 76 and len(line.split()) > 1 and not _answered(line)]
    assert long == []
    assert _answered("Type rollback to freeze replication and hand the target to the application: rollback")
    assert not _answered("Type rollback to freeze replication and hand the target to the application now, "
                         "really: rollback")
    # A quoted --debug line (calltrace) is one line per call, as the tool prints it: never wrapped.
    # A table row is one line, a list item's indented one too ((m)'s deletes, re-test D-08).
    assert [line for line in RUNBOOK.splitlines()
            if len(line) > 120 and not line.lstrip().startswith(("|", "debug: "))] == []


def test_runbook_teardown_screens_are_the_tools() -> None:
    """(m) quotes the host part's question and its end as ``dfr teardown`` prints them (the
    screens ``test_teardown.py`` pins, G11-02 and G11-03): the preview with the word typed, then
    the end, ``done: the host part is taken down`` and the one next: to the AWS part, with the one
    blank line before it. The end's lines are teardown_cmd's own: its state line's reason and
    ``AWS_PART_NOTE`` under next:, so the runbook follows the tool, not the other way round. The
    host part's older end (``host part done: …``, its More: line and its citation) is gone."""
    import inspect

    from dsql_fallback_replicator.cli import teardown_cmd
    from dsql_fallback_replicator.cli.output import next_block, state_line
    from dsql_fallback_replicator.runnable import HOST_CONFIG, run_command

    from .test_teardown import DONE, NO_CLONE_DONE, PREVIEW

    blocks = _quoted_blocks()
    preview = PREVIEW.splitlines()
    preview[-1] += "teardown"                        # the word typed at the question
    assert preview in blocks
    # What teardown_cmd prints at the host part's end (its _end: the state line, then next_block).
    source = inspect.getsource(teardown_cmd)
    assert '"done", "the host part is taken down"' in source
    first = state_line("done", "the host part is taken down", record=False)
    steps = next_block(teardown_cmd.AWS_PART_NOTE, run_command("teardown", HOST_CONFIG))
    printed = [first, "", *steps]
    assert printed == [
        "done: the host part is taken down",
        "",
        "next: [admin shell] delete the AWS resources:",
        "    cd ~/dfr-setup && ./dfr-run teardown"]
    assert printed == DONE.splitlines()              # the screen test_teardown pins, run through the tool
    assert printed in blocks
    # Before the clone the same end, its line 1 with the note, which (m) names in its prose.
    no_clone = NO_CLONE_DONE.splitlines()
    assert no_clone[1:] == printed[1:] and f"`{no_clone[0]}`" in _runbook_section("### (m) Taking the fallback down")
    assert not [line for line in RUNBOOK.splitlines() if line.strip().startswith(("host part done:", "More:"))]
    assert "take the AWS part down; it shows what it deletes" not in RUNBOOK


def test_the_unit_says_to_change_it_with_systemctl_edit() -> None:
    """qw17 of the 2026-12-09 CLI benchmark: install.sh replaces the unit at every upgrade, so an
    edit of the file is lost; a drop-in (systemctl edit) survives it. The header says so, and to
    keep the restart settings the exit codes rely on."""
    unit = (ROOT / "deploy" / "dsql-fallback-replicator.service").read_text()
    header = unit.split("\n[Unit]\n", 1)[0]
    assert "#     sudo systemctl edit dsql-fallback-replicator\n" in header
    assert "install.sh replaces this file at every upgrade" in " ".join(header.replace("#", " ").split())
    assert "Keep Restart= and RestartPreventExitStatus= as they are" in " ".join(header.replace("#", " ").split())
    runbook = " ".join((ROOT / "docs" / "runbook.md").read_text().split())
    step = runbook.split("4. The systemd unit (", 1)[1].split(" 5. Notices:", 1)[0]
    assert "change a setting with a drop-in, which survives it: `sudo systemctl edit dsql-fallback-replicator`" \
        in step
    assert "Keep `Restart=` and `RestartPreventExitStatus=` as they are" in step
