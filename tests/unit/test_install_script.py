# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""deploy/install.sh, run under sh (and dash where it exists) with stubbed host commands. The
hands-on test found that a dnf failure on an optional SQL client stopped the whole install under
set -eu, that a crash-looping service (activating, auto-restart) passed the systemctl is-active
guard, that a failure did not say where it stopped, that a re-run during the preparation
pointed to the upgrade runbook, and that two builds of one version could not be told apart. The
PATH holds only the stubs and the few real tools the script needs, so a psql or mysql of the
machine running the tests does not change the outcome."""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Optional

import pytest

from dsql_fallback_replicator.cli.output import copy_marker

ROOT = Path(__file__).resolve().parents[2]
TOOLS = ("dirname", "install", "chmod", "mkdir", "sed", "cat", "date", "mktemp", "rm", "tr")
SHELLS = [name for name in ("sh", "dash") if shutil.which(name)]
BUILD = "dsql-fallback-replicator 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)"
OLDER = "dsql-fallback-replicator 0.0.9 (build 1111aaaa2222, 2026-11-01)"
WHEEL = "dsql_fallback_replicator-0.1.0-py3-none-any.whl"
# Where a build's meta/schema.py is: in the wheel, in the source, and installed in the venv.
SCHEMA_MEMBER = "dsql_fallback_replicator/meta/schema.py"
SCHEMA_SOURCE = "src/" + SCHEMA_MEMBER
SCHEMA_INSTALLED = "opt/dsql-fallback-replicator/lib/python3.11/site-packages/" + SCHEMA_MEMBER
REAL_SCHEMA = (ROOT / SCHEMA_SOURCE).read_text()

if not SHELLS or any(shutil.which(tool) is None for tool in TOOLS):
    pytest.skip("sh or a basic tool is not installed", allow_module_level=True)


# The stubs are written once for the module and read what to do from the test's files (named by
# the environment): a new executable's first run is slow on some systems (macOS checks it).
# The venv's python answers the version module's text from $T/installed-build (none: a build
# from before the version module), and pip's install of the replicator puts $T/new-build there.
STUBS = {
    # show reads the unit's state from $T/state-<unit> (the last word): a unit without one is
    # inactive, as systemctl shows a unit that does not exist (the resync's, between resyncs).
    "systemctl": 'case "$1" in show) for u; do :; done; cat "$T/state-$u" 2> /dev/null || echo inactive;; '
                 'is-enabled) cat "$T/enabled"; grep -qx enabled "$T/enabled";; esac',
    "id": "exit 1",
    "useradd": "",
    # -I: install.sh reads a wheel's meta/schema.py as a zip member, with a real python.
    "python3.11": 'if [ "$1" = -I ]; then exec "$REAL_PYTHON" "$@"; fi\n'
                  'mkdir -p "$VENV/bin"\nln -sf "$STUBS/pip" "$VENV/bin/pip"\n'
                  'ln -sf "$STUBS/replicator" "$VENV/bin/dsql-fallback-replicator"\n'
                  'ln -sf "$STUBS/python" "$VENV/bin/python"',
    # pip's install of the replicator puts the build's meta/schema.py ($T/new-schema) in the venv.
    "pip": 'echo "Collecting boto3 (pip on stdout)"\necho "WARNING: Running pip as the root user" >&2\n'
           '[ ! -f "$T/pip-fails" ] || exit 1\n'
           'case "$*" in *--force-reinstall*) if [ -f "$T/new-build" ]; then cp "$T/new-build" "$T/installed-build"; '
           'else rm -f "$T/installed-build"; fi\n'
           f'  s="$DFR_INSTALL_ROOT/{SCHEMA_INSTALLED}"; if [ -f "$T/new-schema" ]; then mkdir -p "$(dirname "$s")" '
           '&& cp "$T/new-schema" "$s"; else rm -f "$s"; fi;; esac',
    "python": '[ "$1 $2" = "-I -c" ] || exit 9\n[ -f "$T/installed-build" ] || exit 1\ncat "$T/installed-build"',
    "replicator": "echo dsql-fallback-replicator 0.1.0",
    "client": 'echo "$(basename "$0") 99"',
}
# dnf installs a package by linking its command into the test's clients directory; $T/missing
# lists the packages the release lacks, $T/empty those that install without the command, and
# $T/dnf-fails makes every install fail.
DNF = """pkg=""; for a in "$@"; do pkg=$a; done
if [ -f "$T/dnf-fails" ]; then echo "Error: cannot download repomd.xml" >&2; exit 1; fi
if grep -qx "$pkg" "$T/missing"; then echo "No match for argument: $pkg" >&2; exit 1; fi
if grep -qx "$pkg" "$T/empty"; then exit 0; fi
case "$pkg" in postgresql1[67]) cmd=psql;; mariadb1011) cmd=mariadb;; *) exit 1;; esac
ln -sf "$STUBS/client" "$T/clients/$cmd"
"""


@pytest.fixture(scope="module")
def stubs(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("stubs")
    for part in ("bin", "dnf", "tools", "git", "sha"):
        (base / part).mkdir()

    def write(path: Path, name: str, body: str) -> None:
        path.write_text(f'#!/bin/sh\necho "{name} $*" >> "$T/calls"\n{body}\n')
        path.chmod(0o755)

    for name, body in STUBS.items():
        write(base / "bin" / name, name, body)
    write(base / "dnf" / "dnf", "dnf", DNF)
    for tool in (*TOOLS, "sh", "grep", "ln", "basename", "cp", "sort", "mv"):
        found = shutil.which(tool)
        assert found is not None
        (base / "tools" / tool).symlink_to(found)
    git = shutil.which("git")
    if git is not None:
        (base / "git" / "git").symlink_to(git)        # on PATH only for a host with_git
    sha = shutil.which("sha256sum")
    if sha is not None:
        (base / "sha" / "sha256sum").symlink_to(sha)  # on PATH but for a host without with_sha256sum
    return base


class Host:
    def __init__(self, tmp_path: Path, shell: str, stubs: Path, bundle: str = "bundle") -> None:
        self.shell = shutil.which(shell) or shell
        self.stubs = stubs
        self.umask = ""
        self.env: dict[str, str] = {}
        self.bundle = tmp_path / bundle
        for name in ("deploy/install.sh", "deploy/dfr", "deploy/dsql-fallback-replicator.service", "docs/runbook.md"):
            (self.bundle / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(ROOT / name, self.bundle / name)
        (self.bundle / "requirements.lock.txt").write_text("boto3==1.0 --hash=sha256:00\n")
        (self.bundle / "dist").mkdir()
        self.t = tmp_path / "t"
        (self.t / "clients").mkdir(parents=True)
        self.calls = self.t / "calls"
        self.calls.write_text("")
        (self.t / "missing").write_text("")
        (self.t / "empty").write_text("")
        self.root = tmp_path / "root"
        self.with_dnf = True
        self.with_git = False
        self.with_sha256sum = True
        self.service("inactive")
        self.build(BUILD)
        self.schema(REAL_SCHEMA)

    @property
    def clients(self) -> Path:
        return self.t / "clients"

    @property
    def activity(self) -> Path:
        return self.root / "var/log/dsql-fallback-replicator/activity.log"

    def service(self, state: str, enabled: str = "disabled") -> None:
        self.unit("dsql-fallback-replicator.service", state)
        (self.t / "enabled").write_text(f"{enabled}\n")

    def unit(self, name: str, state: str) -> None:
        """What systemctl show says of the unit's ActiveState."""
        (self.t / f"state-{name}").write_text(f"{state}\n" if state else "")

    def build(self, text: Optional[str]) -> None:
        """The build the next install brings: None is one without the version module (aa4bdda)."""
        new = self.t / "new-build"
        if text is None:
            new.unlink(missing_ok=True)
        else:
            new.write_text(text + "\n")

    def schema(self, text: Optional[str]) -> None:
        """The meta/schema.py the next install brings: in the wheel (a zip) or the source, and in
        the venv once pip installed it. None: a wheel python cannot read (no zip), or a source
        without the file."""
        new = self.t / "new-schema"
        wheel = self.bundle / "dist" / WHEEL
        source = self.bundle / SCHEMA_SOURCE
        if text is None:
            new.unlink(missing_ok=True)
            source.unlink(missing_ok=True)
            if wheel.parent.is_dir():
                wheel.write_text("wheel")
            return
        new.write_text(text)
        if wheel.parent.is_dir():
            with zipfile.ZipFile(wheel, "w") as archive:
                archive.writestr("dsql_fallback_replicator/__init__.py", "")
                archive.writestr(SCHEMA_MEMBER, text)
        else:
            source.parent.mkdir(parents=True, exist_ok=True)
            source.write_text(text)

    def installed_schema(self, text: Optional[str]) -> None:
        """The meta/schema.py of the build installed now (None: none, as an install gone wrong)."""
        path = self.root / SCHEMA_INSTALLED
        if text is None:
            path.unlink(missing_ok=True)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)

    def source(self) -> None:
        """A checkout of the repository instead of a bundle: no wheel, the source to build."""
        text = (self.t / "new-schema").read_text() if (self.t / "new-schema").exists() else None
        shutil.rmtree(self.bundle / "dist")
        for name in ("pyproject.toml", "requirements.build.txt"):
            shutil.copy(ROOT / name, self.bundle / name)
        self.schema(text)

    def dnf(self, missing: str = "", failing: bool = False, empty: str = "") -> None:
        (self.t / "missing").write_text("".join(f"{package}\n" for package in missing.split()))
        (self.t / "empty").write_text("".join(f"{package}\n" for package in empty.split()))
        if failing:
            (self.t / "dnf-fails").write_text("")

    def run(self, *args: str) -> subprocess.CompletedProcess[str]:
        umask = f"umask {self.umask} && " if self.umask else ""
        return self.run_line(f'{umask}exec "$0" "$@"', self.shell, str(self.bundle / "deploy" / "install.sh"), *args)

    def run_line(self, line: str, *args: str) -> subprocess.CompletedProcess[str]:
        """A command line run by the shell on the stubbed host, as an operator pastes it."""
        path = [self.clients, self.stubs / "bin", *([self.stubs / "dnf"] if self.with_dnf else []),
                *([self.stubs / "git"] if self.with_git else []),
                *([self.stubs / "sha"] if self.with_sha256sum else []), self.stubs / "tools"]
        env = {"PATH": os.pathsep.join(map(str, path)), "DFR_INSTALL_ROOT": str(self.root), "HOME": str(self.root),
               "T": str(self.t), "STUBS": str(self.stubs / "bin"), "REAL_PYTHON": sys.executable,
               "VENV": str(self.root / "opt/dsql-fallback-replicator"), **self.env}
        return subprocess.run([self.shell, "-c", line, *args], capture_output=True, text=True, env=env, timeout=30)

    def log(self, name: str) -> list[str]:
        return [line for line in self.calls.read_text().splitlines() if line.startswith(name + " ")]

    def owners(self) -> list[str]:
        """What install.sh chowns on a host (noted under DFR_INSTALL_ROOT, where the tests are not root)."""
        noted = self.root / "owners"
        return noted.read_text().splitlines() if noted.exists() else []


@pytest.fixture(params=SHELLS)
def host(tmp_path: Path, stubs: Path, request: pytest.FixtureRequest) -> Host:
    return Host(tmp_path, request.param, stubs)


def words(text: str) -> str:
    """Wrapped prose as one line."""
    return " ".join(text.split())


def verdict(stdout: str) -> str:
    """The verdict on, as one line: the step lines (installing …) left out."""
    return words("\n".join(line for line in stdout.splitlines() if not line.startswith("installing ")))


def command_after(lines: list[str], index: int) -> tuple[list[str], str]:
    """The command printed from lines[index] on: its lines (up to the one without " \\") and the
    command as one line."""
    block = []
    for line in lines[index:]:
        block.append(line)
        if not line.endswith(" \\"):
            break
    return block, " ".join(line.strip().removesuffix(" \\").strip() for line in block)


def _again_after_the_stop(lines: list[str]) -> tuple[list[str], str]:
    """The command to run install.sh again, printed under ``then: run this again:`` after dfr stop
    (which asks, so it ends its own block): its lines and the command as one line."""
    start = lines.index("then: run this again:", lines.index("    dfr stop")) + 1
    return command_after(lines, start + lines[start].lstrip().startswith("-- copy from here:"))


def assert_layout(text: str, *, long_words: tuple[str, ...] = ()) -> None:
    """Every line within 76 columns (S27), prose and commands at indent 4 (6 when continued) alike,
    except a single word longer than that (a long path), which stays whole."""
    for line in text.splitlines():
        if any(word in line for word in long_words) and len(line.split()) <= 2:
            continue
        assert len(line) <= 76, line


def test_psql_is_installed_by_default_and_the_newest_first(host: Host) -> None:
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert host.log("dnf") == ["dnf install -y -q postgresql17"]
    assert done.stderr == ""


def test_a_clean_install_prints_one_line_per_step_the_verdict_and_next(host: Host) -> None:
    """pip's and dnf's own output stays off the screen unless they fail."""
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        "installing the replicator and its dependencies (pip)",       # INST-1: pip's steps print nothing
        "installing psql (dnf)",
        f"installed: {BUILD}",
        "",                                 # one blank line before next: (F7 of the review of 2026-12-08)
        "next: write the configuration (getting started, Write the configuration):",
        "    dfr configure"]
    assert done.stderr == ""
    assert "Collecting" not in done.stdout and "WARNING" not in done.stderr
    assert host.log("pip")


def test_postgresql16_where_the_release_has_no_postgresql17(host: Host) -> None:
    host.dnf(missing="postgresql17")
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert host.log("dnf") == ["dnf install -y -q postgresql17", "dnf install -y -q postgresql16"]
    assert done.stderr == ""                # INST-2: dnf's line for the package it fell back from is not shown


def test_a_client_dnf_cannot_install_is_a_warning_and_the_install_goes_on(host: Host) -> None:
    """The regression: under set -eu a failed dnf for psql stopped the install before pip. One
    warning per client, its command, then dnf's own lines; no summary line repeating it (the
    2026-12-07 output review, finding INST-2)."""
    host.dnf(failing=True)
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert f"installed: {BUILD}" in done.stdout
    assert host.log("pip")                                                 # the replicator is installed
    assert words(done.stderr).startswith("warning: psql is not installed (dfr shell needs it): dnf could not "
                                         "install postgresql17 or postgresql16; to install it later, on this host:")
    # The command alone on its line, every package in turn: an older release has no postgresql17.
    lines = done.stderr.splitlines()
    command = lines.index("    sudo dnf install -y postgresql17 || sudo dnf install -y postgresql16")
    assert lines[command + 1:] == ["  dnf (postgresql17): Error: cannot download repomd.xml",
                                   "  dnf (postgresql16): Error: cannot download repomd.xml"]
    assert "SQL clients" not in done.stderr and "stopped at" not in done.stderr
    assert_layout(done.stdout + done.stderr)


def test_a_package_without_the_command_is_a_warning_not_a_client(host: Host) -> None:
    """dnf succeeding is not enough: the summary and dfr shell need the command itself."""
    host.dnf(empty="mariadb1011")
    done = host.run("--with-mysql-client")
    assert done.returncode == 0, done.stderr
    assert "warning: dnf installed mariadb1011, but this host still has no mysql command" in words(done.stderr)
    assert words(done.stderr).endswith("dfr shell needs it") and "SQL clients" not in done.stderr


def test_a_host_without_dnf_warns_and_installs(host: Host) -> None:
    host.with_dnf = False
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert "warning: psql is not installed and this host has no dnf" in done.stderr
    assert f"installed: {BUILD}" in done.stdout


def test_the_mysql_client_on_request_and_no_client_on_request(host: Host) -> None:
    done = host.run("--with-mysql-client")
    assert done.returncode == 0, done.stderr
    assert host.log("dnf") == ["dnf install -y -q postgresql17", "dnf install -y -q mariadb1011"]
    assert "installing mysql (dnf)" in done.stdout.splitlines() and done.stderr == ""
    host.calls.write_text("")
    for name in ("psql", "mariadb"):
        (host.clients / name).unlink()
    done = host.run("--no-sql-clients")
    assert done.returncode == 0, done.stderr
    assert host.log("dnf") == [] and done.stderr == ""           # none asked for: none missing


def test_options_it_does_not_take_are_refused(host: Host) -> None:
    for args in (["--with-mysql"], ["--with-mysql-client", "--no-sql-clients"]):
        done = host.run(*args)
        assert done.returncode == 1 and done.stderr.startswith("install.sh: "), done.stderr
        assert "stopped at" not in done.stderr and not host.log("pip")
    assert words(host.run("--allow-older").stderr) == (
        "install.sh: unknown option --allow-older (it takes --with-mysql-client, --no-sql-clients or "
        "--allow-older-schema)")


@pytest.mark.parametrize("state", ["active", "activating", "deactivating", "reloading", ""])
def test_only_a_stopped_service_is_upgraded(host: Host, state: str) -> None:
    """activating is a start or a restart after a crash (Restart=on-failure): systemd could start
    run against a half-installed package."""
    host.service(state)
    done = host.run("--with-mysql-client")
    assert done.returncode == 1, done.stderr
    assert not host.log("pip") and not host.log("dnf")
    if state:
        assert f"install.sh: the service is {state}: stop it first (it asks): dfr stop then: run this again:" \
            in words(done.stderr)
        lines = done.stderr.splitlines()
        block, again = _again_after_the_stop(lines)
        assert again == f"sudo sh {host.bundle}/deploy/install.sh --with-mysql-client"
        # dfr stop asks, so it is the last line of its block (here the only one): the command to
        # run this again is a block of its own under then:, between copy markers from 2 lines on.
        stop = lines.index("    dfr stop")
        assert lines[stop - 1].endswith("(it asks):") and lines[stop + 1] == "then: run this again:"
        start = stop + 2 + (len(block) > 1)
        assert lines[start:] == ([*block, copy_marker(None, indent=2)] if len(block) > 1 else block)
        assert len(block) == 1 or lines[start - 1] == copy_marker(len(block), indent=2)
        assert_layout(done.stderr, long_words=(str(host.bundle),))
    else:
        assert "systemctl cannot tell whether dsql-fallback-replicator.service runs" in words(done.stderr)


@pytest.mark.parametrize("state", ["inactive", "failed"])
def test_a_stopped_or_failed_service_is_upgraded(host: Host, state: str) -> None:
    host.service(state)
    assert host.run().returncode == 0


@pytest.mark.parametrize("state", ["active", "activating", "deactivating"])
def test_install_refuses_while_a_resync_runs(host: Host, state: str) -> None:
    """A resync in the background (its transient unit) runs the installed files as the service
    does: refused like a running service, before anything is copied. No stop is offered: a resync
    stopped part way leaves its tables half-reloaded until it runs again (BROKEN,
    resync_unfinished); the command offered only reads."""
    host.unit("dsql-fallback-replicator-resync", state)
    done = host.run("--with-mysql-client")
    assert done.returncode == 1, done.stderr
    assert not host.log("pip") and not host.log("dnf") and done.stdout == ""
    assert not (host.root / "usr/local/bin/dfr").exists()
    assert host.log("systemctl") == ["systemctl show --property=ActiveState --value dsql-fallback-replicator.service",
                                     "systemctl show --property=ActiveState --value dsql-fallback-replicator-resync"]
    assert words(done.stderr).startswith(
        f"install.sh: a resync is {state} (dsql-fallback-replicator-resync): let it end first (a resync stopped "
        "part way leaves its tables half-reloaded until it runs again); see it with:")
    lines = done.stderr.splitlines()
    status = lines.index("    dfr status")
    assert lines[status + 1] == "then: run this again:"
    block, again = command_after(lines, status + 2 + lines[status + 2].lstrip().startswith("-- copy from here:"))
    assert again == f"sudo sh {host.bundle}/deploy/install.sh --with-mysql-client"
    assert "stop" not in " ".join(line for line in lines if line.startswith("    "))
    assert "stopped at" not in done.stderr
    assert_layout(done.stderr, long_words=(str(host.bundle),))


@pytest.mark.parametrize("state", ["inactive", "failed"])
def test_a_resync_that_ended_does_not_stop_the_install(host: Host, state: str) -> None:
    host.unit("dsql-fallback-replicator-resync", state)
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert f"installed: {BUILD}" in done.stdout


def test_a_running_service_is_named_before_a_resync(host: Host) -> None:
    """Both running: the service's refusal (dfr stop) comes first; the resync's on the next run."""
    host.service("active")
    host.unit("dsql-fallback-replicator-resync", "active")
    done = host.run()
    assert done.returncode == 1 and "install.sh: the service is active: stop it first" in words(done.stderr)
    assert "resync" not in done.stderr


def test_a_failure_names_the_step_it_stopped_at(host: Host) -> None:
    """Why, then the house next: line with the step's remedy and the command (the 2026-12-07 output
    review, finding INST-3)."""
    (host.t / "pip-fails").write_text("")
    done = host.run()
    assert done.returncode != 0
    assert ("install.sh stopped at the dependencies: pip could not install requirements.lock.txt (its output is "
            "above); nothing was started next: give the host access to PyPI (or set PIP_INDEX_URL to a mirror), "
            "then run it again:") in words(done.stderr)
    lines = done.stderr.splitlines()
    remedy = next(i for i, line in enumerate(lines) if line.startswith("next: "))
    assert lines[remedy - 1] == "" and lines[remedy - 2].endswith("; nothing was started")     # F7
    start = next(i for i, line in enumerate(lines) if line.startswith("    sudo sh"))
    block, again = command_after(lines, start)
    assert again == f"sudo sh {host.bundle}/deploy/install.sh"
    # Between copy markers from 2 lines on (the bundle's long path wraps it).
    assert lines[start:] == ([*block, copy_marker(None, indent=2)] if len(block) > 1 else block)
    assert len(block) == 1 or lines[start - 1] == copy_marker(len(block), indent=2)
    # pip's own output, shown because it failed
    assert "Collecting boto3 (pip on stdout)" in done.stderr and "WARNING: Running pip" in done.stderr
    assert not host.log("dnf")                         # the clients come after the replicator


def test_the_state_directory_is_created_before_the_first_start(host: Host) -> None:
    """dfr's home: without it psql and mysql under sudo -u dfr had no home until systemd created
    the StateDirectory= at the first start."""
    assert host.run().returncode == 0
    state = host.root / "var/lib/dsql-fallback-replicator"
    assert state.is_dir() and stat.S_IMODE(state.stat().st_mode) == 0o755
    assert f"chown dfr:dfr {state}" in host.owners()
    state.chmod(0o700)                                  # one that exists is left as it is
    assert host.run().returncode == 0
    assert stat.S_IMODE(state.stat().st_mode) == 0o700


def test_the_configuration_drop_in_directory_is_roots_and_readable_by_dfr(host: Host) -> None:
    """config.d: dfr config set writes there as root (the clone's script through it); run reads it
    as dfr."""
    assert host.run().returncode == 0
    drop_ins = host.root / "etc/dsql-fallback-replicator/config.d"
    assert drop_ins.is_dir() and stat.S_IMODE(drop_ins.stat().st_mode) == 0o750
    assert f"chown root:dfr {drop_ins}" in host.owners()
    logs = host.root / "var/log/dsql-fallback-replicator"
    assert stat.S_IMODE(logs.stat().st_mode) == 0o750 and f"chown dfr:dfr {logs}" in host.owners()
    (drop_ins / "50-clone.yaml").write_text("target: {}\n")
    drop_ins.chmod(0o755)                               # an upgrade puts the mode back, and keeps the files
    host.service("inactive", enabled="enabled")
    assert host.run().returncode == 0
    assert stat.S_IMODE(drop_ins.stat().st_mode) == 0o750 and (drop_ins / "50-clone.yaml").exists()


NEXT_CONFIGURE = ["next: write the configuration (getting started, Write the configuration):",
                  "    dfr configure"]
# After an upgrade of a service started before: the build's _dfr_meta schema is the one before
# (the stubs' default: both builds' meta/schema.py is this checkout's), newer (dfr start migrates
# it, one way), or cannot be told (either schema.py unreadable).
NEXT_START = ["next: start replication again; it checks and asks first:",
              "    dfr start"]
NEXT_START_MIGRATING = ["next: start replication again; it checks, says what it changes on the target",
                        "(_dfr_meta, one way) and asks first (runbook, Upgrading the replicator):",
                        "    dfr start"]
NEXT_START_UNKNOWN = ["next: start replication again; it checks and asks first, and updates its",
                      "tables on the target (_dfr_meta) when this version needs it",
                      "(runbook, Upgrading the replicator):",
                      "    dfr start"]
NEXT_START_OLDER = ["next: start replication again; it checks and asks first, and refuses a",
                    "_dfr_meta the build before migrated (runbook, Upgrading the replicator):",
                    "    dfr start"]
NEXT_DFR = ["next: see what is left to do (it reads the host's state, changes nothing):",
            "    dfr"]


def test_the_next_step_follows_the_state(host: Host) -> None:
    """One command per state (S43, §8.5): dfr configure installs the configuration itself (no
    > FILE, no cd ~); dfr start joins init when the upgrade updates _dfr_meta, so dfr init is
    not printed before it; a re-run during the preparation gets dfr, which names the step."""
    def ends(expected: list[str]) -> bool:
        return host.run().stdout.splitlines()[-len(expected):] == expected

    assert ends(NEXT_CONFIGURE)
    (host.root / "etc/dsql-fallback-replicator/config.yaml").write_text("x: 1\n")
    assert ends(NEXT_DFR)                               # a re-run before the cut over: not the upgrade runbook
    host.service("inactive", enabled="enabled")         # dfr start enabled it, dfr stop kept it: an upgrade
    upgrading = host.run().stdout.splitlines()
    assert upgrading[-len(NEXT_START):] == NEXT_START
    assert "    dfr init" not in upgrading
    host.service("failed", enabled="enabled")           # a crash loop stopped for the upgrade: dfr start too
    assert ends(NEXT_START)
    host.service("inactive", enabled="disabled")        # dfr stop --disable after a rollback: dfr says what is left
    assert ends(NEXT_DFR)


def test_the_next_step_has_one_command_in_every_state(host: Host) -> None:
    """Each state's next: passes the D108 checks strictly (no tolerance line) and fits 76 columns."""
    from .runnable_checks import rendered_problems

    (host.root / "etc/dsql-fallback-replicator").mkdir(parents=True)
    for config, enabled, expected in ((False, "disabled", NEXT_CONFIGURE), (True, "disabled", NEXT_DFR),
                                      (True, "enabled", NEXT_START)):
        path = host.root / "etc/dsql-fallback-replicator/config.yaml"
        if config:
            path.write_text("x: 1\n")
        host.service("inactive", enabled=enabled)
        done = host.run()
        assert done.returncode == 0, done.stderr
        lines = done.stdout.splitlines()
        assert lines[-len(expected):] == expected
        assert [line for line in lines if line.startswith("    ")] == [expected[-1]]
        assert rendered_problems(done.stdout, strict_width=True, tolerate=()) == [], done.stdout


def test_an_upgrade_from_a_build_without_the_version_module(host: Host) -> None:
    """aa4bdda has no version module: its build shows as unknown, from its --version."""
    host.build(None)
    first = host.run()
    assert first.returncode == 0, first.stderr
    assert "installed: dsql-fallback-replicator 0.1.0 (build unknown)" in first.stdout.splitlines()
    host.build(BUILD)
    done = host.run()
    assert done.returncode == 0, done.stderr
    lines = done.stdout.splitlines()
    # INST-4; the same version and no git to read the commits' history: another build (D14).
    assert lines[1:3] == ["changed to another build: dsql-fallback-replicator 0.1.0 (build unknown)",
                          "  → 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)"]
    # The old build was read before pip replaced it, the new one after, as dfr would run it.
    host.calls.write_text("")
    host.build(BUILD.replace("7f3e2a1c9b04", "8a8a8a8a8a8a"))
    assert host.run().returncode == 0
    calls = host.calls.read_text().splitlines()
    pythons = [i for i, line in enumerate(calls) if line.startswith("python -I -c ")]
    reinstall = next(i for i, line in enumerate(calls) if line.startswith("pip ") and "--force-reinstall" in line)
    assert len(pythons) == 2
    assert pythons[-2] < reinstall < pythons[-1]
    assert "from dsql_fallback_replicator import version; print(version.text())" in calls[pythons[-1]]
    assert_layout(done.stdout)


def test_an_upgrade_between_two_builds_and_a_reinstall(host: Host) -> None:
    """0.0.9 to 0.1.0 with no git to read the commits' history: upgraded, by the versions (D14)."""
    host.build(OLDER)
    assert host.run().returncode == 0
    host.build(BUILD)
    upgraded = host.run().stdout
    assert verdict(upgraded).startswith(f"upgraded: {OLDER} → 0.1.0 (build 7f3e2a1c9b04, 2026-12-02) next:")
    assert upgraded.splitlines()[2] == "  → 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)"     # never split inside
    again = host.run().stdout
    assert again.splitlines()[1:3] == ["reinstalled, the same build: dsql-fallback-replicator 0.1.0",
                                       "  (build 7f3e2a1c9b04, 2026-12-02)"]
    assert_layout(upgraded + again)


def test_the_same_commit_built_on_another_day_is_a_reinstall(host: Host) -> None:
    """install.sh run again without a git pull, a day later: the build date differs, not the build."""
    host.build(BUILD.replace("2026-12-02", "2026-12-01"))
    assert host.run().returncode == 0
    host.build(BUILD)
    done = host.run()
    assert verdict(done.stdout).startswith(f"reinstalled, the same build: {BUILD} next:")
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(
        "  → reinstalled 0.1.0 (7f3e2a1c9b04)")


@pytest.mark.parametrize("build", ["dsql-fallback-replicator 0.1.0 (build 7f3e2a1c9b04+dirty, 2026-12-02)",
                                   "dsql-fallback-replicator 0.1.0 (build unknown)"])
def test_a_reinstall_is_the_same_build_only_when_a_clean_commit_says_so(host: Host, build: str) -> None:
    """No commit (a tarball's, an export's) or a dirty one, the same version and schema: the
    verdict cannot tell two builds apart, so it claims no more than ``reinstalled:`` with the
    build as it reads (batch C's review, C-UX-2; re-test Q-14: never "the same build"), and the
    same schema says nothing (Q-15). A dirty build does not fit beside it: its build goes to the
    next line whole."""
    host.build(build)
    assert host.run().returncode == 0
    done = host.run()
    assert verdict(done.stdout).startswith(f"reinstalled: {build} next:")
    assert "the same build" not in done.stdout and "cannot tell" not in done.stdout
    lines = done.stdout.splitlines()
    if len(f"reinstalled: {build}") <= 76:
        assert lines[1] == f"reinstalled: {build}" and lines[2] == ""
    else:
        assert lines[1:4] == ["reinstalled: dsql-fallback-replicator 0.1.0",
                              "  (build 7f3e2a1c9b04+dirty, 2026-12-02)", ""]
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith("  → reinstalled 0.1.0 "
                                                                               f"({brief_build(build)})")
    assert_layout(done.stdout)


def brief_build(build: str) -> str:
    """The activity log's build: ``7f3e2a1c9b04+dirty`` or ``unknown``."""
    found = re.search(r"\(build ([^,)]*)", build)
    assert found is not None
    return found.group(1)


@pytest.mark.parametrize("enabled", ["enabled", "disabled"])
def test_two_builds_without_a_commit_are_told_apart_by_their_schemas(host: Host, enabled: str) -> None:
    """The re-test's install from a git ls-files tarball (no _build.py, so both builds unknown, and
    the same __version__): a schema read on both sides and different is another build, never
    reinstalled (batch C's review, C-UX-2). The schema item says what this build does, not what
    the target holds, whether the next step is dfr start or dfr (C-UX-4)."""
    unknown = "dsql-fallback-replicator 0.1.0 (build unknown)"
    (host.root / "etc/dsql-fallback-replicator").mkdir(parents=True, exist_ok=True)
    (host.root / "etc/dsql-fallback-replicator/config.yaml").write_text("x: 1\n")
    host.service("inactive", enabled=enabled)
    host.build(unknown)
    host.installed_schema(None)
    assert host.run().returncode == 0
    host.installed_schema(schema_text(1))
    done = host.run()
    assert done.returncode == 0, done.stderr
    lines = done.stdout.splitlines()
    assert lines[1:3] == [f"changed to another build: {unknown}", "  → 0.1.0 (build unknown)"]
    assert lines[3:6] == MIGRATING and lines[6] == ""
    assert lines[-3:] == (NEXT_START_MIGRATING if enabled == "enabled" else ["", *NEXT_DFR])[-3:]
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(
        "  → changed to another build 0.1.0 (unknown) -> 0.1.0 (unknown)")
    assert "reinstalled" not in done.stdout
    assert_layout(done.stdout)


def test_the_activity_log_gets_one_line_and_is_dfrs(host: Host) -> None:
    """Created as dfr's (0640) before the first line: a log root created stops every later dfr
    command from writing its own."""
    host.env = {"SUDO_USER": "ssm-user"}
    host.build(None)
    assert host.run().returncode == 0
    assert stat.S_IMODE(host.activity.stat().st_mode) == 0o640
    assert f"chown dfr:dfr {host.activity}" in host.owners()
    host.build(BUILD)
    assert host.run("--with-mysql-client").returncode == 0
    lines = host.activity.read_text(encoding="utf-8").splitlines()
    stamp = r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ"
    assert re.fullmatch(rf"{stamp}  ssm-user  install\.sh  → installed 0\.1\.0 \(unknown\)", lines[0]), lines
    # The same version, no git: another build (D14), in the record's words too.
    assert re.fullmatch(rf"{stamp}  ssm-user  install\.sh --with-mysql-client  → changed to another build "
                        rf"0\.1\.0 \(unknown\) -> 0\.1\.0 \(7f3e2a1c9b04\)", lines[1]), lines
    assert host.owners().count(f"chown dfr:dfr {host.activity}") == 1          # only when it created it
    (host.t / "pip-fails").write_text("")
    assert host.run().returncode != 0
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith("  → stopped at the dependencies")


def test_a_first_install_that_stops_early_writes_no_activity(host: Host) -> None:
    (host.t / "pip-fails").write_text("")
    assert host.run().returncode != 0
    assert not host.activity.exists()


def test_help_prints_the_options(host: Host) -> None:
    done = host.run("--help")
    assert done.returncode == 0 and "--with-mysql-client" in done.stdout and "--no-sql-clients" in done.stdout
    assert "--allow-older-schema" in done.stdout                    # in prose: never a line to copy (D13)
    assert done.stdout.startswith("install.sh: install or upgrade")
    assert "set -eu" not in done.stdout and "#" not in done.stdout
    assert not host.log("pip")


def _printed(text: str) -> list[str]:
    """The commands a screen prints at indent 4, each as one line (continuations joined). An item
    under the verdict (``  ! …``, ``  _dfr_meta …``) goes on at its text's column, 4: prose."""
    lines = text.splitlines()
    found = []
    item = False
    for number, line in enumerate(lines):
        if re.match(r"  [!_]", line):
            item = True
        elif not (item and line.startswith("    ")):
            item = False
            if line.startswith("    ") and not line.startswith("     ") \
                    and not (number and lines[number - 1].endswith(" \\")):
                found.append(command_after(lines, number)[1])
    return found


def test_every_command_install_sh_prints_runs_as_printed(host: Host) -> None:
    """D108 over install.sh's screens, in each state it ends in (the merge check after wave 1b):
    the dfr commands parse as the wrapper passes them on, the others are what an operator runs.
    Strict since step 3: no tolerance line (no old name, no --yes), every line within 76 columns."""
    from dsql_fallback_replicator.runnable import Command

    from .runnable_checks import problems, rendered_problems

    seen: list[str] = []

    def check(done: subprocess.CompletedProcess[str]) -> None:
        for text in (done.stdout, done.stderr):
            assert rendered_problems(text, strict_width=True, tolerate=()) == [], text
            commands = _printed(text)
            assert problems([Command(c) for c in commands if c == "dfr" or c.startswith("dfr ")],
                            tolerate=()) == [], text
            seen.extend(commands)

    host.dnf(missing="postgresql17 postgresql16")
    check(host.run())                       # write the configuration; a client dnf could not install
    (host.root / "etc/dsql-fallback-replicator/config.yaml").write_text("x: 1\n")
    check(host.run())                                                   # what is left: dfr
    host.service("inactive", enabled="enabled")
    check(host.run())                                                   # an upgrade: dfr start
    host.service("active")
    check(host.run("--with-mysql-client"))                              # stop it first
    host.service("inactive")
    host.unit("dsql-fallback-replicator-resync", "active")
    check(host.run())                                                   # a resync runs: let it end
    host.unit("dsql-fallback-replicator-resync", "inactive")
    host.service("inactive", enabled="enabled")
    host.installed_schema(schema_text(1, 2, 3))
    check(host.run())                                                   # an older schema: refused, no command
    host.installed_schema(schema_text(1))
    check(host.run())                                                   # dfr start migrates _dfr_meta
    assert {"dfr configure", "dfr", "dfr start", "dfr stop", "dfr status",
            "sudo dnf install -y postgresql17 || sudo dnf install -y postgresql16"} <= set(seen), seen
    assert not [c for c in seen if "--yes" in c.split()], seen
    assert any(c.startswith("sudo sh ") and c.endswith("/deploy/install.sh' --with-mysql-client")
               or c.endswith("/deploy/install.sh --with-mysql-client") for c in seen), seen


def test_install_sh_and_dfr_shell_name_the_same_packages() -> None:
    """dfr shell's not-installed action names the package install.sh installs: one list each, kept equal here."""
    from dsql_fallback_replicator.cli import shell_cmd

    script = (ROOT / "deploy" / "install.sh").read_text()
    assert f'\nPSQL_PACKAGES="{" ".join(shell_cmd.PACKAGES["psql"])}" ' in script
    assert f"\nMYSQL_PACKAGE={' '.join(shell_cmd.PACKAGES['mysql'])}\n" in script
    assert shell_cmd.PACKAGE == {"mysql": "mariadb1011"}


def test_the_script_cites_titles_and_reads_the_version_module() -> None:
    """Titles, not step numbers (they drift); the build through the version module's text()."""
    script = (ROOT / "deploy" / "install.sh").read_text()
    assert not re.search(r"\((?:getting started|runbook), step \d", script)
    assert "from dsql_fallback_replicator import version; print(version.text())" in script
    from dsql_fallback_replicator import version

    assert callable(version.text)


DEPLOY_FILES = ("deploy/install.sh", "deploy/dsql-fallback-replicator.service")
# A dfr command named in a file's text (a comment or a printed line): the words after "dfr".
_NAMED = re.compile(r"\bdfr((?: --?[a-z][\w-]*| [a-z][\w-]*)+)")


@pytest.mark.parametrize("name", DEPLOY_FILES)
def test_no_old_name_in_the_deploy_files(name: str) -> None:
    """Comments included (S43): every dfr command they name is the new one, none an alias that
    prints a notice (surface.rewrite), and nothing gone or meant for scripts only."""
    from dsql_fallback_replicator.cli import surface

    text = (ROOT / name).read_text()
    named = [match.group(1).split() for match in _NAMED.finditer(text)]
    assert named
    assert [words for words in named if surface.rewrite(words)[1] is not None] == []
    for gone in ("dfr activity", "dfr restart", "dfr disable", "dfr tables", "config check", "config show",
                 "password set", "--reset-crash-limit", "dfr run --check", "--drill", "drill", "--yes",
                 "> config.yaml", "systemctl enable", "systemctl restart"):
        assert gone not in text, (name, gone)


def test_the_unit_and_the_header_name_the_new_commands() -> None:
    unit = (ROOT / "deploy" / "dsql-fallback-replicator.service").read_text()
    assert re.search(r"#   3  sentinel present +-> not restarted; clear with dfr start\b", unit)
    script = (ROOT / "deploy" / "install.sh").read_text()
    header = script[script.index("# install.sh:"):script.index("\nset -eu\n")]
    assert "(dfr logs --activity)" in header
    assert "dfr configure" in header and "dfr start" in header and "dfr stop" in header


def test_help_fits_76_columns_with_each_command_on_its_own_line(host: Host) -> None:
    """--help prints the header: an operator reads it as a screen (S27)."""
    from .runnable_checks import rendered_problems

    done = host.run("--help")
    assert done.returncode == 0, done.stderr
    assert rendered_problems(done.stdout, strict_width=True, tolerate=()) == [], done.stdout
    commands = [line for line in done.stdout.splitlines() if line.startswith("    ")]
    assert commands == ["    sudo sh ~/dfr/deploy/install.sh",
                        "    sudo sh ~/dfr/deploy/install.sh --with-mysql-client",
                        "    sudo sh ~/dfr/deploy/install.sh --no-sql-clients"]
    assert max(len(line) for line in done.stdout.splitlines()) <= 76


def test_the_hint_for_a_client_names_every_package_dnf_could_not_install(host: Host) -> None:
    """postgresql17 alone, where the release has none and postgresql16 failed for another reason,
    could never run as printed; the 'No match' for postgresql17 was not shown either."""
    host.dnf(missing="postgresql17 postgresql16")
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stderr.splitlines()[-3:] == ["    sudo dnf install -y postgresql17 || sudo dnf install -y postgresql16",
                                             "  dnf (postgresql17): No match for argument: postgresql17",
                                             "  dnf (postgresql16): No match for argument: postgresql16"]


def test_the_installed_files_are_readable_whatever_the_umask(host: Host) -> None:
    """sudo keeps a stricter umask (027 on a hardened host): dfr could not run what root installed."""
    host.umask = "027"
    done = host.run()
    assert done.returncode == 0, done.stderr
    venv = host.root / "opt/dsql-fallback-replicator"
    for path in (venv, venv / "bin", venv / "docs", host.root / "etc/dsql-fallback-replicator"):
        assert stat.S_IMODE(path.stat().st_mode) == 0o755, path
    assert stat.S_IMODE((venv / "docs/runbook.md").stat().st_mode) == 0o644
    old = venv / "lib" / "old.py"                       # left by an install under the stricter umask
    old.parent.mkdir(exist_ok=True)
    old.write_text("")
    old.chmod(0o600)
    assert host.run().returncode == 0
    assert stat.S_IMODE(old.stat().st_mode) == 0o644


@pytest.mark.parametrize("name", ["my bundle", "o'neil"])
def test_the_command_to_run_it_again_runs_as_printed(tmp_path: Path, stubs: Path, name: str) -> None:
    """The path was printed unquoted: sudo sh /home/ec2-user/my bundle/... ran sh /home/ec2-user/my.
    A long path wraps with " \\": the lines pasted together still run."""
    host = Host(tmp_path, "sh", stubs, bundle=name)
    host.service("active")
    done = host.run("--with-mysql-client")
    assert done.returncode == 1
    lines = done.stderr.splitlines()
    block, again = _again_after_the_stop(lines)
    assert again.startswith("sudo sh '") and again.endswith("/deploy/install.sh' --with-mysql-client")
    pasted = "\n".join(block).strip().removeprefix("sudo ")                     # as pasted, without sudo
    for shell in ("sh", "bash", "zsh"):                            # the operator's shell reads the lines
        if shutil.which(shell) is None:
            continue
        host.shell = shutil.which(shell) or shell
        rerun = host.run_line(pasted)
        # The block, then its copy marker "-- to here".
        assert rerun.returncode == 1 and rerun.stderr.splitlines()[-len(block) - 1:-1] == block, (shell, rerun.stderr)


# ------------------------------------------------------------- the schema and the direction (batch C)


# The format of meta/schema.py from the first build (302385d) to 101ab46: one tuple on one line.
FIRST_FORMAT = 'MIGRATIONS: tuple[Migration, ...] = (Migration(1, "initial schema", _PG_V1, _MYSQL_V1),)\n'


def schema_text(*versions: int) -> str:
    """A meta/schema.py naming these migrations, one a line as the build has them since daac002."""
    return ("@dataclass(frozen=True)\nclass Migration:\n    version: int\n\n\nMIGRATIONS: tuple[Migration, ...] = (\n"
            + "".join(f'    Migration({n}, "step {n}", _PG_V{n}, _MYSQL_V{n}),\n' for n in versions) + ")\n")


def _schema_of(text: str) -> str:
    """install.sh's schema_of on this text, run by sh."""
    script = (ROOT / "deploy" / "install.sh").read_text()
    function = re.search(r"^schema_of\(\) \{\n.*?^\}\n", script, re.S | re.M)
    assert function is not None
    done = subprocess.run(["sh", "-c", function.group(0) + "schema_of"], input=text, capture_output=True, text=True,
                          timeout=10, check=True)
    return done.stdout.strip()


def test_the_schema_read_is_the_build_s_own() -> None:
    """D12: the largest Migration(N, read as text, never by running a build; this build's own file
    reads as schema.latest_version(), so a change of format fails here."""
    from dsql_fallback_replicator.meta import schema

    assert _schema_of(REAL_SCHEMA) == str(schema.latest_version())
    assert _schema_of(FIRST_FORMAT) == "1"
    assert _schema_of(schema_text(1, 2, 10)) == "10"
    assert _schema_of(schema_text(3, 1)) == "3"
    assert _schema_of(schema_text(2) + "    Migration(1234567890, x),\n") == "2"       # 10 digits: not a version
    for unreadable in ("class Migration:\n    version: int\n", "    NotMigration(5, x),\n", "    Migration(x, 1),\n",
                       "    MigrationResult(3, 4),\n", ""):
        assert _schema_of(unreadable) == "", unreadable


def _upgraded(host: Host, before: Optional[str], *args: str) -> subprocess.CompletedProcess[str]:
    """A service started before, upgraded from a build whose meta/schema.py is ``before`` (None:
    none to read) to this one (BUILD, the stubs' wheel)."""
    (host.root / "etc/dsql-fallback-replicator").mkdir(parents=True, exist_ok=True)
    (host.root / "etc/dsql-fallback-replicator/config.yaml").write_text("x: 1\n")
    host.service("inactive", enabled="enabled")
    host.build(OLDER)
    host.installed_schema(None)                 # whatever was installed before, never refused
    assert host.run().returncode == 0
    host.installed_schema(before)
    host.build(BUILD)
    host.calls.write_text("")
    return host.run(*args)


# The build's fact, not the target's (batch C's review, C-UX-4): the target may have no _dfr_meta
# yet, or need dfr init alone after a rollback.
MIGRATING = ["  ! this build's init, which dfr start runs, migrates a _dfr_meta at schema",
             "    1 to 2, one way: the build before cannot read it after",
             "    (runbook, Upgrading the replicator)"]


@pytest.mark.parametrize("before", [schema_text(1), FIRST_FORMAT])
def test_an_upgrade_that_migrates_dfr_meta_says_it_is_one_way(host: Host, before: str) -> None:
    """rank 14 (1): the point of no return before dfr start reaches it, under the verdict, and
    the next: says the start says so."""
    from .runnable_checks import rendered_problems

    done = _upgraded(host, before)
    assert done.returncode == 0, done.stderr
    lines = done.stdout.splitlines()
    assert lines[1:3] == [f"upgraded: {OLDER}", "  → 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)"]
    assert lines[3:6] == MIGRATING and lines[6] == ""
    assert lines[-len(NEXT_START_MIGRATING):] == NEXT_START_MIGRATING
    assert rendered_problems(done.stdout, strict_width=True, tolerate=()) == [], done.stdout
    assert _printed(done.stdout) == ["dfr start"]


def test_the_same_schema_stays_and_an_unreadable_one_cannot_be_told(host: Host) -> None:
    """The same schema says nothing of _dfr_meta (re-test Q-15: a line that changes nothing read as
    a warning); its next: still says the start checks and asks first."""
    done = _upgraded(host, schema_text(1, 2))
    assert "_dfr_meta" not in done.stdout
    assert done.stdout.splitlines()[-len(NEXT_START):] == NEXT_START
    for before, new in ((None, REAL_SCHEMA), (schema_text(1, 2), None)):
        host.schema(new)
        done = _upgraded(host, before)
        assert done.returncode == 0, done.stderr
        lines = done.stdout.splitlines()
        assert lines[lines.index("") - 2:lines.index("")] == [
            "  _dfr_meta: cannot tell whether this build changes it; dfr start says so",
            "    before it asks"], done.stdout
        assert lines[-len(NEXT_START_UNKNOWN):] == NEXT_START_UNKNOWN
        host.schema(REAL_SCHEMA)


def test_a_first_install_and_the_same_build_say_nothing_of_the_schema(host: Host) -> None:
    done = host.run()
    assert done.returncode == 0 and "_dfr_meta" not in done.stdout
    host.installed_schema(None)                 # the same build: it changes nothing, read or not
    done = host.run()
    assert "reinstalled, the same build" in done.stdout and "_dfr_meta" not in done.stdout


def test_a_build_older_than_the_installed_schema_is_refused(host: Host) -> None:
    """D13: a build whose dfr start would refuse the _dfr_meta the installed build may have
    migrated, refused before anything changed; the way past it is typed (in prose, never a line
    to copy), and taken."""
    host.schema(schema_text(1))
    done = _upgraded(host, REAL_SCHEMA, "--with-mysql-client")
    assert done.returncode == 1 and done.stdout == ""
    assert words(done.stderr) == (
        "install.sh: this build uses _dfr_meta schema 1, older than the installed build's 2: on a target that "
        "build started, this one's dfr start refuses; nothing was installed: install a build with schema 2 or "
        "later, or add --allow-older-schema only if the installed build never started on this target (runbook, "
        "Upgrading the replicator)")
    assert not host.log("pip") and not host.log("dnf") and not host.log("useradd")
    assert not [line for line in done.stderr.splitlines() if line.startswith("    ")]      # no command
    assert "stopped at" not in done.stderr
    assert (host.root / SCHEMA_INSTALLED).read_text() == REAL_SCHEMA                    # nothing replaced
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(
        "  install.sh --with-mysql-client  → refused: older schema 1 < 2")
    assert_layout(done.stderr)
    allowed = host.run("--allow-older-schema")
    assert allowed.returncode == 0, allowed.stderr
    assert host.log("pip")
    assert ("! this build uses _dfr_meta schema 1, older than the build before's 2, so its dfr start refuses a "
            "target that build migrated (--allow-older-schema)") in words(allowed.stdout)
    # Its next: says the start refuses a _dfr_meta the build before migrated (batch C's review,
    # C-UX-3), never that it updates the tables.
    assert allowed.stdout.splitlines()[-len(NEXT_START_OLDER):] == NEXT_START_OLDER
    assert "updates its tables" not in allowed.stdout
    assert_layout(allowed.stdout)
    assert _printed(allowed.stdout) == ["dfr start"]


def test_a_checkout_s_schema_is_read_from_its_source(host: Host) -> None:
    host.source()
    done = _upgraded(host, schema_text(1))
    assert done.returncode == 0, done.stderr
    assert MIGRATING[0] in done.stdout.splitlines()
    assert not host.log("python3.11")                       # the source's file is read by sed
    host.schema(schema_text(1))
    refused = _upgraded(host, REAL_SCHEMA)
    assert refused.returncode == 1 and "this build uses _dfr_meta schema 1" in words(refused.stderr)


def _git(cwd: Path, *args: str) -> str:
    env = {"PATH": os.environ["PATH"], "HOME": str(cwd), "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
           "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com", "GIT_COMMITTER_NAME": "t",
           "GIT_COMMITTER_EMAIL": "t@example.com"}
    done = subprocess.run(["git", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false", "-c",
                           "init.defaultBranch=main", *args], cwd=cwd, capture_output=True, text=True, env=env,
                          timeout=30)
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


def history(directory: Path) -> dict[str, str]:
    """``directory`` as a repository of 3 commits on main and one on a side branch from the first,
    main checked out: their commits, as a build names them (12 digits)."""
    _git(directory, "init", "-q")
    commits = {}
    for name in ("first", "second", "third"):
        (directory / "NOTES").write_text(name + "\n")
        _git(directory, "add", "-A")
        _git(directory, "commit", "-q", "-m", name)
        commits[name] = _git(directory, "rev-parse", "--short=12", "HEAD")
    _git(directory, "checkout", "-q", "-b", "side", commits["first"])
    (directory / "NOTES").write_text("side\n")
    _git(directory, "commit", "-q", "-am", "side")
    commits["side"] = _git(directory, "rev-parse", "--short=12", "HEAD")
    _git(directory, "checkout", "-q", "main")
    return commits


needs_git = pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")


def _label(host: Host, old: str, new: str) -> str:
    host.build(old)
    assert host.run().returncode == 0
    host.build(new)
    done = host.run()
    assert done.returncode == 0, done.stderr
    return done.stdout.splitlines()[1].split(": ")[0]


def _built(commit: str, version: str = "0.1.0") -> str:
    return f"dsql-fallback-replicator {version} (build {commit}, 2026-12-02)"


@needs_git
def test_the_verdict_follows_the_commits_history(host: Host) -> None:
    """D14: the checkout's git, when it knows both commits, says which way: the history wins over
    the versions (__version__ stays the same between releases)."""
    commits = history(host.bundle)
    host.with_git = True
    assert _label(host, _built(commits["first"]), _built(commits["third"])) == "upgraded"
    assert _label(host, _built(commits["third"]), _built(commits["first"])) == "downgraded"
    assert _label(host, _built(commits["third"]), _built(commits["side"])) == "changed to another build"
    assert _label(host, _built(commits["first"], "0.2.0"), _built(commits["second"])) == "upgraded"
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(
        f"  → upgraded 0.2.0 ({commits['first']}) -> 0.1.0 ({commits['second']})")
    # One commit built twice, one of them dirty: another build; a commit git does not know: the versions.
    dirty = _built(commits["third"] + "+dirty")
    assert _label(host, dirty, _built(commits["third"])) == "changed to another build"
    assert _label(host, _built("abcdefabcdef", "0.2.0"), _built(commits["third"])) == "downgraded"
    host.with_git = False                                       # git not installed: the versions
    assert _label(host, _built(commits["third"], "0.1.0"), _built(commits["first"], "0.2.0")) == "upgraded"


@pytest.mark.parametrize("old, new, expected", [("0.1.0", "0.2.0", "upgraded"), ("0.2.0", "0.1.0", "downgraded"),
                                                ("0.9.1", "0.10.0", "upgraded"),
                                                ("0.1.0", "0.1.0", "changed to another build"),
                                                ("0.2.0rc1", "0.2.0", "changed to another build"),
                                                ("0.2.0.dev3", "0.2.0", "changed to another build"),
                                                ("0.2.0", "0.2.0rc1", "changed to another build"),
                                                ("0.2.0", "0.2.0.post1", "changed to another build"),
                                                ("0.1.0", "0.2.0+local", "changed to another build")])
def test_without_git_the_versions_say_which_way(host: Host, old: str, new: str, expected: str) -> None:
    """A bundle or a tarball has no .git: sort -V on the versions; equal ones are another build,
    and so is any with a pre-release, dev, post or local part, which sort -V does not order as
    PEP 440 does (0.2.0rc1 before 0.2.0: batch C's review, C-REV-2)."""
    assert _label(host, _built("1111aaaa2222", old), _built("7f3e2a1c9b04", new)) == expected


def _tag_note(done: subprocess.CompletedProcess[str]) -> list[str]:
    return [line for line in done.stdout.splitlines() if "release tag" in line]


@needs_git
def test_a_checkout_past_its_release_tag_says_how_to_pin_one(host: Host) -> None:
    """D15: only where tags exist, HEAD not at one; a note, never a refusal."""
    host.source()
    commits = history(host.bundle)
    host.with_git = True
    done = host.run()
    assert done.returncode == 0 and _tag_note(done) == []                          # no tag: silent
    _git(host.bundle, "tag", "v0.1.0", commits["first"])
    _git(host.bundle, "tag", "other-1", commits["third"])                          # not a release's
    done = host.run()
    assert done.returncode == 0, done.stderr
    lines = done.stdout.splitlines()
    note = lines.index(next(line for line in lines if "release tag" in line))
    assert re.fullmatch(r"  ! this checkout is not at a release tag \(v0\.1\.0-2-g[0-9a-f]{7,}\): to pin a",
                        lines[note]), lines
    assert lines[note + 1] == "    release, check out its tag (runbook, Upgrading the replicator)"
    assert lines[note - 1].startswith("  (build ") and lines[note + 2] == ""         # the same schema: nothing
    assert_layout(done.stdout)
    _git(host.bundle, "tag", "v0.2.0")                                             # HEAD at a release
    assert _tag_note(host.run()) == []
    host.with_git = False                                                          # git not installed
    _git(host.bundle, "tag", "-d", "v0.2.0")
    assert _tag_note(host.run()) == []


@needs_git
def test_a_tarball_an_export_or_a_bundle_says_nothing_of_tags(tmp_path: Path, stubs: Path) -> None:
    """The re-test installs from a git ls-files tarball: no .git, so nothing, even inside another
    repository that has release tags; a bundle's wheel is not the checkout's build."""
    outer = tmp_path / "home"
    outer.mkdir()
    exported = Host(outer, "sh", stubs, bundle="dfr")
    exported.source()
    commits = history(outer)                        # the directory above is a repository with tags
    _git(outer, "tag", "v0.1.0", commits["first"])
    exported.with_git = True
    done = exported.run()
    assert done.returncode == 0 and _tag_note(done) == [], done.stdout
    bundle = Host(tmp_path / "bundle", "sh", stubs)  # a wheel in dist/ of a checkout with tags
    commits = history(bundle.bundle)
    _git(bundle.bundle, "tag", "v0.1.0", commits["first"])
    bundle.with_git = True
    done = bundle.run()
    assert done.returncode == 0 and _tag_note(done) == [], done.stdout


# The runbook's screens of an upgrade (j): the migration's line, and the refusal of an older build.
RUNBOOK = (ROOT / "docs" / "runbook.md").read_text()


def test_the_runbook_quotes_the_upgrade_s_screens(host: Host) -> None:
    from .test_deploy import _quoted_blocks

    upgrade = _upgraded(host, schema_text(1))
    assert upgrade.returncode == 0
    assert ["$ sudo sh ~/dfr/deploy/install.sh", *upgrade.stdout.splitlines()] in _quoted_blocks(RUNBOOK), \
        upgrade.stdout
    host.schema(schema_text(1))
    refused = _upgraded(host, REAL_SCHEMA)
    assert refused.returncode == 1
    assert ["$ sudo sh ~/dfr/deploy/install.sh", *refused.stderr.splitlines()] in _quoted_blocks(RUNBOOK), \
        refused.stderr


# --------------------------------------------------------------------------- install.sh


def test_the_install_script_installs_without_starting_anything(tmp_path: Path) -> None:
    """Steps 2 and 9 of the guide were fifteen commands; the bundle's script does them. It writes
    no configuration and enables or starts nothing (the cut over day does), and a second run
    upgrades in place."""
    sh = shutil.which("sh")
    if sh is None:
        pytest.skip("sh is not installed")
    bundle = tmp_path / "bundle"
    for name in ("deploy/install.sh", "deploy/dfr", "deploy/dsql-fallback-replicator.service", "docs/runbook.md"):
        (bundle / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / name, bundle / name)
    (bundle / "requirements.lock.txt").write_text("boto3==1.0 --hash=sha256:00\n")
    (bundle / "dist").mkdir()
    (bundle / "dist" / "dsql_fallback_replicator-0.1.0-py3-none-any.whl").write_text("wheel")
    calls = tmp_path / "calls"
    stub = tmp_path / "bin"
    stub.mkdir()
    root = tmp_path / "root"

    def command(name: str, body: str) -> None:
        (stub / name).write_text(f'#!/bin/sh\necho "{name} $*" >> {calls}\n{body}\n')
        (stub / name).chmod(0o755)

    command("systemctl", 'case "$1" in show) echo inactive;; esac')
    command("id", 'exit 1')                                                 # no user dfr yet
    command("useradd", "")
    command("dnf", "")
    venv = root / "opt" / "dsql-fallback-replicator"
    command("python3.11", f'mkdir -p {venv}/bin\nprintf \'#!/bin/sh\\necho "pip $*" >> {calls}\\n\' > {venv}/bin/pip\n'
                          f'chmod 755 {venv}/bin/pip\nprintf \'#!/bin/sh\\necho dsql-fallback-replicator 0.1.0\\n\' '
                          f'> {venv}/bin/dsql-fallback-replicator\nchmod 755 {venv}/bin/dsql-fallback-replicator')
    env = {**os.environ, "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}", "DFR_INSTALL_ROOT": str(root)}
    done = subprocess.run([sh, str(bundle / "deploy" / "install.sh")], capture_output=True, text=True, env=env,
                          timeout=30)
    assert done.returncode == 0, done.stderr
    log = calls.read_text()
    assert "useradd --system --shell /sbin/nologin --home /var/lib/dsql-fallback-replicator dfr" in log
    assert "pip install --quiet --disable-pip-version-check --require-hashes -r requirements.lock.txt" in log
    assert ("pip install --quiet --disable-pip-version-check --no-deps --force-reinstall "
            "dist/dsql_fallback_replicator-0.1.0-py3-none-any.whl") in log
    assert "systemctl daemon-reload" in log
    assert not [line for line in log.splitlines() if line.startswith("systemctl ") and
                any(verb in line.split() for verb in ("enable", "start", "restart"))], log
    assert (root / "usr/local/bin/dfr").read_text() == (ROOT / "deploy/dfr").read_text()
    assert (root / "etc/systemd/system/dsql-fallback-replicator.service").exists()
    assert not (root / "etc/dsql-fallback-replicator/config.yaml").exists()
    assert (root / "etc/dsql-fallback-replicator/config.d").is_dir()
    assert (root / "var/log/dsql-fallback-replicator").is_dir()          # the activity log's, before a start
    # A venv without the version module (no python here): the build is unknown, from --version.
    assert "installed: dsql-fallback-replicator 0.1.0 (build unknown)" in done.stdout
    assert done.stdout.rstrip().endswith("next: write the configuration (getting started, Write the configuration):\n"
                                         "    dfr configure")

    # A running service is not upgraded under its feet.
    command("systemctl", 'case "$1" in show) echo active;; esac')
    again = subprocess.run([sh, str(bundle / "deploy" / "install.sh")], capture_output=True, text=True, env=env,
                           timeout=30)
    assert again.returncode == 1 and "stop it first" in again.stderr and "\n    dfr stop\n" in again.stderr


def test_the_install_script_checks_the_bundle_checksums(tmp_path: Path) -> None:
    sh, sha = shutil.which("sh"), shutil.which("sha256sum")
    if sh is None or sha is None:
        pytest.skip("sh or sha256sum is not installed")
    bundle = tmp_path / "bundle"
    for name in ("deploy/install.sh", "deploy/dfr", "deploy/dsql-fallback-replicator.service", "docs/runbook.md"):
        (bundle / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / name, bundle / name)
    (bundle / "requirements.lock.txt").write_text("x\n")
    (bundle / "dist").mkdir()
    (bundle / "dist" / "dsql_fallback_replicator-0.1.0-py3-none-any.whl").write_text("wheel")
    (bundle / "SHA256SUMS").write_text("0" * 64 + "  requirements.lock.txt\n")
    stub = tmp_path / "bin"
    stub.mkdir()
    (stub / "systemctl").write_text("#!/bin/sh\necho inactive\n")
    (stub / "systemctl").chmod(0o755)
    env = {**os.environ, "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}", "DFR_INSTALL_ROOT": str(tmp_path / "root")}
    done = subprocess.run([sh, str(bundle / "deploy" / "install.sh")], capture_output=True, text=True, env=env,
                          timeout=30)
    assert done.returncode != 0 and "FAILED" in (done.stdout + done.stderr)


def test_the_install_script_builds_from_a_checkout(tmp_path: Path) -> None:
    """The host clones the repository and installs from it: no workstation, no bundle. The build
    backend comes pinned with hashes too (requirements.build.txt), not fetched by pip unchecked."""
    sh = shutil.which("sh")
    if sh is None:
        pytest.skip("sh is not installed")
    checkout = tmp_path / "checkout"
    for name in ("deploy/install.sh", "deploy/dfr", "deploy/dsql-fallback-replicator.service", "docs/runbook.md",
                 "requirements.lock.txt", "requirements.build.txt", "pyproject.toml"):
        (checkout / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / name, checkout / name)
    calls, stub, root = tmp_path / "calls", tmp_path / "bin", tmp_path / "root"
    stub.mkdir()
    venv = root / "opt" / "dsql-fallback-replicator"
    for name, body in {"systemctl": 'case "$1" in show) echo inactive;; esac', "id": "exit 0",
                       "python3.11": f'mkdir -p {venv}/bin\nprintf \'#!/bin/sh\\necho "pip $*'
                                     f'${{PYTHONDONTWRITEBYTECODE:+ (no bytecode)}}" >> {calls}\\n\' '
                                     f'> {venv}/bin/pip\nchmod 755 {venv}/bin/pip\nprintf \'#!/bin/sh\\necho '
                                     f'dsql-fallback-replicator 0.1.0\\n\' > {venv}/bin/dsql-fallback-replicator\n'
                                     f'chmod 755 {venv}/bin/dsql-fallback-replicator'}.items():
        (stub / name).write_text(f'#!/bin/sh\necho "{name} $*" >> {calls}\n{body}\n')
        (stub / name).chmod(0o755)
    env = {**os.environ, "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}", "DFR_INSTALL_ROOT": str(root)}
    env.pop("PYTHONDONTWRITEBYTECODE", None)
    done = subprocess.run([sh, str(checkout / "deploy" / "install.sh")], capture_output=True, text=True, env=env,
                          timeout=30)
    assert done.returncode == 0, done.stderr
    # The replicator's own build without bytecode: hatchling imports hatch_build.py from the clone as
    # root, and a root-owned __pycache__ would be left in the operator's tree.
    pips = [line for line in calls.read_text().splitlines() if line.startswith("pip ")]
    assert pips == ["pip install --quiet --disable-pip-version-check --require-hashes -r requirements.lock.txt",
                    "pip install --quiet --disable-pip-version-check --require-hashes -r requirements.build.txt",
                    "pip install --quiet --disable-pip-version-check --no-deps --no-build-isolation "
                    "--force-reinstall . (no bytecode)"]


def test_the_requirement_locks_are_the_ones_uv_lock_gives() -> None:
    """requirements.lock.txt is what install.sh installs with --require-hashes: it must be uv.lock's
    runtime dependencies, and change with it (regenerate: the command in its first lines)."""
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is not installed")
    done = subprocess.run([uv, "export", "--frozen", "--no-dev", "--no-emit-project", "--format", "requirements-txt"],
                          cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr
    assert (ROOT / "requirements.lock.txt").read_text() == done.stdout, \
        "regenerate: uv export --frozen --no-dev --no-emit-project --format requirements-txt > requirements.lock.txt"
    build = (ROOT / "requirements.build.txt").read_text()
    pinned = [line.split()[0] for line in build.splitlines() if "==" in line and not line.startswith("#")]
    assert any(p.startswith("hatchling==") for p in pinned)
    blocks = [b for b in build.split("\n") if "==" in b and not b.startswith("#")]
    assert blocks and "--hash=sha256:" in build and len(pinned) == len(blocks)
    assert 'requires = ["hatchling"]' in (ROOT / "pyproject.toml").read_text()
    # The build hook needs no other build dependency: hatchling's own interface and the stdlib.
    assert "[tool.hatch.build.hooks.custom]" in (ROOT / "pyproject.toml").read_text()


def test_the_install_records_the_wrapper_and_the_unit_it_installed(host: Host) -> None:
    """other24: dfr --version --verbose says whether the wrapper and the unit are still the ones
    this install put there; install.sh records their sha256 (sha256sum's lines) in the venv, a
    file dfr can read. Without sha256sum the install still goes on, and an older record goes:
    "not recorded", never a wrong "as installed"."""
    import hashlib

    if shutil.which("sha256sum") is None:
        pytest.skip("sha256sum is not installed")
    done = host.run()
    assert done.returncode == 0, done.stderr
    record = host.root / "opt/dsql-fallback-replicator/install.sha256"
    wrapper = host.root / "usr/local/bin/dfr"
    unit = host.root / "etc/systemd/system/dsql-fallback-replicator.service"
    assert record.read_text() == "".join(f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path}\n"
                                         for path in (wrapper, unit))
    assert stat.S_IMODE(record.stat().st_mode) & 0o044 == 0o044
    host.with_sha256sum = False
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert not record.exists()


UNIT = "dsql-fallback-replicator.service"
EDITED = ("  ! the unit was edited since the last install: that one is kept as {path};"
          " put the edit in a drop-in, which upgrades keep (sudo systemctl edit dsql-fallback-replicator)")
UNKNOWN = ("  ! the unit was not this version's, and no record says whether it was edited: it is kept as {path};"
           " put any edit in a drop-in (sudo systemctl edit dsql-fallback-replicator)")


def _unit_lines(stdout: str) -> str:
    """The unit's aside under the verdict, as one line: from its ! to the line before the next item."""
    lines = stdout.splitlines()
    start = next((n for n, line in enumerate(lines) if line.startswith("  ! the unit ")), None)
    if start is None:
        return ""
    end = next(n for n in range(start + 1, len(lines) + 1) if n == len(lines) or not lines[n].startswith("    "))
    return "  " + words("\n".join(lines[start:end]))


def _sha(host: Host) -> None:
    if shutil.which("sha256sum") is None:
        pytest.skip("sha256sum is not installed")


def test_a_unit_edited_since_the_install_is_kept_and_said(host: Host) -> None:
    """other21 of the 2026-12-09 CLI benchmark (D43): an upgrade replaced a unit edited in place
    (systemctl edit --full, or an editor) without a word. Now one the record does not name as
    installed is moved to .dfr-old first, the line under the verdict says where and where an edit
    belongs, and the record names this version's unit; the next install, with nothing edited,
    moves nothing."""
    import hashlib

    _sha(host)
    assert host.run().returncode == 0
    installed = host.root / "etc/systemd/system" / UNIT
    kept = installed.with_name(UNIT + ".dfr-old")
    edited = installed.read_text() + "MemoryMax=2G\n"
    installed.write_text(edited)
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert kept.read_text() == edited and installed.read_bytes() == (host.bundle / "deploy" / UNIT).read_bytes()
    assert _unit_lines(done.stdout) == EDITED.format(path=kept), done.stdout
    assert_layout(done.stdout, long_words=(str(kept),))
    assert done.stdout.index("  ! the unit ") > done.stdout.index("reinstalled")      # under the verdict
    record = (host.root / "opt/dsql-fallback-replicator/install.sha256").read_text()
    assert f"{hashlib.sha256(installed.read_bytes()).hexdigest()}  {installed}\n" in record
    kept.write_text("an older copy\n")
    again = host.run()
    assert _unit_lines(again.stdout) == "" and kept.read_text() == "an older copy\n"
    installed.write_text("edited again\n")
    assert _unit_lines(host.run().stdout) == EDITED.format(path=kept) and kept.read_text() == "edited again\n"


def test_a_unit_as_installed_is_replaced_by_a_new_version_s_silently(host: Host) -> None:
    """D43: the unit the record names unchanged, and a new version whose unit differs: replaced as
    before, no line, nothing kept."""
    _sha(host)
    assert host.run().returncode == 0
    new = host.bundle / "deploy" / UNIT
    new.write_text(new.read_text() + "# a new version's unit\n")
    done = host.run()
    installed = host.root / "etc/systemd/system" / UNIT
    assert done.returncode == 0 and _unit_lines(done.stdout) == "", done.stdout
    assert installed.read_text() == new.read_text() and not installed.with_name(UNIT + ".dfr-old").exists()


@pytest.mark.parametrize("how", ["no record", "no sha256sum"])
def test_a_unit_no_record_can_vouch_for_is_kept_too(host: Host, how: str) -> None:
    """D43, with a deviation written down: no record (an install before batch D) or no sha256sum
    to tell, and a unit that is not this version's: the plan had only the line, which left an edit
    replaced; it is kept as .dfr-old as well, and the line says no record tells. The same unit as
    this version's moves nothing (with sha256sum to tell)."""
    _sha(host)
    assert host.run().returncode == 0
    record = host.root / "opt/dsql-fallback-replicator/install.sha256"
    installed = host.root / "etc/systemd/system" / UNIT
    kept = installed.with_name(UNIT + ".dfr-old")
    record.unlink()
    assert _unit_lines(host.run().stdout) == "" and not kept.exists()          # this version's: nothing to keep
    record.unlink()
    installed.write_text("an older version's unit\n")
    host.with_sha256sum = how == "no record"
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert kept.read_text() == "an older version's unit\n"
    assert installed.read_bytes() == (host.bundle / "deploy" / UNIT).read_bytes()
    assert _unit_lines(done.stdout) == UNKNOWN.format(path=kept), done.stdout
    assert_layout(done.stdout, long_words=(str(kept),))


@pytest.mark.parametrize("how", ["no record", "no sha256sum", "its comments edited"])
def test_a_unit_with_this_version_s_settings_is_replaced_silently(host: Host, how: str) -> None:
    """Re-test Q-13: a unit an earlier batch installed differed from this version's only in its
    comments, and with no record it was kept as .dfr-old under a ! line that named nothing to do.
    Its settings (every line but comments and blank ones, what systemd reads) are this version's,
    so it is replaced silently, record or not, sha256sum or not; also when the record names it
    and only its comments were edited since."""
    if how != "no sha256sum":
        _sha(host)
    assert host.run().returncode == 0
    record = host.root / "opt/dsql-fallback-replicator/install.sha256"
    installed = host.root / "etc/systemd/system" / UNIT
    new = host.bundle / "deploy" / UNIT
    lines = new.read_text().splitlines(keepends=True)
    installed.write_text("# an earlier batch's comment\n" + lines[0] + "\n  ; and another\n" + "".join(lines[1:]))
    if how == "no record":
        record.unlink()
    host.with_sha256sum = how != "no sha256sum"
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert _unit_lines(done.stdout) == "" and "dfr-old" not in done.stdout, done.stdout
    assert not installed.with_name(UNIT + ".dfr-old").exists()
    assert installed.read_bytes() == new.read_bytes()
