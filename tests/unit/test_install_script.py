# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""deploy/install.sh, run under sh (and dash where it exists) with stubbed host commands. The
hands-on test found that a dnf failure on an optional SQL client stopped the whole install under
set -eu, that a crash-looping service (activating, auto-restart) passed the systemctl is-active
guard, that a failure did not say where it stopped, that a re-run during the preparation
pointed to the upgrade runbook, and that two builds of one version could not be told apart. The
screens follow the 2026-12-18 redesign: line 1 the outcome, one next: and its block, details:
after a stop; each step, the verdict and the warnings go to install.log. The PATH holds only
the stubs and the few real tools the script needs, so a psql or mysql of the machine running
the tests does not change the outcome."""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Callable, Optional

import pytest

from dsql_fallback_replicator.cli.output import copy_marker

ROOT = Path(__file__).resolve().parents[2]
TOOLS = ("dirname", "install", "chmod", "mkdir", "sed", "cat", "date", "mktemp", "rm", "tr", "tail", "sleep")
SHELLS = [name for name in ("sh", "dash") if shutil.which(name)]
# A build as this version's module names it (its text: the commit's 7 digits) and its whole id,
# which install.sh compares; the build before it as an older build's module named it (12 digits).
BUILD = "dsql-fallback-replicator 0.1.0 (commit 7f3e2a1)"
BUILD_ID = "7f3e2a1c9b04/2026-12-02"
OLDER = "dsql-fallback-replicator 0.0.9 (build 1111aaaa2222, 2026-11-01)"
OLDER_ID = "1111aaaa2222/2026-11-01"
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
# from before the version module) and its id from $T/installed-id (none: a module without
# build_id), and pip's install of the replicator puts $T/new-build and $T/new-id there.
STUBS = {
    # show reads the unit's state from $T/state-<unit> (the last word): a unit without one is
    # inactive, as systemctl shows a unit that does not exist (the resync's, between resyncs).
    "systemctl": 'case "$1" in show) for u; do :; done; cat "$T/state-$u" 2> /dev/null || echo inactive;; '
                 'is-enabled) cat "$T/enabled"; grep -qx enabled "$T/enabled";; '
                 'daemon-reload) [ ! -f "$T/reload-fails" ];; esac',
    "id": "exit 1",
    "useradd": "",
    # -I: install.sh reads a wheel's meta/schema.py as a zip member, with a real python.
    "python3.11": 'if [ "$1" = -I ]; then exec "$REAL_PYTHON" "$@"; fi\n'
                  'mkdir -p "$VENV/bin"\nln -sf "$STUBS/pip" "$VENV/bin/pip"\n'
                  'ln -sf "$STUBS/replicator" "$VENV/bin/dsql-fallback-replicator"\n'
                  'ln -sf "$STUBS/python" "$VENV/bin/python"',
    # pip's install of the replicator puts the build's meta/schema.py ($T/new-schema) in the venv.
    "pip": 'echo "Collecting boto3 (pip on stdout)"\necho "WARNING: Running pip as the root user" >&2\n'
           '[ ! -f "$T/pip-says" ] || cat "$T/pip-says" >&2\n[ ! -f "$T/pip-sleeps" ] || sleep "$(cat "$T/pip-sleeps")"\n'
           '[ ! -f "$T/pip-fails" ] || exit 1\n'
           'case "$*" in *--force-reinstall*) if [ -f "$T/new-build" ]; then cp "$T/new-build" "$T/installed-build"; '
           'else rm -f "$T/installed-build"; fi\n'
           '  if [ -f "$T/new-id" ]; then cp "$T/new-id" "$T/installed-id"; else rm -f "$T/installed-id"; fi\n'
           f'  s="$DFR_INSTALL_ROOT/{SCHEMA_INSTALLED}"; if [ -f "$T/new-schema" ]; then mkdir -p "$(dirname "$s")" '
           '&& cp "$T/new-schema" "$s"; else rm -f "$s"; fi;; esac',
    "python": '[ "$1 $2" = "-I -c" ] || exit 9\n'
              'case "$3" in *build_id*) f="$T/installed-id";; *) f="$T/installed-build";; esac\n'
              '[ -f "$f" ] || exit 1\ncat "$f"',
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
        self.build(BUILD, BUILD_ID)
        self.schema(REAL_SCHEMA)

    @property
    def clients(self) -> Path:
        return self.t / "clients"

    @property
    def activity(self) -> Path:
        return self.root / "var/log/dsql-fallback-replicator/activity.log"

    @property
    def install_log(self) -> Path:
        return self.root / "var/log/dsql-fallback-replicator/install.log"

    def logged(self) -> str:
        """install.log of the last run: what the screens leave out (canonical 3 of 2026-12-18)."""
        return self.install_log.read_text(encoding="utf-8")

    def service(self, state: str, enabled: str = "disabled") -> None:
        self.unit("dsql-fallback-replicator.service", state)
        (self.t / "enabled").write_text(f"{enabled}\n")

    def unit(self, name: str, state: str) -> None:
        """What systemctl show says of the unit's ActiveState."""
        (self.t / f"state-{name}").write_text(f"{state}\n" if state else "")

    def build(self, text: Optional[str], ident: Optional[str] = None) -> None:
        """The build the next install brings: None is one without the version module (aa4bdda).
        ``ident``: what its build_id (and the day) reads, ``7f3e2a1c9b04/2026-12-02``; None: a
        module without build_id, whose id install.sh reads from the text."""
        for name, value in (("new-build", text), ("new-id", ident)):
            new = self.t / name
            if value is None:
                new.unlink(missing_ok=True)
            else:
                new.write_text(value + "\n")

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

    def environment(self) -> dict[str, str]:
        path = [self.clients, self.stubs / "bin", *([self.stubs / "dnf"] if self.with_dnf else []),
                *([self.stubs / "git"] if self.with_git else []),
                *([self.stubs / "sha"] if self.with_sha256sum else []), self.stubs / "tools"]
        return {"PATH": os.pathsep.join(map(str, path)), "DFR_INSTALL_ROOT": str(self.root), "HOME": str(self.root),
                "T": str(self.t), "STUBS": str(self.stubs / "bin"), "REAL_PYTHON": sys.executable,
                "VENV": str(self.root / "opt/dsql-fallback-replicator"), **self.env}

    def run_line(self, line: str, *args: str) -> subprocess.CompletedProcess[str]:
        """A command line run by the shell on the stubbed host, as an operator pastes it."""
        return subprocess.run([self.shell, "-c", line, *args], capture_output=True, text=True,
                              env=self.environment(), timeout=30)

    def on_a_terminal(self, *args: str, interrupt: str = "", once: Optional[Callable[[], bool]] = None,
                      limit: float = 120.0) -> tuple[int, str, bool]:
        """install.sh with its output on a pseudo-terminal: its exit code, what the terminal got
        (its \\r\\n as \\n), and whether every writer had closed the terminal when it ended (no
        ticker left behind). ``interrupt``: Ctrl-C (SIGINT to its process group, as a terminal
        sends it) once the terminal shows this text, and ``once`` holds when given (the step's
        child has started: a Ctrl-C before it would not show that it reaches the child). ``limit``:
        the seconds it may take, generous for a loaded machine (8 pytest processes at once)."""
        import pty
        import select
        import signal
        import time

        def foreground() -> None:
            # Ctrl-C as a terminal's foreground job gets it, whatever started pytest: a job in the
            # background of a non-interactive shell (several test runs at once, `… &`) starts with
            # SIGINT ignored, and an ignored signal is inherited, so that install.sh could neither
            # trap it nor pass it on to pip, and pip would run to its end.
            signal.signal(signal.SIGINT, signal.SIG_DFL)

        leader, follower = pty.openpty()
        # A process group of its own, in this session: a new session's leader that exits revokes
        # the terminal on macOS, which would hide a ticker left behind.
        child = subprocess.Popen([self.shell, str(self.bundle / "deploy" / "install.sh"), *args], stdin=follower,
                                 stdout=follower, stderr=follower, env={**self.environment(), "TERM": "xterm"},
                                 process_group=0, preexec_fn=foreground)
        os.close(follower)
        shown = b""
        closed = sent = False
        deadline = time.monotonic() + limit
        while time.monotonic() < deadline:
            if interrupt and not sent and interrupt.encode() in shown and (once is None or once()):
                os.killpg(child.pid, signal.SIGINT)
                sent = True
            if child.poll() is not None and not select.select([leader], [], [], 0.5)[0]:
                break                                   # it ended, and nothing more comes
            if select.select([leader], [], [], 0.1)[0]:
                try:
                    chunk = os.read(leader, 4096)
                except OSError:                         # EIO: the last writer closed the terminal
                    closed = True
                    break
                if not chunk:
                    closed = True
                    break
                shown += chunk
        child.wait(timeout=30)
        os.close(leader)
        assert not interrupt or sent, f"never interrupted: {shown!r}"
        return child.returncode, shown.decode("utf-8", "replace").replace("\r\n", "\n"), closed

    def typed_ctrl_c(self, *args: str, when: Callable[[], bool], limit: float = 120.0) -> tuple[int, str]:
        """install.sh on a pseudo-terminal that is its controlling terminal (pty.fork: a session of
        its own), with a Ctrl-C typed on it (``\\x03``) once ``when`` holds: the terminal's line
        discipline sends SIGINT to its foreground job and echoes ``^C`` where the cursor is, as an
        operator's terminal does (G01-F1: line 1 was glued to that echo). Its exit code and what
        the terminal got as it got it (``\\r\\n``: the terminal's newline)."""
        import pty
        import select
        import signal
        import time

        argv = [self.shell, str(self.bundle / "deploy" / "install.sh"), *args]
        env = {**self.environment(), "TERM": "xterm"}
        pid, leader = pty.fork()
        if pid == 0:                                    # the child: install.sh, Ctrl-C as a terminal's job gets it
            try:
                signal.signal(signal.SIGINT, signal.SIG_DFL)
                os.execve(self.shell, argv, env)
            finally:
                os._exit(127)
        shown = b""
        typed = False
        deadline = time.monotonic() + limit
        try:
            while time.monotonic() < deadline:
                if not typed and when():
                    os.write(leader, b"\x03")
                    typed = True
                if select.select([leader], [], [], 0.1)[0]:
                    try:
                        chunk = os.read(leader, 4096)
                    except OSError:                     # EIO: the last writer closed the terminal
                        break
                    if not chunk:
                        break
                    shown += chunk
        finally:
            if time.monotonic() >= deadline:
                os.kill(pid, signal.SIGKILL)
            code = os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])
            os.close(leader)
        assert typed, f"never typed Ctrl-C: {shown!r}"
        return code, shown.decode("utf-8", "replace")

    def slow(self, name: str, body: str) -> None:
        """A wrapper first on PATH around the stub ``name``: ``body`` runs first (a sleep, so that a
        Ctrl-C lands in that command), then the stub."""
        wrapper = self.clients / name
        wrapper.write_text(f'#!/bin/sh\n{body}\nexec "$STUBS/{name}" "$@"\n')
        wrapper.chmod(0o755)

    def slow_clock(self, tmp_path: Path) -> None:
        """A date first on PATH whose first ``date +%s`` (the start) is 1000 and every later one
        1065: the run took 1m 5s."""
        clock = tmp_path / "clock"
        clock.mkdir()
        real = shutil.which("date")
        (clock / "date").write_text(f'#!/bin/sh\nif [ "$1" = +%s ]; then\n  if [ -f "$T/started" ]; then echo 1065; '
                                    f'else : > "$T/started"; echo 1000; fi\n  exit 0\nfi\nexec {real} "$@"\n')
        (clock / "date").chmod(0o755)
        self.clients.joinpath("date").symlink_to(clock / "date")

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


VERDICTS = ("installed: ", "reinstalled: ", "reinstalled, the same build: ", "upgraded: ", "downgraded: ",
            "changed to another build: ")


def verdict(host: Host) -> list[str]:
    """install.log's verdict: its line, the lines it wraps onto and the arrow line (indent 2), the
    items after it (``  ! …``, ``  _dfr_meta …``) left out."""
    lines = host.logged().splitlines()
    start = next(n for n, line in enumerate(lines) if line.startswith(VERDICTS))
    block = [lines[start]]
    for line in lines[start + 1:]:
        if not line.startswith("  ") or line.startswith(("  !", "  _")):
            break
        block.append(line)
    return block


def first_line(done: subprocess.CompletedProcess[str]) -> str:
    return done.stdout.splitlines()[0]


def command_after(lines: list[str], index: int) -> tuple[list[str], str]:
    """The command printed from lines[index] on: its lines (up to the one without " \\") and the
    command as one line."""
    block = []
    for line in lines[index:]:
        block.append(line)
        if not line.endswith(" \\"):
            break
    return block, " ".join(line.strip().removesuffix(" \\").strip() for line in block)


def block_after(lines: list[str], index: int) -> list[str]:
    """The lines to paste under the next: line at lines[index]: between the copy markers from 2
    lines on, else the one line after it."""
    if not lines[index + 1].startswith("  -- copy from here: "):
        return [lines[index + 1]]
    end = lines.index(copy_marker(None, indent=2), index + 2)
    assert lines[index + 1] == copy_marker(end - index - 2, indent=2), lines
    return lines[index + 2:end]


def assert_log_layout(host: Host) -> None:
    """install.log's lines within 76 columns too, but for those naming the test's long paths."""
    assert_layout("\n".join(line for line in host.logged().splitlines()
                             if str(host.bundle) not in line and str(host.root) not in line))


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


FRESH = ["done: installed 0.1.0, commit 7f3e2a1", "", "next: [host] write the configuration:", "    dfr configure"]


def test_a_clean_install_prints_what_it_installed_and_next(host: Host) -> None:
    """The screen is the outcome and the next step (canonical 3 of 2026-12-18); each step, its
    time and the verdict go to install.log. pip's and dnf's own output goes nowhere unless they
    fail."""
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == FRESH            # a stubbed run takes under a minute: no total
    assert done.stderr == ""                            # no terminal: no live line
    log = host.logged().splitlines()
    assert re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d UTC  install\.sh  \(by .*\)", log[0]), log
    assert log[1] == f"source: the bundle {host.bundle}, dist/{WHEEL}"
    for step in ("python3.11: there already", "the user dfr: created", "the virtual environment: created",
                 "the files: installed (the runbook, the guides, the dfr wrapper, the unit)"):
        assert step in log, log
    assert any(re.fullmatch(r"installing the replicator and its dependencies \(pip\): \d+s", line) for line in log)
    assert any(re.fullmatch(r"installing psql \(dnf\): postgresql17, \d+s", line) for line in log)
    assert "installed: dsql-fallback-replicator 0.1.0 (commit 7f3e2a1), built 2026-12-02" in log
    assert log[-4:] == FRESH                            # the screen, as it was printed
    assert "Collecting" not in host.logged() and "WARNING" not in host.logged()
    assert host.log("pip")


def test_postgresql16_where_the_release_has_no_postgresql17(host: Host) -> None:
    host.dnf(missing="postgresql17")
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert host.log("dnf") == ["dnf install -y -q postgresql17", "dnf install -y -q postgresql16"]
    assert done.stderr == ""                # INST-2: dnf's line for the package it fell back from is not shown
    assert any(line.startswith("installing psql (dnf): postgresql16, ") for line in host.logged().splitlines())
    assert "No match" not in host.logged()


def test_a_client_dnf_cannot_install_is_a_warning_and_the_install_goes_on(host: Host) -> None:
    """The regression: under set -eu a failed dnf for psql stopped the install before pip. The
    warning, its command and dnf's own lines are in install.log; the screen is the clean one: dfr
    shell names a client it needs (canonical 3 of 2026-12-18, 7)."""
    host.dnf(failing=True)
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == FRESH and done.stderr == ""
    assert host.log("pip")                                                 # the replicator is installed
    log = host.logged()
    assert words(log).count("warning: psql is not installed (dfr shell needs it): dnf could not install "
                            "postgresql17 or postgresql16; to install it later, on this host:") == 1
    # The command alone on its line, every package in turn: an older release has no postgresql17.
    lines = log.splitlines()
    command = lines.index("    sudo dnf install -y postgresql17 || sudo dnf install -y postgresql16")
    assert lines[command + 1:command + 3] == ["  dnf (postgresql17): Error: cannot download repomd.xml",
                                              "  dnf (postgresql16): Error: cannot download repomd.xml"]
    assert "stopped at" not in log
    assert_log_layout(host)


def test_a_package_without_the_command_is_a_warning_not_a_client(host: Host) -> None:
    """dnf succeeding is not enough: the summary and dfr shell need the command itself."""
    host.dnf(empty="mariadb1011")
    done = host.run("--with-mysql-client")
    assert done.returncode == 0, done.stderr
    assert done.stderr == ""
    log = words(host.logged())
    assert "warning: dnf installed mariadb1011, but this host still has no mysql command; dfr shell needs it" in log


def test_a_host_without_dnf_warns_and_installs(host: Host) -> None:
    host.with_dnf = False
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == FRESH and done.stderr == ""
    assert "warning: psql is not installed and this host has no dnf" in host.logged()


def test_the_mysql_client_on_request_and_no_client_on_request(host: Host) -> None:
    done = host.run("--with-mysql-client")
    assert done.returncode == 0, done.stderr
    assert host.log("dnf") == ["dnf install -y -q postgresql17", "dnf install -y -q mariadb1011"]
    assert any(line.startswith("installing mysql (dnf): mariadb1011, ") for line in host.logged().splitlines())
    assert done.stderr == ""
    host.calls.write_text("")
    for name in ("psql", "mariadb"):
        (host.clients / name).unlink()
    done = host.run("--no-sql-clients")
    assert done.returncode == 0, done.stderr
    assert host.log("dnf") == [] and done.stderr == ""           # none asked for: none missing
    assert not [line for line in host.logged().splitlines()
                if line.startswith(("installing psql", "installing mysql", "psql:", "mysql:", "warning:"))]


def test_options_it_does_not_take_are_refused(host: Host) -> None:
    """A refusal: why, then next: and the line to run (canonical 1 of 2026-12-18); here its --help."""
    for args, why in ((["--with-mysql"], "unknown option --with-mysql"),
                      (["--allow-older"], "unknown option --allow-older"),
                      (["--with-mysql-client", "--no-sql-clients"],
                       "--with-mysql-client and --no-sql-clients exclude each other")):
        done = host.run(*args)
        assert done.returncode == 1 and done.stdout == "", done.stderr
        lines = done.stderr.splitlines()
        assert lines[:3] == [f"refused: {why}", "", "next: [host] see the options it takes:"], lines
        block = block_after(lines, 2)
        assert command_after(block, 0)[1] == f"sh {host.bundle}/deploy/install.sh --help"
        assert not host.log("pip") and not host.install_log.exists()          # refused before it opened
        help_text = host.run_line(command_after(block, 0)[1])
        assert help_text.returncode == 0 and "--allow-older-schema" in help_text.stdout


def _refused(host: Host, done: subprocess.CompletedProcess[str], why: str, fix: str) -> list[str]:
    """The refusal's 3 lines checked; the block to paste."""
    assert done.returncode == 1 and done.stdout == "", done.stderr
    lines = done.stderr.splitlines()
    assert lines[:3] == [f"refused: {why}", "", f"next: [host] {fix}:"], lines
    block = block_after(lines, 2)
    assert lines[-1] == (copy_marker(None, indent=2) if len(block) > 1 else block[-1])   # nothing after it
    assert_layout(done.stderr, long_words=(str(host.bundle),))
    assert not host.log("pip") and not host.log("dnf") and not (host.root / "usr/local/bin/dfr").exists()
    assert host.logged().splitlines()[-len(lines):] == lines                   # and in install.log
    return block


@pytest.mark.parametrize("state", ["active", "activating", "deactivating", "reloading", ""])
def test_only_a_stopped_service_is_upgraded(host: Host, state: str) -> None:
    """activating is a start or a restart after a crash (Restart=on-failure): systemd could start
    run against a half-installed package. A running service: one block, dfr stop && the install
    (dfr stop asks nothing: decision 2 of 2026-12-18)."""
    host.service(state)
    done = host.run("--with-mysql-client")
    again = f"sudo sh {host.bundle}/deploy/install.sh --with-mysql-client"
    if state == "":
        block = _refused(host, done, "systemctl cannot tell whether dsql-fallback-replicator.service runs",
                         "run it again on a host with systemd")
        assert command_after(block, 0)[1] == again
    elif state == "deactivating":
        block = _refused(host, done, "the service is stopping", "once it has stopped, run the install again")
        assert command_after(block, 0)[1] == again
    else:
        block = _refused(host, done, "the service is running", "stop it, then run the install again")
        assert block[0] == "    dfr stop && \\" and block[1].startswith("      sudo sh ")
        assert command_after(block, 0)[1] == f"dfr stop && {again}"
        assert f"refused: the service is running (systemctl: {state})" in host.logged()
    assert not host.activity.exists()                   # a refusal of this kind is no run of note


@pytest.mark.parametrize("state", ["inactive", "failed"])
def test_a_stopped_or_failed_service_is_upgraded(host: Host, state: str) -> None:
    host.service(state)
    assert host.run().returncode == 0


@pytest.mark.parametrize("state", ["active", "activating", "deactivating"])
def test_install_refuses_while_a_resync_runs(host: Host, state: str) -> None:
    """A resync in the background (its transient unit) runs the installed files as the service
    does: refused like a running service, before anything is copied. No stop is offered: a resync
    stopped part way leaves its tables half-reloaded until it runs again (BROKEN,
    resync_unfinished); install.log says so."""
    host.unit("dsql-fallback-replicator-resync", state)
    done = host.run("--with-mysql-client")
    block = _refused(host, done, "a resync is running", "once the resync has ended, run the install again")
    assert command_after(block, 0)[1] == f"sudo sh {host.bundle}/deploy/install.sh --with-mysql-client"
    assert host.log("systemctl") == ["systemctl show --property=ActiveState --value dsql-fallback-replicator.service",
                                     "systemctl show --property=ActiveState --value dsql-fallback-replicator-resync"]
    assert "stop" not in " ".join(block)
    assert words(host.logged()).count(f"a resync is {state} (dsql-fallback-replicator-resync): a resync stopped "
                                      "part way leaves its tables half-reloaded until it runs again") == 1


@pytest.mark.parametrize("state", ["inactive", "failed"])
def test_a_resync_that_ended_does_not_stop_the_install(host: Host, state: str) -> None:
    host.unit("dsql-fallback-replicator-resync", state)
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == FRESH


def test_a_running_service_is_named_before_a_resync(host: Host) -> None:
    """Both running: the service's refusal (dfr stop) comes first; the resync's on the next run."""
    host.service("active")
    host.unit("dsql-fallback-replicator-resync", "active")
    done = host.run()
    assert done.returncode == 1 and done.stderr.startswith("refused: the service is running\n")
    assert "resync" not in done.stderr


# What pip prints when it cannot reach the index (urllib3's retries), and when a hash differs.
UNREACHABLE = ("WARNING: Retrying (Retry(total=4)) after connection broken by 'NewConnectionError("
               "'<pip._vendor.urllib3.connection.HTTPSConnection object>: Failed to establish a new connection: "
               "[Errno 101] Network is unreachable')': https://user:secret@pypi.example/simple/boto3/\n"
               "ERROR: Could not find a version that satisfies the requirement boto3==1.0\n")
HASHES = ("ERROR: THESE PACKAGES DO NOT MATCH THE HASHES FROM THE REQUIREMENTS FILE.\n"
          "    boto3==1.0 from https://files.pythonhosted.org/boto3-1.0.whl:\n")


def _details(host: Host) -> str:
    return f"details: sudo cat {host.install_log}"


@pytest.mark.parametrize("cause", ["unreachable", "hashes"])
def test_a_failure_names_the_step_it_stopped_at(host: Host, cause: str) -> None:
    """Where it stopped and why, what is done and what is left, the house next: line with the
    step's remedy and the command, then details: (canonical 1 and 3 of 2026-12-18). pip's output
    is in install.log, a URL's password masked, never on the screen."""
    (host.t / "pip-fails").write_text("")
    (host.t / "pip-says").write_text(UNREACHABLE if cause == "unreachable" else HASHES)
    done = host.run()
    assert done.returncode == 1 and done.stdout == ""
    lines = done.stderr.splitlines()
    why, fix = (("pip could not reach PyPI", "give the host access to PyPI") if cause == "unreachable"
                else ("pip could not install them", "fix what pip reported"))
    assert lines[:5] == [f"stopped at the dependencies: {why}",
                         "  done   python3.11, the user dfr, the virtual environment",
                         "  to do  the dependencies, the replicator, the files, systemd, psql",
                         "", f"next: [host] {fix}, then run it again:"], lines
    block = block_after(lines, 4)
    assert command_after(block, 0)[1] == f"sudo sh {host.bundle}/deploy/install.sh"
    assert lines[-2:] == ["", _details(host)]
    assert lines[5 + len(block) + 2 * (len(block) > 1)] == ""      # the block, then one blank line
    log = host.logged()
    # pip's own output, in install.log because it failed; on the screen, nothing of it.
    assert "Collecting boto3 (pip on stdout)" in log and "WARNING: Running pip" in log
    assert "Collecting" not in done.stderr and "WARNING" not in done.stderr
    assert "secret" not in log and ("https://***@pypi.example/simple/boto3/" in log) == (cause == "unreachable")
    logged = log.splitlines()
    at = logged.index(lines[0])
    assert logged[at:at + len(lines) - 2] == lines[:-2]                    # the screen, in install.log
    assert ("or give it a mirror of PyPI, then run it again:\n    sudo PIP_INDEX_URL=<mirror> sh" in log) == (
        cause == "unreachable")
    assert not host.log("dnf")                         # the clients come after the replicator
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(
        " · stopped at the dependencies")


def test_a_stop_late_names_its_steps_as_a_range(host: Host) -> None:
    """A done row longer than the line: its first and last step and how many (canonical 1)."""
    (host.t / "reload-fails").write_text("")
    done = host.run("--with-mysql-client")
    assert done.returncode == 1
    lines = done.stderr.splitlines()
    assert lines[:3] == ["stopped at systemd: systemctl daemon-reload failed",
                         "  done   python3.11 to the files (6 steps)",
                         "  to do  systemd, psql, mysql"], lines
    assert lines[4] == "next: [host] run it again:"
    assert_layout("\n".join(lines[:5]))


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


NEXT_CONFIGURE = ["next: [host] write the configuration:", "    dfr configure"]
# After an upgrade of a service started before, whatever this build does to _dfr_meta: dfr start
# says so and asks before its init migrates it (decision 2 of 2026-12-18).
NEXT_START = ["next: [host] start replication again:", "    dfr start"]
NEXT_DFR = ["next: [host] see what is left to do:", "    dfr"]
DONE = "done: installed 0.1.0, commit 7f3e2a1"


def test_the_next_step_follows_the_state(host: Host) -> None:
    """One command per state (S43, §8.5): dfr configure installs the configuration itself (no
    > FILE, no cd ~); dfr start joins init when the upgrade updates _dfr_meta, so dfr init is
    not printed before it; a re-run during the preparation gets dfr, which names the step."""
    def ends(expected: list[str]) -> bool:
        return host.run().stdout.splitlines() == [DONE, "", *expected]

    assert ends(NEXT_CONFIGURE)
    (host.root / "etc/dsql-fallback-replicator/config.yaml").write_text("x: 1\n")
    assert ends(NEXT_DFR)                               # a re-run before the cut over: not the upgrade runbook
    host.service("inactive", enabled="enabled")         # dfr start enabled it, dfr stop kept it: an upgrade
    assert ends(NEXT_START)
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


def test_a_stubbed_clock_past_a_minute_ends_line_1_with_the_total(host: Host, stubs: Path, tmp_path: Path) -> None:
    """From 60 s on, line 1 ends with the run's total (STYLE's total, as dfr's screens): the first
    date +%s is the start, every later one 65 s after it."""
    host.slow_clock(tmp_path)
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines()[0] == f"{DONE} (1m 5s)"
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(
        "→ exit 0 · 1m 5s · installed 0.1.0 (7f3e2a1)")
    (host.t / "started").unlink()
    (host.t / "pip-fails").write_text("")
    stopped = host.run()
    assert stopped.stderr.splitlines()[0] == "stopped at the dependencies: pip could not install them (1m 5s)"


def test_an_upgrade_from_a_build_without_the_version_module(host: Host) -> None:
    """aa4bdda has no version module: its build reads as not recorded, from its --version."""
    host.build(None)
    first = host.run()
    assert first.returncode == 0, first.stderr
    assert first.stdout.splitlines() == ["done: installed 0.1.0, commit not recorded", "", *NEXT_CONFIGURE]
    assert words(" ".join(verdict(host))) == "installed: dsql-fallback-replicator 0.1.0 (commit not recorded)"
    host.build(BUILD, BUILD_ID)
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [DONE, "", *NEXT_CONFIGURE]
    # INST-4; the same version and no git to read the commits' history: another build (D14), in
    # install.log; a build is never split inside.
    assert verdict(host) == ["changed to another build: dsql-fallback-replicator 0.1.0",
                             "  (commit not recorded)", "  → 0.1.0 (commit 7f3e2a1), built 2026-12-02"]
    # The old build was read before pip replaced it, the new one after, as dfr would run it: its
    # text and its whole id each.
    host.calls.write_text("")
    host.build(BUILD.replace("7f3e2a1", "8a8a8a8"), "8a8a8a8a8a8a/2026-12-02")
    assert host.run().returncode == 0
    calls = host.calls.read_text().splitlines()
    pythons = [i for i, line in enumerate(calls) if line.startswith("python -I -c ")]
    reinstall = next(i for i, line in enumerate(calls) if line.startswith("pip ") and "--force-reinstall" in line)
    assert len(pythons) == 4
    assert pythons[1] < reinstall < pythons[2]
    assert "from dsql_fallback_replicator import version; print(version.text())" in calls[pythons[2]]
    assert "version.build_id(b)" in calls[pythons[3]]
    assert verdict(host)[-1] == "  → 0.1.0 (commit 8a8a8a8), built 2026-12-02"
    assert_log_layout(host)


def test_an_upgrade_between_two_builds_and_a_reinstall(host: Host) -> None:
    """0.0.9 to 0.1.0 with no git to read the commits' history: upgraded, by the versions (D14)."""
    host.build(OLDER, OLDER_ID)
    assert host.run().returncode == 0
    host.build(BUILD, BUILD_ID)
    upgraded = host.run()
    assert upgraded.stdout.splitlines() == [DONE, "", *NEXT_CONFIGURE]
    assert verdict(host) == [f"upgraded: {OLDER}", "  → 0.1.0 (commit 7f3e2a1), built 2026-12-02"]
    again = host.run()
    assert again.stdout.splitlines() == [DONE, "", *NEXT_CONFIGURE]
    assert verdict(host) == ["reinstalled, the same build: dsql-fallback-replicator 0.1.0",
                             "  (commit 7f3e2a1), built 2026-12-02"]


def test_the_same_commit_built_on_another_day_is_a_reinstall(host: Host) -> None:
    """install.sh run again without a git pull, a day later: the build date differs, not the build."""
    host.build(BUILD, "7f3e2a1c9b04/2026-12-01")
    assert host.run().returncode == 0
    host.build(BUILD, BUILD_ID)
    done = host.run()
    assert done.stdout.splitlines()[0] == DONE
    assert words(" ".join(verdict(host))) == f"reinstalled, the same build: {BUILD}, built 2026-12-02"
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(" · installed 0.1.0 (7f3e2a1)")


def test_a_reinstall_across_the_text_change_is_a_reinstall(host: Host) -> None:
    """The build before names its commit with 12 digits and has no build_id, this one with 7 and
    has it: the same commit is the same build, read from the whole id, never from the text."""
    host.build("dsql-fallback-replicator 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)")
    assert host.run().returncode == 0
    host.build(BUILD, BUILD_ID)
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines()[0] == DONE
    assert verdict(host)[0].startswith("reinstalled, the same build: ")
    assert "upgraded" not in host.logged() and "changed to another build" not in host.logged()
    host.build(BUILD.replace("7f3e2a1", "7f3e2a2"), "7f3e2a2c9b04/2026-12-02")    # another commit, 7 digits apart
    assert host.run().returncode == 0
    assert verdict(host)[0].startswith("changed to another build: ")


@pytest.mark.parametrize("build, ident, commit, recorded", [
    ("dsql-fallback-replicator 0.1.0 (commit 7f3e2a1+dirty)", "7f3e2a1c9b04+dirty/2026-12-02", "commit 7f3e2a1+dirty",
     "7f3e2a1+dirty"),
    ("dsql-fallback-replicator 0.1.0 (commit not recorded)", "/", "commit not recorded", "commit not recorded")])
def test_a_reinstall_is_the_same_build_only_when_a_clean_commit_says_so(host: Host, build: str, ident: str,
                                                                         commit: str, recorded: str) -> None:
    """No commit (a tarball's, an export's) or a dirty one, the same version and schema: the
    verdict cannot tell two builds apart, so it claims no more than ``reinstalled:`` with the
    build as it reads (batch C's review, C-UX-2; re-test Q-14: never "the same build"), and the
    same schema says nothing (Q-15)."""
    host.build(build, ident)
    assert host.run().returncode == 0
    done = host.run()
    assert done.stdout.splitlines()[0] == f"done: installed 0.1.0, {commit}"
    built = ", built 2026-12-02" if "/2026" in ident else ""
    assert words(" ".join(verdict(host))) == f"reinstalled: {build}{built}"
    assert "the same build" not in host.logged() and "cannot tell" not in host.logged()
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(f" · installed 0.1.0 ({recorded})")
    assert_log_layout(host)


@pytest.mark.parametrize("enabled", ["enabled", "disabled"])
def test_two_builds_without_a_commit_are_told_apart_by_their_schemas(host: Host, enabled: str) -> None:
    """The re-test's install from a git ls-files tarball (no _build.py, so no commit on either
    side, and the same __version__): a schema read on both sides and different is another build,
    never reinstalled (batch C's review, C-UX-2). install.log says what this build does, not what
    the target holds, whether the next step is dfr start or dfr (C-UX-4)."""
    unknown = "dsql-fallback-replicator 0.1.0 (commit not recorded)"
    (host.root / "etc/dsql-fallback-replicator").mkdir(parents=True, exist_ok=True)
    (host.root / "etc/dsql-fallback-replicator/config.yaml").write_text("x: 1\n")
    host.service("inactive", enabled=enabled)
    host.build(unknown, "/")
    host.installed_schema(None)
    assert host.run().returncode == 0
    host.installed_schema(schema_text(1))
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == ["done: installed 0.1.0, commit not recorded", "",
                                        *(NEXT_START if enabled == "enabled" else NEXT_DFR)]
    assert words(" ".join(verdict(host))) == f"changed to another build: {unknown} → 0.1.0 (commit not recorded)"
    lines = host.logged().splitlines()
    assert lines[lines.index(MIGRATING[0]):][:2] == MIGRATING
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(
        " · installed 0.1.0 (commit not recorded)")
    assert "reinstalled" not in host.logged()


def test_the_activity_log_gets_one_line_and_is_dfrs(host: Host) -> None:
    """Created as dfr's (0640) before the first line: a log root created stops every later dfr
    command from writing its own. Each line in dfr's own form, which dfr logs --activity reads."""
    from dsql_fallback_replicator import activity

    host.env = {"SUDO_USER": "ssm-user"}
    host.build(None)
    assert host.run().returncode == 0
    assert stat.S_IMODE(host.activity.stat().st_mode) == 0o640
    assert f"chown dfr:dfr {host.activity}" in host.owners()
    host.build(BUILD, BUILD_ID)
    assert host.run("--with-mysql-client").returncode == 0
    lines = host.activity.read_text(encoding="utf-8").splitlines()
    stamp = r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ"
    assert re.fullmatch(rf"{stamp}  ssm-user  install\.sh  → exit 0 · \d+s · installed 0\.1\.0 "
                        r"\(commit not recorded\)", lines[0]), lines
    assert re.fullmatch(rf"{stamp}  ssm-user  install\.sh --with-mysql-client  → exit 0 · \d+s · "
                        r"installed 0\.1\.0 \(7f3e2a1\)", lines[1]), lines
    assert host.owners().count(f"chown dfr:dfr {host.activity}") == 1          # only when it created it
    (host.t / "pip-fails").write_text("")
    assert host.run().returncode != 0
    lines = host.activity.read_text(encoding="utf-8").splitlines()
    assert re.fullmatch(rf"{stamp}  ssm-user  install\.sh  → exit 1 · \d+s · stopped at the dependencies",
                        lines[-1]), lines
    entries = [activity.parse_line(line) for line in lines]
    assert all(entries) and len(lines) == 3, lines
    assert [(entry.command, entry.exit_code) for entry in entries if entry] == [
        ("install.sh", 0), ("install.sh --with-mysql-client", 0), ("install.sh", 1)]
    assert not [line for line in lines if line.startswith("    | ")]


def test_a_first_install_that_stops_early_writes_install_log_and_a_record(host: Host) -> None:
    """install.log from the run's first line; the activity log once its directory is there (on a
    host, once the user dfr is: a file root owns would stop dfr's commands writing theirs)."""
    (host.t / "pip-fails").write_text("")
    assert host.run().returncode != 0
    assert host.logged().splitlines()[0].endswith("  install.sh  (by ?)")
    assert stat.S_IMODE(host.install_log.stat().st_mode) == 0o600
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(" · stopped at the dependencies")


def test_install_log_keeps_the_run_before_and_never_follows_a_link(host: Host, tmp_path: Path) -> None:
    """dfr owns the log directory: a link it put at install.log (or install.log.1) is replaced,
    never written through; the run before is install.log.1."""
    assert host.run().returncode == 0
    first = host.logged()
    elsewhere = tmp_path / "elsewhere"
    elsewhere.write_text("not the log\n")
    assert host.run("--no-sql-clients").returncode == 0
    previous = host.install_log.with_name("install.log.1")
    assert previous.read_text(encoding="utf-8") == first
    assert "install.sh --no-sql-clients" in host.logged().splitlines()[0]
    for link in (host.install_log, previous):
        link.unlink()
        link.symlink_to(elsewhere)
        assert host.run().returncode == 0
        assert elsewhere.read_text() == "not the log\n"
        assert not host.install_log.is_symlink() and host.logged().splitlines()[-4:] == FRESH
    assert not [path.name for path in host.install_log.parent.iterdir() if path.name.startswith(".install.log")]


def test_no_live_line_without_a_terminal(host: Host) -> None:
    """The live line is drawn on a terminal only: a log, a pipe or a test sees none of it."""
    (host.t / "pip-sleeps").write_text("1.2")
    done = host.run()
    assert done.returncode == 0 and done.stderr == ""
    assert "\u25cc" not in done.stdout and "\r" not in done.stdout + done.stderr


# The live line (STYLE's progress rule): "  ◌ <what>, <elapsed>", redrawn in place, its ◌ dim and
# its time cyan (the retest guide check of 2026-12-21).
LIVE = "\r\x1b[K  \x1b[2m\u25cc\x1b[m installing the replicator and its dependencies, \x1b[36m"
ERASE = "\r\x1b[K"


@pytest.mark.parametrize(("no_color", "drawn"), [
    ("", LIVE + "0s\x1b[m"),
    ("1", "\r\x1b[K  \u25cc installing the replicator and its dependencies, 0s"),
])
def test_the_live_line_paints_its_mark_dim_and_its_time_cyan_but_with_no_color(host: Host, no_color: str,
                                                                                 drawn: str) -> None:
    """The retest guide check of 2026-12-21: install.sh's live line is painted as the host's
    (``live_line.painted``, decision C of 2026-12-20): the ◌ dim and the ticking time cyan (SGR
    36, not bold); NO_COLOR set (not empty) leaves it plain. The screen after it has no escape."""
    host.env["NO_COLOR"] = no_color
    (host.t / "pip-sleeps").write_text("1.5")
    code, shown, closed = host.on_a_terminal()
    assert code == 0 and closed, shown
    assert drawn in shown or drawn.replace("0s", "1s") in shown, shown
    assert ("\x1b[36m" in shown) is not bool(no_color), shown
    assert "\x1b[" not in shown[shown.index("done: installed "):]


def test_on_a_terminal_the_live_line_is_erased_before_line_1(host: Host) -> None:
    """pip's steps run under one live line on standard error, erased when they end: the screen
    after it is the one a log gets, and nothing is left running (the terminal closes). The line
    ticks: drawn again in place, its elapsed time counted from the first pip step on (never back
    to 0 for the next step), starting at 0s or 1s (``date +%s`` is whole seconds, and a loaded
    machine may skip a second between two draws)."""
    (host.t / "pip-sleeps").write_text("1.5")
    code, shown, closed = host.on_a_terminal()
    assert code == 0 and closed, shown
    ticks = [int(seconds) for seconds in re.findall(re.escape(LIVE) + r"(\d+)s", shown)]
    assert ticks and ticks[0] <= 1 and len(set(ticks)) >= 2 and ticks == sorted(ticks), shown
    first = shown.index("done: installed ")
    assert shown.rfind("\u25cc", 0, first) < shown.rfind(ERASE, 0, first)
    assert shown[first:].splitlines() == FRESH and "\u25cc" not in shown[first:]


def test_ctrl_c_during_pip_says_where_it_stopped_and_leaves_nothing_running(host: Host) -> None:
    """Ctrl-C reaches pip (in the foreground), the ticker goes with the live line, and the screen
    says where it stopped, what is done and left, and the line to go on from there."""
    (host.t / "pip-sleeps").write_text("20")
    # Ctrl-C once pip runs (its stub has logged its call): it reaches pip in the foreground.
    code, shown, closed = host.on_a_terminal("--with-mysql-client", interrupt=LIVE, once=lambda: bool(host.log("pip")))
    assert code == 130 and closed, shown
    assert len(host.log("pip")) == 1, host.log("pip")         # the dependencies' pip, stopped: no later step
    at = shown.index("stopped (Ctrl-C)")
    assert shown.rfind("\u25cc", 0, at) < shown.rfind(ERASE, 0, at)
    screen = shown[at:].splitlines()
    assert screen[:5] == ["stopped (Ctrl-C) at the dependencies",
                          "  done   python3.11, the user dfr, the virtual environment",
                          "  to do  the dependencies, the replicator, the files, systemd, psql, mysql",
                          "", "next: [host] to go on from there, run it again:"], screen
    block = block_after(screen, 4)
    assert command_after(block, 0)[1] == f"sudo sh {host.bundle}/deploy/install.sh --with-mysql-client"
    assert screen[-2:] == ["", _details(host)] and "\u25cc" not in shown[at:]
    assert re.search(r"→ exit 130 · (?:\d+m )?\d+s · stopped \(Ctrl-C\) at the dependencies$",
                     host.activity.read_text(encoding="utf-8").splitlines()[-1])
    assert host.logged().splitlines()[-len(screen) + 2:] == screen[:-2]


def test_a_typed_ctrl_c_in_a_step_without_a_live_line_starts_line_1_on_a_line_of_its_own(host: Host) -> None:
    """G01-F1: Ctrl-C typed during systemd's daemon-reload, which has no live line to erase: the
    terminal echoes ^C where the cursor is, and line 1 was glued to it ("^Cstopped (Ctrl-C) at
    systemd"). The newline comes first (conventions 8), then the stop's screen."""
    host.slow("systemctl", 'if [ "$1" = daemon-reload ]; then echo "slow $*" >> "$T/calls"; sleep 30; fi')
    code, shown = host.typed_ctrl_c("--with-mysql-client", when=lambda: bool(host.log("slow")))
    assert code == 130, shown
    assert "^C\r\nstopped (Ctrl-C) at systemd\r\n" in shown and "^Cstopped" not in shown, repr(shown)
    screen = shown[shown.index("stopped (Ctrl-C)"):].replace("\r\n", "\n").splitlines()
    assert screen[:3] == ["stopped (Ctrl-C) at systemd", "  done   python3.11 to the files (6 steps)",
                          "  to do  systemd, psql, mysql"], screen
    assert screen[-2:] == ["", _details(host)]
    assert_layout("\n".join(screen[:-1]), long_words=(str(host.bundle),))
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(" · stopped (Ctrl-C) at systemd")


def test_a_typed_ctrl_c_before_the_first_step_says_nothing_changed_and_how_to_go_ahead(host: Host) -> None:
    """G01-F2: Ctrl-C during the checks before the first step (here the first systemctl show):
    nothing changed, and the screen still ends with its next: and the command to run it again,
    after the newline that moves it off the terminal's ^C (G01-F1). No activity record: nothing
    was done."""
    host.slow("systemctl", 'if [ "$1" = show ] && [ ! -f "$T/shown" ]; then : > "$T/shown"\n'
                           '  echo "slow $*" >> "$T/calls"; sleep 30; fi')
    before = host.activity.read_text(encoding="utf-8") if host.activity.exists() else None
    code, shown = host.typed_ctrl_c("--with-mysql-client", when=lambda: bool(host.log("slow")))
    assert code == 130, shown
    assert "^C\r\nstopped (Ctrl-C): nothing changed\r\n" in shown, repr(shown)
    screen = shown[shown.index("stopped (Ctrl-C)"):].replace("\r\n", "\n").splitlines()
    assert screen[:3] == ["stopped (Ctrl-C): nothing changed", "",
                          "next: [host] to go ahead after all, run it again:"], screen
    block = block_after(screen, 2)
    assert screen[3:] == block or screen[3:] == [copy_marker(len(block), indent=2), *block,
                                                 copy_marker(None, indent=2)], screen
    assert command_after(block, 0)[1] == f"sudo sh {host.bundle}/deploy/install.sh --with-mysql-client"
    assert_layout("\n".join(screen), long_words=(str(host.bundle),))
    after = host.activity.read_text(encoding="utf-8") if host.activity.exists() else None
    assert after == before
    assert not host.log("pip") and not host.log("useradd")


def test_a_ctrl_c_past_a_minute_ends_line_1_with_the_total(host: Host, tmp_path: Path) -> None:
    """G01-F3: a Ctrl-C's line 1 carries the run's total from a minute on, as a failed step's
    does (conventions 1); the activity record keeps the words alone, its time in its own field."""
    host.slow_clock(tmp_path)
    (host.t / "pip-sleeps").write_text("20")
    code, shown = host.typed_ctrl_c("--with-mysql-client", when=lambda: bool(host.log("pip")))
    assert code == 130, shown
    screen = shown[shown.index("stopped (Ctrl-C)"):].replace("\r\n", "\n").splitlines()
    assert screen[0] == "stopped (Ctrl-C) at the dependencies (1m 5s)", screen
    assert screen[1:3] == ["  done   python3.11, the user dfr, the virtual environment",
                           "  to do  the dependencies, the replicator, the files, systemd, psql, mysql"], screen
    assert host.activity.read_text(encoding="utf-8").splitlines()[-1].endswith(
        "→ exit 130 · 1m 5s · stopped (Ctrl-C) at the dependencies")


def test_help_prints_the_options(host: Host) -> None:
    done = host.run("--help")
    assert done.returncode == 0 and "--with-mysql-client" in done.stdout and "--no-sql-clients" in done.stdout
    assert "--allow-older-schema" in done.stdout                    # in prose: never a line to copy (D13)
    assert done.stdout.startswith("install.sh: install or upgrade")
    assert "set -eu" not in done.stdout and "#" not in done.stdout
    assert "install.log" in done.stdout and "dfr logs --activity" in done.stdout
    assert not host.log("pip") and not host.install_log.exists()


def _printed(text: str) -> list[str]:
    """The commands a screen prints at indent 4, each as one line (continuations joined)."""
    lines = text.splitlines()
    return [command_after(lines, number)[1] for number, line in enumerate(lines)
            if line.startswith("    ") and not line.startswith("     ")
            and not (number and lines[number - 1].endswith(" \\"))]


def test_every_command_install_sh_prints_runs_as_printed(host: Host) -> None:
    """D108 over install.sh's screens, in each state it ends in (the merge check after wave 1b):
    the dfr commands parse as the wrapper passes them on, the others are what an operator runs.
    Strict since step 3: no tolerance line (no old name, no --yes), every line within 76 columns."""
    from dsql_fallback_replicator.runnable import Command

    from .runnable_checks import problems, rendered_problems

    seen: list[str] = []

    def check(done: subprocess.CompletedProcess[str]) -> None:
        for text in (done.stdout, done.stderr):
            shown = "\n".join(line for line in text.splitlines() if not line.startswith("details: "))
            assert rendered_problems(shown, strict_width=True, tolerate=()) == [], text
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
    check(host.run("--with-mysql-client"))                              # stop it, then the install
    host.service("inactive")
    host.unit("dsql-fallback-replicator-resync", "active")
    check(host.run())                                                   # a resync runs: once it ended
    host.unit("dsql-fallback-replicator-resync", "inactive")
    host.service("inactive", enabled="enabled")
    host.installed_schema(schema_text(1, 2, 3))
    check(host.run())                                                   # an older schema: what to read
    host.installed_schema(schema_text(1))
    check(host.run())                                                   # dfr start migrates _dfr_meta
    (host.t / "pip-fails").write_text("")
    check(host.run())                                                   # a stop: run it again
    assert {"dfr configure", "dfr", "dfr start", "dfr help Upgrading the replicator"} <= set(seen), seen
    assert not [c for c in seen if "--yes" in c.split()], seen
    assert any(re.fullmatch(r"dfr stop && sudo sh \S+/deploy/install\.sh --with-mysql-client", c) for c in seen), seen
    assert any(re.fullmatch(r"sudo sh \S+/deploy/install\.sh", c) for c in seen), seen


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
    # The comparisons read the whole id (12 digits, +dirty) and the day, never the screen's 7.
    assert ("from dsql_fallback_replicator import version; b = version.build(); "
            'print((version.build_id(b) or "") + "/" + (b.built or ""))') in script
    from dsql_fallback_replicator import version

    assert callable(version.text) and callable(version.build_id)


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
    lines = host.logged().splitlines()
    command = lines.index("    sudo dnf install -y postgresql17 || sudo dnf install -y postgresql16")
    assert lines[command + 1:command + 3] == ["  dnf (postgresql17): No match for argument: postgresql17",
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
    A long path wraps with " \\": the block pasted whole (dfr stop && the install) still runs."""
    host = Host(tmp_path, "sh", stubs, bundle=name)
    for command, body in (("dfr", 'echo "dfr $*" >> "$T/calls"'), ("sudo", 'exec "$@"')):
        (host.clients / command).write_text(f"#!/bin/sh\n{body}\n")
        (host.clients / command).chmod(0o755)
    host.service("active")
    done = host.run("--with-mysql-client")
    assert done.returncode == 1
    block = block_after(done.stderr.splitlines(), 2)
    again = command_after(block, 0)[1]
    assert again.startswith("dfr stop && sudo sh '") and again.endswith("/deploy/install.sh' --with-mysql-client")
    for shell in ("sh", "bash", "zsh"):                            # the operator's shell reads the lines
        if shutil.which(shell) is None:
            continue
        host.shell = shutil.which(shell) or shell
        host.calls.write_text("")
        rerun = host.run_line("\n".join(block))
        # dfr stop ran (a stub: the service still runs), then the install, refused the same way.
        assert host.log("dfr") == ["dfr stop"], (shell, host.calls.read_text())
        assert rerun.returncode == 1 and block_after(rerun.stderr.splitlines(), 2) == block, (shell, rerun.stderr)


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
    host.build(OLDER, OLDER_ID)
    host.installed_schema(None)                 # whatever was installed before, never refused
    assert host.run().returncode == 0
    host.installed_schema(before)
    host.build(BUILD, BUILD_ID)
    host.calls.write_text("")
    return host.run(*args)


# The build's fact, not the target's (batch C's review, C-UX-4): the target may have no _dfr_meta
# yet, or need dfr init alone after a rollback. In install.log: dfr start says so and asks before
# its init migrates it (decision 2 of 2026-12-18).
MIGRATING = ["  ! this build's init, which dfr start runs, migrates _dfr_meta from schema",
             "    1 to 2, one way: the build before cannot read it after"]
UPGRADED = [DONE, "", *NEXT_START]


def _after_verdict(host: Host) -> list[str]:
    """install.log's lines after the verdict, up to the screen's first line."""
    lines = host.logged().splitlines()
    start = lines.index(verdict(host)[-1]) + 1
    return lines[start:lines.index(next(line for line in lines[start:] if line.startswith("done: ")))]


@pytest.mark.parametrize("before", [schema_text(1), FIRST_FORMAT])
def test_an_upgrade_that_migrates_dfr_meta_says_it_is_one_way(host: Host, before: str) -> None:
    """rank 14 (1): the point of no return, in install.log; the screen is the upgrade's 4 lines."""
    from .runnable_checks import rendered_problems

    done = _upgraded(host, before)
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == UPGRADED
    assert verdict(host) == [f"upgraded: {OLDER}", "  → 0.1.0 (commit 7f3e2a1), built 2026-12-02"]
    assert _after_verdict(host) == MIGRATING
    assert rendered_problems(done.stdout, strict_width=True, tolerate=()) == [], done.stdout
    assert _printed(done.stdout) == ["dfr start"]


def test_the_same_schema_stays_and_an_unreadable_one_cannot_be_told(host: Host) -> None:
    """The same schema is a note in install.log (re-test Q-15: a line that changes nothing read as
    a warning); one that cannot be read says dfr start says so. The screen is the same."""
    done = _upgraded(host, schema_text(1, 2))
    assert done.stdout.splitlines() == UPGRADED
    assert _after_verdict(host) == ["_dfr_meta: schema 2, as before"]
    for before, new in ((None, REAL_SCHEMA), (schema_text(1, 2), None)):
        host.schema(new)
        done = _upgraded(host, before)
        assert done.returncode == 0, done.stderr
        assert done.stdout.splitlines() == UPGRADED
        assert _after_verdict(host) == ["  _dfr_meta: cannot tell whether this build changes it; dfr start says so",
                                        "    before it asks"], host.logged()
        host.schema(REAL_SCHEMA)


def test_a_first_install_and_the_same_build_say_nothing_of_the_schema(host: Host) -> None:
    done = host.run()
    assert done.returncode == 0 and "_dfr_meta" not in host.logged()
    host.installed_schema(None)                 # the same build: it changes nothing, read or not
    done = host.run()
    assert verdict(host)[0].startswith("reinstalled, the same build") and "_dfr_meta" not in host.logged()


REFUSED_OLDER = ["refused: this build's _dfr_meta schema 1 is older than the installed 2", "",
                 "next: [host] read what to do:", "    dfr help Upgrading the replicator"]


def test_a_build_older_than_the_installed_schema_is_refused(host: Host) -> None:
    """D13: a build whose dfr start would refuse the _dfr_meta the installed build may have
    migrated, refused before anything changed; the way past it is typed (in the runbook and
    install.log, never a line to copy), and taken."""
    host.schema(schema_text(1))
    done = _upgraded(host, REAL_SCHEMA, "--with-mysql-client")
    assert done.returncode == 1 and done.stdout == ""
    assert done.stderr.splitlines() == REFUSED_OLDER
    assert (
        "this build uses _dfr_meta schema 1, older than the installed build's 2: on a target that build started, "
        "this one's dfr start refuses; nothing was installed: install a build with schema 2 or later, or add "
        "--allow-older-schema only if the installed build never started on this target") in words(host.logged())
    assert not host.log("pip") and not host.log("dnf") and not host.log("useradd")
    assert (host.root / SCHEMA_INSTALLED).read_text() == REAL_SCHEMA                    # nothing replaced
    assert re.search(r"  install\.sh --with-mysql-client  → exit 1 · \d+s · refused: older schema 1 < 2$",
                     host.activity.read_text(encoding="utf-8").splitlines()[-1])
    allowed = host.run("--allow-older-schema")
    assert allowed.returncode == 0, allowed.stderr
    assert host.log("pip")
    assert ("! this build uses _dfr_meta schema 1, older than the build before's 2, so its dfr start refuses a "
            "target that build migrated (--allow-older-schema)") in words(host.logged())
    # dfr start refuses a _dfr_meta the build before migrated (batch C's review, C-UX-3).
    assert allowed.stdout.splitlines() == UPGRADED
    assert _printed(allowed.stdout) == ["dfr start"]


def test_a_checkout_s_schema_is_read_from_its_source(host: Host) -> None:
    host.source()
    done = _upgraded(host, schema_text(1))
    assert done.returncode == 0, done.stderr
    assert MIGRATING[0] in host.logged().splitlines()
    assert not host.log("python3.11")                       # the source's file is read by sed
    host.schema(schema_text(1))
    refused = _upgraded(host, REAL_SCHEMA)
    assert refused.returncode == 1 and refused.stderr.splitlines() == REFUSED_OLDER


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


def _label(host: Host, old: tuple[str, str], new: tuple[str, str]) -> str:
    """install.log's verdict word, from the build ``old`` to ``new`` (each its text and id)."""
    host.build(*old)
    assert host.run().returncode == 0
    host.build(*new)
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines()[0].startswith("done: installed ")
    return verdict(host)[0].split(": ")[0]


def _built(commit: str, version: str = "0.1.0") -> tuple[str, str]:
    """A build as this version's module reads: its text (7 digits) and its whole id and day."""
    dirty = "+dirty" if commit.endswith("+dirty") else ""
    return f"dsql-fallback-replicator {version} (commit {commit[:7]}{dirty})", f"{commit}/2026-12-02"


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
        f" · installed 0.1.0 ({commits['second'][:7]})")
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


def _tag_note(host: Host) -> list[str]:
    return [line for line in host.logged().splitlines() if "release tag" in line]


@needs_git
def test_a_checkout_past_its_release_tag_says_how_to_pin_one(host: Host) -> None:
    """D15: only where tags exist, HEAD not at one; a note in install.log, never a refusal, and
    nothing on the screen."""
    host.source()
    commits = history(host.bundle)
    host.with_git = True
    done = host.run()
    assert done.returncode == 0 and _tag_note(host) == []                          # no tag: silent
    _git(host.bundle, "tag", "v0.1.0", commits["first"])
    _git(host.bundle, "tag", "other-1", commits["third"])                          # not a release's
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == FRESH
    lines = host.logged().splitlines()
    note = lines.index(next(line for line in lines if "release tag" in line))
    assert re.fullmatch(r"  ! this checkout is not at a release tag \(v0\.1\.0-2-g[0-9a-f]{7,}\): to pin a",
                        lines[note]), lines
    assert lines[note + 1] == "    release, check out its tag (runbook, Upgrading the replicator)"
    assert lines[note - 1].startswith("  (commit ") and lines[note + 2].startswith("_dfr_meta: schema ")
    assert lines[1] == f"source: the checkout {host.bundle} at {commits['third'][:7]}"
    _git(host.bundle, "tag", "v0.2.0")                                             # HEAD at a release
    host.run()
    assert _tag_note(host) == []
    host.with_git = False                                                          # git not installed
    _git(host.bundle, "tag", "-d", "v0.2.0")
    host.run()
    assert _tag_note(host) == []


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
    assert done.returncode == 0 and _tag_note(exported) == [], exported.logged()
    bundle = Host(tmp_path / "bundle", "sh", stubs)  # a wheel in dist/ of a checkout with tags
    commits = history(bundle.bundle)
    _git(bundle.bundle, "tag", "v0.1.0", commits["first"])
    bundle.with_git = True
    done = bundle.run()
    assert done.returncode == 0 and _tag_note(bundle) == [], bundle.logged()


# The runbook's screens of an upgrade (j): the upgrade's, and the refusal of an older build.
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
    # A venv without the version module (no python here): no commit recorded, from --version.
    assert done.stdout.splitlines() == ["done: installed 0.1.0, commit not recorded", "",
                                        "next: [host] write the configuration:", "    dfr configure"]
    log = (root / "var/log/dsql-fallback-replicator/install.log").read_text()
    assert "installed: dsql-fallback-replicator 0.1.0 (commit not recorded)" in log.splitlines()

    # A running service is not upgraded under its feet.
    command("systemctl", 'case "$1" in show) echo active;; esac')
    again = subprocess.run([sh, str(bundle / "deploy" / "install.sh")], capture_output=True, text=True, env=env,
                           timeout=30)
    assert again.returncode == 1 and again.stderr.startswith("refused: the service is running\n")
    assert "\n    dfr stop && \\\n" in again.stderr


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
    assert done.returncode != 0
    assert done.stderr.startswith("stopped at the bundle's checksums: a file differs from SHA256SUMS\n"
                                  "  to do  python3.11 to "), done.stderr
    assert "next: [host] copy the bundle over once more, then run it again:" in done.stderr
    # sha256sum's own lines, in install.log
    assert "FAILED" in (tmp_path / "root/var/log/dsql-fallback-replicator/install.log").read_text()
    assert "FAILED" not in done.stdout + done.stderr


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
# The screen's row, and install.log's aside: where, and where an edit belongs.
KEPT = f"  ! the unit you had is kept as {UNIT}.dfr-old"
EDITED = ("  ! the unit was edited since the last install: that one is kept as {path};"
          " put the edit in a drop-in, which upgrades keep (sudo systemctl edit dsql-fallback-replicator)")
UNKNOWN = ("  ! the unit was not this version's, and no record says whether it was edited: it is kept as {path};"
           " put any edit in a drop-in (sudo systemctl edit dsql-fallback-replicator)")


def _unit_lines(host: Host, done: subprocess.CompletedProcess[str]) -> str:
    """install.log's aside on the unit, as one line: from its ! to the line before the next item;
    the screen has its row then, and none without it."""
    rows = [line for line in done.stdout.splitlines() if line.startswith("  ! ")]
    lines = host.logged().splitlines()
    start = next((n for n, line in enumerate(lines) if line.startswith("  ! the unit ")), None)
    if start is None:
        assert rows == [], done.stdout
        return ""
    assert done.stdout.splitlines()[:2] == [DONE, KEPT] and rows == [KEPT], done.stdout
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
    assert _unit_lines(host, done) == EDITED.format(path=kept), host.logged()
    assert_layout(done.stdout)
    assert host.logged().index("  ! the unit ") > host.logged().index("reinstalled")      # under the verdict
    record = (host.root / "opt/dsql-fallback-replicator/install.sha256").read_text()
    assert f"{hashlib.sha256(installed.read_bytes()).hexdigest()}  {installed}\n" in record
    kept.write_text("an older copy\n")
    again = host.run()
    assert _unit_lines(host, again) == "" and kept.read_text() == "an older copy\n"
    installed.write_text("edited again\n")
    assert _unit_lines(host, host.run()) == EDITED.format(path=kept) and kept.read_text() == "edited again\n"


def test_a_unit_as_installed_is_replaced_by_a_new_version_s_silently(host: Host) -> None:
    """D43: the unit the record names unchanged, and a new version whose unit differs: replaced as
    before, no line, nothing kept."""
    _sha(host)
    assert host.run().returncode == 0
    new = host.bundle / "deploy" / UNIT
    new.write_text(new.read_text() + "# a new version's unit\n")
    done = host.run()
    installed = host.root / "etc/systemd/system" / UNIT
    assert done.returncode == 0 and _unit_lines(host, done) == "", done.stdout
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
    assert _unit_lines(host, host.run()) == "" and not kept.exists()          # this version's: nothing to keep
    record.unlink()
    installed.write_text("an older version's unit\n")
    host.with_sha256sum = how == "no record"
    done = host.run()
    assert done.returncode == 0, done.stderr
    assert kept.read_text() == "an older version's unit\n"
    assert installed.read_bytes() == (host.bundle / "deploy" / UNIT).read_bytes()
    assert _unit_lines(host, done) == UNKNOWN.format(path=kept), host.logged()
    assert_layout(done.stdout)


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
    assert _unit_lines(host, done) == "" and "dfr-old" not in done.stdout + host.logged(), done.stdout
    assert not installed.with_name(UNIT + ".dfr-old").exists()
    assert installed.read_bytes() == new.read_bytes()
