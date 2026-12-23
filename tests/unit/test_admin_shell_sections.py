# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The admin shell's screens in sections, with colored marks (R-B, R-C of the 2026-12-08 output
review), run as the operator runs them: ``./dfr-run NAME`` and ``./dfr-fetch FORM`` with a stub
aws, in a pipe and in a pseudo-terminal, and each form's script under the harness.

- R-B: sections one blank line apart, never two: dfr-run and dfr-fetch start with a blank line
  (the prompt line above stays apart); then where the script came from, its values, what it
  creates, the question or the dry run; a script's first line, its steps, ``next:`` with its run
  line, its verdict. A Ctrl-C and a failure print the same blank lines.
- R-C: on a terminal without NO_COLOR, dfr-run shows its values' heading bold and each value
  colored by whose it is (V1 of 2026-12-08): the script's cyan, one set by you yellow, one still
  to fill (a ``<placeholder>``, an empty default without its note) red, ``NAME=`` and ``(set by
  you)`` plain; the script its marks: ``✓`` green, ``✗`` red, ``!`` yellow, ``·`` and the live
  line's ``◌`` dim. In a pipe, with NO_COLOR, and in NAME.log: no escape at all.
- V2: each ``NAME=value`` line dfr-run shows, copied in front of a command, sets that value:
  bare when plain, else in single quotes, or printf %q's form when it holds one.
- Every line at most 76 columns once its colors are off; the scripts stay under their budgets
  with the longest names; ShellCheck finds nothing in their largest renders."""

from __future__ import annotations

import functools
import os
import pty
import re
import select
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional, Sequence

import pytest

from dsql_fallback_replicator import runnable
from dsql_fallback_replicator.cli import output, setup_cmd, setup_forms, setup_names
from dsql_fallback_replicator.cli.surface import TOOLS_VERSION
from dsql_fallback_replicator.runnable import SCRIPT_END, admin_shell_setup, admin_shell_tools, run_command

from .runnable_checks import ANSI, printed_problems, rendered_problems
from .setup_harness import (
    CLUSTER_ARN,
    DEFAULTS,
    INSTANCE,
    PREPARE,
    SERVICE_CONFIG,
    bash_or_skip,
    clone_config,
    run_script,
    run_typing,
)
from .test_fetch_scripts import (
    LOG_ENDED,
    REGION,
    SESSION_MANAGER,
    SHELLS,
    calls,
    clone_from_host,
    host_command,
    WAIT_TIMEOUT,
    _stub,
    install,
    logged,
    logged_bytes,
    paste,
    ran_marker,
    shell_line,
    shell_or_skip,
)
from .test_script_stops import CREATING, EXPIRED, _home, _prepare
from .test_setup_forms import (
    ACCOUNT,
    CREATED,
    NAMES,
    flat,
    into,
    listed,
    record,
    stream_script,
    teardown_script,
)
from .test_setup_forms import run as run_form
from .test_setup_scripts import (
    LONG_PATH,
    LONG_ROLE,
    PLAIN_CAP,
    PREPARE_GOLDEN,
    WAITED,
    WIRE_BUDGET,
    _large,
    _live,
    _probe,
    clone_script,
    prepare,
)
from .test_shellcheck import _shellcheck

GREEN, RED, YELLOW, DIM, CYAN, OFF = "\x1b[32m", "\x1b[31m", "\x1b[33m", "\x1b[2m", "\x1b[36m", "\x1b[m"
BOLD = "\x1b[1m"
BOLD_CYAN = "\x1b[1;36m"
BOLD_RED = "\x1b[1;31m"
ESCAPE = "\x1b"


def ran_log(path: Path, code: int) -> str:
    """``logged`` for a script that asks itself, without dfr-run's last line, which says when it
    ended and its exit status ``code`` (G05-clone-ready), checked: what the script wrote."""
    rest, _, last = logged(path).rstrip("\n").rpartition("\n")
    assert re.fullmatch(LOG_ENDED.format(code), last), last
    return rest + "\n"


def sections(text: str) -> list[list[str]]:
    """The lines between blank lines (a blank line at the start or the end opens or closes none)."""
    found: list[list[str]] = [[]]
    for line in text.splitlines():
        if line.strip():
            found[-1].append(line)
        elif found[-1]:
            found.append([])
    return [section for section in found if section]


def blank_problems(text: str) -> list[str]:
    """R-B: never two blank lines in a row, and no blank line of spaces."""
    lines = ANSI.sub("", text).split("\n")
    found = [f"line {n}: two blank lines" for n in range(1, len(lines)) if not lines[n].strip()
             and not lines[n - 1].strip() and n < len(lines) - 1]
    return found + [f"line {n}: a blank line of spaces" for n, line in enumerate(lines, 1) if line and not line.strip()]


def shown(raw: str) -> str:
    """What the terminal shows of ``raw``: the colors off, each line from its last carriage return
    (the live line taken away with ``\\r\\033[K``); a cursor up (``\\033[A``) at the start of a
    line takes back the newline before it (ask_word after the terminal's echo of an Enter), and
    the ``^D`` the terminal echoes for an end of input (a Mac: with two backspaces) is not kept."""
    text = ANSI.sub("", raw).replace("\r\n", "\n").replace("\n\x1b[A", "").replace("^D\b\b", "")
    return "\n".join(re.sub(r"^.*\r(?:\x1b\[K)?", "", line) for line in text.split("\n"))


CLEAR = "\r\x1b[K"


def _terminal(directory: Path, env: dict[str, str], words: Sequence[str], *, answer: bytes = b"",
              after: str = "", stop_at: Optional[str] = None,
              asked: Optional[list[str]] = None) -> tuple[str, int]:
    """``./dfr-run WORDS`` with a pseudo-terminal as its stdin, stdout, stderr and controlling
    terminal, as a person's shell runs it: ``answer`` typed once the screen (its colors off) shows
    ``after`` (typed before, the terminal would echo it above everything), Ctrl-C once it shows
    ``stop_at``. The screen as written, with its escapes, and the exit status; ``asked`` gets the
    screen as it was when the answer was typed."""
    bash = bash_or_skip()
    pid, fd = pty.fork()
    if pid == 0:                                            # the child: never returns
        try:
            signal.signal(signal.SIGINT, signal.SIG_DFL)    # an interactive shell's foreground job
            os.chdir(directory)
            os.execve(bash, [bash, "./dfr-run", *words], env)
        finally:
            os._exit(127)
    screen = b""
    typed = not answer
    seen = 0.0
    sent = False
    deadline = time.monotonic() + 60
    try:
        while time.monotonic() < deadline:
            plain = ANSI.sub("", screen.decode(errors="replace"))
            if not typed and after in plain:
                if asked is not None:
                    asked.append(screen.decode(errors="replace"))
                os.write(fd, answer)
                typed = True
            if stop_at and not seen and stop_at in plain:
                seen = time.monotonic()
            if seen and not sent and time.monotonic() - seen > 0.5:     # once the line is read
                os.write(fd, b"\x03")
                sent = True
            if select.select([fd], [], [], 0.1)[0]:
                try:
                    chunk = os.read(fd, 4096)
                except OSError:                             # Linux: the terminal's last process left
                    break
                if not chunk:
                    break
                screen += chunk
        else:
            os.kill(pid, signal.SIGKILL)
    finally:
        _, status = os.waitpid(pid, 0)
        os.close(fd)
    assert typed and (stop_at is None or sent), screen.decode(errors="replace")
    return screen.decode(errors="replace"), os.waitstatus_to_exitcode(status)


def _expired_prepare(tmp_path: Path, env: Optional[dict[str, str]] = None,
                     at: str = "*describe-stream-summary*") -> tuple[Path, str, int]:
    """dfr-run prepare --yes --local in a terminal, AWS refusing the call ``at`` (the Kinesis check;
    the CDC role's: after the Kinesis stream's ✓), then the ✗ with AWS's answer, next: and the
    verdict."""
    expired = f'{at}) echo "{EXPIRED}" >&2; exit 254;;'
    directory, base = _home(tmp_path, "dfr-prepare.sh", _prepare(), [expired, *PREPARE, *DEFAULTS])
    screen, status = _terminal(directory, {**base, **(env or {})}, ["prepare", "--yes", "--local"])
    return directory, screen, status


# --------------------------------------------------------------------------- dfr-run's screen


def test_dfr_run_s_screen_is_in_sections_and_its_values_colored_on_a_terminal(tmp_path: Path) -> None:
    """The question's answer typed as a person does: dfr-run's sections, then the script's own;
    the heading bold, the script's values cyan, the one set by you yellow, NAME= and (set by you)
    plain (V1); the log without an escape."""
    directory, env = _home(tmp_path, "dfr-clone.sh", ran_marker(clone_from_host()), [])
    screen, status = _terminal(directory, {**env, "REGION": "eu-west-1"}, ["clone", "--local"], answer=b"yes\n",
                               after="Type yes to run dfr-clone.sh: ")
    assert status == 0, screen
    assert f"\n{BOLD}the values it runs with (NAME=value in front of ./dfr-run changes one):{OFF}\n" in \
        screen.replace("\r\n", "\n")
    assert f"  REGION={YELLOW}eu-west-1{OFF}   (set by you)\n" in screen.replace("\r\n", "\n")
    assert f"  HOST_INSTANCE={CYAN}{INSTANCE}{OFF}\n" in screen.replace("\r\n", "\n")
    text = shown(screen)
    assert text.startswith("\ndfr-run: dfr-clone.sh, the copy fetched at "), text   # the prompt above stays apart
    parts = sections(text)
    assert parts[0][1:] == ["# dsql-fallback-replicator 0.1.0: the fallback target for",
                            "# /etc/dsql-fallback-replicator/config.yaml"]
    assert parts[1][0] == "the values it runs with (NAME=value in front of ./dfr-run changes one):"
    assert parts[1][1:] and all(line.startswith("  ") for line in parts[1][1:])
    assert " ".join(parts[2]) == setup_cmd.RUN_SUMMARIES["clone"]
    assert parts[3:] == [["Type yes to run dfr-clone.sh: yes",
                          "dfr-run: running dfr-clone.sh (logged to ~/dfr-setup/clone.log)"],
                         ["RAN REGION=eu-west-1 HOST_GROUPS=sg-0aaa1111bbbb2222c"]]
    assert blank_problems(text) == [] and printed_problems(text) == []
    assert logged(directory / "clone.log") == "RAN REGION=eu-west-1 HOST_GROUPS=sg-0aaa1111bbbb2222c\n"


def test_no_typed_yes_ends_in_a_section_of_its_own(tmp_path: Path) -> None:
    directory, env = _home(tmp_path, "dfr-clone.sh", ran_marker(clone_from_host()), [])
    screen, status = _terminal(directory, env, ["clone", "--local"], answer=b"no\n",
                               after="Type yes to run dfr-clone.sh: ")
    assert status == 0, screen
    text = shown(screen)
    assert sections(text)[-2:] == [["Type yes to run dfr-clone.sh: no"],
                                   ["nothing ran: yes was not typed",
                                    "to run this copy later (it is ~/dfr-setup/dfr-clone.sh):",
                                    "    cd ~/dfr-setup && ./dfr-run clone --local"]]
    assert blank_problems(text) == [] and rendered_problems(text, here="admin shell") == []
    assert not (directory / "clone.log").exists()


@pytest.mark.parametrize("env", [{"NO_COLOR": "1"}, {"NO_COLOR": "1", "DFR_COLOR": "1"}])
def test_no_color_takes_every_escape_off_the_terminal(tmp_path: Path, env: dict[str, str]) -> None:
    """NO_COLOR (https://no-color.org): no color at all, even with DFR_COLOR in the environment
    (dfr-run sets it for each run)."""
    _, screen, status = _expired_prepare(tmp_path, env)
    assert status == 1, screen
    assert ANSI.search(screen) is None, screen
    # To its end (G04-prepare-failed): the stop, what is done and left, next:, the log.
    lines = shown(screen).splitlines()
    assert lines[-1] == "details: ~/dfr-setup/prepare.log", screen
    assert "stopped at the Kinesis stream: this shell's AWS credentials expired" in lines


def test_a_pipe_gets_no_escape_and_the_fetch_s_screen_is_in_sections(tmp_path: Path) -> None:
    """dfr-run in a pipe (no terminal): the dry run, in sections, with no escape; through dfr-fetch
    (DFR_RUN=1), whose one line opens the screen with a blank line."""
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()))
    done = shell_line("bash", tmp_path, home, run_command("clone").text, env={"DFR_COLOR": "1"})
    assert done.returncode == 2, done.stderr
    assert ESCAPE not in done.stdout + done.stderr
    assert done.stdout.startswith(f"\ndfr-run: got dfr-clone.sh from {INSTANCE} ({REGION})\n# dsql-")
    parts = sections(done.stdout)
    assert [part[0] for part in parts[:2]] == [f"dfr-run: got dfr-clone.sh from {INSTANCE} ({REGION})",
                                               "the values it runs with (NAME=value in front of ./dfr-run changes one):"]
    assert " ".join(parts[2]) == setup_cmd.RUN_SUMMARIES["clone"]
    assert parts[3:] == [["dry run: nothing ran"],
                         ["next: run dfr-clone.sh, confirmed:", "    cd ~/dfr-setup && ./dfr-run clone --yes"]]
    assert blank_problems(done.stdout) == [] and rendered_problems(done.stdout, here="admin shell") == []


def test_dfr_fetch_s_own_screen_is_in_sections(tmp_path: Path) -> None:
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(clone_from_host())
    done = shell_line("bash", tmp_path, home, "cd ~/dfr-setup && ./dfr-fetch clone")
    assert done.returncode == 0, done.stderr
    assert done.stdout.startswith("\ndfr-fetch: ")
    parts = sections(done.stdout)
    assert parts[0] == [f"dfr-fetch: dfr setup clone on {INSTANCE} ({REGION}),", "saved as dfr-clone.sh (complete)"]
    assert parts[1][0].startswith("REGION=")                 # the file's lines, as they are in it
    # next: with less, then: right after it with the run line (R-D: no blank line before then:),
    # each a block of its own (OPV-1 of the packed transport's review).
    assert parts[2:] == [["next: read it:", "    less ~/dfr-setup/dfr-clone.sh", "then: run that copy:",
                          "    cd ~/dfr-setup && ./dfr-run clone --local"]]
    assert blank_problems(done.stdout) == [] and rendered_problems(done.stdout, here="admin shell") == []


@pytest.mark.parametrize("through_dfr_run", [False, True])
def test_a_refused_fetch_is_in_sections(tmp_path: Path, through_dfr_run: bool) -> None:
    """What it means on line 1, then next: with the run line (dfr-run's own, through it): two
    sections, no blank line first, AWS's answer only in dfr-fetch.err (the 2026-12-19 retest,
    problems 17 and 71; before, AWS's answer came first, after a blank line: PASTE-2)."""
    home = install(tmp_path)
    refused = f'"ssm send-command"*) printf "\\n%s\\n" "{EXPIRED}" >&2; exit 254;;'
    line = run_command("clone").text if through_dfr_run else "cd ~/dfr-setup && ./dfr-fetch clone"
    done = shell_line("bash", tmp_path, home, line, [refused])
    assert done.returncode == (1 if through_dfr_run else 3), done.stderr
    again = "./dfr-run clone" if through_dfr_run else "./dfr-fetch clone"
    assert sections(done.stderr) == [["refused: this shell's AWS credentials expired"],
                                     ["next: [admin shell] renew this shell's AWS credentials, then run it again:",
                                      f"    cd ~/dfr-setup && {again}"]]
    assert done.stderr.startswith("refused: ") and EXPIRED in (home / "dfr-setup" / "dfr-fetch.err").read_text()
    assert blank_problems(done.stderr) == [] and rendered_problems(done.stderr, here="admin shell") == []


@pytest.mark.parametrize("line, first", [
    ("./dfr-run", "usage: ./dfr-run NAME [--yes] [--local], which runs dfr-NAME.sh: prepare,"),
    ("./dfr-run clone stream", "usage: ./dfr-run NAME [--yes] [--local], which runs dfr-NAME.sh: prepare,"),
    ("./dfr-fetch", "usage: ./dfr-fetch FORM, where FORM is one of: prepare clone access stream"),
])
def test_the_tools_refusals_start_apart_from_the_typed_line(tmp_path: Path, line: str, first: str) -> None:
    """F5, F6: a usage starts with a blank line; nothing is asked of AWS. (A host dfr-fetch does not
    know is one screen since the 2026-12-19 retest: test_fetch_scripts.)"""
    home = install(tmp_path, instance=None)
    done = shell_line("bash", tmp_path, home, f"cd ~/dfr-setup && {line}")
    assert done.returncode == 2 and done.stdout == "", done.stderr
    assert done.stderr.startswith(f"\n{first}\n"), done.stderr
    assert blank_problems(done.stderr) == [] and not (tmp_path / "calls").exists()


def _serving(tmp_path: Path, preparation: str) -> list[str]:
    """A stub arm: the host answers the send-command that asks ``setup tools`` (the tools-only
    block's) with ``preparation`` packed, or ``host-prepare.packed`` as it is when a test wrote one
    (a cut transfer); any other (dfr-run's fetch of the form) with ``host-out`` packed."""
    (tmp_path / "host-prepare").write_text(preparation)
    stub = tmp_path / "bin"
    pack = f"{sys.executable} -I {stub}/pack.py"
    return [f"*StandardOutputContent*) if tail -n 1 {tmp_path}/asked | grep -q 'setup tools'; then\n"
            f"      if [ -e {tmp_path}/host-prepare.packed ]; then cat {tmp_path}/host-prepare.packed\n"
            f"      else {pack} < {tmp_path}/host-prepare; fi\n"
            f"    elif [ -s {tmp_path}/host-out ]; then {pack} < {tmp_path}/host-out; fi; echo;;"]


def _pasted_in_a_terminal(shell: str, tmp_path: Path, home: Path, lines: Sequence[str], typed: str,
                          arms: Sequence[str]) -> subprocess.CompletedProcess[str]:
    """``lines`` (a block) run as one paste in ``shell`` with stdin a pseudo-terminal where the
    operator types ``typed``; the stub aws answers Session Manager (``arms`` first)."""
    stub = _stub(tmp_path, arms)
    environment = {**os.environ, "HOME": str(home), "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}"}
    environment.pop("NO_COLOR", None)
    main_fd, terminal = pty.openpty()
    try:
        return run_typing([shell, "-c", "\n".join(lines)], terminal, main_fd, typed, cwd=tmp_path, timeout=120,
                          env=environment)
    finally:
        os.close(terminal)
        os.close(main_fd)


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_setup_clone_s_block_runs_on_an_empty_machine(tmp_path: Path, shell_name: str) -> None:
    """The block dfr setup clone prints on the host's terminal, pasted in a new admin shell (an
    empty HOME: another PC, CloudShell in another Region): before batch C it fetched the clone and
    ran ./dfr-run clone --local, which was not there (exit 127). Now (benchmark rank 7 (b)) it
    writes the tools from the preparation (DFR_TOOLS_ONLY=yes: nothing created), then ./dfr-run
    clone fetches the clone's script, shows its values and asks; yes typed runs it. Two fetches,
    the second the form's; nothing is left of an earlier dfr-clone.sh."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    assert not home.exists()
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()))
    arms = _serving(tmp_path, setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host",
                                                   instance_id=INSTANCE))
    done = _pasted_in_a_terminal(shell, tmp_path, home, admin_shell_setup(INSTANCE, REGION, "clone"), "yes\n", arms)
    assert done.returncode == 0, done.stdout + done.stderr
    assert "command not found" not in done.stderr and "no such file" not in done.stderr.lower(), done.stderr
    out = done.stdout.splitlines()
    assert out[:2] == ["", "dfr-fetch and dfr-run written in ~/dfr-setup"], done.stdout
    assert out[2:4] == ["", f"dfr-run: got dfr-clone.sh from {INSTANCE} ({REGION})"], done.stdout
    assert done.stderr == "Type yes to run dfr-clone.sh: "
    assert out[-1] == f"RAN REGION={REGION} HOST_GROUPS=sg-0aaa1111bbbb2222c"
    assert blank_problems(done.stdout) == [] and printed_problems(done.stdout) == []
    sent = [line for line in calls(tmp_path) if line.startswith("ssm send-command")]
    assert len(sent) == 2, calls(tmp_path)
    assert host_command(home) == "/usr/local/bin/dfr setup clone --packed"
    directory = home / "dfr-setup"
    # prepare.log: the tools step's line, with its time (G04).
    assert sorted(path.name for path in directory.iterdir() if not path.name.endswith((".err", ".json"))) == [
        "clone.log", "dfr-clone.sh", "dfr-fetch", "dfr-prepare.sh", "dfr-run", "prepare.log"]


@pytest.mark.parametrize("shell_name", SHELLS)
def test_a_cut_preparation_runs_nothing_on_an_empty_machine(tmp_path: Path, shell_name: str) -> None:
    """The same block, the preparation cut on the way (it does not unpack): NOTHING_CAME, status 1,
    no tools written, no second fetch, nothing asked."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    prepared = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
    arms = _serving(tmp_path, prepared)
    (tmp_path / "host-prepare.packed").write_text(setup_cmd.packed(prepared)[:3000] + "\n")
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()))
    done = _pasted_in_a_terminal(shell, tmp_path, home, admin_shell_setup(INSTANCE, REGION, "teardown"), "yes\n",
                                 arms)
    assert done.returncode == 1, done.stdout + done.stderr
    assert done.stdout.splitlines()[-1] == runnable.NOTHING_CAME and done.stderr == ""
    assert [line for line in calls(tmp_path) if line.startswith("ssm send-command")] != []
    assert len([line for line in calls(tmp_path) if line.startswith("ssm send-command")]) == 1
    # send-command's answer only (the 2026-12-19 retest, problem 18: as dfr-fetch keeps it).
    assert sorted(path.name for path in (home / "dfr-setup").iterdir()) == ["dfr-fetch.err"]


@pytest.mark.parametrize("set_by_you, lines", [
    ("app-fallback-2026dec", ["  FALLBACK_CLUSTER=app-fallback-2026dec   (set by you)"]),
    ("ecommerce-production-orders-fallback-2026dec",
     ["  FALLBACK_CLUSTER=ecommerce-production-orders-fallback-2026dec", "    (set by you)"]),
])
def test_a_value_set_by_you_keeps_its_line_within_76_columns(tmp_path: Path, set_by_you: str,
                                                             lines: list[str]) -> None:
    """L6: ``(set by you)`` goes on a line of its own at indent 4 when the value's line would pass
    76 columns with it."""
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()))
    done = shell_line("bash", tmp_path, home, f"cd ~/dfr-setup && FALLBACK_CLUSTER={set_by_you} ./dfr-run clone")
    assert done.returncode == 2, done.stderr
    out = done.stdout.splitlines()
    start = out.index(lines[0])
    assert out[start:start + len(lines)] == lines and max(len(line) for line in out) <= 76
    assert f"FALLBACK_CLUSTER={set_by_you}" in done.stdout.split("\nnext: ", 1)[1]     # the run line keeps it


def test_a_quoted_value_set_by_you_keeps_its_line_within_76_columns(tmp_path: Path) -> None:
    """L6 on the value as shown (V2): its quotes count. 41 characters with a space: 43 shown, so
    that FALLBACK_CLUSTER and it are 59, and (set by you) goes on a line of its own."""
    value = "x" * 20 + " " + "y" * 20
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()))
    done = shell_line("bash", tmp_path, home, f"cd ~/dfr-setup && FALLBACK_CLUSTER='{value}' ./dfr-run clone")
    assert done.returncode == 2, done.stderr
    out = done.stdout.splitlines()
    start = out.index(f"  FALLBACK_CLUSTER='{value}'")
    assert out[start + 1] == "    (set by you)" and max(len(line) for line in out) <= 76
    assert "FALLBACK_CLUSTER=" + value.replace(" ", "\\ ") in done.stdout.split("\nnext: ", 1)[1]   # printf %q


# --------------------------------------------------------------------------- dfr-run's values (V1, V2)


def _stops_after_its_values(script: str) -> str:
    """A script that says it ran and stops right after its values and the helpers' first line,
    where dfr-run's view of them stops: any form's."""
    assert script.count("\nexec 3>&2\n") == 1
    return script.replace("\nexec 3>&2\n", "\nexec 3>&2\necho RAN; exit 0\n", 1)


def _value_lines(screen: str) -> list[str]:
    """dfr-run's NAME=value lines as shown, at indent 2 under their heading, without (set by you)
    (after the value, or on the next line at indent 4 past 76 columns), their colors off."""
    lines = shown(screen).splitlines()
    start = lines.index("the values it runs with (NAME=value in front of ./dfr-run changes one):") + 1
    found = []
    for line in lines[start:]:
        if not line.strip():
            break
        if re.match(r"^  [A-Z][A-Z0-9_]*=", line):
            found.append(line[2:].removesuffix("   (set by you)"))
    return found


def _colored(screen: str) -> dict[str, str]:
    """Each NAME= line's value as the terminal got it: NAME -> the escape before its value."""
    return {found.group(1): found.group(2) for found in
            re.finditer(r"^  ([A-Z][A-Z0-9_]*)=(\x1b\[\d+m)", screen.replace("\r\n", "\n"), re.MULTILINE)}


# The clone's script printed off the host: its host's values are placeholders to fill in.
OFF_HOST_CLONE = functools.partial(setup_cmd.render_clone, clone_config(), SERVICE_CONFIG)


def _tools_5_view(script: str) -> str:
    """``script`` without its dfr-asks mark: dfr-run shows its values on the screen and asks, the
    view of every form that does not preview and ask itself (tools 5's). A marked one (the
    preparation's, G04; the clone's, G05) has its values in NAME.log only."""
    mark = f"\n{setup_cmd.ASKS_MARK}\n"
    return script.replace(mark, "\n", 1) if mark in script else script


def test_dfr_run_colors_each_value_by_whose_it_is_on_a_terminal(tmp_path: Path) -> None:
    """V1: on a terminal the heading is bold; a value of the script cyan, one set by you yellow
    ((set by you) plain), one still to fill red: a <placeholder> (the clone's script printed off
    the host). An empty value with its note (the teardown's CDC_STREAM) and an empty fixed line
    (its ORIGINAL='' when there is no original) are the script's, cyan, since the packed
    transport's extra 2 (they were red). NAME=, the notes and (set by you) plain; NAME.log without
    an escape. The clone's placeholders as tools 5's view showed them (_tools_5_view): its own
    view has its values in clone.log, where no escape goes (test_each_value_line_pasted_...)."""
    directory, env = _home(tmp_path / "clone", "dfr-clone.sh",
                           _stops_after_its_values(_tools_5_view(OFF_HOST_CLONE())), [])
    screen, status = _terminal(directory, {**env, "FALLBACK_CLUSTER": "app fallback"}, ["clone", "--local"],
                               answer=b"yes\n", after="Type yes to run dfr-clone.sh: ")
    assert status == 0, screen
    raw = screen.replace("\r\n", "\n")
    assert f"\n{BOLD}the values it runs with (NAME=value in front of ./dfr-run changes one):{OFF}\n" in raw
    assert f"\n  REGION={CYAN}ap-northeast-2{OFF}\n" in raw
    assert f"\n  REPLICATOR_ROLE={RED}'<replicator-instance-role>'{OFF}\n" in raw
    assert f"\n  FALLBACK_CLUSTER={YELLOW}'app fallback'{OFF}   (set by you)\n" in raw
    assert _colored(screen) == {"REGION": CYAN, "REPLICATOR_ROLE": RED, "HOST_INSTANCE": RED, "HOST_GROUPS": RED,
                                "SOURCE_CLUSTER": CYAN, "FALLBACK_CLUSTER": YELLOW}
    assert logged(directory / "clone.log") == "RAN\n"
    # The teardown of a configuration without an original, its CDC stream not recorded, as tools
    # 5's view showed it (its own has its values in teardown.log: G11).
    cfg = clone_config(clone_of=None)
    script = setup_forms.render_teardown(cfg, SERVICE_CONFIG, record=record(original=None, cdc_stream_id=None))
    directory, env = _home(tmp_path / "teardown", "dfr-teardown.sh", _stops_after_its_values(_tools_5_view(script)),
                           [])
    screen, status = _terminal(directory, env, ["teardown", "--local"])
    assert status == 0, screen
    raw = screen.replace("\r\n", "\n")
    assert ("\n  # empty: the host recorded none; it finds the CDC streams into KINESIS_ARN\n"
            f"  CDC_STREAM={CYAN}''{OFF}\n") in raw
    assert f"\n  ORIGINAL={CYAN}''{OFF}\n" in raw and f"\n  CLONE={CYAN}app-fallback{OFF}\n" in raw
    assert _colored(screen)["KINESIS_ARN"] == CYAN and _colored(screen)["DELETE_CLONE"] == CYAN
    assert logged(directory / "teardown.log") == "RAN\n"
    assert all(ANSI.sub("", line) == line for line in raw.splitlines() if line.startswith("  #"))


@pytest.mark.parametrize("env", [{"NO_COLOR": "1"}, {"TERM": "dumb", "NO_COLOR": "x"}])
def test_dfr_run_s_values_have_no_color_with_no_color(tmp_path: Path, env: dict[str, str]) -> None:
    directory, base = _home(tmp_path, "dfr-clone.sh", _stops_after_its_values(_tools_5_view(OFF_HOST_CLONE())), [])
    screen, status = _terminal(directory, {**base, "FALLBACK_CLUSTER": "app fallback", **env}, ["clone", "--local"],
                               answer=b"yes\n", after="Type yes to run dfr-clone.sh: ")
    assert status == 0, screen
    assert ESCAPE not in screen, screen
    assert "  FALLBACK_CLUSTER='app fallback'   (set by you)" in shown(screen).splitlines()


@pytest.mark.parametrize("env", [{}, {"NO_COLOR": "1"}])
def test_an_e_or_z_of_the_environment_never_reaches_dfr_run_s_values(tmp_path: Path, env: dict[str, str]) -> None:
    """COPY-2: dfr-run's escape start (esc, e before batch E's names, STYLE rule 45) and end (off,
    z before) are local and empty first: an exported esc or off (or the old e or z) is not written
    before the heading or a value, without a terminal or with NO_COLOR; nor its color's (color, k
    before). Tools 5's view on the screen (_tools_5_view), and the clone's own in clone.log."""
    for marked in (False, True):
        script = _scripts()["clone"] if marked else _tools_5_view(_scripts()["clone"])
        directory, base = _home(tmp_path / str(marked), "dfr-clone.sh", _stops_after_its_values(script), [])
        done = subprocess.run([bash_or_skip(), "./dfr-run", "clone", "--local"], cwd=directory, capture_output=True,
                              text=True, timeout=60, stdin=subprocess.DEVNULL,
                              env={**base, **env, "e": "XX", "z": "YY", "k": "ZZ", "esc": "XX", "off": "YY",
                                   "color": "ZZ"})
        assert done.returncode == (0 if marked else 2), done.stdout + done.stderr
        shown_view = (directory / "clone.log").read_text() if marked else done.stdout
        assert "XX" not in shown_view and "YY" not in shown_view and "ZZ" not in shown_view, shown_view
        assert "  HOST_GROUPS='sg-0123456789abcdef0 sg-0fedcba9876543210'" in shown_view.splitlines()


# What a person may set before ./dfr-run, each needing what bash reads in it quoted: a space, a
# single quote, a command substitution, a backquote, a glob, a redirection, ; | & and the like.
# And what zsh alone expands in an assignment, made of the safe characters: = first and := (its
# EQUALS expansion, =ls reads /bin/ls; the review of V1-V7, COPY-3).
SET_BY_YOU = {
    "REGION": "it's here",
    "FALLBACK_CLUSTER": "$(touch pwned) `touch pwned` ;|&<>*?[x] \"a\" \\n ~ #",
    "SOURCE_CLUSTER": "a'b c$d",
    "REPLICATOR_ROLE": "=ls",
    "DSQL_CLUSTER": "a:=ls",
}
# Three and five security groups on the host (EC2 takes up to 5 on an interface): HOST_GROUPS's
# line passes 76 columns, one shell word in its quotes (STYLE rule 8; the review of V1-V7, COPY-1).
THREE_GROUPS = ["sg-0123456789abcdef0", "sg-0fedcba9876543210", "sg-0aaaaaaaaaaaaaaaa"]
FIVE_GROUPS = [*THREE_GROUPS, "sg-0bbbbbbbbbbbbbbbb", "sg-0cccccccccccccccc"]


def _scripts() -> dict[str, str]:
    """Each form's script, its values as the operator gets them: the clone's with two host groups
    (V2's case), three and five (a line past 76 columns), and off the host (placeholders), the
    stream's (empty values), the teardown's (fixed lines, one empty)."""
    return {
        "prepare": setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE),
        "clone": setup_cmd.render_clone(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                        host_groups=["sg-0123456789abcdef0", "sg-0fedcba9876543210"]),
        "clone-3-groups": setup_cmd.render_clone(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                                 host_groups=THREE_GROUPS),
        "clone-5-groups": setup_cmd.render_clone(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                                 host_groups=FIVE_GROUPS),
        "clone-off-host": OFF_HOST_CLONE(),
        "stream": stream_script(),
        "teardown": setup_forms.render_teardown(clone_config(clone_of=None), SERVICE_CONFIG,
                                                record=record(original=None, cdc_stream_id=None)),
        "access": _access_script(),
    }


def _access_script() -> str:
    """The access script (batch F) of the clone's configuration as a database that exists now."""
    from dsql_fallback_replicator.cli import setup_access
    from dsql_fallback_replicator.config.model import ReplicatorConfig

    document = clone_config(clone_of=None).model_dump(mode="json", exclude_none=True)
    document["target"]["existing"] = document["target"]["host"].split(".", 1)[0]
    document["baseline"] = {"mode": "snapshot"}
    return setup_access.render_access(ReplicatorConfig.model_validate(document), SERVICE_CONFIG, role="dfr-host",
                                      instance_id=INSTANCE, host_groups=["sg-0123456789abcdef0", "sg-0fedcba9876543210"])


def _resolved(script: str, name: str, env: dict[str, str]) -> str:
    """NAME as the script itself resolves it (its own line at the top, with ``env`` around it)."""
    [line] = [line for line in script.splitlines() if line.startswith(f"{name}=")]
    done = subprocess.run([bash_or_skip(), "-c", f'set -u; {line}; printf %s "${name}"'], capture_output=True,
                          text=True, timeout=30, env={"PATH": os.environ["PATH"], **env}, check=True)
    return done.stdout


@pytest.mark.parametrize("set_by_you", [False, True])
@pytest.mark.parametrize("form", ["prepare", "clone", "clone-3-groups", "clone-5-groups", "clone-off-host", "stream",
                                  "teardown", "access"])
def test_each_value_line_pasted_in_front_of_a_command_sets_exactly_that_value(tmp_path: Path, form: str,
                                                                             set_by_you: bool) -> None:
    """V2: every NAME=value line dfr-run shows, copied in front of a command in bash (and zsh, a
    Mac's shell), sets exactly the value the run uses, and runs nothing it holds: HOST_GROUPS's two
    group ids, which bash ran as a command, three and five of them (a line past 76 columns, one
    shell word), a placeholder, an empty value, the values set by you (= first and := in zsh)."""
    script = _scripts()[form]
    name = "clone" if form.startswith("clone") else form
    directory, base = _home(tmp_path, f"dfr-{name}.sh", _stops_after_its_values(script), [])
    given = {key: value for key, value in SET_BY_YOU.items() if set_by_you and f"\n{key}=" in script}
    assert given or not set_by_you
    done = subprocess.run([bash_or_skip(), "./dfr-run", name, "--local"], cwd=directory, capture_output=True,
                          text=True, timeout=60, stdin=subprocess.DEVNULL, env={**base, **given})
    # The preparation's, the clone's and the teardown's preview and ask themselves (G04, G05,
    # G11): dfr-run runs them, which stop after their values, and writes the values in NAME.log.
    logs = name in ("prepare", "clone", "teardown")
    assert done.returncode == (0 if logs or form == "teardown" else 2), done.stdout + done.stderr
    shown_view = (directory / f"{name}.log").read_text() if logs else done.stdout
    lines = _value_lines(shown_view)
    assert lines and blank_problems(shown_view) == [], shown_view
    # The values' lines within 76 columns (L6; the confirmed command is printf %q's, as before),
    # but a quoted value's, one shell word: three or more group ids (COPY-1).
    [view] = [part for part in sections(shown_view) if part[0].startswith("the values it runs with")]
    wide = [line for line in view if len(line) > 76]
    assert all(re.fullmatch(r"  [A-Z_]+='[^']*'", line) and printed_problems(line) == [] for line in wide), view
    assert bool(wide) == (form in ("clone-3-groups", "clone-5-groups")), view
    if form == "clone":
        assert "HOST_GROUPS='sg-0123456789abcdef0 sg-0fedcba9876543210'" in lines
    if form == "clone-3-groups":
        assert f"HOST_GROUPS='{' '.join(THREE_GROUPS)}'" in lines
    if form == "clone-5-groups":
        assert f"HOST_GROUPS='{' '.join(FIVE_GROUPS)}'" in lines
    if set_by_you and "REPLICATOR_ROLE" in given:
        assert "REPLICATOR_ROLE='=ls'" in lines
    if form == "clone-off-host":
        assert "HOST_GROUPS='<replicator-security-group-ids>'" in lines
    if form == "stream":
        assert "CDC_ROLE=''" in lines
    for shell in ("bash", "zsh"):
        found = shutil.which(shell)
        if found is None:
            continue
        for line in lines:
            key = line.split("=", 1)[0]
            pasted = subprocess.run([found, "-c", f"{line} printenv {key}"], cwd=tmp_path, capture_output=True,
                                    text=True, timeout=30, env={"PATH": os.environ["PATH"]})
            assert pasted.returncode == 0 and pasted.stderr == "", (shell, line, pasted.stderr)
            assert pasted.stdout == _resolved(script, key, given) + "\n", (shell, line)
    assert not (tmp_path / "pwned").exists()


def test_a_value_line_pasted_before_dfr_run_is_shown_again_as_set_by_you(tmp_path: Path) -> None:
    """V2's case: HOST_GROUPS with two group ids, copied from the screen in front of ./dfr-run,
    is the run's value, shown as it was copied with (set by you) after it (tools 5's view, its
    dry run's confirmed command; the clone's own keeps them in clone.log)."""
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(_stops_after_its_values(_tools_5_view(_scripts()["clone"])))
    first = shell_line("bash", tmp_path, home, run_command("clone").text)
    assert first.returncode == 2, first.stderr
    line = "HOST_GROUPS='sg-0123456789abcdef0 sg-0fedcba9876543210'"
    assert line in _value_lines(first.stdout)
    for shell in SHELLS:
        if shutil.which(shell) is None:
            continue
        again = shell_line(shell, tmp_path, home, f"cd ~/dfr-setup && {line} ./dfr-run clone --local")
        assert again.returncode == 2 and "command not found" not in again.stderr, again.stderr
        assert f"  {line}   (set by you)" in again.stdout.splitlines()
        assert "HOST_GROUPS=sg-0123456789abcdef0\\ sg-0fedcba9876543210 ./dfr-run" in again.stdout   # printf %q


def test_three_group_ids_set_by_you_keep_their_line_whole_with_the_note_below(tmp_path: Path) -> None:
    """COPY-1: HOST_GROUPS with three group ids set by you: its line passes 76 columns, one shell
    word in its quotes (no break keeps it whole when pasted), and ``(set by you)`` goes on a line
    of its own at indent 4 (L6). Pasted in front of a command, it sets that value. On the screen
    of tools 5's view; the clone's own writes the same lines in clone.log."""
    directory, base = _home(tmp_path, "dfr-clone.sh", _stops_after_its_values(_tools_5_view(_scripts()["clone"])), [])
    value = " ".join(THREE_GROUPS)
    done = subprocess.run([bash_or_skip(), "./dfr-run", "clone", "--local"], cwd=directory, capture_output=True,
                          text=True, timeout=60, stdin=subprocess.DEVNULL, env={**base, "HOST_GROUPS": value})
    assert done.returncode == 2, done.stdout + done.stderr
    shown_lines = done.stdout.splitlines()
    at = shown_lines.index(f"  HOST_GROUPS='{value}'")
    assert len(shown_lines[at]) == 78 and shown_lines[at + 1] == "    (set by you)"
    [view] = [part for part in sections(done.stdout) if part[0].startswith("the values it runs with")]
    assert [line for line in view if len(line) > 76] == [shown_lines[at]] and printed_problems(shown_lines[at]) == []
    pasted = subprocess.run([bash_or_skip(), "-c", f"{shown_lines[at].strip()} printenv HOST_GROUPS"],
                            capture_output=True, text=True, timeout=30, env={"PATH": os.environ["PATH"]})
    assert pasted.stdout == value + "\n", pasted.stderr


def test_paste_word_quotes_what_zsh_would_expand() -> None:
    """COPY-3: the script's fixed lines (setup_forms._fixed) quote a value as dfr-run's view does:
    shlex.quote's form, and single quotes around = first or a := (zsh's EQUALS expansion)."""
    assert [setup_cmd.paste_word(value) for value in ("app-fallback", "=ls", "a:=ls", "a=b", "a:b", "", "it's")] == [
        "app-fallback", "'=ls'", "'a:=ls'", "a=b", "a:b", "''", "'it'\"'\"'s'"]


def test_ctrl_d_at_dfr_run_s_question_ends_its_line(tmp_path: Path) -> None:
    """L4: an end of input (Ctrl-D) at the question ends its line, so the refusal is a section of
    its own, as after an answer."""
    directory, env = _home(tmp_path, "dfr-clone.sh", ran_marker(clone_from_host()), [])
    screen, status = _terminal(directory, env, ["clone", "--local"], answer=b"\x04",
                               after="Type yes to run dfr-clone.sh: ")
    assert status == 0, screen
    text = shown(screen)
    assert sections(text)[-2:] == [["Type yes to run dfr-clone.sh: "],
                                   ["nothing ran: yes was not typed",
                                    "to run this copy later (it is ~/dfr-setup/dfr-clone.sh):",
                                    "    cd ~/dfr-setup && ./dfr-run clone --local"]], text
    assert blank_problems(text) == []


def _hang_up_script(tmp_path: Path) -> str:
    """A stand-in script: its first line, a blank line, two steps, then a wait a hang up ends."""
    return ("main() {\n  echo 'dfr-stream.sh: a stand-in'; echo; echo '  ✓ one'; echo '  ✓ two'\n"
            f"  touch {tmp_path}/waiting; sleep 30\n}}\n{SCRIPT_END}\n")


def test_a_hang_up_keeps_in_the_log_what_was_printed(tmp_path: Path) -> None:
    """PASTE-1: the terminal, the CloudShell tab or the Session Manager session closed during a
    wait (SIGHUP to the whole job): NAME.log has every line printed before, as tee's had (sed -u)."""
    bash = bash_or_skip()
    directory, env = _home(tmp_path, "dfr-stream.sh", _hang_up_script(tmp_path), [])
    screen = tmp_path / "screen"
    with screen.open("w") as out:
        job = subprocess.Popen([bash, "./dfr-run", "stream", "--yes", "--local"], cwd=directory, env=env,
                               stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
                               start_new_session=True)
        try:
            for _ in range(200):
                if (tmp_path / "waiting").exists():
                    break
                time.sleep(0.05)
            time.sleep(0.3)
            os.killpg(job.pid, signal.SIGHUP)
            job.wait(timeout=30)
        finally:
            if job.poll() is None:
                os.killpg(job.pid, signal.SIGKILL)
                job.wait()
    printed = "dfr-stream.sh: a stand-in\n\n  ✓ one\n  ✓ two\n"
    assert screen.read_text().endswith(printed)
    assert logged(directory / "stream.log") == printed


def test_a_screen_that_is_a_socket_still_gets_the_output(tmp_path: Path) -> None:
    """PASTE-4: the screen's copy is tee's own stdout, inherited, never a path opened again: Linux
    refuses to open /dev/fd/N of a socket (ENXIO) or of another user's terminal (EACCES). A tee on
    PATH that refuses a socket's path, as Linux would, changes nothing."""
    bash = bash_or_skip()
    directory, env = _home(tmp_path, "dfr-stream.sh", f"main() {{\n  echo 'it ran'\n}}\n{SCRIPT_END}\n", [])
    real = subprocess.run(["sh", "-c", "command -v tee"], capture_output=True, text=True, check=True).stdout.strip()
    tee = tmp_path / "bin" / "tee"
    tee.write_text(f'#!/bin/sh\nfor f; do [ ! -S "$f" ] || {{ echo "tee: $f: No such device or address" >&2; '
                   f'exit 1; }}; done\nexec {real} "$@"\n')
    tee.chmod(0o755)
    mine, its = __import__("socket").socketpair()
    with mine, its:
        job = subprocess.Popen([bash, "./dfr-run", "stream", "--yes", "--local"], cwd=directory, env=env,
                               stdin=subprocess.DEVNULL, stdout=its.fileno(), stderr=its.fileno())
        its.close()
        got = b""
        while chunk := mine.recv(4096):
            got += chunk
        assert job.wait(timeout=30) == 0, got.decode()
    assert got.decode().endswith("\n\nit ran\n") and "No such device" not in got.decode()
    assert logged(directory / "stream.log") == "it ran\n"


# --------------------------------------------------------------------------- a script's run


def test_a_failed_run_colors_its_marks_on_the_terminal_and_logs_it_plain(tmp_path: Path) -> None:
    """G04-prepare-failed: the steps are in the log; the terminal has the preview, the step's live
    line, taken away, then the stop: its lead bold red, the done and to-do rows, next: bold cyan
    with [admin shell] bold blue (V2-18), the command bold, the log's path dim. The log has the
    same end without an escape, after the steps: the ✓, then the ✗ whose note "(this step changed
    nothing):" goes down whole (the review of re-test batch 2, UX-8). The first step is the Kinesis
    stream's: a whole run says nothing of the tools (re-test Q-29). With VERBOSE=yes every line
    is on the terminal too, the ✓ green and the ✗ red, each with its line's text plain."""
    cdc_role = setup_names.names(clone_config()).cdc_role
    directory, screen, status = _expired_prepare(tmp_path, at='"iam get-role "*')
    assert status == 1, screen
    raw = screen.replace("\r\n", "\n")
    assert "✓" not in raw and "✗" not in raw and "dfr-fetch and dfr-run written" not in raw
    assert f"{BOLD_RED}stopped at the CDC role:{OFF} this shell's AWS credentials expired\n" in raw
    assert (f"\n\n{BOLD_CYAN}next:{OFF} \x1b[1;34m[admin shell]{OFF} renew this shell's AWS credentials, then "
            f"run it again:\n    {BOLD}cd ~/dfr-setup && ./dfr-run prepare{OFF}\n\n{DIM}details: ~/dfr-setup/prepare.log"
            f"{OFF}\n") in raw
    assert raw.count(BOLD_CYAN) == 1
    end = [["stopped at the CDC role: this shell's AWS credentials expired", "  done   Kinesis stream",
            "  to do  CDC role, CDC stream, host policy, parameter group"],
           ["next: [admin shell] renew this shell's AWS credentials, then run it again:",
            "    cd ~/dfr-setup && ./dfr-run prepare"],
           ["details: ~/dfr-setup/prepare.log"]]
    text = shown(screen)
    assert sections(text)[-3:] == end, text
    log = ran_log(directory / "prepare.log", 1)
    assert ESCAPE not in log
    parts = sections(log.split("Type yes to create them (Enter cancels): yes (--yes)\n", 1)[1])
    assert parts[0][0].startswith("dfr-prepare.sh: AWS preparation of DSQL cluster ")
    assert parts[1][:4] == ["  ✓ the Kinesis stream dfr-cdc: created; records up to 10 MiB, kept 168h,",
                            "    encrypted", f"  ✗ could not ask AWS about {cdc_role}", "    (this step changed nothing):"]
    assert parts[1][-1] == "    request is expired"
    assert parts[2:] == end
    for each in (text, log):
        assert blank_problems(each) == [] and printed_problems(each) == []
    directory, screen, status = _expired_prepare(tmp_path / "verbose", {"VERBOSE": "yes"}, at='"iam get-role "*')
    assert status == 1, screen
    raw = screen.replace("\r\n", "\n").replace(CLEAR, "")
    assert f"\n  {GREEN}✓{OFF} the Kinesis stream dfr-cdc: created; records up to 10 MiB, kept 168h,\n" in raw
    assert f"\n  {RED}✗{OFF} could not ask AWS about {cdc_role}\n    (this step changed nothing):\n" in raw
    assert "\n+ aws iam get-role --role-name " in raw                  # each call on a line of its own
    assert sections(shown(screen))[-3:] == end and ESCAPE not in logged(directory / "prepare.log")


HEAD = ["dfr-prepare.sh: AWS preparation of DSQL cluster exampleclusterid0123456789",
        f"in {REGION}, for {SERVICE_CONFIG}"]


def test_a_whole_preparation_says_nothing_of_the_tools_and_a_guard_stop_one_blank_line(tmp_path: Path) -> None:
    """Re-test Q-29: the bootstrap block's tools-only run writes its line (DFR_TOOLS_ONLY=yes; pinned
    in test_fetch_scripts); the whole run after it said it again as its first ✓, a line with
    nothing to do. Now its first step is the Kinesis stream's, in the log, and the screen says
    nothing of the tools either. With a placeholder left in (REPLICATOR_ROLE), the guard refuses
    it before the preview and any AWS call (G04): the refusal, one blank line, next:, on the
    screen and at the end of the log, after its values."""
    directory, env = _home(tmp_path / "whole", "dfr-prepare.sh", _prepare(), [*PREPARE, *DEFAULTS])
    screen, status = _terminal(directory, env, ["prepare", "--yes", "--local"])
    assert status == 0, screen
    log = logged(directory / "prepare.log")
    run = log.split("Type yes to create them (Enter cancels): yes (--yes)\n", 1)[1]
    assert sections(run)[:2] == [HEAD, PREPARE_GOLDEN.split("\n\n")[1].splitlines()]
    for each in (shown(screen), log):
        assert "dfr-fetch and dfr-run written" not in each and blank_problems(each) == []
    placeholder = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, instance_id=INSTANCE)
    directory, env = _home(tmp_path / "guard", "dfr-prepare.sh", placeholder, [*PREPARE, *DEFAULTS])
    screen, status = _terminal(directory, env, ["prepare", "--yes", "--local"])
    assert status == 1, screen
    refusal = [["refused: REPLICATOR_ROLE is not filled in"],
               ["next: [admin shell] fill in REPLICATOR_ROLE, then run it again:",
                "  -- copy from here: 2 lines " + "-" * 47,
                "    cd ~/dfr-setup && REPLICATOR_ROLE='<replicator-instance-role>' \\",
                "      ./dfr-run prepare",
                "  -- to here " + "-" * 63]]
    assert sections(shown(screen)) == refusal, screen
    log = ran_log(directory / "prepare.log", 1)
    assert sections(log)[-2:] == refusal and blank_problems(log) == [], log
    assert sections(log)[-3][0] == "the values it runs with (NAME=value in front of ./dfr-run changes one):"
    assert not (tmp_path / "guard" / "calls").exists()                  # no AWS call


def test_ctrl_c_prints_the_same_sections_as_a_failure(tmp_path: Path) -> None:
    """The trap takes the live line (and the ^C on it) away; the stop's own blank lines follow,
    once each, on the terminal and in the log (G04-prepare-stopped-ctrl-c): the stop, what is done
    (AWS goes on with what it was creating) and left, next:, the log."""
    directory, env = _home(tmp_path, "dfr-prepare.sh", _prepare(), [CREATING, *PREPARE, *DEFAULTS])
    screen, status = _terminal(directory, env, ["prepare", "--yes", "--local"],
                               stop_at="◌ creating the Kinesis stream (0 of 5 done), ")
    assert status == 130, screen
    assert f"{DIM}◌{OFF} creating the Kinesis stream (0 of 5 done), {CYAN}0s{OFF} · safe to Ctrl-C" in screen
    end = [["stopped (Ctrl-C) at the Kinesis stream",
            "  done   nothing yet; AWS goes on creating the Kinesis stream",
            "  to do  CDC role, CDC stream, host policy, parameter group"],
           ["next: [admin shell] to go on from there, run it again:", "    cd ~/dfr-setup && ./dfr-run prepare"],
           ["details: ~/dfr-setup/prepare.log"]]
    log = ran_log(directory / "prepare.log", 130)
    assert ESCAPE not in log and sections(log)[-3:] == end and blank_problems(log) == []
    # The log keeps the step's own line, "was" glued to the state (V2-03).
    assert re.search(r"(?m)^  · the Kinesis stream dfr-cdc was CREATING \(\d+s\)$", log), log
    text = shown(screen)
    assert sections(text)[-3:] == end and blank_problems(text) == [], text
    assert "^C" not in text and "◌" not in text and printed_problems(text) == []


# A wait that only Ctrl-C ends: the stub aws sleeps where the line says.
def _sleeps(pattern: str) -> str:
    return f"{pattern}) exec sleep 30;;"


@pytest.mark.parametrize("form, words, arms, stop_at", [
    # The clone's cutover_at line, the blank line before line 1 (its milestone), then the create
    # call (G05-clone-ctrl-c).
    ("clone", ["clone", "--yes", "--local"], [_sleeps("*restore-db-cluster-to-point-in-time*"), *DEFAULTS],
     "creating the clone"),
    # The teardown's preview, its blank line, then the first delete under the live line (G11).
    ("teardown", ["teardown", "--yes", "--local"], [_sleeps('*"dsql delete-stream"*'), *ACCOUNT, *DEFAULTS],
     "deleting the CDC stream"),
])
def test_ctrl_c_right_after_a_section_s_blank_line_prints_no_second_one(tmp_path: Path, form: str,
                                                                        words: list[str], arms: list[str],
                                                                        stop_at: str) -> None:
    """L1: the section's blank line is the one above the stop's line (end prints none of its own
    after it), then the stop, then next:, then details: last (the 2026-12-18 end, G05, G11), on
    the screen and in the log."""
    script = (clone_from_host() if form == "clone"
              else setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record()))
    directory, env = _home(tmp_path, f"dfr-{form}.sh", script, arms)
    screen, status = _terminal(directory, env, words, stop_at=stop_at)
    assert status == 130, screen
    text = shown(screen)
    log = ran_log(directory / f"{form}.log", 130)
    details = [f"details: ~/dfr-setup/{form}.log"]
    for each in (text, log):
        assert blank_problems(each) == [], each
        parts = sections(each)[:-1]
        assert parts[-2][0].startswith("stopped (Ctrl-C) ") and parts[-1][0].startswith("next: "), each
        assert sections(each)[-1] == details, each
    # Above the stop, the section the blank line closed: the clone's answer and its cutover_at; the
    # teardown's preview on the screen, its question with --yes in the log.
    above = sections(log)[-4]
    assert above[0].startswith("Type yes once " if form == "clone" else
                               "Type teardown to delete them (Enter cancels): teardown (--yes)"), log
    assert form != "clone" or above[-1].startswith("  ! cutover_at "), log
    assert form == "clone" or sections(text)[-4][0].startswith("would delete 7 in ap-northeast-2, account "), text


def _teardown_at_its_question(tmp_path: Path, answer: bytes = b"") -> tuple[str, int, str]:
    """dfr-run teardown --local in a terminal, to its question: ``answer`` typed there, or Ctrl-C."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    directory, env = _home(tmp_path, "dfr-teardown.sh", script, [*ACCOUNT, *DEFAULTS])
    question = QUESTION
    screen, status = _terminal(directory, env, ["teardown", "--local"], answer=answer, after=question,
                               stop_at=None if answer else question)
    return shown(screen), status, logged(directory / "teardown.log")


# The teardown's question (G11-06).
QUESTION = "Type teardown to delete them (Enter cancels): "


def test_ctrl_c_at_the_teardown_s_question_keeps_it(tmp_path: Path) -> None:
    """L2, PASTE-3: the question and its ^C stay on the screen (the trap ends the line, it does not
    clear it), then the cancel right under it (G11-08), one blank line and next:, on the screen as
    in the log; nothing was deleted."""
    text, status, log = _teardown_at_its_question(tmp_path)
    assert status == 130, text
    cancel = "cancelled (Ctrl-C): nothing changed"
    assert sections(text)[-2] == [QUESTION + "^C", cancel], text
    assert sections(log)[-2] == [QUESTION.rstrip(), cancel], log
    for each in (text, log):
        assert blank_problems(each) == [] and sections(each)[-1][0].startswith("next: "), each
        assert "  ✓ " not in each, each


@pytest.mark.parametrize("answer, said", [(b"teardown\n", "teardown"), (b"no\n", "no"), (b"\x04", "")])
def test_an_answer_at_the_teardown_s_question_is_followed_by_what_it_does(tmp_path: Path, answer: bytes,
                                                                         said: str) -> None:
    """ask_word ends the question's line and what the answer does follows it directly, as the
    host's questions (STYLE rule 16; re-test Q-04): it takes back the terminal's echo of Enter (a
    cursor up), so the screen has no blank line the log has not; an end of input (Ctrl-D, L4)
    the same."""
    text, status, log = _teardown_at_its_question(tmp_path, answer)
    assert status == 0, text
    # The end's line 1 right under the question (G11-09, G11-08); the log has the answer too, and
    # the steps under it.
    result = ("done: the fallback is taken down (7 deleted)" if said == "teardown" else
              f'cancelled: nothing changed (got "{said}", not teardown)' if said else
              "cancelled: nothing changed (got an empty line, not teardown)")
    for each, typed in ((text.split("would delete 7 in ", 1)[1], said), (log, said)):
        question = (QUESTION + typed).rstrip()
        [section] = [part for part in sections(each) if part[0].rstrip() == question]
        if each is log and said == "teardown":
            assert section[1].startswith("  ✓ the CDC stream "), each
        else:
            assert section[1] == result, each
        assert blank_problems(each) == [], each


def test_ctrl_c_at_the_first_delete_after_the_answer_gives_one_blank_line(tmp_path: Path) -> None:
    """Ctrl-C at the first delete, right after teardown was typed: the question with its answer,
    one blank line (end's, since the answer gives none now: re-test Q-04), the stop, next:; on the
    screen as in the log."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    directory, env = _home(tmp_path, "dfr-teardown.sh", script, [_sleeps('*"dsql delete-stream"*'), *ACCOUNT,
                                                                 *DEFAULTS])
    screen, status = _terminal(directory, env, ["teardown", "--local"], answer=b"teardown\n", after=QUESTION,
                               stop_at="deleting the CDC stream")
    assert status == 130, screen
    text = shown(screen)
    log = ran_log(directory / "teardown.log", 130)
    # Line 1 right under the answer on the screen (G11-07: the live line and the ^C taken away);
    # in the log, end's blank line after the question (no step came before it).
    assert sections(text)[-3][:2] == [QUESTION + "teardown", "stopped (Ctrl-C) at the CDC stream"], text
    assert sections(log)[-4] == [QUESTION + "teardown"], log
    assert sections(log)[-3][0] == "stopped (Ctrl-C) at the CDC stream", log
    for each in (text, log):
        assert blank_problems(each) == [], each
        assert sections(each)[-2][0].startswith("next: ") and sections(each)[-1] == [
            "details: ~/dfr-setup/teardown.log"], each


# --------------------------------------------------------------------------- the visual style v2, P4


def test_the_teardown_s_question_shows_through_dfr_run_s_pipeline_before_any_input(tmp_path: Path) -> None:
    """V2-13, V2-18: the teardown's question ends in no newline, and the terminal shows it while
    the script waits for the answer, before anything is typed: dfr-run's tee and cat pass on what
    comes as it comes (a sed painter on the screen's copy would show it only after Enter). Its
    word to type is bold, painted where the line is printed, the rest plain; the log has it plain
    once the answer ends its line."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    directory, env = _home(tmp_path, "dfr-teardown.sh", script, [*ACCOUNT, *DEFAULTS])
    asked: list[str] = []
    screen, status = _terminal(directory, env, ["teardown", "--local"], answer=b"no\n", after=QUESTION, asked=asked)
    assert status == 0, screen
    # The last thing on the screen before the answer: nothing came after it while it waited.
    [before] = asked
    before = before.replace("\r\n", "\n")
    assert before.endswith(f"\n\nType {BOLD}teardown{OFF} to delete them (Enter cancels): "), before[-200:]
    text = shown(screen)
    # What the answer does follows it directly (re-test Q-04), then next: (G11-08).
    cancel = 'cancelled: nothing changed (got "no", not teardown)'
    assert sections(text.split("would delete 7 in ", 1)[1])[-2] == [QUESTION + "no", cancel], text
    log = logged(directory / "teardown.log")
    assert ESCAPE not in log and [QUESTION + "no", cancel] in sections(log), log


def _utf8_locale() -> Optional[str]:
    """A UTF-8 locale this machine has (a Mac's en_US.UTF-8, Linux's C.UTF-8), if any."""
    found = subprocess.run(["locale", "-a"], capture_output=True, text=True, timeout=30).stdout.split()
    return next((name for name in ("en_US.UTF-8", "C.UTF-8", "en_US.utf8", "C.utf8") if name in found), None)


def test_a_byte_that_is_not_utf8_keeps_the_run_and_the_log_whole(tmp_path: Path) -> None:
    """V2-18: in a UTF-8 locale a Mac's sed stopped at a byte that is not UTF-8 ("RE error: illegal
    byte sequence"); tee, writing to it, died of SIGPIPE, and the script with it: the screen and
    the log lost every line after it, and dfr-run the script's exit status. dfr-run's sed reads
    bytes (LC_ALL=C): the screen and the log get every line as it came, and the status is the
    script's. A wait after the byte gives a sed that stopped the time to be gone."""
    locale = _utf8_locale()
    if locale is None:
        pytest.skip("no UTF-8 locale here")
    script = ("main() {\n  echo one; printf '\\xff not UTF-8\\n'; sleep 0.5; echo after; exit 3\n}\n"
              f"{SCRIPT_END}\n")
    directory, env = _home(tmp_path, "dfr-stream.sh", script, [])
    done = subprocess.run([bash_or_skip(), "./dfr-run", "stream", "--yes", "--local"], cwd=directory,
                          capture_output=True, timeout=60, stdin=subprocess.DEVNULL,
                          env={**env, "LC_ALL": locale, "LANG": locale})
    printed = b"one\n\xff not UTF-8\nafter\n"
    assert done.returncode == 3, done.stdout + done.stderr
    assert done.stdout.endswith(b"(logged to ~/dfr-setup/stream.log)\n\n" + printed), done.stdout
    assert b"illegal byte" not in done.stdout + done.stderr
    assert logged_bytes(directory / "stream.log") == printed


SAID = ('say "" "" "next: a note long enough to wrap at the edge of the terminal, then its citation'
        ' (getting started, Create the clone):"\n'
        'say "" "" "a line that says next: inside it"\nsay "" "" "next:"\n')


def test_say_paints_a_leading_next_bold_cyan_after_the_wrap(tmp_path: Path) -> None:
    """V2-10, V2-18: say paints a leading next: bold cyan (1;36) once the text is wrapped, so the
    wrap is the plain text's and only the label is painted; next: inside a line stays plain, and
    without DFR_COLOR there is no escape."""
    body = setup_cmd._glue_citations(SAID.split("\n")[0]) + "\n" + "\n".join(SAID.split("\n")[1:])
    plain = run_script(_probe(body), tmp_path / "plain", defaults=(), name="probe.sh")
    colored = run_script(_probe(body), tmp_path / "colored", defaults=(), name="probe.sh", env={"DFR_COLOR": "1"})
    assert plain.code == colored.code == 0, plain.err + colored.err
    assert ESCAPE not in plain.out
    assert colored.out.splitlines() == [
        f"{BOLD_CYAN}next:{OFF} a note long enough to wrap at the edge of the terminal, then its",
        "citation (getting started, Create the clone):",
        "a line that says next: inside it",
        f"{BOLD_CYAN}next:{OFF}"]
    assert ANSI.sub("", colored.out) == plain.out and printed_problems(plain.out) == []


def test_every_next_a_script_says_is_bold_cyan_and_the_rest_unchanged(tmp_path: Path) -> None:
    """V2-18: the preparation's, the clone's and the CDC stream's next: (the preparation's goes
    through say since its P4), the [host] or [admin shell] tag after it bold blue (the packed
    transport's extra 7); the screen is the same with its colors off. The preparation's ends in
    its next: (G04-prepare-done): the label says when."""
    color = {"DFR_COLOR": "1"}
    runs = {
        "prepare": (prepare(tmp_path / "prepare", env=color), prepare(tmp_path / "prepare-plain")),
        "stream": tuple(run_form(stream_script(), tmp_path / f"stream{n}", [listed(), *CREATED], name="dfr-stream.sh",
                                 env=env) for n, env in ((1, color), (2, None))),
    }
    for form, (colored, plain) in runs.items():
        assert colored.code == plain.code == 0, colored.err
        nexts = [line for line in colored.out.splitlines() if ANSI.sub("", line).startswith("next:")]
        assert nexts and all(line.startswith(f"{BOLD_CYAN}next:{OFF} ") for line in nexts), (form, nexts)
        assert ANSI.sub("", colored.out) == plain.out and ESCAPE not in plain.out, form
    assert "[host]" not in runs["prepare"][0].out
    assert f"{BOLD_CYAN}next:{OFF} \x1b[1;34m[admin shell]{OFF} once the migration's" in runs["prepare"][0].out
    assert f"{BOLD_CYAN}next:{OFF} \x1b[1;34m[host]{OFF} " in runs["stream"][0].out
    assert runs["prepare"][1].out.endswith("\n\nnext: [admin shell] once the migration's replication has stopped:\n"
                                           "    cd ~/dfr-setup && ./dfr-run clone\n")


@pytest.mark.parametrize("by, lines", [
    ("ssm-user", ["dfr-teardown.sh: the fallback of exampleclusterid0123456789 into",
                  "app-fallback (ap-northeast-2); host part done",
                  "2026-12-04 09:12 UTC by ssm-user"]),
    # A name of 64 characters (the record's longest): the date with its time only, never apart.
    ("a" * 64, ["dfr-teardown.sh: the fallback of exampleclusterid0123456789 into",
                "app-fallback (ap-northeast-2); host part done 2026-12-04 09:12 UTC by",
                "a" * 64]),
])
def test_the_teardown_s_first_line_keeps_its_time_with_who(tmp_path: Path, by: str, lines: list[str]) -> None:
    """V2-03: the record's time and who took the host part down are one word to the wrap ("by"
    no longer ends a line with the name alone below it), when they fit on a line; never a date
    apart from its time. 0 bytes: the glue is one byte for each space."""
    ran = run_form(teardown_script(by=by), tmp_path, ACCOUNT)
    assert ran.code == 2, ran.err
    # Then the account check's line (the log's, under dfr-run: G11).
    assert sections(ran.out)[0] == [*lines, ACCOUNT_CHECKED] and printed_problems(ran.out) == []


# The account check's line, first in the log (G11: before the preview).
ACCOUNT_CHECKED = "this shell's AWS account: 111122223333 (the record's)"


def test_the_teardown_s_stays_continues_at_indent_2_as_not_there(tmp_path: Path) -> None:
    """V2-05, G11-06: the preview's rows continue at their text's column (19), so that no
    continuation reads as a row of its own; each stays row is one line, the clone's apart from the
    original's (the review's teardown F8); the log's not there: (and kept:) continue at indent 2,
    under their heading."""
    ran = run_form(teardown_script(), tmp_path, ACCOUNT)
    assert ran.code == 2, ran.err
    plan = sections(ran.out)[1]
    assert plan[0] == "dry run: nothing changed (no terminal to ask in)"
    stays = next(n for n, line in enumerate(plan) if line.startswith("  stays "))
    assert plan[stays:] == ["  stays            the clone app-fallback",
                            "  stays            the original app, the DSQL cluster",
                            "not there: the CloudFormation stack dfr-setup-c3611d53"]
    assert all(re.match(r"  [a-zA-Z ]{15}  \S", line) for line in plan[1:stays]), plan


@pytest.mark.parametrize("length", [20, 40, 64, 65, 128])
def test_deleted_never_stands_alone_after_a_name_that_leaves_it_room(tmp_path: Path, length: int) -> None:
    """Re-test Q-08: remove glues deleted to the name before it (V2-03), so it never ends up alone
    on a line, for a name of up to 64 characters (IAM's longest: the word stays within 76 at
    indent 4). A longer name (a Kinesis stream's or a policy's, up to 128) keeps its space: glued,
    the word would pass 76 where the line does not. A policy's line says whose it is first (the
    review of re-test batch 2, S-1 and UX-3: "of <role>" last glued deleted to the role), the
    longest of them the shared role's."""
    name = "dfr-" + "x" * (length - 4)
    body = "\n".join([*setup_forms._teardown_helpers(),
                      f'remove "the shared role\'s policy {name}" iam delete-role-policy --role-name r --policy-name {name}',
                      f'remove "the Kinesis stream {name}" kinesis delete-stream --stream-name {name}'])
    ran = run_script(_probe(body), tmp_path, defaults=(), name="probe.sh")
    assert ran.code == 0, ran.err
    lines = ran.out.splitlines()
    named = [line for line in lines if name in line]
    assert len(named) == 2, lines
    if length <= 64:
        assert all(line.endswith(f"{name} deleted") for line in named), lines
        assert "    deleted" not in lines and all(len(line) <= 76 for line in lines), lines
    else:
        assert lines.count("    deleted") == 2, lines
    assert printed_problems(ran.out) == [], ran.out


@pytest.mark.parametrize("role", ["dfr-example-host", "ecommerce-host-role", "r" * 64])
def test_each_policy_s_step_says_whose_it_is_and_deleted_stays_with_its_name(tmp_path: Path, role: str) -> None:
    """The review of re-test batch 2 (S-1, UX-3): the steps were "the policy <p> of <role>", and
    with the hands-on role the wrap left "<role> deleted" on a line of its own, as if the host's
    role were deleted. Each policy's step says whose it is first, and is one line whatever the
    role (the plan's row names it); the stop of one that fails names the policy it stopped on
    (the 2026-12-18 end: the stop's line, then next: last)."""
    ran = run_form(teardown_script(role=role), tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    steps = sections(ran.out)[2]
    assert [line for line in steps if "policy" in line] == [
        f"  ✓ the CDC role's policy {NAMES.cdc_policy} deleted",
        f"  ✓ the host's policy {NAMES.host_policy} deleted",
        f"  ✓ the host's policy {NAMES.target_policy} deleted"], steps
    assert not [line for line in steps if role in line], steps
    denied = [f"*\"delete-role-policy --role-name {role} --policy-name {NAMES.target_policy}\"*) "
              "echo 'An error occurred (AccessDenied) when calling the DeleteRolePolicy operation: no' >&2; exit 254;;",
              *ACCOUNT]
    ran = run_form(teardown_script(role=role), tmp_path / "denied", denied, env={"TEARDOWN": "yes"})
    assert ran.code == 1, ran.err
    # The step names the policy, line 1 its kind, the to do row the policy again (G11-07).
    assert f"✗ the host's policy {NAMES.target_policy} was not deleted:" in flat(ran.err)
    assert ("\n\nstopped at the host policy: AWS refused a call (AccessDenied)\n  done   4 of 7 deleted\n"
            f"  to do  host policy {NAMES.target_policy}\n") in ran.err
    assert flat(ran.err).endswith("next: [admin shell] fix the error above, then run it again: "
                                  "cd ~/dfr-setup && ./dfr-run teardown")
    assert printed_problems(ran.out + ran.err) == [], ran.out + ran.err


@pytest.mark.parametrize("role", ["dfr-example-host", "ecommerce-host-role"])
def test_the_host_policies_row_keeps_the_role_on_its_first_line(tmp_path: Path, role: str) -> None:
    """Re-test Q-09, G11-06: a row for each of the host's policies, by its exact name, one line
    each (76 columns at most); the role they are on is the host's, which stays: never a row's
    name, never alone on a line."""
    ran = run_form(teardown_script(role=role), tmp_path, ACCOUNT)
    assert ran.code == 2, ran.err
    plan = sections(ran.out)[1]
    at = next(n for n, line in enumerate(plan) if line.startswith("  host policy "))
    assert plan[at:at + 2] == ["  host policy      dsql-fallback-replicator-c3611d53",
                               "  host policy      dsql-fallback-replicator-target-c3611d53"], plan
    assert not [line for line in plan if role in line], plan
    assert printed_problems(ran.out) == [], ran.out


# --------------------------------------------------------------------------- the helpers


MARKS = ('step ✓ "done"; step ✗ "failed"; step ! "needs a look"; step · "a note"\n'
         'step ✓ "a step whose text is long enough to wrap at the edge of the terminal, each ✓ in it plain"\n')


MARKS_BANG = ('step ! "a ! row whose text is long enough to wrap at the edge of the terminal, so it'
              ' is yellow on both"\nstep ! "with a ${ESC:+${ESC}1m}bold${ESC:+${ESC}m} word inside"\n')


def test_step_colors_its_mark_a_bang_row_whole_and_wraps_as_without_color(tmp_path: Path) -> None:
    """R-C: ✓ ✗ · color their mark only; a ! row is yellow on its whole line, each line of it after
    the indent, and yellow again after a reset inside it, never half yellow (decision C (colors) of
    the 2026-12-20 retest). The wrap is the plain text's."""
    plain = run_script(_probe(MARKS + MARKS_BANG), tmp_path / "plain", defaults=(), name="probe.sh")
    colored = run_script(_probe(MARKS + MARKS_BANG), tmp_path / "colored", defaults=(), name="probe.sh",
                         env={"DFR_COLOR": "1"})
    assert plain.code == colored.code == 0, plain.err + colored.err
    assert ESCAPE not in plain.out
    assert colored.out.splitlines() == [
        f"  {GREEN}✓{OFF} done", f"  {RED}✗{OFF} failed", f"  {YELLOW}! needs a look{OFF}",
        f"  {DIM}·{OFF} a note",
        f"  {GREEN}✓{OFF} a step whose text is long enough to wrap at the edge of the terminal,",
        "    each ✓ in it plain",
        f"  {YELLOW}! a ! row whose text is long enough to wrap at the edge of the terminal,{OFF}",
        f"    {YELLOW}so it is yellow on both{OFF}",
        f"  {YELLOW}! with a \x1b[1mbold{OFF}{YELLOW} word inside{OFF}"]
    assert ANSI.sub("", colored.out) == plain.out and printed_problems(plain.out) == []


def test_the_live_line_s_mark_is_dim_and_the_line_76_columns(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFR_COLOR", "1")
    done, terminal = _live(tmp_path, WAITED + f'live "{"x" * 100}"; live ""\n')
    assert done.returncode == 0, done.stdout
    # The time waited ticks: cyan (decision C (colors) of the 2026-12-20 retest).
    assert f"\r\x1b[K  {DIM}◌{OFF} the CDC stream: CREATING, {CYAN}0s{OFF}" in terminal
    assert f"  {GREEN}✓{OFF} the CDC stream is ACTIVE (1m " in done.stdout       # dfr-run's sed takes it off
    lines = [ANSI.sub("", part) for part in terminal.split("\r\x1b[K") if part]
    assert lines and max(len(line) for line in lines) == 76 and f"  ◌ {'x' * 72}" in lines


# The live line's steps, each drawn once (tick) and taken away: from the second on, a step that
# began 37s ago with ABOUT=900, 4m 37s into the run (its estimate on the run's clock: 4m + 15m);
# the last one began long before the run (a clone found there already): past its estimate.
COUNTED = "".join(f'LIVE_TEXT="{text}"; tick; live ""\n{after}' for text, after in (
    ("creating the CDC stream", "ABOUT=900 STEP_BEGAN=$((SECONDS - 37)) RUN_START=$((SECONDS - 277))\n"),
    ("creating the clone", ""), ("creating the clone's disk", ""), ("creating the clone of a long-named cluster", ""),
    ("x" * 80, "STEP_BEGAN=$((SECONDS - 86400))\n"), ("creating the clone", "")))


def test_the_live_line_counts_and_never_loses_its_count_or_time_to_the_cut(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Decision A of the 2026-12-20 retest: ``  ◌ <doing what> (k of n done), <elapsed>[ of about
    <estimate>][ · safe to Ctrl-C]``; past 76 columns `` · safe to Ctrl-C`` goes first, then the
    estimate, and only then is the text cut. Decision C: the ticking time and its estimate cyan
    (36), the ◌ dim, the count and the rest plain; no count before a script sets STEPS, nor safe to
    Ctrl-C while it asks (ASKING). A counted line has one clock, the run's since the answer
    (RUN_START), as the host's: a step's own time never shows next to the count, and its estimate
    is the run's time when it should be done (conventions §5)."""
    monkeypatch.setenv("DFR_COLOR", "1")
    body = ('ASKING=1 STEP_BEGAN=$((SECONDS - 3)) RUN_START=$((SECONDS - 600)); LIVE_TEXT="checking app and '
            'the host"; tick; live ""\n'
            'ASKING= STEPS=5 STEPS_DONE=0 RUN_START=$SECONDS STEP_BEGAN=$SECONDS; LIVE_TEXT="creating the CDC stream"'
            '; tick; live ""\n'
            "STEPS_DONE=2 STEP_BEGAN=$((SECONDS - 5)) RUN_START=$((SECONDS - 41))\n" + COUNTED)
    done, terminal = _live(tmp_path, body)
    assert done.returncode == 0, done.stdout
    # A busy machine may pass a second boundary between two lines: the seconds are matched.
    drawn = [re.sub(r"\b[34]s\b", "3s", re.sub(r"\d+m \d+s", "4m 37s", re.sub(r"\b4\ds\b", "41s", part)))
             for part in terminal.split("\r\x1b[K") if part]
    on = f"  {DIM}◌{OFF} "
    assert drawn == [
        f"{on}checking app and the host, {CYAN}3s{OFF}",          # no count: the step's own time
        f"{on}creating the CDC stream (0 of 5 done), {CYAN}0s{OFF} · safe to Ctrl-C",
        f"{on}creating the CDC stream (2 of 5 done), {CYAN}41s{OFF} · safe to Ctrl-C",
        f"{on}creating the clone (2 of 5 done), {CYAN}4m 37s of about 19m{OFF} · safe to Ctrl-C",
        f"{on}creating the clone's disk (2 of 5 done), {CYAN}4m 37s of about 19m{OFF}",
        f"{on}creating the clone of a long-named cluster (2 of 5 done), {CYAN}4m 37s{OFF}",
        f"{on}{'x' * 50} (2 of 5 done), {CYAN}4m 37s{OFF}",
        f"{on}creating the clone (2 of 5 done), {CYAN}4m 37s{OFF} · safe to Ctrl-C"], terminal
    assert max(len(ANSI.sub("", line)) for line in drawn) == 76
    # Without DFR_COLOR (a pipe, NO_COLOR, TERM=dumb: dfr-run passes none) no escape at all.
    monkeypatch.delenv("DFR_COLOR")
    (tmp_path / "plain").mkdir()
    done, terminal = _live(tmp_path / "plain", body)
    assert done.returncode == 0 and "\x1b[3" not in terminal and "\x1b[2m" not in terminal, terminal
    assert [ANSI.sub("", part) for part in terminal.split("\r\x1b[K") if part][1] == \
        "  ◌ creating the CDC stream (0 of 5 done), 0s · safe to Ctrl-C", terminal


def test_the_scripts_live_line_says_its_estimate_in_whole_minutes_as_the_host(tmp_path: Path) -> None:
    """The retest guide check of 2026-12-21, resumed clone: tick says a step's estimate rounded up
    to whole minutes from a minute on, under a minute as it is, as the host's verify
    (test_live_lines.ESTIMATES: 59s, 1m, 2m for 61s, 10m for 9m 41s, 15m, 1h 5m for 1h 4m 10s), on
    the step's clock and on the run's (STEPS); and a resumed clone's, its step begun 319s before
    the run with its 15 minutes: 9m 41s on the run's clock, said 10m."""
    from .test_live_lines import ESTIMATES

    body = "".join(f'STEPS={steps} ABOUT={seconds} STEP_BEGAN=$SECONDS RUN_START=$SECONDS LIVE_TEXT="x"; tick\n'
                   for steps in (0, 5) for seconds, _ in ESTIMATES)
    body += 'STEPS=5 ABOUT=900 STEP_BEGAN=$((SECONDS - 319)) RUN_START=$SECONDS; tick; live ""\n'
    done, terminal = _live(tmp_path, body)
    assert done.returncode == 0, done.stdout
    frames = [ANSI.sub("", part) for part in terminal.split("\r\x1b[K") if part]
    said = [re.fullmatch(r"  ◌ x(?: \(0 of 5 done\))?, \d+s of about (.+) · safe to Ctrl-C", frame) for frame in frames]
    assert all(said) and len(said) == 2 * len(ESTIMATES) + 1, frames
    assert [found.group(1) for found in said if found] == [text for _, text in ESTIMATES] * 2 + ["10m"], frames


def test_the_clone_s_instance_line_keeps_its_hint_to_a_first_run_s_estimate(tmp_path: Path) -> None:
    """The retest of 2026-12-23: once the clone is available its instance's wait says ``making the
    instance`` on the clone's estimate. 19 characters are the most that keep `` · safe to
    Ctrl-C`` up to a first run's 15 minutes: at 14m 5Xs the line is 76 columns. In a UTF-8 locale
    only: without one bash counts the · as 2, and the hint goes from 10m on."""
    locale = _utf8_locale()
    if locale is None:
        pytest.skip("no UTF-8 locale here")
    body = ('STEPS=5 STEPS_DONE=1 ABOUT=900 STEP_BEGAN=$((SECONDS - 890)) RUN_START=$STEP_BEGAN'
            ' LIVE_TEXT="making the instance"; tick; live ""\n')
    done, terminal = _live(tmp_path, body, {"LC_ALL": locale, "LANG": locale})
    assert done.returncode == 0, done.stdout
    frame = next(ANSI.sub("", part) for part in terminal.split("\r\x1b[K") if part)
    assert re.fullmatch(r"  ◌ making the instance \(1 of 5 done\), 14m 5\ds of about 15m · safe to Ctrl-C", frame)
    assert len(frame) == 76, frame


def _seconds(took: str) -> int:
    """``dur``'s text (``4s``, ``6m 1s``) in seconds."""
    sizes = {"d": 86400, "h": 3600, "m": 60, "s": 1}
    return sum(int(part[:-1]) * sizes[part[-1]] for part in took.split())


def test_the_scripts_live_line_near_the_limit_keeps_one_shape_for_a_whole_minute(tmp_path: Path) -> None:
    """The retest guide check of 2026-12-21, in bash: tick fits the line with its time at its widest
    in its minute (wide, as the host's live_line.widest), so that a line near the 76 columns keeps
    one shape a minute: the hint under a minute (59s leaves room for it), none from 1m on, and it
    never comes back (it did for the one second at each whole minute: 6m is shorter than 6m 1s).
    wait_until's line without a step cuts its words with the time at its widest too, before its
    ", "."""
    from .test_live_lines import SECONDS

    what = "writing the host policy on dfr-host"
    loop = " ".join(f"{{{first}..{last}}}" for first, last in ((0, 119), (300, 419)))
    body = (f'STEPS=5 STEPS_DONE=4 ABOUT=0 LIVE_TEXT="{what}"\n'
            f"for t in {loop}; do RUN_START=$((SECONDS - t)) STEP_BEGAN=$SECONDS; tick; done; live \"\"\n"
            'state() { if [[ -e asked ]]; then echo ACTIVE; else touch asked; echo CREATING; fi; }\n'
            f'LIVE_TEXT=; wait_until 1 ACTIVE "{"x" * 80}" state\n')
    done, terminal = _live(tmp_path, body)
    assert done.returncode == 0, done.stdout
    frames = [part for part in terminal.split("\r\x1b[K") if part]
    assert len(frames) == len(SECONDS) + 10 and "\x1b[" not in "".join(frames), terminal
    shapes: dict[int, set[str]] = {}
    for frame in frames[:len(SECONDS)]:
        # A busy machine may pass a second boundary between two ticks: each frame by its own time.
        found = re.fullmatch(rf"  ◌ {what} \(4 of 5 done\), (\d+[dhms](?: \d+[dhms])?)(.*)", frame)
        assert found, frame
        shapes.setdefault(_seconds(found.group(1)) // 60, set()).add(found.group(2))
    assert shapes[0] == {" · safe to Ctrl-C"} and all(shapes[minute] == {""} for minute in (1, 5, 6)), shapes
    # The wait's 10 frames: 67 columns of its words, then their ", " and room for 59s (75 columns
    # with 0s, not 76): the time is never glued to a cut word.
    assert {re.sub(r"\d+s$", "0s", frame) for frame in frames[len(SECONDS):]} == {f"  ◌ {'x' * 67}, 0s"}, frames


@pytest.mark.parametrize("typed", [None, "teardown\n"])
def test_the_teardown_is_in_sections(tmp_path: Path, typed: Optional[str]) -> None:
    """The first lines with the account check, the preview with what stays (and the log's not
    there:), the question with what its answer does (ask_word ends its line): the steps, then the
    end (G11-09); without a terminal, the dry run's rows, then next: with the --yes form (G11-06)."""
    ran = run_form(teardown_script(), tmp_path, ACCOUNT, typed=typed)
    assert ran.code == (2 if typed is None else 0), ran.err
    parts = sections(ran.out)
    assert parts[0][0].startswith("dfr-teardown.sh: the fallback of ") and parts[0][3:] == [ACCOUNT_CHECKED]
    assert parts[1][-1].startswith("not there: ") and [line for line in parts[1] if line.startswith("  stays ")]
    if typed is None:
        assert parts[1][0] == "dry run: nothing changed (no terminal to ask in)"
        assert parts[2:] == [["next: [admin shell] delete them in ap-northeast-2, account 111122223333:",
                              "    cd ~/dfr-setup && TEARDOWN=yes ./dfr-run teardown"]]
    else:
        assert parts[1][0] == "would delete 7 in ap-northeast-2, account 111122223333 (cannot be undone):"
        assert ran.err == QUESTION + "\n"
        # A step's command of 2 lines or more between copy markers (the packed transport's extra 5);
        # the counts by the preview's rows, what was never there on the line after (G11-10).
        at = parts[2].index("this run: 7 of 7 deleted; never there: the")
        assert parts[2][at + 1] == "  CloudFormation stack dfr-setup-c3611d53", parts[2]
        assert len(parts) == 4 and all(line.startswith(("  ✓ ", "  · ", "    ", "this run: ")) or
                                       output.is_copy_marker(line) for line in parts[2][:at] + parts[2][at + 2:])
        assert parts[3] == ["done: the fallback is taken down (7 deleted)",
                            "  left  the clone app-fallback (running, deletion protection on)"]
    assert blank_problems(ran.out) == [] and printed_problems(ran.out) == []


def test_a_teardown_with_the_canary_left_is_in_sections(tmp_path: Path) -> None:
    """The canary's ! row is the preview's last (no block of its own before the question); the
    steps, with the item and its statements after them; then the end, done with the canary's !
    row and the left rows, and one next: (G11-12's variant)."""
    ran = run_form(teardown_script(canary="unchecked"), tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 1, ran.err
    parts = sections(ran.out)
    assert parts[1][0].startswith("would delete 7 in ") and parts[1][-2:] == [
        "  ! the DSQL canary is not dropped: run dfr teardown on the host first",
        "not there: the CloudFormation stack dfr-setup-c3611d53"], parts[1]
    assert parts[2][0] == "  ✓ the CDC stream wxyz2345abcd6789efgh0ijklm deleted"
    assert parts[2][-1] == "    DROP SCHEMA dfr;"
    assert parts[3:] == [["done: the fallback is taken down (7 deleted)", "  ! the host part did not drop the DSQL canary",
                          "  left  the clone app-fallback (running, deletion protection on)"],
                         ["next: [host] read what to do with the DSQL canary:", "    dfr help m"]], parts
    assert blank_problems(ran.out) == [] and printed_problems(ran.out) == []


@pytest.mark.parametrize("canary", ["unchecked", "failed"])
def test_the_aws_teardown_with_the_canary_left_exits_1_through_dfr_run(tmp_path: Path, canary: str) -> None:
    """D7 of the batch's plan (left-3 of the benchmark review of 2026-12-09): the AWS part with
    the canary the host part did not drop (DSQL did not answer, or a statement failed) exits 1:
    everything else was done, and a script reading 0 would take it for done. Through dfr-run
    --yes, the operator's way: its exit status is the script's 1; the screen's end is done with
    the canary's ! row and one next: on the host, the runbook's entry (m) (G11-12's variant), and
    the statements for the DSQL admin role, with the rule to read the canary twice, are in the log
    only (the top rule: details to the log)."""
    script = teardown_script(canary=canary)
    directory, env = _home(tmp_path, "dfr-teardown.sh", script, [*ACCOUNT, *DEFAULTS])
    screen, status = _terminal(directory, env, ["teardown", "--yes", "--local"])
    text = shown(screen)
    assert status == 1, text
    assert "stopped short" not in text and "_dfr_canary" not in text, text
    assert "done: the fallback is taken down (7 deleted)\n  ! the host part did not drop the DSQL canary\n" in text, text
    assert text.rstrip("\n").endswith("next: [host] read what to do with the DSQL canary:\n    dfr help m\n\n"
                                      "details: ~/dfr-setup/teardown.log"), text
    log = logged(directory / "teardown.log")
    for statement in ("SELECT written_at FROM dfr._dfr_canary;", "DROP TABLE dfr._dfr_canary;", "DROP SCHEMA dfr;"):
        assert f"\n    {statement}\n" in log
    assert "run the first statement twice" in " ".join(log.split()) and "stopped short" not in log
    assert blank_problems(text) == []


@pytest.mark.parametrize("env, mark", [({}, f"  {DIM}◌{OFF} "), ({"NO_COLOR": "1"}, "  ◌ "), ({"TERM": "dumb"}, None)])
@pytest.mark.parametrize("host", ["answers", "pending", "refuses"])
def test_the_wait_for_the_host_is_one_live_line_taken_away_once_it_answered(
        tmp_path: Path, env: dict[str, str], mark: Optional[str], host: str) -> None:
    """The benchmark review of 2026-12-09, rank 12 (1): dfr-fetch's wait for Session Manager (up to
    1m 40s) was silent. On a terminal its stderr shows one live line while it waits (STYLE rule 7,
    as the scripts' live): what it gets and for how long at most (G04-prepare-preview-fetched: no
    instance id), its mark dim but with
    NO_COLOR; taken away before anything else is printed, so the screen is the one it was: the
    host's answer, its state when it gave none, or AWS's refusal. A dumb terminal (no cursor) gets
    none. Without a terminal nothing new is printed (every other test of dfr-fetch's screens)."""
    home = install(tmp_path)
    arms = {"answers": [], "pending": ['*"--query Status"*) echo Pending;;', WAIT_TIMEOUT],
            "refuses": [f'"ssm send-command"*) printf "\\n%s\\n" "{EXPIRED}" >&2; exit 254;;']}[host]
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()) if host == "answers" else "")
    stub = _stub(tmp_path, arms)
    base = {key: value for key, value in os.environ.items() if key != "NO_COLOR"}
    environment = {**base, "HOME": str(home), "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}",
                   "TERM": "xterm-256color", **env}
    if host == "answers":
        screen, status = _terminal(home / "dfr-setup", environment, ["clone"], answer=b"no\n",
                                   after="Type yes to run dfr-clone.sh: ")
    else:
        screen, status = _terminal(home / "dfr-setup", environment, ["clone"])
    assert status == (0 if host == "answers" else 1), screen
    asking = f"getting the clone script from the host, up to {setup_cmd.SSM_WAITER}"   # G04: no instance id
    if mark is None:
        assert asking not in screen and CLEAR not in screen, screen
    else:
        # Shown while it waits, then taken away, before the host's answer or anything else.
        assert f"{CLEAR}{mark}{asking}{CLEAR}" in screen, screen
        assert screen.count(asking) == 1 and screen.index(asking) < screen.index("\n", screen.index(asking))
    text = shown(screen)
    assert asking not in text and blank_problems(text) == [], text
    # A failure is dfr-fetch's one screen, line 1 first (the 2026-12-19 retest, problems 17 and 29).
    first = {"answers": f"\ndfr-run: got dfr-clone.sh from {INSTANCE} ({REGION})",
             "pending": "error: the host does not answer (stopped, or its SSM agent is offline)\n",
             "refuses": "refused: this shell's AWS credentials expired\n"}[host]
    assert text.startswith(first), text
    if host == "pending":
        assert sections(text)[1:] == [["next: [admin shell] once the host answers, run it again:",
                                       "    cd ~/dfr-setup && ./dfr-run clone"]]


def test_a_ctrl_c_while_it_waits_for_the_host_takes_the_live_line_away(tmp_path: Path) -> None:
    """UX-6 of batch A's review: a Ctrl-C during the wait for Session Manager left the live line
    (``asking ... up to 1m 40s``) on the screen above dfr-run's ``stopped (Ctrl-C): nothing ran``,
    read as if it still asked. Now the line goes, the ^C the terminal echoed stays where it was
    typed, and dfr-run says it is cancelled and nothing changed, with the line that runs it again
    (G04-prepare-preview-fetched), exit 130."""
    home = install(tmp_path)
    (tmp_path / "host-out").write_text("")
    stub = _stub(tmp_path, ['"ssm wait command-executed"*) sleep 10;;'])
    base = {key: value for key, value in os.environ.items() if key != "NO_COLOR"}
    environment = {**base, "HOME": str(home), "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}",
                   "TERM": "xterm-256color", "NO_COLOR": "1"}
    asking = f"getting the clone script from the host, up to {setup_cmd.SSM_WAITER}"   # G04: no instance id
    screen, status = _terminal(home / "dfr-setup", environment, ["clone"], stop_at=asking)
    assert status == 130, screen
    assert f"{CLEAR}  ◌ {asking}" in screen, screen                  # it showed while it waited
    text = shown(screen)
    assert asking not in text, text
    # The cancel one newline after the ^C's line, as the script's own at its question (G04, G05).
    assert text.endswith("^C\ncancelled (Ctrl-C): nothing changed\n\n"
                         "next: [admin shell] to go ahead after all, run it again:\n"
                         "    cd ~/dfr-setup && ./dfr-run clone\n"), text
    assert "RAN" not in text and not (home / "dfr-setup" / "dfr-clone.sh").exists()
    # The log has the run (G05-clone-fetch-wait): its stamp, the cancel and how it ended.
    assert ran_log(home / "dfr-setup" / "clone.log", 130) == (
        "cancelled (Ctrl-C): nothing changed\n\nnext: [admin shell] to go ahead after all, run it again:\n"
        "    cd ~/dfr-setup && ./dfr-run clone\n")


def test_the_stream_the_clone_and_the_preparation_are_in_sections(tmp_path: Path) -> None:
    stream = run_form(stream_script(), tmp_path / "stream", [listed(("old1", "FAILED", "2026-11-01T00:00:00+00:00")),
                                                             into("old1"), *CREATED], name="dfr-stream.sh")
    clone = run_script(clone_script(clone_config("aurora-postgresql", database="app")), tmp_path / "clone",
                       [f"*DBClusterArn*) printf 'aurora-postgresql\\t17.4\\tTrue\\t{CLUSTER_ARN}\\n';;"])
    prepared = prepare(tmp_path / "prepare")
    for ran, first, verdict in ((stream, "dfr-stream.sh: ", "CDC stream ready: newstream1"),
                                (clone, "dfr-clone.sh: ", "done: clone app-fallback is ready"),
                                (prepared, "dfr-prepare.sh: ", "done: 5 AWS resources are created")):
        assert ran.code == 0 and ran.err == "", ran.err
        parts = sections(ran.out)
        assert len(parts) == 4, ran.out
        assert parts[0][0].startswith(first) and parts[1][0].startswith("  ")
        # The preparation's and the clone's done line come before next: (G04-prepare-done,
        # G05-clone-ready), the stream's verdict after.
        done, then = (parts[3], parts[2]) if ran is stream else (parts[2], parts[3])
        assert then[0].startswith("next: ") and (then[-1].startswith("    ")
                                                  or then[-1] == output.copy_marker(None, indent=2))
        assert done[0].startswith(verdict)
        assert blank_problems(ran.out) == [] and printed_problems(ran.out) == []


# --------------------------------------------------------------------------- the tools (V3)


def test_the_tools_say_their_version_and_the_tools_only_block_writes_them_over_older_ones(tmp_path: Path) -> None:
    """V3: the tools say this host's version on their second line (4 since dfr-run's values changed,
    V1 and V2; test_surface pins the number). An admin shell whose tools are the previous version
    (3, the 2026-12-07 hands-on test's) gets this host's from the tools-only block that dfr alone
    prints first: Session Manager's four calls, nothing else run or created. The versions are
    named from the constant (STYLE rule 9; the review of V1-V7, C5)."""
    current, previous = f"# dfr-tools {TOOLS_VERSION}", f"# dfr-tools {TOOLS_VERSION - 1}"
    for text in (setup_cmd.run_script(), setup_cmd.fetch_script(INSTANCE, REGION),
                 setup_cmd.fetch_script(INSTANCE, REGION, LONG_PATH)):
        assert text.splitlines()[1] == current
    home = tmp_path / "home"
    directory = home / "dfr-setup"
    directory.mkdir(parents=True)
    older = {"dfr-fetch": setup_cmd.fetch_script(INSTANCE, REGION, SERVICE_CONFIG), "dfr-run": setup_cmd.run_script()}
    for name, text in older.items():
        (directory / name).write_text(text.replace(current, previous, 1))
        (directory / name).chmod(0o755)
    (tmp_path / "host-out").write_text(setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host",
                                                            instance_id=INSTANCE))
    done = paste("bash", tmp_path, home, admin_shell_tools(INSTANCE, REGION))
    assert done.stdout.endswith("dfr-fetch and dfr-run written in ~/dfr-setup\nstatus 0\n"), done.stdout + done.stderr
    assert {name: (directory / name).read_text() for name in older} == older
    made = calls(tmp_path)
    assert len(made) == len(SESSION_MANAGER) and all(map(str.startswith, made, SESSION_MANAGER)), made
    # prepare.log: the line, with its time (G04: the log's first line before dfr-run's record).
    # dfr-fetch.err: the block's send-command's answer (the 2026-12-19 retest, problem 18).
    assert sorted(path.name for path in directory.iterdir()) == ["dfr-aws.err", "dfr-fetch", "dfr-fetch.err",
                                                                  "dfr-prepare.sh", "dfr-run", "prepare.log"]
    assert re.fullmatch(r"dfr-fetch and dfr-run written in ~/dfr-setup \(\d\d:\d\d UTC\)\n",
                        (directory / "prepare.log").read_text())


@pytest.mark.parametrize("form", ["prepare", "clone", "stream", "teardown", "access"])
def test_the_tools_get_show_and_run_each_form_this_host_prints(tmp_path: Path, form: str) -> None:
    """V3: the tools the preparation writes (TOOLS_VERSION) take every form of this host: dfr-fetch
    asks it packed and gets it whole, dfr-run shows its values (each line copy-safe) and runs it
    with --yes. The preparation, the clone and the teardown preview and ask themselves (G04, G05,
    G11): dfr-run writes where it came from and its values in NAME.log, and runs it, its output in
    the log too."""
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(_stops_after_its_values(_scripts()[form]))
    done = shell_line("bash", tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {form} --yes")
    log = logged(home / "dfr-setup" / f"{form}.log")
    assert [call for call in calls(tmp_path) if call.startswith("ssm send-command")] != []
    assert host_command(home) == f"/usr/local/bin/dfr setup{'' if form == 'prepare' else ' ' + form} --packed"
    if form in ("prepare", "clone", "teardown"):
        log = ran_log(home / "dfr-setup" / f"{form}.log", 0)
        assert done.returncode == 0 and done.stdout == "" and log.endswith("\nRAN\n"), done.stdout + done.stderr
        assert log.startswith(f"dfr-run: got dfr-{form}.sh from {INSTANCE} ({REGION})\n"), log
        assert _value_lines(log)[0] == f"REGION={REGION}"
        return
    assert done.returncode == 0 and done.stdout.endswith("\n\nRAN\n"), done.stdout + done.stderr
    assert _value_lines(done.stdout)[0] == f"REGION={REGION}"
    assert log == "RAN\n"


# --------------------------------------------------------------------------- the teardown (V6)


def test_the_teardown_s_plan_names_dfr_setup_among_what_stays(tmp_path: Path) -> None:
    """V6a, G11-06 and G11-09: the preview's stays row names the databases it does not touch (the
    clone kept, the original, the DSQL cluster); what is the user's then is the end's left rows,
    the host under dfr-run (G11-09; not with --local, nor by hand: here), ~/dfr-setup none."""
    shown_plan = run_form(teardown_script(), tmp_path / "plan", ACCOUNT)
    assert shown_plan.code == 2, shown_plan.err
    plan = " ".join(" ".join(sections(shown_plan.out)[1]).split())
    assert "stays the clone app-fallback stays the original app, the DSQL cluster not there:" in plan, plan
    ran = run_form(teardown_script(), tmp_path / "ran", ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    assert sections(ran.out)[-1] == ["done: the fallback is taken down (7 deleted)",
                                     "  left  the clone app-fallback (running, deletion protection on)"]
    assert "~/dfr-setup (" not in ran.out and f"the host {INSTANCE} (running)" not in ran.out
    ran = run_form(teardown_script(), tmp_path / "dfr-run", ACCOUNT, env={"TEARDOWN": "yes", "DFR_TOOLS": "6"})
    assert sections(ran.out)[-1][-1] == f"  left  the host {INSTANCE} (running)", ran.out


def test_a_teardown_before_the_clone_says_what_it_takes_down(tmp_path: Path) -> None:
    """V6b: a record of a teardown before the clone (no final reports, no canary's state: the host
    part writes them only after a clone) names no clone in the script's first line."""
    before = run_form(teardown_script(final_reports={}, canary=None), tmp_path / "before", ACCOUNT)
    assert before.code == 2, before.err
    assert " ".join(sections(before.out)[0]) == (
        "dfr-teardown.sh: the preparation for exampleclusterid0123456789 in ap-northeast-2 (no clone was"
        f" made); host part done 2026-12-04 09:12 UTC by ssm-user {ACCOUNT_CHECKED}")
    assert printed_problems(before.out) == []
    after = run_form(teardown_script(), tmp_path / "after", ACCOUNT)
    assert " ".join(sections(after.out)[0]).startswith(
        "dfr-teardown.sh: the fallback of exampleclusterid0123456789 into app-fallback (ap-northeast-2);")
    for canary in ("dropped", "unchecked"):        # a clone's record, whatever its reports
        assert "(no clone was made)" not in teardown_script(final_reports={}, canary=canary)


def test_a_long_canary_schema_s_statements_stay_within_76_columns(tmp_path: Path) -> None:
    """V6c: a source.canary_schema of 63 characters (PostgreSQL's longest name) made the DROP TABLE
    line 91 columns: past 76 a statement's name goes on a line of its own at indent 6 (one word),
    in the AWS part's item and in the host part's drop."""
    from dsql_fallback_replicator.cli.admin_meta import Dropped, sql_lines, statement_lines

    schema = "s" * 63
    cfg = clone_config()
    cfg = cfg.model_copy(update={"source": cfg.source.model_copy(update={"canary_schema": schema})})
    ran = run_form(setup_forms.render_teardown(cfg, SERVICE_CONFIG, record=record(canary="unchecked")), tmp_path,
                   ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 1, ran.err
    # The item's statements, then the end (done, its ! row; the review's teardown F2 and F3).
    assert (f"    SELECT written_at FROM\n      {schema}._dfr_canary;\n"
            f"    DROP TABLE\n      {schema}._dfr_canary;\n"
            f"    DROP SCHEMA\n      {schema};\n\ndone: the fallback is taken down (7 deleted)\n") in ran.out, ran.out
    assert printed_problems(ran.out) == []
    assert rendered_problems(ran.out, strict_width=True, tolerate=(), script=True) == [], ran.out
    done = Dropped(meta=True, canary="left", statements=(f"DROP TABLE {schema}._dfr_canary", f"DROP SCHEMA {schema}"))
    assert statement_lines(done)[1:] == ["    DROP TABLE", f"      {schema}._dfr_canary;",
                                         "    DROP SCHEMA", f"      {schema};"]
    assert sql_lines("DROP TABLE dfr._dfr_canary") == ["    DROP TABLE dfr._dfr_canary;"]       # as it was
    longest = "    DROP TABLE " + "s" * 48 + "._dfr_canary;"
    assert len(longest) == 76 and sql_lines(longest.strip().removesuffix(";")) == [longest]


# --------------------------------------------------------------------------- budgets, ShellCheck


@functools.cache
def _largest() -> dict[str, tuple[int, str]]:
    """Each form's largest render with the longest names (test_setup_scripts' budgets): its size in
    UTF-8 bytes, as Session Manager counts it (V2-18), the script."""
    largest: dict[str, tuple[int, str]] = {}
    for engine in ("aurora-mysql", "aurora-postgresql"):
        for platform in ("aurora", "rds"):
            for variant in ("secret", "two-secrets", "iam"):
                cfg = _large(engine, platform, variant)
                for label in (SERVICE_CONFIG, LONG_PATH):
                    renders = {
                        "prepare": setup_cmd.render_cli(cfg, label, role=LONG_ROLE, instance_id=INSTANCE),
                        "clone": setup_cmd.render_clone(cfg, label, role=LONG_ROLE, instance_id=INSTANCE,
                                                        host_groups=["sg-0aaa1111bbbb2222c", "sg-0ddd3333eeee4444f"]),
                        "stream": setup_forms.render_stream(cfg, label, role=LONG_ROLE, instance_id=INSTANCE),
                        **{f"teardown-{canary}": setup_forms.render_teardown(
                            cfg, label, record=record(role=LONG_ROLE, kinesis_stream_arn=cfg.source.kinesis_stream_arn,
                                                      clone="ecommerce-production-fallback",
                                                      original="ecommerce-production", canary=canary))
                           for canary in (None, "unchecked", "failed")}}
                    for name, text in renders.items():
                        form = name.split("-")[0]
                        if len(text.encode()) > largest.get(form, (0, ""))[0]:
                            largest[form] = (len(text.encode()), text)
    return largest


def test_the_sections_and_colors_fit_the_budgets() -> None:
    """The plain cap on the plain text, and the wire budget on what crosses Session Manager, packed
    (test_setup_scripts measures the wire with values that do not compress)."""
    sizes = {name: size for name, (size, _) in _largest().items()}
    assert set(sizes) == {"prepare", "clone", "stream", "teardown"}
    assert all(size <= PLAIN_CAP for size in sizes.values()), sizes
    wire = {name: len(setup_cmd.packed(text)) for name, (_, text) in _largest().items()}
    assert all(size <= WIRE_BUDGET for size in wire.values()), wire


def test_shellcheck_finds_nothing_in_the_largest_scripts_and_the_tools(tmp_path: Path) -> None:
    shellcheck = _shellcheck()
    if shellcheck is None:
        pytest.skip("shellcheck is not installed")
    files = {name: text for name, (_, text) in _largest().items()}
    files["dfr-run"] = setup_cmd.run_script()
    files["dfr-fetch"] = setup_cmd.fetch_script(INSTANCE, REGION, LONG_PATH)
    for name, text in files.items():
        (tmp_path / name).write_text(text, encoding="utf-8")
    done = subprocess.run([shellcheck, "--shell=bash", *(str(tmp_path / name) for name in files)],
                          capture_output=True, text=True, timeout=300, check=False)
    assert done.returncode == 0, done.stdout + done.stderr
