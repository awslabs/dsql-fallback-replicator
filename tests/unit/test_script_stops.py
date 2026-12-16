# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""How an admin script stops, run as the operator runs it: ``./dfr-run NAME --local`` in a
terminal (a pseudo-terminal is its controlling terminal, as an interactive shell's foreground
job), with a stub aws. Ctrl-C during a wait (CRIT-02, STYLE rule 8): the script's verdict reaches
the screen and the log, after the ^C and not on the live line, with the command that runs it again,
and dfr-run ends with 130; the teardown's waiter is stopped too. A failure (STYLE rule 9): the
step's ✗, AWS's answer folded under it once, the next: line with the run line, which pastes into
bash and zsh, and the verdict with where it stopped, every line at most 76 columns."""

from __future__ import annotations

import os
import pty
import re
import select
import shutil
import signal
import subprocess
import time
from pathlib import Path
from typing import Optional, Sequence

import pytest

from dsql_fallback_replicator.cli import output, setup_cmd, setup_forms
from dsql_fallback_replicator.runnable import run_command

from .runnable_checks import printed_problems
from .setup_harness import DEFAULTS, INSTANCE, PREPARE, SERVICE_CONFIG, bash_or_skip, clone_config
from .test_setup_forms import ACCOUNT, record

EXPIRED = ("An error occurred (ExpiredTokenException) when calling the DescribeStreamSummary operation: The "
           "security token included in the request is expired")
# The Kinesis stream the preparation creates stays CREATING: its wait goes on until Ctrl-C.
CREATING = "*StreamDescriptionSummary.StreamStatus*) echo CREATING;;"


def _home(tmp_path: Path, name: str, script: str, arms: Sequence[str]) -> tuple[Path, dict[str, str]]:
    """~/dfr-setup with dfr-run and ``script`` saved as ``name`` (a copy fetched before: --local),
    and the environment of a shell whose aws answers ``arms`` (the stub keeps its calls)."""
    home = tmp_path / "home"
    directory = home / "dfr-setup"
    directory.mkdir(parents=True)
    (directory / "dfr-run").write_text(setup_cmd.run_script())
    (directory / "dfr-run").chmod(0o755)
    (directory / name).write_text(script)
    stub = tmp_path / "bin"
    stub.mkdir()
    body = "".join(f"  {arm}\n" for arm in arms)
    (stub / "aws").write_text(f'#!/bin/sh\necho "$*" >> {tmp_path}/calls\ncase "$*" in\n{body}esac\n')
    (stub / "aws").chmod(0o755)
    # TERM a color terminal's whatever the runner's: dfr-run and the scripts show no color and no
    # live line with TERM=dumb (the packed transport's extra 1), and a test asks for that itself.
    return directory, {**os.environ, "HOME": str(home), "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}",
                       "TERM": "xterm-256color"}


def _in_terminal(directory: Path, env: dict[str, str], words: Sequence[str], typed: bytes,
                 stop_at: Optional[str] = None) -> tuple[str, int]:
    """``./dfr-run WORDS`` with the pseudo-terminal as its controlling terminal (its foreground
    process group: what Ctrl-C reaches, as from an interactive shell), ``typed`` typed at once,
    Ctrl-C typed once the screen shows ``stop_at``: what the screen showed, without its colors (a
    terminal's marks are colored, R-C), and the exit status."""
    bash = bash_or_skip()
    pid, fd = pty.fork()
    if pid == 0:                                            # the child: never returns
        try:
            # As an interactive shell starts its foreground job: Ctrl-C's default. A runner that
            # starts pytest in the background (bash's &) leaves SIGINT ignored, which bash keeps
            # and its trap cannot take back.
            signal.signal(signal.SIGINT, signal.SIG_DFL)
            os.chdir(directory)
            os.execve(bash, [bash, "./dfr-run", *words], env)
        finally:
            os._exit(127)
    screen = b""
    sent = False
    seen = 0.0
    deadline = time.monotonic() + 60
    os.write(fd, typed)
    try:
        while time.monotonic() < deadline:
            if stop_at and not seen and stop_at in output.plain(screen.decode(errors="replace")):
                seen = time.monotonic()
            # A person's Ctrl-C comes once the line is read, not in the instant it is printed: bash
            # runs a trap after the builtin it gets the signal in, and read would wait first.
            if seen and not sent and time.monotonic() - seen > 0.5:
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
    shown = output.plain(screen.decode(errors="replace"))
    assert stop_at is None or sent, shown
    return shown.replace("\r\n", "\n"), os.waitstatus_to_exitcode(status)


def _after_the_stop(screen: str) -> list[str]:
    """The screen's lines after the ^C the terminal echoed."""
    assert screen.count("^C") == 1, screen
    return screen.split("^C", 1)[1].splitlines()[1:]


def flat(text: str) -> str:
    return " ".join(text.split())


def _prepare() -> str:
    return setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)


def test_ctrl_c_during_a_wait_ends_with_the_verdict_on_the_screen_and_in_the_log(tmp_path: Path) -> None:
    """CRIT-02: the wait's live line said Ctrl-C was safe; before, tee died with the script, and
    neither the screen nor prepare.log got a last line. Now the verdict follows the ^C on a line of
    its own, says it was stopped, where and how to go on, and dfr-run ends with 130."""
    directory, env = _home(tmp_path, "dfr-prepare.sh", _prepare(), [CREATING, *PREPARE, *DEFAULTS])
    screen, status = _in_terminal(directory, env, ["prepare", "--local"], b"yes\n",
                                  stop_at="◌ the Kinesis stream dfr-cdc: CREATING")
    assert status == 130, screen
    after = _after_the_stop(screen)
    verdict = ["next: run it again (it continues from there):",
               "    cd ~/dfr-setup && ./dfr-run prepare",
               "preparation not done: stopped (Ctrl-C) while the Kinesis stream dfr-cdc",
               "was CREATING"]                     # "was" glued to the state (V2-03)
    # The live line is taken away before the verdict (no line ends glued to it). What it leaves
    # (the clearing of the line alone, when the ^C came right after it) is dropped after the
    # clearing is taken off: before, such a line was kept, and the test failed now and then.
    cleaned = [re.sub(r"^.*\x1b\[K", "", line) for line in after]
    assert [line for line in cleaned if line.strip()] == verdict, screen
    log = (directory / "prepare.log").read_text()
    # In the log, without the live line and the ^C: the first line, next: and the verdict, one blank
    # line apart (R-B; the steps' blank line the only one before next:), and no escape (R-C: the
    # screen's marks are colored, the log's are not). No step was done: no line of the tools
    # either, the copy that runs it (re-test Q-29).
    assert log.splitlines()[-7:] == [f"in ap-northeast-2, for {SERVICE_CONFIG}", "", *verdict[:2], "",
                                     *verdict[2:]]
    assert "\r" not in log and "◌" not in log and "\x1b" not in log
    assert "see the error above" not in log and "fix the error" not in log
    assert printed_problems(log) == []
    calls = (tmp_path / "calls").read_text()
    assert "kinesis create-stream" in calls and "dsql create-stream" not in calls        # it stopped there


def test_ctrl_c_before_the_script_runs_says_nothing_ran(tmp_path: Path) -> None:
    """At dfr-run's question: the run did not start, and it says so (STYLE rule 8)."""
    directory, env = _home(tmp_path, "dfr-prepare.sh", _prepare(), [*PREPARE, *DEFAULTS])
    screen, status = _in_terminal(directory, env, ["prepare", "--local"], b"", stop_at="Type yes to run")
    assert status == 130, screen
    assert [line for line in _after_the_stop(screen) if line.strip()] == ["stopped (Ctrl-C): nothing ran"]
    assert not (tmp_path / "calls").exists() and not (directory / "prepare.log").exists()


def test_ctrl_c_during_a_teardown_wait_stops_the_waiter_too(tmp_path: Path) -> None:
    """F8: in a terminal the teardown's wait runs the AWS CLI in the background, with a live line;
    a background job ignores Ctrl-C, so the trap stops it. The delete AWS was asked for goes on
    (it is AWS's); nothing after it is asked, and the verdict says where it stopped, that AWS goes
    on deleting it, and to run it again once it is gone (the review of K5)."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    waiter = f'*"dsql wait stream-not-exists"*) echo $$ > {tmp_path}/waiter; exec sleep 30;;'
    directory, env = _home(tmp_path, "dfr-teardown.sh", script, [waiter, *ACCOUNT, *DEFAULTS])
    screen, status = _in_terminal(directory, env, ["teardown", "--local"], b"teardown\n",
                                  stop_at="◌ the CDC stream ")
    assert status == 130, screen
    cleaned = [re.sub(r"^.*\x1b\[K", "", line) for line in _after_the_stop(screen)]
    lines = [line for line in cleaned if line.strip()]
    # Its first step: the verdict names where it stopped, and no more (V2-12).
    assert flat(" ".join(lines)).endswith(
        "next: once AWS has deleted it, run it again (it skips what is gone): cd ~/dfr-setup && ./dfr-run teardown "
        "teardown not done: stopped (Ctrl-C) at the CDC stream wxyz2345abcd6789efgh0ijklm, which AWS goes on "
        "deleting"), screen
    assert all(len(line) <= 76 for line in lines) and printed_problems("\n".join(lines)) == [], screen
    pid = int((tmp_path / "waiter").read_text())
    for _ in range(50):                                   # the trap's kill; the waiter's parent reaps it
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.1)
    else:
        os.kill(pid, signal.SIGKILL)
        pytest.fail("the waiter outlived the teardown's Ctrl-C")
    calls = (tmp_path / "calls").read_text()
    assert "dsql delete-stream" in calls and "kinesis delete-stream" not in calls
    log = (directory / "teardown.log").read_text()
    assert "\r" not in log and "◌" not in log and "\x1b" not in log and printed_problems(log) == []


@pytest.mark.parametrize("shell_name", ["bash", "zsh"])
def test_a_failure_ends_with_the_step_the_answer_once_and_a_run_line_that_pastes(tmp_path: Path,
                                                                                   shell_name: str) -> None:
    """STYLE rule 9 for a step AWS did not answer (expired credentials): the ✗ step, AWS's answer
    under it once (folded to 76 columns), next: renew, the run line, the verdict with where it
    stopped; the run line pastes into bash and zsh as it is printed."""
    shell = shutil.which(shell_name)
    if shell is None:
        pytest.skip(f"{shell_name} is not installed")
    expired = f'*describe-stream-summary*) echo "{EXPIRED}" >&2; exit 254;;'
    directory, env = _home(tmp_path, "dfr-prepare.sh", _prepare(), [expired, *PREPARE, *DEFAULTS])
    done = subprocess.run([shell, "-c", run_command("prepare", yes=True, local=True).text], capture_output=True,
                          text=True, timeout=60, stdin=subprocess.DEVNULL, env=env, cwd=tmp_path)
    assert done.returncode == 1, done.stdout + done.stderr
    log = (directory / "prepare.log").read_text()
    # The ✗ step under the steps; next: and the verdict, each a section of its own (R-B).
    # The note in parentheses goes down whole (V2-03); the verdict names where it stopped (V2-12).
    assert log.splitlines()[-10:] == [
        "  ✗ could not ask AWS about dfr-cdc (this step changed nothing):",
        "    An error occurred (ExpiredTokenException) when calling the",
        "    DescribeStreamSummary operation: The security token included in the",
        "    request is expired",
        "",
        "next: renew this shell's AWS credentials, then run it again",
        "(it continues from there):",
        "    cd ~/dfr-setup && ./dfr-run prepare",
        "",
        "preparation not done: stopped at the Kinesis stream"]
    assert log.count("ExpiredTokenException") == 1 and printed_problems(log) == []
    again = log.splitlines()[-3].strip()
    assert again == run_command("prepare").text
    parsed = subprocess.run([shell, "-n", "-c", again], capture_output=True, text=True, timeout=30)
    assert parsed.returncode == 0, parsed.stderr


def test_a_plain_call_that_fails_prints_aws_s_answer_folded(tmp_path: Path) -> None:
    """A call that is not a check (here Session Manager's, the clone's first): the aws function
    prints AWS's answer folded to 76 columns, once; the verdict still says to renew."""
    expired = f'*) echo "{EXPIRED.replace("DescribeStreamSummary", "DescribeInstanceInformation")}" >&2; exit 254;;'
    script = setup_cmd.render_clone(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                    host_groups=["sg-0aaa1111bbbb2222c"])
    directory, env = _home(tmp_path, "dfr-clone.sh", script, [expired])
    done = subprocess.run([bash_or_skip(), "-c", run_command("clone", yes=True, local=True).text],
                          capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL, env=env, cwd=tmp_path)
    assert done.returncode == 254, done.stdout + done.stderr
    log = (directory / "clone.log").read_text()
    # The first call: the verdict says nothing was created.
    assert log.splitlines()[-9:] == [
        "An error occurred (ExpiredTokenException) when calling the",
        "DescribeInstanceInformation operation: The security token included in the",
        "request is expired",
        "",
        "next: renew this shell's AWS credentials, then run it again",
        "(it continues from there):",
        "    cd ~/dfr-setup && ./dfr-run clone",
        "",
        "clone not ready: stopped before anything was created"]
    assert printed_problems(log) == []
