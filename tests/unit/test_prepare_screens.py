# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The preparation's screens in the admin shell (the 2026-12-18 redesign, G04): ``./dfr-run
prepare`` checks the shell's AWS account, previews what it creates and asks for yes itself
(``setup_cmd._preview_lines``); its steps go to ``~/dfr-setup/prepare.log`` and the screen gets
one live line, then line 1 and one next:. Each screen is run in a pseudo-terminal, as a person's
shell runs it, and compared line by line; the log is checked to hold the whole run."""

from __future__ import annotations

import os
import pty
import re
import select
import signal
import subprocess
import time
from pathlib import Path
from typing import Optional, Sequence

import pytest

from dsql_fallback_replicator.cli import setup_cmd
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.runnable import admin_shell_setup

from .setup_harness import DEFAULTS, INSTANCE, PREPARE, SERVICE_CONFIG, bash_or_skip, clone_config, denied

BOOT = "cd ~/dfr-setup && DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local"
LOCAL = "cd ~/dfr-setup && ./dfr-run prepare --local"
ROWS = ["  Kinesis stream   dfr-cdc",
        "  CDC role         dfr-dsql-cdc-c3611d53",
        "  CDC stream       from DSQL cluster exampleclusterid0123456789",
        "  host policy      dsql-fallback-replicator-c3611d53 on dfr-host",
        "  parameter group  dfr-c3611d53"]
PREVIEW = ["would create in ap-northeast-2, account 111122223333 (billed from now on):", *ROWS, ""]
QUESTION = "Type yes to create them (Enter cancels): "
CLONE_NEXT = ["next: [admin shell] once the migration's replication has stopped:",
              "    cd ~/dfr-setup && ./dfr-run clone"]
CREATING = '*"--query status"*) echo CREATING;;'
EXPIRED = ('"kinesis describe-stream-summary --stream-name dfr-cdc --region ap-northeast-2") echo "An error'
           ' occurred (ExpiredTokenException) when calling the DescribeStreamSummary operation: The security'
           ' token included in the request is expired" >&2; exit 254;;')


def _home(tmp_path: Path, arms: Sequence[str] = (), cfg: Optional[ReplicatorConfig] = None,
          config: str = SERVICE_CONFIG) -> Path:
    """~/dfr-setup with the preparation as the bootstrap block saves it (its waits without the
    pauses), and a stub aws answering ``arms`` first, then the preparation's account."""
    home = tmp_path / "home"
    (home / "dfr-setup").mkdir(parents=True)
    script = setup_cmd.render_cli(cfg or clone_config(), config, role="dfr-host", instance_id=INSTANCE,
                                  tools_line=False)
    (home / "dfr-setup" / "dfr-prepare.sh").write_text(re.sub(r"sleep \d+", "sleep 0", script))
    stub = tmp_path / "bin"
    stub.mkdir()
    body = "".join(f"  {arm}\n" for arm in (*arms, *PREPARE, *DEFAULTS))
    (stub / "aws").write_text(f'#!/bin/sh\necho "$*" >> {tmp_path}/calls\ncase "$*" in\n{body}esac\n')
    (stub / "aws").chmod(0o755)
    return home


def _env(tmp_path: Path, home: Path) -> dict[str, str]:
    env = {**os.environ, "HOME": str(home), "PATH": f"{tmp_path}/bin{os.pathsep}{os.environ['PATH']}",
           "TERM": "xterm-256color"}
    env.pop("NO_COLOR", None)
    env.pop("VERBOSE", None)
    return env


def _screen(raw: str) -> list[str]:
    """What a terminal shows of ``raw``: \\r, \\n, \\e[K (erase), \\e[A (up); colors dropped."""
    rows: list[list[str]] = [[]]
    row = col = 0
    index = 0
    while index < len(raw):
        found = re.match(r"\x1b\[([0-9;]*)([A-Za-z])", raw[index:])
        if found:
            if found.group(2) == "K":
                del rows[row][col:]
            elif found.group(2) == "A":
                row = max(0, row - 1)
            index += found.end()
            continue
        char = raw[index]
        if char == "\r":
            col = 0
        elif char == "\n":
            row, col = row + 1, 0
            if row == len(rows):
                rows.append([])
        else:
            line = rows[row]
            line.extend(" " * (col - len(line)))
            line[col:col + 1] = [char]
            col += 1
        index += 1
    return ["".join(line).rstrip() for line in rows]


def _typed(tmp_path: Path, home: Path, line: str, steps: Sequence[tuple[str, bytes]] = ()) -> tuple[list[str], int, str]:
    """``line`` run by bash in a pseudo-terminal (stdin, stdout, stderr and the controlling
    terminal, as a person's shell), each of ``steps`` typed once the screen shows its text: the
    screen as shown, the exit status and the raw output."""
    bash = bash_or_skip()
    pid, fd = pty.fork()
    if pid == 0:                                            # the child: never returns
        try:
            signal.signal(signal.SIGINT, signal.SIG_DFL)
            os.chdir(tmp_path)
            os.execve(bash, [bash, "-c", line], _env(tmp_path, home))
        finally:
            os._exit(127)
    raw = b""
    pending = list(steps)
    mark = 0
    deadline = time.monotonic() + 60
    try:
        while time.monotonic() < deadline:
            if select.select([fd], [], [], 0.1)[0]:
                try:
                    chunk = os.read(fd, 4096)
                except OSError:
                    break
                if not chunk:
                    break
                raw += chunk
            text = re.sub(r"\x1b\[[0-9;]*m", "", raw.decode(errors="replace"))
            if pending and pending[0][0] in text[mark:]:
                seen, typed = pending.pop(0)
                mark = text.index(seen, mark) + len(seen)
                time.sleep(0.3)
                os.write(fd, typed)
        else:
            os.kill(pid, signal.SIGKILL)
    finally:
        _, status = os.waitpid(pid, 0)
        os.close(fd)
    assert not pending, raw.decode(errors="replace")
    text = raw.decode(errors="replace")
    return _screen(text), os.waitstatus_to_exitcode(status), text


def _ends(screen: list[str], lines: list[str]) -> bool:
    """Whether the screen's last lines are ``lines`` (the screen ends with an empty row)."""
    assert screen[-len(lines):] == lines, "\n".join(screen)
    return True


def _calls(tmp_path: Path) -> list[str]:
    path = tmp_path / "calls"
    return path.read_text().splitlines() if path.exists() else []


def _made(tmp_path: Path) -> list[str]:
    return [call for call in _calls(tmp_path) if " create-" in f" {call}" or call.startswith("iam put-")]


def _log(home: Path) -> list[str]:
    return (home / "dfr-setup" / "prepare.log").read_text().splitlines()


def _ended(line: str, code: int) -> bool:
    """dfr-run's last log line for a script that asks itself (G05-clone-ready): when it ended, in
    the stamp's form, and its exit status."""
    return re.fullmatch(rf"# ended \d{{4}}-\d\d-\d\d \d\d:\d\d UTC, exit {code}", line) is not None


def test_the_bootstrap_previews_asks_and_ends_with_one_line_and_one_next(tmp_path: Path) -> None:
    """G04-prepare-preview-bootstrap and G04-prepare-done: the preview (nothing of the tools on the
    screen), the question, one live line while it runs, then line 1 and next:. The log holds the
    whole run in order: the tools' line, the stamp, the values, the account checked, the full
    preview, the answer, the title and every step, then the screen's lines; no escape."""
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, BOOT, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    assert _ends(screen, [*PREVIEW, QUESTION + "yes", "done: 5 AWS resources are created", "", *CLONE_NEXT, ""])
    # One live line that counts the preview's rows (decision A of the 2026-12-20 retest), its
    # ticking time cyan (decision C): the count and the rest plain.
    assert "\x1b[2m◌\x1b[m creating the Kinesis stream (0 of 5 done), \x1b[36m0s\x1b[m · safe to Ctrl-C" in raw
    assert re.search(r"◌\x1b\[m creating the parameter group \(4 of 5 done\), \x1b\[36m\d+s\x1b\[m", raw), raw
    assert "\x1b[32mdone:\x1b[m 5 AWS resources are created" in raw
    assert all(len(line) <= 76 for line in screen)
    log = _log(home)
    assert re.fullmatch(r"dfr-fetch and dfr-run written in ~/dfr-setup \(\d\d:\d\d UTC\)", log[0]), log
    assert re.fullmatch(r"# \./dfr-run prepare, \d{4}-\d\d-\d\d \d\d:\d\d UTC", log[1]), log
    assert log[2].startswith("dfr-run: dfr-prepare.sh, the copy fetched at ")
    at = log.index("this shell's AWS account: 111122223333 (checked)")
    assert log[at - 5:at] == ["the values it runs with (NAME=value in front of ./dfr-run changes one):",
                              "  REGION=ap-northeast-2", "  DSQL_CLUSTER=exampleclusterid0123456789",
                              "  REPLICATOR_ROLE=dfr-host", "  SOURCE_CLUSTER=app"]
    assert log[at + 1:at + 10] == ["", *PREVIEW, QUESTION + "yes"]
    assert log[at + 11].startswith("dfr-prepare.sh: AWS preparation of DSQL cluster")
    assert sum(line.startswith("  ✓ ") for line in log) == 5
    assert log[-5:-1] == ["done: 5 AWS resources are created", "", *CLONE_NEXT] and _ended(log[-1], 0), log
    assert not any("\x1b" in line or "◌" in line for line in log)
    assert "# ended" not in raw


def test_typed_input_before_the_question_is_drained(tmp_path: Path) -> None:
    """A yes typed while the preview is fetched or drawn is not an answer (conventions §5): the
    question waits for one typed after it, and an empty line cancels."""
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, BOOT, [("would create in", b"yes\n"), (QUESTION, b"\n")])
    assert status == 0, raw
    assert _ends(screen, [QUESTION.rstrip(), "cancelled: nothing changed (got an empty line, not yes)", "",
                           "next: [admin shell] to go ahead after all, run it again:",
                           "    cd ~/dfr-setup && ./dfr-run prepare", ""])
    assert _made(tmp_path) == []


@pytest.mark.parametrize("typed, got", [(b"\n", "an empty line"), (b"\x04", "an empty line"),
                                        (b"no\n", '"no"'), (b"y" * 21 + b"\n", "another answer")])
def test_anything_but_yes_cancels_and_changes_nothing(tmp_path: Path, typed: bytes, got: str) -> None:
    """G04-prepare-declined: exit 0, the answer named (conventions §5), the run line without
    --local; nothing created."""
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, BOOT, [(QUESTION, typed)])
    assert status == 0, raw
    assert _ends(screen, [f"cancelled: nothing changed (got {got}, not yes)", "",
                           "next: [admin shell] to go ahead after all, run it again:",
                           "    cd ~/dfr-setup && ./dfr-run prepare", ""])
    assert _made(tmp_path) == []
    assert f"cancelled: nothing changed (got {got}, not yes)" in _log(home) and _ended(_log(home)[-1], 0)


def test_ctrl_c_at_the_question_cancels(tmp_path: Path) -> None:
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, BOOT, [(QUESTION, b"\x03")])
    assert status == 130, raw
    assert _ends(screen, [QUESTION + "^C", "cancelled (Ctrl-C): nothing changed", "",
                           "next: [admin shell] to go ahead after all, run it again:",
                           "    cd ~/dfr-setup && ./dfr-run prepare", ""])
    assert _made(tmp_path) == []
    assert _ended(_log(home)[-1], 130), _log(home)
    # The log has the question too, as for any other answer (G04-prepare-declined's verbose_text),
    # and the cancel right under it; the terminal's ^C is the screen's only.
    log = _log(home)
    assert log[log.index(QUESTION.rstrip()) + 1] == "cancelled (Ctrl-C): nothing changed", log
    assert not any("^C" in line for line in log), log


def test_without_a_terminal_it_is_a_dry_run_that_keeps_local(tmp_path: Path) -> None:
    """G04-prepare-dry-run: exit 2, the rows without the header, the run line with --yes (and
    --local, as it was given); nothing created."""
    home = _home(tmp_path)
    done = subprocess.run([bash_or_skip(), "-c", BOOT], cwd=tmp_path, capture_output=True, text=True, timeout=60,
                          stdin=subprocess.DEVNULL, env=_env(tmp_path, home))
    assert done.returncode == 2, done.stdout + done.stderr
    assert done.stdout.splitlines() == ["dry run: nothing changed (no terminal to ask in)", *ROWS, "",
                                        "next: [admin shell] create them in ap-northeast-2, account 111122223333:",
                                        "    cd ~/dfr-setup && ./dfr-run prepare --yes --local"]
    assert _made(tmp_path) == []


@pytest.mark.parametrize("answer, screen", [
    ("printf '444455556666\\tarn:aws:iam::444455556666:user/x\\n'",
     ["refused: this shell's AWS credentials are for account 444455556666", "",
      "next: [admin shell] sign in to account 111122223333, then run it again:"]),
    ("echo 'An error occurred (ExpiredToken) when calling the GetCallerIdentity operation: The security token"
     " included in the request is expired' >&2; exit 254",
     ["refused: this shell's AWS credentials expired", "",
      "next: [admin shell] renew this shell's AWS credentials, then run it again:"]),
    ("echo 'Could not connect to the endpoint URL: \"https://sts.ap-northeast-2.amazonaws.com/\"' >&2; exit 255",
     ["cannot tell: AWS does not answer this shell (could not connect)", "",
      "next: [admin shell] once this shell reaches AWS, run it again:"]),
    # Any other refusal of AWS's (AccessDenied, an opt-in Region's RegionDisabledException, a wrong
    # secret key's SignatureDoesNotMatch): a check before the preview that cannot tell, not a
    # stopped run with done and to do rows (G04-prepare-refused-account).
    ("echo 'An error occurred (AccessDenied) when calling the GetCallerIdentity operation: no' >&2; exit 254",
     ["cannot tell: AWS refused the account check (AccessDenied)", "",
      "next: [admin shell] fix what the log shows, then run it again:"]),
])
def test_the_account_is_checked_before_the_preview(tmp_path: Path, answer: str, screen: list[str]) -> None:
    """G04-prepare-refused-account: another account, expired credentials or no answer refuse (or
    cannot tell) before the preview and the question; nothing else is asked of AWS."""
    home = _home(tmp_path, [f'"sts get-caller-identity"*) {answer};;'])
    shown, status, raw = _typed(tmp_path, home, BOOT)
    assert status == 1, raw
    details = ["", "details: ~/dfr-setup/prepare.log"] if screen[0].startswith("cannot tell") else []
    assert _ends(shown, [*screen, "    cd ~/dfr-setup && ./dfr-run prepare", *details, ""])
    assert "would create" not in raw and "Type yes" not in raw
    assert "  done   " not in raw and "  to do  " not in raw and "stopped" not in raw
    assert _calls(tmp_path) == ["sts get-caller-identity --region ap-northeast-2 --query [Account,Arn] --output text"]


def test_a_failed_step_names_where_and_why_and_what_is_left(tmp_path: Path) -> None:
    """G04-prepare-failed: line 1 names the step and the cause in the person's words, the rows
    what is in place and left; AWS's answer is in the log only."""
    home = _home(tmp_path, [EXPIRED])
    screen, status, raw = _typed(tmp_path, home, BOOT, [(QUESTION, b"yes\n")])
    assert status == 1, raw
    assert _ends(screen, [QUESTION + "yes", "stopped at the Kinesis stream: this shell's AWS credentials expired",
                            "  done   nothing yet",
                            "  to do  Kinesis stream, CDC role, CDC stream, host policy, parameter group", "",
                            "next: [admin shell] renew this shell's AWS credentials, then run it again:",
                            "    cd ~/dfr-setup && ./dfr-run prepare", "", "details: ~/dfr-setup/prepare.log", ""])
    assert "ExpiredTokenException" not in "\n".join(screen)
    assert any("ExpiredTokenException" in line for line in _log(home)) and _ended(_log(home)[-1], 1)


def test_a_stop_is_resumed_and_a_complete_run_is_run_again(tmp_path: Path) -> None:
    """G04-prepare-stopped-ctrl-c, -preview-resume and -rerun-done: a Ctrl-C while AWS creates the
    CDC stream says what is in place and that AWS goes on; the run again previews what is left,
    from this admin shell's log; after a complete run the preview is the create-or-update one."""
    home = _home(tmp_path, [f"*\"--query status\"*) if [ -e {tmp_path}/ready ]; then echo ACTIVE; else echo CREATING; fi;;"])
    screen, status, raw = _typed(tmp_path, home, BOOT, [(QUESTION, b"yes\n"), ("creating the CDC stream", b"\x03")])
    assert status == 130, raw
    assert "◌\x1b[m creating the CDC stream (2 of 5 done), \x1b[36m" in raw, raw
    assert _ends(screen, ["stopped (Ctrl-C) at the CDC stream",
                           "  done   Kinesis stream, CDC role; AWS goes on creating the CDC stream",
                           "  to do  host policy, parameter group", "",
                           "next: [admin shell] to go on from there, run it again:",
                           "    cd ~/dfr-setup && ./dfr-run prepare", "", "details: ~/dfr-setup/prepare.log", ""])
    assert any(re.fullmatch(r"  · the CDC stream cdc-new was CREATING \(\d+s\)", line) for line in _log(home))
    (tmp_path / "ready").touch()
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    # The kind AWS went on creating after the stop counts as done, as the teardown's resume counts
    # it (G04-prepare-preview-resume): the rows left are the host policy and the parameter group.
    started = re.search(r"would finish the preparation started (\d\d:\d\d UTC) \(3 of 5 done\):", raw)
    assert started, raw
    assert f"would finish the preparation started {started.group(1)} (3 of 5 done):" in screen
    rest = screen[screen.index(started.group(0)):]
    assert ROWS[0] not in rest and ROWS[2] not in rest and ROWS[3] in rest and ROWS[4] in rest
    # The resumed run counts the whole job (decision A of the 2026-12-20 retest): its live line
    # starts at the 3 done then, the steps it finds there again counted once, and line 1 counts 5.
    assert "◌\x1b[m creating the Kinesis stream (3 of 5 done), " in raw, raw
    assert "◌\x1b[m writing the host policy (3 of 5 done), " in raw, raw
    assert "◌\x1b[m creating the parameter group (4 of 5 done), " in raw, raw
    assert "(5 of 5 done)" not in raw and "(6 of 5 done)" not in raw, raw
    assert "done: 5 AWS resources are created" in screen
    screen, status, raw = _typed(tmp_path, home, LOCAL, [("(Enter cancels): ", b"yes\n")])
    assert status == 0, raw
    assert "would create or update in ap-northeast-2, account 111122223333 (billed):" in screen
    assert "Type yes to create or update them (Enter cancels): yes" in screen
    # A teardown since: the first run's form again.
    (home / "dfr-setup" / "teardown.log").write_text("# ./dfr-run teardown, 2999-01-01 00:00 UTC\n")
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"\n")])
    assert status == 0 and PREVIEW[0] in screen, raw


def test_a_run_again_that_finds_everything_ends_up_to_date(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G04-prepare-rerun-done: a run again after a complete one that finds everything in place (the
    stream with its 10 MiB records, the CDC stream into it) creates nothing and ends ``up to
    date``, with the clone's next:; once the clone is made, a run again (an SNS topic or a
    namespace changed) sends to bare dfr on the host, never to a second clone."""
    from dsql_fallback_replicator import host_state

    from .setup_harness import KINESIS

    arms = ["*MaxRecordSizeInKiB*) printf '10240\\t168\\tKMS\\n';;",
            f"*\"dsql get-stream\"*targetDefinition*) printf '{KINESIS}\\tACTIVE\\t"
            "arn:aws:iam::111122223333:role/dfr-dsql-cdc-c3611d53\\tNone\\n';;"]
    home = _home(tmp_path, arms)
    screen, status, raw = _typed(tmp_path, home, BOOT, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    screen, status, raw = _typed(tmp_path, home, LOCAL, [("(Enter cancels): ", b"yes\n")])
    assert status == 0, raw
    assert _ends(screen, ["would create or update in ap-northeast-2, account 111122223333 (billed):", *ROWS, "",
                          "Type yes to create or update them (Enter cancels): yes",
                          "done: 5 AWS resources are up to date", "", *CLONE_NEXT, ""])
    # The clone made: the script is rendered in _home, so the host's state is set before it.
    monkeypatch.setattr(host_state, "_clone_made", lambda cfg, path: (True, path))
    made = tmp_path / "made"
    made.mkdir()
    home = _home(made, arms)
    screen, status, raw = _typed(made, home, BOOT, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    assert _ends(screen, ["done: 5 AWS resources are created", "", "next: [host] see what to do next:", "    dfr", ""])


# An earlier preparation's host policy on the role (setup_names.LEGACY's), which it keeps.
EARLIER = '"iam get-role-policy --role-name dfr-host --policy-name dsql-fallback-replicator") echo {};;'
STEP_LABELS = ["creating the Kinesis stream", "creating the CDC role", "creating the CDC stream",
               "writing the host policy", "creating the parameter group"]


def _events(raw: str) -> list[tuple[str, str]]:
    """What a terminal got, in order: ``("◌", label)`` for each live-line frame (its words, without
    its count and time), ``("✓", line)`` for each step's ✓ line."""
    events: list[tuple[str, str]] = []
    for part in re.sub(r"\x1b\[[0-9;]*m", "", raw).split("\r\x1b[K"):
        frame = re.match(r"  ◌ (.+?)(?: \(\d+ of \d+ done\))?, \d", part)
        if frame:
            events.append(("◌", frame.group(1)))
        events += [("✓", line) for line in part.splitlines() if line.startswith("  ✓ ")]
    return events


def _frames(raw: str) -> list[tuple[str, int]]:
    """Each live-line frame's words and count, in order, a frame drawn again once."""
    shown = re.findall(r"  ◌ (.+?) \((\d+) of \d+ done\), ", re.sub(r"\x1b\[[0-9;]*m", "", raw))
    return [(what, int(done)) for at, (what, done) in enumerate(shown) if not at or shown[at - 1] != (what, done)]


def test_no_live_line_shows_a_step_once_its_check_mark_is_printed(tmp_path: Path) -> None:
    """The retest guide check of 2026-12-21: the earlier preparation's policy was asked about after
    the host policy's ✓, so the live line said ``writing the host policy (4 of 5 done)`` for one
    CLI call. Run by hand, the steps and the live line are on one terminal in order: once a step's
    ✓ is printed, its words never show on the live line again, and the earlier policy's row
    still follows the ✓. Under dfr-run, each step's words show with the count they began with."""
    home = _home(tmp_path / "hand", [EARLIER])
    _, status, raw = _typed(tmp_path / "hand", home, "cd ~/dfr-setup && bash dfr-prepare.sh")
    assert status == 0, raw
    events, finished, label = _events(raw), [], None
    for kind, text in events:
        if kind == "◌":
            assert text not in finished, (text, events)
            label = text
        else:
            finished.append(label)
    assert finished == STEP_LABELS, events
    flat = re.sub(r"\r?\n +", " ", re.sub(r"\x1b\[[0-9;]*m", "", raw))
    written = flat.index("✓ the host's base policy dsql-fallback-replicator-c3611d53 on the role dfr-host: written")
    assert flat.index("· dsql-fallback-replicator, the policy of an earlier preparation, stays on the role") > written
    home = _home(tmp_path / "run", [EARLIER])
    _, status, raw = _typed(tmp_path / "run", home, BOOT, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    assert _frames(raw) == list(zip(STEP_LABELS, range(5))), _frames(raw)


@pytest.mark.parametrize("answer, cause, then", [
    ('echo "An error occurred (AccessDenied) when calling the GetRolePolicy operation: not authorized" >&2; exit 254',
     "AWS refused a call (AccessDenied)", "fix what the log shows, then run it again"),
    (denied("iam:GetRolePolicy", "AccessDenied"), "iam:GetRolePolicy denied",
     "once this shell's credentials allow it, run it again"),
])
def test_a_refused_question_about_the_earlier_policy_stops_before_the_host_policy_is_written(
        tmp_path: Path, answer: str, cause: str, then: str) -> None:
    """The review of the retest guide check of 2026-12-21: the earlier preparation's policy is
    asked about before the host policy is written, so a refused question changed nothing, as its ✗
    says: no put-role-policy for the host's role, and the host policy is still to do. When AWS's
    answer names the action it denied, line 1 names it, and next: says to run it again once the
    shell's credentials allow it (the retest of 2026-12-23); else AWS's code and the log."""
    home = _home(tmp_path, [EARLIER.replace("echo {}", answer)])
    screen, status, raw = _typed(tmp_path, home, BOOT, [(QUESTION, b"yes\n")])
    assert status == 1, raw
    assert _ends(screen, [QUESTION + "yes", f"stopped at the host policy: {cause}",
                          "  done   Kinesis stream, CDC role, CDC stream", "  to do  host policy, parameter group", "",
                          f"next: [admin shell] {then}:",
                          "    cd ~/dfr-setup && ./dfr-run prepare", "", "details: ~/dfr-setup/prepare.log", ""])
    assert not any(call.startswith("iam put-role-policy --role-name dfr-host ") for call in _calls(tmp_path))
    assert "  ✗ could not ask AWS about dfr-host (this step changed nothing):" in _log(home)


@pytest.mark.parametrize("verbose", [False, True])
def test_the_log_of_a_script_that_asks_itself_ends_with_when_and_how(tmp_path: Path, verbose: bool) -> None:
    """G05-clone-ready's last log line, for every script that asks itself (``ASKS_MARK``: the
    preparation, the clone, the AWS teardown), so that prepare.log, clone.log and teardown.log end
    the same way: ``# ended <date> <HH:MM> UTC, exit N``, after the script's own last line, in the
    log only, never on the screen (VERBOSE=yes shows every other line there too). A script that
    does not ask itself (the stream's) gets no such line: its log is as tools 5 kept it."""
    home = _home(tmp_path)
    env = {**_env(tmp_path, home), **({"VERBOSE": "yes"} if verbose else {})}
    done = subprocess.run([bash_or_skip(), "-c", BOOT], cwd=tmp_path, capture_output=True, text=True, timeout=60,
                          stdin=subprocess.DEVNULL, env=env)
    assert done.returncode == 2, done.stdout + done.stderr
    assert "# ended" not in done.stdout + done.stderr
    log = _log(home)
    assert _ended(log[-1], 2) and log[-2] == "    cd ~/dfr-setup && ./dfr-run prepare --yes --local", log
    assert sum(line.startswith("# ended ") for line in log) == 1
    # Run again: the next run's stamp after a blank line, and its own end.
    subprocess.run([bash_or_skip(), "-c", LOCAL], cwd=tmp_path, capture_output=True, text=True, timeout=60,
                   stdin=subprocess.DEVNULL, env=env)
    log = _log(home)
    ends = [number for number, line in enumerate(log) if line.startswith("# ended ")]
    assert len(ends) == 2 and _ended(log[-1], 2) and log[ends[0] + 1:ends[0] + 3][0] == "", log
    assert re.fullmatch(r"# \./dfr-run prepare, \d{4}-\d\d-\d\d \d\d:\d\d UTC", log[ends[0] + 2]), log
    directory = home / "dfr-setup"
    (directory / "dfr-stream.sh").write_text('main() {\n  echo "the stream\'s own line"\n}\nmain\n# dfr-end\n')
    ran = subprocess.run([bash_or_skip(), "-c", "cd ~/dfr-setup && ./dfr-run stream --yes --local"], cwd=tmp_path,
                         capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL, env=env)
    assert ran.returncode == 0, ran.stdout + ran.stderr
    stream = (directory / "stream.log").read_text().splitlines()
    assert stream[-1] == "the stream's own line" and not any(line.startswith("# ended") for line in stream), stream


def test_the_tools_line_is_said_only_by_a_tools_only_block() -> None:
    """The bootstrap block's tools step writes its line into prepare.log only (its ./dfr-run
    prepare --local follows at once, G04); the tools-only blocks keep it on the screen (G12-14)."""
    quiet = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                 tools_line=False)
    said = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
    tools = [line for line in said.splitlines() if line.startswith("[[ ${DFR_TOOLS_ONLY-} != yes ]]")]
    assert len(tools) == 1 and 'W="dfr-fetch and dfr-run written in ~/dfr-setup"' in tools[0]
    assert 'say "" "" "$W"' in tools[0] and "RUN_NAME=${DFR_NAME:-prepare};" in said
    assert 'L=$TOOLS_DIR/$RUN_NAME.log; { [[ ! -s $L ]] || echo; echo "$W ($(date -u +%H:%M) UTC)"; } >>"$L"' in tools[0]
    assert 'say "" "" "$W"' not in quiet and '>>"$L"; return 0; }' in quiet
    assert admin_shell_setup(INSTANCE, "ap-northeast-2")[-2].strip().endswith("./dfr-run prepare --local")


def test_the_preview_rows_and_next_follow_the_configuration() -> None:
    """A PostgreSQL target has no parameter group (4 rows, 4 kinds); a database that exists now
    gets its access next; a rehearsal its own clone."""
    postgres = setup_cmd.render_cli(clone_config("aurora-postgresql"), SERVICE_CONFIG, role="dfr-host",
                                    instance_id=INSTANCE)
    assert 'STEP_KINDS="Kinesis stream|CDC role|CDC stream|host policy"' in postgres
    assert '"parameter group|' not in postgres
    mysql = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
    assert 'STEP_KINDS="Kinesis stream|CDC role|CDC stream|host policy|parameter group"' in mysql
    assert "once the migration's replication has stopped:" in mysql and "./dfr-run clone)" in mysql
    rehearsal = setup_cmd.render_cli(clone_config(), "/etc/dsql-fallback-replicator/rehearsal.yaml",
                                     role="dfr-host", instance_id=INSTANCE)
    assert "create the rehearsal clone:" in rehearsal and "./dfr-run clone-rehearsal)" in rehearsal
    assert "preparation done" not in mysql and "(getting started, Create the clone)" not in mysql
