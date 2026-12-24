# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The clone's screens in the admin shell (the 2026-12-18 redesign, G05): ``./dfr-run clone``
checks the shell's AWS account and reads what is there under one live line, previews what it
creates with the cut over's two ``!`` rows (canonical 6) and asks for yes itself, in words that
hold the precondition (``setup_cmd._clone_preview_lines``); after the yes it pins cutover_at,
says so on one ``!`` line, and the screen gets one live line, then line 1 and one next: with
the deadline to start replication (``setup_cmd._clone_end_lines``). Its steps go to
``~/dfr-setup/clone.log``. Each screen is run in a pseudo-terminal, as a person's shell runs it,
and compared line by line."""

from __future__ import annotations

import json
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Sequence

import pytest

from dsql_fallback_replicator.cli import setup_cmd
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.source.retention import CLOCK_MARGIN, Retention, stream_floor
from dsql_fallback_replicator.target.secret_probe import ADMIN, KEY_OWNER, LIMIT

from .setup_harness import (CLONE_SECRET, CREATED, DEDICATED_SECRET, DEFAULTS, INSTANCE, SERVICE_CONFIG, bash_or_skip,
                            clone_config, denied, run_script)
from .test_prepare_screens import _ended, _ends, _env, _typed

LOCAL = "cd ~/dfr-setup && ./dfr-run clone --local"
PIN = "dfr-clone.app-fallback.cutover_at"
HEAD = "would create in ap-northeast-2, account 111122223333 (billed from now on):"
ROWS = ["  clone            app-fallback of app",
        "  instance         app-fallback-1 (db.r7g.large)",
        "  host policy      dsql-fallback-replicator-target-c3611d53",
        "  security group   dfr-fallback-db-app-fallback (if needed)"]
SECRET_ROW = "  admin secret     app-fallback's own, managed by RDS"
LOOKS = ["  ! the application must have stopped writing to app",
         "  ! yes pins cutover_at: move the application to DSQL after it, not before"]
QUESTION = "Type yes once the migration's replication has stopped (Enter cancels): "
CREATE = "Type yes to create them (Enter cancels): "
AGAIN = ["next: [admin shell] to go ahead after all, run it again:", "    cd ~/dfr-setup && ./dfr-run clone"]
# The clone's instance stays creating until the test says it is there: its wait goes on until Ctrl-C.
CREATING = ('*"--db-instance-identifier app-fallback-1 "*DBInstanceStatus*) if [ -e ready ]; then echo available;'
            " else echo creating; fi;;")


def _dedicated() -> ReplicatorConfig:
    """The hands-on test's configuration: its secret is not the original's admin user secret, so
    the clone keeps it (no admin secret row; the log says why)."""
    return clone_config(credentials={"secret_arn": DEDICATED_SECRET})


def _home(tmp_path: Path, arms: Sequence[str] = (), cfg: Optional[ReplicatorConfig] = None,
          config: str = SERVICE_CONFIG, name: str = "clone") -> Path:
    """~/dfr-setup with dfr-run and the clone's script as fetched before (its waits without the
    pauses), and a stub aws answering ``arms`` first, then the clone's account (its clone and
    instance there once it made them: files in ~/dfr-setup, where dfr-run runs it)."""
    home = tmp_path / "home"
    (home / "dfr-setup").mkdir(parents=True)
    (home / "dfr-setup" / "dfr-run").write_text(setup_cmd.run_script())
    (home / "dfr-setup" / "dfr-run").chmod(0o755)
    script = setup_cmd.render_clone(cfg or _dedicated(), config, role="dfr-host", instance_id=INSTANCE,
                                    host_groups=["sg-0aaa1111bbbb2222c"])
    (home / "dfr-setup" / f"dfr-{name}.sh").write_text(re.sub(r"sleep \d+", "sleep 0", script))
    stub = tmp_path / "bin"
    stub.mkdir()
    body = "".join(f"  {arm}\n" for arm in (*arms, *DEFAULTS))
    (stub / "aws").write_text(f'#!/bin/sh\necho "$*" >> {tmp_path}/calls\ncase "$*" in\n{body}esac\n')
    (stub / "aws").chmod(0o755)
    return home


def _calls(tmp_path: Path) -> list[str]:
    path = tmp_path / "calls"
    return path.read_text().splitlines() if path.exists() else []


def _made(tmp_path: Path) -> list[str]:
    return [call for call in _calls(tmp_path)
            if any(word in call for word in (" restore-", " create-", " modify-", "put-role-policy", "send-command"))]


def _log(home: Path, name: str = "clone") -> list[str]:
    return (home / "dfr-setup" / f"{name}.log").read_text().splitlines()


def _pinned(home: Path) -> datetime:
    return datetime.strptime((home / "dfr-setup" / PIN).read_text().splitlines()[0],
                             "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def _clock(moment: datetime) -> str:
    """As the script says a time (``clock``): its date in front when it is not today's."""
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    day = moment.strftime("%Y-%m-%d")
    return moment.strftime("%H:%M UTC") if day == today else moment.strftime("%Y-%m-%d %H:%M UTC")


def _deadline(cutover_at: datetime, created: str = CREATED, hours: int = 168) -> str:
    """Bare dfr's deadline (``next_cmd._deadline``): the stream floor's expiry less the clock's margin."""
    floor = stream_floor(datetime.fromisoformat(created), cutover_at)
    return (Retention(timedelta(hours=hours)).expires_at(floor) - CLOCK_MARGIN).strftime("%Y-%m-%d %H:%M UTC")


def _flat(lines: list[str]) -> str:
    return " ".join(" ".join(lines).split())


def _stamp(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _counted(raw: str) -> list[str]:
    """The live line's frames that count the run's steps (from the yes on), in order, plain."""
    plain = re.sub(r"\x1b\[[0-9;]*m", "", raw)
    return [frame for frame in re.findall(r"\r\x1b\[K(  ◌ [^\r\n\x1b]*)", plain) if " done), " in frame]


def _resumed(tmp_path: Path, made: datetime, status: str = "available", arms: Sequence[str] = ()) -> Path:
    """~/dfr-setup after a first run that pinned cutover_at 20 minutes ago and asked for the clone
    at ``made``, but not its instance: the read before the preview answers the clone's creation
    time and ``status``, as AWS does; ``arms`` go first."""
    read = f"*\"[ClusterCreateTime,Status] \"*) printf '%s\\t{status}\\n' {made.isoformat()};;"
    home = _home(tmp_path, [*arms, read])
    pinned = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=20)
    (home / "dfr-setup" / PIN).write_text(f"{_stamp(pinned)}\nmade\n")
    (home / "dfr-setup" / "target-made").touch()
    return home


def test_the_first_run_previews_asks_pins_and_ends_with_the_deadline(tmp_path: Path) -> None:
    """G05-clone-preview, -progress and -ready (walkthrough 9 to 11): the preview with its exact
    names and the two ! rows, the precondition in the question, then the cutover_at line the
    person acts on, one live line with the estimate, and line 1 and next: with the deadline bare
    dfr names. The log holds the whole run in order: the stamp, the values, the title, the reads'
    steps, the preview, the answer, the pin's ✓ line and the ! line, every step, the end."""
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    cutover = _pinned(home)
    milestone = f"  ! cutover_at {_clock(cutover)}: the application may write to DSQL from now on"
    assert _ends(screen, [HEAD, *ROWS, "", *LOOKS, "", QUESTION + "yes", milestone, "",
                          "done: clone app-fallback is ready", "",
                          f"next: [host] start replication before {_deadline(cutover)}:", "    dfr start", ""])
    assert screen.index(HEAD) == 0 or not any(screen[:screen.index(HEAD)]), screen
    # The reads before the question are not counted; from the yes on the live line counts the
    # preview's rows and the host's setup (decision A of the 2026-12-20 retest), its ticking time
    # and estimate cyan (decision C).
    assert "\x1b[2m◌\x1b[m checking app and the host, \x1b[36m0s\x1b[m" in raw
    assert "safe to Ctrl-C" not in raw.split(HEAD)[0] and " done), " not in raw.split(HEAD)[0]
    # The first frame's time may already read 1s on a busy machine (bash's second ticks over).
    assert re.search(r"\x1b\[2m◌\x1b\[m creating the clone \(0 of 5 done\), \x1b\[36m\d+s of about 15m\x1b\[m"
                     r" · safe to Ctrl-C", raw), raw
    # The clone's step is done once AWS says it is available, then its instance's (the retest of
    # 2026-12-23), on the clone's estimate.
    assert re.search(r"◌\x1b\[m making the instance \(1 of 5 done\), \x1b\[36m\d+s of about 15m\x1b\[m"
                     r" · safe to Ctrl-C", raw), raw
    for done in (2, 3, 4):
        assert f"◌\x1b[m setting up the host ({done} of 5 done), \x1b[36m" in raw, (done, raw)
    assert "\x1b[32mdone:\x1b[m clone app-fallback is ready" in raw
    assert all(len(line) <= 76 for line in screen)
    log = _log(home)
    assert re.fullmatch(r"# \./dfr-run clone, \d{4}-\d\d-\d\d \d\d:\d\d UTC", log[0]), log
    assert log[1].startswith("dfr-run: dfr-clone.sh, the copy fetched at ")
    assert log[2:4] == ["# dsql-fallback-replicator 0.1.0: the fallback target for",
                        f"# {SERVICE_CONFIG}"] or log[2].endswith(SERVICE_CONFIG), log
    at = log.index("the values it runs with (NAME=value in front of ./dfr-run changes one):")
    assert log[at + 1:at + 7] == ["  REGION=ap-northeast-2", "  REPLICATOR_ROLE=dfr-host",
                                  f"  HOST_INSTANCE={INSTANCE}", "  HOST_GROUPS=sg-0aaa1111bbbb2222c",
                                  "  SOURCE_CLUSTER=app", "  FALLBACK_CLUSTER=app-fallback"]
    assert log[at + 7:at + 9] == ["", "dfr-clone.sh: clone app → app-fallback in ap-northeast-2, for the replicator"]
    reads = log[log.index(HEAD) - 4:log.index(HEAD)]
    assert reads == ["this shell's AWS account: 111122223333 (checked)",
                     f"  ✓ the replicator host {INSTANCE} is online in Session Manager",
                     "  · the configuration's secrets stay: none is RDS-managed", ""], log
    answer = log.index(QUESTION + "yes")
    assert log[log.index(HEAD):answer] == [HEAD, *ROWS, "", *LOOKS, ""]
    pin = f"  ✓ cutover_at {_stamp(cutover)} (now, before the target is created): the"
    assert log[answer + 1:answer + 4] == [pin, "    application may write to DSQL from now on", milestone]
    assert log[answer + 4] == "  ✓ clone app-fallback asked for: a copy-on-write clone of app"
    # The screen's end, then dfr-run's last line, in the log only (G05-clone-ready).
    assert log[-5:-1] == ["done: clone app-fallback is ready", "",
                          f"next: [host] start replication before {_deadline(cutover)}:", "    dfr start"], log
    assert _ended(log[-1], 0) and "# ended" not in raw, log
    assert not any("\x1b" in line or "◌" in line for line in log)
    assert (home / "dfr-setup" / PIN).read_text().splitlines()[1] == "made"


def test_an_rds_managed_secret_gets_a_row_of_its_own(tmp_path: Path) -> None:
    """G05-clone-preview's variant: the configuration's secret is the original's RDS-managed one,
    so RDS makes the clone its own: a row says so, before the host's policy."""
    home = _home(tmp_path, cfg=clone_config())
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"\n")])
    assert status == 0, raw
    assert screen[:9] == [HEAD, *ROWS[:2], SECRET_ROW, *ROWS[2:], "", *LOOKS], screen
    assert _made(tmp_path) == []


def test_typed_input_before_the_question_is_drained(tmp_path: Path) -> None:
    """A yes typed while the script reads is not an answer (conventions §5): the question waits
    for one typed after it, and an empty line cancels (G05-clone-declined)."""
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, LOCAL, [("would create in", b"yes\n"), (QUESTION, b"\n")])
    assert status == 0, raw
    assert _ends(screen, [QUESTION.rstrip(), "cancelled: nothing changed (got an empty line, not yes)", "",
                          *AGAIN, ""])
    assert _made(tmp_path) == [] and not (home / "dfr-setup" / PIN).exists()


@pytest.mark.parametrize("typed, got", [(b"\n", "an empty line"), (b"\x04", "an empty line"),
                                        (b"y\n", '"y"'), (b"no\n", '"no"')])
def test_anything_but_yes_cancels_and_changes_nothing(tmp_path: Path, typed: bytes, got: str) -> None:
    """G05-clone-declined: exit 0, the answer named, the run line without --local; no pin, and
    nothing asked of AWS but its reads."""
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, typed)])
    assert status == 0, raw
    assert _ends(screen, [f"cancelled: nothing changed (got {got}, not yes)", "", *AGAIN, ""])
    assert _made(tmp_path) == [] and not (home / "dfr-setup" / PIN).exists()
    log = _log(home)
    assert f"cancelled: nothing changed (got {got}, not yes)" in log and log[-2] == AGAIN[1] and _ended(log[-1], 0)


def test_ctrl_c_at_the_question_or_while_it_reads_cancels(tmp_path: Path) -> None:
    """G05-clone-declined and -fetch-wait: a Ctrl-C at the question, or under the live line of the
    reads before it, is a cancel: nothing changed, exit 130."""
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"\x03")])
    assert status == 130, raw
    assert _ends(screen, [QUESTION + "^C", "cancelled (Ctrl-C): nothing changed", "", *AGAIN, ""])
    # The log has the question, as for any other answer, the cancel right under it, no ^C.
    log = _log(home)
    assert log[log.index(QUESTION.rstrip()) + 1] == "cancelled (Ctrl-C): nothing changed", log
    assert not any("^C" in line for line in log), log
    slow = tmp_path / "slow"
    slow.mkdir()
    home = _home(slow, ['*describe-instance-information*) sleep 3; echo Online;;'])
    screen, status, raw = _typed(slow, home, LOCAL, [("checking app and the host", b"\x03")])
    assert status == 130, raw
    assert _ends(screen, ["cancelled (Ctrl-C): nothing changed", "", *AGAIN, ""])
    assert "would create" not in raw and _made(slow) == []


def test_without_a_terminal_it_is_a_dry_run(tmp_path: Path) -> None:
    """G05-clone-preview's dry run: exit 2, the rows and both ! rows, next: with the precondition
    and the run line with --yes (and --local, as it was given); nothing made, no pin."""
    home = _home(tmp_path)
    done = subprocess.run([bash_or_skip(), "-c", LOCAL], cwd=tmp_path, capture_output=True, text=True, timeout=60,
                          stdin=subprocess.DEVNULL, env=_env(tmp_path, home))
    assert done.returncode == 2, done.stdout + done.stderr
    assert done.stdout.splitlines() == ["dry run: nothing changed (no terminal to ask in)", *ROWS, "", *LOOKS, "",
                                        "next: [admin shell] once the migration's replication has stopped:",
                                        "    cd ~/dfr-setup && ./dfr-run clone --yes --local"]
    assert _made(tmp_path) == [] and not (home / "dfr-setup" / PIN).exists()


def test_yes_on_the_run_line_previews_and_goes_on(tmp_path: Path) -> None:
    """--yes (DFR_YES): the preview on the screen, the answer in the log only, then the run."""
    home = _home(tmp_path)
    done = subprocess.run([bash_or_skip(), "-c", "cd ~/dfr-setup && ./dfr-run clone --yes --local"], cwd=tmp_path,
                          capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL,
                          env=_env(tmp_path, home))
    assert done.returncode == 0, done.stdout + done.stderr
    lines = done.stdout.splitlines()
    assert lines[:9] == [HEAD, *ROWS, "", *LOOKS, ""] and "Type yes" not in done.stdout
    assert lines[-4:] == ["done: clone app-fallback is ready", "",
                          f"next: [host] start replication before {_deadline(_pinned(home))}:", "    dfr start"]
    assert QUESTION + "yes (--yes)" in _log(home)


def test_a_status_left_in_the_shell_never_counts_a_first_run_s_clone(tmp_path: Path) -> None:
    """TARGET_STATUS is the script's own (the review of the 2026-12-23 fix): a value exported in
    the person's shell never counts a clone a first run has still to ask for. Its live line starts
    at the clone, on a first run's estimate, and the host's setup is the step that makes it 2."""
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, "export TARGET_STATUS=available; " + LOCAL, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    counted = _counted(raw)
    assert re.fullmatch(r"  ◌ creating the clone \(0 of 5 done\), \d+s of about 15m · safe to Ctrl-C", counted[0]), raw
    assert next(frame for frame in counted if "(2 of 5 done)" in frame).startswith("  ◌ setting up the host"), counted


def test_ctrl_c_during_the_wait_names_what_aws_goes_on_making_and_a_run_again_asks_nothing(tmp_path: Path) -> None:
    """G05-clone-ctrl-c and -run-again: a Ctrl-C while AWS creates the clone's instance, the clone
    available, keeps the cutover_at line, then line 1, what AWS goes on doing and what is left,
    next: and the log. The run again, its clone and instance there and its pin saying so, asks
    nothing: its live line counts the clone done from its first frame, the read before it having
    found it available, then its instance (the retest of 2026-12-23: it read ``creating the
    clone (0 of 5 done), 0s of about 15m`` first), its time the run's, and it ends as the first
    run would, without the ! line."""
    home = _home(tmp_path, [CREATING])
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n"), ("making the instance (1 of 5 done), ", b"\x03")])
    assert status == 130, raw
    cutover = _pinned(home)
    milestone = f"  ! cutover_at {_clock(cutover)}: the application may write to DSQL from now on"
    assert _ends(screen, [QUESTION + "yes", milestone, "", "stopped (Ctrl-C) at the clone",
                          "  done   clone available; AWS goes on creating its instance (billed)",
                          "  to do  wait until it is available, then set up the host", "",
                          "next: [admin shell] to go on from there, run it again:",
                          "    cd ~/dfr-setup && ./dfr-run clone", "", "details: ~/dfr-setup/clone.log", ""])
    assert any(re.fullmatch(r"  · app-fallback-1 was creating \(\d+s\)", line) for line in _log(home))
    (home / "dfr-setup" / "ready").touch()
    screen, status, raw = _typed(tmp_path, home, LOCAL)
    assert status == 0, raw
    assert "Type yes" not in raw and "would create" not in raw and "cutover_at" not in "\n".join(screen)
    assert _ends(screen, ["done: clone app-fallback is ready", "",
                          f"next: [host] start replication before {_deadline(cutover)}:", "    dfr start", ""])
    # A run again counts the whole job: the clone there already, available at the read, is done
    # from the first frame. The time is the run's (one clock, conventions §5); the clone was made
    # days ago (CREATED): past its estimate, no "of about", not even a first run's.
    assert re.fullmatch(r"  ◌ making the instance \(1 of 5 done\), \d+s · safe to Ctrl-C", _counted(raw)[0]), raw
    assert "creating the clone" not in raw and "of about 15m" not in raw, raw
    assert "◌\x1b[m setting up the host (2 of 5 done), " in raw, raw
    log = _log(home)
    assert f"✓ cutover_at {_stamp(cutover)} (pinned by the first run): the application may" in _flat(log)
    assert "  · the clone app-fallback is there already" in log
    assert _pinned(home) == cutover


def test_a_clone_still_creating_counts_nothing_and_its_wait_names_it(tmp_path: Path) -> None:
    """The retest of 2026-12-23: the clone's step is done only once AWS says it is available.
    While AWS creates it, its instance asked for already, the line says ``(0 of 5 done)`` and never
    the instance's label; a wait that runs out names the clone, and the rows say both were asked
    for."""
    home = _home(tmp_path, ['*"--db-cluster-identifier app-fallback "*"[0].Status "*) echo creating;;'])
    script = home / "dfr-setup" / "dfr-clone.sh"
    script.write_text(script.read_text().replace("wait_until 45 ", "wait_until 1 "))
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n")])
    assert status == 1, raw
    assert "◌\x1b[m creating the clone (0 of 5 done), " in raw and "making the instance" not in raw, raw
    assert re.fullmatch(r"waiting: AWS is still creating the clone \(\d+s\)", screen[-9]), "\n".join(screen)
    assert _ends(screen, ["  done   clone and instance asked for; AWS goes on creating them (billed)",
                          "  to do  wait until they are available, then set up the host", "",
                          "next: [admin shell] run it again to go on waiting:",
                          "    cd ~/dfr-setup && ./dfr-run clone", "", "details: ~/dfr-setup/clone.log", ""])


def test_ctrl_c_during_the_create_call_ends_on_the_screen_and_in_the_log(tmp_path: Path) -> None:
    """A Ctrl-C while AWS answers the clone's create call (the aws function's 2>dfr-aws.err in
    place when the traps run): the stop's lines reach the screen and the log, not dfr-aws.err;
    nothing was created yet, and the rows say so."""
    home = _home(tmp_path, ["*restore-db-cluster-to-point-in-time*) exec sleep 30;;"])
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n"), ("creating the clone (0 of 5 done), 0s", b"\x03")])
    assert status == 130, raw
    end = ["stopped (Ctrl-C) at the clone",
           "  done   cutover_at pinned; nothing created yet",
           "  to do  the clone, its instance and the host's configuration", "",
           "next: [admin shell] to go on from there, run it again:",
           "    cd ~/dfr-setup && ./dfr-run clone", "", "details: ~/dfr-setup/clone.log"]
    assert _ends(screen, ["", *end, ""])
    log = _log(home)
    assert log[-len(end) - 2:-1] == ["", *end] and _ended(log[-1], 130), log
    assert "stopped" not in (home / "dfr-setup" / "dfr-aws.err").read_text()


def test_a_run_again_with_things_left_previews_only_those(tmp_path: Path) -> None:
    """G05-clone-run-again: the clone there and its pin, but no instance: the preview has what is
    left, no ! rows (the first run pinned cutover_at), and asks to create them. Its live line
    counts the whole job (decision A of 2026-12-20): the clone, there already and available at the
    read before the preview, is done from the first frame, ``(1 of 5 done)`` for the whole
    instance wait (the retest of 2026-12-23: ``creating the clone (0 of 5 done), 0s of about
    15m``, then ``12m``, until the instance was asked for); its time is the run's and the clone's
    estimate the run's time when it should be done (asked for 5 minutes ago: about 10m,
    conventions §5), from its first frame."""
    made = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=5)
    home = _resumed(tmp_path, made)
    pinned = _pinned(home)
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(CREATE, b"yes\n")])
    assert status == 0, raw
    assert screen[:6] == [HEAD, *ROWS[1:], "", CREATE + "yes"], screen
    assert _ends(screen, [CREATE + "yes", "done: clone app-fallback is ready", "",
                          f"next: [host] start replication before {_deadline(pinned)}:", "    dfr start", ""])
    after = raw.split("to create them (Enter cancels)", 1)[1]
    # 9m 5Xs on the run's clock, said in whole minutes (the retest guide check of 2026-12-21);
    # the time \d+s: the script's date calls can cross a second.
    counted = _counted(after)
    assert re.fullmatch(r"  ◌ making the instance \(1 of 5 done\), \d+s of about 10m · safe to Ctrl-C",
                        counted[0]), counted
    assert "creating the clone" not in after and "of about 15m" not in after and "(0 of 5 done)" not in after, after
    assert "◌\x1b[m setting up the host (2 of 5 done), " in after, after


def test_a_resumed_clone_still_creating_counts_once_aws_says_it_is_available(tmp_path: Path) -> None:
    """The retest of 2026-12-23's resumed clone, the clone still creating: the read before the
    preview says so, so the first frame after the yes is the clone's, ``(0 of 5 done)``, on its
    estimate from its creation (asked for 3 minutes ago: about 12m), never a first run's 15m.
    It counts once its wait says available, then the instance's wait, and only once: the host's
    steps go from ``(2 of 5 done)``."""
    made = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=3)
    looks = 'echo >> looks; if [ "$(wc -l < looks)" -gt 2 ]; then echo available; else echo creating; fi;;'
    home = _resumed(tmp_path, made, "creating", [f'*"--db-cluster-identifier app-fallback "*"[0].Status "*) {looks}'])
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(CREATE, b"yes\n")])
    assert status == 0, raw
    assert _ends(screen, [CREATE + "yes", "done: clone app-fallback is ready", "",
                          f"next: [host] start replication before {_deadline(_pinned(home))}:", "    dfr start", ""])
    counted = _counted(raw.split("to create them (Enter cancels)", 1)[1])
    assert re.fullmatch(r"  ◌ creating the clone \(0 of 5 done\), \d+s of about 12m · safe to Ctrl-C",
                        counted[0]), counted
    assert not any("of about 15m" in frame for frame in counted), counted
    labels = [re.match(r"  ◌ (.+?) \((\d) of 5 done\)", frame).groups() for frame in counted]
    steps = [label for at, label in enumerate(labels) if not at or labels[at - 1] != label]
    assert steps[:3] == [("creating the clone", "0"), ("making the instance", "1"), ("setting up the host", "2")], steps
    # Its last step, still counted out of 5: the wait for the host's permission (2026-12-24).
    assert all(what == "setting up the host" for what, _ in steps[2:-1]), steps
    assert steps[-1] == ("waiting for AWS to apply the permission", "4"), steps
    assert [int(done) for _, done in steps] == sorted(int(done) for _, done in steps), steps
    assert all(int(done) < 5 for _, done in steps), steps


def test_ctrl_c_while_a_resumed_clone_s_instance_is_asked_for_says_the_clone_is_available(tmp_path: Path) -> None:
    """The review of the 2026-12-23 retest's resumed clone: the clone available at the read, the
    live line counts it done (``making the instance (1 of 5 done)``) while AWS answers its
    instance's create call. A Ctrl-C there says the same in its rows: the clone is available, its
    instance and the host are left, not ``clone asked for; AWS goes on creating it``."""
    made = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=3)
    home = _resumed(tmp_path, made, arms=['"rds create-db-instance"*) exec sleep 30;;'])
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(CREATE, b"yes\n"),
                                                         ("making the instance (1 of 5 done), ", b"\x03")])
    assert status == 130, raw
    end = ["stopped (Ctrl-C) at the clone",
           "  done   clone available",
           "  to do  its instance, then set up the host", "",
           "next: [admin shell] to go on from there, run it again:",
           "    cd ~/dfr-setup && ./dfr-run clone", "", "details: ~/dfr-setup/clone.log"]
    assert _ends(screen, [*end, ""]), "\n".join(screen)
    assert "creating the clone" not in raw.split("to create them (Enter cancels)", 1)[1], raw
    log = _log(home)
    assert log[-len(end) - 1:-1] == end and _ended(log[-1], 130), log


def test_a_resumed_clone_s_line_keeps_safe_to_ctrl_c_for_its_whole_estimate(tmp_path: Path) -> None:
    """The retest guide check of 2026-12-21, resumed clone: a clone asked for 317 s before the run
    should be done at 9m 43s on the run's clock, and the line says it in whole minutes, ``of about
    10m``, as a first run's ``of about 15m`` (conventions §5). With its seconds (``of about 9m
    41s``) the line was over 76 columns from 1m on, so `` · safe to Ctrl-C`` was gone for the rest
    of the estimate. Every frame from 0s to past the estimate keeps the hint; past it the estimate
    goes, as before."""
    from .test_admin_shell_sections import _seconds

    made = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(seconds=317)
    # The instance is creating for 64 of the wait's looks, each 10 of its ticks: past 10m on the
    # run's clock, bash's SECONDS, set a second on at each tick in place of its sleep 1 (the real
    # clock plus a second a tick, so the last frame's time depends on how long the run took).
    polls = 'echo >> polls; if [ "$(wc -l < polls)" -gt 64 ]; then echo available; else echo creating; fi;;'
    home = _home(tmp_path, [f"*ClusterCreateTime*) printf '%s\\tavailable\\n' {made.isoformat()};;",
                            f'*"--db-instance-identifier app-fallback-1 "*DBInstanceStatus*) {polls}'])
    script = home / "dfr-setup" / "dfr-clone.sh"
    wait = "do sleep 0; if [[ $LIVE_TEXT ]]"
    assert script.read_text().count(wait) == 1
    script.write_text(script.read_text().replace(wait, "do SECONDS=$((SECONDS + 1)); if [[ $LIVE_TEXT ]]"))
    pinned = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=20)
    (home / "dfr-setup" / PIN).write_text(f"{_stamp(pinned)}\nmade\n")
    (home / "dfr-setup" / "target-made").touch()
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(CREATE, b"yes\n")])
    assert status == 0, raw
    after = re.sub(r"\x1b\[[0-9;]*m", "", raw.split("to create them (Enter cancels)", 1)[1])
    frames = [found.groups() for found in re.finditer(
        r"\r\x1b\[K(  ◌ making the instance \(1 of 5 done\), (\d+[dhms](?: \d+[dhms])?)([^\r\n\x1b]*))", after)]
    shown = [(_seconds(took), tail) for _, took, tail in frames]
    assert shown[0][0] <= 5 and shown[-1][0] >= 620, shown
    assert all(len(line) <= 76 for line, _, _ in frames)
    # The estimate (9m 43s, less the seconds the script took to read the clone) until the step's 15
    # minutes are up; then the line keeps its hint without it, and the estimate never comes back.
    tails = [tail for _, tail in shown]
    assert set(tails) == {" of about 10m · safe to Ctrl-C", " · safe to Ctrl-C"}, shown
    cut = tails.index(" · safe to Ctrl-C")
    assert " of about 10m · safe to Ctrl-C" not in tails[cut:] and 540 < shown[cut][0] <= 600, shown
    assert re.fullmatch(r"  ◌ making the instance \(1 of 5 done\), \d+m(?: \d+s)? · safe to Ctrl-C", frames[-1][0])


def test_a_clone_without_a_pin_shows_the_cutover_at_it_takes(tmp_path: Path) -> None:
    """G05-clone-run-again: the clone and its instance there and no pin (another admin shell's):
    the one change is the cutover_at it takes, 15 minutes before the clone was made, one way, with
    the first ! row and the precondition's question; the ! line after the yes says "since then"."""
    made = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=10)
    home = _home(tmp_path, [f"*ClusterCreateTime*) printf '%s\\tavailable\\n' {made.isoformat()};;"])
    for name in ("target-made", "instance-made"):
        (home / "dfr-setup" / name).touch()
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    cutover = made - timedelta(minutes=15)
    assert screen[:5] == ["would change in ap-northeast-2, account 111122223333 (one way):",
                          f"  cutover_at       {_clock(cutover)}, 15m before app-fallback was made", "",
                          LOOKS[0], ""], screen
    assert _ends(screen, [QUESTION + "yes",
                          f"  ! cutover_at {_clock(cutover)}: the application may write to DSQL"
                          + (" since then" if ":" in _clock(cutover)[:3] else ""), "",
                          "done: clone app-fallback is ready", "",
                          f"next: [host] start replication before {_deadline(cutover)}:", "    dfr start", ""])
    assert _pinned(home) == cutover and _made(tmp_path) and not [c for c in _made(tmp_path) if " restore-" in c]


def test_a_rehearsal_has_no_cut_over_rows_and_names_its_own_next_step(tmp_path: Path) -> None:
    """G05-clone-preview's rehearsal: no ! rows (its application does not move), the question to
    create them, no ! line after the yes, and its own next: without a deadline."""
    config = "/etc/dsql-fallback-replicator/rehearsal.yaml"
    home = _home(tmp_path, config=config, name="clone-rehearsal")
    screen, status, raw = _typed(tmp_path, home, "cd ~/dfr-setup && ./dfr-run clone-rehearsal --local",
                                 [(CREATE, b"yes\n")])
    assert status == 0, raw
    assert screen[:6] == [HEAD, *ROWS, ""], screen
    assert "!" not in "\n".join(screen) and "cutover_at" not in "\n".join(screen)
    assert _ends(screen, [CREATE + "yes", "done: clone app-fallback is ready", "",
                          "next: [host] see what to do next for it:", "    dfr --config rehearsal", ""])


def test_snapshot_mode_has_one_cut_over_row_and_no_deadline(tmp_path: Path) -> None:
    """Snapshot mode: no cutover_at (dfr admin resync loads the tables): the first ! row only, no
    ! line after the yes, and start replication without a deadline."""
    cfg = _dedicated().model_copy(update={"baseline": _dedicated().baseline.model_copy(update={"mode": "snapshot"})})
    home = _home(tmp_path, cfg=cfg)
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    assert screen[:8] == [HEAD, *ROWS, "", LOOKS[0], ""], screen
    assert _ends(screen, [QUESTION + "yes", "done: clone app-fallback is ready", "",
                          "next: [host] start replication:", "    dfr start", ""])
    assert not (home / "dfr-setup" / PIN).exists()


@pytest.mark.parametrize("answer, screen", [
    ("printf '444455556666\\tarn:aws:iam::444455556666:user/x\\n'",
     ["refused: this shell's AWS credentials are for account 444455556666", "",
      "next: [admin shell] sign in to account 111122223333, then run it again:"]),
    ("echo 'An error occurred (ExpiredToken) when calling the GetCallerIdentity operation: The security token"
     " included in the request is expired' >&2; exit 254",
     ["refused: this shell's AWS credentials expired", "",
      "next: [admin shell] renew this shell's AWS credentials, then run it again:"]),
])
def test_the_account_is_checked_before_the_preview(tmp_path: Path, answer: str, screen: list[str]) -> None:
    """The applied default: the shell's AWS account is checked first; another one, or expired
    credentials, refuse before the preview, the question and any other call."""
    home = _home(tmp_path, [f'"sts get-caller-identity"*) {answer};;'])
    shown, status, raw = _typed(tmp_path, home, LOCAL)
    assert status == 1, raw
    assert _ends(shown, [*screen, "    cd ~/dfr-setup && ./dfr-run clone", ""])
    assert "would create" not in raw and "Type yes" not in raw
    assert _calls(tmp_path) == ["sts get-caller-identity --region ap-northeast-2 --query [Account,Arn] --output text"]


def test_a_failed_step_after_the_yes_names_where_why_and_what_is_left(tmp_path: Path) -> None:
    """G05's stop by a failure: line 1 names the step and the cause in the person's words, the
    rows what is in place and left, then the details line; AWS's answer is in the log only. It
    exits 1, not the AWS CLI's 254 (the 2026-12-19 retest, problem 78)."""
    home = _home(tmp_path, ['"rds create-db-instance"*) echo "An error occurred (InsufficientDBInstanceCapacity)'
                            ' when calling the CreateDBInstance operation: no capacity" >&2; exit 254;;'])
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n")])
    assert status == 1, raw
    assert _ends(screen, ["", "stopped at the clone: AWS refused a call (InsufficientDBInstanceCapacity)",
                          "  done   clone asked for; AWS goes on creating it (billed)",
                          "  to do  its instance, then set up the host", "",
                          "next: [admin shell] fix what the log shows, then run it again:",
                          "    cd ~/dfr-setup && ./dfr-run clone", "", "details: ~/dfr-setup/clone.log", ""])
    assert "(InsufficientDBInstanceCapacity) when calling the CreateDBInstance operation: no capacity" in \
        _flat(_log(home))


@pytest.mark.parametrize("arm, cause", [
    (f'"kinesis describe-stream-summary"*) {denied("kinesis:DescribeStreamSummary")};;',
     ["stopped before anything was created: kinesis:DescribeStreamSummary denied"]),
    (f'*describe-db-cluster-parameter-groups*) {denied("rds:DescribeDBClusterParameterGroups", "AccessDenied")};;',
     ["stopped before anything was created:", "  rds:DescribeDBClusterParameterGroups denied"]),
])
def test_a_denied_call_names_its_action_and_the_credentials(tmp_path: Path, arm: str, cause: list[str]) -> None:
    """The retest of 2026-12-23: a call IAM denied read "AWS refused a call", its code cut to fit,
    and next: said to fix what the log shows. Line 1 now names the action AWS names, "<action>
    denied", and next: says to run it again once the shell's credentials allow it; the log keeps
    AWS's answer. Past 76 columns line 1 wraps before the action, never leaving denied alone on
    a line (V2-03). Nothing was created, and no preview came."""
    home = _home(tmp_path, [arm])
    screen, status, raw = _typed(tmp_path, home, LOCAL)
    assert status == 1, raw
    assert _ends(screen, [*cause, "", "next: [admin shell] once this shell's credentials allow it, run it again:",
                          "    cd ~/dfr-setup && ./dfr-run clone", "", "details: ~/dfr-setup/clone.log", ""])
    assert "would create" not in raw and _made(tmp_path) == []
    assert "is not authorized to perform: " + cause[-1].split()[-2] in _flat(_log(home))
    assert "\x1f" not in raw + "\n".join(_log(home))                        # the glue is printed as a space


def test_an_older_dfr_run_runs_it_without_a_second_question(tmp_path: Path) -> None:
    """tools 5's dfr-run asked first and runs the script without DFR_TOOLS: it previews and asks
    nothing then, and runs as it always did (every step on the screen), its end the new one."""
    ran = run_script(setup_cmd.render_clone(_dedicated(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                            host_groups=["sg-0aaa1111bbbb2222c"]), tmp_path)
    assert ran.code == 0, ran.err
    assert "Type yes" not in ran.out + ran.err and "would create" not in ran.out
    assert not any(call.startswith("sts ") for call in ran.calls)
    assert "  ! cutover_at" not in ran.out and "  ✓ clone app-fallback asked for" in ran.out
    assert ran.out.splitlines()[-4:-2] == ["done: clone app-fallback is ready", ""]


# --------------------------------------------------------------------------- AWS applies the host's permission (2026-12-24)
#
# The host's target policy written, AWS allowed and denied the same read of the secret by turns for
# more than five minutes, and the script had said done: the wait after everything else
# (setup_cmd._permission_lines), which the host's probe answers (target.secret_probe).

WAITING = "waiting for AWS to apply the permission (4 of 5 done), "
_ANSWER = '*"--command-id command-secret"*"--query StandardOutputContent"*)'
_NOT_YET = [
    "  ! AWS has not applied the host's permission yet; dfr start may be refused",
    "    for some minutes: wait, then run it again"]


def _asked(tmp_path: Path) -> int:
    return len([call for call in _calls(tmp_path) if "send-command" in call and "dfr-secret.json" in call])


def test_the_clone_is_done_once_the_host_reads_its_secret_steadily(tmp_path: Path) -> None:
    """Denied now and then in the first two looks, steady in the third: one live line meanwhile, after
    everything else is set up, then done without a word more; the log has its ✓ line."""
    home = _home(tmp_path, [f"{_ANSWER} echo x >> looks; if [ $(wc -l < looks) -gt 2 ]; then echo steady; "
                            "else echo 'not yet'; fi;;"])
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    assert _asked(tmp_path) == 3
    assert _ends(screen, ["done: clone app-fallback is ready", "",
                          f"next: [host] start replication before {_deadline(_pinned(home))}:", "    dfr start", ""])
    waits = [frame for frame in _counted(raw) if "permission" in frame]
    assert waits and all(re.fullmatch(rf"  ◌ {re.escape(WAITING)}\d+s", frame.removesuffix(" · safe to Ctrl-C"))
                         and len(frame) <= 76 for frame in waits), waits
    assert _counted(raw)[-1] == waits[-1]
    log = _log(home)
    ready = log.index("  ✓ the host reads the target's secret: AWS has applied its permission")
    assert log[ready - 2].startswith("  ✓ written to the host's config.d/50-clone.yaml"), log
    [command] = json.loads((home / "dfr-setup" / "dfr-secret.json").read_text())["commands"]
    assert command == ("/opt/dsql-fallback-replicator/bin/python -I -m dsql_fallback_replicator.target.secret_probe "
                       f"'{DEDICATED_SECRET}'")


def test_the_probe_reads_the_secrets_the_policy_has(tmp_path: Path) -> None:
    """The clone's own secret in place of the original's, and a dedicated admin account's as it is."""
    cfg = clone_config(admin_credentials={"secret_arn": DEDICATED_SECRET})
    ran = run_script(setup_cmd.render_clone(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE), tmp_path)
    assert ran.code == 0, ran.err
    [command] = json.loads(ran.file("dfr-secret.json"))["commands"]
    assert command.endswith(f"secret_probe '{CLONE_SECRET}' '{DEDICATED_SECRET}'")


def test_a_permission_that_never_settles_ends_done_with_a_row_that_says_so(tmp_path: Path) -> None:
    """Ten minutes of looks at most (secret_probe.LIMIT each), then never a failure: done, and one !
    row, as the clone is ready and only the host's read is not yet sure."""
    home = _home(tmp_path, [f"{_ANSWER} echo 'not yet';;"])
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n")])
    assert status == 0, raw
    assert _asked(tmp_path) == setup_cmd.PERMISSION_TRIES
    assert setup_cmd.PERMISSION_TRIES * LIMIT <= 600
    assert _ends(screen, ["done: clone app-fallback is ready", *_NOT_YET, "",
                          f"next: [host] start replication before {_deadline(_pinned(home))}:", "    dfr start", ""])
    assert _log(home).count(_NOT_YET[0]) == 1


@pytest.mark.parametrize("arms, row", [
    ([f"{_ANSWER} echo 'refused: a service control policy denies it; {ADMIN}';;"],
     "! this host may not read the target's secret: a service control policy denies it; ask your AWS administrator to "
     "allow it before replication starts"),
    ([f'{_ANSWER} echo "refused: {KEY_OWNER}";;'],
     "! this host may not read the target's secret: its KMS key refused; its owner must allow kms:Decrypt for the "
     "host's role before replication starts"),
    ([f"{_ANSWER} echo 'unknown: ResourceNotFoundException';;"],
     "! the host could not read the target's secret (ResourceNotFoundException); dfr start says what to do"),
    ([f"{_ANSWER} echo 'unknown: EndpointConnectionError';;"],
     "! the host could not read the target's secret (EndpointConnectionError); dfr start says what to do"),
    (['*"--command-id command-secret"*"--query Status "*) echo Failed;;', f"{_ANSWER} ;;"],     # an older host
     "! the host's permission was not checked (Session Manager: Failed); dfr start may be refused for some minutes: "
     "wait, then run it again")])
def test_a_refusal_no_wait_changes_and_no_answer_end_at_once(tmp_path: Path, arms: list[str], row: str) -> None:
    home = _home(tmp_path, arms)
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n")])
    assert status == 0 and _asked(tmp_path) == 1, raw
    at = screen.index("done: clone app-fallback is ready")
    assert _flat(screen[at + 1:screen.index("", at)]) == row, screen
    assert all(len(line) <= 76 for line in screen)


def test_ctrl_c_while_aws_applies_the_permission_says_what_is_done(tmp_path: Path) -> None:
    """The clone and the host are set up: the stop's rows say so, and the run again only waits on."""
    home = _home(tmp_path, ['*"--command-id command-secret"*"--query Status "*) if [ -e ready ]; then echo Success; '
                            "else echo InProgress; fi;;"])
    script = home / "dfr-setup" / "dfr-clone.sh"
    script.write_text(script.read_text().replace("{1..60}", "{1..6000}"))
    screen, status, raw = _typed(tmp_path, home, LOCAL, [(QUESTION, b"yes\n"), (WAITING, b"\x03")])
    assert status == 130, raw
    assert _ends(screen, ["", "stopped (Ctrl-C) at the wait for the host's permission",
                          "  done   clone and instance available, the host set up",
                          "  to do  wait until AWS has applied the host's permission", "",
                          "next: [admin shell] to go on from there, run it again:",
                          "    cd ~/dfr-setup && ./dfr-run clone", "", "details: ~/dfr-setup/clone.log", ""])
    (home / "dfr-setup" / "ready").touch()
    made = len(_made(tmp_path))
    screen, status, raw = _typed(tmp_path, home, LOCAL)
    assert status == 0 and "done: clone app-fallback is ready" in screen, raw
    assert not [call for call in _made(tmp_path)[made:] if " restore-" in call or " create-" in call]


@pytest.mark.parametrize("cfg, arms, code", [
    (clone_config(credentials={"username": "dfr_run", "password_env": "DFR_TARGET_PASSWORD"}), [], 0),
    (clone_config("aurora-postgresql", credentials={"username": "dfr_run", "iam_auth": True}),
     ["*DbClusterResourceId*) echo cluster-ABC123;;"], 0),
    (_dedicated(), ["*describe-instance-information*) echo ConnectionLost;;"], 1)],
    ids=["password_env", "iam", "offline"])
def test_nothing_is_waited_for_without_a_secret_or_with_the_host_offline(
        tmp_path: Path, cfg: ReplicatorConfig, arms: list[str], code: int) -> None:
    ran = run_script(setup_cmd.render_clone(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE), tmp_path, arms)
    assert ran.code == code, ran.err
    assert not any("dfr-secret.json" in call for call in ran.calls) and "permission" not in ran.out + ran.err
