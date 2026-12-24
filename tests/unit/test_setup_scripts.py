# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The admin shell's scripts after the hands-on tests and the reviews: cutover_at pinned on the
first run of the cut over day's script, the host's configuration written with one ``dfr config
set --by setup-clone`` (§3.5 item 1), "could not ask" told apart from "no", every wait failing
when it runs out, a verdict as the last line, a script cut short running nothing, the host's own
security groups only (H14), tags, deletion protection and the writer's settings on the clone, a
target policy of its own, and lines that paste: at most 76 columns, one per step (H15, D34).
The preparation (§3.5): the deployment's names (D12), the existing CDC stream's role and its
trust, 10 MiB records, a base policy without the target's, the MySQL parameter group with the
original's settings, and the template's names and Retain. A pin of a clone that is gone is not
used (finding 33)."""

from __future__ import annotations

import json
import os
import random
import re
import select
import shlex
import shutil
import string
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator.cli import output, setup_cmd, setup_names
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.runnable import BINARY, SCRIPT_END, Command, admin_shell_run

from .cfn_template import CfnLoader, Refused
from .cfn_template import deploy as cfn_deploy
from .runnable_checks import printed_problems, problems
from .setup_harness import (CLONE_SECRET, CLUSTER_ARN, CREATED, DEDICATED_SECRET, HOST, INSTANCE, INSTANCE_ARN,
                            KINESIS, MADE, ORIGINAL_SECRET, PREPARE, SERVICE_CONFIG, Ran, bash_or_skip, clone_config,
                            leaked_aws_lines, not_found, refused, run_script)

PIN = "dfr-clone.app-fallback.cutover_at"
RDS_HOST = "app-fallback.abc.ap-northeast-2.rds.amazonaws.com"
NAMES = setup_names.names(clone_config())


def clone_script(cfg: ReplicatorConfig | None = None, label: str = SERVICE_CONFIG, **kwargs: Any) -> str:
    kwargs.setdefault("host_groups", ["sg-0aaa1111bbbb2222c"])
    return setup_cmd.render_clone(cfg or clone_config(), label, role="dfr-host", instance_id=INSTANCE, **kwargs)


def rds_script(cfg: ReplicatorConfig | None = None, **kwargs: Any) -> str:
    cfg = cfg or clone_config(platform="rds", host=RDS_HOST)
    return clone_script(cfg, **kwargs).replace(setup_cmd.RESTORE_TIME, "2026-12-01T04:00:00Z")


def stamp(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def flat(text: str) -> str:
    """Text as one line: what the script wrapped at 76 columns, read again, without its copy
    markers (they frame a block: R-A, the packed transport's extra 5)."""
    return " ".join(" ".join(line for line in text.splitlines() if not output.is_copy_marker(line)).split())


def host_values(ran: Ran) -> dict[str, str]:
    """The values the script gave the host's dfr config set --by setup-clone, which ends in --yes:
    Session Manager gives the host no terminal (S6)."""
    words = shlex.split(ran.host_command())
    assert words[:5] == ["/usr/local/bin/dfr", "config", "set", "--by", "setup-clone"], words
    assert words[-1] == "--yes" and words.count("--yes") == 1, words
    return dict(word.split("=", 1) for word in words[5:-1])


_COMMAND = re.compile(r"^    (?:dfr|cd ~/dfr-setup|aws|timeout|rm|sudo) ")


def printed_commands(text: str) -> list[str]:
    """The commands the script printed (at indent 4, wrapped with a backslash), each as one line."""
    lines, found = text.splitlines(), []
    for number, line in enumerate(lines):
        if not _COMMAND.match(line):
            continue
        parts = [line]
        while parts[-1].endswith(" \\"):
            number += 1
            parts.append(lines[number])
        found.append(" ".join(part.strip().removesuffix(" \\").strip() for part in parts))
    return found


def pinned(directory: Path) -> str:
    """The time the pin holds (its first line; a second line, made, says the target was asked for)."""
    return (directory / PIN).read_text().splitlines()[0]


def needs(ran: Ran) -> str:
    """The list of what is left to the operator, after the verdict."""
    marker = re.search(r"(?m)^clone created; \d+ items? needs? you:$", ran.out)
    assert marker, ran.out
    return ran.out[marker.end():]


# --------------------------------------------------------------------------- cutover_at, pinned


def test_the_first_run_pins_cutover_at_before_it_creates_the_clone(tmp_path: Path) -> None:
    """A run again after a timeout or expired credentials took the clock again: cutover_at moved
    past the application's first writes to DSQL, and run never read them."""
    ran = run_script(clone_script(), tmp_path, [f"*restore-db-*) cp {PIN} pin-at-restore; touch target-made;;"])
    assert ran.code == 0, ran.err
    pinned_at = pinned(tmp_path)
    assert ran.file("pin-at-restore") == pinned_at + "\n"         # written before the clone was asked for
    assert ran.file(PIN) == f"{pinned_at}\nmade\n"                # and marked once it was
    assert host_values(ran)["baseline.cutover_at"] == pinned_at
    # The operator moves the application now: the step's one line says so (§3.5 item 9, D34);
    # the preview said that a run again keeps it (G05).
    assert f"✓ cutover_at {pinned_at} (now, before the target is created): the application may write to DSQL from " \
           "now on" in flat(ran.out)
    assert "pinned in" not in ran.out


@pytest.mark.parametrize("arm, rows", [
    # The clone's own wait: its arm matches the clone's status only (the source's, the instance's
    # and the secret's are other calls).
    ('*"--db-cluster-identifier app-fallback "*"[0].Status "*) echo creating;;',
     r"app-fallback is still creating after \d+s: nothing failed\n\n"
     r"waiting: AWS is still creating the clone \(\d+s\)\n"
     r"  done   clone and instance asked for; AWS goes on creating them \(billed\)\n"
     r"  to do  wait until they are available, then set up the host\n\n"),
    # The clone available, its instance's wait (KIND, the clone's instance).
    ("*DBInstanceStatus*) echo creating;;",
     r"app-fallback-1 is still creating after \d+s: nothing failed\n\n"
     r"waiting: AWS is still creating the clone's instance \(\d+s\)\n"
     r"  done   clone available; AWS goes on creating its instance \(billed\)\n"
     r"  to do  wait until it is available, then set up the host\n\n"),
])
def test_a_run_again_after_a_timeout_keeps_the_pinned_cutover_at(tmp_path: Path, arm: str, rows: str) -> None:
    script = clone_script().replace("wait_until 45 ", "wait_until 1 ")
    first = run_script(script, tmp_path, [arm])
    assert first.code == 1
    # Nothing failed: line 1 says AWS goes on (G04's wording, the KIND it waits for), the rows
    # what is done and what is left, and the next step is the same run, each a section of its
    # own, one blank line apart (R-B).
    assert re.search(rows + r"next: \[admin shell\] run it again to go on waiting:\n"
                     r"    cd ~/dfr-setup && \./dfr-run clone\n$", first.err), first.err
    assert "is ready" not in first.out
    # An hour later (the operator renewed the credentials): the clone exists, the pin stays.
    earlier = stamp(datetime.now(timezone.utc) - timedelta(hours=1))
    (tmp_path / PIN).write_text(earlier + "\n")
    again = run_script(script, tmp_path)
    assert again.code == 0, again.err
    assert not [c for c in again.calls[len(first.calls):] if c.startswith(("rds restore-", "rds create-"))]
    assert host_values(again)["baseline.cutover_at"] == earlier and pinned(tmp_path) == earlier
    assert f"cutover_at {earlier} (pinned by the first run)" in flat(again.out)
    assert "· the clone app-fallback is there already" in again.out
    assert "· the clone's instance app-fallback-1 is there already" in again.out


def test_cutover_at_given_replaces_the_pin(tmp_path: Path) -> None:
    tmp_path.mkdir(exist_ok=True)
    (tmp_path / PIN).write_text(stamp(datetime.now(timezone.utc)) + "\n")
    ran = run_script(clone_script(), tmp_path, env={"CUTOVER_AT": "2026-12-01T05:00:00Z"})
    assert ran.code == 0, ran.err
    assert host_values(ran)["baseline.cutover_at"] == "2026-12-01T05:00:00Z" == pinned(tmp_path)
    assert "cutover_at 2026-12-01T05:00:00Z (given with CUTOVER_AT)" in flat(ran.out)


# A stub date of either kind, on the PATH before the system's: GNU's (-d TIME, -d @SECONDS) or a
# Mac's (-j -f FORMAT TIME, -r SECONDS); the other kind's forms fail, as they do there. Its clock
# is the real one, as the test's own times are (no fixed date against it).
_DATE_STUB = """\
import sys, time
from datetime import datetime, timezone
kind, words = {kind!r}, sys.argv[1:]
if words[:1] == ["-u"]:
    words = words[1:]
moment = datetime.now(timezone.utc)
if kind == "gnu" and words[:1] == ["-d"]:
    given, words = words[1], words[2:]
    moment = (datetime.fromtimestamp(int(given[1:]), timezone.utc) if given.startswith("@") else
              datetime.strptime(given, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc))
elif kind == "bsd" and words[:2] == ["-j", "-f"]:
    moment, words = datetime.strptime(words[3], words[2]).replace(tzinfo=timezone.utc), words[4:]
elif kind == "bsd" and words[:1] == ["-r"]:
    moment, words = datetime.fromtimestamp(int(words[1]), timezone.utc), words[2:]
if len(words) != 1 or not words[0].startswith("+"):
    sys.exit("date: not this date's option: " + " ".join(sys.argv[1:]))
form = words[0][1:].replace("%F", "%Y-%m-%d").replace("%T", "%H:%M:%S")
print(str(int(moment.timestamp())) if form == "%s" else moment.strftime(form))
"""


def stub_date(directory: Path, kind: str) -> None:
    """``date`` in run_script's stub directory (``directory/bin``), of ``kind`` gnu or bsd."""
    stub = directory / "bin" / "date"
    stub.parent.mkdir(parents=True, exist_ok=True)
    stub.write_text(f"#!{sys.executable}\n" + _DATE_STUB.format(kind=kind))
    stub.chmod(0o755)


@pytest.mark.parametrize("kind", ["gnu", "bsd"])
def test_without_a_pin_an_existing_clone_gives_15_minutes_before_its_creation(tmp_path: Path, kind: str) -> None:
    """The script run again from another directory (or machine): the pin is not there, the clone
    is. Its data is its creation's: 15 minutes earlier (other19 of batch D, D20) only reads a few
    records again, never misses one. Both kinds of date an admin shell has: GNU's (CloudShell) and
    a Mac's."""
    tmp_path.mkdir(exist_ok=True)
    (tmp_path / "target-made").touch()
    (tmp_path / "instance-made").touch()
    stub_date(tmp_path, kind)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    created, before = stamp(now - timedelta(minutes=20)), stamp(now - timedelta(minutes=35))
    ran = run_script(clone_script(), tmp_path, [f"*CreateTime*) echo {created[:-1]}.511000+00:00;;"])
    assert ran.code == 0, ran.err
    assert host_values(ran)["baseline.cutover_at"] == before == pinned(tmp_path)
    assert f"cutover_at {before} (15m before the clone's creation: there was no pin)" in flat(ran.out)
    assert "ClusterCreateTime" in " ".join(ran.calls)


def test_a_creation_time_it_cannot_read_stops_in_check_time(tmp_path: Path) -> None:
    """AWS's text kept when it is no time (None): check_time refuses it, nothing is pinned or
    written to the host (it fails closed)."""
    tmp_path.mkdir(exist_ok=True)
    (tmp_path / "target-made").touch()
    (tmp_path / "instance-made").touch()
    ran = run_script(clone_script(), tmp_path, ["*CreateTime*) echo None;;"])
    assert ran.code == 1
    assert "cutover_at (15m before the clone's creation: there was no pin): 'None' is not a UTC time" \
        in flat(ran.err), ran.err
    # Line 1 within 76 cells: the time's name alone, the line above it saying which (G05).
    assert "\n\nrefused: cutover_at is not a UTC time\n\n" in ran.err, ran.err
    assert not (tmp_path / PIN).exists()
    assert not [c for c in ran.calls if c.startswith("ssm send-command")]


def test_a_stale_pin_is_refused_unless_given(tmp_path: Path) -> None:
    """A pin from a rehearsal or another day would start run where the stream no longer has the
    records, or re-read days of changes: refused, with the two ways on, as commands that run."""
    tmp_path.mkdir(exist_ok=True)
    old = stamp(datetime.now(timezone.utc) - timedelta(days=6))
    (tmp_path / PIN).write_text(old + "\n")
    ran = run_script(clone_script(), tmp_path)
    assert ran.code == 1
    # Its age in format_duration's spelling (6d alone within its first second), the retention as 168h (STYLE rule 4).
    assert re.search(rf"cutover_at {old} \(pinned by the first run\) is 6d( \d+s)? old: more than three quarters of "
                     r"the stream's retention \(168h\), likely from another attempt", flat(ran.err)), ran.err
    # The way to keep the time is the verdict's own command, the time given before ./dfr-run;
    # the other way after it, one line that runs from anywhere (the review of K5).
    assert printed_commands(ran.err) == [f"cd ~/dfr-setup && CUTOVER_AT={old} ./dfr-run clone",
                                         f"cd ~/dfr-setup && rm ./{PIN} && ./dfr-run clone"]
    assert re.search(r"\n\nrefused: cutover_at is 6d( \d+s)? old, likely from another attempt\n\n", ran.err), ran.err
    assert "next: [admin shell] to keep that time, give it on the run line:" in ran.err
    assert "or, to pin the time now instead (or the target's), delete the pin:" in flat(ran.err)
    assert problems([Command(line, "admin shell") for line in printed_commands(ran.err)]) == []
    assert printed_problems(ran.err) == []
    assert not [c for c in ran.calls if " restore-" in c or " create-" in c or " modify-" in c]
    given = run_script(clone_script(), tmp_path / "given", env={"CUTOVER_AT": old})
    assert given.code == 0, given.err


@pytest.mark.parametrize(("given", "says"), [
    ("yesterday", "'yesterday' is not a UTC time such as 2026-12-03T04:59:00Z refused: cutover_at (given with"
                  " CUTOVER_AT) is not a UTC time next: [admin shell] fix the error above"),
    ("2026-12-01 05:00:00", "is not a UTC time"),
    ("2026-13-01T05:00:00Z", "is not a UTC time"),
    ("2099-01-01T00:00:00Z", "is in the future: replication would skip the changes until then refused: cutover_at"
                             " (given with CUTOVER_AT) is in the future next: [admin shell] fix the error"),
])
def test_a_wrong_cutover_at_changes_nothing(tmp_path: Path, given: str, says: str) -> None:
    """Line 1 is a refusal that names the value (G05: refused, no "stopped before anything was
    created" for what the script itself refuses); the line above it says why."""
    ran = run_script(clone_script(), tmp_path, env={"CUTOVER_AT": given})
    assert ran.code == 1 and says in flat(ran.err)
    assert "\n\nrefused: cutover_at (given with CUTOVER_AT) is " in ran.err
    assert flat(ran.err).endswith("./dfr-run clone")
    assert not (tmp_path / PIN).exists()
    assert not [c for c in ran.calls if " restore-" in c or " create-" in c]


@pytest.mark.parametrize(("given", "says"), [
    ("2026-12-01 04:00", "RESTORE_TIME: '2026-12-01 04:00' is not a UTC time such as 2026-12-03T04:59:00Z"
                         " refused: RESTORE_TIME is not a UTC time next: [admin shell] fix RESTORE_TIME"
                         " on the run line"),
    ("2026-13-01T04:00:00Z", "RESTORE_TIME: '2026-13-01T04:00:00Z' is not a UTC time"),
    ("2099-01-01T00:00:00Z", "RESTORE_TIME: 2099-01-01T00:00:00Z is in the future: RDS restores only to a time that"
                             " has passed refused: RESTORE_TIME is in the future next: [admin shell] fix"
                             " RESTORE_TIME on the run line"),
])
def test_a_wrong_restore_time_stops_the_rds_clone_before_any_aws_call(tmp_path: Path, given: str, says: str) -> None:
    """qw18 of the benchmark review of 2026-12-09: RESTORE_TIME is checked as cutover_at is (the
    form, not ahead of this shell's clock by more than 5 minutes), right after the guard, before the
    first AWS call: AWS's own refusal came after the clone's first steps (a security group, the
    pin). Nothing was created. The verdict's run line keeps the value to correct, as the guard's
    does (UX-4 of batch A's review): without it, the line pasted as printed met the placeholder's
    refusal."""
    ran = run_script(rds_script(), tmp_path, env={"RESTORE_TIME": given})
    assert ran.code == 1 and flat(ran.err).startswith(says), ran.err
    assert "next: [admin shell] fix RESTORE_TIME on the run line, then run it again:" in flat(ran.err)
    assert flat(ran.err).replace(" \\ ", " ").endswith(f"cd ~/dfr-setup && RESTORE_TIME='{given}' ./dfr-run clone")
    assert ran.calls == [] and not (tmp_path / PIN).exists()
    # Apart from the script's first line, as a step's failure is (R-B): the guard's blank line.
    assert ran.out.endswith("\n\n") and printed_problems(ran.out + ran.err) == []


def test_a_good_restore_time_leaves_no_advice_for_a_later_stop(tmp_path: Path) -> None:
    """The run line's RESTORE_TIME is kept for its own refusal only: a step that fails after it says
    its own next:, with the clone's line as always (UX-4 of batch A's review)."""
    soon = stamp(datetime.now(timezone.utc) - timedelta(minutes=30))
    ran = run_script(rds_script(), tmp_path, [f"*Endpoint*) echo {RDS_HOST};;",
                                              '"rds restore-db-instance-to-point-in-time"*) echo nope >&2; exit 254;;'],
                     env={"RESTORE_TIME": soon})
    assert ran.code == 1 and "stopped at the restored instance: AWS refused a call" in flat(ran.err)
    assert flat(ran.err).endswith("next: [admin shell] fix the error above, then run it again: cd ~/dfr-setup &&"
                                  " ./dfr-run clone")
    assert "fix RESTORE_TIME" not in flat(ran.err) and f"RESTORE_TIME='{soon}'" not in ran.err


def test_a_restore_time_that_passed_restores_and_its_note_says_what_it_is(tmp_path: Path) -> None:
    """A RESTORE_TIME of the form, in the past (and up to 5 minutes ahead: the shell's clock may be
    a little off), goes to RDS as it is; the script's note says what it is."""
    soon = stamp(datetime.now(timezone.utc) + timedelta(minutes=3))
    ran = run_script(rds_script(), tmp_path, [f"*Endpoint*) echo {RDS_HOST};;"], env={"RESTORE_TIME": soon})
    assert ran.code == 0, ran.err
    [restore] = [c for c in ran.calls if c.startswith("rds restore-db-instance-to-point-in-time ")]
    assert f" --restore-time {soon} " in restore
    # By AWS's clock, with the one example (other11 and other13 of the benchmark review of 2026-12-09).
    assert ("# UTC by AWS's clock, such as 2026-12-03T04:59:00Z,\n# after the forward CDC's last apply\n"
            'RESTORE_TIME="${RESTORE_TIME:-' in rds_script())
    # Aurora's clone has no RESTORE_TIME, and checks none.
    assert 'check_time "$RESTORE_TIME"' not in clone_script() and "RESTORE_TIME" not in clone_script()
    assert "LatestRestorableTime" not in clone_script() and "2026-11-20" not in clone_script()


def test_the_latest_restorable_time_is_read_before_the_restore_only() -> None:
    """D4 of batch D: the check is inside the branch that restores, before the restore's call, so a
    run again after the restore is never stopped by AWS's moving clock; its read is the original
    instance's describe call, which the form already makes (no new IAM action)."""
    script = rds_script()
    branch = script.index('if [[ $TARGET_EXISTS == no ]]; then\n  LATEST=')
    read = script.index("'DBInstances[0].LatestRestorableTime'")
    assert branch < read < script.index("aws rds restore-db-instance-to-point-in-time")
    assert script.count("LatestRestorableTime") == 1
    assert 'rds_get instance "$SOURCE_INSTANCE" \'DBInstances[0].LatestRestorableTime\'' in script


@pytest.mark.parametrize("latest", ["{t}", "{t}.123000+00:00", "{t}.5Z"])
def test_a_restore_time_after_what_rds_can_restore_stops_before_the_restore(tmp_path: Path, latest: str) -> None:
    """The benchmark review of 2026-12-09, other13: a RESTORE_TIME past the instance's
    LatestRestorableTime (a few minutes behind AWS's clock) met RDS's refusal after the clone's
    first steps. Now the script says it, with its next: and the run line keeping RESTORE_TIME, and
    restores nothing. The AWS CLI's text form (a fraction, +00:00) is read as the clone's
    CUTOVER_AT is. Both times come from one clock: the restore time 30 minutes back, the latest
    one 40 (no fixed date against the real clock). It is read before the preview (G05), so line 1
    is a refusal, and the next: label fits on its line."""
    now = datetime.now(timezone.utc).replace(microsecond=0)
    wanted, can = stamp(now - timedelta(minutes=30)), stamp(now - timedelta(minutes=40))
    answer = latest.format(t=can[:-1]) if latest != "{t}" else can
    ran = run_script(rds_script(), tmp_path, [f"*LatestRestorableTime*) echo {answer};;"],
                     env={"RESTORE_TIME": wanted})
    assert ran.code == 1, ran.err
    assert (f"RESTORE_TIME {wanted} is after {can}, the latest time RDS can restore app to"
            in flat(ran.err)), ran.err
    assert "\n\nrefused: RESTORE_TIME is after the latest time RDS can restore to\n\n" in ran.err
    assert "\nnext: [admin shell] wait a few minutes, or give an earlier RESTORE_TIME:\n" in ran.err
    assert flat(ran.err).replace(" \\ ", " ").endswith(f"cd ~/dfr-setup && RESTORE_TIME='{wanted}' ./dfr-run clone")
    assert not [c for c in ran.calls if " restore-" in c or " create-db" in c]
    assert printed_problems(ran.out + ran.err) == []


@pytest.mark.parametrize("latest", ["None", "", "{after}.123000+00:00", "{same}"])
def test_a_latest_restorable_time_it_cannot_read_or_later_lets_the_restore_go_on(tmp_path: Path,
                                                                                latest: str) -> None:
    """None (a new instance's), nothing, or a time on or after RESTORE_TIME: the restore goes to RDS
    as before; a value it cannot read leaves the call to RDS's own refusal (D4)."""
    now = datetime.now(timezone.utc).replace(microsecond=0)
    wanted = stamp(now - timedelta(minutes=30))
    answer = latest.format(after=stamp(now - timedelta(minutes=20))[:-1], same=wanted)
    ran = run_script(rds_script(), tmp_path, [f"*LatestRestorableTime*) echo {answer};;",
                                              f"*Endpoint*) echo {RDS_HOST};;"], env={"RESTORE_TIME": wanted})
    assert ran.code == 0, ran.err
    [restore] = [c for c in ran.calls if c.startswith("rds restore-db-instance-to-point-in-time ")]
    assert f" --restore-time {wanted} " in restore


def test_a_restored_instance_there_already_reads_no_latest_restorable_time(tmp_path: Path) -> None:
    """A run again after the restore: the check is not made, whatever AWS's clock says now."""
    tmp_path.mkdir(exist_ok=True)
    (tmp_path / "target-made").touch()
    now = datetime.now(timezone.utc).replace(microsecond=0)
    ran = run_script(rds_script(), tmp_path, [f"*LatestRestorableTime*) echo {stamp(now - timedelta(hours=2))};;",
                                              f"*Endpoint*) echo {RDS_HOST};;"],
                     env={"RESTORE_TIME": stamp(now - timedelta(minutes=30)),
                          "CUTOVER_AT": stamp(now - timedelta(minutes=20))})
    assert ran.code == 0, ran.err
    assert not [c for c in ran.calls if "LatestRestorableTime" in c or " restore-" in c]


@pytest.mark.parametrize("snapshot", [False, True])
def test_the_rds_clone_checks_restore_time_in_snapshot_mode_too(tmp_path: Path, snapshot: bool) -> None:
    """In snapshot mode the clone pins no cutover_at, but an RDS restore still takes RESTORE_TIME:
    check_time is there for it (it came with the pin's lines only)."""
    cfg = clone_config(platform="rds", host=RDS_HOST)
    if snapshot:
        cfg = cfg.model_copy(update={"baseline": cfg.baseline.model_copy(update={"mode": "snapshot"})})
    script = rds_script(cfg)
    assert script.count("check_time() {") == 1 and ('check_time "$CUTOVER_AT"' in script) != snapshot
    ran = run_script(script, tmp_path, env={"RESTORE_TIME": "yesterday"})
    assert ran.code == 1 and "RESTORE_TIME: 'yesterday' is not a UTC time" in flat(ran.err) and ran.calls == []
    # Aurora in snapshot mode: no time to check, no helper.
    aurora = clone_config()
    aurora = aurora.model_copy(update={"baseline": aurora.baseline.model_copy(update={"mode": "snapshot"})})
    assert "check_time" not in clone_script(aurora)


SKEWED = ("An error occurred (InvalidSignatureException) when calling the DescribeDBClusters operation: Signature "
          "expired: 20261211T094100Z is now earlier than 20261211T094600Z (20261211T095100Z - 5 min.)")
AHEAD = ("An error occurred (InvalidSignatureException) when calling the DescribeDBClusters operation: Signature "
         "not yet current: 20261211T100000Z is still later than 20261211T095500Z (20261211T095000Z + 5 min.)")


@pytest.mark.parametrize("answer", [SKEWED, AHEAD])
def test_a_clock_aws_refuses_is_named_with_the_time_it_reads(tmp_path: Path, answer: str) -> None:
    """The benchmark review of 2026-12-09, rank 12 (3): a shell clock more than 5 minutes off made
    AWS refuse every call ("Signature expired" or "not yet current"), and the verdict said "fix the
    error above". Now line 1 says the clock is off, with the time it reads glued to its UTC, and
    next: to set it right (G04)."""
    ran = run_script(clone_script(), tmp_path, [f'*DBClusterIdentifier*) echo "{answer}" >&2; exit 254;;'])
    assert ran.code == 1 and answer in flat(ran.err)
    found = re.search(r"stopped before anything was created: this shell's clock is off \(it reads (\d\d:\d\d) UTC\)"
                      r" next: \[admin shell\] set this shell's clock right, then run it again:", flat(ran.err))
    assert found, ran.err
    now = datetime.now(timezone.utc)
    assert found[1] in {(now + timedelta(minutes=k)).strftime("%H:%M") for k in (-1, 0, 1)}, found[1]
    # The time and its UTC on one line, never parted by the wrap (_CITE_GLUE).
    assert [line for line in ran.err.splitlines() if found[1] in line][0].count(f"(it reads {found[1]} UTC)") == 1
    # Expired credentials keep their own advice (RENEW), and any other error the default.
    renew = run_script(clone_script(), tmp_path / "renew", [f"*DBClusterIdentifier*) {refused('ExpiredToken')};;"])
    assert ("this shell's AWS credentials expired next: [admin shell] renew this shell's AWS credentials"
            in flat(renew.err)) and "clock" not in renew.err
    other = run_script(clone_script(), tmp_path / "other", [f"*DBClusterIdentifier*) {refused('Throttling')};;"])
    assert ("AWS refused a call (Throttling) next: [admin shell] fix the error above, then run it again"
            in flat(other.err)) and "clock" not in other.err


def test_every_script_with_a_verdict_names_a_clock_aws_refuses() -> None:
    """The clock arm is creds', which end asks, so every admin script that ends with a verdict has
    it: the preparation, the clone, the stream and the teardown; exactly the review's pattern."""
    from dsql_fallback_replicator.cli import setup_forms
    from .test_setup_forms import record

    cfg = clone_config()
    arm = f"  if grep -sqE '{setup_cmd.CLOCK}' dfr-aws.err; then CAUSE=\"this shell's clock is off"
    assert setup_cmd.CLOCK == "ignature (expired|not yet)"
    for script in (setup_cmd.render_cli(cfg, SERVICE_CONFIG, role="dfr-host"), clone_script(),
                   setup_forms.render_stream(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE),
                   setup_forms.render_teardown(cfg, SERVICE_CONFIG, record=record())):
        assert script.count(arm) == 1


def test_an_rds_restore_pins_cutover_at_too(tmp_path: Path) -> None:
    ran = run_script(rds_script(), tmp_path, [f"*Endpoint*) echo {RDS_HOST};;"])
    assert ran.code == 0, ran.err
    restore = [i for i, c in enumerate(ran.calls) if c.startswith("rds restore-db-instance-to-point-in-time ")]
    assert restore and (tmp_path / PIN).exists()
    assert host_values(ran)["baseline.cutover_at"] == pinned(tmp_path)
    # Run again without the pin, once the instance is there (the review of batch D, D-SAFE-2): the
    # earlier of 15 minutes before its creation (after the first run's pin, which came just before
    # the restore was asked for) and this run's RESTORE_TIME, which nothing ties to the restore that
    # made it: a later one never moves the pin past the first run's. Times from the test's clock.
    (tmp_path / PIN).unlink()
    created = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=10)
    made = [f"*InstanceCreateTime*) echo {created.isoformat()};;", f"*Endpoint*) echo {RDS_HOST};;"]
    for restored, wanted in ((created - timedelta(minutes=5), created - timedelta(minutes=15)),
                             (created - timedelta(minutes=30), created - timedelta(minutes=30))):
        again = run_script(rds_script(), tmp_path, made, env={"RESTORE_TIME": stamp(restored)})
        assert again.code == 0, again.err
        assert host_values(again)["baseline.cutover_at"] == stamp(wanted) == pinned(tmp_path)
        assert (f"cutover_at {stamp(wanted)} (15m before the target's creation, or RESTORE_TIME if earlier: there "
                "was no pin)") in flat(again.out)
        (tmp_path / PIN).unlink()


def test_an_rds_instance_still_creating_without_a_pin_stops_until_it_has_a_creation_time(tmp_path: Path) -> None:
    """RDS gives an instance its creation time only once it is available. Without the pin, this
    run's RESTORE_TIME is no bound on the first run's pin (D-SAFE-2): it stops, changing nothing,
    until the instance is available or the first run's time is given with CUTOVER_AT."""
    restored = stamp(datetime.now(timezone.utc) - timedelta(minutes=20))
    creating = ["*SecretStatus*) printf 'available\\tactive\\n';;",
                "*DBInstanceStatus*) if [ -e up ]; then echo available; else touch up; echo creating; fi;;",
                "*CreateTime*) echo None;;",
                f"*Endpoint*) echo {RDS_HOST};;"]
    ran = run_script(rds_script(), tmp_path, creating, env={"RESTORE_TIME": restored})
    assert ran.code == 0, ran.err
    first = pinned(tmp_path)
    # The pin lost while the instance is being created.
    (tmp_path / PIN).unlink()
    (tmp_path / "up").unlink()
    again = run_script(rds_script(), tmp_path, creating, env={"RESTORE_TIME": restored})
    assert again.code == 1, again.err
    assert "app-fallback has no creation time until it is available, and there was no pin" in flat(again.err)
    assert ("next: [admin shell] once it is available, run it again, or give the first run's time with"
            " CUTOVER_AT:") in flat(again.err)
    assert not (tmp_path / PIN).exists()
    assert not [c for c in again.calls[len(ran.calls):] if " restore-" in c or " create-" in c or "ssm send" in c]
    # The first run's time given: it goes on with it.
    given = run_script(rds_script(), tmp_path, creating, env={"RESTORE_TIME": restored, "CUTOVER_AT": first})
    assert given.code == 0, given.err
    assert host_values(given)["baseline.cutover_at"] == first == pinned(tmp_path)


OWNER = '*"].Value|[0] --output"*)'
MUTATING = (" restore-", " create-", " modify-", "add-tags", "authorize-", "ssm send-command", "put-role-policy")


@pytest.mark.parametrize("platform", ["aurora", "rds"])
@pytest.mark.parametrize("tag", ["None", "someone-else"])
def test_a_target_there_already_that_is_not_dfr_s_is_never_changed(tmp_path: Path, platform: str, tag: str) -> None:
    """The review of batch D, D-SAFE-3: a name chosen for a rehearsal may be someone else's. A
    target there already without dfr's tag (dfr:fallback-of=<the original>) stops the script
    before it pins, tags, changes or adds anything to it; the run line keeps the variable to give."""
    variable = "FALLBACK_INSTANCE" if platform == "rds" else "FALLBACK_CLUSTER"
    script = rds_script() if platform == "rds" else clone_script()
    (tmp_path / "target-made").touch()
    ran = run_script(script, tmp_path, [f"{OWNER} echo {tag};;", f"*Endpoint*) echo {RDS_HOST};;"])
    assert ran.code == 1, ran.err
    assert ("app-fallback is there already and is not dfr's: it is not tagged dfr:fallback-of=app; nothing of it "
            "was changed") in flat(ran.err)
    assert f"next: [admin shell] give {variable} a new name, then run it again:" in ran.err
    assert f"cd ~/dfr-setup && {variable}='<new-name>' ./dfr-run clone" in printed_commands(ran.err)
    # Pasted as printed, guard refuses the placeholder before any AWS call.
    pasted = run_script(script, tmp_path / "pasted", env={variable: "<new-name>"})
    assert pasted.code == 1 and pasted.calls == [], pasted.err
    assert not [c for c in ran.calls if any(word in c for word in MUTATING)], ran.calls
    assert not (tmp_path / PIN).exists()


def test_a_long_name_s_refusal_keeps_line_1_within_76_cells(tmp_path: Path) -> None:
    """Line 1 never wraps (G05): a target name too long for it, there already and not dfr's, is
    named by its variable there (the one next: gives a new value), and whole on the line above."""
    long = "f" * 60
    (tmp_path / "target-made").touch()
    ran = run_script(clone_script(), tmp_path, [f"{OWNER} echo None;;"], env={"FALLBACK_CLUSTER": long})
    assert ran.code == 1, ran.err
    assert f"{long} is there already and is not dfr's" in flat(ran.err)
    assert "\n\nrefused: FALLBACK_CLUSTER is there already and is not dfr's\n\n" in ran.err, ran.err
    assert not [c for c in ran.calls if any(word in c for word in MUTATING)], ran.calls


@pytest.mark.parametrize("platform", ["aurora", "rds"])
def test_the_target_is_tagged_dfr_s_when_it_is_asked_for(tmp_path: Path, platform: str) -> None:
    """The tag is on the restore itself, so that a run again, in this admin shell or another, finds
    the target dfr's from its first moment; and a run again over it goes on."""
    script = rds_script() if platform == "rds" else clone_script()
    cases = [f"*Endpoint*) echo {RDS_HOST};;"] if platform == "rds" else []
    ran = run_script(script, tmp_path, cases)
    assert ran.code == 0, ran.err
    [restore] = [c for c in ran.calls if c.startswith("rds restore-db-")]
    assert "--tags Key=dfr:fallback-of,Value=app " in restore and "--deletion-protection" in restore
    again = run_script(script, tmp_path, cases)
    assert again.code == 0, again.err
    assert not [c for c in again.calls[len(ran.calls):] if c.startswith("rds restore-db-")]


def test_a_rehearsal_s_stale_pin_names_its_own_script(tmp_path: Path) -> None:
    rehearsal = "/etc/dsql-fallback-replicator/rehearsal.yaml"
    old = stamp(datetime.now(timezone.utc) - timedelta(days=6))
    (tmp_path / PIN).write_text(old + "\n")
    ran = run_script(clone_script(label=rehearsal), tmp_path, name="dfr-clone-rehearsal.sh")
    assert ran.code == 1
    assert f"cd ~/dfr-setup && CUTOVER_AT={old} ./dfr-run clone-rehearsal" in printed_commands(ran.err)


def test_the_pin_of_a_clone_that_no_longer_exists_is_not_used(tmp_path: Path) -> None:
    """Finding 33: the pin of a clone that was deleted stayed in ~/dfr-setup, and a new clone of the
    same name days later got the deleted one's cutover_at. A pin marked made, with no target, is
    discarded: the new clone gets a time of its own."""
    tmp_path.mkdir(exist_ok=True)
    old = stamp(datetime.now(timezone.utc) - timedelta(days=2))
    (tmp_path / PIN).write_text(f"{old}\nmade\n")
    ran = run_script(clone_script(), tmp_path)
    assert ran.code == 0, ran.err
    assert f"· the pin {old} is of a clone that is gone: not used" in flat(ran.out)
    now = host_values(ran)["baseline.cutover_at"]
    assert now != old and pinned(tmp_path) == now
    assert f"cutover_at {now} (now, before the target is created)" in flat(ran.out)
    assert ran.file(PIN) == f"{now}\nmade\n"


def test_a_first_run_s_pin_without_a_clone_is_kept(tmp_path: Path) -> None:
    """A first run that stopped before the clone was asked for (expired credentials at the restore)
    left a pin without the mark: the application may write to DSQL since, so it stays."""
    tmp_path.mkdir(exist_ok=True)
    earlier = stamp(datetime.now(timezone.utc) - timedelta(hours=2))
    (tmp_path / PIN).write_text(earlier + "\n")
    ran = run_script(clone_script(), tmp_path)
    assert ran.code == 0, ran.err
    assert host_values(ran)["baseline.cutover_at"] == earlier
    assert "is of a clone that is gone" not in ran.out
    assert ran.file(PIN) == f"{earlier}\nmade\n"


def test_a_marked_pin_with_its_clone_there_is_kept(tmp_path: Path) -> None:
    tmp_path.mkdir(exist_ok=True)
    for made in ("target-made", "instance-made"):
        (tmp_path / made).touch()
    earlier = stamp(datetime.now(timezone.utc) - timedelta(hours=1))
    (tmp_path / PIN).write_text(f"{earlier}\nmade\n")
    ran = run_script(clone_script(), tmp_path)
    assert ran.code == 0, ran.err
    assert host_values(ran)["baseline.cutover_at"] == earlier and "gone" not in ran.out


@pytest.mark.parametrize("shell_name", ["bash", "zsh"])
def test_the_cutover_at_line_runs_as_printed(tmp_path: Path, shell_name: str) -> None:
    """The line the script prints for a stale pin runs from zsh on a Mac and bash in CloudShell,
    and gives the script the time (dfr-run passes it on)."""
    shell = shutil.which(shell_name)
    if shell is None:
        pytest.skip(f"{shell_name} is not installed")
    old = stamp(datetime.now(timezone.utc) - timedelta(days=6))
    (tmp_path / PIN).write_text(old + "\n")
    ran = run_script(clone_script(), tmp_path)
    [line, other] = printed_commands(ran.err)
    home = tmp_path / "home"
    (home / "dfr-setup").mkdir(parents=True)
    (home / "dfr-setup" / "dfr-run").write_text('#!/bin/sh\necho "$1 ${CUTOVER_AT:-}"; exit 3\n')
    (home / "dfr-setup" / "dfr-run").chmod(0o755)
    done = subprocess.run([shell, "-c", line], capture_output=True, text=True, timeout=30,
                          env={**os.environ, "HOME": str(home)})
    assert done.returncode == 3 and done.stdout == f"clone {old}\n"
    # The other way deletes the pin there and runs it again, without the time.
    (home / "dfr-setup" / PIN).write_text(old + "\n")
    done = subprocess.run([shell, "-c", other], capture_output=True, text=True, timeout=30,
                          env={k: v for k, v in {**os.environ, "HOME": str(home)}.items() if k != "CUTOVER_AT"})
    assert done.returncode == 3 and done.stdout == "clone \n" and not (home / "dfr-setup" / PIN).exists()


# --------------------------------------------------------------------------- "could not ask" is not "no"


@pytest.mark.parametrize("code", setup_cmd.NOT_FOUND_CODES)
def test_exists_takes_only_a_not_found_answer_for_absent(tmp_path: Path, code: str) -> None:
    helper = "\n".join(setup_cmd._helper_lines())
    probe = f"set -euo pipefail\n{helper}\nif exists rds describe-x; then echo present; else echo absent; fi\n"
    ran = run_script(probe, tmp_path, [f"*describe-x*) {not_found(code)};;"], defaults=(), name="probe.sh")
    assert (ran.code, ran.out) == (0, "absent\n"), ran.err


@pytest.mark.parametrize("code", ["AccessDenied", "ExpiredToken", "ThrottlingException", "RequestExpired"])
def test_exists_stops_on_any_other_error(tmp_path: Path, code: str) -> None:
    helper = "\n".join(setup_cmd._helper_lines())
    probe = f"set -euo pipefail\n{helper}\nif exists rds describe-x; then echo present; else echo absent; fi\n"
    ran = run_script(probe, tmp_path, [f"*describe-x*) {refused(code)};;"], defaults=(), name="probe.sh")
    assert ran.code == 1 and ran.out == ""
    # The step, then AWS's answer under it (the verdict and its run line are the script's, at its end).
    assert ran.err.startswith(f"  ✗ could not ask AWS about it (this step changed nothing):\n"
                              f"    An error occurred ({code})"), ran.err


def test_the_clone_script_creates_nothing_when_it_cannot_ask(tmp_path: Path) -> None:
    ran = run_script(clone_script(), tmp_path, [f"*DBClusterIdentifier*) {refused('ExpiredToken')};;"])
    assert ran.code == 1 and "✗ could not ask AWS about app-fallback (this step changed nothing):" in ran.err
    # Expired credentials: line 1 says so and that nothing was created; the next step renews them.
    assert ("stopped before anything was created: this shell's AWS credentials expired next: [admin shell] renew"
            " this shell's AWS credentials, then run it again:") in flat(ran.err)
    assert not [c for c in ran.calls if " restore-" in c or " create-" in c]
    assert not (tmp_path / PIN).exists()


def test_the_preparation_creates_nothing_when_it_cannot_ask(tmp_path: Path) -> None:
    cfg = clone_config()
    script = setup_cmd.render_cli(cfg, SERVICE_CONFIG, role="dfr-host")
    ran = run_script(script, tmp_path, [f'"kinesis describe-stream-summary --stream-name dfr-cdc --region '
                                        f'ap-northeast-2") {refused("ExpiredToken")};;'], name="dfr-prepare.sh")
    assert ran.code == 1 and "✗ could not ask AWS about dfr-cdc (this step changed nothing):" in ran.err
    # Line 1, then what is in place and left (G04-prepare-failed): nothing yet, every kind.
    assert ("stopped at the Kinesis stream: this shell's AWS credentials expired done nothing yet to do Kinesis"
            " stream, CDC role, CDC stream, host policy, parameter group next: [admin shell] renew this shell's"
            " AWS credentials, then run it again:") in flat(ran.err)
    assert "done:" not in ran.out
    assert not [c for c in ran.calls if " create-" in c]


@pytest.mark.parametrize("what", ["kinesis", "cdc"])
def test_a_create_aws_refuses_is_the_step_s_cross_with_its_answer_under_it(tmp_path: Path, what: str) -> None:
    """The Kinesis stream's create-stream, and the CDC stream's but for the role not yet passed on,
    stop as exists does: the step's ✗, AWS's answer once under it (ADM-04, F13; the review of K5),
    then line 1 with AWS's code (G04-prepare-failed)."""
    if what == "kinesis":
        case = f'*"kinesis create-stream"*) {refused("LimitExceededException")};;'
        step, at = "  ✗ the Kinesis stream dfr-cdc was not created:", "at the Kinesis stream: AWS refused a call" \
            " (LimitExceededException)"
    else:
        case = f'*"dsql create-stream"*) {refused("ValidationException")};;'
        step, at = "  ✗ the CDC stream was not created:", "at the CDC stream: AWS refused a call (ValidationException)"
    ran = prepare(tmp_path, [case])
    assert ran.code == 1
    said = ran.err.splitlines()
    assert said[said.index(step) + 1].startswith("    An error occurred ("), ran.err
    assert ran.err.count("An error occurred") == 1
    assert f"stopped {at}" in flat(ran.err)
    assert flat(ran.err).endswith("next: [admin shell] fix the error above, then run it again: cd ~/dfr-setup &&"
                                  " ./dfr-run prepare")
    assert printed_problems(ran.err) == []


def prepare(directory: Path, cases: tuple[str, ...] | list[str] = (), cfg: ReplicatorConfig | None = None,
            label: str = SERVICE_CONFIG, env: Optional[dict[str, str]] = None, **kwargs: Any) -> Ran:
    """The preparation script (dfr setup on the host) run in an account that has nothing yet."""
    kwargs.setdefault("instance_id", INSTANCE)
    script = setup_cmd.render_cli(cfg or clone_config(), label, role="dfr-host", **kwargs)
    return run_script(script.replace("sleep 20", "sleep 0"), directory, [*cases, *PREPARE], name="dfr-prepare.sh",
                      env=env)


# An existing CDC stream into the Kinesis stream, with the role an earlier preparation gave it.
def _existing_stream(role: str = "dfr-dsql-cdc", state: str = "ACTIVE", why: str = "None") -> list[str]:
    return ['"dsql list-streams"*) echo cdc-old;;',
            f"*targetDefinition.kinesis.streamArn*) printf '{KINESIS}\\t{state}\\t"
            f"arn:aws:iam::111122223333:role/{role}\\t{why}\\n';;",
            '"iam get-role --role-name dfr-dsql-cdc") echo r;;']


def test_the_preparation_fails_when_the_cdc_stream_is_not_active_in_time(tmp_path: Path) -> None:
    """It printed "Preparation done" with the CDC stream still CREATING. AWS goes on creating it:
    it counts as done, as after a stop, not under to do (the 2026-12-19 retest, problem 19)."""
    cfg = clone_config()
    script = setup_cmd.render_cli(cfg, SERVICE_CONFIG, role="dfr-host").replace("wait_until 10 ", "wait_until 1 ")
    ran = run_script(script, tmp_path, ['*"--query status"*) echo CREATING;;', *PREPARE], name="dfr-prepare.sh")
    assert ran.code == 1
    assert re.search(r"^the CDC stream cdc-new is still CREATING after \d+s: nothing failed\n\n"
                     r"waiting: AWS is still creating the CDC stream \(\d+s\)\n"
                     r"  done   Kinesis stream, CDC role; AWS goes on creating the CDC stream\n"
                     r"  to do  host policy, parameter group\n\n"
                     r"next: \[admin shell\] run it again to go on waiting:\n"
                     r"    cd ~/dfr-setup && \./dfr-run prepare\n$", ran.err), ran.err
    assert "done:" not in ran.out


def test_the_preparation_ends_with_its_verdict(tmp_path: Path) -> None:
    ran = prepare(tmp_path)
    assert ran.code == 0, ran.err
    # Line 1 says it is done (G04-prepare-done), then the next step, dfr-run's (S24): it gets the
    # clone's script, shows it, then asks; next: says when, with the condition the host's next
    # says too (re-test Q-27). A blank line before each (R-B).
    assert ran.out.splitlines()[-5:] == [
        "",
        "done: 5 AWS resources are created",
        "",
        "next: [admin shell] once the migration's replication has stopped:",
        "    cd ~/dfr-setup && ./dfr-run clone"]
    assert "--yes" not in ran.out


def test_a_rehearsal_s_preparation_names_its_own_clone_and_the_runbook(tmp_path: Path) -> None:
    """Re-test Q-27: a rehearsal's clone is made once its CDC stream is ACTIVE, before the cut over
    (runbook, Rehearsal before the cut over), so its next: says neither the cut over day nor the
    migration's replication; its run line names the rehearsal's own clone script."""
    ran = prepare(tmp_path, label=LONG_PATH)
    assert ran.code == 0, ran.err
    stem = Path(LONG_PATH).stem
    assert ran.out.splitlines()[-8:] == [
        "",
        "done: 5 AWS resources are created",
        "",
        "next: [admin shell] create the rehearsal clone:",
        "  -- copy from here: 2 lines -----------------------------------------------",
        "    cd ~/dfr-setup && ./dfr-run \\",
        f"      clone-{stem}",
        "  -- to here ---------------------------------------------------------------"]
    assert "cut over day" not in ran.out and "replication has stopped" not in ran.out
    assert printed_problems(ran.out) == []


# --------------------------------------------------------------------------- the host's step (item 1)


def test_the_host_gets_one_dfr_config_set_through_session_manager(tmp_path: Path) -> None:
    """The sed/awk edit of config.yaml, its backup and its restore, and dfr-host-config.sh, are
    gone: the host writes config.d/50-clone.yaml itself, and checks every value is in effect."""
    ran = run_script(clone_script(), tmp_path)
    assert ran.code == 0, ran.err
    assert ("ssm send-command --region ap-northeast-2 --instance-ids i-0123456789abcdef0 --comment "
            "dsql-fallback-replicator: the clone in the configuration --document-name AWS-RunShellScript "
            "--parameters file://dfr-host-config.json") in "\n".join(ran.calls)
    values = host_values(ran)
    assert values == {"target.host": HOST, "target.credentials.secret_arn": CLONE_SECRET,
                      "baseline.start": "at-timestamp", "baseline.cutover_at": pinned(tmp_path)}
    assert not (tmp_path / "dfr-host-config.sh").exists()
    # Every value is single-quoted: no shell expands the ! of rds!cluster.
    assert f"'target.credentials.secret_arn={CLONE_SECRET}'" in ran.host_command()
    # The rendered host command parses as the wrapper passes it on (D108); a script runs it, so it
    # carries --yes (S6: no terminal through Session Manager).
    assert problems([Command(ran.host_command().replace("/usr/local/bin/dfr", "dfr", 1), confirmed=True)]) == []
    args = parse_args([SERVICE_CONFIG, *shlex.split(ran.host_command())[1:]])
    assert args.by == "setup-clone" and args.yes
    assert "✓ written to the host's config.d/50-clone.yaml: target.host, target.credentials.secret_arn, " \
           "baseline.start, baseline.cutover_at" in flat(ran.out)


@pytest.mark.parametrize("label", [SERVICE_CONFIG, "/etc/dsql-fallback-replicator/rehearsal.yaml"])
def test_the_clone_script_gives_yes_only_to_session_manager(label: str) -> None:
    """S6: the host has no terminal through Session Manager, so its dfr config set gets --yes; the
    line listed for a person when Session Manager is down shows and asks (S4). Six characters of
    the clone's budget (S25). The other --yes lines are the preview's own (G05: dfr-run's --yes,
    and the dry run's run line)."""
    script = clone_script(label=label)
    [line] = [line for line in script.splitlines() if "--yes" in line and "REMOTE" in line]
    assert [line for line in script.splitlines() if "--yes" in line and "REMOTE" not in line] == [
        '    AGAIN="$RUN_NAME --yes${DFR_LOCAL:+ --local}"; show echo; show say "" "" "$LABEL"; show blk "$(again)"; exit 2',
        '    [[ -z $SCREEN ]] || echo "Type yes $Q (Enter cancels): yes (--yes)"']
    assert line.startswith("printf '{\"commands\": [\"%s\"]}\\n' \"$(printf '%s' \"${REMOTE[*]} --yes\"")
    assert line.endswith("> dfr-host-config.json")


@pytest.mark.parametrize("shell_name", ["bash", "zsh"])
def test_the_host_command_keeps_each_value_whole(tmp_path: Path, shell_name: str) -> None:
    """Session Manager runs it under sh; pasted, bash and zsh run it: a value holding ! (rds!cluster)
    reaches dfr as it is, history expansion or not."""
    shell = shutil.which(shell_name)
    if shell is None:
        pytest.skip(f"{shell_name} is not installed")
    ran = run_script(clone_script(), tmp_path)
    assert ran.code == 0, ran.err
    line = ran.host_command().replace("/usr/local/bin/dfr", "printf '%s\\n'", 1)
    done = subprocess.run([shell, "-c", line], capture_output=True, text=True, timeout=30, cwd=tmp_path)
    words = done.stdout.splitlines()
    assert words[:4] == ["config", "set", "--by", "setup-clone"], done.stderr
    assert f"target.credentials.secret_arn={CLONE_SECRET}" in words


def test_without_session_manager_the_operator_gets_the_command_without_sudo(tmp_path: Path) -> None:
    """The wrapper runs dfr config set as root (D7): a sudo in front would be one too many. The
    line is wrapped at 76 columns and runs as printed under sh (OP23)."""
    ran = run_script(clone_script(), tmp_path, ["*describe-instance-information*) echo ConnectionLost;;"])
    assert ran.code == 1
    assert "· the host is not online in Session Manager (ConnectionLost): its steps are listed at the end" \
        in flat(ran.out)
    assert not [c for c in ran.calls if c.startswith(("ssm send-command", "ec2 "))]
    # The step's own line ends in no dangling colon: its commands are in the list at the end.
    steps = flat(ran.out[:ran.out.index("clone created;")])
    assert "! the host's configuration: not written (Session Manager: ConnectionLost): item 2 at the end" in steps
    assert not [c for c in printed_commands(ran.out[:ran.out.index("clone created;")]) if c.startswith("dfr ")]
    listed = needs(ran)
    commands = printed_commands(listed)
    setter = next(c for c in commands if c.startswith("dfr config set"))
    assert setter.startswith("dfr config set --by setup-clone 'target.host=") and "sudo" not in setter
    # A person's line: no --yes (S4, S6), so dfr config set shows the change and asks.
    assert "--yes" not in setter and commands[-1] == "dfr start"
    assert problems([Command(c) for c in commands if c.startswith("dfr ")]) == []
    assert printed_problems(ran.out) == []
    # Pasted under sh, the wrapped lines are one command with each value whole.
    block = listed[listed.index("    dfr config set"):listed.index("    dfr start")]
    sh = shutil.which("sh")
    assert sh is not None
    done = subprocess.run([sh, "-c", "dfr() { printf '%s\\n' \"$@\"; }\n" + block], capture_output=True, text=True,
                          timeout=30)
    assert done.stdout.splitlines()[:4] == ["config", "set", "--by", "setup-clone"], done.stderr
    assert f"target.credentials.secret_arn={CLONE_SECRET}" in done.stdout.splitlines()
    assert "clone created; 2 items need you:" in ran.out


def test_a_rehearsal_s_host_step_names_its_own_file(tmp_path: Path) -> None:
    """A rehearsal's script, printed from rehearsal.yaml on the host, wrote the production
    config.yaml: its secret became the rehearsal clone's, and its baseline the rehearsal time."""
    rehearsal = "/etc/dsql-fallback-replicator/rehearsal.yaml"
    script = clone_script(label=rehearsal)
    sent = run_script(script, tmp_path / "sent", name="dfr-clone-rehearsal.sh")
    assert sent.code == 0, sent.err
    assert shlex.split(sent.host_command())[:4] == [BINARY, rehearsal, "config", "set"]
    # Without Session Manager the operator runs the same, as root: the wrapper takes no other file.
    left = run_script(script, tmp_path / "left", ["*describe-instance-information*) echo ConnectionLost;;"],
                      name="dfr-clone-rehearsal.sh")
    assert left.code == 1
    setter = next(c for c in printed_commands(needs(left)) if " config set " in c)
    assert setter.startswith(f"sudo {BINARY} {rehearsal} config set --by setup-clone 'target.host=")
    assert "--yes" not in setter and shlex.split(sent.host_command())[-1] == "--yes"
    # Its pin is the rehearsal clone's: the production clone's first run pins a time of its own.
    assert 'PIN="$(dirname "$0")/dfr-clone.${FALLBACK_CLUSTER}.cutover_at"' in script
    # Off the host the script names the service's configuration.
    assert "REMOTE=(/usr/local/bin/dfr " in setup_cmd.render(clone_config(), "clone", "rehearsal.yaml")


@pytest.mark.parametrize("remedy", ["dfr config set target.host=", "dfr config unset target.host"])
def test_a_refusal_on_the_host_is_an_item_with_its_command(tmp_path: Path, remedy: str) -> None:
    """dfr config set refuses a value a later layer overrides (D11): the item names the host's
    reason and the command that takes the override out, in the syntax the host prints it (S17's
    KEY=, or the older unset)."""
    error = ("error: target.host is not in effect: config.d/90-local.yaml sets it and comes later\\n"
             f"  next: take it out of 90-local.yaml, then write it again:\\n    {remedy}")
    ran = run_script(clone_script(), tmp_path, [
        '*"--query Status "*) if [ -e reached ]; then echo Failed; else touch reached; echo Success; fi;;',
        f'*"--query StandardErrorContent"*) if [ -e reached ]; then printf "{error}\\n"; fi;;'])
    assert ran.code == 1
    assert "1. the host did not take its configuration: target.host is not in effect: config.d/90-local.yaml " \
           "sets it and comes later → [host] take that value out, then run this script again:" in flat(needs(ran))
    assert printed_commands(needs(ran)) == [remedy]
    assert "clone created; 1 item needs you:" in ran.out


def test_a_failed_host_configuration_shows_its_error_and_exits_1(tmp_path: Path) -> None:
    ran = run_script(clone_script(), tmp_path, [
        '*"--query Status "*) if [ -e reached ]; then echo Failed; else touch reached; echo Success; fi;;',
        '*"--query StandardErrorContent"*) if [ -e reached ]; then echo "dfr: configuration error"; fi;;'])
    assert ran.code == 1
    assert "dfr: configuration error" in ran.err
    assert "1. the host's configuration: not written (Session Manager: Failed; the host's error is above): fix " \
           "it, then run this script again" in flat(needs(ran))


def test_the_host_gets_the_clone_s_endpoint(tmp_path: Path) -> None:
    """The drop-in takes target.host from the clone itself: the endpoint the configuration had
    named needs no edit by hand (item 2)."""
    other = "app-other.cluster-abc.ap-northeast-2.rds.amazonaws.com"
    ran = run_script(clone_script(), tmp_path, [f"*Endpoint*) echo {other};;"])
    assert ran.code == 0, ran.err
    assert host_values(ran)["target.host"] == other
    assert "sudoedit" not in ran.out


def _snapshot() -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({**clone_config().model_dump(mode="json", exclude_none=True),
                                            "baseline": {"mode": "snapshot"}})


def test_a_snapshot_baseline_gets_no_cutover_at() -> None:
    script = clone_script(_snapshot())
    assert "PIN=" not in script and "baseline.cutover_at" not in script.split("SET=(", 1)[1]
    assert "baseline.mode is snapshot: the host gets no cutover_at" in script


def test_a_snapshot_baseline_run(tmp_path: Path) -> None:
    ran = run_script(clone_script(_snapshot()), tmp_path)
    assert ran.code == 0, ran.err
    assert set(host_values(ran)) == {"target.host", "target.credentials.secret_arn"}
    assert "· baseline.mode is snapshot: the host gets no cutover_at" in flat(ran.out)
    assert not (tmp_path / PIN).exists()


# --------------------------------------------------------------------------- the target's policy, secrets


def test_the_clone_gets_a_master_secret_of_its_own(tmp_path: Path) -> None:
    """The guide used the original's RDS-managed master secret for the clone. RDS rotates that
    secret's cluster only (every 7 days by default): after the first rotation the clone kept the
    old password and run could no longer connect. The script has RDS manage the clone's master
    password, grants that secret in the host's target policy, and gives it to the host."""
    ran = run_script(clone_script(), tmp_path, env={"CUTOVER_AT": "2026-12-01T05:00:00Z"})
    assert ran.code == 0, ran.err
    calls = "\n".join(ran.calls)
    assert "--db-subnet-group-name app-subnets --vpc-security-group-ids sg-1 sg-2" in calls
    assert "modify-db-cluster --db-cluster-identifier app-fallback --manage-master-user-password" in calls
    policy = json.loads(ran.file("dfr-target-policy.json"))
    assert policy == {"Version": "2012-10-17", "Statement": [
        {"Sid": "TargetSecrets", "Effect": "Allow", "Action": ["secretsmanager:GetSecretValue"],
         "Resource": [CLONE_SECRET]}]}
    put = [c for c in ran.calls if c.startswith("iam put-role-policy")]
    assert put == [f"iam put-role-policy --role-name dfr-host --policy-name {NAMES.target_policy} "
                   "--policy-document file://dfr-target-policy.json"]
    assert host_values(ran)["target.credentials.secret_arn"] == CLONE_SECRET


def test_the_clone_s_secret_is_read_once_it_is_active(tmp_path: Path) -> None:
    """Right after --manage-master-user-password the clone is still available, and RDS may not name
    the new secret yet: read then, None went into the host's policy and its configuration."""
    ran = run_script(clone_script(), tmp_path, [
        f'*"-identifier app "*MasterUserSecret*) echo {ORIGINAL_SECRET};;',
        "*SecretStatus*) if [ -e asked ]; then touch active; printf 'available\\tactive\\n'; "
        "else touch asked; printf 'available\\tNone\\n'; fi;;",
        f"*MasterUserSecret.SecretArn*) if [ -e active ]; then echo {CLONE_SECRET}; else echo None; fi;;"])
    assert ran.code == 0, ran.err
    assert json.loads(ran.file("dfr-target-policy.json"))["Statement"][0]["Resource"] == [CLONE_SECRET]
    assert host_values(ran)["target.credentials.secret_arn"] == CLONE_SECRET


def test_a_dedicated_account_secret_stays(tmp_path: Path) -> None:
    """_own_secret swapped any single account's secret for the clone's admin user secret."""
    cfg = clone_config(credentials={"secret_arn": DEDICATED_SECRET})
    ran = run_script(clone_script(cfg), tmp_path)
    assert ran.code == 0, ran.err
    assert not [c for c in ran.calls if "--manage-master-user-password" in c]
    assert "· the configuration's secrets stay: none is RDS-managed" in flat(ran.out)
    assert json.loads(ran.file("dfr-target-policy.json"))["Statement"][0]["Resource"] == [DEDICATED_SECRET]
    assert set(host_values(ran)) == {"target.host", "baseline.start", "baseline.cutover_at"}


def test_only_the_credential_with_the_original_master_secret_gets_the_clone_secret(tmp_path: Path) -> None:
    cfg = clone_config(credentials={"secret_arn": DEDICATED_SECRET}, admin_credentials={"secret_arn": ORIGINAL_SECRET})
    ran = run_script(clone_script(cfg), tmp_path)
    assert ran.code == 0, ran.err
    statements = {s["Sid"]: s for s in json.loads(ran.file("dfr-target-policy.json"))["Statement"]}
    assert statements["TargetSecrets"]["Resource"] == [DEDICATED_SECRET, CLONE_SECRET]
    values = host_values(ran)
    assert values["target.admin_credentials.secret_arn"] == CLONE_SECRET
    assert "target.credentials.secret_arn" not in values


def test_the_target_policy_is_the_clone_s_own(tmp_path: Path) -> None:
    """The clone script writes dsql-fallback-replicator-target-<h8> with the target's secrets and
    rds-db:connect only: the base statements and the KMS lines stay in the preparation (item 7)."""
    script = clone_script()
    assert "dfr-replicator-policy.json" not in script and "--policy-name dsql-fallback-replicator " not in script
    assert "describe-key" not in script and setup_cmd.KMS_KEY not in script and "kms:" not in script
    assert "ReadCdcRecords" not in script and "cloudwatch" not in script
    assert NAMES.target_policy == f"dsql-fallback-replicator-target-{NAMES.h8}"
    without = clone_config(credentials={"password_env": "DFR_TARGET_PASSWORD", "username": "dfr_run"})
    assert "put-role-policy" not in clone_script(without) and "REPLICATOR_ROLE" not in clone_script(without)


def test_the_secret_wait_fails_when_it_runs_out(tmp_path: Path) -> None:
    script = clone_script().replace("wait_until 15 ", "wait_until 1 ")
    ran = run_script(script, tmp_path, ["*SecretStatus*) printf 'resetting-master-credentials\\tcreating\\n';;"])
    assert ran.code == 1
    # AWS's states on the line above (the log's, G05); line 1 names the secret as a kind and never
    # wraps; the rows say what is in place and what is left.
    assert re.search(r"^the clone's admin user secret is still resetting-master-credentials, creating after "
                     r"\d+s: nothing failed\n\nwaiting: AWS is still making the admin user secret \(\d+s\)\n"
                     r"  done   clone and instance available\n"
                     r"  to do  the host's target policy, reach and configuration\n\n"
                     r"next: \[admin shell\] run it again to go on waiting:\n", ran.err.replace(",\ncreating", ", creating")), ran.err
    assert not any(c.startswith("iam put-role-policy") for c in ran.calls)


def test_the_secret_s_wait_line_has_no_tab(tmp_path: Path) -> None:
    """The wait printed available<TAB>creating (H16)."""
    ran = run_script(clone_script(), tmp_path, [
        "*SecretStatus*) if [ -e asked ]; then printf 'available\\tactive\\n'; else touch asked; "
        "printf 'available\\tcreating\\n'; fi;;"])
    assert ran.code == 0, ran.err
    # No line for the first poll (ADM-01): the step's own line follows the instance's.
    assert "deletion protection on\n  ✓ the clone's own admin user secret " in ran.out
    assert "\t" not in ran.out + ran.err
    # The live line, in a terminal, has the state with a comma for the tab too.
    done, terminal = _live(tmp_path, "state() { if [[ -e polled ]]; then printf 'available\\tactive\\n'; "
                                     "else touch polled; printf 'available\\tcreating\\n'; fi; }\n"
                                     "wait_until 15 \"available*active\" \"the clone's admin user secret\" state\n")
    assert done.returncode == 0, done.stdout
    assert "  ◌ the clone's admin user secret: available, creating, " in terminal and "\t" not in terminal


# --------------------------------------------------------------------------- the clone itself (items 5, 6, 8)


def test_the_clone_has_deletion_protection_the_writer_s_settings_and_tags(tmp_path: Path) -> None:
    settings = ("db.r6g.xlarge\\tapp-instance-params\\trds-ca-ecc384-g1\\t60\\t"
                "arn:aws:iam::111122223333:role/rds-monitoring\\tTrue\\t"
                "arn:aws:kms:ap-northeast-2:111122223333:key/pi\\t731\\tTrue")
    ran = run_script(clone_script(clone_config("aurora-postgresql", database="app")), tmp_path,
                     [f"*PubliclyAccessible*) printf '{settings}\\n';;"])
    assert ran.code == 0, ran.err
    restore = next(c for c in ran.calls if c.startswith("rds restore-db-cluster-to-point-in-time"))
    assert "--deletion-protection" in restore
    create = next(c for c in ran.calls if c.startswith("rds create-db-instance"))
    for option in ("--db-instance-class db.r6g.xlarge", "--db-parameter-group-name app-instance-params",
                   "--ca-certificate-identifier rds-ca-ecc384-g1", "--monitoring-interval 60",
                   "--monitoring-role-arn arn:aws:iam::111122223333:role/rds-monitoring",
                   "--enable-performance-insights",
                   "--performance-insights-kms-key-id arn:aws:kms:ap-northeast-2:111122223333:key/pi",
                   "--performance-insights-retention-period 731", "--publicly-accessible"):
        assert option in create, option
    tags = [c for c in ran.calls if c.startswith("rds add-tags-to-resource")]
    assert tags == [f"rds add-tags-to-resource --resource-name {arn} --region ap-northeast-2 --tags "
                    "Key=Name,Value=app-fallback Key=dfr:fallback-of,Value=app"
                    for arn in (CLUSTER_ARN, "arn:aws:rds:ap-northeast-2:111122223333:db:app-fallback-1")]
    # Deletion protection is said on the clone's ✓ line; the command that turns it off is the
    # teardown's, where the clone stays (ADM-07): the clone's screen prints no aws command.
    assert "tagged as the fallback of app, deletion protection on" in flat(ran.out)
    assert not [c for c in printed_commands(ran.out) if c.startswith("aws ")]


def test_none_leaves_a_writer_option_out(tmp_path: Path) -> None:
    ran = run_script(clone_script(), tmp_path)
    assert ran.code == 0, ran.err
    create = next(c for c in ran.calls if c.startswith("rds create-db-instance"))
    assert "--db-instance-class db.r7g.large" in create and "--no-publicly-accessible" in create
    for option in ("--db-parameter-group-name", "--monitoring-interval", "--monitoring-role-arn",
                   "--enable-performance-insights", "--performance-insights", "--ca-certificate-identifier "
                   "None"):
        assert option not in create, option
    assert "--ca-certificate-identifier rds-ca-rsa2048-g1" in create


@pytest.mark.parametrize("multi_az, option", [("True", "--multi-az"), ("False", "--no-multi-az")])
def test_an_rds_restore_follows_the_original_s_multi_az(tmp_path: Path, multi_az: str, option: str) -> None:
    ran = run_script(rds_script(), tmp_path, [f"*MultiAZ*) echo {multi_az};;", f"*Endpoint*) echo {RDS_HOST};;"])
    assert ran.code == 0, ran.err
    restore = next(c for c in ran.calls if c.startswith("rds restore-db-instance-to-point-in-time"))
    assert f" {option} " in restore and "--deletion-protection" in restore
    tags = [c for c in ran.calls if c.startswith("rds add-tags-to-resource")]
    assert tags == [f"rds add-tags-to-resource --resource-name {INSTANCE_ARN} --region ap-northeast-2 --tags "
                    "Key=Name,Value=app-fallback Key=dfr:fallback-of,Value=app"]


def test_the_parameter_group_is_the_deployment_s(tmp_path: Path) -> None:
    ran = run_script(clone_script(), tmp_path)
    assert ran.code == 0, ran.err
    restore = next(c for c in ran.calls if c.startswith("rds restore-db-cluster-to-point-in-time"))
    assert f"--db-cluster-parameter-group-name {NAMES.parameter_group} " in restore


def test_the_legacy_parameter_group_is_used_when_only_it_is_there(tmp_path: Path) -> None:
    ran = run_script(clone_script(), tmp_path, [
        f"*parameter-group-name\\ {NAMES.parameter_group}*) {not_found('DBClusterParameterGroupNotFound')};;"])
    assert ran.code == 0, ran.err
    restore = next(c for c in ran.calls if c.startswith("rds restore-db-cluster-to-point-in-time"))
    assert "--db-cluster-parameter-group-name dfr-fallback-target " in restore
    assert "· dfr-fallback-target: the parameter group of an earlier preparation" in ran.out


def test_no_parameter_group_stops_before_anything_changes(tmp_path: Path) -> None:
    ran = run_script(clone_script(), tmp_path, [
        f"*describe-db-cluster-parameter-groups*) {not_found('DBClusterParameterGroupNotFound')};;"])
    assert ran.code == 1
    assert flat(ran.err).endswith(
        f"the parameter group {NAMES.parameter_group} is not there: the preparation creates it (getting started,"
        f" Create the AWS resources) refused: the parameter group {NAMES.parameter_group} is not there next: [admin"
        " shell] run the preparation first, then this script again: cd ~/dfr-setup && ./dfr-run prepare")
    assert not (tmp_path / PIN).exists()
    assert not [c for c in ran.calls if " restore-" in c or " create-" in c]


# --------------------------------------------------------------------------- reaching the clone (H14)


def test_a_host_not_online_in_session_manager_is_left_to_the_operator(tmp_path: Path) -> None:
    ran = run_script(clone_script(), tmp_path, ["*describe-instance-information*) echo ConnectionLost;;"])
    assert ran.code == 1
    listed = needs(ran)
    assert "1. the host's reach of the clone: not checked (Session Manager: ConnectionLost); no security group " \
           "was changed for it → [host] check that it reaches it (if it prints unreachable, run this script again " \
           "once Session Manager reaches the host):" in flat(listed)
    assert f"timeout 5 bash -c '</dev/tcp/{HOST}/3306' && echo reachable || echo unreachable" \
        in printed_commands(listed)


def test_no_answer_from_the_host_changes_no_security_group(tmp_path: Path) -> None:
    """send-command failing (no ssm:SendCommand, the agent gone) read as "unreachable": the script
    made a security group, added it to the clone and blamed the routes."""
    ran = run_script(clone_script(), tmp_path, [f'"ssm send-command"*dfr-reach.json*) {refused()};;'])
    assert ran.code == 1
    changes = ("ec2 ", "rds modify-db-cluster --db-cluster-identifier app-fallback --region")
    assert not [c for c in ran.calls if c.startswith(changes)]
    assert "An error occurred (AccessDenied)" in ran.err
    assert "(Session Manager: send-command failed); no security group was changed for it → [host] check" \
        in flat(ran.out)
    # The host's configuration still went through.
    assert any("dfr-host-config.json" in c for c in ran.calls)


@pytest.mark.parametrize("reached_first", [False, True])
def test_the_clone_script_lets_the_host_in_when_the_original_groups_do_not(tmp_path: Path,
                                                                          reached_first: bool) -> None:
    """The clone has the original's security groups. When they did not let the replicator host in
    (the hands-on test, 2026-12-01), the operator made a group by hand; init would otherwise have
    found out, minutes later, as a timeout. The script tries from the host and, when it cannot
    reach the clone, gives the clone a group of its own: the host's groups on the database port."""
    cfg = clone_config("aurora-postgresql", database="app",
                       credentials={"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:a-AbC123"})
    script = setup_cmd.render_clone(cfg, "prod.yaml", role="dfr-host", instance_id=INSTANCE,
                                    host_groups=["sg-0aaa1111bbbb2222c", "sg-0ddd3333eeee4444f"])
    assert 'HOST_GROUPS="${HOST_GROUPS:-sg-0aaa1111bbbb2222c sg-0ddd3333eeee4444f}"' in script
    first = "reachable" if reached_first else "unreachable"
    ran = run_script(script, tmp_path, [
        f'*"--query StandardOutputContent"*) if [ -e asked ]; then echo reachable; else touch asked; '
        f'echo {first}; fi;;'])
    assert ran.code == 0, ran.err
    calls = ran.calls
    assert json.loads(ran.file("dfr-reach.json"))["commands"] == [
        f"timeout 5 bash -c '</dev/tcp/{HOST}/5432' && echo reachable || echo unreachable"]
    created = [c for c in calls if c.startswith("ec2 create-security-group")]
    if reached_first:
        assert created == [] and f"✓ the replicator host reaches {HOST}:5432" in flat(ran.out)
        assert not [c for c in calls if c.startswith("ec2 describe-network-interfaces")]
        return
    assert len(created) == 1 and "--group-name dfr-fallback-db-app-fallback" in created[0]
    assert "--vpc-id vpc-1" in created[0] and "Key=Name,Value=dfr-fallback-db-app-fallback" in created[0]
    ingress = [c for c in calls if c.startswith("ec2 authorize-security-group-ingress")]
    assert [c.split("--source-group ")[1] for c in ingress] == ["sg-0aaa1111bbbb2222c", "sg-0ddd3333eeee4444f"]
    assert all("--group-id sg-new --protocol tcp --port 5432" in c for c in ingress)
    assert any(c.startswith("rds modify-db-cluster --db-cluster-identifier app-fallback")
               and "--vpc-security-group-ids sg-1 sg-2 sg-new --apply-immediately" in c for c in calls)
    assert "through sg-new (dfr-fallback-db-app-fallback)" in flat(ran.out)


UNREACHABLE = '*"--query StandardOutputContent"*) if [ -e asked ]; then echo reachable; else touch asked; ' \
              'echo unreachable; fi;;'


def _interfaces(**by_group: str) -> list[str]:
    """describe-network-interfaces answers per group: InterfaceType and Attachment.InstanceId lines."""
    return [f'*describe-network-interfaces*"Values={group} "*) printf \'{lines}\';;' for group, lines in
            by_group.items()]


def test_groups_shared_with_other_interfaces_stop_before_any_security_group_change(tmp_path: Path) -> None:
    """Finding 14: HOST_GROUPS held a shared group, so the clone's group let two other instances in."""
    shared = "interface\\ti-0123456789abcdef0\\ninterface\\ti-0aaaaaaaaaaaaaaa1\\ninterface\\ti-0aaaaaaaaaaaaaaa2\\n"
    ran = run_script(clone_script(host_groups=["sg-0123456789abcdef0"]), tmp_path,
                     [UNREACHABLE, *_interfaces(**{"sg-0123456789abcdef0": shared})])
    assert ran.code == 1
    assert not [c for c in ran.calls if c.startswith(("ec2 create-", "ec2 authorize-", "rds modify-db-cluster "
                                                      "--db-cluster-identifier app-fallback --region"))]
    listed = needs(ran)
    assert (f"1. the replicator host does not reach {HOST}:3306; its security groups are shared with other "
            "network interfaces (sg-0123456789abcdef0: 2 not the host's), and a rule for them would let those in "
            "too → give the host a security group of its own, then run this script again with it:") in flat(listed)
    [command] = printed_commands(listed)
    assert command == 'cd ~/dfr-setup && HOST_GROUPS="<security-group-id>" ./dfr-run clone'
    assert problems([Command(command, "admin shell")]) == []


def test_only_the_host_s_own_group_gets_the_rule(tmp_path: Path) -> None:
    ran = run_script(clone_script(host_groups=["sg-shared", "sg-own"]), tmp_path, [
        UNREACHABLE, *_interfaces(**{"sg-shared": "interface\\ti-0other\\n", "sg-own": f"interface\\t{INSTANCE}\\n"})])
    assert ran.code == 0, ran.err
    ingress = [c for c in ran.calls if c.startswith("ec2 authorize-security-group-ingress")]
    assert [c.split("--source-group ")[1] for c in ingress] == ["sg-own"]
    assert "· left out, shared with other network interfaces: sg-shared: 1 not the host's" in flat(ran.out)


@pytest.mark.parametrize("interfaces, kept", [
    (f"interface\\t{INSTANCE}\\nvpc_endpoint\\tNone\\nvpc_endpoint\\tNone\\n", True),      # an SSM endpoint's
    (f"interface\\t{INSTANCE}\\nlambda\\tNone\\n", False),                                   # a Lambda function
    (f"interface\\t{INSTANCE}\\ninterface\\tNone\\n", False),                                # Fargate, no instance
])
def test_an_interface_endpoint_does_not_count_against_a_group(tmp_path: Path, interfaces: str, kept: bool) -> None:
    """An endpoint's interface takes connections to its service and opens none to the database;
    any other interface (another instance, Lambda, Fargate) would get in with the host."""
    ran = run_script(clone_script(host_groups=["sg-x"]), tmp_path, [UNREACHABLE, *_interfaces(**{"sg-x": interfaces})])
    ingress = [c for c in ran.calls if c.startswith("ec2 authorize-security-group-ingress")]
    assert bool(ingress) == kept
    assert ran.code == (0 if kept else 1), ran.err


def test_host_groups_on_the_run_line_override_the_script_s(tmp_path: Path) -> None:
    ran = run_script(clone_script(), tmp_path, [UNREACHABLE], env={"HOST_GROUPS": "sg-given"})
    assert ran.code == 0, ran.err
    ingress = [c for c in ran.calls if c.startswith("ec2 authorize-security-group-ingress")]
    assert [c.split("--source-group ")[1] for c in ingress] == ["sg-given"]


@pytest.mark.parametrize("platform", ["aurora", "rds"])
def test_every_value_at_the_top_can_be_given_on_the_run_line(platform: str) -> None:
    cfg = clone_config(platform=platform, host=HOST if platform == "aurora" else RDS_HOST)
    lines = clone_script(cfg).splitlines()
    top = lines[lines.index("main() {") + 1:lines.index("exec 3>&2")]
    values = [line for line in top if not line.startswith("#")]
    assert values and all(re.fullmatch(r'([A-Z_]+)="\$\{\1:-[^"]*\}"', line) for line in values), values
    assert all(len(line) <= 76 for line in top), top


def test_a_group_the_clone_has_already_is_not_added_again(tmp_path: Path) -> None:
    """The CLI's text output puts tabs between the ids: the check looked for spaces, so every run
    again with the host still not in added dfr-fallback-db-<clone> again (and waited 20 minutes)."""
    ran = run_script(clone_script(), tmp_path, [
        "*VpcSecurityGroupId*) printf 'sg-1\\tsg-new\\n';;", "*group-name,Values*) echo sg-new;;",
        '*"--query StandardOutputContent"*) echo unreachable;;'])
    assert ran.code == 1
    assert not [c for c in ran.calls if "--vpc-security-group-ids" in c and c.startswith("rds modify-db-")]
    assert f"! the replicator host does not reach {HOST}:3306, even with sg-new (dfr-fallback-db-app-fallback) on " \
           "the clone, which lets it in: item 1 at the end" in flat(ran.out)


def test_no_answer_after_the_group_was_added_says_it_was(tmp_path: Path) -> None:
    """The first answer was no, so the clone got a group of its own; the recheck got no answer,
    and the script said no security group was changed."""
    ran = run_script(clone_script(), tmp_path, [
        '"ssm send-command"*"reach the target"*) if [ -e asked ]; then '
        f'{refused("ThrottlingException")}; else touch asked; echo command-1; fi;;',
        '*"--query StandardOutputContent"*) echo unreachable;;'])
    assert ran.code == 1
    assert any(c.startswith("ec2 create-security-group") for c in ran.calls)
    assert any(c.startswith("rds modify-db-cluster") for c in ran.calls)
    assert ("1. the host's reach of the clone: not checked (Session Manager: send-command failed); the clone has "
            "sg-new (dfr-fallback-db-app-fallback) now → [host] check that it reaches it") in flat(needs(ran))
    assert "no security group was changed" not in ran.out


# --------------------------------------------------------------------------- what it prints (H15, D34, H18)


CONFIGS = {
    "aurora-postgresql": lambda: clone_config("aurora-postgresql", database="app"),
    "aurora-mysql": clone_config,
    "rds": lambda: clone_config(platform="rds", host=RDS_HOST),
}


@pytest.mark.parametrize("kind", sorted(CONFIGS))
def test_every_printed_line_pastes_and_the_steps_hide_aws_s_answers(tmp_path: Path, kind: str) -> None:
    cfg = CONFIGS[kind]()
    script = rds_script(cfg) if kind == "rds" else clone_script(cfg)
    endpoint = [f"*Endpoint*) echo {RDS_HOST};;"] if kind == "rds" else []
    ran = run_script(script, tmp_path / "default", endpoint)
    assert ran.code == 0, ran.err
    assert printed_problems(ran.out + ran.err) == []
    assert leaked_aws_lines(ran) == [] and MADE in ran.answers
    assert all(line.startswith(("  ✓ ", "  · ", "    ", "next: ", "clone ready: ", "dfr-clone.sh: "))
               or not line.startswith(" ") for line in ran.out.splitlines())
    for command in printed_commands(ran.out):
        assert problems([Command(command, "admin shell" if command.startswith("aws ") else "host")]) == []
    # VERBOSE=yes shows each aws call as it runs, never inside a value it reads.
    verbose = run_script(script, tmp_path / "verbose", endpoint, env={"VERBOSE": "yes"})
    assert verbose.code == 0, verbose.err
    assert host_values(verbose)["target.host"] == (RDS_HOST if kind == "rds" else HOST)
    shown = [line for line in verbose.err.splitlines() if line.startswith("+ aws ")]
    assert len(shown) == len(verbose.calls) and shown[0] == "+ aws " + verbose.calls[0]


GOLDEN = f"""\
dfr-clone.sh: clone app → app-fallback in ap-northeast-2, for the replicator
host i-0123456789abcdef0 and its /etc/dsql-fallback-replicator/config.yaml

  ✓ the replicator host i-0123456789abcdef0 is online in Session Manager
  ✓ cutover_at 2026-12-01T04:59:00Z (given with CUTOVER_AT): the application
    may write to DSQL from now on
  ✓ clone app-fallback asked for: a copy-on-write clone of app
  ✓ the clone's instance app-fallback-1 asked for: db.r7g.large, with
    app-1's settings; 10 to 20 minutes
  ✓ clone app-fallback available (aurora-postgresql 17.4), tagged as the
    fallback of app, deletion protection on
  ✓ the clone's own admin user secret {CLONE_SECRET.rsplit(':', 1)[1]}, in place of
    the original's
  ✓ the host's target policy dsql-fallback-replicator-target-{NAMES.h8} on the
    role dfr-host: written; the target's secrets
  ✓ the replicator host reaches
    app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com:5432
  ✓ written to the host's config.d/50-clone.yaml: target.host,
    target.credentials.secret_arn, baseline.start, baseline.cutover_at
  ✓ the host reads the target's secret: AWS has applied its permission

done: clone app-fallback is ready

next: [host] start replication before 2026-12-08 04:58 UTC:
    dfr start
"""


def test_the_default_screen_is_one_line_per_step_and_verbose_adds_the_calls(tmp_path: Path) -> None:
    """D34 for the admin scripts: the steps, what needs a look with its command, the next step and
    the verdict; VERBOSE=yes adds each aws call (on stderr), and nothing else changes."""
    script = clone_script(clone_config("aurora-postgresql", database="app"))
    engine = f"*DBClusterArn*) printf 'aurora-postgresql\\t17.4\\tTrue\\t{CLUSTER_ARN}\\n';;"
    ran = run_script(script, tmp_path / "default", [engine], env={"CUTOVER_AT": "2026-12-01T04:59:00Z"})
    assert ran.code == 0, ran.err
    assert (ran.out, ran.err) == (GOLDEN, "")
    verbose = run_script(script, tmp_path / "verbose", [engine],
                         env={"CUTOVER_AT": "2026-12-01T04:59:00Z", "VERBOSE": "yes"})
    assert verbose.out == GOLDEN
    assert verbose.err.splitlines() == [f"+ aws {call}" for call in verbose.calls]


def test_the_first_line_the_cut_over_message_and_the_verdict(tmp_path: Path) -> None:
    ran = run_script(clone_script(clone_config("aurora-postgresql", database="app")), tmp_path)
    assert ran.code == 0, ran.err
    lines = ran.out.splitlines()
    # The engine is the available step's, with its version (re-test Q-37): not in the first line.
    first = "dfr-clone.sh: clone app → app-fallback in ap-northeast-2, for the replicator host"
    assert flat("\n".join(lines[:2])) == f"{first} {INSTANCE} and its {SERVICE_CONFIG}" and lines[2] == ""
    tail = ran.out[ran.out.index("done: "):]
    # The script's end line is its line 1 (G05): the clone's name, one line (its endpoint is in the
    # reach step above, what was written in the step's line: NS10, re-test Q-39). The cut over
    # day's next step is dfr start, before the deadline bare dfr gives (the stream floor's expiry
    # less the clock's margin): it prepares the target, shows what it changes, asks.
    pinned_at = datetime.strptime(pinned(tmp_path), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    floor = max(datetime.fromisoformat(CREATED), pinned_at - timedelta(minutes=5))
    deadline = (floor + timedelta(hours=168) - timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M UTC")
    assert tail.splitlines() == ["done: clone app-fallback is ready", "",
                                 f"next: [host] start replication before {deadline}:", "    dfr start"]
    at = lines.index(tail.splitlines()[0])
    assert lines[at - 1] == "" and lines[at - 2] != ""                    # a section of its own (R-B)
    # H18: the clone cannot see the database; init names a slot when there is one.
    assert "replication slot" not in ran.out and "pg_drop_replication_slot" not in clone_script()


HANDS_ON_CLONE = "dfr-example-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"


def test_the_engine_is_said_once_with_its_version_on_one_line(tmp_path: Path) -> None:
    """Re-test Q-37: with the hands-on test's names the first line's "(aurora-mysql)" began a line
    of its own, and the available step's "(aurora-mysql" and its version were on two lines. The
    available step alone says the engine now, with its version, one word to the wrap; the first
    line says no engine (RDS's said "(RDS for MySQL)": its step says the engine too)."""
    cfg = clone_config(host=HANDS_ON_CLONE, clone_of="app-original-auroramysql")
    script = setup_cmd.render_clone(cfg, SERVICE_CONFIG, role="dfr-example-host", instance_id="i-0123456789abcdef0",
                                    host_groups=["sg-0aaa1111bbbb2222c"])
    ran = run_script(script, tmp_path, [
        f"*DBClusterArn*) printf 'aurora-mysql\\t8.0.mysql_aurora.3.10.3\\tTrue\\t{CLUSTER_ARN}\\n';;",
        "*DBClusterIdentifier*) if [ -e target-made ]; then echo dfr-example-fallback; "
        f"else {not_found('DBClusterNotFoundFault')}; fi;;",
        '*"].Value|[0] --output"*) echo app-original-auroramysql;;',
        '*"--db-instance-identifier dfr-example-fallback-1 "*DBInstanceIdentifier*) if [ -e instance-made ]; then '
        f"echo x; else {not_found('DBInstanceNotFound')}; fi;;",
        f"*Endpoint*) echo {HANDS_ON_CLONE};;"])
    assert ran.code == 0, ran.err
    head = ran.out.split("\n\n", 1)[0]
    assert head.splitlines() == ["dfr-clone.sh: clone app-original-auroramysql → dfr-example-fallback in",
                                 "ap-northeast-2, for the replicator host i-0123456789abcdef0 and its",
                                 SERVICE_CONFIG]
    step = ran.out.split("  ✓ clone dfr-example-fallback available", 1)[1].split("\n  ✓ ", 1)[0]
    assert step.splitlines()[1:] == ["    (aurora-mysql 8.0.mysql_aurora.3.10.3), tagged as the fallback of",
                                     "    app-original-auroramysql, deletion protection on"], step
    assert ran.out.count("aurora-mysql") == 1 and printed_problems(ran.out) == []
    rds = run_script(rds_script(), tmp_path / "rds", [f"*Endpoint*) echo {RDS_HOST};;"])
    assert rds.code == 0, rds.err
    assert "RDS for" not in rds.out and rds.out.count("(mysql 8.0.40)") == 1, rds.out


def test_the_line_dfr_run_logs_says_no_time() -> None:
    """Re-test Q-35: dfr-run showed the script's second line before it asked, and it said "on the
    cut over day" for every configuration; then the service's said ", once the migration
    finished", which was read as "already on DSQL" (G05). Now only the log has the line, and the
    question says when (once the migration's replication has stopped): no line says a time."""
    assert clone_script().splitlines()[1].endswith(f"the fallback target for {SERVICE_CONFIG}")
    assert setup_cmd.render_clone(clone_config(), "config.yaml").splitlines()[1].endswith(
        "the fallback target for config.yaml")
    rehearsal = clone_script(label=LONG_PATH).splitlines()[1]
    assert rehearsal.endswith(f"the fallback target for {LONG_PATH}")
    for line in (clone_script().splitlines()[1], rehearsal):
        assert "cut over day" not in line and "finished" not in line
    # The header's other lines say no time either (the review of re-test batch 2, UX-6: "Run it once
    # the original's writes stopped and the forward CDC drained" was false for a rehearsal).
    for script in (clone_script(), clone_script(label=LONG_PATH)):
        header = script.split("\nset -euo pipefail\n", 1)[0]
        assert "Run it once" not in header and "drained" not in header, header


def test_the_header_carries_the_print_date() -> None:
    script = clone_script(now=datetime(2026, 12, 1, 5, 2, 11, tzinfo=timezone.utc))
    assert "# Printed by dfr setup clone on 2026-12-01 05:02 UTC." in script
    assert "step 5" not in script and "step 8" not in script


def test_the_fetch_block_shows_the_script_s_values(tmp_path: Path) -> None:
    """head -9 showed only comments once the header grew; the lines from REGION= to the first if or
    exec (dfr-fetch's and dfr-run's rule) show the variables, each with its note on the line above,
    within 76 columns (H15). The bootstrap block no longer prints them itself: its ./dfr-run …
    --local shows the values (S24). Both scripts' helpers (exec 3>&2) follow their values: their
    guards come after the line that says what the script is, so a placeholder's stop has it too."""
    from dsql_fallback_replicator.runnable import admin_shell_setup

    bash = bash_or_skip()
    setup = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG)
    clone = setup_cmd.render_clone(clone_config(clone_of=None), SERVICE_CONFIG)
    for form, script, values in (
            ("prepare", setup, ["REGION", "DSQL_CLUSTER", "REPLICATOR_ROLE", "SOURCE_CLUSTER"]),
            ("clone", clone, ["REGION", "REPLICATOR_ROLE", "HOST_INSTANCE", "HOST_GROUPS", "SOURCE_CLUSTER",
                              "FALLBACK_CLUSTER"])):
        name = "dfr-prepare.sh" if form == "prepare" else "dfr-clone.sh"
        block = admin_shell_setup(INSTANCE, "ap-northeast-2", form)
        # The preparation's run ends in "; fi": tools 2's setup or prepare (the review of 2026-12-08, M1).
        # The clone's, after the tools (batch C): ./dfr-run clone, which fetches and shows a fresh copy.
        assert not any(line.startswith("sed ") for line in block)
        assert block[-2].endswith("--local" if form == "prepare" else "&& ./dfr-run clone"), block[-2]
        line = f"awk '/^(if|exec) /{{exit}} f || /^REGION=/{{f = 1; print}}' {name}"
        (tmp_path / name).write_text(script)
        shown = subprocess.run([bash, "-c", line], cwd=tmp_path, capture_output=True, text=True,
                               timeout=30).stdout.splitlines()
        assert [s.split("=", 1)[0] for s in shown if not s.startswith("#")] == values, shown
        lines = script.splitlines()
        after = lines[lines.index(shown[-1]) + 1]
        assert after == "exec 3>&2", after
        assert all(len(s) <= 76 for s in shown), shown


def test_a_placeholder_left_ends_with_the_verdict_too(tmp_path: Path) -> None:
    """The checks of the first lines ran before the verdict was set up: the guide's last line was
    missing on that failure. The run line has the value to fill in in front of ./dfr-run, quoted
    (the review of K5); line 1 says which value was refused (G04: refused, before anything was
    created; the tools' line is a file written here, not an AWS resource). A run line that wraps
    is a block of 2 lines, between copy markers (the packed transport's extra 5)."""
    ran = run_script(setup_cmd.render_cli(clone_config(), SERVICE_CONFIG), tmp_path / "setup", name="dfr-prepare.sh")
    assert ran.code == 1 and ran.calls == []
    # Line 1 and next:, each a section of its own (R-B); a refusal has no rows (G04).
    assert ran.err.splitlines() == [
        "",
        "refused: REPLICATOR_ROLE is not filled in",
        "",
        "next: [admin shell] fill in REPLICATOR_ROLE, then run it again:",
        output.copy_marker(2, indent=2),
        "    cd ~/dfr-setup && REPLICATOR_ROLE='<replicator-instance-role>' \\",
        "      ./dfr-run prepare",
        output.copy_marker(None, indent=2)]
    assert printed_problems(ran.err) == []
    [line] = printed_commands(ran.err)
    assert problems([Command(line, "admin shell")], known_placeholders=(setup_cmd.REPLICATOR_ROLE,)) == []
    clone = setup_cmd.render_clone(clone_config(clone_of=None), SERVICE_CONFIG, role="dfr-host")
    ran = run_script(clone, tmp_path / "clone")
    assert ran.code == 1 and ran.calls == []
    assert ran.err.splitlines() == [
        "",
        "refused: SOURCE_CLUSTER is not filled in",
        "",
        "next: [admin shell] fill in SOURCE_CLUSTER, then run it again:",
        "    cd ~/dfr-setup && SOURCE_CLUSTER='<original-cluster>' ./dfr-run clone"]
    # One blank line before next:, not two: the first line has none after it here.
    assert ran.out.startswith("dfr-clone.sh: clone <original-cluster> → app-fallback")
    assert not ran.out.endswith("\n\n")


@pytest.mark.parametrize("shell_name", ["bash", "zsh"])
def test_the_guard_s_run_line_runs_filled_in_and_is_refused_again_as_it_is(tmp_path: Path, shell_name: str) -> None:
    """The guard's run line, filled in, gives dfr-run the value; pasted as it is, it gives it the
    placeholder, which the script refuses again: no redirection (an unquoted <...> would read a
    file and write ./dfr-run)."""
    shell = shutil.which(shell_name)
    if shell is None:
        pytest.skip(f"{shell_name} is not installed")
    ran = run_script(setup_cmd.render_cli(clone_config(), SERVICE_CONFIG), tmp_path / "setup", name="dfr-prepare.sh")
    [line] = printed_commands(ran.err)
    home = tmp_path / "home"
    (home / "dfr-setup").mkdir(parents=True)
    (home / "dfr-setup" / "dfr-run").write_text('#!/bin/sh\necho "$1 $REPLICATOR_ROLE"; exit 3\n')
    (home / "dfr-setup" / "dfr-run").chmod(0o755)
    for given, got in ((line.replace(setup_cmd.REPLICATOR_ROLE, "ecommerce-host-role"), "ecommerce-host-role"),
                       (line, setup_cmd.REPLICATOR_ROLE)):
        done = subprocess.run([shell, "-c", given], capture_output=True, text=True, timeout=30,
                              env={**os.environ, "HOME": str(home)})
        assert done.returncode == 3 and done.stdout == f"prepare {got}\n", done
    assert sorted(p.name for p in (home / "dfr-setup").iterdir()) == ["dfr-run"]


def test_the_clone_script_without_the_host_id_leaves_the_host_s_steps_to_the_operator() -> None:
    cfg = ReplicatorConfig.model_validate({
        "source": {"cluster_id": "exampleclusterid0123456789", "kinesis_stream_arn": KINESIS,
                   "database_role": "admin"},
        "target": {"engine": "aurora-postgresql", "host": HOST, "clone_of": "app", "database": "app",
                   "credentials": {"secret_arn": DEDICATED_SECRET}}})
    script = setup_cmd.render(cfg, "clone", "prod.yaml")
    assert f'HOST_INSTANCE="${{HOST_INSTANCE:-{setup_cmd.HOST_INSTANCE}}}"' in script
    # Printed elsewhere than on the host, it writes the service's configuration there.
    assert "REMOTE=(/usr/local/bin/dfr " in script and 'LOCAL=(dfr "${SET[@]}")' in script


# --------------------------------------------------------------------------- the bash helpers


def _probe(body: str) -> str:
    return f"set -euo pipefail\n{chr(10).join(setup_cmd._helper_lines())}\n{body}\n"


def test_say_step_and_cmd_print_within_76_columns(tmp_path: Path) -> None:
    arn = CLONE_SECRET + "-and-more-of-it"
    ran = run_script(_probe(
        f'step ✓ "the clone\'s own admin user secret, in place of the original\'s: {arn}"\n'
        'say "" "" "a long sentence that goes on and on until it has to wrap at the edge of the terminal"\n'
        f"cmd dfr config set --by setup-clone \"'target.host={HOST}'\" \"'{arn}'\" baseline.start=at-timestamp"),
        tmp_path, defaults=(), name="probe.sh")
    assert ran.code == 0, ran.err
    assert ran.out.splitlines() == [
        "  ✓ the clone's own admin user secret, in place of the original's:",
        f"    {arn}",
        "a long sentence that goes on and on until it has to wrap at the edge of the",
        "terminal",
        "    dfr config set --by setup-clone \\",
        f"      'target.host={HOST}' \\",
        f"      '{arn}' \\",
        "      baseline.start=at-timestamp"]
    assert printed_problems(ran.out) == []


def _ask(tmp_path: Path, typed: Optional[bytes], before: bytes = b"") -> subprocess.CompletedProcess[str]:
    """ask_word in a terminal: ``before`` typed before the question, ``typed`` once it is asked
    (ask_word first takes away what was typed before it: one second with nothing typed)."""
    bash = bash_or_skip()
    (tmp_path / "ask.sh").write_text(_probe('if ask_word yes "Type yes to go on"; then echo typed; else echo not; fi'))
    if typed is None:
        return subprocess.run([bash, "ask.sh"], cwd=tmp_path, input="yes\n", capture_output=True, text=True,
                              timeout=30)
    leader, follower = os.openpty()
    try:
        os.write(leader, before)
        process = subprocess.Popen([bash, "ask.sh"], cwd=tmp_path, stdin=follower, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE)
        assert process.stderr is not None
        err = b""
        while not err.endswith(b"go on: "):
            chunk = process.stderr.read1(64)                     # type: ignore[attr-defined]
            assert chunk, err
            err += chunk
        os.write(leader, typed)
        out, rest = process.communicate(timeout=30)
        return subprocess.CompletedProcess(process.args, process.returncode, out.decode(), (err + rest).decode())
    finally:
        os.close(leader)
        os.close(follower)


@pytest.mark.parametrize("typed, said", [(b"yes\n", "typed"), (b"y\n", "not"), (b"\n", "not")])
def test_ask_word_goes_on_only_for_the_word_in_a_terminal(tmp_path: Path, typed: bytes, said: str) -> None:
    done = _ask(tmp_path, typed)
    # ask_word ends its question's line itself (R-B): after the Enter typed in a terminal, a blank
    # line before the steps; in the log, which gets no Enter, the question's end. With a terminal on
    # fd 4 (dfr-run's) the log gets the blank line too (test_admin_shell_sections).
    assert done.stdout == f"{said}\n" and done.stderr == "Type yes to go on: \n"


def test_ask_word_takes_away_what_was_typed_before_its_question(tmp_path: Path) -> None:
    """A stray yes in the terminal before the question (the paste's last newline, a word typed
    ahead, G04) is no answer: only what is typed once it is asked counts."""
    done = _ask(tmp_path, b"\n", before=b"yes\n")
    assert done.stdout == "not\n" and done.stderr == "Type yes to go on: \n"
    (tmp_path / "again").mkdir()
    done = _ask(tmp_path / "again", b"yes\n", before=b"no\n")
    assert done.stdout == "typed\n"


def test_ask_word_never_asks_without_a_terminal(tmp_path: Path) -> None:
    """dfr-run pipes the script's output to tee, and a pipe is no terminal: the word piped in is
    not an answer (D35)."""
    done = _ask(tmp_path, None)
    assert (done.stdout, done.stderr) == ("not\n", "")


def _live(tmp_path: Path, body: str,
          env: Optional[dict[str, str]] = None) -> tuple[subprocess.CompletedProcess[str], str]:
    """``body`` after the helpers, run as dfr-run runs a script (stdout and stderr one pipe, its
    own stderr, here a terminal, on fd 4), the waits without their pauses: what the pipe got (the
    log) and what the terminal got. TERM is a color terminal's unless ``env`` gives one (TERM=dumb
    moves no cursor: no live line, the packed transport's extra 1)."""
    bash = bash_or_skip()
    (tmp_path / "live.sh").write_text(re.sub(r"sleep \d+", "sleep 0", _probe(body)))
    leader, follower = os.openpty()
    got = bytearray()
    try:
        child = subprocess.Popen([bash, "-c", f"bash live.sh 4>&{follower} 2>&1"], cwd=tmp_path, pass_fds=(follower,),
                                 stdout=subprocess.PIPE, text=True,
                                 env={**os.environ, "TERM": "xterm-256color", **(env or {})})
        os.close(follower)
        follower = -1
        while True:
            if select.select([leader], [], [], 0.1)[0]:
                try:
                    chunk = os.read(leader, 4096)
                except OSError:                   # Linux: every follower closed
                    break
                if not chunk:
                    break
                got += chunk
            elif child.poll() is not None:
                break
        out = child.communicate(timeout=30)[0]
        return subprocess.CompletedProcess(child.args, child.returncode, out, ""), got.decode()
    finally:
        os.close(leader)
        if follower >= 0:
            os.close(follower)


WAITED = ('state() { if [[ -e asked ]]; then echo ACTIVE; else touch asked; echo CREATING; fi; }\n'
          'wait_until 10 ACTIVE "the CDC stream" state\n'
          'STEP_START=$((SECONDS - 75)); step ✓ "the CDC stream is ACTIVE"\n'
          'STEP_START=$((SECONDS - 12)); step · "a note is no step"; step ✓ "the next step"; step ✓ "a quick one"\n')


def test_a_wait_keeps_a_live_line_in_the_terminal_and_only_the_steps_in_the_log(tmp_path: Path) -> None:
    """The hands-on test of 2026-12-07 asked to see a wait go on: the terminal dfr-run hands the
    script (fd 4) gets one line that changes every second and is taken away before the next line
    said; the log gets the steps only, the ✓ with how long it took (a · is no step)."""
    done, terminal = _live(tmp_path, WAITED)
    assert done.returncode == 0, done.stdout
    # A busy machine may pass a second boundary between two lines: the seconds are matched.
    assert [re.sub(r"\d+s\)$", "Ns)", line) for line in done.stdout.splitlines()] == [
        "  ✓ the CDC stream is ACTIVE (1m Ns)",
        "  · a note is no step",
        "  ✓ the next step (Ns)",
        "  ✓ a quick one"]
    assert "\r" not in done.stdout and "◌" not in done.stdout
    lines = [re.sub(r"\d+s$", "Ns", part) for part in terminal.split("\r\x1b[K") if part]
    assert lines == ["  ◌ the CDC stream: CREATING, Ns"] * 10, terminal


def test_a_wait_without_a_terminal_prints_no_live_line(tmp_path: Path) -> None:
    """SSM, a pipe, the tests: no terminal, no live line, and the wait sleeps as before."""
    ran = run_script(_probe(WAITED), tmp_path, defaults=(), name="probe.sh")
    assert ran.code == 0, ran.err
    assert "\r" not in ran.out + ran.err and "◌" not in ran.out + ran.err
    assert re.sub(r"\d+s\)$", "Ns)", ran.out.splitlines()[0]) == "  ✓ the CDC stream is ACTIVE (1m Ns)"


def test_dfr_run_hands_its_terminal_to_the_script_on_fd_4() -> None:
    # tee ignores Ctrl-C, so that the script's verdict reaches the log too (CRIT-02, test_script_stops);
    # the screen gets it through cat on dfr-run's own stdout, the log through sed -u, without the
    # escapes (R-C; PASTE-1, PASTE-4 of the review of 2026-12-08).
    # It adds to the log (>>): every run is kept (qw18 of the benchmark review of 2026-12-09).
    assert ('bash "$script" 4>&2 2>&1 |\n    (trap \'\' INT; tee >(LC_ALL=C sed -u $\'s/\\e[^m]*m//g\' 2>&1 >>"$name.log") | cat)'
            ' || code=$?' in setup_cmd.run_script())


def test_the_clone_script_asks_only_under_dfr_run_6() -> None:
    """The clone asks its one question itself, after its preview (G05), and only under the dfr-run
    that says so (DFR_TOOLS=6): an older dfr-run asked already, and the plain run of the tests
    (no DFR_TOOLS) asks nothing. Its one ask_word is the preview's."""
    script = clone_script()
    assert script.count("ask_word() {") == 1 and script.count("ask_word yes ") == 1
    assert 'if [[ ${DFR_TOOLS-} == 6 ]] && ! [[ $TARGET_EXISTS == yes' in script


# --------------------------------------------------------------------------- the preparation (§3.5, D12)


H8 = NAMES.h8
STREAMS_OF = f"arn:aws:dsql:ap-northeast-2:111122223333:cluster/{clone_config().source.cluster_id}/stream/*"


def _policy_calls(ran: Ran, verb: str) -> list[str]:
    return [c for c in ran.calls if c.startswith(f"iam {verb} ")]


def test_the_existing_cdc_stream_s_role_is_used_and_its_trust_written_again(tmp_path: Path) -> None:
    """A CDC stream already delivers to the Kinesis stream (an earlier preparation's, with the
    legacy shared role): its role is used, its trust is this cluster's streams again, and this
    stream's permissions go in a policy of their own; no stream and no role is made."""
    ran = prepare(tmp_path, _existing_stream())
    assert ran.code == 0, ran.err
    assert not [c for c in ran.calls if c.startswith(("dsql create-stream", "iam create-role"))]
    assert _policy_calls(ran, "update-assume-role-policy") == [
        "iam update-assume-role-policy --role-name dfr-dsql-cdc --policy-document file://dfr-cdc-trust.json"]
    assert f"iam put-role-policy --role-name dfr-dsql-cdc --policy-name dfr-dsql-cdc-kinesis-{H8} " \
           "--policy-document file://dfr-cdc-permissions.json" in ran.calls
    assert (f"✓ the CDC role dfr-dsql-cdc: there already; this cluster's streams write to dfr-cdc (policy "
            f"dfr-dsql-cdc-kinesis-{H8})") in flat(ran.out)
    assert "✓ the CDC stream cdc-old: there already, ACTIVE; into dfr-cdc" in ran.out
    trust = json.loads(ran.file("dfr-cdc-trust.json"))
    assert trust == setup_cmd.cdc_trust_policy(setup_cmd.Names(clone_config()))


def test_without_a_cdc_stream_the_deployment_s_own_role_is_made(tmp_path: Path) -> None:
    ran = prepare(tmp_path)
    assert ran.code == 0, ran.err
    role = f"dfr-dsql-cdc-{H8}"
    assert f"iam create-role --role-name {role} --assume-role-policy-document file://dfr-cdc-trust.json" \
        in ran.calls
    assert _policy_calls(ran, "update-assume-role-policy")[0].startswith(f"iam update-assume-role-policy "
                                                                       f"--role-name {role} ")
    [create] = [c for c in ran.calls if c.startswith("dsql create-stream")]
    found = re.search(r"--target-definition (\{.*\}) --ordering", create)
    assert found
    target = json.loads(found.group(1))
    assert target == {"kinesis": {"streamArn": KINESIS, "roleArn": f"arn:aws:iam::111122223333:role/{role}"}}


@pytest.mark.parametrize("trusted", ["arn:aws:dsql:ap-northeast-2:111122223333:cluster/othercluster/stream/*",
                                     f"{STREAMS_OF}\\tarn:aws:dsql:ap-northeast-2:111122223333:cluster/b/stream/*",
                                     # One stream of this cluster (re-test C-07): not another cluster's.
                                     STREAMS_OF.replace("/stream/*", "/stream/cdc-old")])
def test_a_role_that_trusts_another_cluster_s_streams_stops_the_preparation(tmp_path: Path, trusted: str) -> None:
    """Up to five replicators share an account: the role of another deployment is not taken over.
    Any trust but all of this cluster's streams stops it, in words true of each shape here (re-test
    C-07 and its review: "streams other than this cluster's" was false for one stream of it)."""
    ran = prepare(tmp_path, [*_existing_stream(), f"\"iam get-role \"*ArnLike*) printf '{trusted}\\n';;"])
    assert ran.code == 1
    assert ("the role dfr-dsql-cdc has a trust other than all of this cluster's streams: it may belong to another "
            "deployment; this step changed nothing stopped at the CDC role: the role may belong to another"
            " deployment done Kinesis stream") in flat(ran.err)
    assert flat(ran.err).endswith("next: [admin shell] fix the error above, then run it again: cd ~/dfr-setup &&"
                                  " ./dfr-run prepare")
    assert not [c for c in ran.calls if c.startswith(("iam update-", "iam put-", "iam create-", "dsql create-"))]
    assert printed_problems(ran.out + ran.err) == []


def test_the_trust_query_gives_every_source_arn_on_one_line(tmp_path: Path) -> None:
    """A statement whose aws:SourceArn is a list: unflattened, the text output put that list on a
    line of its own, which read never saw, and the other cluster's trust went unnoticed."""
    import jmespath

    ran = prepare(tmp_path, _existing_stream())
    assert ran.code == 0, ran.err
    [call] = [c for c in ran.calls if c.startswith("iam get-role ") and "ArnLike" in c]
    other = "arn:aws:dsql:ap-northeast-2:111122223333:cluster/b/stream/*"
    role = {"Role": {"AssumeRolePolicyDocument": {"Statement": [
        {"Condition": {"ArnLike": {"aws:SourceArn": STREAMS_OF}}},
        {"Condition": {"StringEquals": {"aws:SourceAccount": "111122223333"}}},
        {"Condition": {"ArnLike": {"aws:SourceArn": [STREAMS_OF, other]}}}]}}}
    assert jmespath.search(call.split(" --query ", 1)[1], role) == [STREAMS_OF, STREAMS_OF, other]


def test_each_deployment_gets_names_of_its_own(tmp_path: Path) -> None:
    """D12: a second deployment's put-role-policy used to repoint the first one's role at its stream."""
    other = clone_config()
    other = other.model_copy(update={"source": other.source.model_copy(
        update={"kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc-two"})})
    first, second = setup_names.names(clone_config()), setup_names.names(other)
    assert len({first.h8, second.h8}) == 2
    for names, cfg in ((first, clone_config()), (second, other)):
        script = setup_cmd.render_cli(cfg, SERVICE_CONFIG, role="dfr-host")
        for name in (names.cdc_role, names.cdc_policy, names.host_policy, names.parameter_group):
            assert name in script
        assert "--policy-name dfr-dsql-cdc-kinesis " not in script and "--policy-name dsql-fallback-replicator " \
            not in script


def _configs() -> list[ReplicatorConfig]:
    secret = {"secret_arn": ORIGINAL_SECRET}
    iam = {"iam_auth": True, "username": "dfr_run"}
    return [clone_config(engine, platform=platform, host=host, credentials=credentials, **extra)
            for engine in ("aurora-mysql", "aurora-postgresql")
            for platform, host in (("aurora", HOST), ("rds", RDS_HOST))
            for credentials in (secret, iam)
            for extra in ({}, {"admin_credentials": {"secret_arn": DEDICATED_SECRET}})]


def test_the_host_s_policies_allow_no_cloudwatch_action_but_put_metric_data() -> None:
    """D48: run's metrics stay; nothing else of CloudWatch in the base policy,
    the target policy or the template."""
    for cfg in _configs():
        n = setup_cmd.Names(cfg)
        documents = [setup_cmd.replicator_policy(cfg, n), setup_cmd.target_policy(cfg, n)]
        template = yaml.load(setup_cmd.render_cloudformation(cfg, SERVICE_CONFIG), Loader=CfnLoader)
        documents += [r["Properties"]["PolicyDocument"] for r in template["Resources"].values()
                      if r["Type"] == "AWS::IAM::Policy"]
        actions = [a for d in documents for s in d["Statement"] for a in s["Action"]]
        assert [a for a in actions if a.startswith("cloudwatch:")] == ["cloudwatch:PutMetricData"] * 2, actions
        assert not [a for a in actions if a.split(":")[0] in ("logs", "events")]


def test_the_base_policy_holds_no_target_secrets_and_no_rds_db_connect(tmp_path: Path) -> None:
    """The target's secrets and rds-db:connect are the target policy's, which the clone writes."""
    for cfg in _configs():
        sids = {s["Sid"] for s in setup_cmd.replicator_policy(cfg, setup_cmd.Names(cfg))["Statement"]}
        assert sids == {"ReadCdcRecords", "CdcStreamStatus", "DsqlConnect", "Metrics"}, sids
    cfg = clone_config(admin_credentials={"secret_arn": DEDICATED_SECRET})
    cfg = cfg.model_copy(update={"observability": cfg.observability.model_copy(
        update={"sns_topic_arn": "arn:aws:sns:ap-northeast-2:111122223333:dfr"})})
    ran = prepare(tmp_path, cfg=cfg)
    assert ran.code == 0, ran.err
    attached = json.loads(ran.file("dfr-replicator-policy.json"))
    assert {s["Sid"] for s in attached["Statement"]} == {"ReadCdcRecords", "CdcStreamStatus", "DsqlConnect",
                                                         "Metrics", "Notifications"}
    assert ORIGINAL_SECRET not in ran.file("dfr-replicator-policy.json")
    assert f"iam put-role-policy --role-name dfr-host --policy-name dsql-fallback-replicator-{H8} " \
           "--policy-document file://dfr-replicator-policy.json" in ran.calls


def test_the_legacy_host_policy_stays_and_is_said(tmp_path: Path) -> None:
    ran = prepare(tmp_path, ['"iam get-role-policy --role-name dfr-host --policy-name dsql-fallback-replicator"*) '
                             "echo p;;"])
    assert ran.code == 0, ran.err
    assert ("· dsql-fallback-replicator, the policy of an earlier preparation, stays on the role (dfr teardown "
            "deletes both)") in flat(ran.out)
    assert not [c for c in ran.calls if "delete-role-policy" in c]


@pytest.mark.parametrize("size", ["1024", "None"])
def test_a_stream_of_1_mib_records_is_raised_to_10_mib(tmp_path: Path, size: str) -> None:
    ran = prepare(tmp_path, [f"*MaxRecordSizeInKiB*) printf '{size}\\t168\\tKMS\\n';;", '"kinesis describe-'
                             'stream-summary --stream-name dfr-cdc --region ap-northeast-2") echo s;;'])
    assert ran.code == 0, ran.err
    assert f"kinesis update-max-record-size --stream-arn {KINESIS} --max-record-size-in-ki-b 10240 " \
           "--region ap-northeast-2" in ran.calls
    assert not [c for c in ran.calls if c.startswith(("kinesis create-stream", "kinesis increase-",
                                                      "kinesis start-stream-encryption"))]
    assert "✓ the Kinesis stream dfr-cdc: updated; records up to 10 MiB\n" in ran.out


def test_a_stream_already_right_is_left_as_it_is(tmp_path: Path) -> None:
    ran = prepare(tmp_path, ['"kinesis describe-stream-summary --stream-name dfr-cdc --region ap-northeast-2") '
                             "echo s;;"])
    assert ran.code == 0, ran.err
    assert [c.split()[1] for c in ran.calls if c.startswith("kinesis ")] == ["describe-stream-summary"] * 5
    assert "· the Kinesis stream dfr-cdc: there already; records up to 10 MiB, kept 168h, encrypted" \
        in flat(ran.out)


def test_a_kinesis_stream_that_is_being_deleted_stops_the_preparation(tmp_path: Path) -> None:
    ran = prepare(tmp_path, ['"kinesis describe-stream-summary --stream-name dfr-cdc --region ap-northeast-2") '
                             "echo s;;", "*StreamDescriptionSummary.StreamStatus*) echo DELETING;;"])
    assert ran.code == 1
    assert ("the Kinesis stream dfr-cdc is DELETING, not ACTIVE: the replicator could not read it; this step "
            "changed nothing; to see it:") in flat(ran.err)
    # The command to see it, then line 1 with the state and no name (G04), and its run line.
    assert printed_commands(ran.err) == [
        "aws kinesis describe-stream-summary --stream-name dfr-cdc --region ap-northeast-2",
        "cd ~/dfr-setup && ./dfr-run prepare"]
    assert "stopped at the Kinesis stream: it is DELETING, not ACTIVE done nothing yet" in flat(ran.err)
    assert len(ran.calls) == 2 and printed_problems(ran.err) == []


def test_an_impaired_cdc_stream_stops_with_its_reason(tmp_path: Path) -> None:
    ran = prepare(tmp_path, _existing_stream(state="IMPAIRED", why="ROLE_ACCESS_DENIED"))
    assert ran.code == 1
    assert ("the CDC stream cdc-old is IMPAIRED (ROLE_ACCESS_DENIED): fix that first (runbook, CDC stream "
            "IMPAIRED); this step changed nothing") in flat(ran.err)
    assert "stopped at the CDC stream: it is IMPAIRED done Kinesis stream to do CDC role," in flat(ran.err)
    # Cited by its title (D31): a heading of the runbook.
    runbook = (Path(__file__).parents[2] / "docs" / "runbook.md").read_text()
    assert re.search(r"(?m)^#+ CDC stream IMPAIRED$", runbook)
    assert not [c for c in ran.calls if c.startswith(("iam ", "dsql create-"))]


def test_a_failed_cdc_stream_is_not_used(tmp_path: Path) -> None:
    ran = prepare(tmp_path, _existing_stream(state="FAILED"))
    assert ran.code == 0, ran.err
    assert [c for c in ran.calls if c.startswith("dsql create-stream")]
    assert f"--role-name dfr-dsql-cdc-{H8} " in _policy_calls(ran, "update-assume-role-policy")[0]


# What describe-db-cluster-parameters --source user answers for a customer's group.
USER_PARAMETERS = {"Parameters": [
    {"ParameterName": "binlog_format", "ParameterValue": "ROW", "ApplyMethod": "pending-reboot"},
    {"ParameterName": "binlog_row_image", "ParameterValue": "FULL", "ApplyMethod": "immediate"},
    {"ParameterName": "gtid-mode", "ParameterValue": "ON", "ApplyMethod": "pending-reboot"},
    {"ParameterName": "enforce_gtid_consistency", "ParameterValue": "ON", "ApplyMethod": "pending-reboot"},
    {"ParameterName": "time_zone", "ParameterValue": "Asia/Seoul", "ApplyMethod": "immediate"},
    {"ParameterName": "sql_mode", "ParameterValue": "STRICT_TRANS_TABLES,NO_ZERO_DATE", "ApplyMethod": "immediate"},
    {"ParameterName": "innodb_print_all_deadlocks", "ApplyMethod": "immediate"},
    *[{"ParameterName": f"p{i}", "ParameterValue": str(i), "ApplyMethod": "immediate"} for i in range(21)],
]}


def _query(call: str) -> str:
    return call.split(" --query ", 1)[1].rsplit(" --output ", 1)[0]


@pytest.mark.parametrize("platform", ["aurora", "rds"])
def test_the_parameter_group_copies_the_original_s_settings_but_binlog_and_gtid(tmp_path: Path,
                                                                                platform: str) -> None:
    import jmespath

    rds = platform == "rds"
    cfg = clone_config(platform=platform, host=RDS_HOST if rds else HOST)
    ran = prepare(tmp_path, ['*"length("*) echo 23;;', '*"| ["*) echo "[]";;'], cfg=cfg)
    assert ran.code == 0, ran.err
    describe = "describe-db-parameters --db-parameter-group-name" if rds else \
        "describe-db-cluster-parameters --db-cluster-parameter-group-name"
    queries = [_query(c) for c in ran.calls if c.startswith(f"rds {describe} app-params --source user ")]
    assert len(queries) == 3                                              # the count, then 2 batches of 20
    # JSON for each: the text output applies --query to every page, and a long list has more than one.
    assert all(c.endswith(" --output json") for c in ran.calls if f" {describe} app-params " in c)
    count, *batches = queries
    assert jmespath.search(count, USER_PARAMETERS) == 23
    names = [[p["ParameterName"] for p in jmespath.search(b, USER_PARAMETERS)] for b in batches]
    assert [len(batch) for batch in names] == [20, 3]
    every = [name for batch in names for name in batch]
    assert not [n for n in every if n.startswith(("binlog_", "gtid")) or n == "enforce_gtid_consistency"]
    assert "time_zone" in every and "sql_mode" in every and "innodb_print_all_deadlocks" not in every
    assert all(p["ApplyMethod"] == "pending-reboot" for b in batches for p in jmespath.search(b, USER_PARAMETERS))
    kind = "db" if rds else "db-cluster"
    family = [c for c in ran.calls if "DBParameterGroupFamily" in c]
    assert family and f"--{kind}-parameter-group-name app-params " in family[0]
    assert f"rds create-{kind}-parameter-group --{kind}-parameter-group-name dfr-{H8} " \
           "--db-parameter-group-family aurora-mysql8.0 " in " ".join(ran.calls)
    modified = [c for c in ran.calls if c.startswith(f"rds modify-{kind}-parameter-group ")]
    assert len(modified) == 3 and f"ParameterName=binlog_format,ParameterValue={'ROW' if rds else 'OFF'}" \
        in modified[-1]                                     # the replicator's three come last, and win
    assert f"dfr-{H8} (aurora-mysql8.0): created; 23 settings copied from the original's group app-params " \
           "(binlog and GTID ones left out)" in flat(ran.out)


@pytest.mark.parametrize("length", [9, 20, 26, 40])
def test_the_parameter_group_s_line_keeps_64_mib_whole(tmp_path: Path, length: int) -> None:
    """Re-test Q-30: with an original's group of 22 to 30 characters, "max_allowed_packet 64" ended
    a line and "MiB," began the next. "64 MiB" is one word to the wrap now, whatever the count
    copied and the group's name; every line at most 76 columns."""
    group = ("orig-params-" + "x" * length)[:length]
    for copied in (0, 1, 23):
        ran = prepare(tmp_path / f"{copied}", [f'*"DBClusterParameterGroup --output"*) echo {group};;',
                                               f'*"length("*) echo {copied};;', '*"| ["*) echo "[]";;'])
        assert ran.code == 0, ran.err
        step = ran.out.split("  ✓ the parameter group ", 1)[1].split("\n\n", 1)[0]
        assert f"from the original's group {group} (binlog and GTID ones left out); set:" in flat(step)
        assert any("64 MiB" in line for line in step.splitlines()), step
        assert not re.search(r"\b64\n", step) and all(len(line) <= 76 for line in ran.out.splitlines()), step


def test_without_clone_of_the_parameter_group_takes_a_family_without_a_copy() -> None:
    aurora = setup_cmd.render_cli(clone_config(clone_of=None), SERVICE_CONFIG, role="dfr-host")
    assert "FAMILY=aurora-mysql8.0" in aurora and "--source user" not in aurora
    rds = setup_cmd.render_cli(clone_config(clone_of=None, platform="rds", host=RDS_HOST), SERVICE_CONFIG,
                               role="dfr-host")
    assert 'FAMILY="$PARAMETER_GROUP_FAMILY"' in rds and _guard_line("PARAMETER_GROUP_FAMILY") in rds
    with_original = setup_cmd.render_cli(clone_config(platform="rds", host=RDS_HOST), SERVICE_CONFIG,
                                         role="dfr-host")
    assert "PARAMETER_GROUP_FAMILY" not in with_original
    assert "parameter-group" not in setup_cmd.render_cli(clone_config("aurora-postgresql"), SERVICE_CONFIG)


def _guard_line(name: str) -> str:
    """The guard's call: the placeholders it refuses, after the line that says what the script is."""
    return f"guard REPLICATOR_ROLE {name}\n"


# The first line holds a 26-character cluster id (DSQL's) whole: 74 columns with dfr-prepare.sh,
# the name since the 2026-12-07 hands-on test. No line for the tools: the copy that runs it
# (re-test Q-29); the base policy "written", its role glued to "role" (Q-32, Q-08).
PREPARE_GOLDEN = f"""\
dfr-prepare.sh: AWS preparation of DSQL cluster exampleclusterid0123456789
in ap-northeast-2, for /etc/dsql-fallback-replicator/config.yaml

  ✓ the Kinesis stream dfr-cdc: created; records up to 10 MiB, kept 168h,
    encrypted
  ✓ the CDC role dfr-dsql-cdc-{H8}: created; this cluster's streams
    write to dfr-cdc (policy dfr-dsql-cdc-kinesis-{H8})
  ✓ the CDC stream cdc-new: created, ACTIVE; into dfr-cdc
  ✓ the host's base policy dsql-fallback-replicator-{H8} on the
    role dfr-host: written; Kinesis, DSQL, CloudWatch metrics
  ✓ the parameter group dfr-{H8} (aurora-mysql8.0): created; nothing to
    copy from the original's group app-params (binlog and GTID ones left
    out); set: binlog_format OFF, max_allowed_packet 64 MiB,
    log_bin_trust_function_creators 1

done: 5 AWS resources are created

next: [admin shell] once the migration's replication has stopped:
    cd ~/dfr-setup && ./dfr-run clone
"""


def test_the_preparation_s_default_screen_is_one_line_per_step(tmp_path: Path) -> None:
    """D34: the steps, line 1 and the next step (G04); VERBOSE=yes adds each aws call on stderr."""
    ran = prepare(tmp_path / "default")
    assert ran.code == 0, ran.err
    assert (ran.out, ran.err) == (PREPARE_GOLDEN, "")
    verbose = prepare(tmp_path / "verbose", env={"VERBOSE": "yes"})
    assert verbose.out == PREPARE_GOLDEN
    assert verbose.err.splitlines() == [f"+ aws {call}" for call in verbose.calls]


@pytest.mark.parametrize("longest", [False, True])
def test_the_base_policy_s_line_says_written_and_never_ends_in_the_role(tmp_path: Path, longest: bool) -> None:
    """Re-test Q-32: the policy is put again on every run, and its line says so (``written``), as
    every other step says what it did. Q-08: "role" is glued to the role's name, so no line ends in
    "the role" with the name alone below it; with IAM's longest name (64 characters) too, every
    line at most 76 columns."""
    role = LONG_ROLE if longest else "dfr-host"
    script = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role=role, instance_id=INSTANCE)
    ran = run_script(script.replace("sleep 20", "sleep 0"), tmp_path, list(PREPARE), name="dfr-prepare.sh")
    assert ran.code == 0, ran.err
    lines = ("  ✓ the host's base policy " + ran.out.split("  ✓ the host's base policy ", 1)[1]).split("\n  ✓ ")[0]
    assert f"on the role {role}: written; Kinesis, DSQL, CloudWatch metrics" in flat(lines)
    for line in lines.splitlines():
        assert len(line) <= 76 and not line.endswith(" the role") and line.split()[-1:] != ["role"], lines
    assert lines.splitlines()[1].startswith(f"    role {role}:"), lines


@pytest.mark.parametrize("iam", [False, True])
@pytest.mark.parametrize("longest", [False, True])
def test_the_target_policy_s_line_says_written_and_never_ends_in_the_role(tmp_path: Path, longest: bool,
                                                                          iam: bool) -> None:
    """Re-test Q-32 and Q-08 for the clone's target policy (the access script's is the same line),
    as for the base policy above: ``written``, and "role" glued to the role's name; every line at
    most 76 columns with IAM's longest name too, and with rds-db:connect after the secrets."""
    role = LONG_ROLE if longest else "dfr-host"
    cfg = clone_config(credentials={"secret_arn": ORIGINAL_SECRET},
                       **({"admin_credentials": {"iam_auth": True, "username": "dfr_admin"}} if iam else {}))
    script = setup_cmd.render_clone(cfg, SERVICE_CONFIG, role=role, instance_id=INSTANCE,
                                    host_groups=["sg-0aaa1111bbbb2222c"])
    ran = run_script(script, tmp_path, ["*DbClusterResourceId*) echo cluster-ABCDEFGHIJ;;"] if iam else [])
    assert ran.code == 0, ran.err
    lines = ("  ✓ the host's target policy " + ran.out.split("  ✓ the host's target policy ", 1)[1]).split("\n  ✓ ")[0]
    granted = "the target's secrets and rds-db:connect" if iam else "the target's secrets"
    assert f"on the role {role}: written; {granted}" in flat(lines)
    for line in lines.splitlines():
        assert len(line) <= 76 and not line.endswith(" the role") and line.split()[-1:] != ["role"], lines
    assert lines.splitlines()[1].startswith(f"    role {role}:"), lines


def test_a_password_from_the_env_file_gets_neither_secret_nor_policy_as_the_summary_says(tmp_path: Path) -> None:
    """Re-test Q-36: the summary dfr-run shows before it asks claimed a secret of the clone's own
    and the host's target policy on every run. The secret is made only in place of an RDS-managed
    one (the original's is: a dedicated account's stays, test_a_dedicated_account_secret_stays),
    the policy only for a secret or IAM: a password from the env file gets neither step, and the
    summary says each condition."""
    summary = setup_cmd.RUN_SUMMARIES["clone"]
    assert "its own admin user secret if a configured one is RDS-managed" in summary
    assert "the host's target policy for a secret or IAM" in summary
    cfg = clone_config(credentials={"username": "dfr", "password_env": "DFR_TARGET_PASSWORD"})
    ran = run_script(clone_script(cfg), tmp_path)
    assert ran.code == 0, ran.err
    assert "target policy" not in ran.out and "secret" not in ran.out and "REPLICATOR_ROLE" not in ran.out
    assert not [c for c in ran.calls if c.startswith("iam ") or "--manage-master-user-password" in c]
    assert "\n\ndone: clone app-fallback is ready\n\nnext: [host] start replication before " in ran.out
    assert printed_problems(ran.out + ran.err) == []
    # dfr-run 6's preview has neither row either (G05): only what this run makes.
    preview = clone_script(cfg).split("if [[ ${DFR_TOOLS-} == 6 ]] && ! [[ $TARGET_EXISTS", 1)[1].split("\nfi\n", 1)[0]
    assert "admin secret|" not in preview and "host policy|" not in preview and "security group|" in preview


@pytest.mark.parametrize("kind", sorted(CONFIGS))
@pytest.mark.parametrize("label", [SERVICE_CONFIG, "/etc/dsql-fallback-replicator/rehearsal-ecommerce-production.yaml"])
def test_every_line_the_preparation_prints_pastes(tmp_path: Path, kind: str, label: str) -> None:
    cfg = CONFIGS[kind]()
    customer = [f"*KeyId*) echo {CMK};;", f"*describe-key*) printf 'CUSTOMER\\t{CMK}\\n';;"]
    ran = prepare(tmp_path, customer, cfg=cfg, label=label)
    assert ran.code == 0, ran.err
    assert printed_problems(ran.out + ran.err) == []
    assert leaked_aws_lines(ran) == [] and any(line.startswith("{") for line in ran.answers)
    assert all(line.startswith(("  ✓ ", "  · ", "    ")) for line in ran.out.splitlines() if line[:1] == " ")
    assert any(re.fullmatch(r"done: [45] AWS resources are created", line) for line in ran.out.splitlines())
    for command in printed_commands(ran.out):
        assert problems([Command(command, "admin shell")], here="admin shell") == []


# --------------------------------------------------------------------------- CloudFormation


def _template(cfg: ReplicatorConfig | None = None) -> dict[str, Any]:
    return yaml.load(setup_cmd.render_cloudformation(cfg or clone_config(), SERVICE_CONFIG), Loader=CfnLoader)


def test_the_template_names_come_from_the_deployment_and_the_stream_is_retained() -> None:
    template = _template()
    resources = template["Resources"]
    stream = resources["CdcKinesisStream"]
    assert stream["DeletionPolicy"] == "Retain" and stream["UpdateReplacePolicy"] == "Retain"
    assert stream["Properties"]["MaxRecordSizeInKiB"] == 10240
    role = resources["DsqlCdcRole"]["Properties"]
    assert role["RoleName"] == NAMES.cdc_role and role["Policies"][0]["PolicyName"] == NAMES.cdc_policy
    assert resources["ReplicatorPolicy"]["Properties"]["PolicyName"] == NAMES.host_policy
    assert resources["ReplicatorPolicy"]["Properties"]["PolicyDocument"] == setup_cmd.replicator_policy(
        clone_config(), setup_cmd.Names(clone_config()))
    assert set(template["Parameters"]) == {"ReplicatorRoleName"} and "Conditions" not in template
    create = template["Outputs"]["CreateCdcStream"]["Value"]
    assert f'"roleArn":"arn:aws:iam::111122223333:role/{NAMES.cdc_role}"' in create
    deployed = cfn_deploy(template, ReplicatorRoleName="dfr-host")
    assert set(deployed) == {"CdcKinesisStream", "DsqlCdcRole", "ReplicatorPolicy"}
    with pytest.raises(Refused, match="ReplicatorRoleName"):
        cfn_deploy(template, ReplicatorRoleName="<replicator-instance-role>")


def test_the_template_s_header_deploys_the_deployment_s_stack_and_warns_about_old_ones() -> None:
    text = setup_cmd.render_cloudformation(clone_config(), SERVICE_CONFIG)
    header = text.split("\nAWSTemplateFormatVersion", 1)[0].splitlines()
    commands = [line[4:] for line in header if line.startswith("#   ")]
    assert " ".join(c.removesuffix(" \\").strip() for c in commands) == (
        f"aws cloudformation deploy --template-file dfr-setup.yaml --stack-name {NAMES.cfn_stack} --capabilities "
        "CAPABILITY_NAMED_IAM --region ap-northeast-2 --parameter-overrides "
        'ReplicatorRoleName="<replicator-instance-role>"')
    assert all(len(line) <= 80 for line in header if line.startswith("#   "))      # 76 once copied
    # An earlier version's stack is not updated with this template (its CDC role would be replaced).
    assert "# A stack deployed with an earlier version's template is not compatible with this one: keep" in header
    assert not any("--stack-name dfr-setup " in line or line.endswith("--stack-name dfr-setup.") for line in header)
    assert "DbResourceId" not in text and "rds-db:connect" not in text.split("\nAWSTemplateFormatVersion", 1)[1]


def test_the_template_s_header_says_to_create_the_cdc_stream_once() -> None:
    """Re-test C-01: AWS::DSQL::Stream exists now. The stream stays out of the stack on purpose,
    and the header says to create it once: a second run makes a second stream."""
    text = setup_cmd.render_cloudformation(clone_config(), SERVICE_CONFIG)
    lines = text.split("\nAWSTemplateFormatVersion", 1)[0].splitlines()
    header = " ".join(line.removeprefix("#").strip() for line in lines)
    assert "has no resource for a DSQL CDC stream" not in header
    assert "Create the CDC stream once" in header and "CreateCdcStream output" in header
    assert "a second run makes a second stream" in header


# --------------------------------------------------------------------------- KMS (the preparation's)


CMK = "arn:aws:kms:ap-northeast-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab"


@pytest.mark.parametrize("customer", [False, True])
def test_a_customer_managed_stream_key_gets_kms_decrypt(tmp_path: Path, customer: bool) -> None:
    """The comments said a customer managed key needs kms:Decrypt; the policy never had it. The
    clone script leaves the base policy alone now, so a statement there stays."""
    cases = [f"*KeyId*) echo {CMK};;", f"*describe-key*) printf 'CUSTOMER\\t{CMK}\\n';;"] if customer else []
    ran = prepare(tmp_path, cases)
    assert ran.code == 0, ran.err
    statements = {s["Sid"]: s for s in json.loads(ran.file("dfr-replicator-policy.json"))["Statement"]}
    if not customer:
        assert "KinesisKmsDecrypt" not in statements
        return
    assert statements["KinesisKmsDecrypt"] == {
        "Sid": "KinesisKmsDecrypt", "Effect": "Allow", "Action": ["kms:Decrypt"], "Resource": CMK,
        "Condition": {"StringEquals": {"kms:ViaService": "kinesis.ap-northeast-2.amazonaws.com"}}}
    assert f"CloudWatch metrics, kms:Decrypt on the stream's customer managed key {CMK}" in flat(ran.out)


# --------------------------------------------------------------------------- cut short, exit status, size


def _renders() -> list[tuple[str, str]]:
    cfg = clone_config()
    return [("dfr-prepare.sh", setup_cmd.render_cli(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)),
            ("dfr-clone.sh", clone_script(cfg))]


@pytest.mark.parametrize("name, script", _renders())
def test_a_script_cut_short_runs_nothing(tmp_path: Path, name: str, script: str) -> None:
    """SSM keeps the first 24,000 characters of the output, and an empty file is what a failed
    dfr setup leaves: bash ran a cut script up to the cut."""
    lines = script.splitlines()
    assert lines[-1] == SCRIPT_END and sum(line.endswith("dfr-end") for line in lines) == 1
    end = len(script) - len(SCRIPT_END) - 1                  # where the last line starts
    assert script[end:] == SCRIPT_END + "\n" and script[end - 2:end] == "}\n"
    for keep in (0, len(script) // 4, len(script) // 2, end - 2, end, end + 3):
        ran = run_script(script[:keep], tmp_path / str(keep), name=name)
        assert ran.calls == [], keep


def _run_line(shell: str, directory: Path, name: str, log: str) -> subprocess.CompletedProcess[str]:
    form = "prepare" if name == "dfr-prepare.sh" else "clone"
    line = admin_shell_run(form)
    assert f" {name} " in line and f"tee {log})" in line
    return subprocess.run([shell, "-c", line], cwd=directory, capture_output=True, text=True, timeout=30)


@pytest.mark.parametrize("shell_name", ["bash", "zsh"])
def test_the_run_line_refuses_a_cut_script_and_keeps_the_exit_status(tmp_path: Path, shell_name: str) -> None:
    """The line is pasted into zsh on a Mac or bash in CloudShell."""
    shell = shutil.which(shell_name)
    if shell is None:
        pytest.skip(f"{shell_name} is not installed")
    bash_or_skip()
    for name, log in (("dfr-prepare.sh", "prepare.log"), ("dfr-clone.sh", "clone.log")):
        directory = tmp_path / name
        directory.mkdir()
        (directory / name).write_text("")                                   # setup failed on the host
        assert _run_line(shell, directory, name, log).returncode == 1
        assert not (directory / log).exists()
        (directory / name).write_text("set -euo pipefail\nmain() {\n  echo ran\n")      # cut short
        assert _run_line(shell, directory, name, log).returncode == 1
        (directory / name).write_text(f"main() {{\n  echo ran; exit 3\n}}\n{SCRIPT_END}\n")
        done = _run_line(shell, directory, name, log)
        assert done.returncode == 3 and (directory / log).read_text() == "ran\n"      # not tee's 0
        (directory / name).write_text(f"main() {{\n  echo ran\n}}\n{SCRIPT_END}\n")
        assert _run_line(shell, directory, name, log).returncode == 0


# The SSM output limit (get-command-invocation StandardOutputContent) and a configuration with
# long names (the review of K5, _large): a 128-character Kinesis stream name (Kinesis's longest), a
# 64-character instance role (IAM's) and an 80-character rehearsal path; two secrets, an SNS topic
# and table overrides. WIRE_VALUES have AWS's longest lengths of all (a 256-character topic, 5
# security groups): their plain renders are the largest (F3 of the packed transport's review).
SSM_LIMIT = 24_000
# The budgets since the packed transport (benchmark rank 15). The admin shell asks every script
# --packed (gzip -9, then base64: setup_cmd.packed), so what Session Manager's 24,000-character cut
# sees is the packed text, ASCII, a character a byte.
#
# WIRE_BUDGET: the packed text of every form, measured with WIRE_VALUES, values that do not compress
# (P7 of its review: the _large values have little entropy, '0123456789' * 8, and pack to almost
# nothing). 600 under SSM_LIMIT for the AWS CLI's newline and zlib's versions. The runtime limit
# stays SSM_LIMIT, in setup_cmd._fits.
#
# PLAIN_CAP: the plain text of every form with the _large values and with WIRE_VALUES, whose
# lengths are AWS's longest (lengths make the plain size, not entropy). Test-only: the worst marginal cost measured is 0.61 wire characters per added plain byte
# (unique prose), 0.12 for bash that repeats the scripts' own words, so a script that grows to the
# cap in bash and prose stays under WIRE_BUDGET; at 40,000 the worst preparation is still a file one
# reads before running it (F6). Past about 42,000 the wire could bind first; at 30,000 counting bytes
# would come back within a few changes. 41,000 since the screen redesign of 2026-12-18 (G04): the
# preparation asks itself (the account check, its preview and the run it goes on from, the
# question) and its dfr-run keeps tools 5's view for the other forms, 39,959 at its worst with a
# wire of 18,805; the wire's bound above still holds at the cap. 41,500 since the review of that
# redesign: the account check's error code (cannot tell: AWS refused the account check), the
# resume's kind AWS goes on with counted as done, the question kept in the log at a Ctrl-C, and
# dfr-run's cancel while it gets the script kept in the log too (the preparation's bootstrap
# holds dfr-run): 41,422 at its worst with a wire of 19,413, under the ~42,000 where the wire
# could bind first. 42,000 since decisions A and C of the 2026-12-20 retest: the live line's count
# (STEPS_DONE of STEPS) and the cut that keeps the count and the time, the time cyan, the end
# lines' counts, and a ! row yellow on its whole line (paint, which cmd now shares): 41,882 at its
# worst with a wire of 19,721, at the ~42,000 and no further. 42,150 since the retest guide check
# of 2026-12-21, the bytes it needs and no more: the live line fitted with its time at its widest
# (wide, in tick and wait_until) and the earlier policy asked about before the host policy is
# written: 42,149 at its worst with a wire of 19,850. 42,190 since that check's resumed clone, the
# same day and the same way: the live line's estimate in whole minutes, rounded up (tick): 42,188 at
# its worst with a wire of 19,883. 42,390 since the retest of 2026-12-23: end's cause names the
# action AWS denied ("<action> denied", with its own next:), in every script: 42,380 at its worst
# with a wire of 19,972. 42,610 since dfr-fetch, which the preparation writes, names it too, as
# the scripts' end does (error: ssm:SendCommand denied, AWS's answer under details:): 42,604 at its
# worst with a wire of 20,020. 42,620 since the run-word sweep of 2026-12-24: the preparation's
# Kinesis comment says replication, not run (the longest outage replication survives): 42,612 at
# its worst with a wire of 20,020. 42,730 since the access script waits until AWS has applied the
# host's target policy, as the clone's does (the test of 2026-12-24, setup_cmd._permission_lines):
# it is the largest now, 42,724 at its worst. The ~42,000 above was the first release's bound; from these sizes,
# at 0.61 a byte, the wire could bind first only past about 48,000.
#
# History: the plain budgets were 23,400 each since the review of K5 (D17's 20,000, then 22,000,
# 23,000, 22,200 ... as the scripts grew), kept by compacting the bash (one-letter locals, the
# stream's ARN a mark sed fills in, cmd and wrap's arithmetic), in UTF-8 bytes since the visual style
# v2 (V2-18), with a 23,700 ceiling for the 63-character canary schema's teardown. Retired with them;
# the one-letter locals were made readable names in batch E (STYLE rule 45).
WIRE_BUDGET = 23_400
PLAIN_CAP = 42_730
# What an older client (tools 4, an older block) may get plain through Session Manager: past it, the
# host refuses on stderr (setup_cmd.SSM_SAFE, commands._emit).
SSM_SAFE = 23_400


def _bytes(script: str) -> int:
    """A script's plain size: UTF-8 bytes (Session Manager's agent cuts by byte index)."""
    return len(script.encode())
LONG_STREAM = "mysql-dsql-migrator-cdc-production-stream-" + "0123456789" * 8 + "abcdef"
LONG_ROLE = "ecommerce-production-replicator-instance-role-0123456789abcdefgh"
LONG_PATH = "/etc/dsql-fallback-replicator/rehearsal-ecommerce-production-2026-12-07-new.yaml"


def _large(engine: str, platform: str, variant: str) -> ReplicatorConfig:
    host = ("ecommerce-production-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
            if platform == "aurora" else "ecommerce-production-fallback.c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com")
    target: dict[str, Any] = {
        "engine": engine, "platform": platform, "host": host, "clone_of": "ecommerce-production", "database": "shop",
        "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:"
                                      "rds!cluster-0a1b2c3d-4e5f-6a7b-8c9d-0e1f2a3b4c5d-AbC123"}}
    if variant == "two-secrets":
        target["admin_credentials"] = {
            "secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:prod/aurora/dfr-admin-XyZ789"}
    if variant == "iam":
        target["credentials"] = {"iam_auth": True, "username": "dfr_run"}
        target["admin_credentials"] = {"iam_auth": True, "username": "dfr_admin"}
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": "abcdefghijklmnopqrstuvwxyz",
                   "kinesis_stream_arn": f"arn:aws:kinesis:ap-northeast-2:111122223333:stream/{LONG_STREAM}"},
        "target": target,
        "mapping": {"table_overrides": {"app.orders": "shop.orders", "app.refunds": "billing.refunds"}},
        "observability": {"sns_topic_arn": "arn:aws:sns:ap-northeast-2:111122223333:dfr-production-alerts"}})


def _random(rng: random.Random, length: int, alphabet: str = string.ascii_letters + string.digits) -> str:
    return "".join(rng.choice(alphabet) for _ in range(length))


# WIRE_VALUES (P7): seeded random values at AWS's longest, which deflate cannot shrink: a Kinesis
# stream name of 128, an instance role of 64, an SNS topic name of 256, the secrets' 6-character
# suffixes, 5 security groups (an interface's most) and a configuration path of 80.
_RNG = random.Random(15)
WIRE_VALUES = {
    "stream": _random(_RNG, 128),
    "role": _random(_RNG, 64),
    "topic": _random(_RNG, 256),
    "suffixes": (_random(_RNG, 6), _random(_RNG, 6)),
    "groups": [f"sg-{_random(_RNG, 17, '0123456789abcdef')}" for _ in range(5)],
    "path": f"/etc/dsql-fallback-replicator/{_random(_RNG, 80 - 35)}.yaml",
}


def _wire(engine: str, platform: str, variant: str, schema: str = "dfr") -> ReplicatorConfig:
    """``_large`` with WIRE_VALUES in place of its names, and ``schema`` for source.canary_schema."""
    document = _large(engine, platform, variant).model_dump(mode="json", exclude_none=True)
    document["source"]["kinesis_stream_arn"] = (
        f"arn:aws:kinesis:ap-northeast-2:111122223333:stream/{WIRE_VALUES['stream']}")
    document["source"]["canary_schema"] = schema
    document["observability"]["sns_topic_arn"] = f"arn:aws:sns:ap-northeast-2:111122223333:{WIRE_VALUES['topic']}"
    target = document["target"]
    first, second = WIRE_VALUES["suffixes"]
    if variant != "iam":
        target["credentials"]["secret_arn"] = target["credentials"]["secret_arn"].rsplit("-", 1)[0] + f"-{first}"
    if variant == "two-secrets":
        target["admin_credentials"]["secret_arn"] = (
            target["admin_credentials"]["secret_arn"].rsplit("-", 1)[0] + f"-{second}")
    return ReplicatorConfig.model_validate(document)


def _with_schema(cfg: ReplicatorConfig, schema: str) -> ReplicatorConfig:
    document = cfg.model_dump(mode="json", exclude_none=True)
    document["source"]["canary_schema"] = schema
    return ReplicatorConfig.model_validate(document)


MATRIX = [(engine, platform, variant) for engine in ("aurora-mysql", "aurora-postgresql")
          for platform in ("aurora", "rds") for variant in ("secret", "two-secrets", "iam")]


def _scripts(cfg: ReplicatorConfig, label: str, role: str, groups: list[str]) -> dict[str, str]:
    """Every form the admin shell fetches, for one configuration: the preparation, the clone, the
    stream and the AWS part of a teardown in every canary state of its record, and before the
    clone (no final reports, no canary state)."""
    from dsql_fallback_replicator.cli import setup_forms
    from .test_setup_forms import record

    def teardown(**changes: Any) -> str:
        return setup_forms.render_teardown(cfg, label, record=record(
            role=role, kinesis_stream_arn=cfg.source.kinesis_stream_arn, clone="ecommerce-production-fallback",
            original="ecommerce-production", **changes))

    scripts = {"prepare": setup_cmd.render_cli(cfg, label, role=role, instance_id=INSTANCE),
               "clone": setup_cmd.render_clone(cfg, label, role=role, instance_id=INSTANCE, host_groups=groups),
               "stream": setup_forms.render_stream(cfg, label, role=role, instance_id=INSTANCE)}
    for canary in (None, "unchecked", "failed"):
        scripts[f"teardown {canary}"] = teardown(canary=canary)
    scripts["teardown before the clone"] = teardown(final_reports={})
    return scripts


def _plain_sizes(schema: str = "dfr") -> dict[tuple[str, ...], int]:
    """Every form's plain size with the _large values, for the service's file and the longest path."""
    sizes = {}
    for engine, platform, variant in MATRIX:
        cfg = _with_schema(_large(engine, platform, variant), schema)
        for label in (SERVICE_CONFIG, LONG_PATH):
            for form, script in _scripts(cfg, label, LONG_ROLE, ["sg-0aaa1111bbbb2222c", "sg-0ddd3333eeee4444f"]).items():
                sizes[engine, platform, variant, label, form] = _bytes(script)
    return sizes


def _wire_scripts(schema: str = "dfr") -> dict[tuple[str, ...], str]:
    """Every form's script with WIRE_VALUES, for the service's file and their path."""
    scripts = {}
    for engine, platform, variant in MATRIX:
        cfg = _wire(engine, platform, variant, schema)
        for label in (SERVICE_CONFIG, WIRE_VALUES["path"]):
            for form, script in _scripts(cfg, label, WIRE_VALUES["role"], WIRE_VALUES["groups"]).items():
                scripts[engine, platform, variant, label, form] = script
    return scripts


def _wire_sizes(schema: str = "dfr") -> dict[tuple[str, ...], int]:
    """Every form's packed length with WIRE_VALUES, for the service's file and their path."""
    return {key: len(setup_cmd.packed(script)) for key, script in _wire_scripts(schema).items()}


def test_the_wire_values_are_at_aws_s_longest() -> None:
    assert (len(LONG_STREAM), len(LONG_ROLE), len(LONG_PATH)) == (128, 64, 80)
    assert (len(WIRE_VALUES["stream"]), len(WIRE_VALUES["role"]), len(WIRE_VALUES["topic"])) == (128, 64, 256)
    assert len(WIRE_VALUES["path"]) == 80 and len(WIRE_VALUES["groups"]) == 5
    assert all(len(suffix) == 6 for suffix in WIRE_VALUES["suffixes"])
    # Each value is in the scripts it should weigh on: the topic in the preparation, the secrets'
    # suffixes and the groups in the clone, the stream, role and path in every form.
    scripts = _scripts(_wire("aurora-mysql", "aurora", "two-secrets"), WIRE_VALUES["path"], WIRE_VALUES["role"],
                       WIRE_VALUES["groups"])
    assert WIRE_VALUES["topic"] in scripts["prepare"]
    assert all(value in scripts["clone"] for value in (*WIRE_VALUES["suffixes"], *WIRE_VALUES["groups"]))
    for value in (WIRE_VALUES["stream"], WIRE_VALUES["role"], WIRE_VALUES["path"]):
        assert all(value in script for script in scripts.values()), value


def test_every_form_is_under_the_wire_budget_packed() -> None:
    """What crosses Session Manager, packed, with values deflate cannot shrink: every form (the
    stream's too, which had no budget plain), the teardown in every canary state, with the canary
    schema dfr and with 63 characters (PostgreSQL's longest name, over the old plain budget)."""
    sizes = {**_wire_sizes(), **{(*key, "schema 63"): size for key, size in _wire_sizes("c" * 63).items()}}
    assert max(sizes.values()) <= WIRE_BUDGET < SSM_LIMIT, sizes
    assert {key[4] for key in sizes} >= {"prepare", "clone", "stream", "teardown None"}


def test_every_form_is_under_the_plain_cap() -> None:
    """The plain text, with the _large values' lengths and with WIRE_VALUES' (AWS's longest: a
    256-character topic and 5 security groups make the largest preparation and clone, F3 of the
    packed transport's review): a soft cap, test-only (the runtime limit is the wire's), that keeps
    the scripts files one reads before running them (F6)."""
    sizes = {**_plain_sizes(), **{(*key, "schema 63"): size for key, size in _plain_sizes("c" * 63).items()}}
    for schema in ("dfr", "c" * 63):
        sizes.update({(*key, "wire", schema): _bytes(script) for key, script in _wire_scripts(schema).items()})
    assert max(sizes.values()) <= PLAIN_CAP, sizes
    worst = {form: max(size for key, size in sizes.items() if key[4] == form) for form in ("prepare", "clone")}
    wire = {form: max(size for key, size in sizes.items() if key[4] == form and "wire" in key) for form in worst}
    assert wire == worst, (wire, worst)                       # WIRE_VALUES' lengths are the longest


def _existing(cfg: ReplicatorConfig) -> ReplicatorConfig:
    """``cfg`` (``_large`` or ``_wire``) as a database that exists now (batch F): no clone_of,
    target.existing the identifier its endpoint names, the baseline a snapshot."""
    document = cfg.model_dump(mode="json", exclude_none=True)
    target = document["target"]
    target.pop("clone_of", None)
    target["existing"] = target["host"].split(".", 1)[0]
    document["baseline"] = {"mode": "snapshot"}
    return ReplicatorConfig.model_validate(document)


def _access_scripts(make: Any, role: str, groups: list[str], label: str) -> dict[tuple[str, ...], str]:
    """The access script (batch F, G2-D) of every engine, platform and credential variant, with no
    record and with a recorded rule on the last of ``groups`` (``INGRESS_GROUP``'s longest case)."""
    from dsql_fallback_replicator.cli import setup_access
    from dsql_fallback_replicator.config.model import AccessRecord

    scripts = {}
    for engine, platform, variant in MATRIX:
        cfg = _existing(make(engine, platform, variant))
        assert cfg.target.existing is not None
        recorded = AccessRecord(database=cfg.target.existing, reached=True, ingress_rule="sgr-0123456789abcdef0",
                                ingress_group=groups[-1], source_group=groups[0], port=cfg.target.effective_port)
        for name, record in (("none", None), ("recorded", recorded)):
            scripts[engine, platform, variant, label, f"access {name}"] = setup_access.render_access(
                cfg, label, role=role, instance_id=INSTANCE, host_groups=groups, record=record)
    return scripts


def test_the_access_script_is_under_the_wire_budget_packed_and_the_plain_cap() -> None:
    """The access script (a form no older tools know, so it need not come plain to them): packed
    under WIRE_BUDGET with WIRE_VALUES, plain under PLAIN_CAP with them and with the _large values,
    for the service's file and the longest path."""
    scripts: dict[tuple[str, ...], str] = {}
    for label in (SERVICE_CONFIG, WIRE_VALUES["path"]):
        scripts.update(_access_scripts(_wire, WIRE_VALUES["role"], WIRE_VALUES["groups"], label))
    for label in (SERVICE_CONFIG, LONG_PATH):
        scripts.update({(*key, "large"): script for key, script in _access_scripts(
            _large, LONG_ROLE, ["sg-0aaa1111bbbb2222c", "sg-0ddd3333eeee4444f"], label).items()})
    assert WIRE_VALUES["role"] in scripts["aurora-mysql", "aurora", "two-secrets", SERVICE_CONFIG, "access none"]
    plain = {key: _bytes(script) for key, script in scripts.items()}
    assert max(plain.values()) <= PLAIN_CAP, plain
    wire = {key: len(setup_cmd.packed(script)) for key, script in scripts.items() if "large" not in key}
    assert max(wire.values()) <= WIRE_BUDGET < SSM_LIMIT, wire


@pytest.mark.parametrize("form", ["prepare", "clone", "stream", "teardown None"])
def test_the_packed_text_unpacks_to_the_script_and_is_ascii_in_lines_of_76(form: str) -> None:
    """The packed text (setup_cmd.packed): gzip then MIME base64, unpacked byte for byte, the same
    for the same script, ASCII (a character a byte on the wire), every line of 76 characters or
    fewer ending in a newline; gzip's magic first, a name-less header with mtime 0."""
    import base64
    import gzip

    script = _scripts(_large("aurora-mysql", "aurora", "two-secrets"), LONG_PATH, LONG_ROLE, ["sg-0aaa1111bbbb2222c"])[form]
    wire = setup_cmd.packed(script)
    assert gzip.decompress(base64.b64decode(wire)).decode() == script
    assert setup_cmd.packed(script) == wire
    assert wire.isascii() and wire.endswith("\n")
    lines = wire.split("\n")[:-1]
    assert all(0 < len(line) <= 76 for line in lines) and all(len(line) == 76 for line in lines[:-1])
    member = base64.b64decode(wire)
    assert member[:4] == b"\x1f\x8b\x08\x00" and member[4:8] == b"\x00\x00\x00\x00"     # no name, mtime 0
    assert len(wire) < _bytes(script) * 0.6


def test_older_tools_get_every_stream_plain_and_the_clone_s_and_teardown_s_refusal(tmp_path: Path) -> None:
    """The rule since batch D's review (STYLE rule 24, rule 35): every stream stays within SSM_SAFE
    plain, so an admin shell whose tools are older than 5 fetches it as before. The typical
    teardown has been over since batch C (its check of what is newer than its record, the
    benchmark review of 2026-12-09, rank 1 B), and the typical clone is over since batch D's
    review: its refusal of a target there already that is not dfr's and the earlier of two
    times without a pin (D-SAFE-3, D-SAFE-2) needed the bytes, on purpose (nobody holds tools
    older than 5 yet). Asked for plain through Session Manager, each gets the host's refusal
    (commands._too_long_unpacked, exit 2, nothing on stdout) with the tools-only block and its
    run line under then:: the scripts of the cut over day and of the teardown are fetched by
    tools 5, never cut. The change that next breaks a stream's decides what older tools get from
    then on (STYLE rule 24)."""
    from dsql_fallback_replicator import runnable
    from dsql_fallback_replicator.cli import setup_forms
    from .setup_harness import host_setup
    from .test_setup_forms import record

    cfg = clone_config()
    clone = setup_cmd.render_clone(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                   host_groups=["sg-0aaa1111bbbb2222c"])
    stream = setup_forms.render_stream(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
    teardown = setup_forms.render_teardown(cfg, SERVICE_CONFIG, record=record())
    assert _bytes(stream) <= SSM_SAFE, _bytes(stream)
    # Every stream, at the _large values' lengths and at AWS's longest (WIRE_VALUES).
    streams = [size for key, size in _plain_sizes().items() if key[4] == "stream"]
    streams += [_bytes(script) for key, script in _wire_scripts().items() if key[4] == "stream"]
    assert max(streams) <= SSM_SAFE, max(streams)
    assert _bytes(clone) > SSM_SAFE and _bytes(teardown) > SSM_SAFE, (_bytes(clone), _bytes(teardown))
    assert setup_cmd.SSM_SAFE == SSM_SAFE and setup_cmd.SSM_LIMIT == SSM_LIMIT
    # Through Session Manager (the agent among the ancestors, stdin a pipe), plain as tools 4 ask.
    done = host_setup(tmp_path / "stream", cfg, ["setup", "stream"], role="dfr-host", record=record())
    assert done.code == 0 and done.err == "" and _bytes(done.out) <= SSM_SAFE, done.err
    for form, script, then in (
            ("clone", clone, "then: [admin shell] create the clone with the new tools, not from a copy fetched "
                             "before (getting started, Create the clone):"),
            # The AWS part in the host part's words (G11-03, host_state.AWS_PART_NOTE), with no citation.
            ("teardown", teardown, "then: [admin shell] delete the AWS resources with the new tools, not from a "
                                   "copy fetched before:")):
        done = host_setup(tmp_path / form, cfg, ["setup", form], role="dfr-host", record=record())
        assert (done.code, done.out) == (2, ""), (form, done.err)
        shown = " ".join(done.err.split())
        assert shown.startswith(f"error: the {form} script is {_bytes(script):,} bytes, too long to come unpacked "
                                f"through Session Manager ({SSM_SAFE:,} at most)"), shown
        assert "-- copy from here" in done.err and "DFR_TOOLS_ONLY=yes" in done.err
        assert then in shown, shown
        assert done.err.rstrip("\n").endswith(runnable.run_command(form, SERVICE_CONFIG).text)


@pytest.mark.parametrize("form", ["prepare", "clone", "stream", "teardown"])
def test_a_script_over_what_session_manager_passes_on_is_refused_naming_its_heaviest_values(form: str) -> None:
    """A script whose packed text Session Manager would cut (over SSM_LIMIT) is not printed: an
    error that says how long it would be packed and names the values that take the most room
    packed (ranked by their own compressed size), each with its length, and the way on (the review
    of K5). An incompressible path stands in for any long value: random characters pack to
    about one wire character each (a repeated one packs to almost nothing), and 20,000 put even
    the stream's past it."""
    from dsql_fallback_replicator.errors import ReplicatorError
    from dsql_fallback_replicator.exit_codes import ExitCode
    from dsql_fallback_replicator.cli import setup_forms
    from .test_setup_forms import record

    cfg = _large("aurora-mysql", "aurora", "two-secrets")
    path = f"/etc/dsql-fallback-replicator/{_random(random.Random(15), 20_000)}.yaml"
    render = {
        "prepare": lambda: setup_cmd.render_cli(cfg, path, role=LONG_ROLE, instance_id=INSTANCE),
        "clone": lambda: setup_cmd.render_clone(cfg, path, role=LONG_ROLE, instance_id=INSTANCE,
                                                host_groups=["sg-0aaa1111bbbb2222c"]),
        "stream": lambda: setup_forms.render_stream(cfg, path, role=LONG_ROLE, instance_id=INSTANCE),
        "teardown": lambda: setup_forms.render_teardown(cfg, path, record=record(
            role=LONG_ROLE, kinesis_stream_arn=cfg.source.kinesis_stream_arn, clone="ecommerce-production-fallback",
            original="ecommerce-production")),
    }[form]
    with pytest.raises(ReplicatorError) as raised:
        render()
    error = raised.value
    assert error.exit_code == ExitCode.CONFIG_ERROR
    name = {"prepare": "preparation"}.get(form, form)
    found = re.fullmatch(rf"the {name} script would be (\d+,\d{{3}}) bytes packed, more than the 24,000"
                         r" that Session Manager passes on", error.what)
    assert found and int(found[1].replace(",", "")) > SSM_LIMIT, error.what
    assert error.why.startswith("its values that take the most room packed: the configuration's path (20,035"
                                " characters), "), error.why
    assert error.why.count(" characters)") == 3
    assert error.action == "shorten one of them in the configuration, then print the script again"
    # The repeated path of 3,000 characters that the plain measure refused now fits packed.
    repeated = "/etc/dsql-fallback-replicator/" + "r" * 3_000 + ".yaml"
    assert setup_cmd.render_cli(cfg, repeated, role=LONG_ROLE, instance_id=INSTANCE).endswith("# dfr-end\n")


# --------------------------------------------------------------------------- the merged review's findings


@pytest.mark.parametrize(("platform", "host", "placeholder", "resource_id"), [
    ("aurora", HOST, "<DbClusterResourceId>", "cluster-ABCDEF"),
    ("rds", RDS_HOST, "<DbiResourceId>", "db-ABCDEF")])
def test_rds_db_connect_names_the_new_target_for_every_iam_user(tmp_path: Path, platform: str, host: str,
                                                                placeholder: str, resource_id: str) -> None:
    """The policy's statements are one line each: sed without g filled in the first user's ARN
    only, and run's account (dfr_run, after dfr_admin) could not connect on the cut over day."""
    cfg = clone_config(platform=platform, host=host, credentials={"username": "dfr_run", "iam_auth": True},
                       admin_credentials={"username": "dfr_admin", "iam_auth": True})
    script = clone_script(cfg).replace(setup_cmd.RESTORE_TIME, "2026-12-01T04:00:00Z")
    ran = run_script(script, tmp_path, [f"*ResourceId*) echo {resource_id};;", f"*Endpoint*) echo {host};;"])
    assert ran.code == 0, ran.err
    policy = ran.file("dfr-target-policy.json")
    assert placeholder not in policy
    [statement] = json.loads(policy)["Statement"]
    assert statement["Sid"] == "TargetIamAuth" and statement["Resource"] == [
        f"arn:aws:rds-db:ap-northeast-2:111122223333:dbuser:{resource_id}/{user}" for user in ("dfr_admin", "dfr_run")]
    assert any(c.startswith("iam put-role-policy") for c in ran.calls)
    assert set(host_values(ran)) == {"target.host", "baseline.start", "baseline.cutover_at"}


def test_a_policy_with_a_resource_id_placeholder_left_is_not_attached(tmp_path: Path) -> None:
    cfg = clone_config(credentials={"username": "dfr_run", "iam_auth": True})
    script = clone_script(cfg).replace("$RESOURCE_ID/g", "$RESOURCE_ID/1")         # an edit that misses one
    script = script.replace("<DbClusterResourceId>/dfr_run", "<DbClusterResourceId><DbClusterResourceId>/dfr_run")
    ran = run_script(script, tmp_path, ["*ResourceId*) echo cluster-ABCDEF;;"])
    assert ran.code == 1
    # The rows say what is in place and what is left (G05).
    assert ("dfr-target-policy.json still has a resource id placeholder: not attached\n\n"
            "stopped at the host's target policy: a step failed\n"
            "  done   clone and instance available\n"
            "  to do  the host's target policy, reach and configuration\n\nnext: ") in ran.err
    assert not any(c.startswith("iam put-role-policy") for c in ran.calls)


WARNING = 'echo "PythonDeprecationWarning: this Python is no longer supported" >&2'


def test_a_warning_on_stderr_is_not_part_of_the_command_id(tmp_path: Path) -> None:
    ran = run_script(clone_script(), tmp_path, [f'"ssm send-command"*) {WARNING}; echo command-1;;'])
    assert ran.code == 0, ran.err
    invocations = [c for c in ran.calls if c.startswith("ssm get-command-invocation")]
    assert invocations and all("--command-id command-1 " in c for c in invocations)


def test_a_warning_on_stderr_is_not_part_of_the_cdc_stream_id(tmp_path: Path) -> None:
    ran = prepare(tmp_path, [f'"dsql create-stream"*) {WARNING}; echo cdc-new;;'])
    assert ran.code == 0, ran.err
    assert "✓ the CDC stream cdc-new: created, ACTIVE; into dfr-cdc" in ran.out
    assert [c for c in ran.calls if c.startswith("dsql get-stream")][-1].endswith(
        "--stream-identifier cdc-new --query status --output text")


def _wait_probe() -> str:
    return _probe("wait_until 120 available X aws rds x\necho done")


@pytest.mark.parametrize("state", ["restore-error", "inaccessible-encryption-credentials", "storage-full",
                                   "insufficient-capacity", "deleting", "incompatible-restore", "failed", "FAILED",
                                   "DELETING", "inaccessible-encryption-credentials-recoverable\\tcreating"])
def test_a_state_that_will_not_become_ready_stops_the_wait(tmp_path: Path, state: str) -> None:
    """These kept the wait going for 45 (an Aurora instance) or 120 minutes (an RDS restore)."""
    ran = run_script(_wait_probe(), tmp_path, [f"*) printf '{state}\\n';;"], defaults=(), name="probe.sh")
    assert ran.code == 1 and ran.out == ""
    assert flat(ran.err) == f"X is {state.replace(chr(92) + 't', ', ')}: it will not become ready"
    assert len(ran.calls) == 1


def test_a_state_on_the_way_keeps_the_wait(tmp_path: Path) -> None:
    ran = run_script(_wait_probe(), tmp_path,
                     ["*) if [ -e up ]; then echo available; else touch up; echo backing-up; fi;;"],
                     defaults=(), name="probe.sh")
    assert ran.code == 0 and ran.out.splitlines()[-1] == "done", ran.err


def test_the_host_security_groups_are_none_off_ec2() -> None:
    from dsql_fallback_replicator.host import ec2_security_group_ids

    assert ec2_security_group_ids({"AWS_EC2_METADATA_DISABLED": "true"}) is None
