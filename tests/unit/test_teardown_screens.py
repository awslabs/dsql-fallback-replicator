# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The AWS part of the teardown in the admin shell (the 2026-12-18 redesign, G11-05 to G11-11):
``./dfr-run teardown`` checks the shell's AWS account against the record's and reads what is
there under one live line, previews every delete by its kind and exact name, the clone's
deletion protection when it turns it off and the final snapshot it keeps (billed, R-06), and asks
for teardown itself (``setup_forms.render_teardown``). Its steps go to
``~/dfr-setup/teardown.log``; a stop says where and why on line 1 with the rows done and to do;
the end, ``done: the fallback is taken down``, names what is now yours in ``left`` rows. A run
after a stop finishes the teardown its state file names (decision 4). Each screen is run in a
pseudo-terminal, as a person's shell runs it, and compared line by line."""

from __future__ import annotations

import os
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Sequence

from dsql_fallback_replicator.cli import output, setup_cmd, setup_forms

from .setup_harness import DEFAULTS, INSTANCE, bash_or_skip, denied, not_found
from .test_prepare_screens import _ended, _ends, _env, _frames, _typed
from .test_setup_forms import ACCOUNT, STREAM, tag_and_time, teardown_script

RUN = "cd ~/dfr-setup && ./dfr-run teardown"
# The header counts the deletes (8 of _rows()'s rows: not the final snapshot kept nor what stays;
# the 2026-12-19 retest, problem 73).
HEAD = "would delete 8 in ap-northeast-2, account 111122223333 (cannot be undone):"
QUESTION = "Type teardown to delete them (Enter cancels): "
ONE = "Type teardown to delete it (Enter cancels): "
STAYS = "  stays            the original app, the DSQL cluster"
AGAIN = ["next: [admin shell] to go ahead after all, run it again:", "    cd ~/dfr-setup && ./dfr-run teardown"]
HOST = f"  left  the host {INSTANCE} (running)"
EXPIRED = ('*"wait db-cluster-deleted"*) echo "Waiter DBClusterDeleted failed: An error occurred (ExpiredToken):'
           ' The security token included in the request is expired" >&2; exit 255;;')
# Everything of run 1 gone but the parameter group (AWS finished the clone after the stop).
GONE = ('*"dsql list-streams"*) :;;',
        f'*"kinesis describe-stream-summary"*) {not_found("ResourceNotFoundException")};;',
        f'*"iam get-role --role-name dfr-dsql-cdc-c3611d53"*) {not_found("NoSuchEntity")};;',
        f'*"get-role-policy --role-name ecommerce-host-role"*) {not_found("NoSuchEntity")};;',
        f'*TagList*) {not_found("DBClusterNotFoundFault")};;',
        '*group-name,Values*) :;;')
NOTHING = (*GONE, f'*"describe-db-cluster-parameter-groups"*) {not_found("DBParameterGroupNotFound")};;')


def _snapshot(day: datetime | None = None) -> str:
    return f"app-fallback-dfr-final-{(day or datetime.now(timezone.utc)):%Y%m%d}"


def _rows(snapshot: str | None = None, clone: str = "app-fallback (deletion protection off first)") -> list[str]:
    return ["  DSQL CDC stream  wxyz2345abcd6789efgh0ijklm",
            "  Kinesis stream   dfr-cdc",
            "  CDC role         dfr-dsql-cdc-c3611d53",
            "  host policy      dsql-fallback-replicator-c3611d53",
            "  host policy      dsql-fallback-replicator-target-c3611d53",
            f"  clone            {clone}",
            *([] if snapshot == "" else [f"  final snapshot   {snapshot or _snapshot()} (kept, billed)"]),
            "  security group   dfr-fallback-db-app-fallback",
            "  parameter group  dfr-c3611d53",
            STAYS]


def _home(tmp_path: Path, arms: Sequence[str] = (), *, tools5: bool = False, **changes: Any) -> Path:
    """~/dfr-setup with dfr-run (this version's, or tools 5's frozen one), a dfr-fetch that says it
    got the script from the host, the teardown's script of a record that deletes the clone, and a
    stub aws answering ``arms`` first, then an account where everything of the deployment is
    there (``test_setup_forms.ACCOUNT``)."""
    home = tmp_path / "home"
    setup = home / "dfr-setup"
    setup.mkdir(parents=True, exist_ok=True)
    run = (Path(__file__).parent / "tools5" / "dfr-run").read_text() if tools5 else setup_cmd.run_script()
    (setup / "dfr-run").write_text(run)
    (setup / "dfr-fetch").write_text(f'#!/bin/bash\necho "dfr-run: got dfr-$1.sh from {INSTANCE} (ap-northeast-2)"\n')
    for name in ("dfr-run", "dfr-fetch"):
        (setup / name).chmod(0o755)
    (setup / "dfr-teardown.sh").write_text(teardown_script(**{"delete_clone": True, **changes}))
    stub = tmp_path / "bin"
    stub.mkdir(exist_ok=True)
    body = "".join(f"  {arm}\n" for arm in (*arms, *ACCOUNT, *DEFAULTS))
    (stub / "aws").write_text(f'#!/bin/sh\necho "$*" >> {tmp_path}/calls\ncase "$*" in\n{body}esac\n')
    (stub / "aws").chmod(0o755)
    calls = tmp_path / "calls"
    if calls.exists():
        calls.unlink()
    return home


def _calls(tmp_path: Path) -> list[str]:
    path = tmp_path / "calls"
    return path.read_text().splitlines() if path.exists() else []


def _changes(tmp_path: Path) -> list[str]:
    return [call for call in _calls(tmp_path)
            if any(f" {word}" in f" {call}" for word in ("delete-", "modify-", "revoke-"))]


def _log(home: Path) -> list[str]:
    return (home / "dfr-setup" / "teardown.log").read_text().splitlines()


def _state(home: Path) -> Path:
    return home / "dfr-setup" / "dfr-teardown.state"


def _stopped_state(home: Path, started: datetime, snapshot: str) -> None:
    """The state file run 1 leaves when it stops in the clone's wait, AWS having accepted its delete."""
    rows = ["DSQL CDC stream|" + STREAM, "Kinesis stream|dfr-cdc", "CDC role|dfr-dsql-cdc-c3611d53",
            "host policy|dsql-fallback-replicator-c3611d53", "host policy|dsql-fallback-replicator-target-c3611d53",
            "clone|app-fallback", "security group|dfr-fallback-db-app-fallback", "parameter group|dfr-c3611d53"]
    _state(home).write_text("\n".join(["# dfr-teardown.sh: what the teardown planned", "DONE_AT=2026-12-04T09:12:00",
                                       f"STARTED={started:%Y-%m-%d %H:%M} UTC", *(f"ROW={row}" for row in rows),
                                       f"SNAPSHOT={snapshot}"]) + "\n")


def test_the_first_run_previews_asks_and_ends_with_what_is_left(tmp_path: Path) -> None:
    """G11-05, G11-06 and G11-10 (walkthrough 24 and 25): nothing on the screen before the preview
    but the live line of the reads; the preview with the Region and the account, every delete by
    its kind and exact name, the clone's protection turned off and the final snapshot kept and
    billed; the question; then line 1 and a left row for the snapshot and the host, no next:. The
    log holds the whole run in order, and the state file is gone once the teardown is done."""
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status == 0, raw
    assert _ends(screen, [HEAD, *_rows(), "", QUESTION + "teardown", "done: the fallback is taken down (8 deleted)",
                          f"  left  final snapshot {_snapshot()} (billed)", HOST, ""])
    assert not any(screen[:screen.index(HEAD)]), screen
    before = raw.split("would delete 8 in")[0]
    assert "\x1b[2m◌\x1b[m reading what is there in AWS, \x1b[36m0s\x1b[m" in before and "safe to Ctrl-C" not in before
    assert " done), " not in before                       # no count before the question (decision A)
    assert "\x1b[32mdone:\x1b[m the fallback is taken down (8 deleted)" in raw and "next:" not in raw.split("(Enter cancels): ")[1]
    # From the word on, the live line counts the preview's rows, its time cyan (decisions A and C of
    # the 2026-12-20 retest).
    after = raw.split("(Enter cancels): ")[1]
    assert "\x1b[2m◌\x1b[m deleting the CDC stream (0 of 8 done), \x1b[36m0s\x1b[m · safe to Ctrl-C" in after
    assert re.search(r"◌\x1b\[m deleting the clone \(5 of 8 done\), \x1b\[36m\d+s\x1b\[m · safe to Ctrl-C", after), after
    assert f"Type \x1b[1mteardown\x1b[m to delete them (Enter cancels): " in raw
    assert all(len(line) <= 76 for line in screen)
    log = _log(home)
    assert re.fullmatch(r"# \./dfr-run teardown, \d{4}-\d\d-\d\d \d\d:\d\d UTC", log[0]), log
    assert log[1] == f"dfr-run: got dfr-teardown.sh from {INSTANCE} (ap-northeast-2)"
    assert "  DELETE_CLONE=yes" in log and "\x1b" not in "\n".join(log)
    account = log.index("this shell's AWS account: 111122223333 (the record's)")
    assert log[account - 1] == "2026-12-04 09:12 UTC by ssm-user" and log[account + 1] == ""
    assert log[account + 2:account + 3 + len(_rows())] == [HEAD, *_rows()]
    assert log[account + 3 + len(_rows()):account + 8 + len(_rows())] == [
        "not there: the CloudFormation stack dfr-setup-c3611d53",
        "the clone app-fallback: tagged dfr:fallback-of=app,", "  made before the host part", "",
        QUESTION + "teardown"]
    # The screen's end, then dfr-run's last line, in the log only (G05-clone-ready's, every script
    # that asks itself).
    assert "  ✓ the clone app-fallback deleted, final snapshot" in log and log[-4:-1] == [
        "done: the fallback is taken down (8 deleted)", f"  left  final snapshot {_snapshot()} (billed)", HOST]
    assert _ended(log[-1], 0) and "# ended" not in raw, log
    # The counts by the preview's rows, with the calls they took; what was never there last (G11-10).
    at = log.index("this run: 8 of 8 deleted; never there: the")
    assert log[at + 1] == "  CloudFormation stack dfr-setup-c3611d53", log
    assert not _state(home).exists()
    # The snapshot the preview named is the one the delete asked for.
    assert any(f"--final-db-snapshot-identifier {_snapshot()} " in call for call in _calls(tmp_path))


def test_no_live_line_shows_a_row_once_it_is_deleted(tmp_path: Path) -> None:
    """The retest guide check of 2026-12-21: with an earlier version's shared role on the account,
    the teardown asked AWS again whether it was there after the last row's delete, under that
    row's live line (``deleting the parameter group (9 of 9 done)``). The plan's read of it says
    so: each row's words show with the count it began with, never n of n, and the role's row is
    still said."""
    home = _home(tmp_path, ['"iam get-role --role-name dfr-dsql-cdc") echo {};;'])
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status == 0, raw
    frames = _frames(raw)
    assert [done for _, done in frames] == list(range(9)), frames
    assert frames[-1] == ("deleting the parameter group", 8) and "(9 of 9 done)" not in raw, frames
    assert "  · the shared role dfr-dsql-cdc stays: other deployments may use it; to" in _log(home)
    assert _calls(tmp_path).count("iam get-role --role-name dfr-dsql-cdc") == 1        # the plan's read
    assert "done: the fallback is taken down (9 deleted)" in screen


def test_another_account_s_credentials_are_refused_before_anything_is_read(tmp_path: Path) -> None:
    """Decision 1: a shell on another account would read everything as not there and end with a
    false done. One sts call, then the refusal and the run line; nothing else is asked."""
    home = _home(tmp_path, ["\"sts get-caller-identity\"*) printf '999988887777\\tarn:aws:iam::999988887777:user/x\\n';;"])
    screen, status, raw = _typed(tmp_path, home, RUN)
    assert status == 1, raw
    assert _ends(screen, ["refused: this shell's AWS credentials are for account 999988887777", "",
                          "next: [admin shell] sign in to account 111122223333, then run it again:",
                          "    cd ~/dfr-setup && ./dfr-run teardown", ""])
    assert [call.split(" --")[0] for call in _calls(tmp_path)] == ["sts get-caller-identity"]
    assert "this shell's AWS account: 999988887777, not 111122223333 (the record's)" in _log(home)
    assert "details:" not in raw and not _state(home).exists()


def test_the_word_not_typed_cancels_and_gives_the_run_line(tmp_path: Path) -> None:
    """G11-11: Enter cancels, said with what came instead of the word, then the run line; another
    answer is quoted when short. Nothing is deleted, exit 0, and no state file is written."""
    for typed, got in ((b"\n", "an empty line"), (b"y\n", '"y"')):
        home = _home(tmp_path)
        screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, typed)])
        assert status == 0, raw
        assert _ends(screen, [f"cancelled: nothing changed (got {got}, not teardown)", "", *AGAIN, ""])
        assert _changes(tmp_path) == [] and not _state(home).exists()
        assert f"cancelled: nothing changed (got {got}, not teardown)" in _log(home)
        assert "\x1b[1mcancelled:\x1b[m nothing changed" in raw


def test_what_was_typed_before_the_question_is_not_its_answer(tmp_path: Path) -> None:
    """Rule 48: a stray line typed while the plan is read (an Enter after the paste, or the word
    itself, early) is dropped before the question, so only what is typed at it answers."""
    home = _home(tmp_path)
    screen, status, raw = _typed(tmp_path, home, RUN, [("reading what is there", b"teardown\n"),
                                                       (QUESTION, b"\n")])
    assert status == 0, raw
    assert _ends(screen, ["cancelled: nothing changed (got an empty line, not teardown)", "", *AGAIN, ""])
    assert _changes(tmp_path) == []


def test_expired_credentials_in_the_clone_s_wait_stop_with_what_is_done_and_left(tmp_path: Path) -> None:
    """G11-07 (walkthrough 26): line 1 says where and why, the rows the preview planned that are
    deleted and what AWS goes on deleting, the rows still to do by name, the run line to run once
    the credentials are renewed, and the log. AWS's answer is in the log under the step. The state
    file holds the start, the rows and the snapshot's name, written once AWS accepted the delete."""
    home = _home(tmp_path, [EXPIRED])
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status != 0, raw
    assert _ends(screen, [QUESTION + "teardown", "stopped at the clone: this shell's AWS credentials expired",
                          "  done   5 of 8 deleted; AWS goes on deleting the clone",
                          "  to do  security group dfr-fallback-db-app-fallback",
                          "  to do  parameter group dfr-c3611d53", "",
                          "next: [admin shell] renew this shell's AWS credentials, then run it again:",
                          "    cd ~/dfr-setup && ./dfr-run teardown", "", "details: ~/dfr-setup/teardown.log", ""])
    log = _log(home)
    at = log.index("  ✗ the clone app-fallback: its wait stopped; AWS goes on deleting it")
    assert log[at - 2:at] == ["  ✓ the clone app-fallback: delete accepted, final snapshot", f"    {_snapshot()}"]
    assert log[at + 1].startswith("    Waiter DBClusterDeleted failed: An error occurred (ExpiredToken)")
    state = _state(home).read_text().splitlines()
    assert state[1] == "DONE_AT=2026-12-04T09:12:00" and re.fullmatch(r"STARTED=\d{4}-\d\d-\d\d \d\d:\d\d UTC",
                                                                         state[2])
    assert state[3:] == ["ROW=DSQL CDC stream|" + STREAM, "ROW=Kinesis stream|dfr-cdc",
                         "ROW=CDC role|dfr-dsql-cdc-c3611d53", "ROW=host policy|dsql-fallback-replicator-c3611d53",
                         "ROW=host policy|dsql-fallback-replicator-target-c3611d53", "ROW=clone|app-fallback",
                         "ROW=security group|dfr-fallback-db-app-fallback", "ROW=parameter group|dfr-c3611d53",
                         f"SNAPSHOT={_snapshot()}"]


def test_a_denied_wait_names_its_action_and_the_credentials_not_the_delete(tmp_path: Path) -> None:
    """The retest of 2026-12-23: the wait for a stream's delete sets its own next:, "once AWS has
    deleted it, run it again", but a denied wait is denied again however long one waits. Line 1
    names the action AWS denied, and next: is the credentials', as for expired ones."""
    home = _home(tmp_path, [f'*"kinesis wait stream-not-exists"*) '
                            f'{denied("kinesis:DescribeStream", waiter="StreamNotExists")};;'])
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status != 0, raw
    assert _ends(screen, [QUESTION + "teardown", "stopped at the Kinesis stream: kinesis:DescribeStream denied",
                          "  done   1 of 8 deleted; AWS goes on deleting the Kinesis stream",
                          "  to do  CDC role dfr-dsql-cdc-c3611d53",
                          "  to do  host policy dsql-fallback-replicator-c3611d53",
                          "  to do  host policy dsql-fallback-replicator-target-c3611d53",
                          "  to do  clone app-fallback",
                          "  to do  security group dfr-fallback-db-app-fallback",
                          "  to do  parameter group dfr-c3611d53", "",
                          "next: [admin shell] once this shell's credentials allow it, run it again:",
                          "    cd ~/dfr-setup && ./dfr-run teardown", "", "details: ~/dfr-setup/teardown.log", ""])
    assert "once AWS has deleted it" not in raw


def test_a_stop_after_the_protection_went_and_before_the_delete_says_so(tmp_path: Path) -> None:
    """G11-07's variant: the clone's protection is off and AWS has not accepted its delete (here
    its instance's wait stopped): a ! row says so, since the person may not run it again; no
    snapshot was made, so the state file names none."""
    home = _home(tmp_path, ['*"wait db-instance-deleted"*) echo "An error occurred (ExpiredToken): expired" >&2;'
                            " exit 255;;"])
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status != 0, raw
    assert _ends(screen, ["stopped at the clone's instance: this shell's AWS credentials expired",
                          "  done   5 of 8 deleted; AWS goes on deleting the clone's instance",
                          "  to do  clone app-fallback",
                          "  to do  security group dfr-fallback-db-app-fallback",
                          "  to do  parameter group dfr-c3611d53",
                          "  ! the clone app-fallback has deletion protection off now", "",
                          "next: [admin shell] renew this shell's AWS credentials, then run it again:",
                          "    cd ~/dfr-setup && ./dfr-run teardown", "", "details: ~/dfr-setup/teardown.log", ""])
    assert not any(line.startswith("SNAPSHOT=") for line in _state(home).read_text().splitlines())


def test_a_stop_after_the_instance_s_wait_says_nothing_goes_on(tmp_path: Path) -> None:
    """The retest of 2026-12-23 (R-06): Ctrl-C a second after the instance was deleted, before the
    clone's delete, said "AWS goes on deleting the clone's instance" of an instance gone. A wait
    that ended clears what goes on from the done row too; the clone is still to do."""
    home = _home(tmp_path, ['*"rds delete-db-cluster --db-cluster-identifier"*) '
                            'echo "An error occurred (ExpiredToken): expired" >&2; exit 255;;'])
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status != 0, raw
    assert "  done   5 of 8 deleted" in screen and "goes on" not in "\n".join(screen), raw
    assert "  to do  clone app-fallback" in screen


def test_a_canary_left_ends_done_with_its_row_and_one_next_on_the_host(tmp_path: Path) -> None:
    """A canary the host part did not drop: one ! row, the preview's last, says where to run it
    first (conventions §4: nothing else above the question). Run anyway, everything else goes, and
    the end is done with the canary's ! row under line 1, the left rows (the final snapshot, the
    host: R-06 holds on this path too), then one next: on the host, the runbook's entry (m), and
    details:, exit 1; the statements and the check-twice rule are in the log only (G11-12)."""
    home = _home(tmp_path, canary="unchecked")
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status == 1, raw
    canary = "  ! the DSQL canary is not dropped: run dfr teardown on the host first"
    assert _ends(screen, [HEAD, *_rows(), canary, "", QUESTION + "teardown", "done: the fallback is taken down (8 deleted)",
                          "  ! the host part did not drop the DSQL canary",
                          f"  left  final snapshot {_snapshot()} (billed)", HOST, "",
                          "next: [host] read what to do with the DSQL canary:", "    dfr help m", "",
                          "details: ~/dfr-setup/teardown.log", ""])
    assert "_dfr_canary" not in raw and all(len(line) <= 76 for line in screen)
    log = _log(home)
    assert "    SELECT written_at FROM dfr._dfr_canary;" in log and "    DROP SCHEMA dfr;" in log
    assert _ended(log[-1], 1) and not _state(home).exists()


def test_a_host_role_not_recorded_stops_with_the_run_line_to_fill_in(tmp_path: Path) -> None:
    """The host's role not recorded: a preview row of one line; the rest is deleted, then a stop in
    end's form (conventions §6): line 1, the rows done and to do, next: with the run line, its
    placeholder quoted as guard's (pasted as it is, refused again, no redirection), details:. The
    state file stays, so that the run again finishes this teardown and names its snapshot (G11-09)."""
    home = _home(tmp_path, role=None)
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status == 1, raw
    assert "  host policies    not deleted: the host's role was not recorded" in screen
    assert _ends(screen, [QUESTION + "teardown", "stopped at the host policies: the host's role was not recorded",
                          "  done   6 of 6 deleted", "  to do  host policies of the host's role", "",
                          "next: [admin shell] fill in REPLICATOR_ROLE, then run it again:",
                          output.copy_marker(2, indent=2),
                          f"    cd ~/dfr-setup && REPLICATOR_ROLE='{setup_forms.ROLE_NAME_PLACEHOLDER}' \\",
                          "      ./dfr-run teardown", output.copy_marker(None, indent=2), "",
                          "details: ~/dfr-setup/teardown.log", ""])
    assert "done: the fallback is taken down" not in raw and all(len(line) <= 76 for line in screen)
    state = _state(home).read_text().splitlines()
    assert any(line.startswith("SNAPSHOT=") for line in state), state
    assert "  1. the host's policies are not deleted: the host's role was not recorded;" in _log(home)


def test_a_run_again_finishes_the_teardown_it_started(tmp_path: Path) -> None:
    """G11-08 and G11-09 (walkthrough 27 and 28): the state file of run 1 gives the start and its
    planned rows: the preview is the rows left, and how many of the planned are done (the clone AWS
    finished after the stop counts). Ctrl-C at the question cancels it, the state file kept; the
    next run's end names run 1's final snapshot, which no run names once the clone is gone (R-06),
    and the state file goes."""
    started = datetime.now(timezone.utc) - timedelta(minutes=5)
    home = _home(tmp_path, NOTHING[:-1])
    _stopped_state(home, started, _snapshot())
    head = f"would finish the teardown started {started:%H:%M} UTC (7 of 8 done):"
    if f"{started:%Y-%m-%d}" != f"{datetime.now(timezone.utc):%Y-%m-%d}":
        head = f"would finish the teardown started {started:%Y-%m-%d %H:%M} UTC (7 of 8 done):"
    preview = [head, "  parameter group  dfr-c3611d53", STAYS, ""]
    screen, status, raw = _typed(tmp_path, home, RUN, [(ONE, b"\x03")])
    assert status == 130, raw
    assert _ends(screen, [*preview, ONE + "^C", "cancelled (Ctrl-C): nothing changed", "", *AGAIN, ""])
    assert _state(home).exists() and _changes(tmp_path) == []
    log = _log(home)
    assert log[-6:-1] == [ONE.rstrip(), "cancelled (Ctrl-C): nothing changed", "", *AGAIN] and _ended(log[-1], 130)
    assert any(line.startswith("not there now: 7 of the ") for line in log)

    home = _home(tmp_path, NOTHING[:-1])
    screen, status, raw = _typed(tmp_path, home, RUN, [(ONE, b"teardown\n")])
    assert status == 0, raw
    # The whole job counted, the rows the stopped run deleted too (decision A of the 2026-12-20 retest).
    assert _ends(screen, [*preview, ONE + "teardown", "done: the fallback is taken down (8 deleted)",
                          f"  left  final snapshot {_snapshot()} (billed)", HOST, ""])
    assert _changes(tmp_path) == ["rds delete-db-cluster-parameter-group --db-cluster-parameter-group-name"
                                  " dfr-c3611d53 --region ap-northeast-2"]
    assert not _state(home).exists()


def test_a_run_again_on_another_day_names_the_first_run_s_snapshot(tmp_path: Path) -> None:
    """Decision 4: the snapshot's name is run 1's, from the state file, not one made of today's
    date; the start keeps its date when it is not today."""
    started = datetime.now(timezone.utc) - timedelta(days=2)
    home = _home(tmp_path, NOTHING)
    _stopped_state(home, started, _snapshot(started))
    screen, status, raw = _typed(tmp_path, home, RUN)
    assert status == 0, raw
    assert _ends(screen, ["done: the fallback is taken down (8 deleted)", f"  left  final snapshot {_snapshot(started)} (billed)",
                          HOST, ""])
    assert _snapshot() not in raw or _snapshot() == _snapshot(started)
    assert not _state(home).exists() and _changes(tmp_path) == []


def test_from_another_shell_the_end_cannot_name_the_snapshot(tmp_path: Path) -> None:
    """Decision 4, without the state file (another admin shell, ~/dfr-setup written again): with
    nothing left it is nothing to do, and the clone the record deleted left a final snapshot it
    cannot name."""
    home = _home(tmp_path, NOTHING)
    screen, status, raw = _typed(tmp_path, home, RUN)
    assert status == 0, raw
    assert _ends(screen, ["nothing to do: nothing of this fallback is left in AWS",
                          "  left  the final snapshot of app-fallback, if AWS made one (billed)", HOST, ""])
    assert "\x1b[1mnothing to do:\x1b[m" in raw and _changes(tmp_path) == []


def test_no_protection_clause_when_it_is_off_already(tmp_path: Path) -> None:
    """The clone's row says the run turns its deletion protection off only when it is on: a run
    again after it went says nothing of it, and turns nothing off."""
    home = _home(tmp_path, [tag_and_time(protected="False")])
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status == 0, raw
    assert "  clone            app-fallback" in screen and "deletion protection" not in raw
    assert not any(" modify-db-cluster " in f" {call} " for call in _calls(tmp_path))


def test_a_run_again_while_aws_deletes_the_clone_only_waits(tmp_path: Path) -> None:
    """G11-07: a run again while AWS is still deleting the clone (and making its final snapshot)
    asks AWS for nothing on it but the wait: its row says so, with no snapshot row, since this run
    makes none."""
    home = _home(tmp_path, [tag_and_time(status="deleting", protected="False")])
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status == 0, raw
    assert _ends(screen, ["done: the fallback is taken down (8 deleted)",
                          "  left  the final snapshot of app-fallback, if AWS made one (billed)", HOST, ""])
    assert "  clone            app-fallback (AWS is deleting it)" in screen and "final snapshot   " not in raw
    clone = [call for call in _calls(tmp_path) if "app-fallback " in f"{call} " and "describe" not in call]
    assert clone == ["rds wait db-cluster-deleted --db-cluster-identifier app-fallback --region ap-northeast-2"]


def test_a_clone_that_stays_is_left_with_its_state_and_its_protection(tmp_path: Path) -> None:
    """A record that keeps the clone: its groups say they go only if no database uses it, and the
    end leaves it to you, running with its protection on, line 1 saying so (the 2026-12-19
    retest, problem 74); the command that turns it off is in the log (ADM-07)."""
    home = _home(tmp_path, delete_clone=False)
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status == 0, raw
    assert "  security group   dfr-fallback-db-app-fallback (if no database uses it)" in screen
    # One line a row (conventions §2): the clone that stays on its own, then the original and DSQL.
    at = screen.index("  stays            the clone app-fallback")
    assert screen[at + 1] == STAYS
    assert _ends(screen, ["done: the fallback is taken down (7 deleted)",
                          "  left  the clone app-fallback (running, deletion protection on)", HOST, ""])
    assert screen[screen.index("Type teardown to delete them (Enter cancels): teardown") - 11] == (
        "would delete 7 in ap-northeast-2, account 111122223333 (cannot be undone):")
    log = _log(home)
    at = log.index("    aws rds modify-db-cluster --db-cluster-identifier app-fallback \\")
    assert log[at + 1] == "      --no-deletion-protection --apply-immediately --region ap-northeast-2"


def test_without_a_terminal_it_is_a_dry_run_and_yes_runs_it(tmp_path: Path) -> None:
    """Without a terminal: the rows, then the run line with TEARDOWN=yes, exit 2, nothing deleted;
    dfr-run's --yes runs it without the question, its answer in the log."""
    bash = bash_or_skip()
    home = _home(tmp_path)
    env = {**_env(tmp_path, home)}
    dry = subprocess.run([bash, "-c", RUN], stdin=subprocess.DEVNULL, capture_output=True, text=True, env=env,
                         cwd=tmp_path, timeout=60)
    assert dry.returncode == 2, dry.stdout + dry.stderr
    assert dry.stdout.splitlines() == ["dry run: nothing changed (no terminal to ask in)", *_rows(), "",
                                       "next: [admin shell] delete them in ap-northeast-2, account 111122223333:",
                                       "    cd ~/dfr-setup && TEARDOWN=yes ./dfr-run teardown"]
    assert _changes(tmp_path) == [] and not _state(home).exists()
    yes = subprocess.run([bash, "-c", RUN + " --yes"], stdin=subprocess.DEVNULL, capture_output=True, text=True,
                         env=env, cwd=tmp_path, timeout=60)
    assert yes.returncode == 0, yes.stdout + yes.stderr
    assert yes.stdout.splitlines()[-3:] == ["done: the fallback is taken down (8 deleted)",
                                            f"  left  final snapshot {_snapshot()} (billed)", HOST]
    assert QUESTION + "teardown (--yes)" in _log(home)


def test_tools_5_s_dfr_run_still_shows_the_question_before_any_input(tmp_path: Path) -> None:
    """The new script under an older dfr-run (tools 5: no DFR_TOOLS, its view on the screen):
    every line is on the screen as before, and the question shows before anything is typed."""
    home = _home(tmp_path, tools5=True)
    screen, status, raw = _typed(tmp_path, home, RUN, [(QUESTION, b"teardown\n")])
    assert status == 0, raw
    assert QUESTION + "teardown" in screen and "  ✓ the parameter group dfr-c3611d53 deleted" in screen
    assert _ends(screen, ["done: the fallback is taken down (8 deleted)", f"  left  final snapshot {_snapshot()} (billed)", ""])
    assert os.path.exists(home / "dfr-setup" / "teardown.log")
