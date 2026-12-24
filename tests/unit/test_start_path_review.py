# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The start path after the 2026-12-07 output review (findings F8, F13, F15, E14, X3, X16, NS3,
CRIT-09): the live line on a real terminal only, a code that goes on a line of its own after a
word too wide for its line, credentials this host could not get as their own item, the target out
of reach once run has run, the frozen item and start's verdict read from it, the service verbs'
words for the unit, and the preparation again after a key the host's policy names."""

from __future__ import annotations

import io
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator.cli import check_cmd, config_cmd, live, start_cmd, startup_report
from dsql_fallback_replicator.cli.output import Check
from dsql_fallback_replicator.cli.report import Report, render_text
from dsql_fallback_replicator.cli.service_cmd import run_state
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.meta import lease
from dsql_fallback_replicator.startup import APPLICATION_WRITES
from dsql_fallback_replicator.target.credentials import SECRET_CODE
from dsql_fallback_replicator.systemd import UnitState

from .readonly_fakes import Terminal
from .runnable_checks import rendered_problems
from .test_config_cmd import _installed, _set
from .test_run_check import CheckServices, check
from .test_startup_plan import config, free_lease

NOW = datetime(2026, 12, 2, 5, 12, 25, tzinfo=timezone.utc)
SINCE = datetime(2026, 12, 2, 5, 12, 3, tzinfo=timezone.utc)
ARN = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dsql-migrator/app-original-AbCdEf"


# --------------------------------------------------------------------------- the live line (F8, CRIT-09)


class Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def test_the_live_line_is_for_a_real_terminal_only() -> None:
    """STYLE rule 7: a pipe gets nothing, the tests' stand-in terminals keep their lines, a tty
    gets the live line."""
    assert live.progress_stream(io.StringIO()) is None
    stand_in = Terminal()
    assert live.progress_stream(stand_in) is stand_in and not live.terminal(stand_in)
    primary, secondary = os.openpty()
    try:
        with os.fdopen(secondary, "w", encoding="utf-8", closefd=True) as tty:
            assert live.terminal(tty) and isinstance(live.progress_stream(tty), live.Live)
    finally:
        os.close(primary)


def test_the_live_line_shows_the_step_and_its_time_then_goes() -> None:
    primary, secondary = os.openpty()
    try:
        with os.fdopen(secondary, "w", encoding="utf-8", closefd=True) as tty:
            clock = Clock()
            line = live.Live(tty, interval=3600.0, clock=clock)
            line.write("checking DSQL…\n")             # a progress stream's line is the step shown
            clock.now += 4
            line._draw()
            line.clear()
            tty.flush()
            written = os.read(primary, 4096).decode("utf-8")
    finally:
        os.close(primary)
    assert written == (f"{live.CLEAR}  ◌ checking DSQL, 0s{live.CLEAR}  ◌ checking DSQL, 4s{live.CLEAR}")
    assert live.took(4.0) == "" and live.took(372.0) == " (6m 12s)"


def test_done_takes_a_live_line_away_and_leaves_a_stream_of_lines_alone() -> None:
    lines = Terminal()
    lines.write("checking AWS…\n")
    live.done(lines)
    live.done(None)
    assert lines.getvalue() == "checking AWS…\n"


# --------------------------------------------------------------------------- a code after a long word (X16, E14)


def test_a_code_after_a_word_too_wide_goes_on_a_line_of_its_own() -> None:
    item = Check("fail", "target", f"cannot read secret {ARN}", "check that the secret exists", (), "target_secret")
    # The [code] is --verbose's and the record's (the 2026-12-18 redesign): there it is laid out.
    text = render_text(Report(command="run --check", config="x", checks=[item], verdict="replication would not start",
                              exit_code=1), more=False, facts=False, width=76, verbose=True)
    lines = text.splitlines()
    # The ARN too long for the text column: alone at indent 4 (G06-F10); the code at the column.
    assert f"    {ARN}" in lines and "            [target_secret]" in lines
    assert all(len(line) <= 76 for line in lines if " " in line.strip())


def test_credentials_this_host_could_not_get_are_their_own_item() -> None:
    """E14: the resolver's error, before any connection, is no refused login: ``target_secret``
    with the resolver's own remedy, and its kind stays a kind."""
    cfg = config()
    # The resolver's error carries its code (credentials.SECRET_CODE): login_report matches the
    # code, never the wording (the review of K1).
    err = ReplicatorError("this host may not read the target's secret",
                          why="role dfr-host lacks secretsmanager:GetSecretValue on secret dfr: no policy "
                              "of the role allows it",
                          action="check that the secret exists and this host's role may read it",
                          code=SECRET_CODE)
    report = check_cmd.login_report(cfg, err, config_label="/etc/dsql-fallback-replicator/config.yaml")
    [item] = report.checks
    assert (item.code, item.action) == ("target_secret", "check that the secret exists and this host's role may read it")
    assert item.kind == err.kind and report.exit_code == 1
    refused = ReplicatorError("cannot connect to the target app:5432/postgres as dfr_run",
                              why='password authentication failed for user "dfr_run"')
    assert check_cmd.login_report(cfg, refused, config_label="x").checks[0].code == "target_login"


# --------------------------------------------------------------------------- the target out of reach (F9, X3)


def test_once_run_has_run_the_target_out_of_reach_is_run_reconnecting(monkeypatch: pytest.MonkeyPatch,
                                                                       tmp_path: Any) -> None:
    monkeypatch.setattr(startup_report, "ran_before", lambda: True)
    error = TargetUnavailable("cannot connect to the target app-fallback.cluster-x:5432/postgres as dfr_run",
                              why="connection refused")
    code, text = check(config(), CheckServices(error=error, tmp_path=tmp_path))
    assert code == 3
    assert text.splitlines()[:2] == ["cannot tell: the target does not answer",
                                     "  ✗ target  cannot connect to the target as dfr_run (refused):"]
    assert "the replicator reconnects by itself once the target answers" in " ".join(text.split())
    assert "    dfr status\n" in text and "security groups" not in text


# --------------------------------------------------------------------------- frozen (F13)


def test_the_frozen_item_says_when_by_whom_and_why_and_start_reads_it_back() -> None:
    state = free_lease(frozen_at=datetime(2026, 12, 4, 10, 3, 27, tzinfo=timezone.utc), frozen_by="jdoe",
                       frozen_reason="DSQL incident INC-1234.")
    detail = lease.frozen_detail(state)
    assert detail == "frozen at 2026-12-04 10:03 UTC by jdoe: DSQL incident INC-1234"
    item = Check("fail", "replication", f"{detail}; {APPLICATION_WRITES}", None, (), "frozen")
    assert start_cmd._frozen_verdict(item) == ("not started: replication is frozen by rollback (2026-12-04 10:03 UTC, "
                                               "jdoe: DSQL incident INC-1234)")
    plain = lease.frozen_detail(free_lease(frozen_at=state.frozen_at, frozen_by="jdoe"))
    item = Check("fail", "replication", f"{plain}; {APPLICATION_WRITES}", None, (), "frozen")
    assert start_cmd._frozen_verdict(item) == "not started: replication is frozen by rollback (2026-12-04 10:03 UTC, jdoe)"
    assert start_cmd._frozen_verdict(None) == start_cmd.FROZEN_VERDICT
    # A free-text reason may hold ";" (review R1-START-B): the when, who and why stay.
    semi = lease.frozen_detail(free_lease(frozen_at=state.frozen_at, frozen_by="jdoe",
                                          frozen_reason="INC-1234; DSQL down in us-east-1"))
    item = Check("fail", "replication", f"{semi}; {APPLICATION_WRITES}", None, (), "frozen")
    assert start_cmd._frozen_verdict(item) == ("not started: replication is frozen by rollback (2026-12-04 10:03 UTC, "
                                               "jdoe: INC-1234; DSQL down in us-east-1)")
    assert "T10:03" not in lease.frozen_error(state).why      # STYLE rule 4: never isoformat on a screen


# --------------------------------------------------------------------------- the unit in words (F15)


def unit(active: str, sub: str, **changes: Any) -> UnitState:
    fields: dict[str, Any] = dict(load="loaded", active=active, sub=sub, result="success", exit_code=None,
                                  main_pid=None, restarts=0, since=None, exited_at=None, enabled="enabled")
    fields.update(changes)
    return UnitState(**fields)


@pytest.mark.parametrize("state, words", [
    (unit("active", "running", main_pid=41234, since=SINCE), "replication is on (pid 41234, since 05:12 UTC)"),
    (unit("activating", "auto-restart", result="exit-code", exit_code=1, restarts=2, exited_at=NOW),
     "the replicator exited with code 1; systemd restarts it (2 restarts so far)"),
    (unit("inactive", "dead"), "replication is off"),
    (unit("failed", "failed", result="exit-code", exit_code=2, exited_at=NOW),
     "the replicator exited with code 2 (an operator must act: not restarted)"),
    (unit("activating", "start"), "replication is starting"),
    (unit("deactivating", "stop-sigterm"), "replication is stopping"),
    (unit("reloading", "reload"), "the service is reloading"),
])
def test_the_service_verbs_say_what_the_replicator_does_not_systemds_states(state: UnitState, words: str) -> None:
    """The state is replication's, an exit the replicator's, any other unit state the service's (the
    run words of 2026-12-24)."""
    assert run_state(state, NOW) == words


# --------------------------------------------------------------------------- the preparation again (NS3)


def test_a_new_sns_topic_says_to_run_the_preparation_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """NS3: the host's policy lets it publish only to the topic the preparation saw; set alone, the
    topic would read as set while every publish is refused."""
    from dsql_fallback_replicator import runnable

    monkeypatch.setattr(config_cmd, "unit_phase", lambda: "never")
    path = _installed(tmp_path)
    with monkeypatch.context() as service:
        service.setattr(runnable, "HOST_CONFIG", str(path))          # the service's own file
        code, text = _set(path, "observability.sns_topic_arn=arn:aws:sns:ap-northeast-2:111122223333:dfr-notices")
    assert code == 0
    assert text.endswith("    dfr check\n"
                         "then: [admin shell] run the preparation again: it lets this host publish to\n"
                         "the topic (runbook, Infrastructure):\n"
                         "    cd ~/dfr-setup && ./dfr-run prepare\n")
    assert rendered_problems(text, strict_width=True) == []
    # A rehearsal's file: its own script (./dfr-run prepare-<stem>), as runnable.run_command names it.
    _, rehearsal = _set(path, "observability.sns_topic_arn=arn:aws:sns:ap-northeast-2:111122223333:dfr-other")
    assert rehearsal.endswith("    cd ~/dfr-setup && ./dfr-run prepare-config\n")
    _, other = _set(path, "observability.log_level=DEBUG")
    assert "then:" not in other and "dfr-run" not in other
