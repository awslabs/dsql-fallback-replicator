# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""status's Service row and what ``process_down`` tells the operator, per state of the service's
systemd unit and run's last line in the activity log (§3.3, §3.10 item 1)."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity, systemd
from dsql_fallback_replicator.cli import status_cmd
from dsql_fallback_replicator.cli.status_cmd import assemble, render, to_json
from dsql_fallback_replicator.supervisor.health import action_for, commands_for

from .runnable_checks import problems, rendered_problems
from .test_status import CFG, LABEL, NOW, inputs

UP_SINCE = NOW - timedelta(hours=2)
EXITED = NOW - timedelta(minutes=2)


def unit(active: str, sub: str, *, exit_code: Optional[int] = None, restarts: int = 0, enabled: str = "enabled",
         exited: Optional[datetime] = None, result: str = "success", pid: Optional[int] = None) -> systemd.UnitState:
    since = UP_SINCE if active == "active" else exited
    return systemd.UnitState("loaded", active, sub, result, exit_code, pid, restarts, since, exited, enabled)


RUNNING = unit("active", "running", pid=41234)
EXIT_2 = unit("failed", "failed", exit_code=2, exited=EXITED, result="exit-code")
CRASHING = unit("activating", "auto-restart", exit_code=1, restarts=3, exited=EXITED, result="exit-code")
DISABLED = unit("inactive", "dead", exit_code=0, exited=EXITED, enabled="disabled", result="success")
NEVER = unit("inactive", "dead")
STOPPED = unit("inactive", "dead", exited=EXITED, result="success")
LAST_RUN = activity.Entry(EXITED, "systemd", "run", "exit 2 · 1.2s · error: init has not passed on this target", 2,
                          "init has not passed on this target")


def report(state: Optional[systemd.UnitState], *, alive: bool = False, last_run: Optional[activity.Entry] = None,
           **kwargs: Any) -> Any:
    return assemble(CFG, replace(inputs(alive=alive, **kwargs), unit=state, last_run=last_run),
                    config_label=LABEL, now=NOW)


def service_row(result: Any) -> str:
    lines = render(result, verbose=True).splitlines()
    at = next(i for i, line in enumerate(lines) if line.startswith("  Service"))
    rows = [lines[at]] + [line for line in lines[at + 1:at + 3] if line.startswith(" " * 22)]
    return " ".join(" ".join(rows).split())


def test_the_service_row_is_the_unit_as_systemd_sees_it() -> None:
    """It replaces the Process row and keeps its facts: the pid, since when, and the restarts."""
    assert service_row(report(RUNNING, alive=True)) == (
        "Service active (running), pid 41234, since 12:32:10 UTC (2h ago) · 0 restarts")
    assert service_row(report(EXIT_2)) == ("Service failed: exit 2 at 14:30:10 UTC (an operator must act: not "
                                           "restarted)")
    assert service_row(report(CRASHING)) == "Service activating (auto-restart) after exit 1 · 3 restarts"
    assert service_row(report(NEVER)) == "Service inactive (dead): never started"
    # Without systemd (a workstation, a test) the row keeps run's own figures, as the Process row did.
    assert service_row(report(None, alive=True)) == "Service pid 4123 · up 3d 2h"
    assert service_row(report(None)) == "Service not running (1h)"
    document = to_json(report(RUNNING, alive=True))
    assert document["service"]["active"] == "active" and document["service"]["pid"] == 41234
    assert to_json(report(None))["service"] is None


def test_since_stays_with_its_time_when_the_service_row_wraps() -> None:
    """The hands-on re-test, Q-62: ``active (running), pid 303270, since`` / ``14:19:03 UTC (13m 7s
    ago) · 0 restarts``. The time and its age stayed whole, and ``since`` ended the line above."""
    state = replace(RUNNING, main_pid=303270, since=NOW - timedelta(minutes=13, seconds=7))
    lines = render(report(state, alive=True), verbose=True).splitlines()
    at = next(i for i, line in enumerate(lines) if line.startswith("  Service"))
    assert lines[at:at + 2] == ["  Service             active (running), pid 303270,",
                                "                      since 14:19:03 UTC (13m 7s ago) · 0 restarts"]
    assert not any(line.endswith(" since") for line in lines)


def process_down(result: Any) -> tuple[Optional[str], list[str]]:
    assert "process_down" in result.assessment.codes
    return action_for("process_down", result.doc), [c.text for c in commands_for("process_down", result.doc)]


@pytest.mark.parametrize(("state", "last_run", "note", "commands"), [
    # exit 2: an operator must act; the check says what (dfr check, S40), then the start (it checks again).
    (EXIT_2, LAST_RUN, "run stopped with exit 2 at 2026-11-01 14:30 UTC: init has not passed on this target; see "
                       "what stops it, then start it", ["dfr check", "dfr start"]),
    # systemd restarts it after a crash: starting it again changes nothing, its errors say why.
    (CRASHING, None, "systemd restarts it after a crash; see why it stops", ["dfr logs --errors"]),
    # dfr stop --disable: on purpose; started again only on purpose.
    (DISABLED, None, "run is disabled (it does not start at boot): start it only on purpose", ["dfr start"]),
    (NEVER, None, "run was never started: start it (it checks first)", ["dfr start"]),
    (STOPPED, None, "start it (it checks first); its log says why it stopped", ["dfr start", "dfr logs --errors"]),
    # The unit runs, but run has no lease yet: it waits for something. Said without "lease" (S24).
    (RUNNING, None, "the service is up, but run is not replicating yet: see what it logs", ["dfr logs --errors"]),
    # No systemd: today's text.
    (None, None, "start it, then see what it logs", ["dfr start", "dfr logs"]),
])
def test_process_down_says_what_to_do_for_the_way_run_stopped(state: Optional[systemd.UnitState],
                                                              last_run: Optional[activity.Entry], note: str,
                                                              commands: list[str]) -> None:
    result = report(state, last_run=last_run)
    assert process_down(result) == (note, commands)
    assert problems(commands_for("process_down", result.doc), tolerate=()) == []
    text = render(result)
    assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_with_the_sentinel_process_down_clears_the_restart_stop_first() -> None:
    result = report(EXIT_2, sentinel=True, last_run=LAST_RUN)
    # S30: the start clears it itself, after showing the last error. "restart stop", the
    # headline's "restarts are suppressed", not "crash limit" (the 2026-12-07 output review, S7).
    assert process_down(result) == ("start it: the start clears the restart stop, after showing the last error",
                                    ["dfr start"])


def test_exit_2_on_the_screen() -> None:
    lines = render(report(EXIT_2, last_run=LAST_RUN)).splitlines()
    # No notices item under a BROKEN reason (S11): --verbose's Notices row keeps it. The two
    # commands are one block to copy (R-A of the 2026-12-08 output batch).
    assert lines == [
        "BROKEN  replication is not running",
        "  ✗ run  run is not running, last heartbeat 1h ago [process_down]",
        "         → run stopped with exit 2 at 2026-11-01 14:30 UTC: init has not",
        "           passed on this target; see what stops it, then start it:",
        "  -- copy from here: 2 lines -----------------------------------------------",
        "    dfr check",
        "    dfr start",
        "  -- to here ---------------------------------------------------------------",
        "More: dfr status --verbose"]
    assert rendered_problems("\n".join(lines), strict_width=True, tolerate=()) == []
    assert to_json(report(EXIT_2, last_run=LAST_RUN))["last_run"] == {
        "at": EXITED.isoformat(), "exit_code": 2, "error": "init has not passed on this target"}


def test_status_reads_the_unit_and_the_last_run_line(monkeypatch: pytest.MonkeyPatch) -> None:
    """host_inputs reads both; neither failing makes status fail: they only shape the advice."""
    monkeypatch.setattr(status_cmd.systemd, "read_unit", lambda *a, **k: EXIT_2)
    monkeypatch.setattr(status_cmd.activity, "last", lambda *a, **k: LAST_RUN)
    assert status_cmd.host_inputs() == {"unit": EXIT_2, "last_run": LAST_RUN}

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise OSError("systemctl hung up")

    monkeypatch.setattr(status_cmd.systemd, "read_unit", broken)
    monkeypatch.setattr(status_cmd.activity, "last", broken)
    assert status_cmd.host_inputs() == {"unit": None, "last_run": None}
    assert datetime.now(timezone.utc) > NOW
