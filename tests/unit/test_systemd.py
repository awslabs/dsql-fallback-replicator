# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The service's state from systemctl show, in one line, and the resync's transient unit."""

from __future__ import annotations

import subprocess
from datetime import datetime, timezone
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import systemd
from dsql_fallback_replicator.activity import Entry

NOW = datetime(2026, 12, 2, 7, 12, 3, tzinfo=timezone.utc)


def show(**values: str) -> str:
    """systemctl show's lines for the properties read_unit asks for, as on AL2023 (TZ=UTC)."""
    base = {"LoadState": "loaded", "ActiveState": "inactive", "SubState": "dead", "Result": "success",
            "ExecMainCode": "0", "ExecMainStatus": "0", "MainPID": "0", "NRestarts": "0",
            "ActiveEnterTimestamp": "", "InactiveEnterTimestamp": "", "ExecMainExitTimestamp": "",
            "UnitFileState": "disabled"}
    base.update(values)
    return "".join(f"{name}={value}\n" for name, value in base.items())


ACTIVE = show(ActiveState="active", SubState="running", MainPID="41234", NRestarts="0",
              ActiveEnterTimestamp="Wed 2026-12-02 05:12:03 UTC", InactiveEnterTimestamp="Wed 2026-12-02 05:11:50 UTC",
              UnitFileState="enabled")
FAILED_2 = show(ActiveState="failed", SubState="failed", Result="exit-code", ExecMainCode="1", ExecMainStatus="2",
                ExecMainExitTimestamp="Wed 2026-12-02 12:31:02 UTC",
                InactiveEnterTimestamp="Wed 2026-12-02 12:31:02 UTC", UnitFileState="enabled")
AUTO_RESTART = show(ActiveState="activating", SubState="auto-restart", Result="exit-code", ExecMainCode="1",
                    ExecMainStatus="1", ExecMainExitTimestamp="Wed 2026-12-02 07:11:58 UTC", NRestarts="3",
                    UnitFileState="enabled")
FROZEN_4 = show(ExecMainCode="1", ExecMainStatus="4", ExecMainExitTimestamp="Tue 2026-12-01 23:40:00 UTC",
                InactiveEnterTimestamp="Tue 2026-12-01 23:40:00 UTC", UnitFileState="enabled")
NEVER = show()
NOT_FOUND = show(LoadState="not-found", UnitFileState="")
KILLED = show(ActiveState="failed", SubState="failed", Result="signal", ExecMainCode="2", ExecMainStatus="9",
              ExecMainExitTimestamp="Wed 2026-12-02 06:00:00 UTC")


class Recorder:
    """A stand-in for subprocess.run: records each argv, answers systemctl show from a list."""

    def __init__(self, *answers: str, returncode: int = 0, missing: tuple[str, ...] = ()) -> None:
        self.answers = list(answers)
        self.returncode = returncode
        self.missing = missing
        self.calls: list[list[str]] = []
        self.kwargs: list[dict[str, Any]] = []

    def __call__(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        self.kwargs.append(kwargs)
        if argv[0] in self.missing:
            raise FileNotFoundError(2, "No such file or directory", argv[0])
        out = self.answers.pop(0) if argv[:2] == ["systemctl", "show"] and self.answers else ""
        return subprocess.CompletedProcess(argv, self.returncode, out, "")


def test_read_unit_asks_systemctl_show_in_utc() -> None:
    runner = Recorder(ACTIVE)
    state = systemd.read_unit(run=runner)
    assert runner.calls == [["systemctl", "show", "-p", ",".join(systemd.PROPERTIES), "dsql-fallback-replicator"]]
    assert runner.kwargs[0]["env"]["TZ"] == "UTC" and runner.kwargs[0]["timeout"] > 0
    assert state == systemd.UnitState(load="loaded", active="active", sub="running", result="success",
                                      exit_code=None, main_pid=41234, restarts=0,
                                      since=datetime(2026, 12, 2, 5, 12, 3, tzinfo=timezone.utc),
                                      exited_at=None, enabled="enabled")


def test_read_unit_parses_a_failure_with_exit_2() -> None:
    state = systemd.read_unit(run=Recorder(FAILED_2))
    assert state is not None
    assert (state.active, state.sub, state.result, state.exit_code, state.main_pid) == \
        ("failed", "failed", "exit-code", 2, None)
    assert state.exited_at == state.since == datetime(2026, 12, 2, 12, 31, 2, tzinfo=timezone.utc)


def test_read_unit_parses_an_auto_restart() -> None:
    state = systemd.read_unit(run=Recorder(AUTO_RESTART))
    assert state is not None
    assert (state.active, state.sub, state.exit_code, state.restarts) == ("activating", "auto-restart", 1, 3)


def test_read_unit_parses_a_missing_unit() -> None:
    state = systemd.read_unit(run=Recorder(NOT_FOUND))
    assert state is not None and state.load == "not-found" and state.enabled is None


def test_a_signal_is_not_an_exit_code() -> None:
    """ExecMainStatus holds the signal's number when the process was killed: not run's code."""
    state = systemd.read_unit(run=Recorder(KILLED))
    assert state is not None and state.exit_code is None
    assert systemd.describe(state, NOW) == "failed: killed by a signal at 06:00:00 UTC"


def test_unix_timestamps_and_unknown_ones() -> None:
    state = systemd.parse_show(show(ActiveState="active", SubState="running", ActiveEnterTimestamp="@1764652323"))
    assert state is not None and state.since == datetime.fromtimestamp(1764652323, timezone.utc)
    unknown = systemd.parse_show(show(ActiveState="active", ActiveEnterTimestamp="n/a"))
    assert unknown is not None and unknown.since is None
    assert systemd.parse_show(show(ActiveState="active", ActiveEnterTimestamp="Wed 2026-12-02 05:12:03 KST")
                              ).since is None  # type: ignore[union-attr]


@pytest.mark.parametrize("runner", [
    Recorder(missing=("systemctl",)),                         # a workstation: no systemctl
    Recorder("", returncode=1),                               # a container: systemd is not PID 1
    Recorder("Unrelated=1\n"),                                # an answer without the unit's state
])
def test_read_unit_is_none_without_systemd(runner: Recorder) -> None:
    assert systemd.read_unit(run=runner) is None


def test_read_unit_is_none_when_systemctl_hangs() -> None:
    def hangs(argv: list[str], **kwargs: Any) -> Any:
        raise subprocess.TimeoutExpired(argv, kwargs["timeout"])

    assert systemd.read_unit(run=hangs) is None


@pytest.mark.parametrize(("text", "line"), [
    (ACTIVE, "active (running), pid 41234, since 05:12:03 UTC (2h ago)"),
    (FAILED_2, "failed: exit 2 at 12:31:02 UTC (an operator must act: not restarted)"),
    (AUTO_RESTART, "activating (auto-restart) after exit 1 · 3 restarts"),
    (FROZEN_4, "inactive (dead) after exit 4 at 2026-12-01 23:40 UTC (frozen by rollback)"),
    (NEVER, "inactive (dead): never started"),
    (show(ExecMainCode="1", ExecMainStatus="0", ExecMainExitTimestamp="Wed 2026-12-02 07:00:00 UTC"),
     "inactive (dead) after exit 0 at 07:00:00 UTC"),
    (show(InactiveEnterTimestamp="Wed 2026-12-02 07:00:00 UTC"), "inactive (dead) since 07:00:00 UTC"),
    (show(ActiveState="activating", SubState="start", MainPID="41234"), "activating (start), pid 41234"),
    (show(ActiveState="failed", SubState="failed", Result="watchdog", ExecMainCode="2", ExecMainStatus="6",
          ExecMainExitTimestamp="Wed 2026-12-02 07:00:00 UTC"), "failed: the watchdog stopped it at 07:00:00 UTC"),
    (NOT_FOUND, "not installed: systemd has no unit of that name"),
    (show(ActiveState="activating", SubState="auto-restart", NRestarts="1"), "activating (auto-restart) · 1 restart"),
    # systemctl stop: SIGTERM ended it, with no code of its own; systemd calls that a success
    (show(ExecMainCode="2", ExecMainStatus="15", ExecMainExitTimestamp="Wed 2026-12-02 07:00:00 UTC"),
     "inactive (dead): stopped by a signal at 07:00:00 UTC"),
    # systemd gave up restarting it: exit 1's "systemd restarts it" no longer holds
    (show(ActiveState="failed", SubState="failed", Result="start-limit-hit", ExecMainCode="1", ExecMainStatus="1",
          ExecMainExitTimestamp="Wed 2026-12-02 07:00:00 UTC"),
     "failed: restarted too often (start limit), last exit 1 at 07:00:00 UTC"),
    (show(ActiveState="activating", SubState="auto-restart", Result="oom-kill", ExecMainCode="2", ExecMainStatus="9",
          NRestarts="2"), "activating (auto-restart): out of memory · 2 restarts"),
    (show(ActiveState="activating", SubState="auto-restart-queued", Result="exit-code", ExecMainCode="1",
          ExecMainStatus="1", NRestarts="1"), "activating (auto-restart) after exit 1 · 1 restart"),
])
def test_describe_says_each_state_in_one_line(text: str, line: str) -> None:
    state = systemd.parse_show(text)
    assert state is not None
    assert systemd.describe(state, NOW) == line


def test_describe_names_the_meaning_of_each_of_runs_exit_codes() -> None:
    for code, meaning in systemd.EXIT_MEANINGS.items():
        state = systemd.parse_show(show(ActiveState="failed", SubState="failed", Result="exit-code",
                                        ExecMainCode="1", ExecMainStatus=str(code)))
        assert state is not None and systemd.describe(state, NOW) == f"failed: exit {code} ({meaning})"


RUN_LINE = Entry(NOW, "systemd", "run", "exit 2 · 1.2s · error: init has not passed", 2, "init has not passed")


@pytest.mark.parametrize(("text", "last_run", "expected"), [
    (ACTIVE, None, "active"),
    (AUTO_RESTART, None, "active"),
    (show(ActiveState="activating", SubState="start"), None, "active"),
    (show(ActiveState="reloading", SubState="running"), None, "active"),
    (FAILED_2, None, "stopped"),                                   # enabled
    (NEVER, RUN_LINE, "stopped"),                                  # disabled, but run ran before
    (show(UnitFileState="enabled-runtime"), None, "stopped"),
    (NEVER, None, "never"),
    (NOT_FOUND, None, "never"),
    (None, None, "never"),                                         # no systemd
    (None, RUN_LINE, "stopped"),
])
def test_phase(text: Optional[str], last_run: Optional[Entry], expected: str) -> None:
    state = systemd.parse_show(text) if text is not None else None
    assert systemd.phase(state, last_run) == expected


ENV = {"DFR_STATE_DIR": "/var/lib/dsql-fallback-replicator", "DFR_BY": "ssm-user", "DFR_NO_PROMPT": "1"}
ARGV = ["/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator", "/etc/dsql-fallback-replicator/config.yaml",
        "admin", "resync", "--tables", "app.t", "--yes", "--foreground"]
RUNNING = show(ActiveState="active", SubState="running", MainPID="5150",
               ActiveEnterTimestamp="Wed 2026-12-02 07:12:03 UTC")


def test_start_transient_runs_systemd_run_as_dfr_with_the_env_file() -> None:
    runner = Recorder(show(LoadState="not-found"), RUNNING)
    state = systemd.start_transient(systemd.RESYNC_UNIT, ARGV, env_file="/etc/dsql-fallback-replicator/env",
                                    environment=ENV, run=runner)
    assert systemd.RESYNC_UNIT == "dsql-fallback-replicator-resync"
    assert runner.calls[1] == [
        "systemd-run", "--unit=dsql-fallback-replicator-resync", "--uid=dfr", "--gid=dfr",
        "--property=EnvironmentFile=-/etc/dsql-fallback-replicator/env",
        "--setenv=DFR_STATE_DIR=/var/lib/dsql-fallback-replicator", "--setenv=DFR_BY=ssm-user",
        "--setenv=DFR_NO_PROMPT=1", "--collect", "--quiet", "--", *ARGV]
    assert runner.calls[0][:2] == runner.calls[2][:2] == ["systemctl", "show"]
    assert runner.calls[2][-1] == systemd.RESYNC_UNIT
    assert "capture_output" not in runner.kwargs[1]        # systemd-run's own error reaches the terminal
    assert state is not None and state.active == "active" and state.main_pid == 5150


@pytest.mark.parametrize("busy", [
    RUNNING, show(ActiveState="activating", SubState="start"),
    show(ActiveState="deactivating", SubState="stop-sigterm"),
])
def test_start_transient_starts_nothing_when_the_unit_is_active(busy: str) -> None:
    runner = Recorder(busy)
    state = systemd.start_transient(systemd.RESYNC_UNIT, ARGV, env_file="/etc/x/env", environment=ENV, run=runner)
    assert [argv[0] for argv in runner.calls] == ["systemctl"]          # only the show
    assert state == systemd.parse_show(busy)


def test_start_transient_clears_a_failed_unit_of_that_name_first() -> None:
    runner = Recorder(show(ActiveState="failed", SubState="failed", Result="exit-code"), RUNNING)
    systemd.start_transient(systemd.RESYNC_UNIT, ARGV, env_file="/etc/x/env", environment={}, run=runner)
    assert runner.calls[1] == ["systemctl", "reset-failed", systemd.RESYNC_UNIT]
    assert runner.calls[2][0] == "systemd-run" and not any(w.startswith("--setenv") for w in runner.calls[2])


def test_start_transient_is_none_without_systemd() -> None:
    no_systemctl = Recorder(missing=("systemctl",))
    assert systemd.start_transient(systemd.RESYNC_UNIT, ARGV, env_file="/e", environment=ENV, run=no_systemctl) is None
    no_systemd_run = Recorder(show(LoadState="not-found"), missing=("systemd-run",))
    assert systemd.start_transient(systemd.RESYNC_UNIT, ARGV, env_file="/e", environment=ENV,
                                   run=no_systemd_run) is None
    assert [argv[0] for argv in no_systemd_run.calls] == ["systemctl", "systemd-run"]


def test_the_tests_default_has_no_systemd(monkeypatch: pytest.MonkeyPatch) -> None:
    """Where systemctl is missing (a workstation) read_unit answers None, so callers say what
    they say today."""
    monkeypatch.setenv("PATH", "/nonexistent")
    assert systemd.read_unit() is None


def test_the_exit_meanings_match_the_unit_file() -> None:
    import configparser
    from pathlib import Path

    unit = configparser.ConfigParser(strict=False, interpolation=None)
    unit.optionxform = str  # type: ignore[assignment,method-assign]
    unit.read(Path(__file__).resolve().parents[2] / "deploy" / "dsql-fallback-replicator.service", encoding="utf-8")
    service = unit["Service"]
    assert service["Restart"] == "on-failure"
    assert set(service["RestartPreventExitStatus"].split()) == {"2", "3", "4"}
    assert service["SuccessExitStatus"].split() == ["4"]
    assert Path(service["ExecStart"].split()[0]).name == systemd.UNIT
