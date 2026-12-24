# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""dfr stop (design §5.7) and what dfr start shares with it (service_cmd): the children as dfr, the
unit read from systemd, systemctl and the one result line (D27, D32).

dfr stop shows what it stops and asks ``Type yes to stop it (Enter cancels)``; ``--yes`` goes; without a
terminal it previews (exit 2). The old verbs are aliases: ``dfr restart`` runs dfr start, ``dfr
disable`` runs dfr stop --disable, and the machine's ``dfr service VERB`` maps to them. Each keeps
to one activity line. dfr start's screens are in test_start_flow.py.
"""

from __future__ import annotations

import io
import json
import subprocess
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import service_cmd, start_cmd
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.output import Check
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.cli.report import Report, render_json
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.systemd import UnitState

from .runnable_checks import problems, rendered_problems

NOW = datetime(2026, 12, 2, 5, 12, 25, tzinfo=timezone.utc)
SINCE = datetime(2026, 11, 29, 3, 12, 3, tzinfo=timezone.utc)
CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
UNIT = "dsql-fallback-replicator"


def unit(active: str = "inactive", sub: str = "dead", *, pid: Optional[int] = None, exit_code: Optional[int] = None,
         exited_at: Optional[datetime] = None, enabled: Optional[str] = "enabled", restarts: int = 0,
         since: Optional[datetime] = None, load: str = "loaded", result: str = "success") -> UnitState:
    return UnitState(load=load, active=active, sub=sub, result=result, exit_code=exit_code, main_pid=pid,
                     restarts=restarts, since=since, exited_at=exited_at, enabled=enabled)


RUNNING = unit("active", "running", pid=41234, since=SINCE)
STOPPED = unit(since=SINCE)
NEVER = unit(enabled="disabled")


def check_document(code: int = 0, *, started: bool = True) -> str:
    report = Report(command="run --check", config=CONFIG, checks=[Check("ok", "restarts", "no sentinel")],
                    verdict="replication would start" if code == 0 else "replication would not start: 1 item blocks it",
                    subject="replication", exit_code=code, data={"started": started})
    return json.dumps(render_json(report))


class Runner:
    """subprocess.run for the children (runuser ...) and systemctl: records each argv."""

    def __init__(self, check: tuple[int, str] = (0, ""), *, systemctl: int = 0,
                 check_error: Optional[BaseException] = None,
                 systemctl_error: Optional[BaseException] = None) -> None:
        self.check = check
        self.systemctl = systemctl
        self.check_error = check_error
        self.systemctl_error = systemctl_error
        self.calls: list[list[str]] = []

    def __call__(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        if argv[0] == "runuser":
            if self.check_error is not None:
                raise self.check_error
            return subprocess.CompletedProcess(argv, self.check[0], self.check[1], "")
        if self.systemctl_error is not None:
            raise self.systemctl_error
        return subprocess.CompletedProcess(argv, self.systemctl, "", "")

    @property
    def systemctl_calls(self) -> list[list[str]]:
        return [call for call in self.calls if call[0] == "systemctl"]


class Units:
    """read_unit: the state before, then the states after systemctl, the last one repeated."""

    def __init__(self, *states: UnitState) -> None:
        self.states = list(states)

    def __call__(self) -> Optional[UnitState]:
        return self.states.pop(0) if len(self.states) > 1 else self.states[0]


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


class Keyboard(Terminal):
    """A terminal's input: what is typed shows on the screen, as a terminal echoes it."""

    def __init__(self, typed: str, screen: io.StringIO) -> None:
        super().__init__(typed)
        self.screen = screen

    def readline(self, size: Optional[int] = -1) -> str:  # type: ignore[override]
        line = super().readline()
        self.screen.write(line)
        return line


@pytest.fixture(autouse=True)
def log(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The activity log in a directory of the test's."""
    path = tmp_path / "activity.log"
    monkeypatch.setattr(activity, "current", activity.Settings(str(path), False))
    monkeypatch.setattr(activity, "_notes", [])
    monkeypatch.setattr(activity, "_kept", [])       # what the record holds beyond the screen
    monkeypatch.delenv(activity.OFF_ENV, raising=False)
    return path


def stop(runner: Runner, units: Units, *, disable: bool = False, gate: str = "go", typed: str = "yes\n",
         euid: int = 0, config: str = CONFIG) -> tuple[int, str]:
    out = Terminal() if gate == "ask" else io.StringIO()
    # Without a terminal, neither side is one: a terminal's keyboard with the screen in a pipe is
    # the pipe's case (prompt.piped), which says why (test_write_prompts).
    keys = Keyboard(typed, out) if gate == "ask" else io.StringIO(typed)
    code = service_cmd.run_stop(config_path=config, disable=disable, gate=Gate(gate, keys, out),
                                out=out, err=io.StringIO(), runner=runner, read_unit=units, wait_seconds=0.0,
                                euid=lambda: euid, sleep=lambda s: None, clock=lambda: NOW)
    return code, out.getvalue()


# --------------------------------------------------------------------------- stop


def test_stop_shows_what_it_stops_and_asks() -> None:
    runner = Runner()
    code, screen = stop(runner, Units(RUNNING, STOPPED), gate="ask")
    assert code == 0
    assert screen == ("would stop replication (on since 2026-11-29 03:12 UTC):\n"
                      "  meanwhile  changes wait in Kinesis; dfr status --verbose says how long\n"
                      "  at boot    it starts again (dfr stop --disable keeps it off)\n"
                      "\n"
                      "Type yes to stop it (Enter cancels): yes\n"
                      "stopped: replication is off; it starts again at the next boot\n")
    assert runner.systemctl_calls == [["systemctl", "stop", UNIT]]
    assert activity._notes == ["stopped"]
    assert rendered_problems(screen, strict_width=True) == []
    # The pid is detail: the record's.
    assert "41234" in activity.kept_text()


def test_stop_declined_at_the_prompt_changes_nothing() -> None:
    runner = Runner()
    code, screen = stop(runner, Units(RUNNING), gate="ask", typed="\n")
    assert code == 0 and runner.calls == []
    # The cancel's screen is every command's: what came, then how to go ahead after all.
    assert screen.endswith("Type yes to stop it (Enter cancels): \n"
                           "cancelled: nothing changed (got an empty line, not yes)\n"
                           "\n"
                           "next: [host] to go ahead after all, run it again:\n"
                           "    dfr stop\n")
    assert activity._notes == ["declined at the prompt"]


def test_stop_without_a_terminal_previews_and_exits_2() -> None:
    runner = Runner()
    code, screen = stop(runner, Units(RUNNING), gate="preview")
    assert code == ExitCode.CONFIG_ERROR and runner.calls == []
    assert screen == ("dry run: nothing changed (no terminal to ask in)\n"
                      "  now        replication is on (since 2026-11-29 03:12 UTC)\n"
                      "  meanwhile  changes wait in Kinesis; dfr status --verbose says how long\n"
                      "  at boot    it starts again (dfr stop --disable keeps it off)\n"
                      "\n"
                      "next: [host] stop it:\n"
                      "    dfr stop --yes\n")
    assert rendered_problems(screen, strict_width=True) == []
    assert activity._notes == ["previewed (no terminal)"]


def test_stop_with_yes_stops_without_asking() -> None:
    runner = Runner()
    code, screen = stop(runner, Units(RUNNING, STOPPED))
    assert code == 0 and "Type" not in screen
    assert screen == "stopped: replication is off; it starts again at the next boot\n"


def test_stop_on_a_stopped_unit_has_nothing_to_stop() -> None:
    runner = Runner()
    code, screen = stop(runner, Units(STOPPED), gate="ask")
    assert code == 0 and runner.calls == []
    assert screen == "replication is off: nothing to stop\n"
    assert activity._notes == ["not running"]


def test_disable_on_a_stopped_enabled_unit_asks_to_keep_it_off_at_boot() -> None:
    runner = Runner()
    code, screen = stop(runner, Units(STOPPED, replace(STOPPED, enabled="disabled")), disable=True, gate="ask")
    assert code == 0
    assert screen.startswith("would keep replication off at boot:\n"
                             "  now      replication is off\n"
                             "  at boot  it stays off (dfr start starts it again)\n"
                             "\n"
                             "Type yes to keep it off at boot (Enter cancels): yes\n")
    assert screen.endswith("disabled: replication is off and does not start at boot\n")
    assert runner.calls == [["systemctl", "disable", "--now", UNIT]]
    assert activity._notes == ["disabled"]
    _, preview = stop(Runner(), Units(STOPPED), disable=True, gate="preview")
    assert preview.endswith("next: [host] keep it off at boot:\n    dfr stop --disable --yes\n")
    assert rendered_problems(preview, strict_width=True) == []


def test_disable_on_a_unit_off_at_boot_has_nothing_to_do() -> None:
    runner = Runner()
    code, screen = stop(runner, Units(NEVER), disable=True)
    assert code == 0 and runner.calls == []
    assert screen == "replication is off, and not started at boot: nothing to stop\n"


def test_disable_of_a_running_unit_says_both() -> None:
    _, screen = stop(Runner(), Units(RUNNING), disable=True, gate="ask", typed="\n")
    assert screen == ("would stop replication (on since 2026-11-29 03:12 UTC):\n"
                      "  meanwhile  changes wait in Kinesis; dfr status --verbose says how long\n"
                      "  at boot    it stays off (dfr start starts it again)\n"
                      "\n"
                      "Type yes to stop it and keep it off at boot (Enter cancels): \n"
                      "cancelled: nothing changed (got an empty line, not yes)\n"
                      "\n"
                      "next: [host] to go ahead after all, run it again:\n"
                      "    dfr stop --disable\n")


def test_stop_of_a_unit_not_enabled_at_boot_or_restarting_says_so() -> None:
    _, screen = stop(Runner(), Units(replace(RUNNING, enabled="disabled")), gate="ask", typed="\n")
    assert "  at boot    it stays off (dfr start starts it again)\n" in screen
    assert "Type yes to stop it (Enter cancels): \n" in screen
    # A replicator systemd restarts is not "on since": its state is a row.
    restarting = unit("activating", "auto-restart", exit_code=1, restarts=2, since=SINCE)
    _, screen = stop(Runner(), Units(restarting), gate="ask", typed="\n")
    assert screen.startswith("would stop replication:\n"
                             "  now        the replicator exited with code 1; systemd restarts it (2\n"
                             "             restarts so far)\n"
                             "  meanwhile  changes wait in Kinesis; dfr status --verbose says how long\n")
    assert rendered_problems(screen, strict_width=True) == []


@pytest.mark.parametrize("disable, boot, verb", [
    (False, "it starts again (dfr stop --disable keeps it off)", "stop it"),
    (True, "it stays off (dfr start starts it again)", "stop it and keep it off at boot")])
def test_stop_of_a_unit_still_stopping_asks_to_stop_it(disable: bool, boot: str, verb: str) -> None:
    """A second dfr stop during a slow one: what it asks is what it does."""
    stopping = unit("deactivating", "stop-sigterm", pid=41234, since=SINCE)
    rows = ("  now        replication is stopping\n"
            "  meanwhile  changes wait in Kinesis; dfr status --verbose says how long\n"
            f"  at boot    {boot}\n"
            "\n")
    runner = Runner()
    after = replace(STOPPED, enabled="disabled") if disable else STOPPED
    code, screen = stop(runner, Units(stopping, after), disable=disable, gate="ask")
    assert code == 0
    assert screen.startswith(f"would stop replication:\n{rows}Type yes to {verb} (Enter cancels): yes\n")
    assert runner.calls == [["systemctl", *(["disable", "--now"] if disable else ["stop"]), UNIT]]
    _, preview = stop(Runner(), Units(stopping), disable=disable, gate="preview")
    assert preview == (f"dry run: nothing changed (no terminal to ask in)\n{rows}next: [host] {verb}:\n"
                       f"    dfr stop{' --disable' if disable else ''} --yes\n")
    assert rendered_problems(preview, strict_width=True) == []


def test_disable_after_a_rollback_does_not_offer_dfr_start() -> None:
    """dfr start refuses a frozen target: the boot row does not name it."""
    frozen = unit("failed", "failed", exit_code=4, exited_at=SINCE, result="exit-code")
    _, screen = stop(Runner(), Units(frozen), disable=True, gate="ask", typed="\n")
    assert screen.startswith("would keep replication off at boot:\n"
                             "  now      the replicator exited with code 4 (frozen by rollback)\n"
                             "  at boot  it stays off\n"
                             "\n"
                             "Type yes to keep it off at boot (Enter cancels): \n")


def test_disable_that_leaves_it_enabled_says_so() -> None:
    code, screen = stop(Runner(systemctl=1), Units(STOPPED, STOPPED), disable=True)
    assert code == 1
    # F15 (the 2026-12-07 output review): what is still so, in words, and where to look next.
    assert screen == ("not disabled: replication is off but still starts at boot\n"
                      "\n"
                      "next: [host] see what systemd says:\n"
                      "    sudo systemctl status dsql-fallback-replicator\n")
    assert rendered_problems(screen, strict_width=True) == []


@pytest.mark.parametrize("disable", [False, True])
def test_a_stop_whose_systemctl_times_out_says_it_did_not_stop_in_time(disable: bool) -> None:
    """systemctl that did not finish refused nothing (review R1-START-C): the verdict says replication
    did not stop in time, and the systemctl line says what happened, once."""
    timeout = subprocess.TimeoutExpired(["systemctl"], service_cmd.SYSTEMCTL_SECONDS)
    code, screen = stop(Runner(systemctl_error=timeout), Units(RUNNING, RUNNING), disable=disable)
    assert code == 1
    word = "not disabled" if disable else "not stopped"
    # One blank line between the systemctl line and next: (R-D).
    verdict, said = screen.split("\nsystemctl did not finish within 2m\n\nnext: ")[0], screen
    assert " ".join(verdict.split()) == (f"{word}: replication is still on (pid 41234, since 2026-11-29 03:12 UTC): "
                                         "it did not stop in time"), said
    assert "refused" not in screen
    assert rendered_problems(screen, strict_width=True) == []


def test_a_start_whose_systemctl_times_out_still_prints_systemctl_s_line() -> None:
    """A start still waiting for the replicator's READY when systemctl gives up: line 1 says so (G06: stopped
    at starting replication), and the record keeps systemctl's line."""
    out = io.StringIO()
    timeout = subprocess.TimeoutExpired(["systemctl"], service_cmd.SYSTEMCTL_SECONDS)
    code = service_cmd.act("start", out=out, runner=Runner(systemctl_error=timeout),
                           read_unit=Units(unit("activating", "start", pid=41234, since=SINCE)), wait_seconds=0.0,
                           sleep=lambda s: None, clock=lambda: NOW, began=NOW)
    assert code == 1
    assert out.getvalue().startswith("stopped at starting replication: systemctl did not finish within 2m\n\n"
                                     "next: [host] see what it logged:\n"), out.getvalue()
    assert "systemctl: systemctl" not in out.getvalue()
    assert activity.kept_text() == "systemctl did not finish within 2m\n"


# --------------------------------------------------------------------------- refusals


def test_not_root_is_refused_with_the_wrapper_command() -> None:
    with pytest.raises(ReplicatorError) as refused:
        stop(Runner(), Units(STOPPED), euid=1000)
    assert refused.value.what == "dfr stop runs systemctl as root: run it through dfr"
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR
    assert [c.text for c in refused.value.commands] == ["dfr stop"]
    assert problems(refused.value.commands) == []


def test_another_configuration_is_refused_with_the_foreground_command() -> None:
    runner = Runner()
    with pytest.raises(ReplicatorError) as refused:
        stop(runner, Units(RUNNING), config="/home/ssm-user/rehearsal.yaml")
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR and runner.calls == []
    assert "runs only /etc/dsql-fallback-replicator/config.yaml" in refused.value.what
    # A rehearsal's replicator runs in the foreground: stop's next is Ctrl-C, not a command to run it
    # (the review of batch D, D-UX-1); start's is its foreground dfr run.
    from dsql_fallback_replicator.runnable import FOREGROUND_STOP

    assert refused.value.commands == () and refused.value.action == FOREGROUND_STOP
    with pytest.raises(ReplicatorError) as refused:
        service_cmd.refuse_other_config("start", "/home/ssm-user/rehearsal.yaml")
    assert [c.text for c in refused.value.commands][0].endswith(" /home/ssm-user/rehearsal.yaml run")
    assert problems(refused.value.commands) == []


def test_a_missing_unit_points_at_the_install_script() -> None:
    runner = Runner()
    with pytest.raises(ReplicatorError) as refused:
        stop(runner, Units(unit(load="not-found", enabled=None)))
    assert "not installed" in refused.value.what and runner.calls == []
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR
    assert [c.text for c in refused.value.commands] == ["sudo sh ~/dfr/deploy/install.sh"]
    assert problems(refused.value.commands) == []


def test_without_systemd_it_says_so() -> None:
    with pytest.raises(ReplicatorError, match="systemd does not answer here"):
        service_cmd.run_stop(config_path=CONFIG, disable=False, gate=Gate("go"), out=io.StringIO(),
                             err=io.StringIO(), runner=Runner(), read_unit=lambda: None, euid=lambda: 0)


# --------------------------------------------------------------------------- the children


def test_a_child_runs_as_dfr_with_the_wrappers_files_and_writes_no_activity_line() -> None:
    argv = service_cmd.child_argv(CONFIG, ["check", "--json", "--for-start"],
                                  {"DFR_STATE_DIR": "/var/lib/dsql-fallback-replicator",
                                   "DFR_ENV_FILE": "/etc/dsql-fallback-replicator/env", "HOME": "/root"})
    assert argv[:5] == ["runuser", "-u", "dfr", "--", "env"]
    assert argv[5:9] == ["DFR_STATE_DIR=/var/lib/dsql-fallback-replicator",
                         "DFR_ENV_FILE=/etc/dsql-fallback-replicator/env", "DFR_ACTIVITY=off", "DFR_NO_PROMPT=1"]
    assert argv[-4:] == [CONFIG, "check", "--json", "--for-start"]
    assert not any(word.startswith("HOME=") for word in argv)
    assert service_cmd.check_argv(CONFIG, {})[-4:] == [CONFIG, "run", "--check", "--json"]


def test_a_child_that_hangs_could_not_check() -> None:
    runner = Runner(check_error=subprocess.TimeoutExpired(["runuser"], 1.0))
    result = service_cmd.run_child(CONFIG, ["run", "--check", "--json"], runner=runner, timeout=120.0)
    assert result.code == 3 and result.report is None
    # X3 (the 2026-12-07 output review): "cannot tell", and the step and the time in words.
    assert service_cmd.could_not_check(result) == ("cannot tell (the check did not finish within 2m); starting "
                                                   "anyway: the replicator retries until it answers")


def test_a_child_that_prints_no_document_names_dfr_check() -> None:
    result = service_cmd.run_child(CONFIG, ["run", "--check", "--json"], runner=Runner((1, "Traceback\n")),
                                   timeout=120.0)
    assert result.code == 1 and result.report is not None
    [item] = result.report.checks
    assert [c.text for c in item.commands] == ["dfr check"]
    assert result.report.verdict_line == "run --check did not answer"


def test_a_childs_document_is_kept() -> None:
    result = service_cmd.run_child(CONFIG, ["run", "--check", "--json"], runner=Runner((0, check_document())),
                                   timeout=120.0)
    assert result.code == 0 and result.data == {"started": True}
    assert result.document is not None and result.document["verdict"] == "replication would start"


# --------------------------------------------------------------------------- through main: one activity line


def _fake(monkeypatch: pytest.MonkeyPatch, function: Any, **given: Any) -> None:
    monkeypatch.setattr(function, "__kwdefaults__", {**function.__kwdefaults__, **given})


@pytest.mark.parametrize(("words", "units", "check", "result"), [
    (["start", "--yes"], (STOPPED, RUNNING), (0, check_document()),
     "exit 0 · {s} · running, pid 41234 · said: done: replication is on"),
    # A later start asks nothing, so without a terminal it just runs (G06-start-after-stop).
    (["start"], (STOPPED, RUNNING), (0, check_document()),
     "exit 0 · {s} · running, pid 41234 · said: done: replication is on"),
    (["stop", "--yes"], (RUNNING, STOPPED), (0, ""), "exit 0 · {s} · stopped"),
    (["stop", "--disable", "--yes"], (STOPPED, NEVER), (0, ""), "exit 0 · {s} · disabled"),
    (["disable", "--yes"], (STOPPED, NEVER), (0, ""), "exit 0 · {s} · disabled"),
    (["restart", "--yes"], (STOPPED, RUNNING), (0, check_document()),
     "exit 0 · {s} · running, pid 41234 · said: done: replication is on"),
], ids=lambda value: " ".join(value) if isinstance(value, list) else None)
def test_one_activity_line_per_verb(words: list[str], units: tuple[UnitState, ...], check: tuple[int, str],
                                    result: str, log: Path, monkeypatch: pytest.MonkeyPatch,
                                    capsys: pytest.CaptureFixture[str]) -> None:
    """main writes the verb's one line, with what the verb noted; the children wrote none."""
    fakes = dict(runner=Runner(check), read_unit=Units(*units), wait_seconds=0.0, euid=lambda: 0,
                 sleep=lambda s: None, clock=lambda: NOW)
    _fake(monkeypatch, service_cmd.run_stop, **fakes)
    _fake(monkeypatch, start_cmd.run_start, **fakes, environ={})
    monkeypatch.setattr(start_cmd, "_load", lambda path, environ: None)
    monkeypatch.setenv("SUDO_USER", "ssm-user")
    monkeypatch.setenv("DFR_NO_PROMPT", "1")
    main([CONFIG, *words])
    capsys.readouterr()
    lines = log.read_text().splitlines()
    assert len(lines) == 1, lines
    head, _, tail = lines[0].partition("  → ")
    assert head.endswith(f"  ssm-user  {' '.join(words)}")
    seconds = tail.split(" · ")[1]
    assert tail == result.format(s=seconds)


@pytest.mark.parametrize(("verb", "says"), [("start", "start"), ("restart", "start"), ("stop", "stop"),
                                            ("disable", "stop")])
def test_the_service_command_reaches_the_verbs(verb: str, says: str, monkeypatch: pytest.MonkeyPatch,
                                               capsys: pytest.CaptureFixture[str]) -> None:
    """What an old wrapper runs (service VERB) is the verb itself: not as root, it names the
    wrapper's command."""
    _fake(monkeypatch, service_cmd.run_stop, euid=lambda: 1000)
    _fake(monkeypatch, start_cmd.run_start, euid=lambda: 1000)
    assert main([CONFIG, "service", verb]) == ExitCode.CONFIG_ERROR
    err = capsys.readouterr().err
    assert err.startswith(f"error: dfr {says} runs systemctl as root: run it through dfr\n")
    assert f"    dfr {says}\n" in err and "not available in this build" not in err
