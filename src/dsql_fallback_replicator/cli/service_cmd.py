# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr stop`` and what ``dfr start`` shares with it: the children as the service user, the unit
read from systemd, ``systemctl`` and the one result line (design §5.6, §5.7, D27).

``dfr stop`` shows ``would stop replication (on since 21:57 UTC):`` with what happens meanwhile and
at boot, and asks ``Type yes to stop it (Enter cancels)`` (``--disable``: also at boot); ``--yes``
skips the question; without a terminal it only previews (exit 2). On a stopped unit it has nothing
to stop, except with ``--disable`` on a unit still enabled at boot (it asks).

Both refuse a configuration other than the service's (S32): the unit runs only
``/etc/dsql-fallback-replicator/config.yaml``; the refusal prints the foreground ``run`` for that
file.

The command keeps to one activity line: what it adds (``stopped``) goes in with
``activity.note``, and the children write none (``DFR_ACTIVITY=off``).

The result lines say what the replicator does in plain words, not systemd's (the 2026-12-07
output review, finding F15): ``started: replication is on (pid 41234, since 05:12 UTC)``, ``not
started: the replicator exited with code 1; systemd restarts it (2 restarts so far)``; a stop or a
disable systemd refused ends with the systemctl command that says why. ``systemd.describe`` stays
the words of status, of the activity note and of the runbook's exit-code table. A child that does
not finish is ``cannot tell`` (X3), in a duration's words (``the check did not finish within 2m``,
F11).
"""

from __future__ import annotations

import dataclasses
import json
import os
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional, TextIO

from .. import activity, systemd
from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..runnable import FOREGROUND_STOP, HOST_CONFIG, Command, check_command, dfr, logs_command, program_command
from ..systemd import UnitState
from . import prompt
from .output import (Check, Role, cited, count, format_duration, is_copy_marker, lead, own_lead, preview_header,
                     preview_rows, prose_lines, when)
from .prompt import Gate
from .report import Fact, Report, command_lines, from_json, told_why

UNIT = systemd.UNIT
SERVICE_USER = "dfr"
CHECK_SECONDS = 120.0               # run --check opens the target and reads Kinesis: an outage can hang it
SYSTEMCTL_SECONDS = 120.0           # start waits for the replicator's READY (Type=notify), stop up to TimeoutStopSec
_WIDTH = 76
# The variables the wrapper gives (deploy/dfr) that the children, run as dfr, must see too.
_PASSED_ON = ("DFR_STATE_DIR", "DFR_ENV_FILE")
_RUNNING = ("active", "activating", "reloading")
_SYSTEMCTL = {"start": ("enable", "--now"), "restart": ("restart",), "stop": ("stop",), "disable": ("disable", "--now"),
              "enable": ("enable",)}
_DONE = {"start": "started", "restart": "restarted", "stop": "stopped", "disable": "disabled", "enable": "enabled"}
_REFUSED = "systemd refused it"             # systemctl's last line when it printed none
_TIMED_OUT = f"systemctl did not finish within {format_duration(SYSTEMCTL_SECONDS)}"   # not a refusal


def say(out: TextIO, text: str, *, color: bool = False, look: bool = False, role: Optional[Role] = None) -> None:
    """Prose at column 0, wrapped at 76. With ``color`` only its lead is painted (V2-01, V2-02;
    ``output.lead``: ``started:`` green, yellow with ``look`` when the screen showed a ``!`` or
    ``✗``, ``not started:`` bold red); ``role``: the words before its first colon in that role
    instead (dfr stop's ``stopped:``, whose role only it knows). Citations dim (V2-09)."""
    lines = prose_lines(text, indent=0, hang=0, width=_WIDTH)
    if role is not None and ": " in text:
        lines[0] = own_lead(lines[0], text.split(": ", 1)[0] + ":", role, color=color, look=look)
    else:
        lines[0] = lead(lines[0], color=color, look=look, phrases=False)
    out.write("\n".join(cited(line, color=color) for line in lines) + "\n")


def say_next(out: TextIO, note: Optional[str], commands: Sequence[Command] = (), *, label: str = "next:",
             color: bool = False) -> None:
    """The step after what was said: one blank line, then ``next:`` with its commands, a block to
    copy (bold with ``color``; R-A and R-D of the 2026-12-08 output batch). Every caller has said
    something before it."""
    out.write("\n" + "\n".join(command_lines(note, tuple(commands), here="host", label=label, label_indent=0,
                                             width=_WIDTH, color=color)) + "\n")


def _program() -> list[str]:
    """The replicator, as the service user runs it: the venv's own command next to this Python."""
    script = Path(sys.executable).with_name("dsql-fallback-replicator")
    if script.is_file():
        return [str(script)]
    return [sys.executable, "-I", "-m", "dsql_fallback_replicator.cli.main"]


def child_argv(config_path: str, words: Sequence[str], environ: Optional[Mapping[str, str]] = None) -> list[str]:
    """``runuser -u dfr -- env DFR_STATE_DIR=… DFR_ENV_FILE=… DFR_ACTIVITY=off DFR_NO_PROMPT=1 <bin>
    <config> <words>``: a child of dfr start as the service user, with no activity line and no
    question (§5.6)."""
    environ = os.environ if environ is None else environ
    given = [f"{name}={environ[name]}" for name in _PASSED_ON if environ.get(name)]
    return ["runuser", "-u", SERVICE_USER, "--", "env", *given, f"{activity.OFF_ENV}=off",
            f"{prompt.NO_PROMPT_ENV}=1", *_program(), os.path.abspath(config_path), *words]


def check_argv(config_path: str, environ: Optional[Mapping[str, str]] = None) -> list[str]:
    """The ``run --check --json`` child: the check as the replicator judges it."""
    return child_argv(config_path, ("run", "--check", "--json"), environ)


@dataclasses.dataclass(frozen=True)
class CheckResult:
    """A child's exit code, its report and its document (None when it printed none)."""

    code: int
    report: Optional[Report]          # None when the child printed no document and timed out
    detail: Optional[str] = None      # what went wrong when there is no report
    document: Optional[dict[str, Any]] = None
    command: Optional[str] = None     # the child's words (--verbose and the activity log; F11)

    @property
    def data(self) -> dict[str, Any]:
        return dict(self.report.data) if self.report is not None else {}


def _unreadable(code: int, detail: str, *, command: str = "run --check") -> Report:
    """A child that printed no document: one item, ``dfr check`` to see what it says."""
    check = Check("fail", "check", detail, "see what the checks say", (check_command(),), "check_failed")
    return Report(command=command, config="", checks=[check], verdict=f"{command} did not answer",
                  subject=command.split(" ", 1)[0], exit_code=code or 1)


def step_name(words: Sequence[str]) -> str:
    """The child as the screens name it (F11): ``the check``, ``the preparation (init)``, ``the
    30s sample``; never its words, whose digest and ``--again`` the operator never typed."""
    if words and words[0] == "init":
        return "the preparation (init)"
    if "--dry-run" in words:
        return "the 30s sample" if "30s" in words else "the dry run"
    return "the check"


def run_child(config_path: str, words: Sequence[str], *, runner: Callable[..., Any], timeout: float,
              environ: Optional[Mapping[str, str]] = None) -> CheckResult:
    """A child's exit code and its report (an error document becomes a report too). A child that
    does not finish in ``timeout`` cannot tell (3): ``the check did not finish within 2m``."""
    command = " ".join(word for word in words if word != "--json")
    try:
        done = runner(child_argv(config_path, words, environ), capture_output=True, text=True, check=False,
                      timeout=timeout)
    except subprocess.TimeoutExpired:
        return CheckResult(3, None, f"{step_name(words)} did not finish within {format_duration(timeout)}",
                           command=command)
    except OSError as exc:
        return CheckResult(1, _unreadable(1, f"{command} could not run: {exc.strerror or exc}", command=command))
    code = int(done.returncode)
    try:
        document = json.loads(done.stdout or "")
        report = from_json(document)
    except (ValueError, TypeError, KeyError, AttributeError):
        # Its last line that says something: a copy marker ends an error's block of commands.
        last = [line for line in (done.stderr or "").strip().splitlines() if not is_copy_marker(line)]
        detail = last[-1] if last else f"{command} exited with code {code} and printed no result"
        return CheckResult(code or 1, _unreadable(code, detail, command=command))
    return CheckResult(code, report, document=document if isinstance(document, dict) else None)


def run_check(config_path: str, *, runner: Callable[..., Any], environ: Optional[Mapping[str, str]] = None
              ) -> CheckResult:
    """``run --check --json`` as dfr (P1's check, 120 s)."""
    return run_child(config_path, ("run", "--check", "--json"), runner=runner, timeout=CHECK_SECONDS,
                     environ=environ)


def could_not_check(result: CheckResult) -> str:
    """``cannot tell (the target does not answer); starting anyway: the replicator waits for the
    target``.
    The verdict's why follows ``cannot tell: `` (X3; ``report.told_why``), or, from a child of an
    earlier version, ``could not check: ``."""
    what = result.detail
    if what is None and result.report is not None:
        verdict = result.report.verdict_line
        what = told_why(verdict) or verdict.split("could not check: ", 1)[-1]
    what = what or "the check could not reach the target"
    waits = "the replicator waits for the target" if "target" in what else "the replicator retries until it answers"
    return f"cannot tell ({what}); starting anyway: {waits}"


# --------------------------------------------------------------------------- the unit


def refuse_other_config(verb: str, config_path: str) -> None:
    """S32: the unit runs only the service's file. Another one (a rehearsal's) runs in the
    foreground instead, with the program itself."""
    path = os.path.abspath(config_path)
    if path == HOST_CONFIG:
        return
    if verb == "stop":
        # A rehearsal's replicator runs in the foreground: Ctrl-C stops it, and it never starts at
        # boot (the review of batch D, D-UX-1: its next: was to run it, to someone who asked to
        # stop).
        raise ReplicatorError(f"dfr {verb} drives the service, which runs only {HOST_CONFIG}",
                              why=f"this configuration is {path}: its replication runs in the foreground, never "
                                  "at boot",
                              action=FOREGROUND_STOP, exit_code=ExitCode.CONFIG_ERROR)
    raise ReplicatorError(f"dfr {verb} drives the service, which runs only {HOST_CONFIG}",
                          why=f"this configuration is {path}",
                          action="to replicate with it in the foreground (it shows its check, then asks; "
                                 "Ctrl-C stops it)",
                          commands=(program_command(path, "run"),), exit_code=ExitCode.CONFIG_ERROR)


def require_root(verb: str, euid: Callable[[], int]) -> None:
    if euid() != 0:
        raise ReplicatorError(f"dfr {verb} runs systemctl as root: run it through dfr",
                              action="on the replicator host the dfr wrapper runs it as root",
                              commands=(dfr(verb),), exit_code=ExitCode.CONFIG_ERROR)


def read_before(verb: str, read_unit: Callable[[], Optional[UnitState]]) -> UnitState:
    """The unit before anything runs: refused when systemd does not answer or has no such unit."""
    before = read_unit()
    if before is None:
        raise ReplicatorError(f"systemd does not answer here: dfr {verb} drives the service on the replicator host")
    if before.load == "not-found":
        raise ReplicatorError(f"the service {UNIT} is not installed: systemd has no unit of that name",
                              action="install it (the install script puts the unit in place)",
                              commands=(Command("sudo sh ~/dfr/deploy/install.sh"),),
                              exit_code=ExitCode.CONFIG_ERROR)
    return before


def running(state: Optional[UnitState]) -> bool:
    return state is not None and state.active in _RUNNING


def enabled(state: Optional[UnitState]) -> bool:
    return state is not None and (state.enabled or "").startswith("enabled")


def running_text(state: UnitState, now: datetime, *, age: bool = True) -> str:
    """``pid 41234, since 05:12 UTC, 3d 2h`` (``age`` False: without the age; STYLE rule 4)."""
    parts = [f"pid {state.main_pid}" if state.main_pid else "no pid yet"]
    if state.since is not None:
        parts.append(f"since {when(state.since, now, ago=False)}")
        if age:
            parts.append(format_duration(max(0.0, (now - state.since).total_seconds())))
    return ", ".join(parts)


def run_state(state: UnitState, now: datetime) -> str:
    """The unit in the result lines' words (F15): the state is replication's (``replication is on
    (pid 41234, since 05:12 UTC)``, ``replication is off``), an exit the replicator's (``the
    replicator exited with code 1; systemd restarts it (2 restarts so far)``)."""
    if state.active == "active":
        return f"replication is on ({running_text(state, now, age=False)})"
    if state.active == "activating" and state.sub.startswith("auto-restart"):
        if state.exit_code is not None:
            ended = f"the replicator exited with code {state.exit_code}"
        elif state.result and state.result != "success":
            ended = f"the replicator ended ({systemd._RESULTS.get(state.result, state.result)})"
        else:
            ended = "the replicator ended"
        return f"{ended}; systemd restarts it ({count(state.restarts, 'restart')} so far)"
    if state.active in ("failed", "inactive") and state.exited_at is not None:
        if state.exit_code is not None and state.result == "start-limit-hit":
            return (f"the replicator exited with code {state.exit_code}, and systemd stopped restarting it "
                    "(start limit)")
        if state.exit_code is not None:
            meaning = systemd.EXIT_MEANINGS.get(state.exit_code)
            return f"the replicator exited with code {state.exit_code}" + (f" ({meaning})" if meaning else "")
        return f"replication is off ({systemd._RESULTS.get(state.result, state.result or 'stopped')})"
    if state.active in ("failed", "inactive"):
        return "replication is off" if state.active == "inactive" or not state.result else \
            f"replication is off ({systemd._RESULTS.get(state.result, state.result)})"
    if state.active == "activating":
        return "replication is starting"
    if state.active == "deactivating":
        return "replication is stopping"
    return f"the service is {state.active}"


def _settled(verb: str, state: UnitState) -> bool:
    """The unit got where the verb sends it, or as far as it will: running, or ended, or restarting
    after a crash (start, restart); not running any more (stop, disable); enabled (enable)."""
    if verb in ("start", "restart"):
        return state.active in ("active", "failed", "inactive") or (
            state.active == "activating" and state.sub.startswith("auto-restart"))
    if verb == "enable":
        return True
    return state.active not in (*_RUNNING, "deactivating")


def _success(verb: str, state: UnitState) -> bool:
    if verb in ("start", "restart"):
        return state.active == "active"
    if verb == "enable":
        return enabled(state)
    stopped = state.active in ("inactive", "failed")
    if verb == "disable":
        return stopped and not enabled(state)
    return stopped


def _reason(since: datetime) -> Optional[str]:
    """Why the replicator ended, from its activity line when that line was written after this verb
    began (``systemd run → exit 2 · 1.2s · error: …``)."""
    try:
        entry = activity.last("run")
    except Exception:  # noqa: BLE001 - a record, never what decides
        return None
    if entry is None or entry.error is None or entry.at < since - timedelta(seconds=5):
        return None
    return entry.error


def systemctl(verb: str, *, runner: Callable[..., Any]) -> str:
    """``systemctl <verb's words> UNIT``: "" when it succeeded, else its last line."""
    try:
        done = runner(["systemctl", *_SYSTEMCTL[verb], UNIT], capture_output=True, text=True, check=False,
                      timeout=SYSTEMCTL_SECONDS)
    except subprocess.TimeoutExpired:
        return _TIMED_OUT
    except OSError as exc:
        raise ReplicatorError(f"systemctl could not run: {exc.strerror or exc}") from None
    if done.returncode != 0:
        return ((done.stderr or "").strip().splitlines() or [_REFUSED])[-1]
    return ""


def _systemctl_said(message: str) -> str:
    """``systemctl: <its last line>``; a line that names systemctl itself stands alone."""
    return message if message.startswith("systemctl ") else f"systemctl: {message}"


def watch_next(out: TextIO, *, snapshot: bool, into: Optional[str] = None, color: bool = False) -> None:
    """Every start ends here (G06-start-first-end): wait until every table has a verification
    result (``status --wait``, decision 2 of 2026-12-18). The first start in snapshot mode loads
    the tables first (``admin resync --all``, which asks on its own; its screen gives the wait)."""
    from .status_cmd import WAIT_LABEL      # the wait's own words (lazy: status_cmd is large)

    del into
    if snapshot:
        say_next(out, "load every table from DSQL", (dfr("admin", "resync", "--all"),), color=color)
    else:
        say_next(out, WAIT_LABEL, (dfr("status", "--wait"),), color=color)


def act(verb: str, *, out: TextIO, runner: Callable[..., Any], read_unit: Callable[[], Optional[UnitState]],
        wait_seconds: float, sleep: Callable[[float], None], clock: Callable[[], datetime], began: datetime,
        snapshot: bool = False, also: Sequence[str] = (), color: bool = False, look: bool = False,
        settled: Callable[[], None] = lambda: None, into: Optional[str] = None,
        took: Optional[float] = None, step: Optional[Callable[[UnitState, datetime], None]] = None,
        ending: Callable[[], None] = lambda: None, rows: Sequence[str] = ()) -> int:
    """systemctl (``also`` first: ``enable`` before a restart of a unit not enabled at boot), then
    the unit's state until it settles (``wait_seconds`` at most), in one line. ``color``: its
    ``next:`` commands bold (``say_next``) and its result's word painted (``say``); ``look``: kept
    for its callers (a ``done:`` line is green, conventions §1). ``settled``: called once the wait
    is over, before anything is said (dfr start takes its live line away, V2-14). dfr start's
    (G06): ``took``, the seconds since the answer (line 1 says the total from a minute on);
    ``step``, given the unit's state once it settled (start's record keeps its ✓ line); ``ending``,
    called after the screen and before a failure's ``details:`` line (start's detail block);
    ``rows``, under a success's line 1 (a --force's ``!`` row)."""
    del look
    message = ""
    for first in also:
        message = systemctl(first, runner=runner) or message
    message = systemctl(verb, runner=runner) or message
    deadline = time.monotonic() + wait_seconds
    state = read_unit()
    while state is not None and not _settled(verb, state) and time.monotonic() < deadline:
        sleep(0.5)
        state = read_unit()
    settled()
    now = clock()
    if state is None:
        raise ReplicatorError(f"systemd does not answer: the state of {UNIT} after systemctl is not known",
                              why=message or None)
    described = systemd.describe(state, now)          # systemd's words: the activity note's
    if step is not None:
        step(state, now)
    if _success(verb, state):
        code = _succeeded(verb, state, now, out=out, snapshot=snapshot, color=color, into=into, took=took,
                          rows=rows)
        ending()
        return code
    word = "not " + _DONE[verb]
    shown = run_state(state, now)
    refused = bool(message) and not state.exit_code
    if verb in ("start", "restart"):
        from .output import say_details, state_line

        reason = _reason(began)
        at = "starting replication" if verb == "start" else "restarting replication"
        forms = _stop_forms(state, shown, reason)
        if message == _TIMED_OUT:
            # systemctl gave up waiting (replication may still come up): say that, not only the
            # unit's state.
            forms = [f"{_TIMED_OUT}; {shown}", _TIMED_OUT]
        line = state_line(f"stopped at {at}", forms, color=color, took=took)
        out.write(line + "\n")
        if refused:
            activity.keep(_systemctl_said(message))
        if state.exit_code in (2, 3, 4):
            say_next(out, "see what stops it", (check_command(),), color=color)
        else:
            say_next(out, "see what it logged", (logs_command(since=f"{began:%Y-%m-%d %H:%M:%S} UTC", errors=True),),
                     color=color)
        ending()
        say_details(out, "start", color=color)
    elif verb == "enable":
        say(out, f"not enabled at boot: {message or shown}", color=color, role="fail")
        ending()
    else:
        if verb == "disable" and not running(state) and enabled(state):
            say(out, f"{word}: replication is off but still starts at boot", color=color, role="fail")
        elif running(state):
            # A systemctl that timed out refused nothing (review R1-START-C): systemd did not stop it in time.
            said = "systemd refused the stop" if refused and message != _TIMED_OUT else "it did not stop in time"
            say(out, f"{word}: replication is still on ({running_text(state, now, age=False)}): {said}",
                color=color, role="fail")
        else:
            say(out, f"{word}: {shown}", color=color, role="fail")
        if refused and message != _REFUSED:
            say(out, _systemctl_said(message))
        say_next(out, "see what systemd says", (Command(f"sudo systemctl status {UNIT}"),), color=color)
        ending()
    activity.note(f"{word}: {described}")
    return ExitCode.RUNTIME_ERROR


def _stop_forms(state: UnitState, shown: str, reason: Optional[str]) -> list[str]:
    """Line 1's reason when systemd did not complete a start, longest first: ``the replicator
    exited with code 2 (an operator must act: not restarted): <why>`` down to ``exit code 2
    (config error)`` (G06-start-after-stop), so that it fits on one line: the line already says
    where it stopped (``stopped at starting replication: exit code 2 (config error)``), and the
    replicator's name with the meaning passes 76 columns there."""
    forms = ([f"{shown}: {reason}"] if reason else []) + [shown]
    if state.exit_code is not None:
        try:
            name = ExitCode(state.exit_code).name.lower().replace("_", " ")
        except ValueError:
            name = ""
        exited = f"exit code {state.exit_code}"
        forms += [f"{exited} ({name})", exited] if name else [exited]
    return forms


def _succeeded(verb: str, state: UnitState, now: datetime, *, out: TextIO, snapshot: bool,
               color: bool = False, into: Optional[str] = None, took: Optional[float] = None,
               rows: Sequence[str] = ()) -> int:
    from .output import state_line

    if verb in ("start", "restart"):
        reason = "replication is on" if verb == "start" else "replication restarted with the changed configuration"
        out.write(state_line("done", reason, took=took, color=color) + "\n")
        for row in rows:
            out.write(row + "\n")
        watch_next(out, snapshot=snapshot, into=into, color=color)
        activity.note(f"running, pid {state.main_pid}" if state.main_pid else "running")
    elif verb == "stop":
        boot = "; it starts again at the next boot" if enabled(state) else ""
        say(out, f"stopped: replication is off{boot}", color=color, role="ok")
        activity.note("stopped")
    elif verb == "enable":
        out.write(state_line("done", "replication now starts at boot too", color=color) + "\n")
        activity.note("enabled at boot")
    else:
        say(out, "disabled: replication is off and does not start at boot", color=color, role="ok")
        activity.note("disabled")
    return ExitCode.OK


def ask(gate: Gate, report: Report, word_ask: prompt.Ask, *, verbose: bool = False) -> Optional[int]:
    """The preview and the question through the gate: None to go on, else the exit code (0
    declined, 2 previewed), with its activity note."""
    try:
        outcome = prompt.through(gate, report, word_ask, verbose=verbose)
    except (OSError, ValueError):       # an answer it could not read (not UTF-8, a read error): nothing changed
        gate.output.write("\n")
        outcome = "declined"
    if outcome == "go":
        return None
    if outcome == "previewed":
        activity.note("previewed (no terminal)")
        return ExitCode.CONFIG_ERROR
    activity.note("declined at the prompt")
    return ExitCode.OK


# --------------------------------------------------------------------------- dfr stop


def run_stop(*, config_path: str, disable: bool, gate: Gate, out: TextIO, err: TextIO,
             runner: Callable[..., Any] = subprocess.run,
             read_unit: Callable[[], Optional[UnitState]] = systemd.read_unit,
             wait_seconds: float = 20.0, euid: Callable[[], int] = os.geteuid,
             sleep: Callable[[float], None] = time.sleep,
             clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> int:
    """``dfr stop`` (``--disable``: also at boot), shown and asked through ``gate`` (design §5.7).
    0 when the unit is where it was sent (or already was), 1 when systemd did not get it there, 2
    previewed; declined at the prompt 0."""
    verb = "disable" if disable else "stop"
    refuse_other_config("stop", config_path)
    require_root("stop", euid)
    before = read_before("stop", read_unit)
    now = clock()
    active = running(before) or before.active == "deactivating"
    if not active and not (disable and enabled(before)):
        say(out, "replication is off: nothing to stop" if not disable else
            "replication is off, and not started at boot: nothing to stop")
        activity.note("not running")
        return ExitCode.OK
    report, question = _stop_preview(before, now, disable=disable, headed=gate.mode != "preview")
    words = ["stop", *(["--disable"] if disable else [])]
    refused = ask(gate, report, prompt.Ask("yes", question, (dfr(*words, "--yes"),), again=(dfr(*words),)))
    if refused is not None:
        return refused
    return act(verb, out=out, runner=runner, read_unit=read_unit, wait_seconds=wait_seconds, sleep=sleep,
               clock=clock, began=now, color=gate.color)


def _stop_preview(before: UnitState, now: datetime, *, disable: bool, headed: bool = True) -> tuple[Report, str]:
    """The preview and its question: ``would stop replication (on since 21:57 UTC):`` (``would keep
    replication off at boot:`` for ``--disable`` on a stopped unit; one still stopping is stopped),
    then its rows: ``now``, the unit's state when the header does not say it (not simply on, or not
    ``headed``: without a terminal the header is not shown); ``meanwhile``, where the changes wait
    (no hours: dfr status --verbose reads the retention, dfr stop asks nothing of AWS or the
    target); ``at boot`` (after a rollback without dfr start, which refuses a frozen target). The
    pid is the record's (``unit``)."""
    on = running(before) or before.active == "deactivating"
    since = None
    if before.active == "active" and before.since is not None:
        since = f"since {when(before.since, now, ago=False)}"
    header = preview_header("stop replication" if on else "keep replication off at boot",
                            note=f"on {since}" if since else None)
    rows = []
    if before.active != "active":
        rows.append(("now", run_state(before, now)))
    elif not headed:
        rows.append(("now", "replication is on" + (f" ({since})" if since else "")))
    if on:
        rows.append(("meanwhile", "changes wait in Kinesis; dfr status --verbose says how long"))
    if not disable and enabled(before):
        boot = "it starts again (dfr stop --disable keeps it off)"
    elif not on and before.exit_code == ExitCode.FROZEN:
        boot = "it stays off"
    else:
        boot = "it stays off (dfr start starts it again)"
    rows.append(("at boot", boot))
    verb = "keep it off at boot" if not on else "stop it and keep it off at boot" if disable else "stop it"
    facts = [Fact("unit", running_text(before, now))] if before.active == "active" else []
    return Report(command="stop", config="", checks=[], verdict=header.removesuffix(":"), state=header,
                  sections=[("", preview_rows(rows))], facts=facts, verbose_option=False,
                  json_option=False), prompt.confirm_question("yes", verb)


__all__ = ["CHECK_SECONDS", "CheckResult", "act", "check_argv", "child_argv", "run_check", "run_child", "run_state",
           "run_stop", "step_name"]
