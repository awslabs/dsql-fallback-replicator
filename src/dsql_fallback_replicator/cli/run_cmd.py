# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``run``: hold the lease, run the shard workers and the supervisor, stop cleanly.

The main thread renews the lease and watches the workers and the supervisor
(``Replication.tick``: failures and the watchdog). A stall found by the watchdog ends the
process at once (``os._exit(1)``): a stuck thread cannot be joined and a black-holed network
can hang the lease release, while the lease simply expires and the restarted process on the
same host takes it over (3-12).

How run ended is told once, by ``_stopped`` in ``_run``'s handler, before the cleanup sends
systemd ``STOPPING=1`` (from then on ``TimeoutStopSec`` runs) and so also for a start check that
fails before replication exists. A fatal exit is counted toward the sentinel, logged as an ERROR
event with its cause and how many of ``policy.crash_loop_limit`` it is, and notified with that
count; the one that writes the sentinel says that systemd stops restarting run. The watchdog's
exit does the same before ``os._exit``. An exit systemd does not restart (code 2) is notified
too. Every notice of how run ended is sent from a thread run waits ``EXIT_NOTICE_SECONDS`` for:
SNS out of reach must not hold up the exit. Under systemd there is no ``--debug``: a bug (an error
that is no ``ReplicatorError``) writes its crash file (``crash.write``, STYLE rule 32), whose path
the event (``trace``) and the notice (``trace: <path>``) name; the event also has the traceback
when the log level is DEBUG.

In a terminal (stdin and stdout terminals, no ``INVOCATION_ID``: a rehearsal's foreground run) run
shows its start judgement and asks ``Type yes to start replication in the foreground`` before it
takes the lease (S37); a "no" prints the judgement and asks nothing, with ``run --check``'s code;
``--yes`` skips the question. ``--reset-crash-limit`` shows the stop it clears and asks too (S5).
"""

from __future__ import annotations

import logging
import signal
import sys
import threading
import time
import traceback
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace as replaced
from typing import Any, Optional, TextIO

import mysql.connector
import psycopg

from .. import __version__, activity, crash, host_state
from ..apply.errors import is_connection_loss
from ..apply.replication import Replication
from ..notify import sd_notify
from ..runnable import Command, joined, logs_command, start_commands
from ..sentinel import HEALTHY_AFTER_SECONDS, Sentinel, SentinelError, SentinelUnreadable, last_fatal_at
from ..source.retention import with_margin
from ..config.model import ReplicatorConfig
from ..errors import ReplicatorError, TargetUnavailable, with_restarts
from ..exit_codes import ExitCode
from ..logs import event
from ..meta import lease
from ..services import Services
from ..source.kinesis import KinesisThrottled, KinesisUnavailable
from ..startup import StartupPlan, startup_plan
from ..supervisor import watchdog
from ..supervisor.metrics import page
from ..supervisor.watchdog import Stall
from ..target.db import TargetDb
from . import prompt
from .prompt import GO, Gate

_TRANSIENT = (psycopg.Error, mysql.connector.Error, OSError)


@contextmanager
def stop_on_signals(stop: threading.Event) -> Iterator[None]:
    """SIGTERM and SIGINT request a graceful stop (requirement 1-4). Main thread only."""

    def handler(signum: int, frame: Any) -> None:
        stop.set()

    previous = {sig: signal.signal(sig, handler) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        yield
    finally:
        for sig, old in previous.items():
            signal.signal(sig, old)


def run_replicator(
    cfg: ReplicatorConfig,
    services: Services,
    *,
    stop: threading.Event,
    log: logging.Logger,
    heartbeat_interval: Optional[float] = None,
    gate: Gate = GO,
) -> int:
    sentinel = services.sentinel(cfg)
    try:
        sentinel.check()                     # exit code 3 before touching anything (8-11)
    except SentinelError as exc:
        # Else the JSON log had no line on why the replicator did not start, only the journal's
        # stderr block.
        refused = ("the replicator refuses to start: the sentinel cannot be read"
                   if isinstance(exc, SentinelUnreadable)
                   else "the replicator refuses to start: restarts are suppressed by the sentinel")
        event(log, logging.ERROR, refused, error=exc.what, why=exc.why, action=exc.action,
              commands=joined(exc.commands) or None, path=str(sentinel.sentinel_path))
        raise
    try:
        code = _run(cfg, services, stop=stop, log=log, heartbeat_interval=heartbeat_interval, sentinel=sentinel,
                    gate=gate)
    except _NotStarted as refused:          # a terminal's run that did not start: nothing ran, nothing to count
        return refused.code
    sentinel.record_healthy()
    return code


class _NotStarted(Exception):
    """run in a terminal (S37) that did not start: the judgement said no, or the word was not typed."""

    def __init__(self, code: int) -> None:
        super().__init__(code)
        self.code = code


def foreground_question(cfg: ReplicatorConfig, plan: StartupPlan, gate: Gate) -> Optional[int]:
    """``dfr run`` in a terminal (S37): the start judgement, then ``Type yes to start replication in
    the foreground``. None to go on; else the exit code: the judgement's (``run --check``'s) when it
    says no, nothing asked; 0 when the word was not typed."""
    from .report import Report, render_text
    from .startup_report import item_check, plan_report

    out = gate.output
    if plan.blocked:
        report = plan_report(plan, config_label="", command="run")
        out.write(render_text(report, title=False, more=False, facts=False, show_next=True, color=gate.color) + "\n")
        return plan.exit_code
    reads = (plan.reads_from or "the stream").split(" (baseline.start:", 1)[0]
    # With the start margin, as start, init and check say it (5m before cutover_at ...).
    reads = "its checkpoints" if reads == "the checkpoints" else with_margin(reads)
    # CRIT-13 (the 2026-12-07 output review): the subject once, as "replication would not start"
    # has it; what reads and writes is the replicator (the run words of 2026-12-24, decision 9).
    report = Report(command="run", config="", checks=[item_check(item) for item in plan.items],
                    verdict=f"replication would start: the replicator reads from {reads} and writes to "
                            f"{cfg.target.host}",
                    verbose_option=False, json_option=False)
    from ..runnable import dfr

    ask = prompt.Ask("yes", prompt.confirm_question("yes", "start replication in the foreground"),
                     (Command("dfr run --yes"),), again=(dfr("run"),))
    try:
        with _interruptible():
            outcome = prompt.through(gate, report, ask)
    except (OSError, ValueError, KeyboardInterrupt):     # the terminal went away, or Ctrl-C at the question
        out.write("\n")
        outcome = "declined"
    if outcome == "go":
        return None
    activity.note("declined at the prompt" if outcome == "declined" else "previewed (no terminal)")
    return int(ExitCode.OK) if outcome == "declined" else int(ExitCode.CONFIG_ERROR)


@contextmanager
def _interruptible() -> Iterator[None]:
    """Ctrl-C ends the question: ``stop_on_signals`` turns SIGINT into a graceful stop, which a read
    of the terminal never sees (it is retried), so the question would ignore it. Main thread only."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, previous)


def check_note(*, as_json: bool, err: Optional[TextIO] = None) -> None:
    """``dfr run --check`` typed by a person (no ``--json``, stderr a terminal): one line naming
    ``dfr check`` (S40). Machine use (``--json``) gets nothing."""
    err = sys.stderr if err is None else err
    if not as_json and prompt._isatty(err):
        from .surface import RUN_CHECK_NOTICE

        err.write(RUN_CHECK_NOTICE + "\n")


def reset_crash_limit(cfg: ReplicatorConfig, services: Services, *, gate: Gate, out: Optional[TextIO] = None) -> int:
    """``dfr run --reset-crash-limit``: clear the crash-loop stop only, after showing it and asking
    (S5, S30: ``dfr start`` clears it itself now), in the skeleton's words (the 2026-12-18
    redesign; no spec screen, so the conventions'):

    - no sentinel: ``nothing to do: no restart stop is set`` (0);
    - a terminal: ``would clear the restart stop:``, its row, and ``Type yes to clear the restart
      stop (Enter cancels)``; declined, the cancel line alone (0);
    - cleared: ``done: the restart stop is cleared``, then ``next:`` the start (clearing does not
      start run, 8-11); the sentinel's path goes to the record;
    - without a terminal and without ``--yes``: the no-terminal state, the same row, and ``dfr
      start`` (which clears the stop and starts replication, after asking) rather than the old form
      with its flag; exit 2.

    The stop's own line (its fatal exits, the last one's error) is the record's and --verbose's."""
    from .output import next_block, preview_header, prose_lines, state_line
    from .report import Fact, Report, print_report

    out = gate.output if out is None else out
    sentinel = services.sentinel(cfg)
    detail = sentinel.detail()
    if detail is None and not _exists(sentinel.sentinel_path):
        _nothing_to_do(out, sentinel.sentinel_path, color=gate.color)
        return int(ExitCode.OK)
    detail = detail or "repeated fatal errors"
    rows = prose_lines(f"remove {sentinel.sentinel_path}: systemd may start the replicator again; dfr start "
                       "starts it", indent=2, hang=4, width=76)
    report = Report(command="run --reset-crash-limit", config="", checks=[],
                    verdict=f"run --reset-crash-limit: restarts are stopped ({detail})",
                    state=preview_header("clear the restart stop"), sections=[("", rows)],
                    facts=[Fact("stopped by", detail)], verbose_option=False, json_option=False)
    if gate.mode == "preview":
        # Its next is a person's command already (it asks); a pipe on a terminal's output is said.
        piped = prompt.piped(gate.input, out)
        why = f": {prompt.PIPED}" if piped else ""
        # The 2026-12-18 redesign: line 1 says why nothing changed; the rows follow it.
        preview = replaced(report, verdict=f"{prompt.DRY_RUN}{why}; {report.verdict}",
                           state=prompt.PIPED_STATE if piped else prompt.NO_TERMINAL,
                           next_note="a start clears the stop itself, then starts replication", next=start_commands())
        print_report(preview, out, color=gate.color)        # the screen; the record, its full rendering
        activity.note("previewed (no terminal)")
        return int(ExitCode.CONFIG_ERROR)
    # No command to run again after a cancel: dfr run --reset-crash-limit is an old name now (S30,
    # surface.ALIASES: dfr start clears the stop itself), and a printed command is never one (§3.9).
    ask = prompt.Ask("yes", prompt.confirm_question("yes", "clear the restart stop"), ())
    try:
        outcome = prompt.through(gate, report, ask)
    except (OSError, ValueError):
        out.write("\n")
        outcome = "declined"
    if outcome != "go":
        activity.note("declined at the prompt")
        return int(ExitCode.OK)
    if not sentinel.clear():
        _nothing_to_do(out, sentinel.sentinel_path, color=gate.color)
        return int(ExitCode.OK)
    # Clearing does not start run (8-11): systemd does, once the service is started.
    line = state_line("done", "the restart stop is cleared", color=gate.color)
    activity.keep(f"removed {sentinel.sentinel_path}")
    out.write("\n".join([line, "", *next_block("start replication again", start_commands(), color=gate.color)])
              + "\n")
    return int(ExitCode.OK)


def _nothing_to_do(out: TextIO, path: Any, *, color: bool) -> None:
    """No restart stop to clear: line 1 alone; the sentinel's path is the record's."""
    from .output import state_line

    out.write(state_line("nothing to do", "no restart stop is set", color=color) + "\n")
    activity.keep(f"no sentinel: {path}")


def _exists(path: Any) -> bool:
    try:
        return bool(path.exists())
    except OSError:                 # another user's directory: the clear says so
        return True


# The action of an error that is not one the replicator explains (an internal bug); a lowercase
# fragment without a final period (STYLE rule 2; the 2026-12-07 output review, finding X4). Its
# crash file is the event's trace field (STYLE rule 32).
UNEXPECTED_ACTION = ("a bug in dfr: attach the trace file the log names (trace) and what dfr --version --verbose "
                     "prints to a GitHub issue")


def _command_lines(note: Optional[str], commands: Sequence[Command]) -> list[str]:
    """``next: <note>:`` and each command on lines of its own at indent 4, wrapped with `` \\`` past
    76 columns (D1, R5), without copy markers: a notice is read in a mail client and pasted from
    there. A command that asks is the last of its block, the rest under ``then:`` (``output.steps``:
    pasted together, the question would read the next line)."""
    from .output import command_lines, unglued

    # Unwrapped (width None) lines keep the GLUE of a next: label's inner colons: a notice is mail,
    # so no control character may reach it.
    return [unglued(line) for line in command_lines(note, commands, here="host", label="next:", label_indent=0,
                                                    width=None, then_label="then:", markers=False)]


def _remedy(exc: BaseException) -> list[str]:
    """What to do, as a notice's lines: ``next: <note>:`` and each command on a line of its own
    (D1), or ``action: <note>`` when there is no command."""
    action = getattr(exc, "action", None)
    commands: tuple[Command, ...] = tuple(getattr(exc, "commands", ()) or ())
    if not commands:
        return [f"action: {action}"] if action else []
    return _command_lines(action, commands)


def _explained(exc: BaseException) -> tuple[str, Optional[str], Optional[str]]:
    """What happened, why and what to do, as the operator reads them (21-13)."""
    what = getattr(exc, "what", None) or str(exc) or type(exc).__name__
    if isinstance(exc, ReplicatorError):
        return what, exc.why, exc.action
    return what, None, UNEXPECTED_ACTION


class ProgressStalled(ReplicatorError):
    """The watchdog's exit (8-15): a thread made no progress for ``concurrency.watchdog_seconds``."""


# What systemd does not restart (RestartPreventExitStatus of deploy/*.service), besides the
# sentinel's 3: a configuration error and a frozen target.
NOT_RESTARTED = (ExitCode.CONFIG_ERROR, ExitCode.FROZEN)


def _stopped(cfg: ReplicatorConfig, services: Services, sentinel: Sentinel, log: logging.Logger,
             exc: BaseException, replication: Optional[Replication], owner: Optional[str]) -> None:
    """Tell how run ended, once: the log event, the sentinel count and the notice. Called before
    the cleanup, which sends ``STOPPING=1``. Nothing here may hide the error that ends run."""
    if replication is not None:
        # The workers end their batch while the exit is told (the cleanup joins them): a lost
        # lease or a freeze must not leave them applying for the seconds a notice can take.
        replication.stop_event.set()
    if isinstance(exc, KeyboardInterrupt):
        return                               # an operator interrupt: not a crash
    what = getattr(exc, "what", None) or str(exc) or type(exc).__name__
    if isinstance(exc, lease.FrozenError):
        event(log, logging.WARNING, "replication frozen by rollback; stopping with exit code 4", why=exc.why)
    elif _counts_as_crash(exc):
        _fatal_exit(cfg, services, sentinel, log, exc)
        return
    else:
        # The target, Kinesis or AWS credentials are out of reach, another instance holds the
        # lease, or the configuration needs fixing: no restart loop to stop (8-1, 8-11, D44).
        code = int(getattr(exc, "exit_code", ExitCode.RUNTIME_ERROR))
        restarted = code not in NOT_RESTARTED
        event(log, logging.WARNING if restarted else logging.ERROR, "the replicator stopped; not counted as a crash",
              kind=type(exc).__name__, error=what, exit_code=code)
        if not restarted:
            # An upgrade without init (or a secret in the wrong format) leaves the fallback down
            # until someone starts it: before, nothing but dfr status said so.
            why = getattr(exc, "why", None)
            _notify(cfg, services, log, "replication stopped (not restarted)", "\n".join(part for part in [
                f"the replicator stopped with exit code {code}, which systemd does not restart; not counted as a "
                "crash.",
                f"error: {what}", f"why: {why}" if why else "", *_remedy(exc)] if part))
            return
    if replication is not None:
        # A notice while it was running; a start that fails again after a restart sends none.
        # Not through replication's queue: a notice still pending there is sent again by its
        # flush in the cleanup, which runs after STOPPING=1 and is not bounded.
        _notify(cfg, services, log, "replication stopped", "\n".join(part for part in [
            f"the replicator on {owner} stopped: {what}", getattr(exc, "why", None) or "", *_remedy(exc)] if part))


def _fatal_exit(cfg: ReplicatorConfig, services: Services, sentinel: Sentinel, log: logging.Logger,
                exc: BaseException) -> None:
    """Count a fatal exit, log it and notify. The sentinel line has the cause as well as the
    error: ``what`` alone ("the target rejected a batch: mysql:1142") left out which privilege
    was missing. Nothing here may hide the error that ends run."""
    what, why, action = _explained(exc)
    # A bug: its crash file, always (main names the same one when the error reaches it).
    trace = crash.write(exc, words="run").line if not isinstance(exc, ReplicatorError) else None
    because = why.strip().splitlines()[0] if why and why.strip() else ""
    line = " ".join(f"{type(exc).__name__}: {what}{f' — {because}' if because else ''}".split())
    try:
        created = sentinel.record_fatal(line)
        count: Optional[int] = sentinel.consecutive_fatal
    except OSError as error:
        event(log, logging.ERROR, "fatal exit not counted: the sentinel directory cannot be written",
              path=str(sentinel.directory), error=str(error))
        created, count = False, None
    fields: dict[str, Any] = {"kind": type(exc).__name__, "error": what, "why": why, "action": action,
                              "commands": joined(getattr(exc, "commands", ()) or ()) or None,
                              "consecutive_fatal": count, "limit": sentinel.limit,
                              **({"trace": trace} if trace else {})}
    if log.isEnabledFor(logging.DEBUG):
        fields["traceback"] = "".join(traceback.format_exception(exc))
    event(log, logging.ERROR, "the replicator stopped after a fatal error", **fields)
    if created:
        event(log, logging.ERROR, "restart suppressed: sentinel written", path=str(sentinel.sentinel_path),
              consecutive_fatal=count)
        recover = (logs_command(since=last_fatal_at(sentinel.detail() or "")), *start_commands())
        _notify(cfg, services, log, "restarts suppressed", "\n".join([
            f"the replicator stopped after {count} fatal exits in a row, and systemd does not restart it while "
            f"the sentinel {sentinel.sentinel_path} is there.",
            f"Sentinel: {sentinel.detail() or line}", *([f"trace: {trace}"] if trace else []),
            *_command_lines("the log has the error; fix it, then let systemd start the replicator again", recover)]))
        return
    # A bug's note is UNEXPECTED_ACTION: it has no remedy of its own.
    remedy = _remedy(exc) or ([f"action: {action}"] if trace and action else [])
    details = [f"error: {what}", f"why: {why}" if why else "", f"trace: {trace}" if trace else "", *remedy]
    code = int(getattr(exc, "exit_code", ExitCode.RUNTIME_ERROR))
    if code != ExitCode.RUNTIME_ERROR:
        # A counted error with an exit code systemd does not restart: no count to give.
        _notify(cfg, services, log, "replication stopped", "\n".join(part for part in [
            f"the replicator stopped after a fatal error (exit code {code}: systemd does not restart it).", *details]
            if part))
        return
    of = f"fatal exit {count} of {sentinel.limit}" if count is not None else "fatal exit"
    _notify(cfg, services, log, f"replication stopped ({of})", "\n".join(part for part in [
        f"the replicator stopped after a fatal error ({of}; systemd restarts it, and after {sentinel.limit} in a "
        "row it stops restarting).", *details] if part))


def _stall_exit(cfg: ReplicatorConfig, services: Services, sentinel: Sentinel, log: logging.Logger,
                stall: Stall) -> None:
    """The watchdog's exit, from its thread: counted, logged and notified like any fatal exit,
    then ``os._exit`` (a stuck thread cannot be joined). The notice waits ``EXIT_NOTICE_SECONDS``
    at most, so a black-holed network cannot hold the exit."""
    _fatal_exit(cfg, services, sentinel, log, ProgressStalled(
        f"progress stalled in {stall.thread} ({stall.operation}) for {stall.seconds:.0f}s",
        why=f"no progress and no known wait for longer than concurrency.watchdog_seconds "
            f"({cfg.concurrency.watchdog_seconds}s); a stuck thread cannot be joined, so the replicator exits at "
            "once",
        # Not "systemd restarts the replicator": this exit can be the one that writes the sentinel.
        action="the log before this shows what the stalled operation waited on (the target, Kinesis or DSQL)"))
    sd_notify("STOPPING=1")
    services.hard_exit(int(ExitCode.RUNTIME_ERROR))


# How long run waits for an SNS notice as it exits. systemd's TimeoutStopSec (45 s) runs from
# STOPPING=1, and the boto client retries for up to about 45 s against an SNS out of reach.
EXIT_NOTICE_SECONDS = 5.0


def _notify(cfg: ReplicatorConfig, services: Services, log: logging.Logger, subject: str, message: str) -> None:
    """Best effort, as run exits: a start check that fails has no notification queue yet, and
    SNS out of reach must neither replace the error that ends run nor delay the exit."""

    def publish() -> None:
        notifier = services.notifier(cfg)
        if notifier is not None:
            notifier.publish(*page(cfg, services.identity.owner_id, subject, message))

    _bounded(log, subject, publish)


def _bounded(log: logging.Logger, subject: str, publish: Callable[[], None]) -> None:
    """``publish`` in a thread run waits ``EXIT_NOTICE_SECONDS`` for. A daemon: one still waiting
    on SNS ends with the process."""
    failed: list[BaseException] = []

    def send() -> None:
        try:
            publish()
        except Exception as exc:  # noqa: BLE001 - a notification never changes how run ends
            failed.append(exc)

    sender = threading.Thread(target=send, name="dfr-exit-notice", daemon=True)
    sender.start()
    sender.join(EXIT_NOTICE_SECONDS)
    if sender.is_alive():
        event(log, logging.WARNING, "SNS notification not sent in time; the replicator exits without waiting",
              subject=subject, waited_seconds=EXIT_NOTICE_SECONDS)
    elif failed:
        event(log, logging.WARNING, "SNS notification failed", subject=subject, error=str(failed[0])[:500])


def _run(cfg: ReplicatorConfig, services: Services, *, stop: threading.Event, log: logging.Logger,
         heartbeat_interval: Optional[float], sentinel: Sentinel, gate: Gate = GO) -> int:
    ttl = cfg.lease.ttl_seconds
    interval = heartbeat_interval if heartbeat_interval is not None else ttl / 3
    main = _MainConnection(None)    # the cleanup uses main.db: a failed heartbeat replaces the connection
    owner: Optional[str] = None
    replication: Optional[Replication] = None
    try:
        try:
            db = main.db = services.open_target(cfg)
        except TargetUnavailable as err:
            # An outage: retried by systemd, never fatal (D44). run's journal says so; connect.py's
            # note says only what to check, for init and the admin commands too (E6).
            err.action = with_restarts(err.action)
            raise
        except ReplicatorError as err:
            # Never refused before the open (S15: run is not stopped by a file test). A refused open
            # before the clone is no clone yet (exit 2, not restarted, no crash), not a secret error
            # counted as a crash until the crash-loop limit.
            missing = host_state.taken_down(cfg, err, aws=getattr(services, "aws", None),
                                            state_dir=getattr(services, "state_dir", None)
                                            ) or host_state.explained(err, cfg)
            if missing is None:
                raise
            raise missing from err
        if gate.mode == "go":
            plan = _startup_checks(cfg, services, db)
        else:
            # A terminal (S37): the judgement, then the question, before the lease.
            plan = startup_plan(cfg, services, db, check_sentinel=False)
            refused = foreground_question(cfg, plan, gate)
            if refused is None and stop.is_set():      # a stop asked for while the question waited
                refused = int(ExitCode.OK)
            if refused is not None:
                raise _NotStarted(refused)
        cfg = plan.cfg
        me = services.identity
        decision = lease.acquire(db, me, ttl, is_alive=services.pid_alive)
        owner = me.owner_id
        event(log, logging.INFO, "replicator started", **_summary(cfg, owner, decision))

        def stalled(stall: Stall) -> None:
            _stall_exit(cfg, services, sentinel, log, stall)

        replication = Replication(cfg, kinesis=services.kinesis(cfg), open_target=lambda: services.open_target(cfg),
                                  owner_id=owner, log=log, kill_point=services.kill_point,
                                  idle_sleep=services.idle_sleep, aws=services.aws,
                                  open_dsql=lambda: services.open_dsql(cfg), metrics_sink=services.metrics(cfg),
                                  notifier=services.notifier(cfg), on_stall=stalled,
                                  job_intervals=services.job_intervals,
                                  verify_connectors=services.verify_connectors(cfg))
        replication.start(db, catalogs=plan.catalogs)
        del db      # only main.db from here: a failed heartbeat closes this connection and opens another
        sd_notify("READY=1")
        replication.watch.add(watchdog.Activity("main")).register()
        started = time.monotonic()
        healthy = [False]

        def tick() -> None:
            replication.tick()
            if not healthy[0] and time.monotonic() - started >= HEALTHY_AFTER_SECONDS:
                sentinel.record_healthy()    # a long healthy run ends a crash streak
                healthy[0] = True

        _keep_lease(cfg, services, main, owner, stop=stop, interval=interval, log=log, tick=tick)
        event(log, logging.INFO, "replicator stopping", reason="stop requested")
        return ExitCode.OK
    except BaseException as exc:
        if isinstance(exc, _NotStarted):
            raise
        try:
            _stopped(cfg, services, sentinel, log, exc, replication, owner)
        except Exception as error:  # noqa: BLE001 - the error that ends run is the one to report
            event(log, logging.ERROR, "how the replicator stopped could not be recorded", error=str(error)[:500])
        raise
    finally:
        sd_notify("STOPPING=1")
        if replication is not None:
            replication.stop()   # workers end before the lease is released
        if owner is not None:
            _release(cfg, services, main, owner, log)
        elif main.db is not None:
            main.db.close()


def _counts_as_crash(exc: BaseException) -> bool:
    """An exit counts toward the crash-loop sentinel (8-11) unless the target or Kinesis was out of reach."""
    if isinstance(exc, (KinesisThrottled, KinesisUnavailable)):
        return False
    return getattr(exc, "counts_as_crash", True) and not is_connection_loss(exc)


def _startup_checks(cfg: ReplicatorConfig, services: Services, db: TargetDb) -> StartupPlan:
    """The start judgement (``startup_plan``, the one ``dfr run --check`` shows), raising its first
    fail as run raises it. Its order is run's: a frozen target stops run even if everything else is
    wrong (18-11).

    A missing or other-version ``_dfr_meta``, a missing or other stream identity, the catalogs, the
    dead letters over the threshold, a checkpoint past the retention and AccessDenied or a missing
    Kinesis stream are configuration errors, exit 2: restarting cannot fix them (init or the operator
    does), and counted as crashes they wrote the sentinel about a minute after an upgrade without
    init. So are the stops of a running replication (CheckpointOutOfRetention, TriggerGuardError, a
    drained FAILED CDC stream). Kinesis out of reach is an outage: not counted, and restarted."""
    plan = startup_plan(cfg, services, db, check_sentinel=False)
    error = plan.error()
    if error is None:
        return plan
    unreachable = plan.item("kinesis_unreachable")
    if unreachable is not None and unreachable.error is error and isinstance(error, ReplicatorError):
        # An outage: the operator reading the journal can wait it out.
        error.action = with_restarts(error.action)
    raise error


@dataclass
class _MainConnection:
    """The main thread's target connection, shared by the heartbeat loop and ``_run``'s cleanup.

    A failed heartbeat closes the connection and the next heartbeat opens another. Kept here
    rather than returned so that the cleanup sees the connection open now even when the loop
    ends with an exception. ``db`` is ``None`` while none is open. ``expired``: heartbeats
    failed for longer than the TTL, so the lease has already expired."""

    db: Optional[TargetDb]
    expired: bool = False


def _keep_lease(
    cfg: ReplicatorConfig,
    services: Services,
    main: _MainConnection,
    owner: str,
    *,
    stop: threading.Event,
    interval: float,
    log: logging.Logger,
    tick: Callable[[], None] = lambda: None,
) -> None:
    """Renew the lease until stopped. Gives up once heartbeats have failed for a whole TTL (3-13).

    ``tick`` runs every interval and raises a worker failure, which ends run. ``main.db`` is
    kept current as heartbeats close and reopen the connection, and ``main.expired`` is set
    before giving up, so whatever ends the loop the cleanup knows what is open and whether
    there is still a lease to release."""
    ttl = cfg.lease.ttl_seconds
    last_success = time.monotonic()
    while not stop.wait(interval):
        tick()
        try:
            with watchdog.working("lease heartbeat"):    # may wait behind a stuck batch's lease lock
                if main.db is None:
                    main.db = services.open_target(cfg)
                lease.heartbeat(main.db, owner)
        except (lease.LeaseLostError, lease.FrozenError):
            raise
        except (ReplicatorError, *_TRANSIENT) as exc:
            failing_for = time.monotonic() - last_success
            event(log, logging.WARNING, "lease heartbeat failed", error=str(exc), failing_for_seconds=round(failing_for, 1))
            if main.db is not None:
                main.db.close()
                main.db = None
            if failing_for > ttl:
                lost = lease.LeaseLostError(
                    "lease heartbeats failed for longer than the lease TTL",
                    why=f"no successful heartbeat for {failing_for:.0f}s (ttl {ttl}s); "
                    "another replicator may have taken over",
                    action="check that this host reaches the target: systemd restarts the replicator, which checks "
                           "the lease again",
                )
                lost.counts_as_crash = not is_connection_loss(exc)   # an outage is not a crash (D44)
                main.expired = True
                raise lost from None
            continue
        last_success = time.monotonic()


def _release(cfg: ReplicatorConfig, services: Services, main: _MainConnection, owner: str,
             log: logging.Logger) -> None:
    """Best effort: a lease that cannot be released simply expires after its TTL.

    Uses the connection open now, or opens one when the last heartbeat closed it, as a stop
    does. Not after heartbeats failed for longer than the TTL: the lease has expired already
    and the target most likely still cannot be reached, so connecting would only delay the
    exit. Closes the connection it used. Only this owner's lease is cleared."""
    db, main.db = main.db, None
    try:
        if main.expired:      # the heartbeat that gave up closed the connection
            event(log, logging.WARNING, "lease not released; it expires after its TTL",
                  error="no heartbeat succeeded for longer than the lease TTL, so the lease has expired already",
                  ttl_seconds=cfg.lease.ttl_seconds)
            return
        if db is None:
            db = services.open_target(cfg)
        db.rollback()
        if lease.release(db, owner):
            event(log, logging.INFO, "lease released", owner=owner)
    except (ReplicatorError, *_TRANSIENT) as exc:
        event(log, logging.WARNING, "lease not released; it expires after its TTL",
              error=str(exc), ttl_seconds=cfg.lease.ttl_seconds)
    finally:
        if db is not None:
            db.close()


def _summary(cfg: ReplicatorConfig, owner: str, decision: lease.Decision) -> dict[str, Any]:
    return {
        "version": __version__,
        "owner": owner,
        "lease": decision.value,
        "dsql_cluster": cfg.source.cluster_id,
        "cdc_stream": cfg.source.cdc_stream_id,
        "kinesis_stream": cfg.source.kinesis_stream_arn,
        "target": f"{cfg.target.engine} {cfg.target.host}:{cfg.target.effective_port}",
        "target_database": cfg.target.database if cfg.target.engine == "aurora-postgresql" else None,
        "baseline": cfg.baseline.mode,
        "workers": cfg.concurrency.workers,
        "batch_rows": cfg.concurrency.batch_rows,
        "lease_ttl_seconds": cfg.lease.ttl_seconds,
    }
