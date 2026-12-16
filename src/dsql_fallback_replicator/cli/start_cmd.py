# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr start``: prepare when needed, check, sample the conversion before the first start, then
start replication, or restart a running run whose configuration changed (design §5, S8, S10).

It runs as root through the wrapper; the database work runs in children as the service user
(``service_cmd.child_argv``, §5.6):

1. Local reads: the service's configuration (S32: no other file), the unit, the crash-loop stop
   (the sentinel), and through ``host_state`` the teardown record and the drop marker that still
   stand (S12).
2. The judgement: ``run --check --json``; when it says not started, not prepared, or a
   configuration init has not checked, also ``check --json --for-start --again start``, whose
   items replace the first child's and whose ``would_change`` and ``digest`` the preview shows.
   A freeze refuses (exit 4), a teardown or a drop of this target refuses (exit 2, S11), a target
   out of reach refuses before the first start (exit 3) and starts anyway after it.
3. An active unit: nothing changed since it started (no configuration file and no env file newer
   than the unit's start) is ``already running`` and starts no child; a change is the restart path.
4. Before the first start of a prepared target, a 30-second sample of the conversion (S13).
5. One preview and one question (``yes``); ``force`` instead when the sample found records that do
   not convert; without a terminal the preview only (exit 2), unless ``--yes``.
6. init joins as a child with the digest shown (``--expect``, S33); then the check again and,
   before the first start, the sample.
7. The sentinel is cleared (S30), then ``systemctl enable --now`` (or ``restart``).

Progress lines go to stderr in a terminal: the step log (``preparing the target (init)…``, then
``  ✓ init passed``) and, on a real terminal, one live line under the running step, ``  ◌
preparing the target (init), 4m 10s``, taken away when the child ends; a ✓ that took 10 seconds
or more says how long (F8; STYLE rule 7). Without a terminal nothing new is printed. The command
keeps to one activity line, with what it noted.

A refusal says what the command did first (the 2026-12-07 output review, findings F10 and X18):
``not started: 1 item blocks it (nothing changed)``, the items, then ``next: fix the item above,
then start again``; once init passed, every refusal ends ``; init's changes are made`` (``not
started: 1 item blocks it; init's changes are made``, re-test P-23), and a freeze it finds is the
frozen refusal (exit 4, no "start again"); before the clone ``not started yet: no clone yet
(nothing changed)`` with the item's own step (X1, F1). Exit 3 reads ``not started: cannot tell
whether run would start: <why>`` (X3, STYLE rule 5), a child that did not finish too (``the check
did not finish within 2m``), and an init that did not finish names neither its words nor its
digest (F11). The questions say how to decline (F18).
"""

from __future__ import annotations

import dataclasses
import os
import re
import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, TextIO

from .. import activity, host_state, systemd
from ..exit_codes import ExitCode
from ..meta.schema import MIGRATE_PREFIX
from ..runnable import ENV_FILE, Command, dfr, logs_command, return_to_dsql_steps, run_command, stop_command
from ..source.retention import with_margin
from ..startup import APPLICATION_WRITES
from ..systemd import UnitState
from ..target.dialect import META_SCHEMA
from . import live, prompt, service_cmd
from .output import GLUE, Check, color_enabled, count, format_duration, marked, prose_lines
from .prompt import Gate
from .report import Report, render_text, told_why
from .service_cmd import CheckResult, enabled, running_text, say

COMMAND = "start"
WIDTH = 76
RUN_CHECK = ("run", "--check", "--json")
SAMPLE = ("run", "--dry-run", "--duration", "30s", "--max-records", "20000", "--json")
# The children's timeouts (§5.6).
RUN_CHECK_SECONDS = service_cmd.CHECK_SECONDS
CHECK_SECONDS = 300.0
INIT_SECONDS = 1800.0                 # the row counts of a first init
SAMPLE_SECONDS = 120.0
# The items init clears: the target not prepared (§2.9), a configuration init has not checked, the
# migration the start's question confirms (S10).
INIT_CLEARS = frozenset({"not_prepared", "state_store", "init_not_passed", "stream_identity", "config_not_checked",
                         "config_unrecorded", "catalog_empty", "migration_not_confirmed"})
_MIGRATION = "migration_not_confirmed"
# What a refusal after init passed says instead of "nothing changed" (re-test P-23).
INIT_MADE = "init's changes are made"
CONVERSION_NOTE = ("fix the mapping or the policy (policy.lossy, policy.fractional_seconds, policy.zero_date), then "
                   "start again; --verbose shows each record's error")
NAMES_SHOWN = 5


def _now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class StartOptions:
    """dfr start's options: ``--force`` (a failed conversion sample), ``--confirm-migration-complete``
    and init's accept flags, passed on to its check and init children (S41)."""

    force: bool = False
    confirm_migration: bool = False
    accept_row_count_mismatch: bool = False
    exclude_unsupported_tables: bool = False
    accept_inactive_slots: bool = False
    accept_rds_superuser: bool = False
    # target.existing (NC-36, NC-37): --accept-target-rows, passed to both children, and
    # --confirm-target <id>, passed to the init child with the migration's confirmation.
    accept_target_rows: bool = False
    confirm_target: Optional[str] = None

    def accept_flags(self) -> tuple[str, ...]:
        """The accept flags as the children take them."""
        return tuple(flag for flag, given in (
            ("--accept-row-count-mismatch", self.accept_row_count_mismatch),
            ("--exclude-unsupported-tables", self.exclude_unsupported_tables),
            ("--accept-inactive-slots", self.accept_inactive_slots),
            ("--accept-rds-superuser", self.accept_rds_superuser),
            ("--accept-target-rows", self.accept_target_rows)) if given)

    def start_words(self, *, force: bool = False, confirm: bool = False, target: Optional[str] = None) -> list[str]:
        """``dfr start``'s own words for a command printed again: its flags, and those asked for.
        ``target``: --confirm-target with it (target.existing), when the migration is confirmed."""
        words = ["start"]
        if self.confirm_migration or confirm:
            words.append("--confirm-migration-complete")
            named = self.confirm_target or target
            if named:
                words += ["--confirm-target", named]
        words += self.accept_flags()
        if self.force or force:
            words.append("--force")
        return words


# --------------------------------------------------------------------------- what the screens show


def _n(count: int, one: str, many: str) -> str:
    return f"{count:,} {one if count == 1 else many}"


def _where(where: Any, host: Optional[str]) -> str:
    """The heading of one place's changes, as ``dfr check`` writes it: ``in DSQL``, ``on <place>``
    (``TargetConfig.place``: ``on the clone app-fallback of app``)."""
    text = str(where or "").strip()
    if text.casefold() in ("dsql", "aurora dsql"):
        return "in DSQL"
    if text.casefold() in ("target", ""):
        return f"on {host}" if host else "on the target"
    if text.startswith(("in ", "on ")):
        return text
    return f"on {text}"


def change_lines(changes: Sequence[Mapping[str, Any]], *, host: Optional[str], verbose: bool) -> list[str]:
    """``would_change`` as the screens show it (§5.2): grouped by where, in its order, each change
    at indent 4 and its names at indent 6 (more than 5: the first 5 and how many more, unless
    ``verbose``); the verbose rows only with ``verbose``. ``host``: the target's place, for a
    child that wrote ``target``."""
    groups: dict[str, list[Mapping[str, Any]]] = {}       # each place once, in the list's order
    for change in changes:
        if change.get("verbose") and not verbose:
            continue
        groups.setdefault(_where(change.get("where"), host), []).append(change)
    lines: list[str] = []
    for where, items in groups.items():
        lines += prose_lines(where, indent=2, hang=4, width=WIDTH)
        for change in items:
            names = [str(name) for name in change.get("names") or ()]
            lines += prose_lines(str(change.get("what", "")) + (":" if names else ""), indent=4, hang=4, width=WIDTH)
            if names:
                shown = names if verbose or len(names) <= NAMES_SHOWN else names[:NAMES_SHOWN]
                more = "" if len(shown) == len(names) else \
                    f" and {len(names) - len(shown)} more (--verbose lists them)"
                lines += prose_lines(", ".join(shown) + more, indent=6, hang=6, width=WIDTH)
    return lines


def _prose(text: str, indent: int = 0) -> list[str]:
    return prose_lines(text, indent=indent, hang=indent, width=WIDTH)


def _reads_from(fact: Optional[str], cfg: Any, *, started: bool) -> str:
    """Where run reads from, as the children's ``reads from`` fact says it (``_Judgement.fact``),
    with the start margin a shard with no checkpoint starts by (``5m before cutover_at 2026-12-03
    04:59 UTC``; retention.with_margin). Without the fact: its checkpoints once started, else the
    configuration's cut over time, else the stream."""
    if fact:
        fact = fact.split(" (baseline.start:", 1)[0]
        return "its checkpoints" if fact == "the checkpoints" else with_margin(fact)
    if started:
        return "its checkpoints"
    moment = getattr(getattr(cfg, "baseline", None), "cutover_at", None)
    if isinstance(moment, datetime):
        return with_margin(f"cutover_at {_utc(moment)}")
    return "the stream"


def _deadline(report: Optional[Report], now: datetime) -> Optional[str]:
    """``start it before 2026-12-10 04:58 UTC (in 6d 23h)``."""
    from ..startup import deadline_note

    text = (report.data.get("start_before") if report else None) or None
    if not text:
        return None
    try:
        moment = datetime.fromisoformat(str(text))
    except ValueError:
        return None
    return deadline_note(moment, now).replace("start replication before", "start it before", 1)


# The plan's frozen item (startup.py, F13): ``frozen at <when> by <who>[: <reason>]; the application
# writes to the target now``.
# Anchored at the end, so a reason may hold ``;`` or ``:`` (``INC-1234; DSQL down in us-east-1``).
_FROZEN = re.compile(r"^frozen at (?P<at>.+?) by (?P<by>[^:;]+?)(?:: (?P<reason>.*))?; "
                     + re.escape(APPLICATION_WRITES) + r"$")
FROZEN_VERDICT = "not started: replication is frozen by rollback"


def _frozen_verdict(item: Optional[Check]) -> str:
    """``not started: replication is frozen by rollback (2026-12-04 10:03 UTC, jdoe: INC-1234)``."""
    found = _FROZEN.search(item.detail.splitlines()[0]) if item is not None and item.detail else None
    if not found:
        return FROZEN_VERDICT
    reason = f": {found['reason']}" if found["reason"] else ""
    return f"{FROZEN_VERDICT} ({found['at']}, {found['by']}{reason})"


def _utc(moment: datetime) -> str:
    return f"{moment.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC"


def _zulu(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


_SENTINEL = re.compile(r"^(?P<count>\d+) consecutive fatal exits, the last at (?P<at>[^:]+:\d\d:\d\d UTC): "
                       r"(?P<error>.*)$")


def sentinel_check(detail: Optional[str]) -> tuple[str, Check]:
    """The restart stop (j): the title line and its ``!`` item with the log command."""
    from ..sentinel import last_fatal_at

    found = _SENTINEL.match(detail or "")
    if found:
        error = found["error"].split(": ", 1)[-1] if ": " in found["error"] else found["error"]
        # The sentinel keeps the seconds (journalctl --since takes them); a person reads minutes.
        try:
            at = f"{datetime.strptime(found['at'], '%Y-%m-%d %H:%M:%S UTC'):%Y-%m-%d %H:%M} UTC"
        except ValueError:
            at = found["at"]
        title = f"restarts were stopped after {found['count']} fatal errors (the last at {at}: {error})"
    else:
        title = "restarts were stopped after repeated fatal errors" + (f" ({detail})" if detail else "")
    since = last_fatal_at(detail or "")
    check = Check("warn", "restarts", "starting clears the stop: fix the cause first",
                  "what run logged since then" if since else "what run logged",
                  (logs_command(since=since, errors=True),), None)
    return title, check


# --------------------------------------------------------------------------- the flow


class _Refused(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(code)
        self.code = code


@dataclass
class _Judgement:
    """What the children said before the question."""

    run: CheckResult
    full: Optional[CheckResult] = None          # check --for-start, when it ran
    init: bool = False                          # init joins
    migration: bool = False                     # the first init needs the migration confirmed
    sample: Optional[CheckResult] = None        # the sample before the question
    unchecked: Optional[str] = None             # could not check, starting anyway (after the first start)
    init_unchecked: bool = False                # init could not check the change (DSQL), run starts anyway

    @property
    def data(self) -> dict[str, Any]:
        return {**self.run.data, **(self.full.data if self.full else {})}

    @property
    def would_change(self) -> list[Mapping[str, Any]]:
        changes = self.full.data.get("would_change") if self.full else None
        return [change for change in changes or () if isinstance(change, Mapping)]

    @property
    def digest(self) -> Optional[str]:
        digest = self.full.data.get("digest") if self.full else None
        return str(digest) if digest else None

    def fact(self, label: str) -> Optional[str]:
        """A fact of the children, the check child's first (it has init's: ``tables``, and before
        ``_dfr_meta`` exists ``reads from``, startup.first_reads_from), then run --check's."""
        reports = [result.report for result in (self.full, self.run) if result is not None]
        return next((fact.value for report in reports if report is not None for fact in report.facts
                     if fact.label == label), None)

    @property
    def replicates(self) -> str:
        """`` of 7 tables``: the count of the ``tables`` fact (``7 replicated (6 with warnings) ·
        29 excluded``), one word to a wrap; empty without it (re-test P-19)."""
        found = re.match(r"(\d+) replicated\b", self.fact("tables") or "")
        return f" of {count(int(found[1]), 'table').replace(' ', GLUE)}" if found else ""

    @property
    def meta_migrates(self) -> bool:
        """init's changes migrate _dfr_meta (``schema.change_text``): one way, the question says so."""
        return any(str(change.get("what") or "").startswith(MIGRATE_PREFIX) for change in self.would_change)


def _fails(result: Optional[CheckResult]) -> list[Check]:
    return [check for check in (result.report.checks if result and result.report else []) if check.state == "fail"]


# The "not yet" items of run --check before the clone (host_state.before_clone): the clone, or the
# AWS preparation before it (the 2026-12-07 output review, findings NS1 and F6).
NOT_YET_CODES = ("no_clone", "no_access", "aws_missing", "cdc_not_active")
# A teardown's record stands, both its parts are done and the host was configured again since (V5
# of the 2026-12-08 changes): dfr gives the new fallback's preparation (the review of V1-V7, C2).
CONFIGURED_AGAIN_NOTE = "configured again since: see the next step (the preparation)"


def _has(result: Optional[CheckResult], code: str) -> bool:
    return any(check.code == code for check in (result.report.checks if result and result.report else []))


def _item(result: Optional[CheckResult], code: str) -> Optional[Check]:
    return next((check for check in (result.report.checks if result and result.report else []) if check.code == code),
                None)


class _Start:
    def __init__(self, *, config_path: str, options: StartOptions, gate: Gate, out: TextIO, err: TextIO,
                 verbose: bool, runner: Callable[..., Any], read_unit: Callable[[], Optional[UnitState]],
                 clock: Callable[[], datetime], wait_seconds: float, sleep: Callable[[float], None],
                 environ: Mapping[str, str], before: UnitState, err_color: bool = False) -> None:
        self.path = os.path.abspath(config_path)
        self.options = options
        self.gate = gate
        # The CLI's color decision for stdout (the gate carries it): bold commands, painted labels and
        # marks on the screens. The progress lines and the live line go to err, which has its own
        # (a terminal's stdout with err into a file: none there; the review of 2026-12-08, CL-1).
        self.color = gate.color
        self.err_color = err_color
        # A ! or ✗ shown on this start's screen (its preview's items, a "cannot tell" after init, a
        # sample that failed with --force): started then takes the look hue, not ok's (V2-02).
        self.looked = False
        self.out = out
        self.err = err
        self.verbose = verbose
        self.runner = runner
        self.read_unit = read_unit
        self.clock = clock
        self.wait_seconds = wait_seconds
        self.sleep = sleep
        self.environ = environ
        self.before = before
        self.began = clock()
        self.show_progress = gate.mode == "ask" or prompt._isatty(err)
        # F8: one live line under the running step, on a real terminal only (STYLE rule 7).
        self.live: Optional[live.Live] = (live.Live(err, color=self.err_color)
                                          if self.show_progress and live.terminal(err) else None)
        self.step: Optional[str] = None
        self.took = 0.0
        # init passed in this start: a later refusal says its changes are made (re-test P-23).
        self.init_passed = False
        self.cfg = _load(self.path, environ)
        target = getattr(self.cfg, "target", None)
        # How the screens name the target: the clone and its original, the database, or the host
        # (re-test P-6). Display only: the drop marker and the records read cfg.target.host.
        self.place: Optional[str] = target.place() if target is not None else None
        # target.existing: the database's identifier is the word of the first start (NC-35).
        self.existing: Optional[str] = getattr(getattr(self.cfg, "target", None), "existing", None)
        self.state_dir = _state_dir(environ)
        self.sentinel_detail = _sentinel_detail(self.cfg, self.state_dir)
        self.teardown, self.drop = _records(self.cfg, self.path, self.state_dir)

    # ----------------------------------------------------------------- helpers

    def progress(self, text: str) -> None:
        """A stage (``checking as run would…``) or a step's line. On a real terminal a stage is the
        live line's text, taken away after it as check's and init's are (V2-14); a stand-in
        terminal (the tests') keeps it as a line."""
        if self.show_progress:
            if self.live is not None:
                self.live.clear()
                if text.endswith("…"):
                    self.step = text
                    self.live.show(text)
                    return
            self.err.write(marked(text, color=self.err_color) + "\n")
            self.err.flush()
            self.step = text if text.endswith("…") else self.step

    def quiet(self) -> None:
        """The live line taken away before the screen goes on (on stdout, below it)."""
        if self.live is not None:
            self.live.clear()

    def done(self, text: str) -> None:
        """A step's ✓ line: on a real terminal with how long it took, from 10 seconds on."""
        self.progress(text + (live.took(self.took) if self.live is not None else ""))

    def child(self, words: Sequence[str], timeout: float) -> CheckResult:
        began = time.monotonic()
        if self.live is not None and self.step and self.live.what is None:
            self.live.show(self.step)
        try:
            return service_cmd.run_child(self.path, words, runner=self.runner, timeout=timeout, environ=self.environ)
        finally:
            self.took = time.monotonic() - began
            if self.live is not None:
                self.live.clear()

    def screen(self, report: Report, *, show_next: bool = True) -> None:
        self.quiet()
        self.out.write(render_text(report, verbose=self.verbose, more=False, facts=False, show_next=show_next,
                                   width=WIDTH, color=self.color) + "\n")

    def refuse(self, verdict: str, checks: Sequence[Check], code: int, *, note: Optional[str] = None,
               commands: Sequence[Command] = (), sections: Sequence[tuple[str, list[str]]] = (),
               activity_note: Optional[str] = None) -> int:
        if self.init_passed:
            verdict = f"{verdict}; {INIT_MADE}"
        self.screen(Report(command=COMMAND, config=self.path, checks=list(checks), verdict=verdict, next_note=note,
                           next=tuple(commands), sections=list(sections), exit_code=code))
        activity.note(activity_note or f"refused: exit {code}")
        return code

    def cannot_tell(self, result: CheckResult, code: int, activity_note: str,
                    whether: str = "whether run would start") -> int:
        """Exit 3's refusal (X3): the child's items with their remedies; a child that did not
        finish left none, so the next step is the checks themselves (X18, the 2026-12-07 output
        review: a refusal ends with the way on)."""
        checks = _fails(result)
        note, commands = (None, ()) if checks else ("see what the checks say, then start again", (dfr("check"),))
        return self.refuse(_cannot_tell(result, whether), checks, code, note=note, commands=commands,
                           activity_note=activity_note)

    def again(self, **flags: bool) -> Command:
        return dfr(*self.options.start_words(**flags))

    def confirmed(self, *, confirm: bool = False) -> Command:
        """``dfr start [its flags] --yes``, confirmed (S4): the non-terminal preview's line."""
        words = self.options.start_words(confirm=confirm, target=self.existing if confirm else None)
        return dataclasses.replace(dfr(*words, "--yes"), confirmed=True)

    def target_confirmed(self) -> bool:
        """Without a terminal the first start's changes on target.existing are confirmed by
        --confirm-migration-complete and --confirm-target <id> (NC-36); otherwise by the migration's."""
        if self.existing:
            return self.options.confirm_migration and self.options.confirm_target == self.existing
        return self.options.confirm_migration

    # ----------------------------------------------------------------- the flow

    def run(self) -> int:
        from .init_cmd import confirm_target_refusal

        if self.cfg is not None:
            refused = confirm_target_refusal(self.cfg, self.options.confirm_target)
            if refused is not None:
                raise refused
        try:
            if self.before.active == "active":
                return self.active()
            return self.stopped()
        except _Refused as refused:
            return refused.code
        finally:
            self.quiet()                # an error or Ctrl-C under a stage: its live line goes first

    def active(self) -> int:
        """Step 3: already running, or the restart path."""
        now = self.clock()
        changed = _changed_files(self.path, self.environ.get("DFR_ENV_FILE") or ENV_FILE, self.before.since)
        if not changed:
            return self.nothing_changed(now)
        self.progress("checking as run would…")
        judged = _Judgement(self.child(RUN_CHECK, RUN_CHECK_SECONDS))
        self.judge(judged, restart=True)
        return self.confirm_and_go(judged, restart=True, changed=changed)

    def nothing_changed(self, now: datetime) -> int:
        pid = f"pid {self.before.main_pid}" if self.before.main_pid else "running"
        state = running_text(self.before, now, age=False)
        age = format_duration((now - self.before.since).total_seconds()) if self.before.since else None
        line = f"already running: {state}{f' ({age})' if age else ''}; nothing changed since it started"
        if enabled(self.before):
            say(self.out, line, color=self.color)
            activity.note(f"already running, {pid}")
            return ExitCode.OK
        report = Report(command=COMMAND, config=self.path, checks=[], verdict=line,
                        sections=[("would change:", _prose("enable it at boot: it does not start at boot now", 2))],
                        verbose_option=False)
        question = "Type yes to enable it at boot, or press Enter to leave it as it is"
        refused = service_cmd.ask(self.gate, report, prompt.Ask("yes", question, (dfr("start", "--yes"),)),
                                  verbose=self.verbose)
        if refused is not None:
            return refused
        return service_cmd.act("enable", out=self.out, runner=self.runner, read_unit=self.read_unit,
                               wait_seconds=0.0, sleep=self.sleep, clock=self.clock, began=self.began,
                               color=self.color)

    def stopped(self) -> int:
        self.progress("checking as run would…")
        judged = _Judgement(self.child(RUN_CHECK, RUN_CHECK_SECONDS))
        self.judge(judged, restart=False)
        if self.first_start(judged) and not judged.init:
            judged.sample = self.sample()
        return self.confirm_and_go(judged, restart=False, changed=[])

    # ----------------------------------------------------------------- step 2

    def started(self, judged: _Judgement) -> Optional[bool]:
        value = judged.data.get("started")
        return value if isinstance(value, bool) else None

    def first_start(self, judged: _Judgement) -> bool:
        return self.started(judged) is False

    def judge(self, judged: _Judgement, *, restart: bool) -> None:
        """The refusals of §5.1 step 2 and §5.4, and whether init joins (raises _Refused)."""
        run = judged.run
        if run.code == ExitCode.FROZEN or judged.data.get("frozen") is True or _has(run, "frozen"):
            raise _Refused(self.frozen(run))
        # A teardown before the clone (D38) leaves no _dfr_meta either: its record comes before the
        # check's no clone yet, which would offer to create a clone for a fallback taken down (or,
        # with the Kinesis stream gone, the AWS preparation: NS1).
        if self.teardown is not None and (_has(run, "state_store") or any(_has(run, code) for code in NOT_YET_CODES)):
            raise _Refused(self.taken_down(run))
        if self.drop is not None and not self.prepared_after_drop(run):
            raise _Refused(self.dropped())
        if any(_has(run, code) for code in NOT_YET_CODES):
            raise _Refused(self.not_yet(run))       # before the clone or the AWS preparation (X1, F1)
        if run.code == 3:
            if self.started(judged) is not True and activity.last("run") is None:
                raise _Refused(self.cannot_tell(run, 3, "refused: cannot tell before the first start"))
            judged.unchecked = service_cmd.could_not_check(run)
            return
        needs_full = (self.started(judged) is False or any(check.code in INIT_CLEARS for check in _fails(run))
                      or _has(run, "config_not_checked"))
        if needs_full:
            self.progress("checking what init would change…")
            words = ("check", "--json", "--for-start", "--again", "start", *self.options.accept_flags())
            judged.full = self.child(words, CHECK_SECONDS)
        source = judged.full or run
        if judged.full is not None and judged.full.code == 3:
            if self.started(judged) is True:
                judged.init_unchecked = True
                judged.full = None
                source = run
            else:
                raise _Refused(self.cannot_tell(judged.full, ExitCode.RUNTIME_ERROR, "refused: init cannot tell"))
        others = [check for check in _fails(source) if check.code not in INIT_CLEARS and check.code != "sentinel"]
        if others:
            raise _Refused(self.check_said_no(source, restart=restart))
        data = judged.data
        clears = [check for check in _fails(source) if check.code in INIT_CLEARS]
        judged.init = judged.full is not None and (bool(data.get("needs_init")) or any(
            check.code != _MIGRATION for check in clears) or _has(source, "config_not_checked"))
        judged.migration = judged.init and (bool(data.get("migration_needed")) or _has(source, _MIGRATION))

    def prepared_after_drop(self, run: CheckResult) -> bool:
        """An init passed after the drop: ``_dfr_meta`` is there again with an INIT_KEY (a drop removes
        both, so any INIT_KEY is newer than it)."""
        return not (_has(run, "state_store") or _has(run, "init_not_passed"))

    def frozen(self, run: CheckResult) -> int:
        item = _item(run, "frozen")
        check = Check("fail", "replication", "frozen: the target is the application's database now",
                      "to return to DSQL, follow its steps (runbook, Returning to DSQL after a rollback)", (), "frozen")
        boot = enabled(self.before)
        return self.refuse(_frozen_verdict(item), [check], ExitCode.FROZEN,
                           note="keep run off at boot" if boot else None,
                           commands=(stop_command(disable=True),) if boot else (), activity_note="refused: frozen")

    def taken_down(self, run: CheckResult) -> int:
        """A teardown's record stands (S12): refused, and the way on as ``dfr`` gives it (the review
        of V1-V7, C2). Before the clone the checks read no Kinesis stream while the record stands:
        they give the AWS preparation (``aws_missing``, ``cdc_not_active``) only once its AWS part is
        done and the host was configured again (V5), else ``dfr``, which reads it (``no_clone``).
        After the clone the stream gone or denied (the AWS part deletes the host's policies) is the
        AWS part done, as ``dfr`` counts it (``next_cmd.AWS_PART_DONE``)."""
        record = self.teardown
        assert record is not None
        verdict = (f"not started: this fallback was taken down at {_utc(record.host_done_at)} ({record.by}, "
                   "dfr teardown)")
        check = Check("fail", "prepared", "a start does not set up a fallback again after a teardown", None, (),
                      "taken_down")
        refused = "refused: taken down"
        if _has(run, "aws_missing") or _has(run, "cdc_not_active"):
            return self.refuse(verdict, [check], ExitCode.CONFIG_ERROR, note=CONFIGURED_AGAIN_NOTE,
                               commands=(Command("dfr"),), activity_note=refused)
        if _has(run, "no_clone") or _has(run, "no_access"):
            return self.refuse(verdict, [check], ExitCode.CONFIG_ERROR, note=host_state.TEARDOWN_NOTE,
                               commands=(Command("dfr"),), activity_note=refused)
        # The Kinesis stream: run --check stops before it without _dfr_meta; init's checks read it.
        gone = _has(run, "kinesis_missing") or _has(run, "kinesis_denied")
        if not gone:
            self.progress("checking the Kinesis stream…")
            full = self.child(("check", "--json", "--for-start", "--again", "start"), CHECK_SECONDS)
            gone = _has(full, "kinesis_missing") or _has(full, "kinesis_denied") or any(
                check.label == "Kinesis stream" and "does not exist" in check.detail for check in _fails(full))
        if not gone:
            return self.refuse(verdict, [check], ExitCode.CONFIG_ERROR,
                               note="take the AWS part down too", commands=(run_command("teardown"),),
                               activity_note=refused)
        if host_state.configured_again(self.path, record.host_done_at) is not None:
            return self.refuse(verdict, [check], ExitCode.CONFIG_ERROR, note=CONFIGURED_AGAIN_NOTE,
                               commands=(Command("dfr"),), activity_note=refused)
        return self.refuse(verdict, [check], ExitCode.CONFIG_ERROR,
                           note="to set it up again: (getting started, Taking the fallback down)",
                           activity_note=refused)

    def dropped(self) -> int:
        marker = self.drop
        assert marker is not None
        verdict = (f"not started: the replication state of this target was dropped at {_utc(marker.dropped_at)} "
                   f"({marker.by}, dfr admin state drop)")
        check = Check("fail", "prepared", "a start does not prepare a target again after a drop",
                      "rebuild it from DSQL (runbook, Returning to DSQL after a rollback)",
                      return_to_dsql_steps(unfrozen_at=_zulu(marker.dropped_at)), "state_dropped")
        return self.refuse(verdict, [check], ExitCode.CONFIG_ERROR, activity_note="refused: dropped")

    def check_said_no(self, result: CheckResult, *, restart: bool, after_init: bool = False) -> int:
        """P1's screen (F10, X18): what the start did first (``not started: 1 item blocks it
        (nothing changed)``), the check's items, then ``next: fix the item above, then start
        again``; nothing asked, the check's code. The child and its exit code are the activity
        note's. ``after_init``: the check after init's apply phase said no, so init's changes are
        made (``not started: 1 item blocks it; init's changes are made``), never "nothing changed"
        (the 2026-12-07 output review, finding F10)."""
        report = result.report
        assert report is not None
        checks = [check for check in report.checks
                  if check.state != "fail" or (check.code not in INIT_CLEARS and check.code != "sentinel")]
        fails = sum(1 for check in checks if check.state == "fail")
        blocks = count(fails, "item blocks it", "items block it")
        if after_init:
            verdict = (f"not restarted: {blocks}; {INIT_MADE}, the running run was left as it is"
                       if restart else f"not started: {blocks}; {INIT_MADE}")
        else:
            verdict = (f"not restarted: {blocks}; the running run was left as it is" if restart
                       else f"not started: {blocks} (nothing changed)")
        items = "the item" if fails == 1 else f"the {count(fails, 'item')}"
        self.screen(dataclasses.replace(report, verdict=verdict, checks=checks, config=self.path,
                                        next_note=f"fix {items} above, then start again", next=(self.again(),)))
        child = "dfr check" if report.command.startswith("check") else "run --check"
        activity.note(f"refused: {child} exit {result.code}")
        return result.code or ExitCode.RUNTIME_ERROR

    def not_yet(self, result: CheckResult) -> int:
        """Before the clone, or the AWS preparation (X1, F1): ``not started yet: no clone yet
        (nothing changed)``, the item and its step; no check child, no question (STYLE rule 1)."""
        report = result.report
        assert report is not None
        item = next(check for check in report.checks if check.code in NOT_YET_CODES)
        self.screen(dataclasses.replace(report, verdict=_not_yet_verdict(item), config=self.path))
        activity.note(f"refused: run --check exit {result.code}")
        return result.code or ExitCode.RUNTIME_ERROR

    # ----------------------------------------------------------------- the sample (step 4)

    def sample(self) -> CheckResult:
        self.progress("trying the conversion (30s)…")
        return self.child(SAMPLE, SAMPLE_SECONDS)

    def sample_outcome(self, result: CheckResult) -> tuple[str, Optional[Check]]:
        """``ok`` (its line), ``none`` (no record read: a note), ``failed`` (records that do not
        convert: the item), or refused here (another fail, could not check)."""
        from .shadow_cmd import sample_line

        document = result.document or {}
        if result.code == 3:
            raise _Refused(self.cannot_tell(result, 3, "refused: the sample cannot tell",
                                            "whether the records convert"))
        failed = _item(result, "conversion_failed")
        others = [check for check in _fails(result) if check.code != "conversion_failed" and check.code != "sentinel"]
        if others or (result.code not in (0, 1) and failed is None) or "tables" not in document:
            raise _Refused(self.refuse(f"not started: {_verdict(result)}", others or _fails(result),
                                       result.code or ExitCode.RUNTIME_ERROR, activity_note="refused: the sample"))
        if failed is not None:
            first, *rest = failed.detail.splitlines() or [""]
            item = Check("fail", "conversion", "\n".join([first, *rest]), CONVERSION_NOTE, (), "conversion_failed")
            return "failed", item
        line = sample_line(document)
        converted = sum(int(t.get("converted", 0)) for t in (document.get("tables") or {}).values())
        if converted:
            return "ok", Check("ok", "conversion", line)
        # A note, no remedy (re-test P-7, R6: a note without a command is --verbose's before the word);
        # the runbook's no_records row says how to try the conversion (a test row, a longer dry run).
        return "none", Check("info", "conversion", line, None, (), "no_records")

    def sample_sections(self, result: Optional[CheckResult]) -> list[tuple[str, list[str]]]:
        if not self.verbose or result is None or not result.document or "tables" not in result.document:
            return []
        from .shadow_cmd import table_lines

        return [("the 30s sample:", table_lines(result.document))]

    def failed_count(self, result: CheckResult) -> int:
        tables = (result.document or {}).get("tables") or {}
        return sum(sum(int(n) for n in (t.get("failed") or {}).values()) for t in tables.values())

    def force_ask(self, result: CheckResult) -> prompt.Ask:
        count = self.failed_count(result)
        return prompt.Ask("force", f"Type force to start although {_n(count, 'record does', 'records do')} not "
                                   "convert (run sets them aside as dead letters), or press Enter to stop",
                          (self.again(force=True),))

    def sample_refused(self, item: Check) -> int:
        """A failed sample without a terminal (or without --force): exit 1, with both commands (D1),
        each a remedy of its own (S13): both ask, and in one block the second was the first's
        answer."""
        check = dataclasses.replace(item, action="fix the mapping or the policy (policy.lossy, "
                                    "policy.fractional_seconds, policy.zero_date), then start again",
                                    commands=(self.again(),),
                                    alternatives=(("or start although they do not convert (run sets them aside as "
                                                   "dead letters)", (self.again(force=True),)),))
        return self.refuse("not started: the 30s sample found records that do not convert", [check],
                           ExitCode.RUNTIME_ERROR, activity_note="refused: the sample found records that do not "
                           "convert")

    # ----------------------------------------------------------------- the preview (step 5)

    def confirm_and_go(self, judged: _Judgement, *, restart: bool, changed: list[str]) -> int:
        now = self.clock()
        first = self.first_start(judged)
        checks = self.checks(judged)
        sections: list[tuple[str, list[str]]] = []
        word, flagged, sample_failed = "yes", [self.confirmed()], None
        if judged.sample is not None:
            outcome, item = self.sample_outcome(judged.sample)
            if outcome == "failed":
                assert item is not None
                sample_failed = item
                if self.options.force:
                    checks.append(dataclasses.replace(item, state="warn", action="--force starts anyway: run sets "
                                                      "them aside as dead letters"))
                elif self.gate.mode != "ask":
                    return self.sample_refused(item)
                else:
                    checks.append(item)
                    word = "force"
            elif item is not None:
                checks.append(item)
            sections += self.sample_sections(judged.sample)
        if self.sentinel_detail is not None and not restart:
            title, item = sentinel_check(self.sentinel_detail)
            checks.insert(0, item)
        verdict = self.verdict(judged, restart=restart, changed=changed, now=now, sample_failed=sample_failed)
        if judged.unchecked:
            checks.insert(0, Check("warn", "check", judged.unchecked, None, (), None))
        if judged.init_unchecked:
            checks.insert(0, Check("warn", "init", INIT_UNCHECKED, None, (), None))
        if judged.init:
            sections.append(("init would change:", change_lines(judged.would_change, host=self.place,
                                                                verbose=self.verbose)))
        sections.append(self.would_change(judged, restart=restart, first=first, now=now))
        if judged.migration and self.existing:
            # A database that exists now (NC-35): its identifier is the word, whatever the flags in
            # a terminal; without one both flags confirm it.
            if self.gate.mode == "go" and not self.target_confirmed():
                return self.migration_refused(judged.data)
            if self.gate.mode != "go":
                from .init_cmd import existing_lines

                sections.append(("", existing_lines(self.cfg, judged.data, width=WIDTH)))
                flagged = [self.confirmed(confirm=True)]
                word = self.existing
        elif judged.migration and not self.options.confirm_migration:
            if self.gate.mode == "go":
                return self.migration_refused()
            sections.append(("", self.migration_lines()))
            flagged = [self.confirmed(confirm=True)]
        question = (self.force_ask(judged.sample).question if word == "force" and judged.sample else
                    self.question(judged, restart=restart))
        report = Report(command=COMMAND, config=self.path, checks=checks, verdict=verdict, sections=sections,
                        verbose_option=False, json_option=False)
        self.looked = any(check.state in ("warn", "fail") for check in checks)
        asked = prompt.Ask(word, question, tuple(flagged))
        refused = service_cmd.ask(self.gate, report, asked, verbose=self.verbose)
        if refused is not None:
            return refused
        return self.go(judged, restart=restart, first=first)

    def checks(self, judged: _Judgement) -> list[Check]:
        source = judged.full or judged.run
        report = source.report
        if report is None:
            return []
        # What init clears is in "init would change:"; the sentinel is its own item (j); an outage
        # run starts through is the one "could not check" line. The notices are configure's
        # preview's, check's, init's and READY's: the asking screen asks one thing (re-test Q-61);
        # --verbose shows everything, them too (the review of re-test batch 8, UX-3).
        return [check for check in report.checks
                if check.code not in INIT_CLEARS and not (check.state == "fail" and check.code == "sentinel")
                and not (judged.unchecked and check.state == "fail") and (self.verbose or check.label != "notices")]

    def verdict(self, judged: _Judgement, *, restart: bool, changed: list[str], now: datetime,
                sample_failed: Optional[Check]) -> str:
        if restart:
            state = running_text(self.before, now, age=False)
            sections = _changed_sections(judged.full or judged.run)
            what = ", ".join([part for part in (sections, f"in {', '.join(changed)}" if changed else "") if part])
            return f"start: run is running ({state}); the configuration changed since it started ({what})"
        if self.sentinel_detail is not None:
            title, _ = sentinel_check(self.sentinel_detail)
            return f"start: {title}"
        if judged.init and self.first_start(judged):
            return "start: the target is not prepared yet: init prepares it first"
        if judged.init:
            return "start: the configuration changed since init checked it: init records it first"
        # The preview is a plan on one line when it can be (V2-13 of the 2026-12-09 visual style v2),
        # in the words of the sample's own ✓ line (shadow_cmd.sample_line).
        if sample_failed is not None:
            return "start: run would start, but some records of the 30s sample do not convert"
        if judged.sample is not None:
            document = judged.sample.document or {}
            from .shadow_cmd import sample_counts

            converted, tables, failed = sample_counts(document)
            if converted:
                return (f"start: run would start; {_n(converted, 'record', 'records')} of "
                        f"{_n(tables, 'table', 'tables')} converted, none failed")
            if "tables" in document:
                return "start: run would start; the 30s sample read no record of a replicated table"
        return "start: run would start"

    def would_change(self, judged: _Judgement, *, restart: bool, first: bool, now: datetime
                     ) -> tuple[str, list[str]]:
        report = judged.run.report
        reads = _reads_from(judged.fact("reads from"), self.cfg, started=not first)
        if restart:
            return ("" if judged.init else "would change:",
                    _prose("then run restarts with the change (a few seconds without replication)" if judged.init
                           else "restart run with the change (a few seconds without replication)",
                           0 if judged.init else 2))
        if judged.init:
            steps = "the check, a 30s sample of the conversion, then" if first else "the check, then"
            return "", _prose(f"once init passes: {steps} run starts (also at boot) and reads from {reads}")
        lines: list[str] = []
        if self.sentinel_detail is not None:
            lines += _prose("clear the restart stop, then start replication (also at boot)", 2)
        elif first:
            lines += _prose(f"start replication: run reads from {reads} and writes to the target; the service "
                            "starts at every boot too", 2)
            deadline = _deadline(report, now)
            if deadline:
                lines += _prose(deadline, 2)
        else:
            lines += _prose(f"start replication: run reads from {reads}; also at boot", 2)
        return "would change:", lines

    def question(self, judged: _Judgement, *, restart: bool) -> str:
        """F18: what the word does, in the screen's words (``the changes above``: init's list), and
        how to decline; ``start replication`` stays, the main thing the word confirms (S30). On
        target.existing the first start's word is the database's identifier (NC-35). The first
        start's question counts the tables the check child counted (re-test P-19)."""
        if judged.init and judged.migration and self.existing and not restart:
            return (f"Type {self.existing} to make the changes above and start replication{judged.replicates}, or press "
                    "Enter to stop")
        # A migration of _dfr_meta is one way (qw13 of the 2026-12-09 CLI benchmark): the word says so.
        one_way = f" (migrating {META_SCHEMA} is one way)" if judged.meta_migrates else ""
        if restart:
            return (f"Type yes to make the changes above{one_way} and restart replication, or press Enter to leave "
                    "run as it is" if judged.init else
                    "Type yes to restart replication, or press Enter to leave run as it is")
        # The word confirms everything that joins: the migration, init, the stop it clears (S30).
        stop = ", clear the restart stop" if self.sentinel_detail is not None else ""
        if judged.init and judged.migration and not self.options.confirm_migration:
            return (f"Type yes to confirm the migration has finished, make the changes above{one_way}{stop} and start "
                    f"replication{judged.replicates}, or press Enter to stop")
        if judged.init:
            return f"Type yes to make the changes above{one_way}{stop} and start replication, or press Enter to stop"
        if stop:
            return "Type yes to clear the restart stop and start replication, or press Enter to stop"
        return "Type yes to start replication, or press Enter to stop"

    def migration_lines(self) -> list[str]:
        # init's words, in one place (re-test P-5).
        from .init_cmd import migration_lines

        target = getattr(self.cfg, "target", None)
        # The question's name with its Region, as init's (the review of re-test batch 8, S1).
        return migration_lines(target.place(region=True) if target is not None else "the target in the configuration",
                               width=WIDTH)

    def migration_refused(self, data: Optional[Mapping[str, Any]] = None) -> int:
        """--yes without a terminal, a first init and no --confirm-migration-complete (§5.1 step 5).
        On a database that exists now (F-UX-10): what is confirmed, the conditions and the changes
        (``init_cmd.existing_lines`` from the check's ``data``), the terminal's run first, which
        shows them and asks for the database's name, and the confirmation by name second."""
        command = self.confirmed(confirm=True)
        if self.existing:
            from .init_cmd import existing_lines

            existing = self.existing
            check = Check("fail", "migration", f"the first init changes {existing} (target.existing), and --yes "
                          "asks nothing", f"in a terminal, without --yes: it shows the changes and asks for "
                          f"{existing}'s name", (self.again(),), _MIGRATION,
                          alternatives=(("or, only once you have read the changes below, confirm them by its name",
                                         (command,)),))
            return self.refuse(f"not started: the changes on {existing} are not confirmed", [check],
                               ExitCode.CONFIG_ERROR, sections=[("", existing_lines(self.cfg, data or {}, width=WIDTH))],
                               activity_note="refused: the changes are not confirmed")
        check = Check("fail", "migration", "the first init needs the migration from Aurora to DSQL confirmed "
                      "finished, and --yes asks nothing", "once the application no longer writes to Aurora and "
                      "the migration's replication is stopped, confirmed", (command,), _MIGRATION)
        return self.refuse("not started: the migration is not confirmed finished", [check], ExitCode.CONFIG_ERROR,
                           activity_note="refused: the migration is not confirmed")

    # ----------------------------------------------------------------- after the word (steps 6-8)

    def go(self, judged: _Judgement, *, restart: bool, first: bool) -> int:
        if judged.init:
            self.init(judged)
            self.progress("checking as run would…")
            again = self.child(RUN_CHECK, RUN_CHECK_SECONDS)
            blocking = [check for check in _fails(again) if check.code != "sentinel"]
            if again.code == 3:
                # Could not check (an outage, or the child did not finish): after the first start run
                # waits for it; before it, refused as step 2 refuses it (§5.1).
                if first:
                    return self.cannot_tell(again, 3, "refused: cannot tell after init")
                self.progress(f"  {service_cmd.could_not_check(again)}")
                self.looked = True
            elif again.code == ExitCode.FROZEN or _has(again, "frozen"):
                return self.frozen(again)           # a rollback froze the target while init ran
            elif blocking:
                return self.check_said_no(again, restart=restart, after_init=True)
            else:
                # The restart stop alone fails it: the start clears the stop next (the review of re-test
                # batch 8, S2).
                self.done("  ✓ the check passed" if not _fails(again) else "  ✓ the check passed but for the restart stop")
            if first:
                sampled = self.sample()
                outcome, item = self.sample_outcome(sampled)
                if outcome == "failed" and item is not None and not self.options.force:
                    code = self.force_after_init(sampled, item)
                    if code is not None:
                        return code
                    # force was typed under the sample's ✗ item: started: is yellow, not green (V2-02).
                    self.looked = True
                elif item is not None:
                    mark = {"ok": "✓", "failed": "!"}.get(outcome, "·")
                    self.looked = self.looked or mark == "!"
                    self.done(f"  {mark} {item.detail.splitlines()[0] if item.detail else ''}")
        if self.sentinel_detail is not None and not restart:
            self.clear_sentinel()
        self.progress("restarting…" if restart else "starting…")
        snapshot = first and getattr(getattr(self.cfg, "baseline", None), "mode", None) == "snapshot"
        verb = "restart" if restart else "start"
        also = ("enable",) if restart and not enabled(self.before) else ()
        return service_cmd.act(verb, out=self.out, runner=self.runner, read_unit=self.read_unit,
                               wait_seconds=self.wait_seconds, sleep=self.sleep, clock=self.clock, began=self.began,
                               snapshot=snapshot, also=also, color=self.color, look=self.looked, settled=self.quiet,
                               into=self.existing)

    def init(self, judged: _Judgement) -> None:
        """The init child with the digest shown (S33); raises _Refused when it did not pass."""
        self.progress("preparing the target (init)…")
        words = ["init", "--yes", "--json"]
        if judged.digest:
            words += ["--expect", judged.digest]
        words += ["--again", "start"]
        if judged.migration or self.options.confirm_migration:
            words.append("--confirm-migration-complete")
            if self.existing:
                words += ["--confirm-target", self.existing]       # confirmed by its name (NC-36)
        words += self.options.accept_flags()
        result = self.child(words, INIT_SECONDS)
        if result.code == 0:
            # Its child writes no activity line: the start's says it, so that a later decline is not
            # read as "changed nothing" (the review of re-test batch 1, UX-3).
            self.init_passed = True
            activity.note("init passed")
            self.done("  ✓ init passed")
            return
        if result.data.get("code") == "changed_since_shown":
            changes = [c for c in result.data.get("would_change") or () if isinstance(c, Mapping)]
            raise _Refused(self.refuse(
                "not started: what init would change changed since it was shown; nothing was written", [],
                ExitCode.CONFIG_ERROR, note="look again (it shows the new list, then asks)", commands=(dfr("start"),),
                sections=[("init would change now:", change_lines(changes, host=self.place, verbose=self.verbose))],
                activity_note="refused: changed since shown"))
        if result.report is None:
            # It did not finish: killed at the timeout, it may have been in its apply phase (and
            # runuser's child can outlive it). Nothing is said about what it wrote. F11: the
            # child's words and digest are --verbose's (the activity log has the note).
            detail = "it may still be running on the target; nothing was started"
            if self.verbose and result.command:
                detail += f"\nthe child: {result.command}"
            check = Check("fail", "init", detail, "wait for it, then see what the checks say before starting again",
                          (dfr("check"),), "init_timeout")
            verdict = f"not started: {result.detail}" if result.detail else "not started: init did not finish"
            raise _Refused(self.refuse(verdict, [check], ExitCode.RUNTIME_ERROR,
                                       activity_note="refused: init did not finish"))
        if result.code == 3 and self.started(judged) is True:
            self.progress("\n".join(prose_lines(INIT_UNCHECKED, indent=2, hang=4, width=WIDTH, lead="  ! ")))
            return
        report = result.report
        verdict = report.verdict_line
        written = any("written before it stopped" in " ".join([title, *lines]) for title, lines in report.sections)
        # An error document (init raised), or none, does not say which phase it stopped in.
        known = result.document is not None and "error" not in result.document
        suffix = "" if written or not known or "nothing was written" in verdict else "; nothing was written"
        checks = [c for c in report.checks if c.state in ("fail", "warn")]
        # (h): init's items; of its sections only what it wrote before it stopped (all with --verbose).
        sections = [(title, lines) for title, lines in report.sections
                    if self.verbose or "written before it stopped" in " ".join([title, *lines])]
        raise _Refused(self.refuse(f"not started: {verdict}{suffix}", checks, ExitCode.RUNTIME_ERROR,
                                   sections=sections, activity_note="refused: init failed"))

    def force_after_init(self, sampled: CheckResult, item: Check) -> Optional[int]:
        """A sample that fails after a preparation: a second question, ``force`` (exit 1 without a
        terminal, unless --force); Enter says init's changes are made, not "nothing changed"."""
        if self.gate.mode != "ask":
            return self.sample_refused(item)
        report = Report(command=COMMAND, config=self.path, checks=[item],
                        verdict="start: init passed, but the 30s sample found records that do not convert",
                        sections=self.sample_sections(sampled), verbose_option=False)
        declined = f"not started: force was not typed; {INIT_MADE}"
        return service_cmd.ask(self.gate, report, dataclasses.replace(self.force_ask(sampled), declined=declined),
                               verbose=self.verbose)

    def clear_sentinel(self) -> None:
        from ..sentinel import Sentinel

        if self.cfg is None:
            return
        Sentinel.for_config(self.cfg, self.state_dir).clear()
        self.progress("  the restart stop is cleared")


def _verdict(result: CheckResult) -> str:
    if result.report is not None:
        return result.report.verdict_line
    return result.detail or "the check printed no result"


def _not_yet_verdict(item: Check) -> str:
    """start's refusal of its check child's "not yet" item, in the words of the ``host_state`` error
    the child built it from (its ``reason``): ``not started yet: no clone yet (nothing changed)``,
    ``not started yet: the AWS preparation is not done (nothing changed)``; a teardown's record is
    no plan, so no "yet" (``host_state.see_next_step``). Never parsed from the child's verdict."""
    if item.code not in ("no_clone", "no_access"):
        return f"not started yet: {host_state.AWS_NOT_DONE} (nothing changed)"
    if item.detail.startswith(host_state.TEARDOWN_STATE):
        return f"not started: {host_state.TEARDOWN_REASON} (nothing changed)"
    reason = host_state.NO_ACCESS if item.code == "no_access" else host_state.NO_CLONE
    return f"not started yet: {reason} (nothing changed)"


# X3 (the 2026-12-07 output review, STYLE rule 5): "cannot tell", after the thing judged.
INIT_UNCHECKED = ("init cannot tell whether the change is right: DSQL is out of reach; run starts with it "
                  "unchecked, and dfr init checks it once DSQL answers")


def _cannot_tell(result: CheckResult, whether: str = "whether run would start") -> str:
    """Exit 3 before the start (X3, STYLE rule 5): ``not started: cannot tell whether run would
    start: the target does not answer``; a child that did not finish says so (F11: ``the check did
    not finish within 2m``)."""
    why = told_why(result.report.verdict_line) if result.report is not None else None
    if why is None and result.report is not None:
        # check's dsql_down verdict (``check: run would start; DSQL could not be checked ...``) has no
        # ``cannot tell: `` part: name what it could not check, never quote its "run would start".
        missed = result.report.data.get("could_not_check") or ()
        why = (f"{', '.join(missed)} could not be checked" if missed
               else result.report.verdict_line.removeprefix("check: "))
    return f"not started: cannot tell {whether}: {why or result.detail or 'the check printed no result'}"


_SECTIONS = re.compile(r"\(([^()]*)\)\s*$")


def _changed_sections(result: CheckResult) -> str:
    """The sections init's digests name (``mapping``), from ``config_not_checked``."""
    item = _item(result, "config_not_checked")
    if item is None:
        return ""
    found = _SECTIONS.search(item.detail.splitlines()[0])
    return found.group(1) if found else ""


def _changed_files(config_path: str, env_path: str, since: Optional[datetime]) -> list[str]:
    """The configuration files and the env file newer than the unit's start (``since``), as the
    screen names them: ``config.yaml``, ``config.d/90-local.yaml``, ``the env file``; a drop-in taken
    out shows as its directory (``config.d/``). Unknown start: every file counts as changed."""
    from ..config.layers import drop_in_dir

    config = Path(config_path)
    directory = drop_in_dir(config)
    files: list[tuple[Path, str]] = [(config, config.name)]
    try:
        files += [(path, f"{directory.name}/{path.name}") for path in sorted(directory.glob("*.yaml"))]
    except OSError:
        pass
    labels: list[str] = []
    limit = since.timestamp() if since is not None else None
    for path, label in files:
        try:
            moment = path.stat().st_mtime
        except OSError:
            continue
        if limit is None or moment > limit:
            labels.append(label)
    try:
        if limit is not None and directory.stat().st_mtime > limit and not any(
                label.startswith(f"{directory.name}/") for label in labels):
            labels.append(f"{directory.name}/")
    except OSError:
        pass
    try:
        if limit is None or Path(env_path).stat().st_mtime > limit:
            labels.append("the env file")
    except OSError:
        pass
    return labels


def _load(config_path: str, environ: Mapping[str, str]) -> Any:
    """The configuration as run reads it, for the activity log's place, the target, the sentinel and
    the baseline's mode; None when it does not load (the check says why)."""
    from .. import envfile
    from ..config import load_config

    values = dict(environ)
    try:
        envfile.load(values)
        cfg = load_config(config_path, environ=values)
    except Exception:  # noqa: BLE001 - the check reports a configuration that does not load
        return None
    activity.configure(cfg.observability.activity_log, cfg.observability.activity_log_verbose)
    return cfg


def _state_dir(environ: Mapping[str, str]) -> Path:
    from ..sentinel import state_dir

    return state_dir(dict(environ))


def _sentinel_detail(cfg: Any, directory: Path) -> Optional[str]:
    """The crash-loop sentinel's line when there is one (a start clears it, S30)."""
    if cfg is None:
        return None
    from ..sentinel import Sentinel

    try:
        sentinel = Sentinel.for_config(cfg, directory)
        if not sentinel.sentinel_path.exists():
            return None
    except Exception:  # noqa: BLE001 - the check names the sentinel too
        return None
    return sentinel.detail() or ""


def _records(cfg: Any, config_path: str, directory: Path) -> tuple[Any, Any]:
    """The teardown record and this target's drop marker that still stand (S12)."""
    if cfg is None:
        return None, None
    from .. import host_state

    teardown = host_state.current_teardown(directory, config_path=config_path)
    target = cfg.target
    drop = host_state.read_drop_marker(directory, host=target.host, port=target.effective_port,
                                       database=target.database, config_path=config_path)
    return teardown, drop


def run_start(*, config_path: str, options: StartOptions, gate: Gate, out: TextIO, err: TextIO,
              verbose: bool = False, runner: Callable[..., Any] = subprocess.run,
              read_unit: Callable[[], Optional[UnitState]] = systemd.read_unit,
              clock: Callable[[], datetime] = _now, euid: Callable[[], int] = os.geteuid,
              wait_seconds: float = 20.0, sleep: Callable[[float], None] = time.sleep,
              environ: Optional[Mapping[str, str]] = None, err_color: Optional[bool] = None) -> int:
    """``dfr start`` (§5.1): the module docstring. ``err_color``: the color decision for ``err``
    (the progress lines), the CLI's own for stderr; without one, the gate's only when ``err`` is a
    terminal itself (NO_COLOR read from ``environ``). Exit codes (§2.8): 0 started, restarted, enabled
    or nothing to do (declined at the prompt too); 1 not started (a check said no, init failed, the
    sample failed, systemd); 2 usage, another configuration, previewed, after a drop or a teardown,
    changed since shown; 3 could not check before the first start; 4 frozen."""
    service_cmd.refuse_other_config(COMMAND, config_path)
    service_cmd.require_root(COMMAND, euid)
    before = service_cmd.read_before(COMMAND, read_unit)
    environ = os.environ if environ is None else environ
    if err_color is None:
        err_color = gate.color and color_enabled(err, environ=environ)
    flow = _Start(config_path=config_path, options=options, gate=gate, out=out, err=err, verbose=verbose,
                  runner=runner, read_unit=read_unit, clock=clock, wait_seconds=wait_seconds, sleep=sleep,
                  environ=environ, before=before, err_color=err_color)
    return flow.run()


__all__ = ["CHECK_SECONDS", "INIT_SECONDS", "SAMPLE", "SAMPLE_SECONDS", "StartOptions", "change_lines", "run_start",
           "sentinel_check"]
