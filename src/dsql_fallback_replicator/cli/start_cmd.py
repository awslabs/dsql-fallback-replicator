# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr start``: prepare when needed, check, sample the conversion before the first start, then
start replication, or restart it when its configuration changed (design §5, S8, S10).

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
or more says how long (F8; STYLE rule 7). The steps after the question count on that one line
(decision A of 2026-12-20): ``  ◌ checking that recent changes convert (1 of 3 done), 41s``, n
fixed when they start (the preparation, the conversion check of a first start, then starting
replication), one clock for them all. Without a terminal nothing new is printed. The command
keeps to one activity line, with what it noted.

A refusal says what the command did first (the 2026-12-07 output review, findings F10 and X18):
``not started: 1 item blocks it (nothing changed)``, the items, then ``next: fix the item above,
then start again``; once init passed, every refusal ends ``; init's changes are made`` (``not
started: 1 item blocks it; init's changes are made``, re-test P-23), and a freeze it finds is the
frozen refusal (exit 4, no "start again"); before the clone ``not started yet: no clone yet
(nothing changed)`` with the item's own step (X1, F1). Exit 3 reads ``not started: cannot tell
whether replication would start: <why>`` (X3, STYLE rule 5), a child that did not finish too
(``the check did not finish within 2m``), and an init that did not finish names neither its words
nor its digest (F11). The questions say how to decline (F18).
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
from . import live, prompt, service_cmd
from .check_cmd import AWS_NOT_CREATED, screen_rows
from .live_line import Steps
from .output import (CANCELLED_CTRL_C, GLUE, GO_ON_AGAIN, RUN_AGAIN, STOPPED_CTRL_C, Check, after_ctrl_c, cells,
                     color_enabled, count, format_duration, labelled_rows, lead, look_row, next_block, padded, plain,
                     preview_header, prose_lines, say_details, state_line, steps, stop_rows)
from .prompt import Gate
from .report import Report, render_text, told_why
from .service_cmd import CheckResult, enabled, running_text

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


def _reads_from(fact: Optional[str], cfg: Any, *, started: bool, seconds: bool = False) -> str:
    """Where the replicator reads from, as the children's ``reads from`` fact says it
    (``_Judgement.fact``), with the start margin a shard with no checkpoint starts by (``5m before
    cutover_at 2026-12-03 04:59 UTC``; retention.with_margin). Without the fact: its checkpoints
    once started, else the configuration's cut over time, else the stream."""
    moment = getattr(getattr(cfg, "baseline", None), "cutover_at", None)
    if fact:
        fact = fact.split(" (baseline.start:", 1)[0]
        if fact == "the checkpoints":
            return "its checkpoints"
        if seconds and isinstance(moment, datetime) and f"cutover_at {_utc(moment)}" in fact:
            return with_margin(f"cutover_at {moment.astimezone(timezone.utc):%Y-%m-%d %H:%M:%S} UTC")
        return with_margin(fact)
    if started:
        return "its checkpoints"
    if isinstance(moment, datetime):
        stamp = f"{moment.astimezone(timezone.utc):%Y-%m-%d %H:%M:%S} UTC" if seconds else _utc(moment)
        return with_margin(f"cutover_at {stamp}")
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
                  "what the replicator logged since then" if since else "what the replicator logged",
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
    init_unchecked: bool = False                # init could not check the change (DSQL), it starts anyway
    clone_confirmed: bool = False               # the clone's question confirmed the migration (canonical 7)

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
        # leads. The live line goes to err, which has its own (CL-1 of the 2026-12-08 review).
        self.color = gate.color
        self.err_color = err_color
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
        self.began_at = time.monotonic()
        self.answered_at: Optional[float] = None        # the total on line 1 counts from the answer (G06)
        # One live line under the running stage, on a real terminal only (STYLE rule 7, G06-start-first-
        # progress); a stand-in terminal (the tests') and no terminal print no progress at all.
        self.live: Optional[live.Live] = (live.Live(err, color=self.err_color)
                                          if (gate.mode == "ask" or prompt._isatty(err)) and live.terminal(err)
                                          else None)
        self.step: Optional[str] = None                 # the stage's live text
        self.stage = "checking"                         # what a Ctrl-C stopped (G06-start-ctrl-c)
        self.took = 0.0
        # init passed in this start: a later stop says its changes are made (re-test P-23).
        self.init_passed = False
        # The record's detail block (G06-start-first-end): the check child's items and their time,
        # the facts, and the steps with their durations.
        self.steps: list[str] = []
        self.check_seconds = 0.0
        self.judged: Optional[_Judgement] = None
        self.migration_fact: Optional[str] = None
        self.detail_kept = False
        self.items_kept = False                         # a screen's full rendering holds the child's items
        self.wants_details = False                      # a failure, a stop, cannot tell: the details: line
        self.cfg = _load(self.path, environ)
        target = getattr(self.cfg, "target", None)
        # How the screens name the target: the clone and its original, the database, or the host
        # (re-test P-6). Display only: the drop marker and the records read cfg.target.host.
        self.place: Optional[str] = target.place() if target is not None else None
        self.noun: str = target.noun() if target is not None and hasattr(target, "noun") else "the target"
        # target.existing: the database's identifier (NC-35), confirmed by name to init's child.
        self.existing: Optional[str] = getattr(getattr(self.cfg, "target", None), "existing", None)
        self.state_dir = _state_dir(environ)
        self.sentinel_detail = _sentinel_detail(self.cfg, self.state_dir)
        self.teardown, self.drop = _records(self.cfg, self.path, self.state_dir)

    # ----------------------------------------------------------------- helpers

    def progress(self, text: str) -> None:
        """A stage (``checking the clone and DSQL…``): the live line's text on a real terminal, its
        clock kept while the same stage goes on (one stage across the check children, G06);
        nothing elsewhere. The steps' ✓ lines go to the record (``record_step``)."""
        self.step = text
        if self.live is not None and self.live.what != text:
            self.live.show(text)

    def counting(self, total: int) -> Steps:
        """The steps after the question, counted on the live line from now on (decision A of
        2026-12-20); a ``Steps`` of its own without a terminal (it shows nowhere)."""
        return self.live.counting(total) if self.live is not None else Steps(total)

    def quiet(self) -> None:
        """The live line taken away before the screen goes on (on stdout, below it)."""
        if self.live is not None:
            self.live.clear()

    def record_step(self, mark: str, text: str, seconds: Optional[float] = None) -> None:
        """A step's line for the record's ``steps:`` block, with how long it took."""
        self.steps.append(f"{mark} {text}" + (f" ({format_duration(seconds)})" if seconds is not None else ""))

    def child(self, words: Sequence[str], timeout: float, *, checks: bool = False) -> CheckResult:
        began = time.monotonic()
        if self.live is not None and self.step and self.live.what is None:
            self.live.show(self.step)
        try:
            return service_cmd.run_child(self.path, words, runner=self.runner, timeout=timeout, environ=self.environ)
        finally:
            self.took = time.monotonic() - began
            if checks:
                self.check_seconds += self.took

    def keep(self, text: str) -> None:
        """Lines for the record only; --verbose prints them (it prints what the record holds)."""
        if not text:
            return
        if self.verbose:
            self.out.write(text if text.endswith("\n") else text + "\n")
        else:
            activity.keep(text)

    def show(self, screen: str, full: Optional[str] = None) -> None:
        """A screen to stdout and its full rendering to the record (--verbose: the full one)."""
        self.quiet()
        if self.verbose and full is not None:
            self.out.write(full)
        else:
            activity.show(self.out, screen, full=full)

    def write_report(self, report: Report, *, details: bool = False, rows: Sequence[str] = ()) -> None:
        """A start's own screen (a refusal, a stop, a not yet): the default rendering, the full one
        kept; line 1 recorded as the command's. ``rows`` (a stop's done and to do) go right under
        line 1's own rows, before the first blank line."""
        self.quiet()
        activity.said(report.screen_line)
        screen = _spliced(render_text(report, verbose=False, color=self.color, width=WIDTH, title=False), rows)
        full = _spliced(render_text(dataclasses.replace(report, checks=_planned(report.checks), headings=True),
                                    verbose=True, width=WIDTH, title=False, facts=False), rows)
        if self.verbose:
            self.out.write(full + "\n")
        else:
            activity.show(self.out, screen + "\n", full=full + "\n")
        self.wants_details = self.wants_details or details
        self.items_kept = self.items_kept or bool(report.checks)

    def refuse(self, state: str, checks: Sequence[Check], code: int, *, label: Optional[str] = None,
               commands: Sequence[Command] = (), sections: Sequence[tuple[str, list[str]]] = (),
               activity_note: Optional[str] = None, details: bool = True, to_do: Optional[str] = "start replication",
               rows: Optional[Sequence[str]] = None) -> int:
        """A start that changes nothing, or stops (conventions §1, §2, §6): line 1, the ✗ rows,
        next: clears the first one; once init passed, what it made and what is left (``to_do``
        None: nothing is, as under a freeze); before that, ``rows`` when given (an init that
        stopped in its apply phase: ``stopped_rows``)."""
        if self.init_passed:
            rows = stop_rows(done=f"{self.noun} is prepared for replication", to_do=to_do)
        rows = list(rows or ())
        self.write_report(Report(command=COMMAND, config=self.path, checks=screen_rows(checks), state=state,
                                 verdict=state, next_label=label, next=tuple(commands), sections=list(sections),
                                 exit_code=code), details=details, rows=rows)
        activity.note(activity_note or f"refused: exit {code}")
        return code

    def cannot_tell(self, result: CheckResult, code: int, activity_note: str,
                    whether: str = "whether replication would start") -> int:
        """Exit 3's refusal (X3): ``cannot tell: <why>``, the child's items; a child that did not
        finish left none, so the next step is the checks themselves."""
        del whether
        checks = _fails(result)
        line = state_line("cannot tell", _cannot_tell_forms(result), record=False)
        unanswered = _unanswered(result)
        if unanswered is not None:
            # Line 1 names who does not answer and why: no row says it again; its step is next:.
            return self.refuse(line, [], code, label=_first_line(unanswered.action or "") if unanswered.commands
                               else "see what the checks say", commands=tuple(unanswered.commands) or (dfr("check"),),
                               activity_note=activity_note)
        return self.refuse(line, checks, code, label=None if checks else "see what the checks say",
                           commands=() if checks else (dfr("check"),), activity_note=activity_note)

    def again(self, **flags: bool) -> Command:
        return dfr(*self.options.start_words(**flags))

    def confirmed(self, *, confirm: bool = False) -> Command:
        """``dfr start --yes [its flags]``, confirmed (S4): the non-terminal preview's line."""
        words = self.options.start_words(confirm=confirm, target=self.existing if confirm else None)
        return dataclasses.replace(dfr(words[0], "--yes", *words[1:]), confirmed=True)

    def target_confirmed(self) -> bool:
        """Without a terminal the first start's changes on target.existing are confirmed by
        --confirm-migration-complete and --confirm-target <id> (NC-36); otherwise by the migration's."""
        if self.existing:
            return self.options.confirm_migration and self.options.confirm_target == self.existing
        return self.options.confirm_migration

    # ----------------------------------------------------------------- the record's detail block

    def detail_text(self) -> str:
        """``checks (16s):`` with the check child's rows, ``facts:`` and ``steps:`` (G06-start-first-
        end's record), each after one blank line."""
        lines: list[str] = []
        judged = self.judged
        source = (judged.full or judged.run) if judged is not None else None
        if source is not None and source.report is not None and source.report.checks and not self.items_kept:
            found = source.report.data.get("not_prepared") or ()
            # A teardown's record stands: the not-yet items' steps are not the way on (taken_down).
            also = (*NOT_YET_CODES, "taken_down") if self.teardown is not None else ()
            rendered = render_text(Report(command="check", config=None, verdict="-",
                                          checks=_planned(source.report.checks, found, self.noun, also=also)),
                                   verbose=True, title=False, facts=False, show_next=False, width=WIDTH)
            took = f" ({format_duration(self.check_seconds)})" if self.check_seconds >= 1 else ""
            lines += ["", f"checks{took}:", *rendered.splitlines()[1:]]
        facts = self.facts(judged) if judged is not None else []
        facts = [(label, value) for label, value in facts if value]
        if facts:
            width = max(cells(label) for label, _ in facts)
            lines += ["", "facts:"]
            for label, value in facts:
                lines += prose_lines(value, indent=0, hang=width + 4, width=WIDTH, lead=f"  {padded(label, width)}  ")
        if self.steps:
            lines += ["", "steps:"]
            for step in self.steps:
                # ``✗ conversion  37 records …``: its lines go on under the text after the label.
                label = step.find("  ", 2)
                hang = 2 + label + 2 if 0 < label < 20 else 4
                lines += prose_lines(step, indent=2, hang=hang, width=WIDTH, lead="  ")
        return "\n".join(lines) + "\n" if lines else ""

    def facts(self, judged: _Judgement) -> list[tuple[str, str]]:
        facts: list[tuple[str, str]] = []
        configuration = judged.fact("configuration")
        if configuration:
            facts.append(("configuration", configuration))
        if self.started(judged) is False:
            facts.append(("reads from", _reads_from(judged.fact("reads from"), self.cfg, started=False, seconds=True)))
        if self.migration_fact:
            facts.append(("migration", self.migration_fact))
        return facts

    def keep_detail(self) -> None:
        if self.detail_kept:
            return
        self.detail_kept = True
        self.keep(self.detail_text())

    # ----------------------------------------------------------------- the flow

    def run(self) -> int:
        from .init_cmd import confirm_target_refusal

        if self.cfg is not None:
            refused = confirm_target_refusal(self.cfg, self.options.confirm_target)
            if refused is not None:
                raise refused
        prompt.run_again((self.again(),))           # a Ctrl-C at the question offers it (main)
        try:
            try:
                code = self.active() if self.before.active == "active" else self.stopped()
            except _Refused as refused:
                code = refused.code
        except KeyboardInterrupt as exc:
            if type(exc) is not KeyboardInterrupt:  # a hangup (SIGTERM): main's words
                raise
            code = self.interrupted()
        finally:
            self.quiet()                # an error or Ctrl-C under a stage: its live line goes first
        self.keep_detail()
        if self.wants_details:
            # start's own record (G06; output.log_pointer), as service_cmd's systemd screens: the
            # replicator's "started" row after a restart, or the dfr status of next:, is newer (-n 1
            # alone).
            say_details(self.out, COMMAND, color=self.color)
        return code

    def interrupted(self) -> int:
        """Ctrl-C (G06-start-ctrl-c): before the answer nothing changed; at the question main says
        so; after it, where it stopped, what is done and what is left, and the way on."""
        # The terminal echoed ^C on the live line, which quiet() erases: it is written back (to the
        # terminal only, never the record), so that line 1 sits under it (G06-start-ctrl-c).
        was_live = self.live is not None and self.live.shown
        self.quiet()
        if not prompt.went_on:
            if prompt.asked:
                raise KeyboardInterrupt     # at the question: main's cancelled (Ctrl-C) and its next:
            self.echo_ctrl_c(was_live)
            after_ctrl_c(self.out)
            activity.said(CANCELLED_CTRL_C)
            self.out.write("\n".join([lead(CANCELLED_CTRL_C, color=self.color, phrases=False), "",
                                      *next_block(RUN_AGAIN, (self.again(),), color=self.color)]) + "\n")
            prompt.tell_own_stop()
            activity.note("cancelled (Ctrl-C)")
            return ExitCode.INTERRUPTED
        self.echo_ctrl_c(was_live)
        after_ctrl_c(self.out)
        prepared = f"{self.noun} is prepared for replication"
        then = "restart replication" if self.before.active == "active" else "start replication"
        label, commands = GO_ON_AGAIN, (self.again(),)
        if self.stage == "preparing" and not self.init_passed:
            at, rows = f"preparing {self.noun}", stop_rows(to_do=f"the rest of the preparation, then {then}")
        elif self.stage == "starting":
            asked = "systemd was asked to " + then
            at = "restarting replication" if self.before.active == "active" else "starting replication"
            rows = labelled_rows([("done", f"{self.noun} is prepared; {asked}" if self.init_passed else asked)],
                                 column=9)
            label, commands = "see whether replication is on", (dfr("status"),)
        elif self.init_passed:
            at = "the conversion check" if self.stage == "sample" else "the check"
            rows = stop_rows(done=prepared, to_do=then)
        else:
            at, rows = None, []
        first = STOPPED_CTRL_C + (f" at {at}" if at else "")
        line = state_line(first, color=self.color)
        self.out.write("\n".join([line, *rows, "", *next_block(label, commands, color=self.color)]) + "\n")
        prompt.tell_own_stop()
        activity.note(f"stopped (Ctrl-C) at {at}" if at else "stopped (Ctrl-C)")
        self.wants_details = True
        return ExitCode.INTERRUPTED

    def echo_ctrl_c(self, was_live: bool) -> None:
        """``^C`` back on the terminal where the live line was (``Live.stream``: the terminal
        itself, not the record's copy), when a live line was shown at the Ctrl-C."""
        if not was_live or self.live is None:
            return
        try:
            self.live.stream.write("^C")
            self.live.stream.flush()
        except (OSError, ValueError):       # the terminal went away: the stop is said all the same
            pass

    def active(self) -> int:
        """Step 3: already running, or the restart path."""
        now = self.clock()
        changed = _changed_files(self.path, self.environ.get("DFR_ENV_FILE") or ENV_FILE, self.before.since)
        if not changed:
            return self.nothing_changed(now)
        self.progress(f"checking {self.noun} and DSQL…")
        judged = self.judged = _Judgement(self.child(RUN_CHECK, RUN_CHECK_SECONDS, checks=True))
        self.judge(judged, restart=True)
        return self.confirm_and_go(judged, restart=True, changed=changed)

    def nothing_changed(self, now: datetime) -> int:
        """G06-start-already-running: nothing to do; not enabled at boot, it enables it (no question:
        dfr stop --disable undoes it)."""
        pid = f"pid {self.before.main_pid}" if self.before.main_pid else "running"
        state = running_text(self.before, now, age=False)
        age = format_duration((now - self.before.since).total_seconds()) if self.before.since else None
        boot = "enabled at boot" if enabled(self.before) else "not enabled at boot"
        record = [*prose_lines(f"{state}{f' ({age})' if age else ''}, {boot}", indent=14, hang=14, width=WIDTH,
                               lead="  · running   "),
                  *prose_lines("no configuration file or env file is newer than its start", indent=14, hang=14,
                               width=WIDTH, lead="  · changed   ")]
        if enabled(self.before):
            line = state_line("nothing to do", "replication is already on", color=self.color)
            self.show("\n".join([line, "", *next_block("see how it is doing", (dfr("status"),), color=self.color)])
                      + "\n")
            self.keep("\n".join(["", *record]))
            activity.note(f"already running, {pid}")
            return ExitCode.OK
        prompt.going()
        code = service_cmd.act("enable", out=self.out, runner=self.runner, read_unit=self.read_unit,
                               wait_seconds=0.0, sleep=self.sleep, clock=self.clock, began=self.began,
                               color=self.color, settled=self.quiet)
        self.keep("\n".join(["", *record]))
        return code

    def stopped(self) -> int:
        self.progress(f"checking {self.noun} and DSQL…")
        judged = self.judged = _Judgement(self.child(RUN_CHECK, RUN_CHECK_SECONDS, checks=True))
        self.judge(judged, restart=False)
        if self.first_start(judged) and not judged.init:
            self.stage = "sample"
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
        # check's no clone yet, which would offer to create a clone for a fallback taken down.
        if self.teardown is None and _has(run, "taken_down"):
            # A host part that stopped before its record: bare dfr has its step.
            raise _Refused(self.refuse(f"refused: {host_state.TEARDOWN_REASON}", [], ExitCode.CONFIG_ERROR,
                                       label="see what is left of it", commands=(Command("dfr"),),
                                       activity_note="refused: taken down", details=False))
        if self.teardown is not None and any(_has(run, code) for code in ("state_store", "taken_down", *NOT_YET_CODES)):
            raise _Refused(self.taken_down(run))
        if self.drop is not None and not self.prepared_after_drop(run):
            raise _Refused(self.dropped())
        if any(_has(run, code) for code in NOT_YET_CODES):
            raise _Refused(self.not_yet(run))       # before the clone or the AWS preparation (X1, F1)
        if run.code == 3:
            if self.started(judged) is not True and activity.last("run") is None:
                raise _Refused(self.cannot_tell(run, 3, "refused: cannot tell before the first start"))
            judged.unchecked = service_cmd.could_not_check(run)
            self.record_step("!", judged.unchecked)
            return
        needs_full = (self.started(judged) is False or any(check.code in INIT_CLEARS for check in _fails(run))
                      or _has(run, "config_not_checked"))
        if needs_full:
            words = ("check", "--json", "--for-start", "--again", "start", *self.options.accept_flags())
            judged.full = self.child(words, CHECK_SECONDS, checks=True)
        source = judged.full or run
        if judged.full is not None and judged.full.code == 3:
            if self.started(judged) is True:
                judged.init_unchecked = True
                judged.full = None
                source = run
                self.record_step("!", INIT_UNCHECKED)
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
        if judged.migration and _clone_confirmed(self.cfg):
            # Canonical 7: the clone's question confirmed the migration (its 50-clone.yaml says so).
            judged.migration = False
            judged.clone_confirmed = True

    def prepared_after_drop(self, run: CheckResult) -> bool:
        """An init passed after the drop: ``_dfr_meta`` is there again with an INIT_KEY (a drop removes
        both, so any INIT_KEY is newer than it)."""
        return not (_has(run, "state_store") or _has(run, "init_not_passed"))

    def frozen(self, run: CheckResult) -> int:
        item = _item(run, "frozen")
        boot = enabled(self.before)
        return self.refuse(state_line("refused", _frozen_forms(item), record=False), [], ExitCode.FROZEN,
                           label="keep replication off at boot" if boot else None,
                           commands=(stop_command(disable=True),) if boot else (), activity_note="refused: frozen",
                           details=False, to_do=None)

    def taken_down(self, run: CheckResult) -> int:
        """A teardown's record stands (S12, G06-start-taken-down): refused, with the way on as ``dfr``
        gives it. Configured again since, before the AWS preparation: that preparation's not yet.
        Before the clone (D38) bare dfr's teardown judgement decides (``teardown_judgement``): both
        parts done, canonical 1's block; the AWS part left, its step; anything else, ``dfr``. After
        the clone the Kinesis stream gone or denied is the AWS part done (``next_cmd``'s
        AWS_PART_DONE): the files moved away and configure again; the stream still there: the AWS
        part is left. The record: the host part's time and the Kinesis stream as it was read (the
        check child's items, or dfr's read)."""
        record = self.teardown
        assert record is not None
        refused = "refused: taken down"
        # The record's own line, one blank line under the full rendering (G06-start-taken-down).
        host_part = f"\nthe teardown's host part: {_utc(record.host_done_at)} ({record.by})"
        if _has(run, "aws_missing") or _has(run, "cdc_not_active"):
            return self.not_yet(run, code=ExitCode.CONFIG_ERROR, activity_note=refused)
        if any(_has(run, code) for code in ("no_clone", "no_access", "taken_down")):
            from .next_cmd import AWS_PART_STATE

            # Before the clone (D38), or with a target that does not open any more (the AWS part took
            # its secret and the clone), run --check reads no stream: bare dfr's teardown judgement does
            # (next_cmd.teardown_answer), so line 1 and next: are dfr's (G06-start-taken-down).
            answer, reads = self.teardown_judgement()
            read = reads.get("Kinesis stream")
            kinesis = _prose(f"Kinesis stream: {read}") if read else []
            if answer is not None and answer.state == "taken_down" and answer.look is None:
                return self.moved_away("\n".join([host_part, *kinesis]), refused, record.host_done_at)
            if (answer is not None and answer.state == "teardown_aws_next" and answer.look is None
                    and not answer.blocks and answer.headline == AWS_PART_STATE):
                code = self.refuse("refused: the fallback is being taken down", [], ExitCode.CONFIG_ERROR,
                                   label="delete the AWS resources", commands=(run_command("teardown"),),
                                   activity_note=refused, details=False)
            else:
                # Anything else (a host part that stopped, a canary left, a configuration to set back,
                # old tools, a read that failed): bare dfr says what is left, with its own step.
                code = self.refuse(f"refused: {host_state.TEARDOWN_REASON}", [], ExitCode.CONFIG_ERROR,
                                   label="see what is left of it", commands=(Command("dfr"),),
                                   activity_note=refused, details=False)
            self.keep("\n".join([host_part, *kinesis]))
            return code
        # The Kinesis stream: run --check stops before it without _dfr_meta; init's checks read it.
        gone = _has(run, "kinesis_missing") or _has(run, "kinesis_denied")
        if not gone:
            full = self.child(("check", "--json", "--for-start", "--again", "start"), CHECK_SECONDS, checks=True)
            if self.judged is not None:
                # The record's checks: block is the check child's, with the Kinesis item it read.
                self.judged.full = full
            gone = _has(full, "kinesis_missing") or _has(full, "kinesis_denied") or any(
                check.label == "Kinesis stream" and "does not exist" in check.detail for check in _fails(full))
        if not gone:
            code = self.refuse("refused: the fallback is being taken down", [], ExitCode.CONFIG_ERROR,
                               label="delete the AWS resources", commands=(run_command("teardown"),),
                               activity_note=refused, details=False)
            self.keep(host_part)
            return code
        if host_state.configured_again(self.path, record.host_done_at) is not None:
            code = self.refuse(f"not yet: {AWS_NOT_CREATED}", [], ExitCode.CONFIG_ERROR,
                               label="create the AWS resources", commands=(run_command("prepare"),),
                               activity_note=refused, details=False)
            self.keep(host_part)
            return code
        return self.moved_away(host_part, refused, record.host_done_at)

    def teardown_judgement(self) -> tuple[Optional[Any], Mapping[str, str]]:
        """Bare dfr's teardown judgement for this host (``next_cmd.teardown_answer``, as configure's
        ``host_answer`` asks it) and what it read, for the record; (None, {}) when it cannot judge."""
        from . import next_cmd

        try:
            probes = dataclasses.replace(next_cmd.default_probes(), state_dir=lambda: self.state_dir)
            ctx = next_cmd._Context(config_path=self.path, service=True, now=self.clock(), probes=probes,
                                    cfg=self.cfg)
            answer = next_cmd.teardown_answer(ctx)
        except Exception:  # noqa: BLE001 - a judgement that fails says "see what is left of it: dfr"
            return None, {}
        return answer, dict(ctx.reads)

    def moved_away(self, record_lines: str, refused: str, at: datetime) -> int:
        """Canonical 1 (G06-start-taken-down): ``refused: the fallback is taken down`` and the block
        that moves this host's files away and configures again, into the directory named after the
        host part's time ``at``, as bare dfr's; ``record_lines`` for the record."""
        self.quiet()
        line = state_line("refused", "the fallback is taken down", color=self.color)
        # Canonical 1: the block bare dfr and configure print, for this host's configuration (its
        # directory; config.d only when it is there).
        screen = "\n".join([line, "", *next_block(host_state.NEW_FALLBACK_NOTE,
                                                  block=host_state.move_away_block(self.path, at), where="host",
                                                  color=self.color)]) + "\n"
        activity.said(plain(line))
        self.show(screen)
        self.keep(record_lines)
        activity.note(refused)
        return ExitCode.CONFIG_ERROR

    def dropped(self) -> int:
        marker = self.drop
        assert marker is not None
        steps = return_to_dsql_steps(unfrozen_at=_zulu(marker.dropped_at))
        self.keep(f"dropped at {_utc(marker.dropped_at)} ({marker.by}, dfr admin state drop)")
        return self.refuse("refused: the replication state of this target was dropped", [], ExitCode.CONFIG_ERROR,
                           label="rebuild it from DSQL", commands=steps[:1], activity_note="refused: dropped",
                           details=False)

    def check_said_no(self, result: CheckResult, *, restart: bool, after_init: bool = False) -> int:
        """A check said no (F10, X18): ``refused: <the first blocker>``, its ✗ rows, next: clears
        the first; after init's apply phase, ``stopped at the check`` with what init made. The
        child and its exit code are the activity note's."""
        del restart
        report = result.report
        assert report is not None
        checks = [check for check in report.checks
                  if check.state == "fail" and check.code not in INIT_CLEARS and check.code != "sentinel"]
        lead_text = "stopped at the check" if after_init else "refused"
        state = state_line(lead_text, count(max(1, len(checks)), "check fails", "checks fail"), record=False)
        child = "dfr check" if report.command.startswith("check") else "run --check"
        return self.refuse(state, checks, result.code or ExitCode.RUNTIME_ERROR,
                           label=None if any(check.commands for check in checks) else "fix it, then start again",
                           commands=() if any(check.commands for check in checks) else (self.again(),),
                           activity_note=f"refused: {child} exit {result.code}")

    def not_yet(self, result: CheckResult, *, code: Optional[int] = None, activity_note: Optional[str] = None) -> int:
        """Before the clone, the AWS preparation or the access (G06-start-before-clone): ``not yet:``,
        no row, next: the admin shell's step; no check child, no question (STYLE rule 1)."""
        report = result.report
        assert report is not None
        item = next(check for check in report.checks if check.code in NOT_YET_CODES)
        state, label = _not_yet(item, self.existing, config=self.path)
        exit_code = code if code is not None else (result.code or ExitCode.RUNTIME_ERROR)
        if report.sections:
            # A block before the step (the tools-only block, V4): its own next: and then:, as dfr
            # check gives them, under the row.
            self.write_report(Report(command=COMMAND, config=self.path, checks=[item], state=state, verdict=state,
                                     sections=list(report.sections), exit_code=exit_code))
        else:
            # The lone not-yet item gives its step as next: and prints no row (report.render_text).
            item = dataclasses.replace(item, action=label, commands=_first_step(item.commands), alternatives=())
            self.write_report(Report(command=COMMAND, config=self.path, checks=[item], state=state, verdict=state,
                                     exit_code=exit_code))
        activity.note(activity_note or f"refused: run --check exit {result.code}")
        return exit_code

    # ----------------------------------------------------------------- the sample (step 4)

    def sample(self) -> CheckResult:
        self.progress("checking that recent changes convert…")
        return self.child(SAMPLE, SAMPLE_SECONDS)

    def sample_outcome(self, result: CheckResult) -> tuple[str, Optional[Check]]:
        """``ok`` (its line), ``none`` (no record read: a note), ``failed`` (records that do not
        convert: the item), or refused here (another fail, could not check). The step line and the
        sample's table go to the record."""
        from .shadow_cmd import sample_line

        document = result.document or {}
        if result.code == 3:
            raise _Refused(self.cannot_tell(result, 3, "refused: the sample cannot tell",
                                            "whether the records convert"))
        failed = _item(result, "conversion_failed")
        others = [check for check in _fails(result) if check.code != "conversion_failed" and check.code != "sentinel"]
        if others or (result.code not in (0, 1) and failed is None) or "tables" not in document:
            raise _Refused(self.refuse(state_line("refused", [f"the 30s sample: {_verdict(result)}",
                                                              "the 30s sample did not finish"], record=False),
                                       others or _fails(result), result.code or ExitCode.RUNTIME_ERROR,
                                       activity_note="refused: the sample"))
        seconds = self.took
        if failed is not None:
            item = Check("fail", "conversion", failed.detail, CONVERSION_NOTE, (), "conversion_failed")
            self.record_step("✗", f"conversion  {_first_line(failed.detail)} [conversion_failed]")
            self.keep_sample(result, failed)
            return "failed", item
        line = sample_line(document)
        converted = sum(int(t.get("converted", 0)) for t in (document.get("tables") or {}).values())
        self.record_step("✓" if converted else "·", f"the 30s sample: {line}", seconds)
        if converted:
            return "ok", Check("ok", "conversion", line)
        return "none", Check("info", "conversion", line, None, (), "no_records")

    def keep_sample(self, result: CheckResult, failed: Check) -> None:
        """A failed sample's detail for the record (G06-start-sample-failed-force): each failed
        record's table, column and error, the sample's table, and the way to accept them."""
        from .shadow_cmd import table_lines

        lines = ["", "the 30s sample:", *prose_lines(failed.detail.replace("\n", " · "), indent=2, hang=2,
                                                      width=WIDTH)]
        if result.document and result.document.get("tables"):
            lines += table_lines(result.document)
        again = dfr("start", *self.options.accept_flags(), "--force") if self.init_passed else self.again(force=True)
        lines += ["", *prose_lines("to start although they do not convert (the replicator sets them aside as dead "
                                   "letters):", indent=0, hang=0, width=WIDTH), "    " + again.text]
        self.sample_detail = "\n".join(lines)

    sample_detail: Optional[str] = None

    def failed_count(self, result: CheckResult) -> int:
        tables = (result.document or {}).get("tables") or {}
        return sum(sum(int(n) for n in (t.get("failed") or {}).values()) for t in tables.values())

    def failed_reason(self, result: CheckResult) -> list[str]:
        """``37 records of ecommerce.orders`` (``of 3 tables`` when several, or too long)."""
        tables = (result.document or {}).get("tables") or {}
        failing = [name for name, t in tables.items() if sum(int(n) for n in (t.get("failed") or {}).values())]
        total = _n(self.failed_count(result), "record", "records")
        forms = [f"{total} of {failing[0]}"] if len(failing) == 1 else []
        return forms + [f"{total} of {count(len(failing), 'table')}"]

    def sample_refused(self, result: CheckResult) -> int:
        """A failed sample on a prepared target that never started (G06-start-sample-failed-force):
        refused, in a terminal too; dfr help conversion_failed says how to accept them (--force)."""
        state = state_line("refused", [f"{form} fail the conversion check" for form in self.failed_reason(result)],
                           record=False)
        code = self.refuse(state, [], ExitCode.RUNTIME_ERROR, label="read what to do",
                           commands=(dfr("help", "conversion_failed"),),
                           activity_note="refused: the sample found records that do not convert")
        if self.sample_detail:
            self.keep(self.sample_detail)
        return code

    # ----------------------------------------------------------------- the preview (step 5)

    def confirm_and_go(self, judged: _Judgement, *, restart: bool, changed: list[str]) -> int:
        first = self.first_start(judged)
        if judged.sample is not None:
            outcome, _ = self.sample_outcome(judged.sample)
            if outcome == "failed" and not self.options.force:
                return self.sample_refused(judged.sample)
            if outcome == "failed":
                self.forced = self.failed_reason(judged.sample)[0]
        if self.sentinel_detail is not None and not restart:
            title, _ = sentinel_check(self.sentinel_detail)
            self.record_step("·", title)
        if restart:
            sections = _changed_sections(judged.full or judged.run)
            what = ", ".join([part for part in (sections, f"in {', '.join(changed)}" if changed else "") if part])
            self.record_step("·", f"the configuration changed since the replicator started ({what})")
        from .init_cmd import one_way_changes

        asks = judged.init and (first or one_way_changes(judged.would_change))
        if judged.migration and self.gate.mode == "go" and not self.target_confirmed():
            return self.migration_refused(judged.data)
        if judged.clone_confirmed and first:
            self.migration_fact = "confirmed by the clone's question (50-clone.yaml)"
        elif judged.migration and self.options.confirm_migration:
            self.migration_fact = "confirmed by --confirm-migration-complete"
        if not asks or self.gate.mode == "go":
            if judged.migration and self.migration_fact is None and self.gate.mode == "go":
                self.migration_fact = "confirmed by --confirm-migration-complete"
            return self.go(judged, restart=restart, first=first)
        return self.preview_and_ask(judged, restart=restart, first=first)

    def preview(self, judged: _Judgement, *, first: bool, verbose: bool) -> list[str]:
        """The preview's lines (G06): ``would prepare <the target> for replication (one way):`` and
        its rows; on a first start that asks for the migration (target.existing, a target of your
        own) where the replicator reads from and what only replication may write to from now on."""
        from .init_cmd import change_row_lines, change_rows, target_name

        target = self.cfg.target if self.cfg is not None else None
        action = "prepare {} for replication" if first else "change {}"
        name = target_name(target, f"would {action} (one way):", width=WIDTH) if target is not None else "the target"
        header = preview_header(action.format(name), note="one way", color=self.color and not verbose)
        rows = change_rows(judged.would_change, target, verbose=verbose) if target is not None else []
        looks: list[str] = []
        if first and judged.migration:
            rows.append(("reads from", _reads_from(judged.fact("reads from"), self.cfg, started=False)))
            tables = _replicated(judged)
            if tables is not None:
                looks.append(f"from now on, only replication may write to its {count(tables, 'replicated table')}")
            children = [str(name) for name in judged.data.get("fk_children") or ()]
            if children:
                looks.append(f"foreign keys of {count(len(children), 'table')} outside replication are not checked")
        lines = [header, *change_row_lines(rows, width=WIDTH)]
        lines += [look_row(text, color=self.color and not verbose) for text in looks]
        return lines

    def question(self, judged: _Judgement, *, restart: bool, first: bool) -> tuple[str, str]:
        """The question and the non-terminal next:'s label (G06): ``Type yes to prepare it and
        replicate 7 tables (Enter cancels)``; ``Type yes once the migration's replication has
        stopped`` when no clone confirmed it; a later start ``update it`` (``_dfr_meta``) or
        ``change it`` (a trigger), then start or restart replication."""
        if first and judged.migration and not self.options.confirm_migration:
            once = "the migration's replication has stopped"
            return prompt.confirm_question("yes", once=once), f"once {once}"
        if first:
            tables = _replicated(judged)
            verb = f"prepare it and replicate {count(tables, 'table')}" if tables else "prepare it and start replication"
            return prompt.confirm_question("yes", verb), "prepare it and start replication"
        then = "restart replication" if restart else "start replication"
        verb = f"{'update' if judged.meta_migrates else 'change'} it and {then}"
        return prompt.confirm_question("yes", verb), verb

    def preview_and_ask(self, judged: _Judgement, *, restart: bool, first: bool) -> int:
        question, label = self.question(judged, restart=restart, first=first)
        flagged = (self.confirmed(confirm=judged.migration),)
        ask = prompt.Ask("yes", question, flagged, again=(self.again(),))
        screen_lines = self.preview(judged, first=first, verbose=False)
        full_lines = self.preview(judged, first=first, verbose=True)
        if first and judged.migration:
            from .init_cmd import existing_lines

            target = getattr(self.cfg, "target", None)
            extra = existing_lines(self.cfg, judged.data, width=WIDTH) if self.existing else self.migration_lines()
            full_lines += ["", *extra] if target is not None else []
        if self.gate.mode == "preview":
            return self.previewed(judged, ask, label, screen_lines, full_lines)
        self.quiet()
        self.show("\n".join(screen_lines) + "\n\n", "\n".join(full_lines) + "\n\n")
        try:
            answer = prompt.ask_for(question, ["yes"], stdin=self.gate.input, out=self.gate.output,
                                    width=self.gate.width, color=self.color)
        except (OSError, ValueError):       # an answer it could not read (not UTF-8, a read error): nothing changed
            self.gate.output.write("\n")
            answer = prompt.Answer(None)
        if answer.word != "yes":
            prompt.say_cancelled(self.gate.output, ask, answer, color=self.color)
            activity.note("declined at the prompt")
            return ExitCode.OK
        self.answered_at = time.monotonic()
        if first and judged.migration:
            self.migration_fact = "confirmed at the question"
        return self.go(judged, restart=restart, first=first)

    def previewed(self, judged: _Judgement, ask: prompt.Ask, label: str, screen_lines: list[str],
                  full_lines: list[str]) -> int:
        """No terminal (G06): ``dry run: nothing changed (no terminal to ask in)``, the same rows, and
        next: the command with --yes (and the migration's flags), exit 2."""
        def report(lines: list[str]) -> Report:
            shown = Report(command=COMMAND, config=self.path, checks=[], state=plain(lines[0]),
                           verdict=f"start: {plain(lines[0]).removesuffix(':')}",
                           sections=[("", [plain(line) for line in lines[1:]])], verbose_option=False,
                           json_option=False, exit_code=ExitCode.CONFIG_ERROR)
            done = prompt.previewed(shown, ask, piped=prompt.piped(self.gate.input, self.gate.output))
            # next: is the start's own label (G06: ``prepare it and start replication:``), not the
            # question's offer.
            offered = (prompt.offer_note(ask), prompt.confirmed_note(ask))
            return dataclasses.replace(done, next_note=label) if done.next_note in offered else done

        screen = report(screen_lines)
        activity.said(screen.screen_line)
        shown = render_text(screen, color=self.color, width=WIDTH, title=False)
        full = render_text(report(full_lines), verbose=True, width=WIDTH, title=False)
        self.show(shown + "\n", full + "\n")
        activity.note("previewed (no terminal)")
        del judged
        return ExitCode.CONFIG_ERROR

    def migration_lines(self) -> list[str]:
        # init's words, in one place (re-test P-5).
        from .init_cmd import migration_lines

        target = getattr(self.cfg, "target", None)
        return migration_lines(target.place(region=True) if target is not None else "the target in the configuration",
                               width=WIDTH)

    def migration_refused(self, data: Optional[Mapping[str, Any]] = None) -> int:
        """--yes without a terminal, a first init and no --confirm-migration-complete (§5.1 step 5):
        refused, exit 2; next: the confirmed command, once the migration's replication has stopped
        (target.existing: by its name too, NC-36). The conditions go to the record."""
        command = self.confirmed(confirm=True)
        if self.existing:
            from .init_cmd import existing_lines

            self.keep("\n".join(existing_lines(self.cfg, data or {}, width=WIDTH)))
            state = f"refused: the changes on {self.existing} are not confirmed"
        else:
            self.keep("\n".join(self.migration_lines()))
            state = "refused: the migration is not confirmed finished"
        return self.refuse(state, [], ExitCode.CONFIG_ERROR, label="once the migration's replication has stopped",
                           commands=(command,), activity_note="refused: the changes are not confirmed"
                           if self.existing else "refused: the migration is not confirmed", details=False)

    # ----------------------------------------------------------------- after the word (steps 6-8)

    def go(self, judged: _Judgement, *, restart: bool, first: bool) -> int:
        prompt.going()                      # from here a Ctrl-C may have changed something
        # The steps after the question on one live line (decision A of 2026-12-20), n fixed now:
        # the preparation (the check after it is its own end), the conversion check before a first
        # start, then starting replication. A restart alone is one step: no count.
        counted = self.counting(((2 if first else 1) if judged.init else 0) + 1)
        if judged.init:
            self.init(judged)
            began = time.monotonic()
            again = self.child(RUN_CHECK, RUN_CHECK_SECONDS)
            seconds = time.monotonic() - began
            self.stage = "check"
            blocking = [check for check in _fails(again) if check.code != "sentinel"]
            if again.code == 3:
                # Could not check (an outage, or the child did not finish): after the first start
                # the replicator waits for it; before it, refused as step 2 refuses it (§5.1).
                if first:
                    return self.cannot_tell(again, 3, "refused: cannot tell after init")
                self.record_step("!", service_cmd.could_not_check(again), seconds)
            elif again.code == ExitCode.FROZEN or _has(again, "frozen"):
                return self.frozen(again)           # a rollback froze the target while init ran
            elif blocking:
                return self.check_said_no(again, restart=restart, after_init=True)
            else:
                self.record_step("✓", "the check passed" if not _fails(again) else
                                 "the check passed but for the restart stop", seconds)
            counted.finished()
            if first:
                self.stage = "sample"
                sampled = self.sample()
                outcome, _ = self.sample_outcome(sampled)
                if outcome == "failed" and not self.options.force:
                    return self.sample_stopped(sampled)
                if outcome == "failed":
                    self.forced = self.failed_reason(sampled)[0]
                counted.finished()
        elif first:
            self.record_step("·", f"reads from {_reads_from(judged.fact('reads from'), self.cfg, started=False, seconds=True)}")
        else:
            self.record_step("·", "reads from its checkpoints; also at boot")
        if self.sentinel_detail is not None and not restart:
            self.clear_sentinel()
        self.stage = "starting"
        self.progress("restarting replication…" if restart else "starting replication…")
        snapshot = first and getattr(getattr(self.cfg, "baseline", None), "mode", None) == "snapshot"
        verb = "restart" if restart else "start"
        also = ("enable",) if restart and not enabled(self.before) else ()
        took = time.monotonic() - (self.answered_at if self.answered_at is not None else self.began_at)
        return service_cmd.act(verb, out=self.out, runner=self.runner, read_unit=self.read_unit,
                               wait_seconds=self.wait_seconds, sleep=self.sleep, clock=self.clock, began=self.began,
                               snapshot=snapshot, also=also, color=self.color, settled=self.quiet,
                               into=self.existing, took=took, step=self.started_step, ending=self.ending,
                               rows=[look_row(f"{self.forced} went to dead letters", color=self.color)]
                               if self.forced else [])

    forced: Optional[str] = None

    def started_step(self, state: UnitState, now: datetime) -> None:
        verb = "restarted" if self.before.active == "active" else "started"
        boot = ", enabled at boot" if enabled(state) else ""
        up = state.active == "active"
        self.record_step("✓" if up else "✗", f"{verb if up else 'not ' + verb}: {service_cmd.run_state(state, now)}"
                         + (boot if up else ""))

    def ending(self) -> None:
        """After act's screen: the record's detail block."""
        self.keep_detail()

    def sample_stopped(self, sampled: CheckResult) -> int:
        """A sample that fails after the preparation (G06-start-sample-failed-force): no second
        question; a stop screen with what is done and left; dfr help conversion_failed says how to
        accept them (dfr start --force)."""
        self.quiet()
        line = state_line("stopped at the conversion check", [f"{form} fail" for form in self.failed_reason(sampled)],
                          color=self.color)
        rows = stop_rows(done=f"{self.noun} is prepared for replication", to_do="start replication")
        self.show("\n".join([line, *rows, "", *next_block("read what to do", (dfr("help", "conversion_failed"),),
                                                         color=self.color)]) + "\n")
        if self.sample_detail:
            self.keep(self.sample_detail)
        activity.note(f"refused: the sample found records that do not convert; {INIT_MADE}")
        self.wants_details = True
        return ExitCode.RUNTIME_ERROR

    def init(self, judged: _Judgement) -> None:
        """The init child with the digest shown (S33); raises _Refused when it did not pass."""
        self.stage = "preparing"
        self.progress(f"preparing {self.noun}…")
        words = ["init", "--yes", "--json"]
        if judged.digest:
            words += ["--expect", judged.digest]
        words += ["--again", "start"]
        if judged.migration or judged.clone_confirmed or self.options.confirm_migration:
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
            self.record_step("✓", "init passed", self.took)
            return
        at = f"stopped at preparing {self.noun}"
        if result.data.get("code") == "changed_since_shown":
            from .init_cmd import change_row_lines, change_rows

            changes = [c for c in result.data.get("would_change") or () if isinstance(c, Mapping)]
            rows = change_row_lines(change_rows(changes, self.cfg.target)) if self.cfg is not None else []
            # The new list is what the next run shows before it asks: the record's here (conventions
            # §3: no reassurance in the label; the start's own flags in its command).
            code = self.refuse("refused: what init would change changed since it was shown", [],
                               ExitCode.CONFIG_ERROR, label="see the new list", commands=(self.again(),),
                               activity_note="refused: changed since shown", details=False)
            self.keep("\n".join(["", "it would change now:", *rows]))
            raise _Refused(code)
        if result.report is None:
            # It did not finish: killed at the timeout, it may have been in its apply phase (and
            # runuser's child can outlive it). F11: the child's words are the record's.
            if result.command:
                self.keep(f"the child: {result.command}")
            self.keep("it may still be running on the target; nothing was started")
            said = result.detail or "init did not finish"
            raise _Refused(self.refuse(state_line(at, [said, said.replace("the preparation (init)", "init"),
                                                       "init did not finish"], record=False), [], ExitCode.RUNTIME_ERROR,
                                       label="wait for it, then see what the checks say", commands=(dfr("check"),),
                                       activity_note="refused: init did not finish"))
        if result.code == 3 and self.started(judged) is True:
            self.record_step("!", INIT_UNCHECKED)
            return
        report = result.report
        checks = [c for c in report.checks if c.state == "fail"]
        # init's apply phase stopped (conventions §6): what it wrote is the done row, the rest of the
        # preparation the to do row; its section ("written before it stopped:", a withdrawn pass) is
        # the record's.
        written = [(title, lines) for title, lines in report.sections if "written before it stopped" in title]
        rows = self.stopped_rows(written[0][1]) if written else None
        if len(checks) == 1 and checks[0].label == "error" and not checks[0].commands:
            # An error document (init raised): its words on line 1, no row that says them again.
            code = self.refuse(state_line(at, [_first_line(checks[0].detail), "init stopped"], record=False),
                               [], ExitCode.RUNTIME_ERROR, label="see what the checks say", commands=(dfr("check"),),
                               rows=rows, activity_note="refused: init failed")
        else:
            reason = count(len(checks), "check fails", "checks fail") if checks else report.verdict_line
            # The first blocker's step is next:; with none to run, what the checks say.
            stepless = not any(check.commands for check in checks)
            code = self.refuse(state_line(at, reason, record=False), checks, ExitCode.RUNTIME_ERROR,
                               label="see what the checks say" if stepless else None,
                               commands=(dfr("check"),) if stepless else (), rows=rows,
                               activity_note="refused: init failed")
        for title, lines in written:
            self.keep("\n".join(["", title, *lines]))
        raise _Refused(code)

    def stopped_rows(self, lines: Sequence[str]) -> list[str]:
        """An apply phase that stopped (G06's stop variant, conventions §6): ``  done   <what it
        wrote>`` (``part of the preparation (see the record)`` when that is too long for its row;
        none when it wrote nothing) and ``  to do  the rest of the preparation, then start
        replication``. ``lines``: init's ``written before it stopped:`` section; its lines at indent
        0 (a withdrawn pass) are the record's only."""
        written = [line.strip() for line in lines if line.startswith("  ") and line.strip()]
        then = "restart replication" if self.before.active == "active" else "start replication"
        done: Optional[str] = None
        if written and written != ["nothing"]:
            done = ", ".join(written)
            if cells(f"  done   {done}") > WIDTH:
                done = "part of the preparation (see the record)"
        return stop_rows(done=done, to_do=f"the rest of the preparation, then {then}")

    def clear_sentinel(self) -> None:
        from ..sentinel import Sentinel

        if self.cfg is None:
            return
        Sentinel.for_config(self.cfg, self.state_dir).clear()
        self.record_step("·", "the restart stop is cleared")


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


def _not_yet(item: Check, existing: Optional[str], *, config: Optional[str] = None) -> tuple[str, str]:
    """A "not yet" item's line 1 and next:'s label (G06-start-before-clone): dfr check's words. A
    configuration other than the service's (``config``, ``runnable.in_context``) before its clone
    is a rehearsal's: ``host_state.REHEARSAL_NO_CLONE_STATE`` with ``REHEARSAL_NO_CLONE_ACTION``,
    as ``host_state.no_clone`` says it."""
    from .check_cmd import not_yet_words

    return not_yet_words(item, existing, config=config)


def _spliced(text: str, rows: Sequence[str]) -> str:
    """``text`` with ``rows`` after its first paragraph (line 1 and its rows)."""
    if not rows:
        return text
    lines = text.split("\n")
    at = lines.index("") if "" in lines else len(lines)
    return "\n".join([*lines[:at], *rows, *lines[at:]])


def _first_line(text: str) -> str:
    return (text.splitlines() or [""])[0]


def _first_step(commands: Sequence[Command]) -> tuple[Command, ...]:
    groups = steps(commands)
    return tuple(groups[0][1]) if groups else ()


def _planned(checks: Sequence[Check], found: Sequence[Any] = (), noun: str = "the target", *,
             also: Sequence[str] = ()) -> list[Check]:
    """The items init clears are planned steps, not failures: a note (``·``) in the record, with no
    remedy (the screen's next: is the one step); the check child's not-prepared item in the screens'
    words (``check_cmd.prepared_row``: ``found`` is its document's ``data.not_prepared``). ``also``:
    further codes read the same way (a teardown's record: the not-yet items, whose steps are not
    the way on)."""
    from .check_cmd import prepared_row

    planned: list[Check] = []
    for check in checks:
        if check.code == "not_prepared" and found:
            planned.append(prepared_row(found, noun))
        elif check.state == "fail" and (check.code in INIT_CLEARS or check.code in also):
            planned.append(dataclasses.replace(check, state="info", action=None, commands=(), alternatives=(),
                                               short=None, step=None))
        else:
            planned.append(check)
    return planned


def _replicated(judged: _Judgement) -> Optional[int]:
    """The replicated tables the check child counted (its ``tables`` fact), else None."""
    found = re.match(r"(\d+) replicated\b", judged.fact("tables") or "")
    return int(found[1]) if found else None


def _frozen_forms(item: Optional[Check]) -> list[str]:
    """``replication is frozen by rollback (2026-12-04 10:03 UTC, jdoe: INC-1234)``, then shorter."""
    found = _FROZEN.search(item.detail.splitlines()[0]) if item is not None and item.detail else None
    plain_form = "replication is frozen by rollback"
    if not found:
        return [plain_form]
    reason = f": {found['reason']}" if found["reason"] else ""
    return [f"{plain_form} ({found['at']}, {found['by']}{reason})", f"{plain_form} ({found['at']}, {found['by']})",
            plain_form]


# Who does not answer, by the item's code (``cannot tell: DSQL does not answer (<cause>)``, as
# dfr check says it: G06-check-before-init).
_UNANSWERED = {"dsql_unreachable": "DSQL", "target_unreachable": "the target",
               "kinesis_unreachable": "the Kinesis stream"}


def _who(check: Check) -> Optional[str]:
    if check.code in _UNANSWERED:
        return _UNANSWERED[check.code or ""]
    if check.label == "DSQL" and getattr(check, "kind", None) == "unavailable":
        return "DSQL"
    return None


def _unanswered(result: CheckResult) -> Optional[Check]:
    """The one failing item of something that does not answer, or None."""
    fails = _fails(result)
    return fails[0] if len(fails) == 1 and _who(fails[0]) else None


def _cannot_tell_forms(result: CheckResult) -> list[str]:
    """What could not be judged, for ``cannot tell: <why>`` (X3), longest first."""
    text = _cannot_tell(result)
    why = text.split(": ", 2)[-1] if text.count(": ") >= 2 else text
    item = _unanswered(result)
    if item is not None:
        who = _who(item)
        return [f"{who} does not answer ({_first_line(item.detail)})", f"{who} does not answer"]
    return [why, "the checks did not answer"]


def _clone_confirmed(cfg: Any) -> bool:
    """Canonical 7: a clone's migration is confirmed by the clone's question when the loaded
    configuration's ``50-clone.yaml`` was written by ``dfr setup clone`` (its header)."""
    if cfg is None or getattr(getattr(cfg, "target", None), "clone_of", None) is None:
        return False
    try:
        from ..config import loader
        from .init_cmd import CLONE_DROP_IN

        loaded = loader.last_loaded()
        layer = loaded.layer(CLONE_DROP_IN) if loaded is not None else None
    except Exception:  # noqa: BLE001 - the question asks when it cannot be read
        return False
    return layer is not None and getattr(layer, "written_by", None) == "dfr setup clone"


# X3 (the 2026-12-07 output review, STYLE rule 5): "cannot tell", after the thing judged.
INIT_UNCHECKED = ("init cannot tell whether the change is right: DSQL is out of reach; replication starts with "
                  "it unchecked, and dfr init checks it once DSQL answers")


def _cannot_tell(result: CheckResult, whether: str = "whether replication would start") -> str:
    """Exit 3 before the start (X3, STYLE rule 5): ``not started: cannot tell whether replication
    would start: the target does not answer``; a child that did not finish says so (F11: ``the
    check did not finish within 2m``)."""
    why = told_why(result.report.verdict_line) if result.report is not None else None
    if why is None and result.report is not None:
        # check's dsql_down verdict (``check: replication would start; DSQL could not be checked
        # ...``) has no ``cannot tell: `` part: name what it could not check, never quote its
        # "replication would start".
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
    """The configuration as the replicator reads it, for the activity log's place, the target, the
    sentinel and the baseline's mode; None when it does not load (the check says why)."""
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
